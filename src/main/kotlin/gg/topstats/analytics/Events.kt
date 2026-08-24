package gg.topstats.analytics

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/** Optional per-event context for capture. All fields default to unset. */
data class CaptureContext(
    val actor: String? = null,
    val actorLabel: String? = null,
    val source: String? = null,
    /**
     * When the event happened. Converted to the Z-suffixed UTC form the API
     * requires; unset events are stamped at capture time.
     */
    val timestamp: Instant? = null,
)

internal data class SerialisedEvent(val json: String, val bytes: Int)

internal object EventSerializer {
    const val MAX_NAME_LENGTH = 128
    const val MAX_PROPERTY_KEY_LENGTH = 128
    const val MAX_SOURCE_LENGTH = 128
    const val MAX_ACTOR_LENGTH = 256
    const val MAX_ACTOR_LABEL_LENGTH = 256
    const val MAX_EVENT_BYTES = 65_536

    private val wireFormat: DateTimeFormatter =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

    private val mapper: ObjectMapper = jacksonObjectMapper()

    /**
     * Builds the wire object from an explicit allowlist of the six fields the
     * API accepts, so nothing extra can reach the server's strict schema.
     * Serialises exactly once, at capture time.
     */
    fun serialise(
        name: String,
        properties: Map<String, Any?>?,
        context: CaptureContext?,
        defaultSource: String?,
    ): SerialisedEvent {
        if (name.isEmpty() || name.length > MAX_NAME_LENGTH) {
            throw ValidationException("event name must be 1 to $MAX_NAME_LENGTH characters")
        }

        val wire = LinkedHashMap<String, Any?>()
        wire["name"] = name

        if (properties != null) {
            for (key in properties.keys) {
                if (key.isEmpty() || key.length > MAX_PROPERTY_KEY_LENGTH) {
                    throw ValidationException(
                        "property keys must be 1 to $MAX_PROPERTY_KEY_LENGTH characters",
                    )
                }
            }

            wire["properties"] = properties
        }

        val source = context?.source ?: defaultSource

        if (source != null) {
            requireLength(source, MAX_SOURCE_LENGTH, "_source")
            wire["_source"] = source
        }

        if (context?.actor != null) {
            requireLength(context.actor, MAX_ACTOR_LENGTH, "_actor")
            wire["_actor"] = context.actor
        }

        if (context?.actorLabel != null) {
            requireLength(context.actorLabel, MAX_ACTOR_LABEL_LENGTH, "_actorLabel")
            wire["_actorLabel"] = context.actorLabel
        }

        // Stamp unset timestamps at capture time, not send time, so an event
        // that waits in the buffer keeps the moment it actually happened.
        wire["_timestamp"] = toWireTimestamp(context?.timestamp ?: Instant.now())

        val json = mapper.writeValueAsString(wire)
        val bytes = json.toByteArray(Charsets.UTF_8).size

        if (bytes > MAX_EVENT_BYTES) {
            throw EventTooLargeException(name, bytes, MAX_EVENT_BYTES)
        }

        return SerialisedEvent(json, bytes)
    }

    /**
     * The API accepts only Z-suffixed ISO 8601 with a four-digit year, so
     * years outside 0-9999 are rejected here rather than sent as an expanded
     * form the server rejects with a 400.
     */
    fun toWireTimestamp(timestamp: Instant): String {
        val year = timestamp.atZone(ZoneOffset.UTC).year

        if (year < 0 || year > 9999) {
            throw ValidationException("timestamp year is outside the supported 0-9999 range")
        }

        return wireFormat.format(timestamp)
    }

    private fun requireLength(value: String, limit: Int, field: String) {
        if (value.length > limit) {
            throw ValidationException("$field must be at most $limit characters")
        }
    }
}

/**
 * A lock-guarded bounded buffer of serialised events. When full, the oldest
 * events are dropped to make room. Draining splits into request bodies at the
 * batch-size cap and the body byte limit, whichever hits first.
 */
internal class BoundedQueue(private val maxSize: Int) {
    companion object {
        const val MAX_BATCH_SIZE = 500
        const val MAX_BODY_BYTES = 2_097_152

        // {"events":[ plus ]} around the comma-joined events.
        private const val WRAPPER_BYTES = 13
    }

    private val events = ArrayDeque<SerialisedEvent>()
    private val gate = Any()

    val size: Int
        get() = synchronized(gate) { events.size }

    /** Returns how many old events were dropped to make room. */
    fun push(serialised: SerialisedEvent): Int = synchronized(gate) {
        var dropped = 0

        while (events.size >= maxSize) {
            events.removeFirst()
            dropped += 1
        }

        events.addLast(serialised)
        dropped
    }

    fun drainBatches(): List<String> {
        val drained = synchronized(gate) {
            val copy = ArrayList(events)
            events.clear()
            copy
        }

        val batches = ArrayList<String>()
        val current = ArrayList<SerialisedEvent>()
        var currentBytes = WRAPPER_BYTES

        for (serialised in drained) {
            val separator = if (current.isEmpty()) 0 else 1
            val projected = currentBytes + separator + serialised.bytes

            if (current.isNotEmpty() &&
                (current.size >= MAX_BATCH_SIZE || projected > MAX_BODY_BYTES)
            ) {
                batches.add(buildBody(current))
                current.clear()
                currentBytes = WRAPPER_BYTES
            }

            currentBytes += (if (current.isEmpty()) 0 else 1) + serialised.bytes
            current.add(serialised)
        }

        if (current.isNotEmpty()) {
            batches.add(buildBody(current))
        }

        return batches
    }

    private fun buildBody(events: List<SerialisedEvent>): String =
        events.joinToString(separator = ",", prefix = "{\"events\":[", postfix = "]}") { it.json }
}
