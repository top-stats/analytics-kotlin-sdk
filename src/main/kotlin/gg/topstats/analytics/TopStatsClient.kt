package gg.topstats.analytics

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.io.IOException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Input for evaluate. Every field is optional; keys are only required to be
 * non-empty strings - the API imposes no charset or length rule on them.
 */
data class EvaluateInput(
    val actorKey: String? = null,
    val groupKey: String? = null,
    val keys: List<String>? = null,
    val logExposure: Boolean? = null,
)

data class FlagResult(val value: Boolean, val variant: String, val reason: String)

/**
 * The TopStats Analytics client. Buffers events in memory, flushes them in
 * batches from a background thread, and never throws failures into caller
 * code from capture - they surface through the onError handler instead.
 */
class TopStatsClient internal constructor(
    apiKey: String,
    private val host: String?,
    private val flushAt: Int,
    private val flushInterval: Duration,
    maxRetries: Int,
    timeout: Duration,
    onError: ((TopStatsError) -> Unit)?,
    private val defaultSource: String?,
    maxQueueSize: Int,
    transportOverride: Transport?,
) : AutoCloseable {
    companion object {
        private const val DEFAULT_HOST = "https://topstats.gg"
        private const val MAX_FLAG_KEYS = 200
        private const val MAX_FLAG_ACTOR_LENGTH = 200

        private val mapper: ObjectMapper = jacksonObjectMapper()
    }

    /** Public configuration surface; every option has the shared default. */
    constructor(
        apiKey: String,
        host: String? = null,
        flushAt: Int = 20,
        flushInterval: Duration = Duration.ofSeconds(5),
        maxRetries: Int = 3,
        timeout: Duration = Duration.ofSeconds(10),
        onError: ((TopStatsError) -> Unit)? = null,
        defaultSource: String? = null,
        maxQueueSize: Int = 10_000,
    ) : this(
        apiKey,
        host,
        flushAt.coerceAtLeast(1),
        flushInterval,
        maxRetries.coerceAtLeast(0),
        timeout,
        onError,
        defaultSource,
        maxQueueSize.coerceAtLeast(1),
        null,
    )

    private val eventsUrl: String
    private val flagsUrl: String
    private val onError: (TopStatsError) -> Unit =
        onError ?: { error -> System.err.println("[topstats] $error") }
    private val queue = BoundedQueue(maxQueueSize)
    private val transport: Transport

    // The latch is level-triggered: a worker that has not reached its wait yet
    // still observes an already-counted-down latch, so shutdown cannot be
    // missed. The Rust SDK shipped exactly that lost-wakeup bug with a
    // condvar.
    private val shutdownLatch = CountDownLatch(1)
    private val shutdownStarted = AtomicBoolean(false)
    private val flushSignal = Object()
    private val worker: Thread

    init {
        require(apiKey.isNotBlank()) { "an API key is required" }

        val resolved = resolveHost(host)
        eventsUrl = "$resolved/v1/events"
        flagsUrl = "$resolved/v1/flags/evaluate"
        transport = transportOverride ?: Transport(apiKey, maxRetries, timeout)

        worker = Thread(this::workerLoop, "topstats-flusher")
        // A daemon thread never keeps the process alive; call shutdown() to
        // flush the tail before exit.
        worker.isDaemon = true
        worker.start()
    }

    /**
     * Buffers one event. Never blocks on the network and never throws;
     * anything wrong is reported through the onError handler.
     */
    @JvmOverloads
    fun capture(
        name: String,
        properties: Map<String, Any?>? = null,
        context: CaptureContext? = null,
    ) {
        try {
            if (shutdownStarted.get()) {
                onError(TopStatsError(TopStatsError.Kind.SHUT_DOWN, "client is shut down"))
                return
            }

            val serialised = EventSerializer.serialise(name, properties, context, defaultSource)
            val dropped = queue.push(serialised)

            if (dropped > 0) {
                onError(
                    TopStatsError(
                        TopStatsError.Kind.QUEUE_OVERFLOW,
                        "queue full; dropped the oldest $dropped buffered event(s)",
                    ),
                )
            }

            if (queue.size >= flushAt) {
                synchronized(flushSignal) { flushSignal.notifyAll() }
            }
        } catch (tooLarge: EventTooLargeException) {
            onError(TopStatsError(TopStatsError.Kind.EVENT_TOO_LARGE, tooLarge.message ?: ""))
        } catch (invalid: ValidationException) {
            onError(TopStatsError(TopStatsError.Kind.VALIDATION, invalid.message ?: ""))
        } catch (unexpected: RuntimeException) {
            onError(TopStatsError(TopStatsError.Kind.VALIDATION, unexpected.message ?: "error"))
        }
    }

    /** Sends everything buffered and returns when done. */
    fun flush() {
        drainAndSend()
    }

    /**
     * Flushes, stops the background thread, and joins it. Safe to call more
     * than once; later calls are no-ops.
     */
    fun shutdown() {
        if (!shutdownStarted.compareAndSet(false, true)) {
            return
        }

        shutdownLatch.countDown()
        synchronized(flushSignal) { flushSignal.notifyAll() }

        try {
            worker.join(TimeUnit.SECONDS.toMillis(10))
        } catch (interrupted: InterruptedException) {
            Thread.currentThread().interrupt()
        }

        drainAndSend()
    }

    override fun close() {
        shutdown()
    }

    /**
     * Evaluates feature flags. Unlike capture this is a direct
     * request-response call, so it throws on failure.
     */
    fun evaluate(input: EvaluateInput): Map<String, FlagResult> {
        val body = try {
            buildEvaluateBody(input)
        } catch (invalid: ValidationException) {
            throw TopStatsException(
                TopStatsError(TopStatsError.Kind.VALIDATION, invalid.message ?: ""),
            )
        }

        val response = try {
            transport.sendWithRetries(flagsUrl, body)
        } catch (send: SendException) {
            throw TopStatsException(send.error)
        }

        return parseFlagsResponse(response)
    }

    /**
     * True only when the flag evaluates to enabled. Any failure - network,
     * auth, unknown flag - is false, so this is always safe to branch on.
     */
    @JvmOverloads
    fun isEnabled(key: String, input: EvaluateInput = EvaluateInput()): Boolean = try {
        evaluate(input.copy(keys = listOf(key)))[key]?.value == true
    } catch (failure: TopStatsException) {
        false
    }

    private fun buildEvaluateBody(input: EvaluateInput): String {
        val body = LinkedHashMap<String, Any>()

        normalised(input.actorKey, "actorKey")?.let { body["actorKey"] = it }
        normalised(input.groupKey, "groupKey")?.let { body["groupKey"] = it }

        input.keys?.let { keys ->
            if (keys.size > MAX_FLAG_KEYS) {
                throw ValidationException("keys may contain at most $MAX_FLAG_KEYS entries")
            }

            if (keys.any { it.isBlank() }) {
                throw ValidationException("flag keys must be non-empty")
            }

            body["keys"] = keys
        }

        input.logExposure?.let { body["logExposure"] = it }

        return mapper.writeValueAsString(body)
    }

    private fun parseFlagsResponse(response: TransportResponse): Map<String, FlagResult> {
        val parsed = try {
            mapper.readTree(response.body)
        } catch (parseError: IOException) {
            throw TopStatsException(
                TopStatsError(
                    TopStatsError.Kind.API,
                    "flag response did not parse: ${parseError.message}",
                    response.status,
                ),
            )
        }

        val flagsNode = parsed?.get("flags")

        if (flagsNode == null || !flagsNode.isObject) {
            throw TopStatsException(
                TopStatsError(TopStatsError.Kind.API, "flag response did not parse", response.status),
            )
        }

        val flags = LinkedHashMap<String, FlagResult>()

        for ((key, value) in flagsNode.fields()) {
            flags[key] = FlagResult(
                value.path("value").asBoolean(false),
                value.path("variant").asText("false"),
                value.path("reason").asText("not_found"),
            )
        }

        return flags
    }

    private fun normalised(raw: String?, field: String): String? {
        if (raw == null) {
            return null
        }

        val trimmed = raw.trim()

        if (trimmed.isEmpty() || trimmed.length > MAX_FLAG_ACTOR_LENGTH) {
            throw ValidationException("$field must be 1 to $MAX_FLAG_ACTOR_LENGTH characters")
        }

        return trimmed
    }

    /**
     * Explicit host wins, then a non-blank TOPSTATS_HOST, then the default. A
     * blank env var is what an unset variable looks like in most container
     * runtimes, so it must not be treated as a host.
     */
    private fun resolveHost(configured: String?): String {
        val candidates = listOf(configured, System.getenv("TOPSTATS_HOST"), DEFAULT_HOST)

        for (candidate in candidates) {
            val trimmed = candidate?.trim()

            if (!trimmed.isNullOrEmpty()) {
                return trimmed.trimEnd('/')
            }
        }

        return DEFAULT_HOST
    }

    private fun workerLoop() {
        while (shutdownLatch.count > 0) {
            try {
                synchronized(flushSignal) {
                    // Re-check under the signal lock so a shutdown or a
                    // threshold notify between the outer check and this wait
                    // is not lost.
                    if (shutdownLatch.count == 0L) {
                        return
                    }

                    flushSignal.wait(flushInterval.toMillis().coerceAtLeast(1))
                }
            } catch (interrupted: InterruptedException) {
                Thread.currentThread().interrupt()
                return
            }

            drainAndSend()
        }
    }

    @Synchronized
    private fun drainAndSend() {
        for (body in queue.drainBatches()) {
            try {
                transport.sendWithRetries(eventsUrl, body)
            } catch (send: SendException) {
                onError(send.error)
            }
        }
    }
}
