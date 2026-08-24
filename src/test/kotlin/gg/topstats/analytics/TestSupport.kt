package gg.topstats.analytics

import java.io.IOException
import java.time.Duration

/**
 * The test seam: records every request and replays scripted responses in
 * order, repeating the last one when the script runs out. A null step
 * simulates a network failure. Nothing here ever opens a socket, and sleeps
 * are recorded instead of waited.
 */
internal class RecordingTransport(script: List<TransportResponse?>) :
    Transport("unused", 3, Duration.ofSeconds(1)) {

    companion object {
        val ACCEPTED = TransportResponse(202, "{\"accepted\":1}", null)

        fun status(code: Int): TransportResponse = TransportResponse(
            code,
            "{\"statusCode\":$code,\"error\":\"err\",\"message\":\"scripted\"}",
            null,
        )

        fun alwaysAccepted(): RecordingTransport = RecordingTransport(listOf(ACCEPTED))
    }

    data class Recorded(val url: String, val body: String)

    val requests = ArrayList<Recorded>()
    val sleeps = ArrayList<Duration>()
    private val script = ArrayList(script)

    @Synchronized
    override fun post(url: String, body: String): TransportResponse {
        requests.add(Recorded(url, body))

        val step = if (script.size > 1) script.removeAt(0) else script.last()

        return step ?: throw IOException("connection refused (fake)")
    }

    @Synchronized
    override fun sleep(duration: Duration) {
        sleeps.add(duration)
    }
}

/** Collects every error the client reports, for assertions. */
internal class ErrorCollector {
    private val collected = ArrayList<TopStatsError>()

    @Synchronized
    fun handle(error: TopStatsError) {
        collected.add(error)
    }

    @Synchronized
    fun errors(): List<TopStatsError> = ArrayList(collected)
}

internal object TestClients {
    const val API_KEY = "ts_test_fake_key_for_unit_tests_only"

    /**
     * A client whose background flush never interferes: a huge threshold and
     * a one-hour interval, so tests control exactly when sends happen.
     */
    fun quiet(
        transport: RecordingTransport,
        collector: ErrorCollector,
        defaultSource: String? = null,
        maxQueueSize: Int = 10_000,
        flushAt: Int = 1_000,
        flushInterval: Duration = Duration.ofHours(1),
    ): TopStatsClient = TopStatsClient(
        API_KEY,
        null,
        flushAt,
        flushInterval,
        3,
        Duration.ofSeconds(1),
        collector::handle,
        defaultSource,
        maxQueueSize,
        transport,
    )
}
