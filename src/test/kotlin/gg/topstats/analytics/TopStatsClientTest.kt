package gg.topstats.analytics

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TopStatsClientTest {
    private val mapper = jacksonObjectMapper()

    private fun events(body: String): JsonNode = mapper.readTree(body).get("events")

    @Test
    fun `capture sends the batch shape with context mapped to underscore fields`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture(
                "purchase",
                mapOf("mode" to "survival", "playtime" to 42),
                CaptureContext(
                    actor = "user_123",
                    actorLabel = "Ada Lovelace",
                    source = "eu-west-1",
                    timestamp = Instant.parse("2026-01-01T00:00:00Z"),
                ),
            )
            client.flush()
        }

        assertEquals(1, transport.requests.size)
        assertEquals("https://topstats.gg/v1/events", transport.requests[0].url)

        val event = events(transport.requests[0].body).get(0)
        assertEquals("purchase", event.get("name").asText())
        assertEquals(42, event.get("properties").get("playtime").asInt())
        assertEquals("user_123", event.get("_actor").asText())
        assertEquals("Ada Lovelace", event.get("_actorLabel").asText())
        assertEquals("eu-west-1", event.get("_source").asText())
        assertEquals("2026-01-01T00:00:00.000Z", event.get("_timestamp").asText())
        assertTrue(collector.errors().isEmpty())
    }

    @Test
    fun `unset optionals are omitted and a timestamp is stamped at capture time`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture("bare")
            client.flush()
        }

        val event = events(transport.requests[0].body).get(0)
        assertFalse(event.has("_actor"))
        assertFalse(event.has("_actorLabel"))
        assertFalse(event.has("_source"))
        assertFalse(event.has("properties"))
        assertTrue(event.has("_timestamp"))
    }

    @Test
    fun `default source applies and an explicit source wins`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector, defaultSource = "shard-1").use { client ->
            client.capture("first")
            client.capture("second", null, CaptureContext(source = "shard-2"))
            client.flush()
        }

        val parsed = events(transport.requests[0].body)
        assertEquals("shard-1", parsed.get(0).get("_source").asText())
        assertEquals("shard-2", parsed.get(1).get("_source").asText())
    }

    @Test
    fun `batches split at the event count cap`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            repeat(501) { client.capture("tick") }
            client.flush()
        }

        assertEquals(2, transport.requests.size)
        assertEquals(500, events(transport.requests[0].body).size())
        assertEquals(1, events(transport.requests[1].body).size())
    }

    @Test
    fun `batches split at the body byte limit`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        // Forty events of ~60KB each stay under the per-event cap but sum to
        // ~2.4MB, which cannot share one 2 MiB body.
        val payload = "x".repeat(60_000)

        TestClients.quiet(transport, collector).use { client ->
            repeat(40) { client.capture("big", mapOf("blob" to payload)) }
            client.flush()
        }

        assertTrue(transport.requests.size >= 2)
        transport.requests.forEach { assertTrue(it.body.length <= 2_097_152) }
        assertTrue(collector.errors().isEmpty())
    }

    @Test
    fun `an oversized event is dropped and reported never sent`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture("huge", mapOf("blob" to "x".repeat(70_000)))
            client.flush()
        }

        assertTrue(transport.requests.isEmpty())
        assertEquals(1, collector.errors().size)
        assertEquals(TopStatsError.Kind.EVENT_TOO_LARGE, collector.errors()[0].kind)
        assertTrue(collector.errors()[0].message.contains("huge"))
    }

    @Test
    fun `capture never throws on bad input`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture("")
            client.capture("n".repeat(200))
            client.capture("event", null, CaptureContext(actor = "a".repeat(300)))
            client.capture("event", mapOf("" to 1))
            client.capture(
                "event",
                null,
                CaptureContext(timestamp = Instant.parse("+275760-09-13T00:00:00Z")),
            )
            client.flush()
        }

        assertTrue(transport.requests.isEmpty())
        assertEquals(5, collector.errors().size)
    }

    @Test
    fun `queue overflow drops the oldest and reports`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector, maxQueueSize = 2).use { client ->
            client.capture("first")
            client.capture("second")
            client.capture("third")
            client.flush()
        }

        val body = transport.requests[0].body
        assertFalse(body.contains("\"first\""))
        assertTrue(body.contains("\"second\""))
        assertTrue(body.contains("\"third\""))
        assertTrue(collector.errors().any { it.kind == TopStatsError.Kind.QUEUE_OVERFLOW })
    }

    @Test
    fun `retries transient failures and never retries permanent statuses`() {
        val retried = RecordingTransport(
            listOf(RecordingTransport.status(429), null, RecordingTransport.ACCEPTED),
        )
        val collector = ErrorCollector()

        TestClients.quiet(retried, collector).use { client ->
            client.capture("event")
            client.flush()
        }

        assertEquals(3, retried.requests.size)
        assertTrue(collector.errors().isEmpty())

        for (code in intArrayOf(400, 401, 402, 413)) {
            val transport = RecordingTransport(
                listOf(RecordingTransport.status(code), RecordingTransport.ACCEPTED),
            )
            val permanent = ErrorCollector()

            TestClients.quiet(transport, permanent).use { client ->
                client.capture("event")
                client.flush()
            }

            assertEquals(1, transport.requests.size, "status $code must not retry")
            assertTrue(transport.sleeps.isEmpty())
            assertEquals(code, permanent.errors()[0].status)
            assertEquals("scripted", permanent.errors()[0].message)
        }
    }

    @Test
    fun `honours retry-after and gives up after max retries`() {
        val transport = RecordingTransport(
            listOf(TransportResponse(429, "{}", "7"), RecordingTransport.ACCEPTED),
        )
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture("event")
            client.flush()
        }

        assertEquals(listOf(Duration.ofSeconds(7)), transport.sleeps)

        val exhausted = RecordingTransport(listOf(RecordingTransport.status(503)))
        val failures = ErrorCollector()

        TestClients.quiet(exhausted, failures).use { client ->
            client.capture("event")
            client.flush()
        }

        // 1 initial + 3 retries.
        assertEquals(4, exhausted.requests.size)
        assertEquals(1, failures.errors().size)
    }

    @Test
    fun `evaluate sends camel case fields and parses the response`() {
        val flagsBody =
            "{\"flags\":{\"new-checkout\":{\"value\":true,\"variant\":\"true\",\"reason\":\"rollout\"}}}"
        val transport = RecordingTransport(listOf(TransportResponse(200, flagsBody, null)))
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            val flags = client.evaluate(
                EvaluateInput(
                    actorKey = "  user_123  ",
                    groupKey = "team_9",
                    keys = listOf("billing:v2", "new checkout"),
                    logExposure = false,
                ),
            )

            assertTrue(flags.isNotEmpty())
        }

        assertEquals("https://topstats.gg/v1/flags/evaluate", transport.requests[0].url)

        val body = mapper.readTree(transport.requests[0].body)
        // actorKey is trimmed exactly like the API trims it; keys with colons
        // and spaces are sent, never rejected - the API has no charset rule.
        assertEquals("user_123", body.get("actorKey").asText())
        assertEquals("team_9", body.get("groupKey").asText())
        assertEquals("billing:v2", body.get("keys").get(0).asText())
        assertEquals("new checkout", body.get("keys").get(1).asText())
        assertFalse(body.get("logExposure").asBoolean())
    }

    @Test
    fun `isEnabled is false on any failure and for a missing flag`() {
        val failing = RecordingTransport(listOf(null))

        TestClients.quiet(failing, ErrorCollector()).use { client ->
            assertFalse(client.isEnabled("anything"))
        }

        val empty = RecordingTransport(listOf(TransportResponse(200, "{\"flags\":{}}", null)))

        TestClients.quiet(empty, ErrorCollector()).use { client ->
            assertFalse(client.isEnabled("unknown"))
        }
    }

    @Test
    fun `evaluate rejects over 200 keys client side`() {
        val transport = RecordingTransport.alwaysAccepted()

        TestClients.quiet(transport, ErrorCollector()).use { client ->
            assertFailsWith<TopStatsException> {
                client.evaluate(EvaluateInput(keys = (0..200).map { "flag-$it" }))
            }
        }

        assertTrue(transport.requests.isEmpty())
    }

    @Test
    fun `shutdown flushes is idempotent and capture after shutdown reports`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()
        val client = TestClients.quiet(transport, collector)

        client.capture("event")
        client.shutdown()
        client.shutdown()
        client.capture("late")

        assertEquals(1, transport.requests.size)
        assertTrue(collector.errors().any { it.kind == TopStatsError.Kind.SHUT_DOWN })
    }

    @Test
    fun `the flushAt threshold triggers a background send`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()
        val client = TestClients.quiet(
            transport,
            collector,
            flushAt = 2,
            flushInterval = Duration.ofMillis(50),
        )

        client.use {
            it.capture("one")
            it.capture("two")

            // The background thread owns the send; poll rather than assert on
            // scheduling.
            val deadline = System.currentTimeMillis() + 5_000

            while (transport.requests.isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(10)
            }

            assertTrue(transport.requests.isNotEmpty())
        }
    }

    @Test
    fun `a blank explicit host falls back to the default and a blank key throws`() {
        val transport = RecordingTransport.alwaysAccepted()
        val collector = ErrorCollector()

        TopStatsClient(
            TestClients.API_KEY,
            "   ",
            1_000,
            Duration.ofHours(1),
            3,
            Duration.ofSeconds(1),
            collector::handle,
            null,
            10_000,
            transport,
        ).use { client ->
            client.capture("event")
            client.flush()
        }

        assertEquals("https://topstats.gg/v1/events", transport.requests[0].url)

        assertFailsWith<IllegalArgumentException> { TopStatsClient("   ") }
    }

    @Test
    fun `the api key never appears in error output`() {
        val transport = RecordingTransport(listOf(null))
        val collector = ErrorCollector()

        TestClients.quiet(transport, collector).use { client ->
            client.capture("event")
            client.flush()
        }

        assertTrue(collector.errors().isNotEmpty())
        collector.errors().forEach { assertFalse(it.message.contains(TestClients.API_KEY)) }
    }
}
