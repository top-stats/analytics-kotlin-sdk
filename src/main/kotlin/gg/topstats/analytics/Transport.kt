package gg.topstats.analytics

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.ThreadLocalRandom
import kotlin.math.min

internal data class TransportResponse(
    val status: Int,
    val body: String,
    val retryAfter: String?,
)

internal open class Transport(
    private val apiKey: String,
    private val maxRetries: Int,
    private val timeout: Duration,
) {
    private companion object {
        val INITIAL_RETRY_DELAY: Duration = Duration.ofMillis(500)
        val MAX_RETRY_DELAY: Duration = Duration.ofSeconds(30)
        const val MAX_RETRY_AFTER_SECONDS = 60.0

        val mapper: ObjectMapper = jacksonObjectMapper()
    }

    private val httpClient: HttpClient by lazy {
        HttpClient.newBuilder().connectTimeout(timeout).build()
    }

    /** The seam tests override; nothing else in the SDK touches the network. */
    internal open fun post(url: String, body: String): TransportResponse {
        val request = HttpRequest.newBuilder(URI.create(url))
            .timeout(timeout)
            .header("Authorization", "Bearer $apiKey")
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()

        val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())

        return TransportResponse(
            response.statusCode(),
            response.body(),
            response.headers().firstValue("Retry-After").orElse(null),
        )
    }

    /** The seam tests override to observe backoff without waiting. */
    internal open fun sleep(duration: Duration) {
        Thread.sleep(duration.toMillis())
    }

    /**
     * Sends one request with the retry policy: 429, 5xx, and network errors
     * retry with jittered exponential backoff, honouring Retry-After;
     * anything else surfaces immediately.
     */
    internal fun sendWithRetries(url: String, body: String): TransportResponse {
        var attempt = 0

        while (true) {
            val error: TopStatsError = try {
                val response = post(url, body)

                if (response.status < 400) {
                    return response
                }

                TopStatsError(
                    TopStatsError.Kind.API,
                    responseMessage(response.body),
                    response.status,
                    response.retryAfter,
                )
            } catch (networkError: IOException) {
                // The exception text can name the URL but never the
                // Authorization header, so the key cannot leak through it.
                TopStatsError(TopStatsError.Kind.NETWORK, networkError.message ?: "network error")
            } catch (interrupted: InterruptedException) {
                Thread.currentThread().interrupt()
                TopStatsError(TopStatsError.Kind.NETWORK, "interrupted")
            }

            if (!error.isRetryable || attempt >= maxRetries) {
                throw SendException(error)
            }

            sleep(retryDelay(attempt, error))
            attempt += 1
        }
    }

    /**
     * Surfaces the body's message field when the usual error shape is
     * present, otherwise the truncated raw body.
     */
    private fun responseMessage(body: String): String {
        try {
            val parsed = mapper.readTree(body)

            if (parsed != null && parsed.hasNonNull("message") && parsed.get("message").isTextual) {
                return parsed.get("message").asText()
            }
        } catch (ignored: IOException) {
            // Fall through to the raw body.
        }

        return if (body.length > 500) body.substring(0, 500) + "..." else body
    }

    private fun retryDelay(attempt: Int, error: TopStatsError): Duration {
        val header = error.retryAfterHeader

        if (header != null) {
            val seconds = header.trim().toDoubleOrNull()

            if (seconds != null && seconds.isFinite() && seconds >= 0) {
                return Duration.ofMillis((min(seconds, MAX_RETRY_AFTER_SECONDS) * 1000).toLong())
            }
        }

        return backoffDelay(attempt)
    }

    /**
     * Half the window is fixed and half is random. The rate limit is keyed on
     * the client address, so processes behind one egress IP hit the same 429
     * together; without jitter they would retry in lockstep and do it again.
     */
    private fun backoffDelay(attempt: Int): Duration {
        val ceilingMillis = min(
            INITIAL_RETRY_DELAY.toMillis() shl min(attempt, 16),
            MAX_RETRY_DELAY.toMillis(),
        )

        val half = ceilingMillis / 2
        return Duration.ofMillis(half + (ThreadLocalRandom.current().nextDouble() * half).toLong())
    }
}
