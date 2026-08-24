package gg.topstats.analytics

/**
 * Every failure the SDK can surface. The API key is never included in any
 * field, so no error can leak it.
 */
data class TopStatsError(
    val kind: Kind,
    val message: String,
    /** The HTTP status, for [Kind.API] only. */
    val status: Int? = null,
    /** The raw Retry-After header, when the API sent one. */
    val retryAfterHeader: String? = null,
) {
    enum class Kind {
        VALIDATION,
        EVENT_TOO_LARGE,
        QUEUE_OVERFLOW,
        API,
        NETWORK,
        SHUT_DOWN,
    }

    /**
     * Whether the transport retries this failure: 429, 5xx, and network
     * errors only. 400, 401, 402, and 413 are permanent.
     */
    val isRetryable: Boolean
        get() = when (kind) {
            Kind.NETWORK -> true
            Kind.API -> status == 429 || (status != null && status >= 500)
            else -> false
        }

    override fun toString(): String = "$kind: $message"
}

/** Thrown by the direct request-response calls (flags), never by capture. */
class TopStatsException(val error: TopStatsError) : Exception(error.message) {
    private companion object {
        private const val serialVersionUID = 1L
    }
}

/** Internal control flow only; capture converts these to onError reports. */
internal class ValidationException(message: String) : Exception(message) {
    private companion object {
        private const val serialVersionUID = 1L
    }
}

internal class EventTooLargeException(val eventName: String, bytes: Int, limit: Int) :
    Exception("event \"$eventName\" is $bytes bytes, over the $limit byte limit; dropped") {
    private companion object {
        private const val serialVersionUID = 1L
    }
}

internal class SendException(val error: TopStatsError) : Exception(error.message) {
    private companion object {
        private const val serialVersionUID = 1L
    }
}
