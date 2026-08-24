# TopStats Analytics for Kotlin

The official Kotlin client for [TopStats Analytics](https://topstats.gg). It
buffers your events in memory, sends them in batches from a background thread,
retries transient failures, and never throws from `capture` - failures surface
through an error handler you control.

Not on Maven Central yet. Build and install from this repository:

```bash
git clone https://github.com/top-stats/analytics-kotlin-sdk
cd analytics-kotlin-sdk
mvn install
```

```xml
<dependency>
  <groupId>gg.topstats</groupId>
  <artifactId>analytics-kotlin</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Quick start

```kotlin
import gg.topstats.analytics.TopStatsClient

TopStatsClient(System.getenv("TOPSTATS_KEY")).use { client ->
    client.capture("player_join", mapOf(
        "mode" to "survival",
        "playtime" to 42,
    ))
    // use {} closes the client at the end of scope, which flushes the
    // buffer and stops the background thread.
}
```

Send `playtime` as an unquoted number on purpose: properties are stored by
their JSON type, so `42` can be summed and averaged while `"42"` can only be
grouped.

## Configuration

```kotlin
import java.time.Duration

val client = TopStatsClient(
    apiKey = "ts_live_your_key",
    host = "https://topstats.gg",
    flushAt = 20,
    flushInterval = Duration.ofSeconds(5),
    maxRetries = 3,
    timeout = Duration.ofSeconds(10),
    defaultSource = "shard-1",
    maxQueueSize = 10_000,
    onError = { error -> System.err.println("topstats: $error") },
)
```

| Option | Default | What it does |
| --- | --- | --- |
| `host` | `https://topstats.gg` | API origin. Also read from the `TOPSTATS_HOST` env var; a blank value is treated as unset. |
| `flushAt` | 20 | Buffered events that trigger a background send. |
| `flushInterval` | 5s | How often the background thread flushes regardless of volume. |
| `maxRetries` | 3 | Retries after the first attempt, for 429, 5xx, and network errors only. |
| `timeout` | 10s | Per-request HTTP timeout. |
| `defaultSource` | unset | `_source` applied to events that do not set their own. |
| `maxQueueSize` | 10000 | Buffer bound. When full, the oldest events are dropped and reported. |
| `onError` | logs to stderr | Receives every failure `capture` swallows. |

## Events

```kotlin
import gg.topstats.analytics.CaptureContext
import java.time.Instant

client.capture("purchase", null, CaptureContext(
    actor = "user_123",
    actorLabel = "Ada Lovelace",
    source = "eu-west-1",
    timestamp = Instant.now(),
))
```

- `actor` attributes the event to a player, user, or server and powers the
  Actors view and retention. `actorLabel` is an optional display name.
- `timestamp` takes any `Instant`; the SDK formats it in the UTC form the API
  requires. Unset events are stamped at capture time.
- Unset fields are omitted from the payload entirely.

## Batching and errors

Events are serialised once at capture time and sent in batches capped at 500
events and 2 MiB per request, whichever comes first. A single event over
65536 bytes is dropped and reported, never sent. Failed sends retry with
jittered exponential backoff, honour `Retry-After`, and give up after
`maxRetries`; 400, 401, 402, and 413 are never retried. `capture` itself
never blocks on the network and never throws.

The flush thread is a daemon, so it never keeps your process alive - but that
also means an exiting process loses whatever is still buffered unless you call
`shutdown()` (or hold the client in `use {}`).

## Feature flags

```kotlin
import gg.topstats.analytics.EvaluateInput

if (client.isEnabled("new-checkout", EvaluateInput(actorKey = "user_123"))) {
    // the new path
}
```

`isEnabled` returns `false` on any failure, so it is always safe to branch
on. `evaluate` returns the full per-flag results and throws a
`TopStatsException` on failure.

## Dependencies

The JVM has no JSON support, so like the Java SDK this one carries Jackson
(`jackson-module-kotlin`) as the deliberate minimum.

## Limits

| Limit | Value |
| --- | --- |
| Events per request | 500 |
| Bytes per event | 65536 |
| Bytes per request body | 2097152 |
| Requests per minute per address | 6000 |

Full product documentation: <https://docs.topstats.gg/docs/analytics>
