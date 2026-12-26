# Telemetry

Seda emits `tracing` events. Applications choose the subscriber and exporter. Record durations in seconds and sizes in bytes. Use only method, route template, status class, commitment, and fixed outcome categories as metric labels. Keep IDs in traces only. Exclude credentials, payloads, raw URLs, and error text.

Chat defaults to `disabled`. Local mode prints a JSON summary on Ctrl+C. `SEDA_SAMPLE` controls traces, not metrics.

```sh
SEDA_TELEMETRY=local SEDA_LOG=warn cargo run -p seda-chat
OTEL_SERVICE_NAME=seda-chat OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  SEDA_SAMPLE=1 SEDA_TELEMETRY=otlp cargo run -p seda-chat --features otlp
```

## Preview contract

Only the three rows marked stable commit to names, units and dimension keys within the 0.1 preview line. All other signals are experimental. A dashboard should not depend on a fixed list of outcome values. Add replacements alongside old names for one preview and announce removal before dropping a stable signal. Reconsider the narrow contract when another subscriber demonstrates a need for more stable dimensions. Freezing the whole SDK schema would couple consumers to chat's exporter.

Seda emits events on `seda.metrics`. Durations are histogram observations in seconds, sizes in bytes. Counters add `count`, not the number of events. Active requests add signed `delta`. Missing observations do not mean zero. No metric includes a request ID, URL, user input or credential. Route means a template or fixed fallback. Request and receiver IDs belong in tracing spans only.

| Signal | Kind and unit | Dimensions | Observation |
| --- | --- | --- | --- |
| `http.server.active_requests` | signed requests | none | Dispatch to exchange drop, including cancellation |
| `seda.http.head.duration` | histogram s | route, method, class | Dispatch to response head, not network receipt. Stable. |
| `http.server.request.duration` | histogram s | kind | Dispatch to exchange drop. Short, SSE or cancelled before head |
| `http.server.request.body.size` | histogram By | none | Consumed input bytes when the input observer drops |
| `http.server.response.body.size` | histogram By | none | Polled data bytes when the response body drops |
| `seda.handler.exits` | counter exits | kind, committed | Handler drop. completed, cancelled, shutdown, missing_reply, panic, timeout, busy, slow_send or failure |
| `seda.connections.forced` | counter connections | none | Remaining connection tasks at drain deadline |
| `seda.writer.first.duration` | histogram s | none | Stream creation to first data enqueue, excluding comments. Stable. |
| `seda.writer.wait.duration` | histogram s | kind | Contended frame or byte permit until resume or cancellation |
| `seda.writer.stream.duration` | histogram s | kind | Body lifetime until finished, disconnect or error |
| `seda.writer.events` | counter events | kind | Successful data or heartbeat enqueue |
| `seda.writer.failed_sends` | counter attempts | none | Unfinished or rejected event attempt drops |
| `seda.writer.rejections` | counter rejections | kind | Producer or body pool exhausted |
| `seda.writer.slow_sends` | counter timeouts | none | Send deadline exceeded |
| `seda.relay.publish.duration` | histogram s | none | Publish through inbox updates and wakeup. Stable. |
| `seda.relay.lag.duration` | histogram s | none | Publication to dequeue of a retained notification |
| `seda.relay.events` | counter events | kind | dropped, overflow or coalesced. Superseded notifications have no delivery sample |

The framework owns these signals. Chat owns `chat.*` and the optional `seda.writer.pool` and `seda.relay.inboxes` gauges. Board logs publication, delivery and enqueue by revision. Compare `examples/board/verify.py` with `benchmarks/live_signals.py` for runtime checks. Only the socket and browser probes show receipt and visibility.
