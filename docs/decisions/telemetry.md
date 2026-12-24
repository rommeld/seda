# Applications own telemetry

Seda creates `tracing` spans and structured events. It does not install a subscriber or depend on an SDK. Build any number of apps under the same subscriber. A custom logger or public telemetry trait would duplicate this boundary.

## Signal contract

The chat binary aggregates `seda.metrics` events independently of span sampling. Each event supplies `metric` and one of `count` (counter increment), `delta` (signed gauge change), or `value` (histogram observation). Durations use monotonic seconds. Sizes use bytes. Counts use individual items. The local summary reports `n`, `sum`, and `max` for observations. Use `sum` for counters and current gauge values.

Only `method`, configured `route` template, status `class`, `committed`, and finite `kind` categories can become metric attributes. Unknown methods use `_OTHER`. Unknown and malformed paths use `unmatched` and `invalid`. Exact status and opaque request IDs belong to traces and diagnostics. The Tower request ID is not a trace ID. Never record request URLs, headers, cookies, credentials, drafts, prompts, body content, topic names, SQL values, or raw errors. The binary excludes third-party targets from diagnostics and span export. It counts SDK loss signals without forwarding their text.

- `http.server` covers dispatch. `seda.http.head.duration` stops at the response head. Active requests and `http.server.request.duration` end on cancellation or response body drop. Separate `sse` from `short` when calculating latency. Body sizes count polled data, not declared lengths. Built-in decoders observe input directly. For a custom reader, wrap the input once with `seda::input::observed`.
- `seda.handler.exits` counts the supervised outcome independently of HTTP status and `on_handler_exit`. A later panic or error cannot change committed headers. `seda.writer.rejections` counts producer and body admission failures separately.
- `LiveLimits::stats()` owns current pool occupancy and lifetime peaks. Observe the shared pool once, never once per clone. `seda.writer.wait.duration` samples contended acquisitions only, including cancelled waits. `events` counts completed logical enqueues, not frames. Comments are heartbeats. Stream lifetime ends when the queue drains, fails, or disconnects. No default frame, token, or measurement logs.
- `chat.message.commit.duration` counts only new commits. The latest watch notification carries the commit time, revision, and optional sampled span context. A short `chat.update` links to the command only for an exact match on a notification. `chat.update.propagation.duration` ends at the final timeline enqueue. It excludes initial snapshots, idle recovery, unchanged reads, superseded notifications, and cancelled sends. A browser can see the change later.

For M07, map `chat.subjects` and `chat.subscribers` to aggregate Relay gauges. Map `chat.publications`, `chat.deliveries`, `chat.coalesced`, and `chat.drops` to separate counters. Count revision gaps separately from abandoned enqueues. Keep publish duration and subscriber lag as histograms. Measure lag to subscriber receipt, not through the application render and Writer wait. Do not put chat or OTel types into Relay.

## Run chat

```sh
cargo run -p seda-chat
SEDA_TELEMETRY=local SEDA_LOG=warn cargo run -p seda-chat
OTEL_SERVICE_NAME=seda-chat OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  SEDA_SAMPLE=1 SEDA_TELEMETRY=otlp cargo run -p seda-chat --features otlp
```

The default `disabled` mode opens no telemetry connection. In local mode, sign in, open a room, and press Ctrl+C to inspect the JSON summary on stderr. `SEDA_LOG=off` silences diagnostics without changing metrics. In OTLP mode, send HTTP protobuf to a trusted local collector. Keep credentials outside the repository. Use a secure local proxy for remote collectors. Set `SEDA_SAMPLE` between 0 and 1. The default is 1. Logs stay local.

A worker writes diagnostics to stderr. Its queue holds 128 lines. When full, it drops new lines instead of blocking HTTP requests. The local summary reports `diagnostics_dropped`. A blocked sink can also lose the summary.

SDK workers export off the current-thread runtime. The trace queue holds 256 spans in addition to in-flight work. Batches contain up to 64 spans, with a 250 ms schedule. Exports have a 500 ms request timeout and no application retry loop. On Ctrl+C the binary waits at most two seconds for provider shutdown. `shutdown_ok` reports provider shutdown, not collector persistence. `export_loss_signals` sums `metric_export_failures`, `trace_export_failures`, and `span_queue_drop_signals` across the run, including failures before recovery. Queue signals count SDK warnings, not individual spans.

Stop the collector and repeat the OTLP command to check an outage. To verify both successful export and a blocked receiver without credentials, run:

```sh
cargo build --locked -p seda-chat --features otlp
uv run --no-project --with opentelemetry-proto==1.38.0 benchmarks/live_signals.py target/debug/seda-chat
```
