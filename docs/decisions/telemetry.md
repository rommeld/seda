# Telemetry

Seda emits `tracing` events. Applications choose the subscriber and exporter. Record durations in seconds and sizes in bytes. Use only method, route template, status class, commitment, and fixed outcome categories as metric labels. Keep IDs in traces only. Exclude credentials, payloads, raw URLs, and error text.

Chat defaults to `disabled`. Local mode prints a JSON summary on Ctrl+C. `SEDA_SAMPLE` controls traces, not metrics.

```sh
SEDA_TELEMETRY=local SEDA_LOG=warn cargo run -p seda-chat
OTEL_SERVICE_NAME=seda-chat OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  SEDA_SAMPLE=1 SEDA_TELEMETRY=otlp cargo run -p seda-chat --features otlp
```
