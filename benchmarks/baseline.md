# Owned response baseline

`owned` registers the handlers in `src/bin/owned.rs` with `AppBuilder` and runs
`seda::serve`. The page owns a `String`. Hyper polls `Feed` for the comment and
each timed event. No producer task or channel sits between the handler and Hyper.

## Reproduce the measurements

Run these commands at the repository root on an idle host with `ps` available.

```sh
	cargo build --release --locked -p seda-bench
	for run in 1 2 3 4 5; do
		target/release/measure target/release/owned || exit 1
	done
```

Each run starts a fresh server. The server and client each use a separate
single-thread Tokio runtime in their own process. They use HTTP/1.1 over IPv4
loopback without TLS. The client sets `TCP_NODELAY` for the latency tests.
The run times out after 60 seconds.

The client first checks `200`, the content types, the exact room HTML, the
`: ready` comment, and all events in order on both feeds. A mismatch stops the
run. Preflight requests do not count toward the measurements.

| Case | Requests | Read policy | Measurement |
| --- | --- | --- | --- |
| `/rooms/42` | 16 connections, 10,000 requests each | Drain immediately | Send to complete body, plus completed requests per second |
| `/rooms/42/live` | 16 connections, 25 requests each | Drain immediately | Send to the blank line after the first comment |
| `/rooms/42/live?slow` | 64 connections, one request each | 1 KiB every 50 ms for 3 seconds, 16 KiB requested receive buffer | Server resident set size in KiB |

The latency tests reuse connections with one outstanding request each. They
exclude connection setup. Each feed starts with a comment. A timer schedules
one event every 10 ms. The live feed sends four numbered messages. The slow
feed offers 400 events with 8,000 data bytes each to fill transport buffers.
The slow clients stop before the feed ends. `ps` samples server RSS before
opening those connections and every 200 ms during the test. Growth is sampled
peak minus idle RSS. This excludes the client and kernel socket buffers and
can miss short peaks.

## Release results

Apple M4 Pro, macOS 27.2.1, `aarch64-apple-darwin`, rustc 1.102.0-nightly
`e25a27c33`, Tokio 1.55.0, Hyper 1.13.1. Latencies are in microseconds.
Each percentile uses the nearest rank within a run.

| Run | Page p50 | Page p95 | Pages per second | Comment p50 | Comment p95 | Idle KiB | Peak KiB | Growth KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 61.1 | 87.2 | 249717 | 241.6 | 415.5 | 3808 | 21168 | 17360 |
| 2 | 62.3 | 88.2 | 248497 | 277.0 | 419.8 | 3776 | 21120 | 17344 |
| 3 | 62.0 | 90.2 | 247024 | 250.9 | 385.1 | 3776 | 21136 | 17360 |
| 4 | 61.2 | 86.4 | 247885 | 235.2 | 617.0 | 3776 | 21136 | 17360 |
| 5 | 63.0 | 115.8 | 229754 | 270.6 | 406.1 | 3792 | 21152 | 17360 |
| Median | 62.0 | 88.2 | 247885 | 250.9 | 415.5 | 3776 | 21136 | 17360 |

## Writer overhead budget

These limits precede any Writer timings. To compare, reuse `src/lib.rs` for
the payloads and cadence. Have the other server print its bound loopback
address on the first stdout line. Pass its executable to the same `measure`
client. Alternate five runs of each server on the same host and compare the
median of each column. All limits must pass against that host's owned baseline.

| Metric | Limit | Reason |
| --- | --- | --- |
| Page p50 and p95 | At most 15% higher each | Allow about one extra 10 µs scheduling delay on a typical page. Check p95 separately so a slower tail cannot hide behind p50. |
| Page throughput | At least 90% | Keep the capacity cost of supervision below one request in ten at fixed concurrency. |
| First comment p95 | At most 250 µs more | Allow for the observed 232 µs range between runs but reject waiting for the first 10 ms event. |
| Slow-reader RSS growth | At most 3,072 KiB more | Allow 48 KiB per reader: four 8 KiB frames plus 16 KiB for the producer, pending data, and bookkeeping. |
