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

## Decision: keep Writer with inline short handlers

Writer passed all five limits after the service began polling short handlers
inline. Only follow-up work that remains pending after a write needs its own
task. Live handlers still run under supervision in separate tasks. Owned
responses remain available through `route` and `live`.

The comparison used the host, runtime, client, and fixtures above. Both servers
now set Hyper's HTTP/1 buffer limit to 32 KiB. Compare each Writer column with
its paired owned runs, not with the earlier measurements under Hyper's default
buffer limit. The client verified the same HTML and both complete event
sequences before every run.

```sh
	cargo build --release --locked -p seda-bench
	for run in 1 2 3 4 5; do
		target/release/measure target/release/owned || exit 1
		target/release/measure target/release/writer --writer || exit 1
	done
	cargo test --workspace --locked
```

The first experiment spawned a task for every short request. Its median page
latency rose 19.0% and throughput fell to 85.8% of owned responses. The table
shows medians across five alternating pairs before and after the change.

| Metric | Owned before | Spawned Writer | Owned after | Inline Writer | Inline vs. owned |
| --- | ---: | ---: | ---: | ---: | ---: |
| Page p50 µs | 60.6 | 72.1 | 62.2 | 61.0 | −1.9% |
| Page p95 µs | 92.3 | 97.9 | 114.9 | 118.1 | +2.8% |
| Pages per second | 244970 | 210101 | 231934 | 232927 | 100.4% |
| Comment p95 µs | 502.8 | 495.3 | 428.7 | 593.8 | +165.1 µs |
| RSS growth KiB | 5936 | 5648 | 5824 | 5856 | +32 KiB |

The small throughput difference does not establish a speed advantage. The
individual rounds below show how much results varied. Each pair lists owned
first and inline Writer second.

| Round | Page p50 µs | Page p95 µs | Pages per second | Comment p95 µs | Growth KiB |
| --- | --- | --- | --- | --- | --- |
| 1 | 60.5, 61.0 | 83.8, 118.1 | 251281, 232927 | 484.7, 581.9 | 5936, 5856 |
| 2 | 62.2, 68.4 | 114.9, 126.7 | 231934, 198689 | 418.2, 502.0 | 5824, 5728 |
| 3 | 99.2, 68.4 | 144.3, 134.3 | 161915, 194850 | 428.7, 593.8 | 5824, 5840 |
| 4 | 65.2, 60.3 | 130.6, 88.4 | 201610, 242249 | 474.3, 621.2 | 5824, 5856 |
| 5 | 60.1, 61.0 | 85.6, 81.1 | 250546, 244207 | 371.0, 673.3 | 5824, 5856 |

Each of the ten Writer runs peaked at 64 active producers, 128 queued frames,
and 1,025,024 queued bytes. Two 8,008-byte events fit each 16 KiB queue.
The four-frame limit binds first for smaller events. The client closed all
64 sockets and checked `/stats` before stopping the server. Every run returned
all 64 body permits and 64 producer permits within two seconds. Both queued
frames and charged bytes returned to zero. The server reports connection
errors on stderr when the slow readers close with unread data.

[Live tests](../tests/live.rs) check early comments, backpressure, body errors,
and cleanup on disconnect. [Supervision tests](../tests/supervision.rs) check
early acknowledgments, late failures, deadlines, and a single controlled `500`
for missing replies and panics. [Compile tests](../tests/ui.rs) reject a
second write, including a write after starting a stream.

## PR #1 follow-up

After fixing handler exit and shutdown, five more alternating pairs passed
all five limits. The client again checked content before measuring.

| Metric | Owned median | Writer median | Writer vs. owned |
| --- | ---: | ---: | ---: |
| Page p50 µs | 61.5 | 61.3 | −0.3% |
| Page p95 µs | 83.7 | 81.2 | −3.0% |
| Pages per second | 249172 | 243720 | 97.8% |
| Comment p95 µs | 360.3 | 478.1 | +117.8 µs |
| RSS growth KiB | 5808 | 5872 | +64 KiB |

Each Writer run peaked at 1,025,024 queued bytes, 128 queued frames, and 64
producers. After the slow clients disconnected, all 64 body permits and 64
producer permits returned, with zero queued bytes and frames.

## Response sealing and request cancellation follow-up

Two more sets of five alternating pairs used the same release build command
and workload. The page p95 exceeded the 15% budget in both sets. The other
four metrics passed. These runs do not establish that the earlier performance
decision still holds at this revision.

| Metric | First set owned → Writer | Second set owned → Writer |
| --- | ---: | ---: |
| Page p50 µs | 59.8 → 61.3 | 59.5 → 61.0 |
| Page p95 µs | 83.7 → 96.9 (+15.8%) | 84.9 → 99.6 (+17.3%) |
| Pages per second | 249892 → 237946 | 249976 → 237339 |
| Comment p95 µs | 415.4 → 512.4 | 386.8 → 607.2 |
| RSS growth KiB | 5920 → 5744 | 5920 → 5744 |

All ten Writer runs recovered 64 body permits and 64 producer permits and
returned to zero queued bytes and frames after disconnect.
