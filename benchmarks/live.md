# Watch delivery baseline

Test sharing a committed snapshot across authorized viewers before optimizing HTML. With 50 viewers and 1,000 seeded rows, each notification read took about 47 ms including pool wait. Rendering took about 0.18 ms. This comparison does not isolate SQLite execution from scheduling. Preserve per-viewer authorization and test both costs again before changing storage.

## Reproduce the comparison

Run on loopback only. The final compiler flag enables the development login in the optimized chat binary. Do not deploy this build.

```sh
cargo rustc --release -p seda-chat --features otlp -- -C debug-assertions=yes
python3 benchmarks/live.py --seconds 2 --repeat 2 > /tmp/den-matrix.jsonl
uv run --directory examples/chat --locked pytest -s -q tests/test_live.py::test_submit_to_visible
```

The matrix command runs every combination below. To isolate one, append `--scenario stalled --mode local` before the redirect. Replace either name with its table value. Each trial starts a fresh database, sessions, ephemeral port, and local HTTP protobuf receiver. No model or hosted service participates. The client seeds room 42 directly, then uses native POST and SSE. It sends fixed 64-byte markers and sequential keys. The first second warms up the server. Churn replaces one subscription each second starting with viewer zero. Trial JSON includes actual rotation times. The stalled viewer reads the initial snapshot and leaves the socket open unread. Require an instrumented wait longer than one update interval to confirm pressure.

Reference: working tree based on `530204ced96d136a9f99903d1c3ec079e7949376`, before final test and instrumentation refinements. Apple M4 Pro, 24 GiB, Darwin 27.3 arm64, rustc 1.102.0-nightly e25a27c33, Tokio 1.54.2 current thread, Python 3.15.3. Chat used the same optimized executable in all modes. Disabled means no subscriber, not instrumentation compiled out. Local used warning-level JSON. OTLP added full sampling and a loopback receiver that acknowledged and discarded payloads.

## Healthy clients

Small offers 1 update per second to 2 viewers with 10 rows. Medium offers 5 to 10 with 100 rows. Large offers 10 to 50 with 1,000 rows. Stalled replaces one large viewer with a paused socket. Churn offers 5 to 50 with 100 rows.

`n` counts healthy deliveries across two trials. Rate counts accepted POSTs per second. Client latency runs from submission to the complete SSE event with the newest matching marker. Columns average trial percentiles in milliseconds. The spread is half the two-trial range. Parentheses show absolute and relative differences from disabled before rounding. CPU includes all server threads from startup through exit. RSS is mean peak resident memory.

| Scenario and mode | n | Rate | p50 / p95 | p99 ± spread | CPU s | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| small disabled | 8 | 0.997 | 4.65 / 4.81 | 4.81 ± 0.05 | 0.02 | 7.97 |
| small local | 8 | 0.998 | 4.32 / 5.01 | 5.01 (+0.20, +4%) ± 0.03 | 0.03 (+0.01, +36%) | 8.24 (+0.27, +3%) |
| small otlp | 8 | 0.999 | 2.77 / 3.69 | 3.69 (-1.13, -23%) ± 1.47 | 0.03 (+0.01, +36%) | 10.88 (+2.91, +36%) |
| medium disabled | 200 | 4.993 | 13.34 / 14.97 | 15.30 ± 0.09 | 0.51 | 11.07 |
| medium local | 200 | 4.989 | 8.64 / 10.26 | 10.59 (-4.71, -31%) ± 4.37 | 0.40 (-0.11, -21%) | 11.28 (+0.21, +2%) |
| medium otlp | 200 | 4.988 | 9.22 / 14.80 | 15.29 (-0.02, -0%) ± 0.17 | 0.44 (-0.07, -13%) | 14.16 (+3.09, +28%) |
| large disabled | 2000 | 9.975 | 47.48 / 80.12 | 81.66 ± 0.03 | 5.21 | 22.16 |
| large local | 2000 | 9.987 | 48.91 / 82.09 | 83.75 (+2.09, +3%) ± 1.01 | 5.30 (+0.10, +2%) | 19.28 (-2.88, -13%) |
| large otlp | 2000 | 9.980 | 48.96 / 82.34 | 84.16 (+2.50, +3%) ± 0.84 | 5.36 (+0.15, +3%) | 27.16 (+4.99, +23%) |
| stalled disabled | 1960 | 9.980 | 48.10 / 79.65 | 81.16 ± 0.82 | 5.27 | 19.87 |
| stalled local | 1960 | 9.976 | 48.03 / 79.60 | 81.23 (+0.07, +0%) ± 1.91 | 5.17 (-0.10, -2%) | 23.20 (+3.33, +17%) |
| stalled otlp | 1960 | 9.977 | 48.75 / 80.86 | 82.52 (+1.37, +2%) ± 0.01 | 5.26 (-0.00, -0%) | 24.64 (+4.77, +24%) |
| churn disabled | 1000 | 4.989 | 27.12 / 40.42 | 42.25 ± 0.51 | 1.87 | 13.14 |
| churn local | 1000 | 4.994 | 27.24 / 41.26 | 42.62 (+0.38, +1%) ± 0.57 | 1.96 (+0.09, +5%) | 13.44 (+0.30, +2%) |
| churn otlp | 1000 | 4.993 | 29.19 / 43.03 | 44.13 (+1.88, +4%) ± 0.03 | 2.10 (+0.23, +12%) | 16.85 (+3.71, +28%) |

No connection failures, timeouts, rejected submissions, or missed healthy revisions occurred. The separate Chromium probe measured 45.49 ms from Alice's click to Bob's visible marker with his draft intact. This is one debug-build observation, not an SSE timing.

## Server observations

Means include warm-up. Snapshot columns cover notifications. Render includes page loads. Patch bytes include initial timeline events. Propagation includes successful exact matches only. Wait covers contended byte permits, including cancelled sends. A dash means no sample. Disabled mode has no server measurements.

| Scenario and mode | Read ms | Rows | Render ms | Patch bytes | Commit to enqueue ms | Wait ms | Peak queued bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| small local | 0.916 | 12 | 0.018 | 2060 | 1.052 | - | 2318 |
| small otlp | 0.641 | 12 | 0.016 | 2060 | 0.789 | - | 2318 |
| medium local | 6.589 | 108 | 0.056 | 18581 | 6.821 | 0.029 | 32768 |
| medium otlp | 7.079 | 108 | 0.061 | 18581 | 7.413 | 0.031 | 32768 |
| large local | 46.751 | 1015.5 | 0.178 | 175594 | 47.163 | 0.010 | 49152 |
| large otlp | 47.084 | 1015.5 | 0.180 | 175594 | 47.553 | 0.010 | 49152 |
| stalled local | 45.597 | 1015.5 | 0.179 | 175587 | 46.011 | 0.184 | 65536 |
| stalled otlp | 46.185 | 1015.5 | 0.183 | 175587 | 46.661 | 0.185 | 65536 |
| churn local | 22.559 | 108 | 0.054 | 18581 | 23.117 | 0.026 | 32768 |
| churn otlp | 23.535 | 108 | 0.055 | 18581 | 24.337 | 0.029 | 32768 |

Stalled trials reached 2.626 to 2.687 seconds of byte wait versus under 1 ms for ordinary large runs. The paused socket could enqueue some warm-up updates before blocking. Its unfinished send was cancelled at teardown. It never caught up, so its missed revisions cannot be inferred from a subsequent coalescing count. Disabled pressure is unverified. All instrumented runs ended with zero streams, producers, frames, and queued bytes. OTLP reported no span loss signals.

These short, fixed-order trials are underpowered. Viewer observations share commands and the machine was not isolated. Do not interpret negative differences as speedups. The healthy stalled p99 stayed close to large despite the blocked send. The OTLP memory increase warrants longer runs, not a sampling change yet. For DEN-127 and DEN-134, repeat the matrix with the same settings, then extend the duration and repetitions. Compare matched work and teardown before latency. Keep the deterministic socket tests separate from performance thresholds.
