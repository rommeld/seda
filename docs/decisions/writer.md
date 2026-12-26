# Keep Writer for early commitment

Run `cargo build --locked --release -p seda-bench` and `python3 benchmarks/live_fanout.py` for the shared delivery decision. Each POST publishes one revision to a single Relay. Sixteen healthy viewers must receive identical bytes. A seventeenth socket stops reading. Replace one healthy connection twice in each 1,200-update trial. Reject trials without queue loss or with retained tasks or permits. The client reads in order, so the latency includes client work. The separate generator below measures transport, not fan-out.

The [shared workload results](https://github.com/rommeld/seda/pull/21) support keeping Writer within the budgets below for both payload shapes. The owned body uses less memory. Prefer it when the application does not need early commitment or supervised follow-up work.

Compare Writer with an owned response and a direct Hyper control over loopback HTTP/1.1. Use one current-thread release server, 16 persistent clients, no model, identical generated content and three trials per case. Check bodies before timing. Use the median trial to compare throughput and p99. Require at least 75% of owned throughput, p99 within 2x or 1 ms, live first bytes within 10 ms, and no retained Writer permits two seconds after disconnect. Treat RSS as process growth, not allocator accounting. Investigate missed limits with a simpler exchange before changing the public handler contract.

Run `cargo build --locked --release -p seda-bench` and `python3 benchmarks/live_compare.py`. The driver rotates server order. Each trial sends 16,000 small requests, 16,000 pages with 50 rows and 400 healthy live requests. Two batches of 32 reconnects share the server with 48 slow readers. The live samples measure time to the first complete comment. The workload generates board and chat markup rather than running a database, model or shared Relay. The small response is a common transport control.

On an Apple M4 Pro with nightly Rust, the M11 working tree based on `3e967d2` met the median budgets. Values below are medians. Each latency pair is p50 and p99 in microseconds. The final columns give peak RSS growth per slow reader and server CPU time for the combined page and stream process.

| Shape | Server | Small µs | Small req/s | 50 rows µs | Page req/s | Live µs | Live req/s | KiB | CPU s |
| --- | --- | --- | ---: | --- | ---: | --- | ---: | ---: | ---: |
| Board | Writer | 70, 295 | 167513 | 100, 527 | 127391 | 303, 942 | 384 | 106 | 0.46 |
| Board | Owned | 99, 226 | 144966 | 138, 497 | 105470 | 214, 587 | 383 | 91 | 0.45 |
| Board | Hyper | 85, 217 | 157516 | 126, 417 | 119747 | 159, 407 | 384 | 90 | 0.34 |
| Chat | Writer | 112, 283 | 136765 | 103, 536 | 118195 | 327, 660 | 383 | 108 | 0.53 |
| Chat | Owned | 81, 240 | 159869 | 135, 441 | 115796 | 183, 720 | 385 | 91 | 0.27 |
| Chat | Hyper | 102, 248 | 150154 | 126, 284 | 123811 | 184, 387 | 384 | 90 | 0.29 |

Writer page rates ranged from 98,700 to 129,659 for board and 108,527 to 123,005 for chat. One board live p99 reached 1.04 ms. All mixed trials returned to zero tasks excluding the probe. Writer restored all 64 permits. The fixed cadence limits live throughput. Do not infer a production speedup. The extra queue memory and CPU buy early handoff and bounded cancellation. Keep owned responses for directly polled bodies. Reopen if repeated median trials miss budget or a service needs fewer allocations.

`tests/supervision.rs` holds the handler behind a barrier after a short reply. `tests/live.rs` does the same after the first comment. `tests/ui/write_twice.rs` checks the consuming signature.
