"""Produce sanitized, unpublished notes for a separately verified source revision."""

import json
import statistics
import sys
from pathlib import Path

report = json.loads(Path(sys.argv[1]).read_text())
revision = report["revision"]
source = f"https://github.com/rommeld/seda/blob/{revision}"
version = report["packages"]["seda-web"]["version"]
watch = "https://github.com/rommeld/seda/blob/1c241caece745528a5de65da274f6aa1dae2cc0d/benchmarks/live.md"
rows = [json.loads(line) for line in Path(sys.argv[2]).read_text().splitlines()]
print(f"""# Seda {version} (unpublished draft)

After registry publication, add `seda = {{ package = "seda-web", version = "={version}" }}`.
Use the [first live page]({source}/README.md) with Rust 1.95 or later. Run `cargo run` and open `http://127.0.0.1:8082/desk`.
The preview targets Apple Silicon macOS. Other platforms need separate validation. The library has no optional features and makes no 1.0 compatibility promise.

Run the [board]({source}/examples/board/README.md) and [chat]({source}/examples/chat/verification.md) from the matching source. Board state and Relay notifications are process-local. Chat stores history in SQLite. Applications own subscribers. Only chat offers the optional `otlp` feature. See the [signal catalog]({source}/docs/decisions/telemetry.md) and [API decisions]({source}/docs/decisions/board.md).

## Healthy socket observations

Compare the [watch reference]({watch}) with the [Relay workload]({source}/benchmarks/live.py) at `{revision}`. Both used Apple M4 Pro, current-thread Tokio, loopback HTTP, human-only posts and full sampling in OTLP mode. Watch used two trials. Relay used three. Each trial warms up for one second and measures two. Small, medium and large offer 1, 5 and 10 posts per second to 2, 10 and 50 viewers with 10, 100 and 1,000 seeded rows. Stalled pauses one large viewer. Churn replaces one of 50 viewers per second at 5 posts per second with 100 rows.

Values average trial percentiles from submit to complete matching SSE event. Spread is half the p99 range. Delta is against disabled within each workload. CPU includes process startup and teardown. RSS is mean peak MiB. Patch is mean timeline bytes including initial snapshots. A dash means not observed.

| Case | Mode | Offered posts | Deliveries | Missed | Patch | p50 / p95 / p99 ms | Spread | Delta ms | CPU s | RSS MiB |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|""")
pressure = 0
for case in ("small", "medium", "large", "stalled", "churn"):
    for mode in ("disabled", "local", "otlp"):
        group = [r for r in rows if (r["name"], r["mode"]) == (case, mode)]
        if sorted(r["rep"] for r in group) != [0, 1, 2] or any(
            "incomplete" in r or r["errors"] or r["missed"] or not r["n"] for r in group
        ):
            raise SystemExit(
                f"Incomplete or missed deliveries: {case} {mode}. Do not use partial draft."
            )
        if mode != "disabled" and any(
            r["pool"][k]
            for r in group
            for k in ("streams", "producers", "frames", "bytes")
        ):
            raise SystemExit("nonzero teardown")
        pressure += sum(r.get("pressure") == "confirmed" for r in group)
        patch = "-"
        if mode != "disabled":
            samples = [r["metrics"]["chat.patch.size kind=timeline"] for r in group]
            patch = round(sum(x["sum"] for x in samples) / sum(x["n"] for x in samples))
        p50, p95, p99, cpu, rss = [
            statistics.mean(r[k] for r in group)
            for k in ("p50", "p95", "p99", "cpu", "rss")
        ]
        if mode == "disabled":
            baseline = p99
        spread = (max(r["p99"] for r in group) - min(r["p99"] for r in group)) / 2
        print(
            f"| {case} | {mode} | {sum(r['offered'] for r in group)} | {sum(r['n'] for r in group)} | 0 | {patch} | {p50:.2f} / {p95:.2f} / {p99:.2f} | {spread:.2f} | {p99 - baseline:+.2f} | {cpu:.2f} | {rss:.2f} |"
        )
print(f"""
No failed trials or missed healthy revisions. Instrumented runs ended with zero streams, producers, frames and queued bytes. Pressure exceeded one update interval in {pressure} of nine stalled trials. Treat the rest as inconclusive. Disabled mode has no server measurements. There is no browser visibility timing here.

Watch large local p99 was 83.75 ms with about 1,016 rows and 175,594 bytes. Relay renders at most 100 rows. This compares the combined implementation and smaller payload, not Relay alone. Short trials, shared submissions, runtime changes and machine noise limit precision. Negative deltas do not establish speedups.

## Staging checksums
""")
for name, pkg in report["packages"].items():
    print(f"* `{name}` {pkg['version']}: `{pkg['sha256']}`")
