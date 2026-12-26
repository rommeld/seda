"""Produce sanitized, unpublished notes for a separately verified source revision."""

import json
import math
import re
import statistics
import sys
from pathlib import Path
from stage import PUBLIC, VERSION


def number(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def count(value):
    return type(value) is int and value >= 0


def validate(row, revision, viewers, offers):
    if row.get('revision') != revision:
        raise ValueError('missing or mismatched benchmark revision')
    if ('incomplete' in row or row['errors'] != [] or
            not all(count(row[k]) for k in ('rep','n','offered','accepted','missed','drain_deliveries')) or
            not 0 < row['n'] <= viewers*offers or row['drain_deliveries'] > row['n'] or
            row['offered'] != offers or row['accepted'] != offers or
            row['missed'] + row['n'] != viewers * offers):
        raise ValueError('inconsistent delivery accounting')
    if not all(number(row[k]) for k in ('p50','p95','p99','cpu','rss')) or not row['p50'] <= row['p95'] <= row['p99']:
        raise ValueError('invalid latency or resource sample')
    if row['mode'] != 'disabled':
        if any(not count(row['pool'][k]) or row['pool'][k] for k in ('streams','producers','frames','bytes')):
            raise ValueError('invalid teardown')
        sample = row['metrics']['chat.patch.size kind=timeline']
        if not count(sample['n']) or not sample['n'] or not number(sample['sum']) or sample['sum'] <= 0:
            raise ValueError('invalid patch sample')
    if row['name'] == 'stalled':
        if row['pressure'] not in ('confirmed','inconclusive'):
            raise ValueError('invalid pressure outcome')
        if row['pressure']=='confirmed':
            if not count(row['slow_send_timeouts']) or row['slow_send_timeouts'] != 1:
                raise ValueError('missing slow-send evidence')
            if row['mode'] != 'disabled' and (not number(row['max_wait_seconds']) or row['max_wait_seconds'] <= 0.1):
                raise ValueError('unconfirmed wait')


def evidence():
    report = json.loads(Path(sys.argv[1]).read_text())
    revision = report['revision']
    if not re.fullmatch('[0-9a-f]{40}',revision) or report['packages'].keys()!=PUBLIC:
        raise ValueError('invalid candidate revision or package set')
    for package in report['packages'].values():
        if package['version']!=VERSION or not re.fullmatch('[0-9a-f]{64}',package['sha256']):
            raise ValueError('incorrect version or checksum')
    rows=[json.loads(line) for line in Path(sys.argv[2]).read_text().splitlines()]
    expected={(case,mode,rep) for case in cases for mode in modes for rep in range(3)}
    for row in rows:
        key=(row['name'],row['mode'],row['rep'])
        if key not in expected:
            raise ValueError('duplicate or unexpected trial')
        expected.remove(key)
        validate(row,revision,*cases[row['name']])
    if expected:
        raise ValueError('missing trial')
    return report, rows


cases = {'small':(2,2),'medium':(10,10),'large':(50,20),'stalled':(49,20),'churn':(50,10)}
modes=('disabled','local','otlp')
try:
    report,rows=evidence()
except (KeyError,AttributeError,TypeError,ValueError,OverflowError) as error:
    raise SystemExit(f'Invalid release evidence: {error}') from None
revision = report["revision"]
source = f"https://github.com/rommeld/seda/blob/{revision}"
version = report["packages"]["seda-web"]["version"]
watch = "https://github.com/rommeld/seda/blob/1c241caece745528a5de65da274f6aa1dae2cc0d/benchmarks/live.md"
missed=sum(r['missed'] for r in rows)
pressure=sum(r['name']=='stalled' and r.get('pressure')=='confirmed' for r in rows)
drain=sum(r['drain_deliveries'] for r in rows)
notes=[]
if missed or pressure!=9:
    notes.append('**Review required. Do not publish: missed deliveries or unconfirmed pressure.**\n')
notes.append(f"""# Seda {version} (unpublished draft)

After registry publication, add `seda = {{ package = "seda-web", version = "={version}" }}`.
Use the [first live page]({source}/README.md) with Rust 1.95 or later. Run `cargo run` and open `http://127.0.0.1:8082/desk`.
The preview targets Apple Silicon macOS. Other platforms need separate validation. The library has no optional features and makes no 1.0 compatibility promise.

Run the [board]({source}/examples/board/README.md) and [chat]({source}/examples/chat/verification.md) from the matching source. Board state and Relay notifications are process-local. Chat stores history in SQLite. Applications own subscribers. Only chat offers the optional `otlp` feature. See the [signal catalog]({source}/docs/decisions/telemetry.md) and [API decisions]({source}/docs/decisions/board.md).

## Healthy socket observations

Compare the [watch reference]({watch}) with the [Relay workload]({source}/benchmarks/live.py) at `{revision}`. Both used Apple M4 Pro, current-thread Tokio, loopback HTTP, human-only posts and full sampling in OTLP mode. Watch used two trials. Relay used three. Each trial warms up for one second and measures two. Small, medium and large offer 1, 5 and 10 posts per second to 2, 10 and 50 viewers with 10, 100 and 1,000 seeded rows. Stalled pauses one large viewer. Churn replaces one of 50 viewers per second at 5 posts per second with 100 rows.

Values average trial percentiles from submit to complete matching SSE event for received updates only. Missing observations do not contribute to latency. Spread is half the p99 range. Delta is against disabled within each workload. CPU includes process startup and teardown. RSS is mean peak MiB. Patch is mean timeline bytes including initial snapshots. A dash means not observed.

| Case | Mode | Offered posts | Deliveries | Missed | Patch | p50 / p95 / p99 ms | Spread | Delta ms | CPU s | RSS MiB |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|""")
for case in cases:
    for mode in modes:
        group = [r for r in rows if (r["name"], r["mode"]) == (case, mode)]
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
        notes.append(
            f"| {case} | {mode} | {sum(r['offered'] for r in group)} | {sum(r['n'] for r in group)} | {sum(r['missed'] for r in group)} | {patch} | {p50:.2f} / {p95:.2f} / {p99:.2f} | {spread:.2f} | {p99 - baseline:+.2f} | {cpu:.2f} | {rss:.2f} |"
        )
notes.append(f"""
Missed healthy deliveries: {missed}. Confirmed pressure in {pressure} of nine stalled trials. Instrumented runs ended with zero streams, producers, frames and queued bytes. No browser visibility timing is included.

{drain} deliveries arrived in the one-second grace period after load stopped. The stalled HTTP/2 stream withholds window updates after 1 KiB. Confirmation requires one Writer timeout and, when instrumented, a wait longer than one update interval. This differs from the original paused HTTP/1 reader.

Watch large local p99 was 83.75 ms with about 1,016 rows and 175,594 bytes. Relay renders at most 100 rows. This compares the combined implementation and smaller payload, not Relay alone. Short trials, shared submissions, runtime changes and machine noise limit precision. Negative deltas do not establish speedups.

## Staging checksums
""")
for name, pkg in report["packages"].items():
    notes.append(f"* `{name}` {pkg['version']}: `{pkg['sha256']}`")
print('\n'.join(notes))
