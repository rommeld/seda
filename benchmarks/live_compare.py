"""Run after cargo build --locked --release -p seda-bench."""

import os
import re
import statistics
import subprocess
from collections import defaultdict

cases = [("writer", "--writer"), ("owned", "--owned"), ("owned", "--hyper")]
results = defaultdict(list)
for trial in range(3):
    for app in ("board", "chat"):
        for binary, mode in cases[trial:] + cases[:trial]:
            samples = []
            for rows in ("0", "50"):
                text = subprocess.check_output(
                    ["target/release/measure", "target/release/" + binary, mode],
                    env=dict(os.environ, SEDA_CASE=app, SEDA_ROWS=rows),
                    text=True,
                )
                print(trial, app, mode, rows, text, flush=True)
                for line in text.splitlines():
                    if line.startswith("/rooms"):
                        samples.extend(
                            map(
                                float,
                                re.findall(
                                    r"(?:=| )([0-9.]+) (?:us|req/s)",
                                    line.split(": ")[1],
                                ),
                            )
                        )
            samples.append(int(re.search(r"growth=(\d+)", text)[1]) / 48)
            times = text.split("server CPU ")[1].strip().split(":")
            samples.append(sum(float(t) * 60**i for i, t in enumerate(reversed(times))))
            results[app, mode].append(samples)

for key, trials in results.items():
    print(
        *key,
        " ".join(
            f"{statistics.median(v):g}({min(v):g}-{max(v):g})" for v in zip(*trials)
        ),
    )
