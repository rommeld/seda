"""Produce sanitized, unpublished notes for a separately verified source revision."""

import json
import re
import sys
from pathlib import Path
from stage import PUBLIC, VERSION


def evidence():
    report = json.loads(Path(sys.argv[1]).read_text())
    revision = report['revision']
    if not re.fullmatch("[0-9a-f]{40}", revision) or report["packages"].keys() != PUBLIC:
        raise ValueError('invalid candidate revision or package set')
    for package in report['packages'].values():
        if package["version"] != VERSION or not re.fullmatch('[0-9a-f]{64}', package['sha256']):
            raise ValueError('incorrect version or checksum')
    return report


try:
    report = evidence()
except (KeyError, AttributeError, TypeError, ValueError) as error:
    raise SystemExit(f"Invalid release evidence: {error}") from None

revision = report["revision"]
source = f"https://github.com/rommeld/seda/blob/{revision}"
version = report["packages"]["seda-web"]["version"]
print(f"""# Seda {version} (unpublished draft)

After registry publication, add `seda = {{ package = "seda-web", version = "={version}" }}`.
Use the [first live page]({source}/README.md) with Rust 1.95 or later. Run `cargo run` and open `http://127.0.0.1:8082/desk`.
The preview targets Apple Silicon macOS. Other platforms need separate validation. The library has no optional features and makes no 1.0 compatibility promise.

Run the [board]({source}/examples/board/README.md) from the matching source. Board state and Relay notifications are process-local. Applications own subscribers.

## Staging checksums
""")
for name, pkg in report["packages"].items():
    print(f"* `{name}` {pkg['version']}: `{pkg['sha256']}`")
