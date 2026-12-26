"""Install reviewed archives from the loopback index, without workspace paths."""

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import tomllib
from functools import partial
from http.server import ThreadingHTTPServer
from pathlib import Path

from playwright.sync_api import expect, sync_playwright
from stage import INDEX, PUBLIC, VERSION, Registry, digest, require, run


def build(project, toolchain, report):
    commands = ["cargo", "+" + toolchain]
    run(project, *commands, "build")
    metadata = json.loads(
        run(project, *commands, "metadata", "--locked", "--format-version", "1")
    )
    lock = tomllib.loads((project / "Cargo.lock").read_text())
    for packages in [metadata["packages"], lock["package"]]:
        selected = [p for p in packages if p["name"] in PUBLIC]
        require(
            len(selected) == len(PUBLIC) and {p["name"] for p in selected} == PUBLIC,
            "missing or duplicate crates",
        )
        for package in selected:
            require(
                package["version"] == VERSION and package.get("source") == INDEX,
                "unexpected source: " + str(package.get("source")),
            )
            if "checksum" in package:
                require(
                    package["checksum"]
                    == report["packages"][package["name"]]["sha256"],
                    "checksum mismatch",
                )
    print(toolchain, project.name, "verified registry closure", flush=True)


def first(out, report, toolchain):
    project = out / ("first-" + toolchain)
    (project / "src").mkdir(parents=True)
    readme = (out / "source/README.md").read_text()
    dependencies = (
        readme.split("```toml\n")[1]
        .split("```")[0]
        .replace('package = "seda-web"', 'package = "seda-web", registry = "stage"')
    )
    (project / "Cargo.toml").write_text(
        '[package]\nname="desk"\nversion="0.0.0"\nedition="2024"\n[dependencies]\n'
        + dependencies
    )
    (project / "src/main.rs").write_text(readme.split("```no_run\n")[1].split("```")[0])
    build(project, toolchain, report)
    tree = run(
        project, "cargo", "+" + toolchain, "tree", "--locked", "-e", "features,no-dev"
    )
    require(
        not any(
            dep in tree for dep in ["seda-chat", "reqwest", "sqlx", "opentelemetry"]
        ),
        "application dependency",
    )
    (project / "features.txt").write_text(tree)
    run(project, "cargo", "+" + toolchain, "doc", "--locked")
    with (
        sync_playwright() as pw,
        subprocess.Popen([project / "target/debug/desk"], cwd=project) as server,
    ):
        try:
            browser = pw.chromium.launch()
            page = browser.new_page()
            response = page.goto("http://127.0.0.1:8082/desk")
            require(
                response.headers["cache-control"] == "no-store"
                and server.poll() is None,
                "scope or bind failure",
            )
            expect(page.locator("output")).to_have_text("Connected")
            page.get_by_role("button", name="Open item").click()
            expect(page.locator("body")).to_have_text("Item 7")
            browser.close()
        finally:
            server.send_signal(signal.SIGINT)
            try:
                require(server.wait(5) == 0, "desk exit")
            except subprocess.TimeoutExpired:
                server.kill()
                raise


def examples(out, report):
    root = out / "apps"
    shutil.copytree(out / "source/examples", root / "examples")
    shutil.copytree(out / "source/benchmarks", root / "benchmarks")
    workspace = (
        (out / "source/Cargo.toml")
        .read_text()
        .split("[workspace.lints.clippy]")[1]
        .split("[package]")[0]
    )
    (root / "Cargo.toml").write_text(
        '[workspace]\nresolver="3"\nmembers=["examples/board","examples/chat"]\n[workspace.lints.clippy]'
        + workspace
    )
    for app in ("board", "chat"):
        path = root / "examples" / app / "Cargo.toml"
        text = (
            path.read_text()
            .replace('path = "../.."', f'version = "={VERSION}", registry = "stage"')
            .replace(
                'path = "../../crates/seda-writer"',
                f'version = "={VERSION}", registry = "stage"',
            )
        )
        require("path =" not in text, "path dependency")
        path.write_text(text)
    os.environ["RUSTUP_TOOLCHAIN"] = "nightly"
    build(root, "nightly", report)
    failure = subprocess.run(
        ["target/debug/seda-chat"],
        cwd=root,
        env=dict(
            os.environ,
            SEDA_CHAT_PORT="0",
            SEDA_CHAT_DB=str(root / "disabled.db"),
            SEDA_TELEMETRY="otlp",
        ),
        capture_output=True,
        timeout=10,
    )
    require(
        failure.returncode != 0 and b"requires feature otlp" in failure.stderr,
        "missing OTLP feature diagnostic",
    )
    subprocess.run([sys.executable, "examples/board/verify.py"], cwd=root, check=True)
    subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "tests/test_siblings.py::test_room_42"],
        cwd=root / "examples/chat",
        check=True,
    )
    run(root, "cargo", "build", "--locked", "-p", "seda-chat", "--features", "otlp")
    subprocess.run(
        [sys.executable, "benchmarks/live_signals.py", "target/debug/seda-chat"],
        cwd=root,
        check=True,
    )


if __name__ == "__main__":
    out = Path(sys.argv[1]).resolve()
    report = json.loads((out / "report.json").read_text())
    require(digest(out / "source/Cargo.lock") == report["lock"], "stale workspace lock")
    for name in PUBLIC:
        require(
            digest(out / "index/archives" / f"{name}-{VERSION}.crate")
            == report["packages"][name]["sha256"],
            "unreviewed archive",
        )
    for key in list(os.environ):
        if key.startswith(("CARGO_", "RUSTFLAGS", "OTEL_", "SEDA_")):
            del os.environ[key]
    home = out / "consumer-home"
    home.mkdir()
    os.environ["CARGO_HOME"] = str(home)
    (home / "config.toml").write_text(f'[registries.stage]\nindex = "{INDEX}"\n')
    with ThreadingHTTPServer(
        ("127.0.0.1", 39137), partial(Registry, directory=str(out / "index"))
    ) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        for version in ("1.95.0", "stable"):
            first(out, report, version)
        examples(out, report)
        server.shutdown()
