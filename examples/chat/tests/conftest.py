import json
import os
import subprocess
import time
from pathlib import Path

import pytest


@pytest.fixture(scope="session")
def base_url(tmp_path_factory):
    root = Path(__file__).resolve().parents[3]
    build = subprocess.run(
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "seda-chat",
            "--message-format=json-render-diagnostics",
        ],
        cwd=root,
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    executable = next(
        artifact["executable"]
        for line in build.stdout.splitlines()
        if (artifact := json.loads(line)).get("reason") == "compiler-artifact"
        and artifact["target"]["name"] == "seda-chat"
        and artifact.get("executable")
    )
    log_path = tmp_path_factory.mktemp("chat") / "server.log"
    with log_path.open("w") as log, subprocess.Popen(
        [executable],
        cwd=root,
        env={**os.environ, "SEDA_CHAT_PORT": "0"},
        stdout=log,
        stderr=subprocess.STDOUT,
    ) as server:
        try:
            deadline = time.monotonic() + 10
            while server.poll() is None and time.monotonic() < deadline:
                for line in log_path.read_text().splitlines():
                    if line.startswith("Chat rooms: ") and line.endswith("/rooms"):
                        yield line.removeprefix("Chat rooms: ").removesuffix("/rooms")
                        return
                time.sleep(0.05)
            pytest.fail(f"Chat server failed to start:\n{log_path.read_text()}")
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


@pytest.fixture(scope="session")
def browser_type_launch_args(browser_type_launch_args, browser_name):
    if browser_name == "chromium" and (chromium := os.environ.get("CHROMIUM")):
        return {**browser_type_launch_args, "executable_path": chromium}
    return browser_type_launch_args
