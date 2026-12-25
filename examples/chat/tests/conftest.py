import json
import os
import signal
import subprocess
from pathlib import Path
from select import select

import pytest


@pytest.fixture(scope="session")
def chat_binary():
    root = Path(__file__).resolve().parents[3]
    build = subprocess.run(
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "seda-chat",
            "--features",
            "browser-tests",
            "--message-format=json-render-diagnostics",
        ],
        cwd=root,
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    return next(
        artifact["executable"]
        for line in build.stdout.splitlines()
        if (artifact := json.loads(line)).get("reason") == "compiler-artifact"
        and artifact["target"]["name"] == "seda-chat"
        and artifact.get("executable")
    )


@pytest.fixture
def chat_url(chat_binary, output_path, tmp_path, request):
    log_path = Path(output_path) / "server.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "SEDA_CHAT_PORT": "0", "SEDA_CHAT_DB": str(tmp_path / "chat.sqlite")}
    env.pop("SEDA_TEST_MISS_FIRST_TWO", None)
    env["SEDA_CHAT_PROVIDER"] = "gated"
    smoke = getattr(request, "param", None) == "ollama"
    if smoke:
        env.update(SEDA_CHAT_PROVIDER="ollama", SEDA_OLLAMA_ADDR="127.0.0.1:11434", SEDA_TELEMETRY="local")
        env.pop("SEDA_TEST_DELAY", None)
    if getattr(request, "param", None) == "miss-first-two":
        env["SEDA_TEST_MISS_FIRST_TWO"] = "1"
    with log_path.open("w") as log, subprocess.Popen(
        [chat_binary],
        env=env,
        stdout=subprocess.PIPE,
        stderr=log,
        text=True,
    ) as server:
        try:
            if not select([server.stdout], [], [], 10)[0]:
                pytest.fail(f"Chat startup timed out: {log_path}")
            line = server.stdout.readline().strip()
            print(line, file=log, flush=True)
            if not (line.startswith("Chat rooms: ") and line.endswith("/rooms")):
                pytest.fail(f"Chat server failed to start:\n{log_path.read_text()}")
            yield line.removeprefix("Chat rooms: ").removesuffix("/rooms")
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
    if smoke:
        metrics = json.loads(log_path.read_text().splitlines()[-1])["metrics"]
        for stage, clock in [("queue", "wall"), ("first", "monotonic"), ("attempt", "monotonic")]:
            sample = metrics.get(f"chat.agent.{stage}.duration kind={clock}")
            print(stage, "seconds", sample["sum"] if sample else "unavailable")
            assert sample and sample["n"] == 1


@pytest.fixture
def browser_context_args(chat_url, request):
    return {
        "base_url": chat_url,
        "java_script_enabled": request.node.get_closest_marker("live_chat") is not None,
        "service_workers": "block",
        "locale": "en-US",
        "timezone_id": "UTC",
    }


@pytest.fixture
def new_context(new_context, chat_url):
    def profile(intercept=None):
        context = new_context()
        new_page = context.new_page

        def restrict(page):
            session = page.context.new_cdp_session(page)

            def check(event):
                params = {"requestId": event["requestId"]}
                if not event["request"]["url"].startswith(chat_url + "/"):
                    session.send("Fetch.failRequest", {**params, "errorReason": "BlockedByClient"})
                elif not intercept or not intercept(session, event):
                    session.send("Fetch.continueRequest", params)

            # Unlike Playwright routes, Chromium pauses each redirect hop.
            session.on("Fetch.requestPaused", check)
            session.send("Fetch.enable")

        def guarded_page():
            page = new_page()
            restrict(page)
            return page

        context.new_page = guarded_page
        return context

    return profile


def pytest_addoption(parser):
    parser.addoption("--reverse", action="store_true", help="Reverse chat test order")


def pytest_collection_modifyitems(config, items):
    if config.getoption("--reverse"):
        items.reverse()
