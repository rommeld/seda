"""Exercise the release binary with loopback-only model and OTLP fixtures."""

import http.client
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
from contextlib import closing, contextmanager, ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlencode

from playwright.sync_api import sync_playwright, expect


class Dependency(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        data = self.rfile.read(int(self.headers["content-length"]))
        if self.path == "/api/chat":
            self.server.prompts.append(data)
            if self.server.unavailable:
                self.send_error(503)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"message":{"content":"partial"},"done":false}\n')
            self.server.release.wait(30)
            try:
                self.wfile.write(
                    b'{"message":{"content":" end"},"done":true,"done_reason":"stop"}\n'
                )
            except OSError:
                pass
            return
        if self.server.secret.encode() in data or b"private-marker" in data:
            self.server.leak.set()
        if self.server.stall.is_set():
            self.server.blocked.set()
            time.sleep(1)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/x-protobuf")
        self.send_header("Content-Length", "0")
        self.end_headers()
        self.server.fresh.set()


@contextmanager
def chat(root, dep):
    address = f"127.0.0.1:{dep.server_port}"
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("OTEL_", "SEDA_")) and not k.lower().endswith("_proxy")
    }
    env.update(
        SEDA_CHAT_PORT="0",
        SEDA_CHAT_DB=str(root / "chat.db"),
        SEDA_CHAT_ORIGIN="https://fixture.test",
        SEDA_CHAT_PROXY_KEY=dep.secret,
        SEDA_CHAT_PROVIDER="ollama",
        SEDA_OLLAMA_ADDR=address,
        SEDA_TELEMETRY="otlp",
        SEDA_CHAT_DASHBOARD="1",
        OTEL_EXPORTER_OTLP_ENDPOINT="http://" + address,
        OTEL_METRIC_EXPORT_INTERVAL="250",
    )
    with (
        tempfile.TemporaryFile(mode="w+") as log,
        subprocess.Popen(
            ["target/release/seda-chat"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        ) as proc,
    ):
        try:
            line = proc.stdout.readline()
            assert "http://" in line, "build the release binary with --features otlp"
            yield proc, line.split("http://")[1].split("/")[0], log
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(5)


def member(browser, addr, dep, name):
    headers = {
        "X-Chat-Key": dep.secret,
        "X-Chat-Principal": name,
        "Origin": "https://fixture.test",
    }
    with closing(http.client.HTTPConnection(addr, timeout=5)) as client:
        client.request("POST", "/rooms/session", headers=headers)
        response = client.getresponse()
        assert response.status == 303
        cookie = response.getheader("set-cookie").split(";")[0]
    context = browser.new_context(
        extra_http_headers={k: v for k, v in headers.items() if k != "Origin"}
    )
    context.add_cookies(
        [dict(name="chat", value=cookie.split("=")[1], url="http://" + addr)]
    )
    page = context.new_page()
    page.goto("http://" + addr + "/rooms/42")
    expect(page.locator("#connection")).to_have_text("Current")
    return page, {**headers, "Cookie": cookie}


def send(addr, headers, csrf, text, agents=()):
    body = urlencode(
        dict(
            csrf=csrf,
            submission_key=secrets.token_hex(16),
            message=text,
            agent_id=agents,
        ),
        doseq=True,
    )
    with closing(http.client.HTTPConnection(addr, timeout=5)) as client:
        client.request(
            "POST",
            "/rooms/42/messages",
            body,
            {**headers, "Content-Type": "application/x-www-form-urlencoded"},
        )
        return client.getresponse().status


def probe(addr):
    with closing(http.client.HTTPConnection(addr, timeout=2)) as client:
        client.request("GET", "/health/ready")
        assert client.getresponse().status == 200


def startup(root, dep):
    db = root / "invalid.db"
    env = dict(
        os.environ,
        SEDA_CHAT_PORT="0",
        SEDA_CHAT_DB=str(db),
        SEDA_CHAT_PROVIDER="fake",
        SEDA_TELEMETRY="disabled",
    )
    for key, value in [
        ("SEDA_CHAT_PROVIDER_QUEUE", "0"),
        ("SEDA_CHAT_DRAIN_SECONDS", "-1"),
        ("SEDA_CHAT_PORT", "65536"),
        ("SEDA_CHAT_ORIGIN", "http://example.invalid"),
    ]:
        result = subprocess.run(
            ["target/release/seda-chat"],
            env={
                **env,
                key: value,
                "SEDA_CHAT_PROXY_KEY": dep.secret,
                "SEDA_CHAT_ORIGIN": value
                if key == "SEDA_CHAT_ORIGIN"
                else "https://fixture.test",
            },
            capture_output=True,
            timeout=5,
        )
        assert (
            result.returncode != 0
            and not db.exists()
            and dep.secret.encode() not in result.stderr
        )
    with closing(socket.socket()) as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        result = subprocess.run(
            ["target/release/seda-chat"],
            env={**env, "SEDA_CHAT_PORT": str(busy.getsockname()[1])},
            capture_output=True,
            timeout=5,
        )
        assert result.returncode != 0 and db.exists()
    with closing(sqlite3.connect(db, timeout=0)) as check:
        check.execute("BEGIN EXCLUSIVE")
        check.rollback()
    print("startup validation and bind failure cleanup passed")


def stop(proc, log):
    start = time.monotonic()
    proc.terminate()
    proc.terminate()
    assert proc.wait(30) == 0
    print("drain seconds", round(time.monotonic() - start, 3))
    log.seek(0)
    entries = [json.loads(line) for line in log if line.startswith("{")]
    summary = next(e for e in entries if "pool" in e)
    assert not summary["relay"]["subscriptions"]
    assert all(
        summary["pool"][k] == 0 for k in ("streams", "producers", "frames", "bytes")
    )
    return next(e for e in entries if "export_loss_signals" in e)


def wait_alarm(log, name, expected, after):
    deadline = time.monotonic() + 7
    while time.monotonic() < deadline:
        data = os.pread(log.fileno(), 2**20, after)
        for line in data.split(b"\n")[:-1]:
            after += len(line) + 1
            if line.startswith(b"{"):
                dashboard = json.loads(line).get("dashboard", {})
                if dashboard.get(name) is expected:
                    assert dashboard["storage_ok"]
                    print(
                        name,
                        expected,
                        "queue",
                        dashboard["queue_depth"],
                        "loss",
                        dashboard["export_loss"],
                    )
                    return after
        time.sleep(0.05)
    raise AssertionError(f"{name} did not reach {expected}")


def outages(root, browser, dep):
    with chat(root, dep) as (proc, addr, log):
        alice, headers = member(browser, addr, dep, "Alice")
        bob, _ = member(browser, addr, dep, "Bob")
        csrf = alice.locator("#composer input[name=csrf]").input_value()
        dep.unavailable = True
        assert send(addr, headers, csrf, "unavailable", [8]) == 303
        expect(bob.locator("#timeline li").last.locator("span")).to_have_text("Failed")
        dep.unavailable = False
        dep.release.clear()
        assert send(addr, headers, csrf, "hold", [8, 9]) == 303
        expect(bob.get_by_text("partial", exact=True)).to_have_count(2)
        for i in range(8):
            assert send(addr, headers, csrf, f"queued {i}", [8, 9]) == 303
        assert send(addr, headers, csrf, "refused", [8, 9]) == 422
        offset = wait_alarm(log, "capacity_alarm", True, 0)
        assert len(dep.prompts) == 3
        probe(addr)
        assert send(addr, headers, csrf, "humans only") == 303
        expect(bob.get_by_text("humans only", exact=True)).to_be_visible()
        expect(bob.get_by_text("refused")).to_have_count(0)
        dep.release.set()
        expect(bob.get_by_text("partial end", exact=True)).to_have_count(
            18, timeout=15000
        )
        assert len(dep.prompts) == 19
        offset = wait_alarm(log, "capacity_alarm", False, offset)
        print("provider refusal and recovery passed")
        dep.stall.set()
        assert dep.blocked.wait(3)
        for _ in range(700):
            probe(addr)
        assert send(addr, headers, csrf, "private-marker", [8]) == 303
        expect(bob.get_by_text("private-marker")).to_be_visible()
        expect(bob.get_by_text("partial end", exact=True)).to_have_count(19)
        offset = wait_alarm(log, "export_alarm", True, offset)
        dep.fresh.clear()
        dep.stall.clear()
        probe(addr)
        assert dep.fresh.wait(5)
        wait_alarm(log, "export_alarm", False, offset)
        for page in [alice, bob]:
            page.context.close()
        loss = stop(proc, log)
        print("collector recovered", loss)
        assert (
            loss["span_queue_drop_signals"]
            and loss["export_loss_signals"]
            and not dep.leak.is_set()
        )


def restart(root, browser, dep, abrupt):
    dep.prompts.clear()
    dep.blocked.clear()
    with chat(root, dep) as (proc, addr, log), ExitStack() as stack:
        alice, headers = member(browser, addr, dep, "Alice")
        csrf = alice.locator("#composer input[name=csrf]").input_value()
        assert send(addr, headers, csrf, "finished", [8]) == 303
        expect(alice.get_by_text("partial end", exact=True)).to_have_count(1)
        dep.release.clear()
        assert send(addr, headers, csrf, "running", [8, 9]) == 303
        expect(alice.get_by_text("partial", exact=True)).to_have_count(2)
        assert send(addr, headers, csrf, "waiting", [9]) == 303
        expect(alice.get_by_text("Queued", exact=True)).to_have_count(1)
        if abrupt:
            proc.kill()
            proc.wait(5)
        else:
            stack.enter_context(
                closing(
                    socket.create_connection(("127.0.0.1", int(addr.split(":")[1])))
                )
            )
            for flag, protocol in [
                ("--http1.1", b"HTTP/1.1"),
                ("--http2-prior-knowledge", b"HTTP/2"),
            ]:
                reader = stack.enter_context(
                    subprocess.Popen(
                        [
                            "curl",
                            "-sN",
                            "--noproxy",
                            "*",
                            flag,
                            "-i",
                            "-K",
                            "-",
                            f"http://{addr}/rooms/42/live",
                        ],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                    )
                )
                stack.callback(reader.kill)
                reader.stdin.write(
                    "".join(
                        f'header = "{k}: {v}"\n' for k, v in headers.items()
                    ).encode()
                )
                reader.stdin.close()
                assert reader.stdout.readline().startswith(protocol + b" 200")
            dep.stall.set()
            assert dep.blocked.wait(3)
            stop(proc, log)
            dep.stall.clear()
        alice.context.close()
    dep.release.set()
    assert len(dep.prompts) == 3
    with chat(root, dep) as (proc, addr, log):
        alice, headers = member(browser, addr, dep, "Alice")
        bob, _ = member(browser, addr, dep, "Bob")
        for page in [alice, bob]:
            expect(page.get_by_text("partial end", exact=True)).to_have_count(2)
            expect(page.get_by_text("Interrupted", exact=True)).to_have_count(2)
            expect(page.get_by_text("partial", exact=True)).to_have_count(2)
        assert len(dep.prompts) == 4
        form = alice.get_by_text("Retry", exact=True).first.locator("..")
        action = form.get_attribute("action")
        fields = form.evaluate("el => Object.fromEntries(new FormData(el))")
        for _ in range(2):
            with closing(http.client.HTTPConnection(addr, timeout=5)) as client:
                client.request(
                    "POST",
                    action,
                    urlencode(fields),
                    {**headers, "Content-Type": "application/x-www-form-urlencoded"},
                )
                assert client.getresponse().status == 303
        expect(bob.get_by_text("partial end", exact=True)).to_have_count(3)
        assert len(dep.prompts) == 5 and dep.prompts[-1] in dep.prompts[1:3]
        with closing(sqlite3.connect(root / "chat.db")) as db:
            assert db.execute(
                "SELECT count(*) FROM runs WHERE predecessor IS NOT NULL"
            ).fetchone() == (1,)
        for page in [alice, bob]:
            page.context.close()
        stop(proc, log)
        print("restart passed", "abrupt" if abrupt else "graceful")


if __name__ == "__main__":
    with (
        ThreadingHTTPServer(("127.0.0.1", 0), Dependency) as dep,
        sync_playwright() as pw,
    ):
        dep.secret = secrets.token_hex(32)
        dep.prompts = []
        dep.unavailable = False
        dep.stall, dep.release, dep.blocked, dep.fresh, dep.leak = [
            threading.Event() for _ in range(5)
        ]
        dep.release.set()
        threading.Thread(target=dep.serve_forever, daemon=True).start()
        browser = pw.chromium.launch()
        with tempfile.TemporaryDirectory() as directory:
            startup(Path(directory), dep)
        for abrupt in [False, True]:
            with tempfile.TemporaryDirectory() as directory:
                restart(Path(directory), browser, dep, abrupt)
        dep.prompts.clear()
        dep.blocked.clear()
        with tempfile.TemporaryDirectory() as directory:
            outages(Path(directory), browser, dep)
        browser.close()
        dep.shutdown()
