"""Disposable localhost mTLS proxy and browser rehearsal. Run from repository root."""

import http.client
import json
import os
import re
import secrets
import shutil
import sqlite3
import ssl
import subprocess
import tempfile
import threading
import time
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from playwright.sync_api import sync_playwright, expect


def issue(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, stderr=subprocess.PIPE)

    openssl(
        "req",
        "-new",
        "-x509",
        "-nodes",
        "-newkey",
        "rsa:2048",
        "-days",
        "1",
        "-subj",
        "/CN=Fixture",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "subjectKeyIdentifier=hash",
    )
    for name in ["localhost", "Alice", "Bob", "Eve"]:
        openssl(
            "req",
            "-new",
            "-nodes",
            "-newkey",
            "rsa:2048",
            "-subj",
            f"/CN={name}",
            "-keyout",
            name + ".key",
            "-out",
            "request",
        )
        (root / "extensions").write_text(
            "authorityKeyIdentifier=keyid:always\nsubjectKeyIdentifier=hash\n"
            + (
                "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n"
                if name == "localhost"
                else "extendedKeyUsage=clientAuth\n"
            )
        )
        openssl(
            "x509",
            "-req",
            "-in",
            "request",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "extensions",
            "-out",
            name + ".crt",
        )


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            # Chromium can discard speculative connections before the request.
            return

    def log_message(self, *_):
        pass

    def forward(self):
        self.close_connection = True
        if (
            self.headers.get("Transfer-Encoding")
            or len(self.headers.get_all("Content-Length", [])) > 1
        ):
            return self.send_error(400)
        size = int(self.headers.get("Content-Length", 0))
        if not 0 <= size <= 2**21:
            return self.send_error(413)
        allowed = [
            "Cookie",
            "Origin",
            "Datastar-Request",
            "Content-Type",
            "Range",
            "If-None-Match",
        ]
        if any(len(self.headers.get_all(k, [])) > 1 for k in allowed):
            return self.send_error(400)
        headers = {k: self.headers[k] for k in allowed if k in self.headers}
        headers["X-Chat-Key"] = self.server.secret
        headers["X-Chat-Principal"] = dict(self.connection.getpeercert()["subject"][0])[
            "commonName"
        ]
        with closing(
            http.client.HTTPConnection(self.server.upstream, timeout=40)
        ) as upstream:
            upstream.request(self.command, self.path, self.rfile.read(size), headers)
            response = upstream.getresponse()
            assert response.version == 11
            self.send_response(response.status)
            for name, value in response.getheaders():
                if name.lower() not in (
                    "transfer-encoding",
                    "connection",
                    "date",
                    "server",
                ):
                    self.send_header(name, value)
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                while chunk := response.read1(65536):
                    if self.path.split("?")[0].endswith("/live") and self.server.delay:
                        self.server.delayed += 1
                        time.sleep(self.server.delay)
                    self.wfile.write(chunk)
            except (BrokenPipeError, ConnectionResetError, http.client.IncompleteRead):
                return

    do_GET = do_POST = do_HEAD = forward


def dashboard(log, trials):
    log.seek(0)
    samples = {}
    for line in log:
        if not line.startswith("{"):
            continue
        fields = json.loads(line).get("fields", {})
        if "enqueue_seconds" in fields:
            samples.setdefault(fields["revision"], []).append(fields["enqueue_seconds"])
    log.seek(0)
    summary = next(
        entry
        for line in log
        if line.startswith("{") and "metrics" in (entry := json.loads(line))
    )
    for label, jobs in [
        ("HTTP and live delivery", False),
        ("Jobs and providers", True),
    ]:
        print(label, "samples / sum / maximum")
        for key, sample in summary["metrics"].items():
            if key.startswith("chat.agent.") == jobs:
                print(
                    key, sample["n"], round(sample["sum"], 5), round(sample["max"], 5)
                )
        print("diagnostics dropped", summary["diagnostics_dropped"])
    print("live resources at shutdown", summary["pool"])
    assert not any(
        summary["pool"][k] for k in ["streams", "producers", "frames", "bytes"]
    )
    assert len(trials) == 9
    enqueue = []
    for _, _, revision in trials:
        values = samples.get(revision, [])
        assert len(values) >= 3, "inconclusive: missing matched delivery"
        enqueue.append(max(values))
    print("matched enqueue maxima in seconds", enqueue)
    assert max(enqueue[3:]) < max(enqueue[:3]) + 0.1, (
        "inconclusive: server also delayed"
    )
    for i, label in enumerate(["socket", "visible"]):
        threshold = max(t[i] for t in trials[:3]) + 0.3
        assert (
            min(t[i] for t in trials[3:6]) > threshold > max(t[i] for t in trials[6:])
        ), f"inconclusive {label} delay"
        print(label, "delay alert fired and cleared")


def exercise(root, proxy, origin, browser, trials):
    def member(name):
        ctx = browser.new_context(
            ignore_https_errors=True,
            client_certificates=[
                dict(
                    origin=origin,
                    certPath=root / (name + ".crt"),
                    keyPath=root / (name + ".key"),
                )
            ],
        )
        page = ctx.new_page()
        page.goto(origin + "/health/live")
        page.evaluate("async () => {await fetch('/rooms/session',{method:'POST'})}")
        (cookie,) = ctx.cookies()
        assert (
            cookie["secure"] and cookie["httpOnly"] and cookie["sameSite"] == "Strict"
        )
        return page

    alice, bob, eve = map(member, ["Alice", "Bob", "Eve"])
    room = origin + "/rooms/42"
    assert alice.request.head(origin + "/health/live?version=1").status == 200
    assert alice.request.get(origin + "/health/live?version=bad").status == 400
    assert alice.request.post(origin + "/health/live").status == 405
    assert alice.request.get(origin + "/health/ready").json() == {"ready": True}
    assert eve.goto(origin + "/rooms").status == 200
    expect(eve.get_by_text("You aren't a member of any rooms yet.")).to_be_visible()
    assert eve.goto(room).status == 404
    assert eve.request.head(room + "/live").status == 204
    assert eve.goto(origin + "/login").status == 404
    assert alice.goto(room).headers["cache-control"] == "no-store"
    old_csrf = alice.locator("#composer input[name=csrf]").input_value()
    (old_cookie,) = alice.context.cookies()
    alice.evaluate("async () => {await fetch('/rooms/session',{method:'POST'})}")
    (new_cookie,) = alice.context.cookies()
    assert old_cookie["value"] != new_cookie["value"] and new_cookie["path"] == "/"
    alice.reload()
    assert alice.locator("#composer input[name=csrf]").input_value() != old_csrf
    spoof = {
        "X-Forwarded-Host": "invalid.example",
        "Forwarded": "proto=http",
        "X-Chat-Principal": "Alice",
    }
    assert eve.request.get(room + "?view=recent", headers=spoof).status == 404
    with closing(http.client.HTTPConnection(proxy.upstream, timeout=3)) as direct:
        direct.request("GET", "/rooms/42", headers=spoof)
        assert direct.getresponse().status == 403
    for path in ["/messages", "/runs/1/cancel", "/runs/1/retry"]:
        for enhanced in [False, True]:
            headers = {"Origin": origin}
            if enhanced:
                headers["Datastar-Request"] = "true"
            fields = {"submission_key": secrets.token_hex(16), "csrf": old_csrf}
            if path == "/messages":
                fields["message"] = "must not commit"
            assert (
                alice.request.post(room + path, headers=headers, form=fields).status
                == 403
            )
            headers["Origin"] = "https://example.invalid"
            fields["csrf"] = alice.locator("#composer input[name=csrf]").input_value()
            assert (
                alice.request.post(room + path, headers=headers, form=fields).status
                == 403
            )
    form = {
        "csrf": alice.locator("input[name=csrf]").first.input_value(),
        "submission_key": alice.locator(
            "input[name=submission_key]"
        ).first.input_value(),
        "message": "forbidden",
    }
    for headers in [
        {"Origin": "https://example.invalid"},
        {"Origin": origin, "Datastar-Request": "true"},
    ]:
        if headers["Origin"] == origin:
            form["csrf"] = "bad"
        assert (
            alice.request.post(room + "/messages", headers=headers, form=form).status
            == 403
        )
    bob.goto(room)
    bob.locator("textarea").fill("unsent draft")
    for page in [alice, bob]:
        expect(page.locator("#connection")).to_have_text("Current")
    assets = set(re.findall(r'/assets/[^"\s]+\.js', alice.content()))
    assert len(assets) == 2
    for asset in assets:
        data = alice.request.get(origin + asset)
        assert (
            "immutable" in data.headers["cache-control"]
            and "javascript" in data.headers["content-type"]
        )
        assert (
            alice.request.head(origin + asset).headers["etag"] == data.headers["etag"]
        )
        assert (
            alice.request.get(
                origin + asset, headers={"If-None-Match": data.headers["etag"]}
            ).status
            == 304
        )
    ctx = ssl.create_default_context(cafile=str(root / "ca.crt"))
    ctx.load_cert_chain(root / "Bob.crt", root / "Bob.key")
    ctx.set_alpn_protocols(["http/1.1"])
    (cookie,) = bob.context.cookies()
    with closing(
        http.client.HTTPSConnection(
            "127.0.0.1", proxy.server_port, context=ctx, timeout=22
        )
    ) as conn:
        conn.request(
            "GET", "/rooms/42/live", headers={"Cookie": "chat=" + cookie["value"]}
        )
        assert conn.sock.selected_alpn_protocol() == "http/1.1"
        stream = conn.getresponse()

        def wait_event(marker):
            matched = False
            while line := stream.readline():
                matched |= marker in line
                if matched and not line.strip():
                    return time.monotonic()
            raise AssertionError("missing live event")

        wait_event(b"chatCurrent")
        wait_event(b"keepalive")
        with ThreadPoolExecutor(1) as pool:
            for delay in [0] * 3 + [0.6] * 3 + [0] * 3:
                proxy.delay = delay
                marker = secrets.token_hex(8)
                receipt = pool.submit(wait_event, marker.encode())
                alice.locator("textarea").fill(marker)
                start = time.monotonic()
                alice.locator("textarea").evaluate("el => el.form.requestSubmit()")
                expect(bob.get_by_text(marker)).to_be_visible()
                elapsed = time.monotonic() - start
                expect(bob.locator("textarea")).to_have_value("unsent draft")
                expect(alice.locator("textarea")).to_have_value("")
                with closing(sqlite3.connect(root / "chat.db")) as db:
                    (revision,) = db.execute(
                        "SELECT revision FROM rooms WHERE id=42"
                    ).fetchone()
                trials.append((receipt.result() - start, elapsed, revision))
                print("socket and visible seconds", trials[-1][:2], "delay", delay)
                if delay:
                    assert proxy.delayed and elapsed >= delay
        stream.close()
    alice.locator("input[name=agent_id]").first.check()
    alice.locator("textarea").fill("fixture")
    alice.locator("textarea").evaluate("el => el.form.requestSubmit()")
    expect(
        bob.locator("#timeline li").filter(has_text="reply to").locator("span")
    ).to_have_text("Complete")
    key = alice.locator("form[enctype] input[name=submission_key]").input_value()
    alice.locator("input[type=file]").set_input_files(
        dict(name="sample", mimeType="text/plain", buffer=b"sample")
    )
    alice.get_by_text("Upload attachment").click()
    link = alice.locator('a[href*="/files/"]')
    expect(link).to_be_visible()
    url = origin + link.get_attribute("href")
    download = bob.request.get(url)
    assert (
        download.body() == b"sample"
        and download.headers["content-disposition"] == "attachment"
    )
    assert "no-store" in download.headers["cache-control"]
    assert bob.request.get(url.replace("/42/", "/43/")).status == 404
    assert bob.request.head(url).status == 200
    assert bob.request.get(url, headers={"Range": "bytes=1-2"}).body() == b"am"
    assert bob.request.get(url, headers={"Range": "bytes=100-"}).status == 416
    assert eve.request.get(url).status == 404
    missing = url.rsplit("/", 1)[0] + "/" + secrets.token_hex(16)
    for target, client in [(missing, bob.request), (url, eve.request)]:
        denial = client.get(target, headers={"Range": "bytes=0-1"})
        assert denial.status == 404 and not denial.body()
        assert (
            "content-range" not in denial.headers
            and "content-disposition" not in denial.headers
        )
    with closing(
        http.client.HTTPSConnection(
            "127.0.0.1", proxy.server_port, context=ctx, timeout=3
        )
    ) as anonymous:
        anonymous.request("GET", url.removeprefix(origin))
        assert anonymous.getresponse().status == 404
    csrf = alice.locator("form[enctype] input[name=csrf]").input_value()
    for data, status in [(b"sample", 303), (b"different", 409)]:
        response = alice.request.post(
            room + "/files",
            headers={"Origin": origin},
            max_redirects=0,
            multipart={
                "csrf": csrf,
                "submission_key": key,
                "file": dict(name="sample", mimeType="text/plain", buffer=data),
            },
        )
        assert response.status == status
    assert (
        alice.request.post(
            room + "/files", headers={"Origin": origin}, data="bad"
        ).status
        == 415
    )
    oversized = alice.request.post(
        room + "/files",
        headers={"Origin": origin},
        multipart={
            "csrf": csrf,
            "submission_key": secrets.token_hex(16),
            "file": dict(name="large", mimeType="text/plain", buffer=b"x" * 1048577),
        },
    )
    assert oversized.status == 413 and len(list((root / "files").iterdir())) == 1
    other = bob.context.new_page()
    other.goto(room)
    expect(other.locator("#connection")).to_have_text("Current")
    with closing(sqlite3.connect(root / "chat.db")) as db:
        with db:
            db.execute("DELETE FROM members WHERE human=2 AND room=42")
        revoked = time.monotonic()
        assert bob.request.get(origin + "/rooms/43").status == 200
        assert bob.request.head(room + "/live").status == 204
        assert bob.request.get(room + "/live").status == 204
        for request in [bob.request, eve.request]:
            assert (
                request.head(url).status
                == request.get(url, headers={"Range": "bytes=0-1"}).status
                == 404
            )
        for page in [bob, other]:
            expect(page.locator("#connection")).to_have_text(
                "Access lost", timeout=20000
            )
        print("revocation seconds", round(time.monotonic() - revoked, 3))
        expect(other.locator("#attachments")).to_have_count(0)
        alice.locator("textarea").fill("after-revocation")
        alice.locator("textarea").evaluate("el => el.form.requestSubmit()")
        expect(alice.get_by_text("after-revocation", exact=True)).to_be_visible()
        for page in [bob, other]:
            expect(page.get_by_text("after-revocation")).to_have_count(0)
        with closing(sqlite3.connect(root / "backup.db")) as backup:
            db.backup(backup)
            assert backup.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            shutil.copytree(root / "files", root / "backup-files")
    print("private files, revocation fallback and SQLite backup passed")


def run(root):
    issue(root)
    (root / "files").mkdir()
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(root / "localhost.crt", root / "localhost.key")
    tls.load_verify_locations(root / "ca.crt")
    tls.verify_mode = ssl.CERT_REQUIRED
    tls.set_alpn_protocols(["http/1.1"])
    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        proxy.socket = tls.wrap_socket(proxy.socket, server_side=True)
        proxy.secret = secrets.token_hex(32)
        proxy.delay = proxy.delayed = 0
        origin = f"https://127.0.0.1:{proxy.server_port}"
        env = dict(
            os.environ,
            SEDA_CHAT_PORT="0",
            SEDA_CHAT_PROVIDER="fake",
            SEDA_TELEMETRY="local",
            SEDA_LOG="debug",
            SEDA_CHAT_DB=str(root / "chat.db"),
            SEDA_CHAT_FILES=str(root / "files"),
            SEDA_CHAT_ORIGIN=origin,
            SEDA_CHAT_PROXY_KEY=proxy.secret,
        )
        trials = []
        with (
            tempfile.TemporaryFile(mode="w+") as log,
            subprocess.Popen(
                ["target/release/seda-chat"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            ) as app,
        ):
            try:
                proxy.upstream = app.stdout.readline().split("http://")[1].split("/")[0]
                threading.Thread(target=proxy.serve_forever, daemon=True).start()
                with sync_playwright() as pw:
                    browser = pw.chromium.launch()
                    exercise(root, proxy, origin, browser, trials)
                    browser.close()
                proxy.shutdown()
            finally:
                start = time.monotonic()
                app.terminate()
                try:
                    assert app.wait(30) == 0
                    print("exit_seconds", round(time.monotonic() - start, 3))
                except subprocess.TimeoutExpired:
                    app.kill()
                    raise
            dashboard(log, trials)
        # Never run two workers against the same state. Restore to a new path
        # so a stale WAL cannot be combined with the backup.
        restored = root / "restored.db"
        recovery = time.monotonic()
        shutil.copytree(root / "backup-files", root / "restored-files")
        with (
            closing(sqlite3.connect(root / "backup.db")) as saved,
            closing(sqlite3.connect(restored)) as dest,
        ):
            saved.backup(dest)
            tables = (
                "members",
                "messages",
                "runs",
                "run_inputs",
                "receipts",
                "attachments",
            )
            before = {
                table: saved.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                for table in tables
            }
        env.update(
            SEDA_CHAT_DB=str(restored),
            SEDA_CHAT_FILES=str(root / "restored-files"),
            SEDA_TELEMETRY="disabled",
        )
        with subprocess.Popen(
            ["target/release/seda-chat"], env=env, stdout=subprocess.PIPE, text=True
        ) as replacement:
            try:
                addr = replacement.stdout.readline().split("http://")[1].split("/")[0]
                with closing(http.client.HTTPConnection(addr, timeout=5)) as check:
                    check.request("GET", "/health/ready")
                    assert check.getresponse().status == 200
                with closing(sqlite3.connect(restored)) as db:
                    for table, rows in before.items():
                        assert (
                            rows
                            == db.execute(
                                f"SELECT * FROM {table} ORDER BY rowid"
                            ).fetchall()
                        ), table
                    ids = {row[0] for row in db.execute("SELECT id FROM attachments")}
                    assert ids == {p.name for p in (root / "restored-files").iterdir()}
                    assert (
                        len(ids) == 1
                        and (root / "restored-files" / ids.pop()).read_bytes()
                        == b"sample"
                    )
                print("isolated restore seconds", round(time.monotonic() - recovery, 3))
            finally:
                replacement.terminate()
                try:
                    assert replacement.wait(30) == 0
                except subprocess.TimeoutExpired:
                    replacement.kill()
                    raise


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        run(Path(directory))
