import os
import socket
import sqlite3
import time
from contextlib import closing
from urllib.parse import urlsplit

import pytest
from playwright.sync_api import expect

from test_chat import login
from test_live import open_room


def gate(page, output, step, attempt=1):
    result = page.request.post(f"/agent/42/{output}/{attempt}/{step}", timeout=6000)
    assert result.ok
    return int(result.text())


def ask(page, count=2):
    for profile in ["Planner", "Critic"][:count]:
        page.get_by_label(profile).check()
    page.get_by_role("textbox").fill("question")
    page.get_by_role("button", name="Send").click(click_count=2)


@pytest.mark.live_chat
@pytest.mark.parametrize("follow", [False, True])
def test_room_42(new_context, tmp_path, follow):
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db, db:
        db.executemany("INSERT INTO messages VALUES(42,?,2,NULL,'seed','Complete')", [(i,) for i in range(2, 41)])
        db.execute("UPDATE rooms SET next_sequence=41 WHERE id=42")
    alice = new_context().new_page()
    bob = new_context().new_page()
    live = []
    for page, user in [(alice, "Alice"), (bob, "Bob")]:
        page.on("request", lambda req: live.append(req.method) if "/live" in req.url else None)
        open_room(page, user)
    for pos in [42, 43]:
        assert gate(alice, pos, 0) == 0
    ask(alice)
    for pos in [42, 43]:
        assert gate(alice, pos, 4) == 1
        gate(alice, pos, 1)
        expect(bob.locator(f"#message-42-{pos} p")).to_contain_text("@Planner")
    if follow:
        gate(alice, 43, 2)
        expect(bob.locator("#message-42-43 span")).to_have_text("Complete")
        bob.get_by_label("Critic").check()
    draft = bob.get_by_role("textbox")
    draft.fill("later")
    bob.get_by_role("button", name="Send").click()
    for page in [alice, bob]:
        expect(page.locator("#message-42-44 p")).to_have_text("later")
    expect(draft).to_have_value("")
    draft.fill("unsent")
    if not follow:
        gate(alice, 43, 2)
    for page in [alice, bob]:
        expect(page.locator("#message-42-43 span")).to_have_text("Complete")
        expect(page.locator("#message-42-42 span")).to_have_text("Streaming")
    alice.reload()
    expect(alice.locator("#connection")).to_have_text("Current")
    gate(alice, 42, 2)
    for page in [alice, bob]:
        expect(page.locator("#message-42-42 span")).to_have_text("Complete")
        expect(page.locator("#timeline li")).to_have_count(45 if follow else 44)
        expect(page.locator("#timeline li:nth-child(n+41):nth-child(-n+44) strong")).to_have_text(["Alice", "Planner", "Critic", "Bob"])
    expect(draft).to_be_focused()
    expect(draft).to_have_value("unsent")
    assert live == ["GET"] * 3
    assert alice.request.post("/agent/0").text() == ("3" if follow else "2")
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db:
        def history(output):
            return [r[0] for r in db.execute("SELECT sequence FROM run_inputs WHERE output=? ORDER BY ordinal", (output,))]
        assert history(42) == history(43) == list(range(1, 42))
        if follow:
            assert history(45) == history(42) + [43, 44]


@pytest.mark.live_chat
def test_stale_cancel_refreshes_completed_reply_without_live_delivery(new_context, tmp_path):
    alice = new_context().new_page()
    open_room(alice, "Alice")
    gate(alice, 3, 1)
    ask(alice, 1)
    expect(alice.locator("#message-42-3 p")).to_contain_text("partial")

    def pause_live(session, event):
        return urlsplit(event["request"]["url"]).path.endswith("/live")

    stale = new_context(pause_live).new_page()
    login(stale, "Alice")
    stale.goto("/rooms/42")
    expect(stale.locator("#connection")).to_have_text("Connecting")
    row = stale.locator("#message-42-3")
    form = row.locator("form").evaluate("el => Object.fromEntries(new FormData(el))")
    gate(alice, 3, 2)
    expect(alice.locator("#message-42-3 span")).to_have_text("Complete")
    expect(row.locator("span")).to_have_text("Streaming")
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db:
        query = "SELECT revision FROM rooms WHERE id=42"
        revision = db.execute(query).fetchone()
        row.get_by_role("button", name="Cancel").click()
        expect(row.locator("span")).to_have_text("Complete")
        expect(row.locator("p")).to_have_text("@Planner <b>partial</b>!")
        expect(row.locator("button")).to_have_count(0)
        replay = stale.request.post("/rooms/42/runs/3/cancel", form=form, headers={"datastar-request": "true"})
        assert replay.status == 200 and "<span>Complete</span>" in replay.text()
        assert db.execute(query).fetchone() == revision


@pytest.mark.live_chat
def test_control_siblings(new_context):
    alice = new_context().new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    for pos in [3, 4]:
        gate(alice, pos, 1)
    gate(alice, 5, 1, 2)
    ask(alice)
    for pos in [3, 4]:
        expect(bob.locator(f"#message-42-{pos} p")).to_contain_text("partial")
    expect(bob.locator("#timeline button")).to_have_count(0)
    for page, room, status in [(alice, 43, 404), (bob, 42, 404), (alice, 42, 403)]:
        csrf = page.locator('#composer [name="csrf"]').input_value() if status != 403 else "bad"
        response = page.request.post(f"/rooms/{room}/runs/3/cancel", form={"csrf": csrf, "submission_key": "c" * 32})
        assert response.status == status
    alice.locator("#message-42-3 button").click()
    expect(bob.locator("#message-42-3 span")).to_have_text("Cancelled")
    gate(alice, 4, 3)
    alice.get_by_role("button", name="Retry").click()
    gate(alice, 5, 2, 2)
    for page in [alice, bob]:
        expect(page.locator("#message-42-5")).to_contain_text("retry of #4")
        expect(page.locator("#message-42-5 span")).to_have_text("Complete")
        expect(page.locator("#message-42-4 span")).to_have_text("Failed")
        expect(page.locator("#message-42-4 p")).to_contain_text("partial")
    assert alice.request.post("/agent/0").text() == "3"


def test_native_siblings(page):
    login(page, "Alice")
    page.goto("/rooms/42")
    ask(page)
    page.locator("#message-42-3 button").click()
    expect(page.locator("#message-42-3 span")).to_have_text("Cancelled")
    page.reload()
    expect(page.locator("#message-42-3 span")).to_have_text("Cancelled")
    expect(page.locator("#message-42-4 strong")).to_have_text("Critic")


@pytest.mark.live_chat
@pytest.mark.skipif(os.getenv("SEDA_COMPARE") != "1", reason="local measurement")
@pytest.mark.parametrize("mode", ["human", "one", "two", "gated", "stalled"])
def test_compare_siblings(new_context, chat_url, mode):
    alice = new_context().new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    count = {"human": 0, "one": 1}.get(mode, 2)
    received = {}
    alice.expose_function("recordMarker", lambda marker: received.setdefault(marker, time.monotonic()))
    alice.evaluate(r"""() => document.addEventListener('datastar-fetch', ({detail}) => {
        if (detail.type !== 'datastar-patch-elements') return
        const match = [...detail.argsRaw.elements.matchAll(/marker-\d+/g)].at(-1)
        if (match) window.recordMarker(match[0])
    })""")
    with socket.socket() as slow:
        if mode == "stalled":
            address = urlsplit(chat_url)
            slow.settimeout(5)
            slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
            slow.connect((address.hostname, address.port))
            cookie = next(c["value"] for c in alice.context.cookies() if c["name"] == "chat")
            slow.sendall(f"GET /rooms/42/live HTTP/1.1\r\nHost: {address.netloc}\r\nCookie: chat={cookie}\r\n\r\n".encode())
            assert b"200" in slow.recv(128)
        for i in range(11):
            positions = range(3 + i * (2 + count), 3 + i * (2 + count) + count)
            for pos in positions:
                gate(alice, pos, 0)
            start = time.monotonic()
            ask(alice, count)
            expect(alice.get_by_role("textbox")).to_have_value("")
            for pos in positions:
                assert gate(alice, pos, 4) == 1
                if mode != "gated":
                    gate(alice, pos, 1)
            marker = f"marker-{i:02}"
            bob.get_by_role("textbox").fill(marker)
            before = time.monotonic()
            bob.get_by_role("button", name="Send").click()
            expect(alice.get_by_text(marker, exact=True)).to_be_visible(timeout=5000)
            visible = time.monotonic()
            expect(bob.get_by_role("textbox")).to_have_value("")
            for pos in positions:
                if mode == "gated":
                    gate(alice, pos, 1)
                expect(alice.locator(f"#message-42-{pos} p")).to_contain_text("partial")
                gate(alice, pos, 2)
                expect(bob.locator(f"#message-42-{pos} span")).to_have_text("Complete")
            if i:
                print(mode, i, *(round(1000 * t, 2) for t in (received[marker] - before, visible - before, time.monotonic() - start)))
