import json
import platform
import sqlite3
import subprocess
import time
import uuid
from contextlib import closing
from urllib.parse import parse_qs, urlsplit

import pytest
from playwright.sync_api import expect

from test_chat import login

pytestmark = pytest.mark.live_chat


@pytest.mark.parametrize("chat_url", ["ollama"], indirect=True)
@pytest.mark.parametrize("profile", ["Planner", "Critic"])
def test_ollama_turn(chat_url, new_context, tmp_path, playwright, profile):
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db:
        config = db.execute("SELECT config FROM agents WHERE room=42 AND label=? AND enabled=1", (profile,)).fetchone()[0]
    tag = json.loads(config)["model"]
    client = playwright.request.new_context()
    try:
        tags = client.get("http://127.0.0.1:11434/api/tags", max_redirects=0)
        assert tags.ok
        digest = next((m["digest"] for m in tags.json()["models"] if m["name"] == tag), None)
    finally:
        client.dispose()
    assert digest, f"Install {tag} before running the smoke test"
    print("Ollama", "127.0.0.1:11434", profile, tag, digest)
    verify_model_turn(new_context, profile)


@pytest.mark.parametrize("chat_url", ["codex"], indirect=True)
@pytest.mark.parametrize("profile", ["Planner", "Critic"])
def test_codex_turn(chat_url, new_context, tmp_path, codex_endpoint, profile):
    _, model = codex_endpoint
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db, db:
        db.execute(
            "UPDATE agents SET version=version+1, config=json_set(config, '$.model', ?) "
            "WHERE room=42 AND label=?", (model, profile)
        )
    print("Cupel", "chatgpt.com", model, profile)
    verify_model_turn(new_context, profile)


def verify_model_turn(new_context, profile):
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    print(platform.system(), platform.machine(), revision, "telemetry=local")
    alice = new_context().new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    alice.get_by_label(profile).check()
    alice.get_by_role("textbox").fill("Name a planet in one short sentence.")
    start = time.monotonic()
    alice.get_by_role("button", name="Send").click()
    row = bob.locator("#message-42-3")
    expect(row.locator("p:not(:empty), span:text-is('Failed')").first).to_be_visible(timeout=95000)
    expect(row.locator("p")).not_to_have_text("")
    print("second browser visible seconds", time.monotonic() - start)
    expect(row.locator("span")).to_have_text("Complete", timeout=95000)
    expect(row.locator("strong")).to_have_text(profile)
    expect(bob.locator("#timeline li")).to_have_count(3)


@pytest.mark.parametrize("names", [("Alice", "Bob"), ("Bob", "Alice")])
def test_agent_rejoin(new_context, names, tmp_path):
    sender = new_context().new_page()
    viewer = new_context().new_page()
    open_room(sender, names[0])
    open_room(viewer, names[1])
    sender.get_by_label("Planner").check()
    sender.get_by_role("textbox").fill("question")
    start = time.monotonic()
    sender.get_by_role("button", name="Send").click()
    row = "#message-42-3"
    expect(viewer.locator(row)).to_contain_text("Streaming")
    assert viewer.request.post("/agent/1").ok
    partial = "Hello, <b data-init='test'>世界</b>"
    for page in [viewer, sender]:
        expect(page.locator(row + " p")).to_have_text(partial)
        print("answer visible seconds", time.monotonic() - start)
        expect(page.locator(row + " strong")).to_have_text("Planner")
        expect(page.locator(row + " b")).to_have_count(0)
    sender.close()
    viewer.get_by_role("textbox").fill("later")
    viewer.get_by_role("button", name="Send").click()
    expect(viewer.locator("#message-42-4")).to_contain_text("later")
    expect(viewer.get_by_role("textbox")).to_have_value("")
    viewer.get_by_role("textbox").fill("draft")
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db:
        assert db.execute("SELECT max(sequence) FROM run_inputs").fetchone() == (2,)
    assert viewer.request.post("/agent/2").text() == "1"
    expect(viewer.locator(row + " span")).to_have_text("Complete")
    expect(viewer.get_by_role("textbox")).to_be_focused()
    expect(viewer.get_by_role("textbox")).to_have_value("draft")
    returning = new_context().new_page()
    open_room(returning, names[0])
    for page in [returning, viewer]:
        expect(page.locator(row + " p")).to_have_text(partial + "!")
        expect(page.locator("#timeline li")).to_have_count(4)
    assert viewer.request.post("/agent/0").text() == "1"
    eve = new_context().new_page()
    login(eve, "Eve")
    assert eve.goto("/rooms/42").status == 404
    expect(eve.locator("body")).not_to_contain_text(partial)


def open_room(page, name):
    login(page, name)
    page.get_by_role("link", name="Room 42").click()
    expect(page.locator("#connection")).to_have_text("Current")


def test_submit_to_visible(new_context):
    alice = new_context().new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    bob.get_by_role("textbox").fill("unsent draft")
    marker = uuid.uuid4().hex
    alice.get_by_role("textbox").fill(marker)
    start = time.monotonic()
    alice.get_by_role("button", name="Send").click(timeout=5000)
    expect(bob.locator("#timeline").get_by_text(marker, exact=True)).to_be_visible(timeout=5000)
    print("submit-to-visible seconds", time.monotonic() - start)
    expect(bob.get_by_role("textbox")).to_have_value("unsent draft")


@pytest.mark.parametrize("agent", [False, True], ids=["human", "agent"])
def test_compare_turns(new_context, agent):
    alice = new_context().new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    for index in range(3):
        marker = uuid.uuid4().hex
        alice.get_by_role("textbox").fill(marker)
        if agent:
            alice.get_by_label("Planner").check()
            assert alice.request.post("/agent/1").ok
        start = time.monotonic()
        alice.get_by_role("button", name="Send").click()
        expect(bob.locator("#timeline").get_by_text(marker, exact=True)).to_be_visible()
        print("human ms", (time.monotonic() - start) * 1000)
        if agent:
            row = bob.locator(f"#message-42-{3 + index * 2}")
            expect(row.locator("p")).to_contain_text("Hello,")
            print("answer ms", (time.monotonic() - start) * 1000)
            assert alice.request.post("/agent/2").ok
            expect(row.locator("span")).to_have_text("Complete")
        expect(alice.get_by_role("textbox")).to_have_value("")


def test_live_delivery_preserves_the_other_composer(new_context):
    alice = new_context().new_page()
    bob = new_context().new_page()
    requests = [[], []]
    modules = []
    alice.on("response", lambda res: modules.append(res) if res.url.endswith("datastar-1.0.5.js") else None)
    for page, seen, user in zip((alice, bob), requests, ("Alice", "Bob")):
        page.on("request", lambda req, seen=seen: seen.append(req.url) if urlsplit(req.url).path.endswith("/live") else None)
        open_room(page, user)

    assert len(modules) == 1 and modules[0].ok
    assert "/assets/" in modules[0].url
    message = "line 1\n<button>send</button>"
    bob.get_by_role("textbox").fill("Bob's draft")
    key = '[name="submission_key"]'
    bob_key = bob.locator(key).input_value()
    alice_key = alice.locator(key).input_value()
    for index in range(10):
        alice.get_by_role("textbox").fill(f"{message}\n{index}\n" + "more\n" * 10)
        alice.get_by_role("button", name="Send").click()
        expect(alice.get_by_role("textbox")).to_have_value("")
        expect(bob.locator("#timeline li")).to_have_count(index + 2)
        if index == 5:
            bob.locator("#timeline").evaluate("node => { node.scrollTop = 100 }")

    for page in (alice, bob):
        expect(page).to_have_url("/rooms/42")
        assert page.locator("#timeline li").evaluate_all("nodes => nodes.map(n => n.id)") == [
            f"message-42-{i}" for i in range(1, 12)
        ]
        assert page.locator("#message-42-2 p").text_content().startswith(message)
        expect(page.locator("#timeline button")).to_have_count(0)
    expect(bob.get_by_role("textbox")).to_have_value("Bob's draft")
    expect(bob.get_by_role("textbox")).to_be_focused()
    expect(bob.locator(key)).to_have_value(bob_key)
    expect(alice.locator(key)).not_to_have_value(alice_key)
    assert bob.locator("#timeline").evaluate("node => node.scrollTop") == 100
    for seen in requests:
        assert len(seen) == 1
        assert parse_qs(urlsplit(seen[0]).query) == {"datastar": ["{}"]}
    with bob.expect_event("requestfailed", lambda req: urlsplit(req.url).path.endswith("/live")):
        bob.locator("#room-42").evaluate("node => node.remove()")


def test_retry_retains_draft_after_lost_ack(new_context):
    posts = []

    def intercept(session, event):
        req = event["request"]
        if req["url"].endswith("/messages") and req["method"] == "POST":
            if "responseStatusCode" in event:
                assert event["responseStatusCode"] == 200
                session.send("Fetch.failRequest", {"requestId": event["requestId"], "errorReason": "Failed"})
                return True
            posts.append(req["postData"])
            if len(posts) == 1:
                session.send("Fetch.continueRequest", {"requestId": event["requestId"], "interceptResponse": True})
                return True
        return False

    alice = new_context(intercept=intercept).new_page()
    bob = new_context().new_page()
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    key = alice.locator('[name="submission_key"]')
    original = key.input_value()
    alice.clock.install()
    alice.get_by_role("textbox").fill("keep this")
    alice.get_by_role("button", name="Send").click()
    expect(bob.get_by_text("keep this", exact=True)).to_have_count(1)
    expect(alice.locator("[data-send-status]")).to_contain_text("Retry the same message")
    alice.clock.run_for(31000)
    expect(alice.get_by_role("textbox")).to_have_value("keep this")
    expect(key).to_have_value(original)
    assert len(posts) == 1
    alice.get_by_role("button", name="Send").click()
    expect(key).not_to_have_value(original)
    assert len(posts) == 2 and posts[0] == posts[1]
    for page in (alice, bob):
        expect(page.get_by_text("keep this", exact=True)).to_have_count(1)


@pytest.mark.parametrize("chat_url", ["miss-first-two"], indirect=True)
def test_reconciliation_without_reopening_stream(new_context, chat_url):
    alice = new_context().new_page()
    context = new_context()
    bob = context.new_page()
    live = []
    bob.on("request", lambda req: live.append(req) if urlsplit(req.url).path.endswith("/live") else None)
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    draft = bob.get_by_role("textbox")
    draft.fill("still editing")
    key = bob.locator('[name="submission_key"]')
    original = key.input_value()

    def send(text):
        alice.get_by_role("textbox").fill(text)
        alice.get_by_role("button", name="Send").click()
        expect(alice.get_by_role("textbox")).to_have_value("")

    send("missing one")
    send("missing two")
    expect(bob.locator("#timeline li")).to_have_count(3, timeout=20000)
    fresh = context.new_page()
    fresh.goto(chat_url + "/rooms/42", wait_until="domcontentloaded")
    rows = "nodes => nodes.map(n => [n.id, n.textContent])"
    actual = bob.locator("#timeline li").evaluate_all(rows)
    assert actual == fresh.locator("#timeline li").evaluate_all(rows)
    assert len({row[0] for row in actual}) == 3
    fresh.close()
    expect(draft).to_have_value("still editing")
    expect(draft).to_be_focused()
    expect(key).to_have_value(original)
    send("normal again")
    expect(bob.locator("#timeline").get_by_text("normal again")).to_be_visible()
    assert len(live) == 1 and live[0].method == "GET"


def test_manual_reconnect_and_terminal_access_loss(new_context, tmp_path):
    alice = new_context().new_page()
    context = new_context()
    bob = context.new_page()
    seen = []
    bob.on("request", lambda req: seen.append(req.url) if urlsplit(req.url).path.endswith("/live") else None)
    open_room(alice, "Alice")
    open_room(bob, "Bob")
    context.set_offline(True)
    expect(bob.locator("#reconnect")).to_be_visible(timeout=5000)
    for text in ("offline one", "offline two"):
        alice.get_by_role("textbox").fill(text)
        alice.get_by_role("button", name="Send").click()
        expect(alice.get_by_text(text)).to_be_visible()
        expect(bob.get_by_text(text)).to_have_count(0)
    context.set_offline(False)
    bob.locator("#reconnect").click()
    expect(bob.locator("#connection")).to_have_text("Current")
    for text in ("offline one", "offline two"):
        expect(bob.get_by_text(text)).to_have_count(1)

    context.set_offline(True)
    expect(bob.locator("#reconnect")).to_be_visible(timeout=5000)
    with closing(sqlite3.connect(tmp_path / "chat.sqlite")) as db, db:
        db.execute("DELETE FROM members WHERE room=42 AND human=2")
    context.set_offline(False)
    bob.clock.install()
    previous = len(seen)
    bob.evaluate("""() => {
        window.patchesSinceDenial = [];
        document.addEventListener('datastar-fetch', ({ detail }) => {
            if (detail.type === 'datastar-patch-elements') {
                window.patchesSinceDenial.push(detail.argsRaw.elements);
            }
        });
    }""")
    with bob.expect_response(lambda res: urlsplit(res.url).path.endswith("/live")) as denied:
        bob.locator("#reconnect").click()
    assert denied.value.status == 204
    expect(bob.locator("#connection")).to_have_text("Access lost")
    expect(bob.locator("#reconnect")).to_be_hidden()
    text = "sent after Bob lost access"
    alice.get_by_role("textbox").fill(text)
    alice.get_by_role("button", name="Send").click()
    expect(alice.locator("#timeline").get_by_text(text, exact=True)).to_have_count(1)
    bob.clock.fast_forward(30000)
    assert bob.evaluate("window.patchesSinceDenial") == []
    expect(bob.locator("#timeline li")).to_have_count(0)
    assert len(seen) == previous + 1
    for url in seen:
        assert parse_qs(urlsplit(url).query) == {"datastar": ["{}"]}
