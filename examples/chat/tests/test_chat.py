import re
from urllib.parse import urljoin

import pytest
from playwright.sync_api import Page, expect


def login(page, name):
    page.goto("/login")
    page.get_by_role("button", name=name).click()
    expect(page).to_have_url("/rooms")


@pytest.fixture(autouse=True)
def alice(page):
    login(page, "Alice")


def test_room_links_and_timeline(page: Page):
    with page.expect_response("/entry") as redirect:
        assert page.goto("/entry").status == 200
    assert redirect.value.status == 303
    assert redirect.value.header_value("location") == "/rooms"
    expect(page).to_have_url("/rooms")
    expect(page.get_by_role("heading", name="Rooms")).to_be_visible()
    page.get_by_role("link", name="Room 42").click()
    expect(page).to_have_url("/rooms/42")
    expect(page.get_by_role("heading", name="Room 42")).to_be_visible()
    expect(page.get_by_text("Welcome to room 42!")).to_be_visible()

    page.go_back()
    expect(page).to_have_url("/rooms")
    page.go_forward()
    expect(page).to_have_url("/rooms/42")
    expect(page.get_by_text("Welcome to room 42!")).to_be_visible()
    page.go_back()
    page.get_by_role("link", name="Room 43").click()
    expect(page).to_have_url("/rooms/43")
    expect(page.get_by_role("heading", name="Room 43")).to_be_visible()
    timeline = page.get_by_role("list", name="Messages")
    expect(timeline.get_by_role("listitem")).to_have_count(4)
    for state in ("Complete", "Queued", "Streaming", "Failed"):
        expect(timeline.get_by_text(state, exact=True)).to_be_visible()


def test_native_agent(page: Page):
    page.goto("/rooms/42")
    page.get_by_label("Assistant").check()
    page.get_by_role("textbox").fill("   ")
    page.get_by_role("button", name="Send").click()
    expect(page.get_by_label("Assistant")).to_be_checked()
    page.get_by_role("textbox").fill("question")
    page.request.post("/agent/1")
    page.get_by_role("button", name="Send").click()
    expect(page).to_have_url("/rooms/42")
    assert page.request.post("/agent/3", timeout=5000).text() == "1"
    page.reload()
    expect(page.locator("#message-42-3")).to_contain_text("Hello,")
    page.request.post("/agent/2")


def test_native_send_and_manual_refresh(page: Page, new_context):
    bob = new_context().new_page()
    login(bob, "Bob")
    bob.goto("/rooms/42")
    page.goto("/rooms/42")
    form = page.get_by_role("form", name="Message composer")
    action = form.get_attribute("action")
    assert action and action.startswith("/rooms/42/")
    expect(form).to_have_attribute("method", re.compile("^post$", re.IGNORECASE))

    message = "<button>send</button>"
    key = form.locator('[name="submission_key"]')
    original = key.input_value()
    form.get_by_label("Message", exact=True).fill(message)
    target = urljoin(page.url, action)
    with page.expect_response(
        lambda response: response.url == target and response.request.method == "POST"
    ) as submitted:
        form.get_by_role("button", name="Send").click()

    assert submitted.value.status == 303
    expect(page).to_have_url("/rooms/42")
    expect(key).not_to_have_value(original)
    expect(form.get_by_label("Message", exact=True)).to_have_value("")
    expect(bob.get_by_text(message)).to_have_count(0)
    for profile in (page, bob):
        profile.reload()
        expect(profile.get_by_text(message)).to_have_count(1)
        expect(profile.locator("#message-42-2 strong")).to_have_text("Alice")
        expect(profile.locator("ol button")).to_have_count(0)

    form.get_by_label("Message", exact=True).fill(message)
    form.get_by_role("button", name="Send").click()
    bob.reload()
    for profile in (page, bob):
        expect(profile.get_by_text(message)).to_have_count(2)
        expect(profile.locator("#message-42-3 p")).to_have_text(message)
    login(page, "Eve")
    expect(page.get_by_role("link", name="Room 42")).to_have_count(0)
    assert page.goto("/rooms/42").status == 404
    assert bob.reload().status == 200


def test_whitespace_validation_preserves_draft(page: Page):
    page.goto("/rooms/42")
    form = page.get_by_role("form", name="Message composer")
    field = form.get_by_label("Message", exact=True)
    field.fill("\n \t")
    key = form.locator('[name="submission_key"]')
    original = key.input_value()

    with page.expect_response(
        lambda response: response.request.method == "POST"
    ) as validation:
        form.get_by_role("button", name="Send").click()

    assert validation.value.status == 422
    expect(page).to_have_url("/rooms/42/messages")
    expect(key).to_have_value(original)
    expect(field).to_have_value("\n \t")
    expect(field).to_have_attribute("aria-invalid", "true")
    expect(field).to_have_attribute("aria-describedby", "message-error")
    expect(page.locator("#message-error")).to_have_text("Enter a message.")
    request_id = validation.value.header_value("x-request-id")
    assert request_id
    expect(page.locator("#request-id")).to_have_text(request_id)

    for room in (42, 43):
        page.goto(f"/rooms/{room}")
        expect(field).to_have_value("")
        expect(form.locator('[name="author"]')).to_have_count(0)
        expect(form.locator('[name="agent_id"]')).to_have_count(2 if room == 42 else 0)


def open_live_timeline(page: Page):
    assert page.goto("/stream-fixture", wait_until="commit").status == 200
    items = page.get_by_role("list", name="Live messages").get_by_role("listitem")
    expect(items.first).to_be_visible()
    expect(items).to_have_text(["First message"])
    return items


def test_incremental_timeline(page: Page):
    items = open_live_timeline(page)
    assert page.request.post("/release", max_redirects=0).status == 200
    page.wait_for_load_state("load")
    expect(items).to_have_text(["First message", "Last message"])


def test_interrupt_timeline(page: Page):
    open_live_timeline(page)
    with page.expect_event("requestfailed", lambda req: req.url.endswith("/stream-fixture")):
        assert page.goto("/rooms/43").status == 200
    expect(page).to_have_url("/rooms/43")
    expect(page.get_by_role("heading", name="Room 43")).to_be_visible()
    expect(page.get_by_text("Welcome to room 43!")).to_be_visible()
    expect(page.get_by_role("list", name="Live messages")).to_have_count(0)
