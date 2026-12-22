import re
from urllib.parse import urljoin

from playwright.sync_api import Page, expect


def test_room_links_and_timeline(page: Page):
    page.goto("/rooms")
    expect(page.get_by_role("heading", name="Rooms")).to_be_visible()
    page.get_by_role("link", name="Room 42").click()
    expect(page.get_by_role("heading", name="Room 42")).to_be_visible()
    expect(page.get_by_text("Welcome to room 42!")).to_be_visible()

    page.goto("/rooms")
    page.get_by_role("link", name="Room 43").click()
    expect(page.get_by_role("heading", name="Room 43")).to_be_visible()
    timeline = page.get_by_role("list", name="Messages")
    expect(timeline.get_by_role("listitem")).to_have_count(4)
    for state in ("Complete", "Queued", "Streaming", "Failed"):
        expect(timeline.get_by_text(state, exact=True)).to_be_visible()


def test_message_preview_escapes_markup(page: Page):
    page.goto("/rooms/42")
    form = page.get_by_role("form", name="Message composer")
    action = form.get_attribute("action")
    assert action and action.startswith("/rooms/42/")
    expect(form).to_have_attribute("method", re.compile("^post$", re.IGNORECASE))

    message = "<button>send</button>"
    form.get_by_label("Message", exact=True).fill(message)
    target = urljoin(page.url, action)
    with page.expect_response(
        lambda response: response.url == target and response.request.method == "POST"
    ) as submitted:
        form.get_by_role("button", name="Preview").click()

    assert submitted.value.status == 200
    expect(page).to_have_url(target)
    preview = page.get_by_role("region", name="Message preview")
    expect(preview.locator("p")).to_have_text(message)
    expect(preview.locator("strong")).to_have_text("Alice")
    expect(preview.get_by_role("button")).to_have_count(0)
    assert preview.evaluate(
        "node => [...node.querySelectorAll('*')].every(el => "
        "[...el.attributes].every(attr => !attr.name.startsWith('data-')))"
    )


def test_whitespace_validation_preserves_draft(page: Page):
    page.goto("/rooms/42")
    form = page.get_by_role("form", name="Message composer")
    field = form.get_by_label("Message", exact=True)
    field.fill("\n \t")
    form.get_by_label("Agent 2").check()
    form.get_by_label("Agent 7").check()

    with page.expect_response(
        lambda response: response.request.method == "POST"
    ) as validation:
        form.get_by_role("button", name="Preview").click()

    assert validation.value.status == 422
    expect(field).to_have_value("\n \t")
    expect(field).to_have_attribute("aria-invalid", "true")
    expect(field).to_have_attribute("aria-describedby", "message-error")
    expect(page.locator("#message-error")).to_have_text("Enter a message.")
    expect(form.get_by_label("Agent 2")).to_be_checked()
    expect(form.get_by_label("Agent 7")).to_be_checked()
    request_id = validation.value.header_value("x-request-id")
    assert request_id
    expect(page.locator("#request-id")).to_have_text(request_id)
    expect(page.get_by_role("region", name="Message preview")).to_have_count(0)

    for room in (42, 43):
        page.goto(f"/rooms/{room}")
        expect(field).to_have_value("")
        expect(form.get_by_label("Agent 2")).not_to_be_checked()
        expect(form.get_by_label("Agent 7")).not_to_be_checked()
        expect(page.get_by_role("region", name="Message preview")).to_have_count(0)
