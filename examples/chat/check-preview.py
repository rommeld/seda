import os

from playwright.sync_api import sync_playwright


with sync_playwright() as playwright:
    browser = playwright.chromium.launch(executable_path=os.environ.get("CHROMIUM"))
    page = browser.new_page()
    room = "http://127.0.0.1:8080/rooms/42"
    page.goto(room)
    form = page.get_by_role("form", name="Message composer")
    target = form.get_attribute("action")
    assert form.get_attribute("method").lower() == "post"
    assert target and target.startswith("/rooms/42/")
    message = "<button>send</button>"
    form.get_by_label("Message", exact=True).fill(message)
    with page.expect_navigation() as submitted:
        form.get_by_role("button", name="Preview").click()
    assert submitted.value.status == 200
    assert submitted.value.request.method == "POST"
    assert submitted.value.url.endswith(target)
    assert page.locator("#preview p").text_content() == message
    assert page.locator("#preview strong").text_content() == "Alice"
    assert page.locator("#preview button").count() == 0
    assert page.locator("#preview").evaluate(
        "node => [...node.querySelectorAll('*')].every(el => "
        "[...el.attributes].every(attr => !attr.name.startsWith('data-')))"
    )

    page.goto(room)
    form = page.get_by_role("form", name="Message composer")
    field = form.get_by_label("Message", exact=True)
    field.fill("\n \t")
    form.get_by_label("Agent 2").check()
    form.get_by_label("Agent 7").check()
    with page.expect_navigation() as validation:
        form.get_by_role("button", name="Preview").click()
    assert validation.value.status == 422
    assert field.input_value() == "\n \t"
    assert field.get_attribute("aria-describedby") == "message-error"
    assert page.locator("#message-error").text_content() == "Enter a message."
    assert form.locator("input:checked").count() == 2
    assert validation.value.header_value("x-request-id") == page.locator("#request-id").text_content()
    assert page.locator("#preview").count() == 0

    for path in (room, room[:-2] + "43"):
        page.goto(path)
        assert page.locator("#preview").count() == 0
        assert page.locator("textarea").input_value() == ""
    print(f"Chromium {browser.version}: preview, escaping, validation, and draft isolation passed")
    browser.close()
