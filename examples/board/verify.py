"""Run with the board binary or --standalone. Requires Playwright Chromium."""

import argparse
import os
import re
import shutil
import signal
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path


BOARD = Path(__file__).resolve().parent
ROOT = BOARD.parents[1]


def assets(project):
    dest = project / "public"
    dest.mkdir(exist_ok=True)
    for name in ["datastar-1.0.5.js", "Datastar-LICENSE.md"]:
        shutil.copyfile(ROOT / "examples/chat/assets" / name, dest / name)


def standalone(project):
    if (project / "target").exists():
        raise ValueError("use a fresh directory")
    manifest = (
        (BOARD / "Cargo.toml")
        .read_text()
        .replace(
            'seda = { package = "seda-web", path = "../.." }',
            f'web = {{ package = "seda-web", path = "{ROOT.as_posix()}" }}',
        )
    )
    (project / "Cargo.toml").write_text(manifest)
    shutil.copytree(BOARD / "src", project / "src")
    for file in (project / "src").glob("*.rs"):
        file.write_text(file.read_text().replace("seda::", "web::"))
    env = dict(os.environ, CARGO_TARGET_DIR=str(project / "target"))
    subprocess.run(["cargo", "build"], cwd=project, env=env, check=True)
    for edges in ("normal,build", "features,no-dev", "dev"):
        text = subprocess.check_output(
            ["cargo", "tree", "-e", edges], cwd=project, env=env, text=True
        )
        (project / f"{edges}.txt").write_text(text)
        assert not re.search(r"\b(seda-chat|sqlx|opentelemetry|reqwest)\b", text)
    print("Independent build and dependency audit passed", project)
    return project / "target/debug/seda-board"


@contextmanager
def server(binary, mode):
    with (
        tempfile.TemporaryFile(mode="w+") as log,
        subprocess.Popen(
            [binary],
            env=dict(os.environ, BOARD_PORT="0", BOARD_TRACE=mode),
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        ) as proc,
    ):
        try:
            url = proc.stdout.readline().strip()
            assert url.startswith("http://127.0.0.1:")
            yield url
        finally:
            proc.send_signal(signal.SIGINT)
            try:
                assert proc.wait(5) == 0
            except subprocess.TimeoutExpired:
                proc.kill()
                raise
        log.seek(0)
        output = log.read()
        if mode == "local":
            for signal_name in [
                "board request",
                "board publication",
                "board delivery",
                "board enqueue",
                "seda.writer.events",
                "seda.http.head.duration",
                "seda.writer.first.duration",
                "seda.relay.publish.duration",
            ]:
                assert signal_name in output, signal_name
            assert "private-marker" not in output and "proofs" not in output
            for event in ("board delivery", "board enqueue"):
                receivers = {
                    match[1]
                    for line in output.splitlines()
                    if event in line
                    and "revision=1 " in line + " "
                    and (match := re.search(r'receiver="?(\d+)', line))
                }
                assert len(receivers) == 2, (event, receivers)
        else:
            assert not output


def rapid_changes(a, b):
    a.evaluate("""() => {
        const send = window.fetch.bind(window)
        const gate = new Promise(resolve => window.releaseFirst = resolve)
        window.writes = []
        window.fetch = async (url, init) => {
            if (String(url).endsWith('/tasks/1')) {
                writes.push(init.body.get('done'))
                if (writes.length === 1) await gate
            }
            return send(url, init)
        }
    }""")
    box = a.locator("#task-1")
    box.click()
    a.wait_for_function("writes.length === 1")
    box.click()
    a.locator("#task-3").click()
    expect(b.locator("#task-3")).to_be_checked()
    assert a.evaluate("writes") == ["true"]
    a.evaluate("releaseFirst()")
    for viewer in (a, b):
        expect(viewer.locator("#tasks")).to_have_attribute("data-revision", "5")
        expect(viewer.locator("#task-1")).not_to_be_checked()
        expect(viewer.locator("output")).to_have_text("1 of 3 complete")
    assert a.evaluate("writes") == ["true", "false"]
    a.locator("#task-3").click()
    for viewer in (a, b):
        expect(viewer.locator("output")).to_have_text("0 of 3 complete")


def verify(binary, browser, mode):
    with server(binary, mode) as url, server(binary, "off") as isolated:
        a, b, other = [browser.new_context().new_page() for _ in range(3)]
        connections = []
        for page, target in ((a, url), (b, url), (other, isolated)):
            page.on(
                "request",
                lambda r: connections.append(r.url) if "/board/live" in r.url else None,
            )
            page.goto(target)
            expect(page.locator("#board")).to_have_class("enhanced")
            expect(page.locator("output")).to_have_text("0 of 3 complete")
        for page, checked in [(a, True), (b, False)]:
            box = page.locator("#task-1")
            box.focus()
            box.press("Space")
            for viewer in (a, b):
                expect(viewer.locator("output")).to_have_text(
                    f"{int(checked)} of 3 complete"
                )
                expect(viewer.locator("#task-1")).to_be_checked(checked=checked)
                expect(viewer.locator("#tasks form")).to_have_count(3)
                expect(viewer.locator("#row-2 label")).to_have_text(
                    'Review "Ink & Paper" <proofs>'
                )
                expect(
                    viewer.locator("#tasks proofs, #tasks script, #tasks [onclick]")
                ).to_have_count(0)
            expect(box).to_be_focused()
        rapid_changes(a, b)
        assert len(connections) == 3, connections
        assert (
            a.request.post(url + "/tasks/1", form={"done": "private-marker"}).status
            == 400
        )
        a.route("**/board/tasks/1", lambda route: route.fulfill(status=400))
        a.locator("#task-1").click()
        expect(a.locator("#notice")).to_contain_text("Update failed")
        expect(a.locator("#task-1")).not_to_be_checked()
        expect(b.locator("#task-1")).not_to_be_checked()
        b.goto("about:blank")
        a.locator("#task-2").check()
        expect(a.locator("output")).to_have_text("1 of 3 complete")
        b.goto(url)
        expect(b.locator("#task-2")).to_be_checked()
        expect(other.locator("output")).to_have_text("0 of 3 complete")
        native = browser.new_context(java_script_enabled=False).new_page()
        native.goto(url)
        for count in (0, 1):
            native.locator("#task-2").click()
            with native.expect_response(
                lambda r: r.request.method == "POST"
            ) as response:
                native.locator("#row-2 button").click()
            assert response.value.status == 303
            expect(native.locator("output")).to_have_text(f"{count} of 3 complete")
            expect(a.locator("output")).to_have_text(f"{count} of 3 complete")
        for page in [native, a, b, other]:
            page.context.close()
    print(mode, "native and two-viewer checks passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--standalone", type=Path)
    parser.add_argument("--assets-only", action="store_true")
    args = parser.parse_args()
    project = args.standalone or BOARD
    assets(project)
    if not args.assets_only:
        from playwright.sync_api import expect, sync_playwright

        binary = (
            standalone(project) if args.standalone else ROOT / "target/debug/seda-board"
        )
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            for mode in ("off", "local"):
                verify(binary, browser, mode)
            browser.close()
