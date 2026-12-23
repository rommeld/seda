from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
from playwright.sync_api import Error


@pytest.fixture
def serve():
    servers = []

    def start(handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        servers.append(server)
        Thread(target=server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{server.server_port}"

    yield start
    for server in reversed(servers):
        server.shutdown()
        server.server_close()


@pytest.fixture
def received():
    return []


@pytest.fixture
def chat_url(serve, received):
    class Target(BaseHTTPRequestHandler):
        def do_GET(self):
            received.append(self.path)
            self.send_response(200)
            self.end_headers()

    target = serve(Target)

    class Entry(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(303)
            self.send_header("Location", target + "/target")
            self.end_headers()

    return serve(Entry)


def test_redirect_cannot_leave_chat_origin(page, received):
    with page.expect_response("/entry") as redirect:
        with pytest.raises(Error, match="ERR_BLOCKED_BY_CLIENT"):
            page.goto("/entry")
    assert redirect.value.status == 303
    assert received == []
