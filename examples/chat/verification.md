# Verify the local room preview

Run the chat browser check from the repository root with `uv` and Rust nightly.
The locked Playwright package selects the matching Chromium revision. On Linux,
add `--with-deps` before `chromium` to install system dependencies as CI does.

```sh
uv run --directory examples/chat --locked playwright install chromium
uv run --directory examples/chat --locked pytest
uv run --directory examples/chat --locked pytest --reverse
```

Each test gets a fresh loopback server and a Chromium context with JavaScript
disabled. The `browser-tests` feature adds the redirect and gated stream only
to the test build. Room data is fixed and request IDs restart with each server.

Both orders stop at the first failure without retries. Before running again,
inspect `server.log` and `trace.zip` under `examples/chat/test-results/` or
download the `chat-browser-failure` CI artifact. Open a trace with
`uv run --directory examples/chat --locked playwright show-trace /absolute/path/to/trace.zip`.

Run `cargo test --workspace --locked` separately. It doesn't require Python.
The Rust tests check a renamed preview route, distinct request IDs, and `400`,
`413`, and `415` responses over HTTP.

## R02 middleware order

The [R02 follow-up review](https://github.com/rommeld/seda/pull/2#issuecomment-7968060032)
confirms that Tower runs outside dispatch. Dispatch selects the route and
matching scopes before running handler middleware. The [routing test](../../tests/routes.rs)
verifies Tower, parent scope, child scope, endpoint middleware, and handler
entry. The response passes back through the middleware and Tower in reverse.
The test uses the same Tower-to-Hyper adapter as `serve` and checks readiness
on the service instance that handles the call.
Routing `404` and `405` responses skip endpoint middleware. A `405` retains
`Allow`, and `/rooms2` does not match the `/rooms` scope.

This verifies the order and readiness for DEN-86, not the full R02 contract.
Handlers still receive the request, typed parameters, and a `Writer`
separately. Middleware returns a response rather than a typed error.
`Next::run` returns at response handoff and does not wait for post-reply work.
The [supervision test](../../tests/supervision.rs) reads the `202` with endpoint
and scope headers before releasing the handler. The exit observer reports the
handler outcome separately.

## Review

The [complete handler review](https://github.com/rommeld/seda/pull/2#issuecomment-7968002534)
found no blocking issues in the chat handler at `1c36524`. The review checked
the `Rooms` ownership boundary, request ID propagation, form limits, HTML
escaping, and browser behavior. It identified separate multipart and asset
negotiation issues.

The comment was posted by the PR author. DEN-89 still needs a review from
another developer.
