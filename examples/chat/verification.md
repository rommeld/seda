# Verify the local room preview

Start the chat example in one terminal:

```sh
	cargo run --locked -p seda-chat
```

Run the browser check in another terminal. Install the Playwright Chromium
build first, or set `CHROMIUM` to the path of a compatible Chromium executable.

```sh
	uv run --no-project --with playwright playwright install chromium
	uv run --no-project --with playwright python examples/chat/check-preview.py
	cargo test --workspace --locked
```

Chromium 143.0.7499.4 passed the browser check. The form posted to its rendered
target. The preview displayed `<button>send</button>` as text and created no
button or Datastar attribute. Submitting whitespace preserved the draft and
both selected agents on the `422` page. Reopening either room showed no draft.

The Rust tests check a renamed preview route, distinct request IDs, and `400`,
`413`, and `415` responses over HTTP.

## R02 middleware order

The supplied R02 contract puts Tower outside dispatch. Dispatch selects the
route and matching scopes before running handler middleware. The [routing
test](../../tests/routes.rs) verifies Tower, parent scope, child scope,
endpoint middleware, and handler entry, followed by reverse exit for a
handler that writes and returns. It uses the same Tower-to-Hyper adapter as
`serve` and checks readiness on the service instance that handles the call.
Routing `404` and `405` responses skip endpoint middleware. A `405` retains
`Allow`, and `/rooms2` does not match the `/rooms` scope.

This verifies the order and readiness for DEN-86, not the full R02 contract.
Handlers still receive the request, typed parameters, and a `Writer`
separately. Middleware returns a response rather than a typed error.
`Next::run` returns at response handoff and does not wait for post-reply work.

## Review

Independent review is pending. Review the `Rooms` ownership boundary, request
ID propagation, byte and field limits, and the HTML escaping in `src/views.rs`
within this example.
