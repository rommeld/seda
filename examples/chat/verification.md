# Verify native chat sends

Run `cargo run --locked -p seda-chat` and open `http://127.0.0.1:8080/login`.
Only development builds offer the local accounts. The server binds to loopback.
Set `SEDA_CHAT_DB` to choose a SQLite file. The default is `chat.sqlite` in
the working directory. Restarting clears sessions but preserves messages and receipts.

The form accepts up to 4096 bytes of nonblank UTF-8 text. It defaults to human-only chat.
Fresh databases offer Planner and Critic in room 42. Select either or both.
Upgrades preserve a customized or previously used Assistant. Room 43 only shows example replies.
Only the author can cancel a queued or streaming reply. Cancellation keeps saved text and stops local consumption, not necessarily remote processing or billing.
Retry a failed or interrupted reply to reuse its original settings and history. Cancelled replies cannot be retried. Send a new message for fresh context.

## Test real replies

Run one of these commands from `examples/chat`. Each runs Planner and Critic separately with a fresh database and two Chromium sessions per profile. CI skips both providers, even if you set the flags.

- **Ollama:** Start Ollama on `127.0.0.1:11434` with `llama3.2:1b` installed. Run `SEDA_OLLAMA_SMOKE=1 uv run --locked pytest --tracing off -s -k test_ollama_turn`.
- **Codex:** Check out Cupel beside Seda and sign in with `/login openai-codex` in Cupel. Run `SEDA_CODEX_SMOKE=1 uv run --locked pytest --tracing off -s -k test_codex_turn` with Rust nightly.

The [Codex helper](tests/codex/turn.rs) accepts one fixed test conversation on loopback per profile. It sends two requests in separate tests to OpenAI using your Codex subscription, without tools or retries. Only the helper uses Cupel's login. Do not copy credentials into Seda or GitHub. This test checks chat delivery with Codex, not Ollama compatibility.

Record the provider, requested model, available model identity, host, revision, telemetry mode, and four timings. Report missing values as unavailable. Do not share browser traces, cookies, or message text.

## Verify a local reply manually

1. Use one process per SQLite file. Set `SEDA_TELEMETRY=local` for aggregate timings.
2. Leave `SEDA_CHAT_PROVIDER=fake` for offline use. For Ollama, start a local server with `llama3.2:1b` installed. Run `SEDA_CHAT_PROVIDER=ollama SEDA_TELEMETRY=local cargo run --locked -p seda-chat`. Set `SEDA_OLLAMA_ADDR` to change the loopback socket from `127.0.0.1:11434`.
3. Open room 42 as Alice and Bob in separate browser profiles. Select **Planner** and **Critic** and send a message as Alice. Check Bob's tab for the first text and the completed replies in their reserved rows.
4. Press Ctrl+C. Read `chat.agent.queue.duration` for wall-clock queue time. `chat.agent.first.duration` and `chat.agent.attempt.duration` use a monotonic clock. All three report seconds. Record the model tag and digest from `/api/tags`, host, Git revision, and telemetry mode. Exclude message text. Report missing samples as unavailable.

To change the room model, update `agents.config` and increment `version` before sending. For example:

```sql
UPDATE agents SET version=version+1, enabled=1,
	config='{"model":"llama3.2:1b","instructions":"Answer briefly."}'
WHERE room=42 AND id=8;
```

The worker uses the saved settings and the newest completed messages through the trigger. It budgets 1024 bytes for instructions and 5632 bytes for up to 100 messages including overhead. The limits are two active calls per room, three globally, 16 queued turns, 8192 context tokens, 1024 generated tokens, 16 KiB of visible output, and 90 seconds per call. After a restart, queued turns resume. Running turns become interrupted without another call.

From `examples/chat`, run `SEDA_COMPARE=1 SEDA_TELEMETRY=local uv run --locked pytest --tracing off -s -k compare_siblings`. Each row shows the condition, sample number, Bob's submit to Alice's Datastar event and visible marker, and total round time in milliseconds. Compare the times with the shutdown summaries in `test-results/*compare*/server.log`. Set `SEDA_TEST_DELAY` to `queue`, `provider`, or `delivery` to add 300 ms to that stage. Run `uv run --locked pytest -k room_42` for the seeded conversation.

## Verify receipt identity
The server identifies a send by room, account, and a 32-digit hexadecimal key.
It compares the action separately from the SHA-256 payload digest. The digest
input is the text byte count as a big-endian `u64`, the exact UTF-8 bytes,
then the sorted, distinct target IDs as big-endian `i64` values.

## Browser check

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
to the test build. Each server starts with a new temporary database.

Both orders stop at the first failure without retries. Before running again,
inspect `server.log` and `trace.zip` under `examples/chat/test-results/` or
download the `chat-browser-failure` CI artifact. Open a trace with
`uv run --directory examples/chat --locked playwright show-trace /absolute/path/to/trace.zip`.

The [browser test](tests/test_chat.py) ran with JavaScript off:

1. Sign in as Alice and Bob in separate profiles. Open room 42 in both.
2. Send `<button>send</button>` as Alice. Chromium followed the `303`.
   Bob's page stayed unchanged until refresh. Both pages then showed the
   text once under Alice's name, without a new button.
3. Send the same text from Alice's fresh form. Refresh Bob's page. Both
   profiles showed two messages at positions 2 and 3.
4. Switch Alice's profile to Eve. The list omitted room 42 and a direct
   request returned `404`. Bob could still refresh the room.

Run `cargo test -p seda-chat --locked` separately. The Rust tests use real HTTP
for concurrent submissions and a lost redirect across a restart. They don't
require Python.

## Live updates

With JavaScript on, open room 42 in separate Alice and Bob profiles. Wait for
**Current** in both profiles. Send a message as Alice. Both timelines update
without reloading. Only Alice's composer clears. If Bob goes offline and the
automatic retries end, restore the network and select **Reconnect**.

The room loads the vendored [Datastar v1.0.5 module](https://github.com/starfederation/datastar/blob/v1.0.5/bundles/datastar.js)
from a fingerprinted local URL. The Rust SDK encodes the timeline and composer
patches. The live GET sends snapshots, not private composer fields.

To inspect the stream, run these commands from a temporary directory outside
the checkout while the development server is running:

```sh
	umask 077
	curl -sS -X POST -c alice.cookies http://127.0.0.1:8080/login/1 -o /dev/null
	curl -N -b alice.cookies http://127.0.0.1:8080/rooms/42/live
	# After stopping curl:
	rm alice.cookies
```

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
