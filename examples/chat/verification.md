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

## Rehearse a single host

Run these commands at the repository root with OpenSSL 3, Python 3.13 and an HTTP/2 build of curl:

```sh
cargo test --locked -p seda-chat
cargo build --locked --release -p seda-chat --features otlp
uv run --project examples/chat --locked playwright install chromium
uv run --project examples/chat --locked python examples/chat/tests/rehearse.py
uv run --project examples/chat --locked python examples/chat/tests/failures.py
```

The [rehearsal](tests/rehearse.py) starts a disposable loopback proxy and a single worker. Both hops use HTTP/1.1. The separate `h2_reset_releases_only_one_viewer` test uses direct HTTP/2. Do not expose the test proxy. Chromium ignores server certificate errors in these isolated contexts. The socket probe verifies the fixture CA.

Keep the upstream on loopback. Set `SEDA_CHAT_ORIGIN` to the exact HTTPS origin without a trailing slash. Share a random 64-digit hexadecimal `SEDA_CHAT_PROXY_KEY` only with the proxy. The proxy must verify client certificates against a dedicated issuer. Replace incoming `X-Chat-Key` and `X-Chat-Principal` with the proxy key and verified certificate name. Only Alice, Bob and Eve map to fixture accounts. Preserve Origin and cookies. Never cache room responses. Disable compression and buffering for live responses. The upstream timeout is 40 seconds for a 15-second heartbeat.

### Check the user experience

1. Sign in as Alice and Bob in separate contexts. Open room 42. Wait for **Current** before sending a message. Eve must receive 404.
2. Compare Bob's visible message with the same complete event on the socket. Run three sends per phase. Add 600 ms to live proxy writes in the middle phase. Every delayed sample must exceed the baseline maximum by 300 ms. Every recovery sample must fall below that threshold. Half the injected delay separates the fault from local jitter. This is not a production latency target.
3. Upload a small file as Alice. Reload Bob's page to see the link. Verify a partial download. Reject a file over 1 MiB with 413. Check the private directory for leftover parts.
4. Open Bob's second tab. Delete his membership without publishing a notice. Both tabs must show **Access lost** after the next access check. The saved URL must return 404. Only Alice should see the next message.
5. Compare membership, messages, receipts, attempts, inputs and attachments with an isolated restore. The fixture removes its database, private directory and certificates on exit.

The [failure test](tests/failures.py) emulates the trusted upstream with disposable credentials. It uses local model and collector stubs. Run it only on an isolated host. It checks startup rejection, graceful and abrupt restarts, explicit retry, idle connections and unread HTTP/1.1 and HTTP/2 responses. It also checks chat delivery during independent outages.

Set `SEDA_CHAT_DASHBOARD=1` with `SEDA_TELEMETRY=local` or `otlp`. Read the JSON lines on standard error each second. Use `jq -c 'select(.dashboard) | .dashboard | del(.jobs)'` for HTTP and live delivery. Replace `.jobs` with `.http` for jobs and providers. The views share storage status, export freshness and loss counters. A null last success means no successful metric batch yet. Local mode does not export. The duration summaries accumulate until restart.

The host operator owns the three fixture alarms. For latency, use the three-send windows above. Treat a missing delivery or a server enqueue increase of 100 ms as inconclusive. The capacity alarm fires when the queue reaches its limit and clears below it. Verify all admitted attempts complete once. The export alarm fires on new loss and clears on a successful metric batch without new loss. Require a fresh export within five seconds of recovery while readiness stays healthy. The fixture exports every 250 ms. Check the failure table before restarting a service.

Set `SEDA_CHAT_USER_QUEUE`, `SEDA_CHAT_ROOM_QUEUE` and `SEDA_CHAT_PROVIDER_QUEUE` to limit queued attempts independently. Each accepts 1 through 16 and defaults to 16. The worker runs up to three attempts, at most two per room. Set `SEDA_CHAT_DRAIN_SECONDS` to 6 through 300. The default is 30. Five seconds are reserved for telemetry.

### Diagnose and recover

Check `/health/live` first. Then check `/health/ready` for storage access. Neither probe contacts the model or collector. Keep traffic off a host with failed readiness. An unexpected worker exit stops the server.

| Symptom | First check | Recovery check |
| --- | --- | --- |
| One viewer disconnects | Compare active subscriptions and Writer permits. | A sibling request succeeds on the same connection. |
| File denied | Check membership and the room association before checking the private root. | A member can read a range. A former member gets 404. |
| Bob still sees updates | Check the membership commit and wait one heartbeat. | Both tabs discard the timeline. |
| Reply interrupted | Check the saved partial text and previous worker exit. | Retry explicitly once. Check the linked attempt. |
| Drain stalls | Check forced connections and remaining worker claims. | Send SIGTERM or Ctrl+C once. Allow 30 seconds including five for telemetry. Verify zero live resources. |
| Browser update late | Compare server enqueue, socket receipt and visible time. | Restore streaming and rerun the matched probes. |
| Agent unavailable or telemetry stale | Send without agents. Compare queue time with first text. Check collector reachability independently. | Restore one dependency at a time. Verify new deliveries and fresh samples. |

For rollback, stop writes and wait for the worker to exit. Back up SQLite with `.backup`, not a copy of the active database file. Keep the matching private directory and binary. Restore to a new path and check `PRAGMA integrity_check` before starting one replacement. Never pair an old database with a newer WAL. Use an absolute, private `SEDA_CHAT_FILES` directory outside the asset tree. Without this setting the file routes are absent. After a crash, reconcile opaque names against `attachments.id` offline. Quarantine unreferenced files and staging directories before cleanup.

Do not run overlapping workers. Recovery would mark active work interrupted. If startup fails, check the storage path, write permissions and migration state before retrying. Restore missing files from the matching backup. Do not substitute files from another room. Revocation prevents new dispatch but cannot recall history already sent.

Before admitting external users, replace fixture identities with verified accounts. Restrict operator access and define retention and deletion schedules for transcripts, frozen prompts, files and backups. Test deletion after a restore. Keep remote dispatch disabled until every affected participant has consented to sharing room history.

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
