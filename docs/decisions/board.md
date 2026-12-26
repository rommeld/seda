# Consumer decisions

## Distribution and ownership

Use `seda-web` for distribution and `seda` for the library target and import. This distinguishes the web framework without changing application imports. The preview declaration is `seda = { package = "seda-web", version = "=0.1.0-preview.1" }`.

All four packages share that version. `seda-path`, `seda-writer` and `seda-macros` retain their dependency keys. Their Rust targets use underscores. Path and Writer are independent. Macros needs path. The facade needs all three. Keep board, chat and benchmarks private.

On 2026-12-26 crates.io returned 404 for each name and its underscore spelling. No registry owner was listed. The maintainer confirmed a verified email and an unexpired `publish-new` scope covering all four names. Neither a lookup nor a dry run reserves a name or guarantees permission. Recheck names, versions and account access before tagging and uploading. If any name conflicts, stop and rehearse the graph again with a verified replacement.

## Routing

Keep matchit private. Both applications use `route!` for captures and reverse URLs. A second router would duplicate method, precedence and decoding rules. `tests/routes.rs` checks encoded values, static precedence and fallback scopes. The board tests send generated actions over HTTP. Revisit for a concrete unsupported route or a measured dispatch bottleneck.

## Rendering

Keep Maud behind `seda::Html` rather than maintain another template compiler. Board renders one task fragment for both views. Chat composes its timeline and composer separately. Both generate `action` from a typed parameter before interpolating escaped text. Static script source is trusted, task and message text are not. Do not interpolate user values into executable expressions. Reconsider a native helper if repeated expression serialization cannot be solved with a typed function.

## Tower

Keep service composition outside the router. `boundary.rs` generates a request ID, propagates it and mounts `ServeDir` before dispatch. Strip `/assets` only at a segment boundary. `/assets` becomes `/`, `/assets/sub/a?x=1` becomes `/sub/a?x=1`. The mount owns missing paths and has no index. `/assetsother` stays with Seda. The adapter does not buffer bodies. `oneshot` polls and calls the same service. Pre-response errors become 500. Later body errors end the response. A service must accept `http::Request<hyper::body::Incoming>` and return a sendable byte body with a boxable error. The outer service must be cloneable with a sendable future. This does not adapt framework extractors. Revisit a public mount helper when another consumer needs the same policy.

## Telemetry

Keep the [subscriber application-owned](telemetry.md). The board needs neither chat's summary adapter nor an exporter. In local output match the request ID across the response and scope. Follow the revision from `board publication` to `board delivery` and `board enqueue` on the separate live request. `seda.http`, `seda.relay` and `seda.writer.events` describe dispatch, subscription activity and queue handoff. Enqueue does not prove receipt. Use the two-browser check for that. Revisit an adapter only if both applications need the same aggregation.

## Writer

Keep the consuming API based on the [matched comparison](writer.md). Owned responses remain available when early commitment does not matter.

## Independent check

Run `cargo test --locked --workspace --all-features` and `cargo build --locked -p seda-board`. Use `uv run --no-project --with playwright playwright install chromium` once. Run `uv run --no-project --with playwright python examples/board/verify.py --standalone "$(mktemp -d)"` from the root with nightly active. The script builds a fresh copy under a renamed dependency and saves separate normal, feature and dev trees there. The public imports are Seda, HTTP, Hyper, Tower, Maud, Tokio, Serde and tracing. No SQLx, provider or OTLP dependency is needed.

Compare `mounted_and_live_requests` with chat's `live_denial_and_head_never_subscribe_and_revocation_ends_the_stream`. Compare `gap_and_initial_race` with `missed_publication_and_overflow_recover_without_a_second_write`. Run `cargo test -p seda-board -- --ignored` for the HTTP/2 stalled window, gap, disconnect and fresh snapshot. Chat's counterpart is `h2_stalled_window_keeps_sibling_usable_and_releases_permits`. The live and supervision suites cover shared handoff and disconnect rules. `tests/ui/action_params.rs` reports the wrong public parameter type at `SET.action`, before rendering begins.

For DEN-241 a different developer must start from the quick start without reading the reference implementation. Record revision, tools, commands, confusing imports, any help, two-browser results and telemetry observations in Linear. Repeat failed steps from clean state. A copied consumer build is not independent reproduction.
