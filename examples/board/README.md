# Serve a shared board

Install Git and Rust through rustup. Run `rustup toolchain install nightly`. Set `SEDA` to the absolute path of this checkout. No database or credentials are required.

## First request outside the workspace

Run the following in a shell with `SEDA` set:

```sh
cd "$(mktemp -d)"
mkdir src
cat > Cargo.toml <<EOF
[package]
name = "first-board"
version = "0.1.0"
edition = "2024"

[dependencies]
seda = { package = "seda-web", path = "$SEDA" }
tokio = { version = "1", features = ["macros", "rt", "net", "signal"] }
EOF
cat > src/main.rs <<'EOF'
use seda::{AppBuilder, Html, route};
route!(PAGE, GET, "/board", {});

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut routes = AppBuilder::new();
    routes.writer_route(&PAGE, |_, _, writer| async move {
        writer.html(Html::text("Task board")).await
    });
    let socket = tokio::net::TcpListener::bind("127.0.0.1:8081").await?;
    seda::serve(socket, routes.build()?, async { let _ = tokio::signal::ctrl_c().await; }).await?;
    Ok(())
}
EOF
cargo +nightly run
```

In another terminal run `curl -i http://127.0.0.1:8081/board`. Expect `200 OK`, `text/html; charset=utf-8` and `Task board`. Press Ctrl+C in the server terminal.

## Add the checkbox and live view

Use the [consumer manifest](Cargo.toml) for the additional dependencies. Keep the absolute path to Seda. The workspace version uses `../..` instead. No workspace feature or private crate is required.

1. Give each application an `Arc<Mutex<State>>` with a revision and a list of completion flags. Give it a separate `seda::relay::Relay::<u64>::new(std::mem::size_of_val)`. Do not hold the state lock across a write.
2. Declare `route!(SET, POST, "/board/tasks/{task}", {task:u32});`. Generate `let action = SET.action(&SetParams { task: 1 })?;` before rendering. For a newtype implement `FromStr` and `Display` instead of exposing matcher internals.
3. Use `seda::Html::from_maud(maud::html! { form method=(action.method.as_str()) action=(action.url) { label { input type="checkbox" name="done" value="true" checked[done]; (label) } button { "Save" } } })`. Render the rows and completed count inside one `section id="tasks"`. Share the fragment between page and stream.
4. Register `routes.writer_route(&SET, move |request, SetParams { task }, writer| ...)`. Clone the shared handles before entering `async move`. Decode `let change: Change = seda::input::form(request, Default::default()).await?;` with `#[derive(serde::Deserialize)] #[serde(deny_unknown_fields)] struct Change { done: Option<String> }`. Accept `true`, `false` or an absent unchecked value. Reject invalid fields before mutation. Change the revision only when the desired value differs, then publish the revision on `tasks`. Return `writer.see_other(http::HeaderValue::from_static("/board")).await` or 204 for enhanced requests.
5. Add `routes.scope(seda::Prefix::new("/board")?, |req, next| async move { let mut res = next.run(req).await; res.headers_mut().insert("cache-control", http::HeaderValue::from_static("no-store")); res });`. Check the header on `/board/missing` but not `/boardwalk`.
6. Declare `route!(LIVE, GET, "/board/live", {});`. Register `routes.writer_live(&LIVE, seda::LiveLimits::default(), subscribe, |_| http::Response::new(()))`. In the subscription closure call `let mut sub = relay.subscribe(&["tasks"], seda::relay::Limits { policy: seda::relay::Policy::DropOldest, items: 1, bytes: 64 }).expect("fixed topic");` before taking the snapshot. Open `let mut stream = writer.start_sse().await?;`. For a single-line `seda::Html` fragment, send `stream.encoded_event(&format!("event: datastar-patch-elements\ndata: elements {}\n\n", fragment.as_str())).await?;`. Await `sub.recv().await` and repeat from current state on both delivery and gap. Skip revisions already sent.
7. Copy the pinned module and license into `public` as below. Serve the module as JavaScript. Put `data-init="@get('/board/live')"` on a parent outside `#tasks` and load the module with `type="module"`. Keep Save for native forms. For enhanced changes POST the desired value using `URLSearchParams`, set `Datastar-Request: true` and restore the previous state on rejection.
8. For local telemetry add `tracing_subscriber::fmt().with_writer(std::io::stderr).init()` once in `main` before serving. Repeat without that call. See the [integration contracts](../../docs/decisions/board.md).

## Run the reference consumer

From the repository root, copy only the public module and its license. Keep secrets out of the public directory.

```sh
mkdir -p examples/board/public
cp examples/chat/assets/datastar-1.0.5.js examples/chat/assets/Datastar-LICENSE.md examples/board/public/
cargo run --locked -p seda-board
```

Open `http://127.0.0.1:8081/board` in two browser profiles. Check a task in one, uncheck it in the other, then reload. Both counts must agree. Disable JavaScript and click Save to test the redirect. These commands set rather than invert the flag:

```sh
curl -i -d done=true http://127.0.0.1:8081/board/tasks/1
curl -i -d done=false http://127.0.0.1:8081/board/tasks/1
```

Ctrl+C stops the process. Restart with `BOARD_TRACE=local cargo run --locked -p seda-board`. All edits disappear on restart. Each process owns its state and subscriptions. Relay does not replicate between processes. Use this unauthenticated example on loopback only.
