# seda

A Rust web framework for real-time hypermedia applications.

## Try the preview

This is a staging candidate, not an announcement of registry availability. Use Rust 1.95 or later and edition 2024. The registry package is `seda-web`. Import it as `seda`. After publication, create a binary with `cargo new first-page` and add these entries under `[dependencies]`:

```toml
seda = { package = "seda-web", version = "=0.1.0-preview.1" }
http = "1"
tokio = { version = "1", features = ["macros", "rt", "net", "signal"] }
```

Before publication, replace `version = "=0.1.0-preview.1"` with `path = "/absolute/path/to/seda"` in a checkout of this revision. Replace `src/main.rs` with:

```no_run
use seda::{AppBuilder, Html, Prefix, route};

route!(PAGE, GET, "/desk", {});
route!(SHOW, GET, "/desk/{item}", { item: u32 });
route!(LIVE, GET, "/desk/live", {});

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut routes = AppBuilder::new();
    routes.scope(Prefix::new("/desk")?, |req, next| async move {
        let mut res = next.run(req).await;
        res.headers_mut().insert("cache-control", http::HeaderValue::from_static("no-store"));
        res
    });
    let action = SHOW.action(&ShowParams { item: 7 })?;
    routes.writer_route(&PAGE, move |_, _, writer| {
        let page = format!(r#"<!doctype html><title>Desk</title>
            <form method="{}" action="{}"><button>Open item</button></form>
            <output id="state">Waiting</output><script>
            const feed = new EventSource('/desk/live');
            feed.onmessage = e => {{ document.querySelector('#state').textContent = e.data; feed.close() }};
            </script>"#, action.method, action.url);
        async move { writer.html(Html::trusted_markup(page)).await }
    });
    routes.writer_route(&SHOW, |_, p, writer| async move {
        writer.html(Html::text(&format!("Item {}", p.item))).await
    });
    routes.writer_live(&LIVE, Default::default(), |_, _, writer| async move {
        let mut stream = writer.start_sse().await?;
        stream.event("Connected").await?;
        stream.finish().await
    }, |_| http::Response::new(()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8082").await?;
    seda::serve(listener, routes.build()?, async { let _ = tokio::signal::ctrl_c().await; }).await?;
    Ok(())
}
```

Run `cargo run` and open `http://127.0.0.1:8082/desk`. The event changes **Waiting** to **Connected**. Select **Open item** to see **Item 7**. Stop with Ctrl+C. Only pass trusted markup to `Html::trusted_markup`. Use `Html::text` or Maud interpolation for user input.

## Run the private examples

Use the matching [source checkout](https://github.com/rommeld/seda) and its nightly toolchain. After tagging, check out `v0.1.0-preview.1`. The examples are not part of the registry archives.

* [Shared task board](https://github.com/rommeld/seda/blob/main/examples/board/README.md): copy the pinned module and license as documented, then run `cargo run --locked -p seda-board`. Open `http://127.0.0.1:8081/board` in two tabs. The second tab follows checkbox changes. A gap triggers a fresh snapshot. Restart loses all tasks and edits. Relay is process-local. Multiple servers need shared state and cross-process notifications.
* [Chat](https://github.com/rommeld/seda/blob/main/examples/chat/verification.md): run `SEDA_CHAT_DB="$(mktemp -d)/chat.db" SEDA_CHAT_PROVIDER=fake cargo run --locked -p seda-chat`. Open `http://127.0.0.1:8080/login` in two profiles as Alice and Bob. Send a message in room 42 with Planner selected. The local fake needs no key. Keep debug login on loopback. SQLite retains messages until you delete the disposable directory. Restart clears sessions. Opting into `SEDA_CHAT_PROVIDER=ollama` sends instructions, recent completed messages, names and the new message to a local model. Obtain consent first.

Seda never installs a subscriber. Board uses `BOARD_TRACE=local`. Chat defaults to disabled. Set `SEDA_TELEMETRY=local` for a summary or build chat with `--features otlp` and set `SEDA_TELEMETRY=otlp` plus a trusted collector endpoint. If enqueue is fast but updates appear late, compare complete SSE events directly and through the proxy. Check buffering and compression before measuring browser rendering. See the [signal catalog](https://github.com/rommeld/seda/blob/main/docs/decisions/telemetry.md).
