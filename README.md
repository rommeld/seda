# seda

A Rust web framework for real-time hypermedia applications.

## Try the preview

This is a staging candidate, not an announcement of registry availability. Use Rust 1.95 or later and edition 2024. The registry package is `seda-web`. Import it as `seda`. After publication, create a binary with `cargo new first-page` and add these entries under `[dependencies]`:

```toml
seda = { package = "seda-web", version = "=0.1.1" }
http = "1"
tokio = { version = "1", features = ["macros", "rt", "net", "signal"] }
```

Before publication, replace `version = "=0.1.1"` with `path = "/absolute/path/to/seda"` in a checkout of this revision. Replace `src/main.rs` with:

```no_run
use seda::{AppBuilder, Html, Prefix, route};

route!(PAGE, GET, "/desk", {});
route!(SHOW, GET, "/desk/{item}", ShowParams { item: u32 });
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
