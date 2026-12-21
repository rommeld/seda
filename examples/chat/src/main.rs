use std::future::ready;

use anyhow::{Context, Result};
use http::{HeaderValue, Response, StatusCode, header::CONTENT_TYPE};
use seda::{App, AppBuilder, route};
use tokio::net::TcpListener;

#[cfg(test)]
mod tests;

route!(LIST, GET, "/rooms", {});
route!(SHOW, GET, "/rooms/{room}", { room: u64 });
const ROOMS: [u64; 2] = [42, 43];

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let app = chat()?;
    let path = LIST
        .href(&ListParams {})
        .context("failed to generate room list URL")?;
    let address = "127.0.0.1:8080";
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to bind chat server to {address}"))?;
    println!("Chat rooms: http://{address}{path}");
    let mut interrupt = Ok(());
    seda::serve(listener, app, async {
        interrupt = tokio::signal::ctrl_c().await;
    })
    .await
    .context("HTTP accept failed")?;
    interrupt.context("failed to wait for Ctrl+C")
}

fn chat() -> Result<App> {
    let mut links = String::new();
    for room in ROOMS {
        let href = SHOW
            .href(&ShowParams { room })
            .with_context(|| format!("failed to generate URL for room {room}"))?;
        links.push_str(&format!(r#"<li><a href="{href}">Room {room}</a></li>"#));
    }
    let list = format!("<!doctype html><title>Rooms</title><h1>Rooms</h1><ul>{links}</ul>");
    let mut builder = AppBuilder::new();
    builder.route(&LIST, move |_, _| ready(html(list.clone())));
    builder.route(&SHOW, |_, ShowParams { room }| async move {
        if !ROOMS.contains(&room) {
            let mut response = Response::default();
            *response.status_mut() = StatusCode::NOT_FOUND;
            return response;
        }
        html(room_html(room))
    });
    builder.build().context("failed to build chat routes")
}

fn html(body: String) -> Response<String> {
    let mut response = Response::new(body);
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    response
}

fn room_html(room: u64) -> String {
    format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Room {room}</title>
</head>
<body>
  <main>
    <h1>Room {room}</h1>
    <ol aria-label="Messages">
      <li>Welcome to room {room}!</li>
    </ol>
    <form aria-label="Message composer">
      <fieldset disabled>
        <label for="message">Message</label>
        <textarea id="message" name="message"></textarea>
        <button type="submit">Send</button>
      </fieldset>
    </form>
  </main>
</body>
</html>
"#
    )
}
