use std::io;

use http::{HeaderValue, Response, StatusCode, header::CONTENT_TYPE};
use seda::{App, AppBuilder, BuildErrors, route};
use tokio::net::TcpListener;

#[cfg(test)]
mod tests;

route!(LIST, GET, "/rooms", {});
route!(SHOW, GET, "/rooms/{room}", { room: u64 });
const ROOMS: [u64; 2] = [42, 43];

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let app = chat().map_err(io::Error::other)?;
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!(
        "Chat rooms: http://{}{}",
        listener.local_addr()?,
        LIST.href(&ListParams {}).map_err(io::Error::other)?
    );
    let mut interrupt = Ok(());
    seda::serve(listener, app, async {
        interrupt = tokio::signal::ctrl_c().await;
    })
    .await
    .inspect_err(|error| eprintln!("HTTP accept failed: {error}"))?;
    interrupt.inspect_err(|error| eprintln!("Failed to wait for Ctrl+C: {error}"))
}

fn chat() -> Result<App, BuildErrors> {
    let mut builder = AppBuilder::new();
    builder.route(&LIST, |_, _| async {
        let links = ROOMS
            .into_iter()
            .map(|room| {
                let href = SHOW
                    .href(&ShowParams { room })
                    .expect("a numeric room ID is a valid path segment");
                format!(r#"<li><a href="{href}">Room {room}</a></li>"#)
            })
            .collect::<String>();
        html(format!(
            "<!doctype html><title>Rooms</title><h1>Rooms</h1><ul>{links}</ul>"
        ))
    });
    builder.route(&SHOW, |_, ShowParams { room }| async move {
        if !ROOMS.contains(&room) {
            let mut response = Response::default();
            *response.status_mut() = StatusCode::NOT_FOUND;
            return response;
        }
        html(room_html(room))
    });
    builder.build()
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
