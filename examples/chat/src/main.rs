use std::{
    convert::Infallible,
    future::{Ready, ready},
    io,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::{HeaderValue, Method, Request, Response, StatusCode, header::CONTENT_TYPE};
use http_body_util::Full;
use tokio::net::TcpListener;
use tower_service::Service;

#[cfg(test)]
mod tests;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Chat room: http://{}/rooms/42", listener.local_addr()?);
    let mut interrupt = Ok(());
    seda::serve(listener, Chat, async {
        interrupt = tokio::signal::ctrl_c().await;
    })
    .await
    .inspect_err(|error| eprintln!("HTTP accept failed: {error}"))?;
    interrupt.inspect_err(|error| eprintln!("Failed to wait for Ctrl+C: {error}"))
}

#[derive(Clone)]
struct Chat;

impl<B> Service<Request<B>> for Chat {
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        ready(Ok(dispatch(request)))
    }
}

fn dispatch<B>(request: Request<B>) -> Response<Full<Bytes>> {
    let (status, content_type, body) = match (request.method(), request.uri().path()) {
        (&Method::GET, "/rooms/42") => (StatusCode::OK, "text/html; charset=utf-8", ROOM_HTML),
        _ => (
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            "Not Found\n",
        ),
    };

    let mut response = Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

const ROOM_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Room 42</title>
</head>
<body>
  <main>
    <h1>Room 42</h1>
    <ol aria-label="Messages">
      <li>Welcome to room 42!</li>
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
"#;
