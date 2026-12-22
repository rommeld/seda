use std::{
    convert::Infallible,
    future::{Ready, ready},
    net::SocketAddr,
    task::{Context, Poll},
    time::Duration,
};

use http::{Request, Response};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tower_service::Service;

use super::chat;

#[tokio::test]
async fn links_both_rooms_and_rejects_unknown_paths() {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, chat().unwrap(), async {
            let _ = stopped.await;
        }));

        let list = get(address, "/rooms").await;
        let (_, body) = http_bytes::parse_response_header_easy(&list)
            .unwrap()
            .unwrap();
        let html = std::str::from_utf8(body).unwrap();
        assert!(html.contains(r#"href="/rooms/42""#));
        assert!(html.contains(r#"href="/rooms/43""#));
        let other = get(address, "/rooms/43").await;
        assert!(
            std::str::from_utf8(&other)
                .unwrap()
                .contains("<title>Room 43</title>")
        );

        let room = get(address, "/rooms/42").await;
        let (headers, body) = http_bytes::parse_response_header_easy(&room)
            .unwrap()
            .unwrap();
        assert_eq!(headers.status().as_u16(), 200);
        assert_eq!(
            headers.headers()["content-type"],
            "text/html; charset=utf-8"
        );
        let html = std::str::from_utf8(body).unwrap();
        assert_eq!(html, super::room_html(42));
        assert!(html.contains("<title>Room 42</title>"));
        assert!(html.contains("<ol ") && html.contains("<li>Welcome to room 42!</li>"));
        assert!(html.contains("<fieldset disabled>"));

        let unknown = get(address, "/rooms/999").await;
        let (headers, body) = http_bytes::parse_response_header_easy(&unknown)
            .unwrap()
            .unwrap();
        assert_eq!(headers.status().as_u16(), 404);
        assert!(body.is_empty());

        let missing = get(address, "/m").await;
        let (headers, _) = http_bytes::parse_response_header_easy(&missing)
            .unwrap()
            .unwrap();
        assert_eq!(headers.status().as_u16(), 404);

        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("the chat server did not respond and stop in time");
}

#[tokio::test]
async fn shutdown_closes_an_active_streaming_response() {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, Echo, async {
            let _ = stopped.await;
        }));

        let mut stream = BufReader::new(TcpStream::connect(address).await.unwrap());
        stream
            .get_mut()
            .write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8\r\n\r\nping")
            .await
            .unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            assert_ne!(stream.read_until(b'\n', &mut headers).await.unwrap(), 0);
        }
        let (headers, _) = http_bytes::parse_response_header_easy(&headers)
            .unwrap()
            .unwrap();
        assert_eq!(headers.status().as_u16(), 200);
        assert_eq!(headers.headers()["content-length"], "8");
        let mut body = [0; 4];
        stream.read_exact(&mut body).await.unwrap();
        assert_eq!(&body, b"ping");

        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        assert_eq!(stream.read(&mut body).await.unwrap(), 0);
    })
    .await
    .expect("the response did not start or the active connection did not shut down in time");
}

#[derive(Clone)]
struct Echo;

impl<B> Service<Request<B>> for Echo {
    type Response = Response<B>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        ready(Ok(Response::new(request.into_body())))
    }
}

async fn get(address: SocketAddr, path: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    response
}
