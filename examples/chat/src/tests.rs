use std::{net::SocketAddr, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

use super::Chat;

#[tokio::test]
async fn serves_the_fixture_room_and_rejects_unknown_paths() {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, Chat, async {
            let _ = stopped.await;
        }));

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
        assert!(html.contains("<title>Room 42</title>"));
        assert!(html.contains("<ol ") && html.contains("<li>Welcome to room 42!</li>"));
        assert!(html.contains("<fieldset disabled>"));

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

async fn get(address: SocketAddr, path: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    response
}
