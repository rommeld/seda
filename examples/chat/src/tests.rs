use std::{
    convert::Infallible,
    future::{Ready, ready},
    net::SocketAddr,
    task::{Context, Poll},
    time::Duration,
};

use http::{Request, Response};
use scraper::{Html as Dom, Selector};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tower_layer::Layer as _;
use tower_service::Service;

use super::{
    build_chat, chat, preview_route,
    repository::{self, Message, Repository, Room, State},
};

#[tokio::test]
async fn links_both_rooms_and_rejects_unknown_paths() {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(
            listener,
            super::request_id::Layer.layer(chat().unwrap()),
            async {
                let _ = stopped.await;
            },
        ));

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
        assert!(html.contains("<title>Room 42</title>"));
        assert!(html.contains("Welcome to room 42!"));
        assert_eq!(
            headers.headers()["x-request-id"],
            headers.headers()["x-room-request-id"]
        );
        let dom = Dom::parse_document(html);
        assert_eq!(attribute(&dom, "form", "action"), "/rooms/42/preview");
        assert!(
            dom.select(&selector("fieldset[disabled], button[disabled]"))
                .next()
                .is_none()
        );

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
async fn concurrent_rooms_use_the_repository_injected_into_each_app() {
    timeout(Duration::from_secs(5), async {
        async fn serve_fixtures(
            id: u64,
            message: &str,
        ) -> (
            SocketAddr,
            oneshot::Sender<()>,
            tokio::task::JoinHandle<std::io::Result<()>>,
        ) {
            let repository = Repository::new(vec![
                Room {
                    id: 42,
                    messages: vec![Message {
                        sequence: 1,
                        author: "System",
                        body: message.into(),
                        state: State::Complete,
                    }],
                },
                Room {
                    id,
                    messages: vec![],
                },
            ]);
            let app =
                build_chat(repository, preview_route("/rooms/{room}/preview").unwrap()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stop, stopped) = oneshot::channel();
            let server = tokio::spawn(seda::serve(listener, app, async { stopped.await.unwrap() }));
            (address, stop, server)
        }

        let (left, stop_left, left_server) = serve_fixtures(101, "Welcome to the left app").await;
        let (right, stop_right, right_server) =
            serve_fixtures(202, "Welcome to the right app").await;
        for (address, own_room, other_room, message) in [
            (left, 101, 202, "Welcome to the left app"),
            (right, 202, 101, "Welcome to the right app"),
        ] {
            let (list, first, second) = tokio::join!(
                get(address, "/rooms"),
                get(address, "/rooms/42"),
                get(address, "/rooms/42")
            );
            let (head, body) = http_bytes::parse_response_header_easy(&list)
                .unwrap()
                .unwrap();
            assert_eq!(head.status().as_u16(), 200);
            let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
            let links: Vec<_> = dom
                .select(&selector("a"))
                .filter_map(|link| link.attr("href"))
                .collect();
            assert_eq!(links, ["/rooms/42", &format!("/rooms/{own_room}")]);
            for response in [first, second] {
                let (head, body) = http_bytes::parse_response_header_easy(&response)
                    .unwrap()
                    .unwrap();
                assert_eq!(head.status().as_u16(), 200);
                let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
                assert_eq!(text(&dom, "#message-42-1 p"), message);
            }
            for (path, status) in [
                (format!("/rooms/{other_room}"), 404),
                ("/rooms/invalid".into(), 400),
            ] {
                let response = get(address, &path).await;
                let (head, _) = http_bytes::parse_response_header_easy(&response)
                    .unwrap()
                    .unwrap();
                assert_eq!(head.status().as_u16(), status);
            }
        }
        stop_left.send(()).unwrap();
        stop_right.send(()).unwrap();
        left_server.await.unwrap().unwrap();
        right_server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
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
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    exchange(address, request.as_bytes()).await
}

async fn exchange(address: SocketAddr, request: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    response
}

fn selector(value: &str) -> Selector {
    Selector::parse(value).unwrap()
}

fn attribute(dom: &Dom, css: &str, name: &str) -> String {
    dom.select(&selector(css))
        .next()
        .unwrap()
        .attr(name)
        .unwrap()
        .to_owned()
}

fn text(dom: &Dom, css: &str) -> String {
    dom.select(&selector(css)).next().unwrap().text().collect()
}

async fn post(
    address: SocketAddr,
    method: &str,
    target: &str,
    media: &str,
    body: &str,
    chunked: bool,
) -> Vec<u8> {
    let framed = if chunked {
        format!(
            "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
            body.len()
        )
    } else {
        format!("Content-Length: {}\r\n\r\n{body}", body.len())
    };
    let request = format!(
        "{method} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: {media}\r\n{framed}"
    );
    exchange(address, request.as_bytes()).await
}

#[tokio::test]
async fn preview_uses_the_rendered_action_and_keeps_drafts_request_local() {
    timeout(Duration::from_secs(5), async {
        let app = build_chat(
            repository::fixtures(),
            preview_route("/rooms/{room}/try-preview").unwrap(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(
            listener,
            super::request_id::Layer.layer(app),
            async { stopped.await.unwrap() },
        ));
        let room = get(address, "/rooms/42").await;
        let (_, body) = http_bytes::parse_response_header_easy(&room)
            .unwrap()
            .unwrap();
        let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
        let method = attribute(&dom, "form", "method");
        let target = attribute(&dom, "form", "action");
        assert_eq!(method, "POST");
        assert_eq!(target, "/rooms/42/try-preview");
        const FORM: &str = "application/x-www-form-urlencoded";
        let result = post(
            address,
            &method,
            &target,
            FORM,
            "message=%3Cbutton%3Esend%3C%2Fbutton%3E&agent_id=2&agent_id=7",
            false,
        )
        .await;
        let (headers, body) = http_bytes::parse_response_header_easy(&result)
            .unwrap()
            .unwrap();
        assert_eq!(headers.status().as_u16(), 200);
        let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
        assert_eq!(text(&dom, "#preview p"), "<button>send</button>");
        assert_eq!(text(&dom, "#preview strong"), "Alice");
        assert!(dom.select(&selector("#preview button")).next().is_none());
        assert!(dom.select(&selector("#preview *")).all(|node| {
            node.value()
                .attrs()
                .all(|(name, _)| !name.starts_with("data-"))
        }));
        let oversize = format!("message={}", "x".repeat(16 * 1024));
        for (media, draft, chunked, status) in [
            ("text/plain", "message=hello", false, 415),
            (FORM, oversize.as_str(), true, 413),
            (FORM, "message=%ZZ", false, 400),
            (FORM, "message=%0A+%09&agent_id=2&agent_id=7", false, 422),
        ] {
            let result = post(address, &method, &target, media, draft, chunked).await;
            let (headers, body) = http_bytes::parse_response_header_easy(&result)
                .unwrap()
                .unwrap();
            assert_eq!(headers.status().as_u16(), status);
            if status == 422 {
                assert_eq!(
                    headers.headers()["content-type"],
                    "text/html; charset=utf-8"
                );
                let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
                assert_eq!(text(&dom, "textarea"), "\n \t");
                assert_eq!(text(&dom, "#message-error"), "Enter a message.");
                assert_eq!(
                    attribute(&dom, "textarea", "aria-describedby"),
                    "message-error"
                );
                assert_eq!(dom.select(&selector("input[checked]")).count(), 2);
                assert!(dom.select(&selector("#preview")).next().is_none());
                assert_eq!(
                    text(&dom, "#request-id"),
                    headers.headers()["x-request-id"].to_str().unwrap()
                );
                assert_eq!(
                    headers.headers()["x-request-id"],
                    headers.headers()["x-room-request-id"]
                );
            }
        }
        let (left, right) = tokio::join!(get(address, "/rooms/42"), get(address, "/rooms/43"));
        let mut ids = Vec::new();
        for (room, response) in [(42, left), (43, right)] {
            let (headers, body) = http_bytes::parse_response_header_easy(&response)
                .unwrap()
                .unwrap();
            ids.push(headers.headers()["x-request-id"].clone());
            let dom = Dom::parse_document(std::str::from_utf8(body).unwrap());
            assert!(dom.select(&selector("#preview")).next().is_none());
            assert_eq!(text(&dom, "textarea"), "");
            assert!(
                dom.select(&selector(&format!("#message-{room}-1")))
                    .next()
                    .is_some()
            );
            assert!(!std::str::from_utf8(body).unwrap().contains("Alice"));
        }
        assert_ne!(ids[0], ids[1]);
        let bad_room = post(
            address,
            &method,
            "/rooms/999/try-preview",
            FORM,
            "message=hi",
            false,
        )
        .await;
        assert!(bad_room.starts_with(b"HTTP/1.1 404 "));
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn room_view_renders_from_fixtures_without_http() {
    let room = Room {
        id: 8,
        messages: vec![Message {
            sequence: 1,
            author: "<label>",
            body: "line 1\n<svg data-on:load=bad>".into(),
            state: State::Failed,
        }],
    };
    let action = preview_route("/rooms/{room}/preview")
        .unwrap()
        .action(&super::PreviewParams { room: 8 })
        .unwrap();
    let draft = super::views::Draft {
        message: "</textarea><button>not a control</button>".into(),
        agent_id: vec![7],
    };
    let page = super::views::room(&room, &action, &draft, Some("Try again"), false, None);
    let dom = Dom::parse_document(page.as_str());
    assert_eq!(text(&dom, "#message-8-1 strong"), "<label>");
    assert_eq!(
        text(&dom, "#message-8-1 p"),
        "line 1\n<svg data-on:load=bad>"
    );
    assert_eq!(text(&dom, "#message-8-1 span"), "Failed");
    assert_eq!(text(&dom, "textarea"), draft.message);
    assert_eq!(dom.select(&selector("button")).count(), 1);
    assert!(dom.select(&selector("svg")).next().is_none());
}
