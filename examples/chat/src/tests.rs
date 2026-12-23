use super::{
    chat,
    repository::{Gate, Repository},
    request_id,
    storage_tests::{database, state},
};
use http::{Request, Response};
use scraper::{Html, Selector};
use std::{
    convert::Infallible,
    future::{Ready, ready},
    net::SocketAddr,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tower_layer::Layer as _;
use tower_service::Service;

const FORM: &str = "application/x-www-form-urlencoded";
const SHOW: &str = "/rooms/42";
const SEND: &str = "/rooms/42/messages";
const LIMIT: Duration = Duration::from_secs(5);

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
struct Reply {
    status: u16,
    headers: http::HeaderMap,
    body: String,
}
impl Reply {
    fn redirect(&self) {
        assert_eq!(self.status, 303);
        assert_eq!(self.headers["location"], SHOW);
    }
    fn field(&self, name: &str) -> String {
        let dom = Html::parse_document(&self.body);
        let selector = Selector::parse(&format!("input[name={name}]")).unwrap();
        dom.select(&selector)
            .next()
            .unwrap()
            .attr("value")
            .unwrap()
            .into()
    }
    fn form(&self, text: &str) -> String {
        format!(
            "message={text}&csrf={}&submission_key={}",
            self.field("csrf"),
            self.field("submission_key")
        )
    }
}

impl Server {
    async fn start(repo: Repository) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(seda::serve(
            listener,
            request_id::Layer.layer(chat(repo).unwrap()),
            async {
                let _ = stopped.await;
            },
        ));
        Self { addr, stop, task }
    }
    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(LIMIT, self.task).await.unwrap().unwrap().unwrap();
    }
    async fn request(&self, path: &str, cookie: &str, post: Option<(&str, &str)>) -> TcpStream {
        let addr = self.addr;
        let method = if post.is_some() { "POST" } else { "GET" };
        let (media, body) = post.unwrap_or((FORM, ""));
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nCookie: {cookie}\r\nContent-Type: {media}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream
    }
    async fn exchange(&self, path: &str, cookie: &str, post: Option<(&str, &str)>) -> Reply {
        read(self.request(path, cookie, post).await).await
    }
    async fn login(&self, human: i64) -> String {
        let r = self
            .exchange(&format!("/login/{human}"), "", Some((FORM, "")))
            .await;
        assert_eq!(r.status, 303);
        r.headers["set-cookie"]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .into()
    }
    async fn room(&self, cookie: &str) -> Reply {
        self.exchange(SHOW, cookie, None).await
    }
    async fn submit(&self, cookie: &str, body: &str) -> Reply {
        self.exchange(SEND, cookie, Some((FORM, body))).await
    }
}

async fn read(mut socket: TcpStream) -> Reply {
    let mut bytes = Vec::new();
    timeout(LIMIT, socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let (head, body) = http_bytes::parse_response_header_easy(&bytes)
        .unwrap()
        .unwrap();
    let mut headers = http::HeaderMap::new();
    for (name, value) in head.headers() {
        headers.insert(
            http::HeaderName::from_bytes(name.as_str().as_bytes()).unwrap(),
            http::HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        );
    }
    Reply {
        status: head.status().as_u16(),
        headers,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

#[tokio::test]
async fn concurrent_native_submissions_and_profile_refresh() {
    let (_file, repo) = database().await;
    let s = Server::start(repo.clone()).await;
    let alice = s.login(1).await;
    let bob = s.login(2).await;
    let first = s.room(&alice).await;
    assert!(
        first
            .body
            .contains(r#"method="POST" action="/rooms/42/messages""#)
    );
    assert_eq!(
        first.headers["x-request-id"],
        first.headers["x-room-request-id"]
    );
    assert_ne!(first.field("csrf"), first.field("submission_key"));
    assert!(!first.body.contains("agent_id"));
    assert!(!first.body.contains("name=\"author"));
    let form = first.form("hello&author=Bob&human=2");
    let (a, b) = tokio::join!(s.submit(&alice, &form), s.submit(&alice, &form));
    a.redirect();
    b.redirect();
    for user in [&alice, &bob] {
        let page = s.room(user).await;
        assert_eq!(
            page.body
                .matches("<strong>Alice</strong><p style=\"white-space: pre-wrap\">hello</p>")
                .count(),
            1
        );
    }
    let conflict = s.submit(&alice, &first.form("changed")).await;
    assert_eq!(conflict.status, 409);
    assert!(!conflict.headers.contains_key("location"));
    let second = s.room(&alice).await;
    assert_ne!(
        first.field("submission_key"),
        second.field("submission_key")
    );
    assert_eq!(state(&repo).await, (3, 1, 2, 1, 0, 0));
    s.submit(&alice, &second.form("hello")).await.redirect();
    for user in [&alice, &bob] {
        let page = s.room(user).await;
        assert_eq!(page.body.matches(">hello</p>").count(), 2);
        assert!(page.body.find("message-42-2").unwrap() < page.body.find("message-42-3").unwrap());
    }
    assert_eq!(state(&repo).await, (4, 2, 3, 2, 0, 0));
    sqlx::query("DELETE FROM members WHERE human=1 AND room=42")
        .execute(&repo.pool)
        .await
        .unwrap();
    assert_eq!(s.submit(&alice, &form).await.status, 404);
    assert_eq!(s.room(&alice).await.status, 404);
    s.close().await;
}

#[tokio::test]
async fn rejected_forms_never_allocate() {
    let (_file, repo) = database().await;
    let s = Server::start(repo.clone()).await;
    let alice = s.login(1).await;
    let bob = s.login(2).await;
    let eve = s.login(3).await;
    let page = s.room(&alice).await;
    let body = page.form("hi");
    let list = s.exchange("/rooms", &eve, None).await;
    assert_eq!(list.status, 200);
    assert!(!list.body.contains("42"));
    assert_eq!(s.room(&eve).await.status, 404);
    assert_eq!(s.submit(&eve, &body).await.status, 404);
    for cookie in ["", "chat=invalid"] {
        assert_eq!(s.room(cookie).await.status, 401);
        assert_eq!(s.submit(cookie, &body).await.status, 401);
    }
    assert_eq!(s.submit(&bob, &body).await.status, 403);
    let csrf = page.field("csrf");
    let key = page.field("submission_key");
    for (media, form, status) in [
        ("text/plain", body.clone(), 415),
        (FORM, format!("message=hi&submission_key={key}"), 403),
        (FORM, format!("message=hi&csrf={csrf}"), 400),
        (FORM, format!("{body}&submission_key={key}"), 400),
        (FORM, body.replace(&key, "bad"), 400),
        (FORM, page.form("%ZZ"), 400),
        (FORM, page.form(&"a".repeat(16384)), 413),
        (FORM, page.form(&"b".repeat(4097)), 413),
        (FORM, format!("{body}&agent_id=2"), 422),
        (FORM, format!("{body}&agent_id=7"), 422),
        (FORM, format!("{body}&agent_id=123"), 422),
    ] {
        let r = s.exchange(SEND, &alice, Some((media, &form))).await;
        assert_eq!(r.status, status, "{form}");
    }
    let invalid = s.submit(&alice, &page.form("%0A+%09")).await;
    assert_eq!(invalid.status, 422);
    assert_eq!(invalid.field("submission_key"), key);
    assert!(invalid.body.contains("\n \t</textarea>"));
    assert_eq!(state(&repo).await, (2, 0, 1, 0, 0, 0));
    sqlx::query(
        "CREATE TRIGGER fail AFTER INSERT ON receipts BEGIN SELECT RAISE(ABORT,'rollback'); END",
    )
    .execute(&repo.pool)
    .await
    .unwrap();
    let failed = s.submit(&alice, &body).await;
    assert_eq!(failed.status, 500);
    assert!(!failed.headers.contains_key("location"));
    assert_eq!(state(&repo).await, (2, 0, 1, 0, 0, 0));
    s.close().await;
}

#[tokio::test]
async fn no_response_before_commit() {
    let (_file, mut repo) = database().await;
    let gate = Gate::default();
    repo.before_commit = Some(gate.clone());
    let s = Server::start(repo.clone()).await;
    let alice = s.login(1).await;
    let form = s.room(&alice).await.form("committed");
    let socket = s.request(SEND, &alice, Some((FORM, &form))).await;
    timeout(LIMIT, gate.reached.notified()).await.unwrap();
    assert_eq!(state(&repo).await, (2, 0, 1, 0, 0, 0));
    assert_eq!(
        socket.try_read(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    gate.resume.notify_one();
    read(socket).await.redirect();
    assert!(s.room(&alice).await.body.contains(">committed</p>"));
    s.close().await;
}

#[tokio::test]
async fn lost_redirect_replays_after_database_and_session_restart() {
    let (file, mut repo) = database().await;
    let gate = Gate::default();
    repo.after_commit = Some(gate.clone());
    let s = Server::start(repo.clone()).await;
    let alice = s.login(1).await;
    let first = s.room(&alice).await;
    let body = first.form("survived");
    let socket = s.request(SEND, &alice, Some((FORM, &body))).await;
    timeout(LIMIT, gate.reached.notified()).await.unwrap();
    assert_eq!(state(&repo).await, (3, 1, 2, 1, 0, 0));
    drop(socket);
    gate.resume.notify_one();
    s.close().await;
    repo.pool.close().await;
    let repo = Repository::open(file.path()).await.unwrap();
    let s = Server::start(repo.clone()).await;
    assert_eq!(s.room(&alice).await.status, 401);
    let alice = s.login(1).await;
    let fresh = s.room(&alice).await.field("csrf");
    assert_ne!(fresh, first.field("csrf"));
    s.submit(&alice, &body.replace(&first.field("csrf"), &fresh))
        .await
        .redirect();
    assert_eq!(
        s.room(&alice).await.body.matches(">survived</p>").count(),
        1
    );
    assert_eq!(state(&repo).await, (3, 1, 2, 1, 0, 0));
    s.close().await;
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
