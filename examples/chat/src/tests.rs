use super::{
    build_chat,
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
const LIVE: &str = "/rooms/42/live";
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
        Self::with_limits(repo, seda::LiveLimits::default()).await
    }

    async fn with_limits(repo: Repository, limits: seda::LiveLimits) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(seda::serve(
            listener,
            request_id::Layer.layer(build_chat(repo, limits).unwrap()),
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
        let method = if post.is_some() { "POST" } else { "GET" };
        self.request_with(method, path, cookie, post, "").await
    }
    async fn request_with(
        &self,
        method: &str,
        path: &str,
        cookie: &str,
        post: Option<(&str, &str)>,
        headers: &str,
    ) -> TcpStream {
        let addr = self.addr;
        let (media, body) = post.unwrap_or((FORM, ""));
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nCookie: {cookie}\r\n{headers}Content-Type: {media}\r\nContent-Length: {}\r\n\r\n{body}",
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

    async fn datastar(&self, cookie: &str, body: &str) -> Reply {
        read(
            self.request_with(
                "POST",
                SEND,
                cookie,
                Some((FORM, body)),
                "Datastar-Request: true\r\n",
            )
            .await,
        )
        .await
    }
}

async fn read(mut socket: TcpStream) -> Reply {
    let mut bytes = Vec::new();
    timeout(LIMIT, socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    parse_reply(&bytes)
}

fn parse_reply(bytes: &[u8]) -> Reply {
    let (head, body) = http_bytes::parse_response_header_easy(bytes)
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

struct EventStream {
    socket: BufReader<TcpStream>,
    pending: Vec<u8>,
}

impl EventStream {
    async fn open(server: &Server, cookie: &str) -> Self {
        let mut socket = BufReader::new(server.request(LIVE, cookie, None).await);
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            assert_ne!(
                timeout(LIMIT, socket.read_until(b'\n', &mut headers))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        }
        let reply = parse_reply(&headers);
        assert_eq!(reply.status, 200);
        assert_eq!(reply.headers["content-type"], "text/event-stream");
        assert_eq!(reply.headers["cache-control"], "no-store");
        assert_eq!(reply.headers["transfer-encoding"], "chunked");
        Self {
            socket,
            pending: vec![],
        }
    }

    async fn next(&mut self) -> Option<String> {
        timeout(LIMIT, self.read_event()).await.unwrap()
    }

    async fn read_event(&mut self) -> Option<String> {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                return Some(String::from_utf8(self.pending.drain(..end + 2).collect()).unwrap());
            }
            let mut size = String::new();
            self.socket.read_line(&mut size).await.unwrap();
            let size = usize::from_str_radix(size.trim(), 16).unwrap();
            if size == 0 {
                assert!(self.pending.is_empty());
                return None;
            }
            let mut chunk = vec![0; size + 2];
            self.socket.read_exact(&mut chunk).await.unwrap();
            assert_eq!(&chunk[size..], b"\r\n");
            self.pending.extend(&chunk[..size]);
        }
    }
}

#[tokio::test]
async fn datastar_send_replies_only_to_the_composer() {
    let (_file, repo) = database().await;
    let server = Server::start(repo.clone()).await;
    let alice = server.login(1).await;
    let bob = server.login(2).await;
    let page = server.room(&alice).await;
    let invalid = server.datastar(&alice, &page.form("%0A+%09")).await;
    assert_eq!(invalid.status, 200);
    assert_eq!(invalid.headers["content-type"], "text/event-stream");
    assert!(invalid.body.contains("Enter a message."));
    assert!(invalid.body.contains(&page.field("submission_key")));
    assert_eq!(state(&repo).await, (2, 0, 1, 0, 0, 0));
    let form = page.form("hello");
    assert_eq!(server.datastar(&bob, &form).await.status, 403);
    for _ in 0..2 {
        let reply = server.datastar(&alice, &form).await;
        assert_eq!(reply.status, 200);
        assert!(
            reply
                .body
                .starts_with("event: datastar-patch-elements\ndata: mode replace\n")
        );
        assert!(reply.body.contains("id=\"composer\""));
        assert!(!reply.body.contains(&page.field("submission_key")));
        assert!(!reply.body.contains("timeline"));
        assert!(!reply.body.contains("hello"));
    }
    assert_eq!(
        server
            .datastar(&alice, &page.form("different"))
            .await
            .status,
        409
    );
    assert_eq!(state(&repo).await, (3, 1, 2, 1, 0, 0));
    server.close().await;
}

#[tokio::test]
async fn live_initial_snapshot_wins_subscription_race_and_emits_exact_bytes() {
    let (_file, mut repo) = database().await;
    let gate = Gate::default();
    repo.before_snapshot = Some(gate.clone());
    let limits = seda::LiveLimits::default();
    let server = Server::with_limits(repo.clone(), limits.clone()).await;
    let alice = server.login(1).await;
    let page = server.room(&alice).await;
    let mut live = EventStream::open(&server, &alice).await;
    timeout(LIMIT, gate.reached.notified()).await.unwrap();
    assert_eq!(repo.subscribers(42), 1);
    server
        .submit(
            &alice,
            &page.form("line%0A%0Aevent%3A+fake%0D%22%3Cbutton%3Esend%3C%2Fbutton%3E"),
        )
        .await
        .redirect();
    gate.resume.notify_one();
    let event = live.next().await.unwrap();
    assert_eq!(
        event,
        concat!(
            "event: datastar-patch-elements\n",
            "data: elements <ol id=\"timeline\" aria-label=\"Messages\" style=\"max-height: 24rem; overflow: auto\">",
            "<li id=\"message-42-1\"><strong>System</strong><p style=\"white-space: pre-wrap\">Welcome to room 42!</p><span>Complete</span></li>",
            "<li id=\"message-42-2\"><strong>Alice</strong><p style=\"white-space: pre-wrap\">line\n",
            "data: elements \n",
            "data: elements event: fake\n",
            "data: elements &quot;&lt;button&gt;send&lt;/button&gt;</p><span>Complete</span></li></ol>\n\n",
        )
    );
    assert_eq!(
        live.next().await.unwrap(),
        "event: datastar-patch-signals\ndata: signals {\"chatCurrent\":true}\n\n"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(15)).await;
    tokio::time::resume();
    assert_eq!(live.next().await.unwrap(), ": keepalive\n\n");

    for letter in ['a', 'b', 'c'] {
        let body = server
            .room(&alice)
            .await
            .form(&letter.to_string().repeat(4000));
        server.submit(&alice, &body).await.redirect();
    }
    let mut count = 2;
    while count < 5 {
        let event = live.next().await.unwrap();
        let updated = event.matches("id=\"message-42-").count();
        assert!(updated > count);
        assert_eq!(event.matches("event: datastar-").count(), 1);
        count = updated;
        if count == 5 {
            assert!(event.len() > 8192);
        }
    }
    drop(live);
    timeout(LIMIT, async {
        while repo.subscribers(42) != 0
            || limits.stats().available_producers != 64
            || limits.stats().available_bodies != 64
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    server.close().await;
}

#[tokio::test]
async fn live_denial_and_head_never_subscribe_and_revocation_ends_the_stream() {
    let (_file, repo) = database().await;
    let limits = seda::LiveLimits::default();
    let server = Server::with_limits(repo.clone(), limits.clone()).await;
    let alice = server.login(1).await;
    let bob = server.login(2).await;
    let eve = server.login(3).await;
    let head = read(server.request_with("HEAD", LIVE, &alice, None, "").await).await;
    assert_eq!(head.status, 200);
    assert_eq!(head.headers["content-type"], "text/event-stream");
    assert!(head.body.is_empty());
    for cookie in [&eve, ""] {
        let denied = server.exchange(LIVE, cookie, None).await;
        assert_eq!(denied.status, 204);
        assert!(denied.body.is_empty());
    }
    let permits: Vec<_> = (0..64).map(|_| limits.producer().unwrap()).collect();
    assert_eq!(server.exchange(LIVE, &alice, None).await.status, 503);
    assert_eq!(repo.subscribers(42), 0);
    drop(permits);
    let mut stream = EventStream::open(&server, &bob).await;
    assert!(stream.next().await.unwrap().contains("Welcome to room 42!"));
    assert!(stream.next().await.unwrap().contains("chatCurrent"));
    sqlx::query("DELETE FROM members WHERE room=42 AND human=2")
        .execute(&repo.pool)
        .await
        .unwrap();
    server
        .submit(&alice, &server.room(&alice).await.form("private"))
        .await
        .redirect();
    assert_eq!(
        stream.next().await.unwrap(),
        "event: datastar-patch-signals\ndata: signals {\"chatAccessLost\":true}\n\n"
    );
    assert_eq!(stream.next().await, None);
    assert_eq!(repo.subscribers(42), 0);
    assert_eq!(server.exchange(LIVE, &bob, None).await.status, 204);
    server.close().await;
}

fn assert_room_markup(reply: &Reply) {
    let dom = Html::parse_document(&reply.body);
    for (selector, count) in [
        ("#room-42[data-init][data-live-url='/rooms/42/live']", 1),
        ("[data-init]", 1),
        ("#room-42 > #timeline", 1),
        (
            "#room-42 > #composer[method=POST][action='/rooms/42/messages']",
            1,
        ),
        ("#room-42 > div > #connection", 1),
        (
            "#timeline form, #timeline script, #timeline input, #timeline [data-init]",
            0,
        ),
        ("head > script[type=module][src^='/assets/']", 1),
    ] {
        assert_eq!(
            dom.select(&Selector::parse(selector).unwrap()).count(),
            count,
            "{selector}"
        );
    }
}

#[tokio::test]
async fn concurrent_native_submissions_and_profile_refresh() {
    let (_file, repo) = database().await;
    let s = Server::start(repo.clone()).await;
    let alice = s.login(1).await;
    let bob = s.login(2).await;
    let first = s.room(&alice).await;
    assert_room_markup(&first);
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
    assert_room_markup(&invalid);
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
