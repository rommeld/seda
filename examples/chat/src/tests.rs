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

#[tokio::test]
async fn h2_stalled_window_keeps_sibling_usable_and_releases_permits() {
    use http_body_util::{BodyExt, Empty};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    timeout(Duration::from_secs(10), async {
        let (_file, repo) = database().await;
        for i in 0..24 {
            let key = format!("{i:032x}");
            let text = "x".repeat(4000);
            repo.send(&crate::SendMessage::validate(42, 1, &key, &text, vec![]).unwrap())
                .await
                .unwrap();
        }
        let limits = seda::LiveLimits::default();
        let server = Server::with_limits(repo.clone(), limits.clone()).await;
        let cookie = server.login(1).await;
        let socket = TcpStream::connect(server.addr).await.unwrap();
        let (mut client, connection) =
            hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(1024)
                .handshake(TokioIo::new(socket))
                .await
                .unwrap();
        let driver = tokio::spawn(connection);
        let get = |path: &str| {
            Request::get(format!("http://{}{path}", server.addr))
                .header("cookie", &cookie)
                .body(Empty::<hyper::body::Bytes>::new())
                .unwrap()
        };
        let stalled = client.send_request(get(LIVE)).await.unwrap();
        while limits.stats().bytes < 16384 {
            tokio::task::yield_now().await;
        }
        for _ in 0..2 {
            let probe = client.send_request(get("/health/ready")).await.unwrap();
            assert_eq!(probe.status(), 200);
            probe.collect().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        while limits.stats().slow_sends == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(limits.stats().peak_bytes, 16384);
        drop(stalled);
        while limits.stats().active_streams != 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!((repo.subscribers(42), limits.stats().bytes), (0, 0));
        assert_eq!(
            client
                .send_request(get("/health/live"))
                .await
                .unwrap()
                .status(),
            200
        );
        drop(client);
        server.close().await;
        let _ = driver.await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn h2_reset_releases_only_one_viewer() {
    use http_body_util::{BodyExt, Empty};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    timeout(LIMIT, async {
        let (_file, repo) = database().await;
        let limits = seda::LiveLimits::default();
        let s = Server::with_limits(repo.clone(), limits.clone()).await;
        let cookie = s.login(1).await;
        let socket = TcpStream::connect(s.addr).await.unwrap();
        let (mut client, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(socket))
                .await
                .unwrap();
        let driver = tokio::spawn(connection);
        let get = |path: &str| {
            Request::get(format!("http://{}{path}", s.addr))
                .header("cookie", &cookie)
                .body(Empty::<hyper::body::Bytes>::new())
                .unwrap()
        };
        let first = client.send_request(get(LIVE)).await.unwrap();
        assert_eq!(first.version(), http::Version::HTTP_2);
        let mut healthy = client.send_request(get(LIVE)).await.unwrap().into_body();
        healthy.frame().await.unwrap().unwrap();
        assert_eq!(repo.subscribers(42), 2);
        let sibling = client.send_request(get(SHOW));
        drop(first);
        let page = sibling.await.unwrap();
        assert_eq!(page.status(), 200);
        page.collect().await.unwrap();
        while repo.subscribers(42) != 1 {
            tokio::task::yield_now().await;
        }
        let probe = client.send_request(get("/health/ready")).await.unwrap();
        assert_eq!(probe.headers()["content-type"], "application/json");
        assert_eq!(probe.headers()["cache-control"], "no-store");
        assert_eq!(
            probe.collect().await.unwrap().to_bytes(),
            r#"{"ready":true}"#
        );
        let page = s.room(&cookie).await;
        s.submit(&cookie, &page.form("survivor")).await.redirect();
        let mut received = Vec::new();
        while !String::from_utf8_lossy(&received).contains("survivor") {
            received.extend(healthy.frame().await.unwrap().unwrap().into_data().unwrap());
        }
        drop(healthy);
        drop(client);
        s.close().await;
        let _ = driver.await;
        assert_eq!(repo.subscribers(42), 0);
        let stats = limits.stats();
        assert_eq!(
            (stats.bytes, stats.active_producers, stats.active_streams),
            (0, 0, 0)
        );
    })
    .await
    .unwrap();
}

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
        Self::with_app(build_chat(repo, limits).unwrap()).await
    }
    async fn with_app(app: seda::App) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(seda::serve(listener, request_id::Layer.layer(app), async {
            let _ = stopped.await;
        }));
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

#[tokio::test]
async fn upload_abort_revocation_and_storage_failure_leave_no_files() {
    let (_file, repo) = database().await;
    let root = tempfile::tempdir().unwrap();
    let config = crate::deployment::Config {
        root: Some(root.path().to_owned()),
        ..Default::default()
    };
    let app = crate::configured_chat(
        repo.clone(),
        Default::default(),
        config,
        tokio::sync::watch::channel(false).1,
    )
    .unwrap();
    let server = Server::with_app(app).await;
    let cookie = server.login(2).await;
    let csrf = server.room(&cookie).await.field("csrf");
    let dir = root.path();
    let staged = |present: bool| async move {
        timeout(LIMIT, async {
            while dir.read_dir().unwrap().next().is_some() != present {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    };
    for mode in ["abort", "metadata", "revoke"] {
        let body = format!(
            "--x\r\nContent-Disposition: form-data; name=\"csrf\"\r\n\r\n{csrf}\r\n--x\r\nContent-Disposition: form-data; name=\"submission_key\"\r\n\r\n{}\r\n--x\r\nContent-Disposition: form-data; name=\"file\"; filename=\"sample\"\r\n\r\n{}",
            crate::session::token(),
            "x".repeat(9000)
        );
        let mut socket = TcpStream::connect(server.addr).await.unwrap();
        socket.write_all(format!("POST /rooms/42/files HTTP/1.1\r\nHost: {}\r\nCookie: {cookie}\r\nConnection: close\r\nTransfer-Encoding: chunked\r\nContent-Type: multipart/form-data; boundary=x\r\n\r\n{:x}\r\n{body}\r\n",server.addr,body.len()).as_bytes()).await.unwrap();
        staged(true).await;
        if mode == "abort" {
            drop(socket);
        } else {
            let sql = if mode == "metadata" {
                "CREATE TRIGGER reject_upload BEFORE INSERT ON attachments BEGIN SELECT RAISE(ABORT,'fixture'); END"
            } else {
                "DELETE FROM members WHERE human=2 AND room=42"
            };
            sqlx::query(sql).execute(&repo.pool).await.unwrap();
            socket
                .write_all(b"9\r\n\r\n--x--\r\n\r\n0\r\n\r\n")
                .await
                .unwrap();
            let reply = read(socket).await;
            assert_eq!(reply.status, if mode == "metadata" { 500 } else { 404 });
        }
        staged(false).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM attachments")
                .fetch_one(&repo.pool)
                .await
                .unwrap(),
            0
        );
    }
    server.close().await;
}

#[tokio::test]
async fn json_failure_is_a_safe_error_before_commit() {
    let (mut head, writer) = seda_writer::short_exchange();
    let invalid = std::collections::BTreeMap::from([((1, 2), "private")]);
    let error = seda::WriteError::Public(http::StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        writer.json(http::StatusCode::CREATED, invalid).await,
        Err(error)
    );
    assert_eq!(
        head.wait().await.unwrap_err(),
        seda_writer::HandoffError::Failed(error)
    );
}

#[tokio::test]
async fn readiness_tracks_storage_and_shutdown_without_breaking_liveness() {
    let (_file, repo) = database().await;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let app = crate::configured_chat(
        repo.clone(),
        Default::default(),
        Default::default(),
        shutdown,
    )
    .unwrap();
    let server = Server::with_app(app).await;
    for (draining, status) in [(false, 200), (true, 503), (false, 200)] {
        stop.send_replace(draining);
        assert_eq!(
            server.exchange("/health/ready", "", None).await.status,
            status
        );
    }
    repo.pool.close().await;
    let ready = server.exchange("/health/ready", "", None).await;
    assert_eq!(ready.status, 503);
    assert_eq!(ready.body, r#"{"ready":false}"#);
    assert_eq!(server.exchange("/health/live", "", None).await.status, 200);
    server.close().await;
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
        Self::from_socket(server.request(LIVE, cookie, None).await).await
    }

    async fn from_socket(stream: TcpStream) -> Self {
        let mut socket = BufReader::new(stream);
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
        let mut scanned = 0;
        loop {
            if let Some(end) = self.pending[scanned..]
                .windows(2)
                .position(|bytes| bytes == b"\n\n")
            {
                let end = scanned + end;
                return Some(String::from_utf8(self.pending.drain(..end + 2).collect()).unwrap());
            }
            scanned = self.pending.len().saturating_sub(1);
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
async fn revocation_discards_unread_frames_while_producer_is_blocked() {
    use crate::{Rooms, live, session::Sessions};
    use http_body_util::BodyExt;
    timeout(LIMIT, async {
        let (_file, repo) = database().await;
        for i in 0..8 {
            let key = format!("{i:032x}");
            let text = "x".repeat(4000);
            repo.send(&crate::SendMessage::validate(42, 1, &key, &text, vec![]).unwrap())
                .await
                .unwrap();
        }
        let sessions = Sessions::default();
        let login = sessions.login(&http::HeaderMap::new(), 2);
        let rooms = Rooms {
            repository: repo.clone(),
            sessions,
            client: std::sync::Arc::new(live::Client {
                stylesheet: String::new(),
                import_map: String::new(),
                url: String::new(),
            }),
        };
        let limits = seda::LiveLimits::default();
        let mut builder = seda::AppBuilder::<()>::new();
        builder.writer_live(
            &live::LIVE,
            limits.clone(),
            move |req, p, writer| live::subscribe(rooms.clone(), req, p.room, writer),
            |_| Response::new(()),
        );
        let app = builder.build().unwrap();
        let mut body = app
            .dispatch(
                Request::get(LIVE)
                    .header("cookie", login.split(';').next().unwrap())
                    .body(())
                    .unwrap(),
            )
            .await
            .into_body();
        while limits.stats().bytes < 16384 {
            tokio::task::yield_now().await;
        }
        sqlx::query("DELETE FROM members WHERE human=2 AND room=42")
            .execute(&repo.pool)
            .await
            .unwrap();
        while repo.subscribers(42) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(body.frame().await.unwrap().is_err());
        let stats = limits.stats();
        assert_eq!(
            (
                stats.bytes,
                stats.frames,
                stats.active_streams,
                stats.slow_sends
            ),
            (0, 0, 0, 0)
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unpolled_body_does_not_hold_a_transaction_or_block_a_healthy_viewer() {
    let metrics = crate::telemetry::tests::test_metrics();
    use crate::{Rooms, live, session::Sessions};
    use http_body_util::BodyExt;
    use std::sync::Arc;
    timeout(LIMIT, async {
        let (_file, repo) = database().await;
        let limits = seda::LiveLimits::default();
        let sessions = Sessions::default();
        let login = sessions.login(&http::HeaderMap::new(), 1);
        let cookie = login.split(';').next().unwrap();
        let rooms = Rooms {
            repository: repo.clone(),
            sessions,
            client: Arc::new(live::Client {
                stylesheet: String::new(),
                import_map: String::new(),
                url: String::new(),
            }),
        };
        let mut builder = seda::AppBuilder::<()>::new();
        builder.writer_live(
            &live::LIVE,
            limits.clone(),
            move |req, p, writer| live::subscribe(rooms.clone(), req, p.room, writer),
            |_| Response::new(()),
        );
        let app = builder.build().unwrap();
        let open = || {
            app.dispatch(
                Request::get(LIVE)
                    .header("cookie", cookie)
                    .body(())
                    .unwrap(),
            )
        };
        let stalled = open().await;
        let mut healthy = open().await.into_body();
        let mut read = async || {
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\n\n") {
                bytes.extend_from_slice(
                    &healthy.frame().await.unwrap().unwrap().into_data().unwrap(),
                );
            }
            String::from_utf8(bytes).unwrap()
        };
        assert!(read().await.contains("Welcome"));
        assert!(read().await.contains("chatCurrent"));
        for i in 1..=8 {
            let key = format!("{i:032x}");
            let text = format!("marker-{i}:{}", "x".repeat(4000));
            let cmd = crate::SendMessage::validate(42, 1, &key, &text, vec![]).unwrap();
            repo.send(&cmd).await.unwrap();
            let event = read().await;
            assert_eq!(event.matches(&text).count(), 1);
            assert!(limits.stats().peak_bytes <= 32768);
        }
        assert!(repo.changes.stats().coalesced > 0);
        assert_eq!(repo.changes.stats().items, 1);
        tokio::time::pause();
        tokio::time::advance(seda::LiveLimits::SEND_TIMEOUT).await;
        tokio::time::resume();
        while repo.subscribers(42) != 1 {
            tokio::task::yield_now().await;
        }
        assert_eq!(limits.stats().slow_sends, 1);
        assert_eq!(limits.stats().active_streams, 2);
        assert!(metrics("seda.writer.wait.duration kind=bytes") > 0.0);
        assert_eq!(limits.stats().active_producers, 1);
        drop((stalled, healthy));
        while repo.subscribers(42) != 0 {
            tokio::task::yield_now().await;
        }
        let stats = limits.stats();
        assert_eq!(
            (
                stats.bytes,
                stats.frames,
                stats.active_streams,
                stats.active_producers
            ),
            (0, 0, 0, 0)
        );
        let relay = repo.changes.stats();
        assert_eq!(
            (relay.items, relay.bytes, relay.topics, relay.subscriptions),
            (0, 0, 0, 0)
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn timeline_keeps_the_latest_hundred_and_trims_expensive_rows() {
    let (_file, repo) = database().await;
    sqlx::query("WITH RECURSIVE seq(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM seq WHERE i<102) INSERT INTO messages(room,sequence,human,body,state) SELECT 42,i,1,'short','Complete' FROM seq").execute(&repo.pool).await.unwrap();
    let room = repo.room(42, 1).await.unwrap();
    assert_eq!(room.messages.len(), 100);
    assert_eq!(room.messages[0].sequence, 3);
    assert_eq!(
        crate::views::timeline(&room, "")
            .as_str()
            .matches("<li ")
            .count(),
        100
    );
    sqlx::query("WITH RECURSIVE seq(i) AS (SELECT 103 UNION ALL SELECT i+1 FROM seq WHERE i<122) INSERT INTO messages(room,sequence,human,body,state) SELECT 42,i,1,?,'Complete' FROM seq")
        .bind(format!("x{}", "\n".repeat(4095)))
        .execute(&repo.pool)
        .await
        .unwrap();
    let server = Server::start(repo.clone()).await;
    let alice = server.login(1).await;
    let mut live = EventStream::open(&server, &alice).await;
    let event = live.next().await.unwrap();
    assert!(event.len() <= seda::LiveLimits::PATCH_BYTES);
    assert!(event.contains("message-42-122"));
    assert!(!event.contains("message-42-103\""));
    assert_eq!(
        event.matches("<li ").count(),
        server.room(&alice).await.body.matches("<li ").count()
    );
    server.close().await;
}

#[tokio::test]
async fn missed_publication_and_overflow_recover_without_a_second_write() {
    for missed in [true, false] {
        let (_file, mut repo) = database().await;
        let gate = Gate::default();
        if missed {
            repo.after_commit = Some(gate.clone());
        } else {
            repo.inbox.bytes = 1;
        }
        let server = Server::start(repo.clone()).await;
        let alice = server.login(1).await;
        let bob = server.login(2).await;
        let mut live = EventStream::open(&server, &bob).await;
        live.next().await.unwrap();
        assert!(live.next().await.unwrap().contains("chatCurrent"));
        let form = server.room(&alice).await.form("repaired");
        let submitted = server.request(SEND, &alice, Some((FORM, &form))).await;
        if missed {
            timeout(LIMIT, gate.reached.notified()).await.unwrap();
            assert_eq!(repo.room(42, 2).await.unwrap().revision, 1);
            gate.resume.notify_one();
        }
        read(submitted).await.redirect();
        if missed {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(15)).await;
            tokio::time::resume();
        }
        let patch = live.next().await.unwrap();
        assert!(patch.contains("Welcome to room 42!"));
        assert_eq!(patch.matches("repaired").count(), 1);
        assert_eq!(repo.changes.stats().overflows, usize::from(!missed));
        server.close().await;
        assert_eq!(repo.changes.stats().subscriptions, 0);
    }
}

#[tokio::test]
async fn a_stalled_socket_expires_without_stalling_another_viewer() {
    timeout(Duration::from_secs(30), async {
        let (_file, repo) = database().await;
        let limits = seda::LiveLimits::default();
        let server = Server::with_limits(repo.clone(), limits.clone()).await;
        let alice = server.login(1).await;
        let bob = server.login(2).await;
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(8192).unwrap();
        let mut stalled = socket.connect(server.addr).await.unwrap();
        stalled
            .write_all(
                format!(
                    "GET {LIVE} HTTP/1.1\r\nHost: {}\r\nCookie: {bob}\r\n\r\n",
                    server.addr
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut stalled = EventStream::from_socket(stalled).await;
        let mut healthy = EventStream::open(&server, &alice).await;
        for viewer in [&mut stalled, &mut healthy] {
            assert!(viewer.next().await.unwrap().contains("Welcome"));
            assert!(viewer.next().await.unwrap().contains("chatCurrent"));
        }
        for i in 1..=64 {
            let key = format!("{i:032x}");
            let text = format!("update-{i}:{}", "x".repeat(4000));
            let cmd = crate::SendMessage::validate(42, 1, &key, &text, vec![]).unwrap();
            repo.send(&cmd).await.unwrap();
            let event = healthy.next().await.unwrap();
            assert!(event.contains(&text));
            if limits.stats().bytes == 16384 && repo.changes.stats().coalesced >= 2 {
                break;
            }
        }
        timeout(LIMIT, async {
            while limits.stats().slow_sends == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stalled socket never hit the Writer deadline");
        assert_eq!(limits.stats().slow_sends, 1);
        assert_eq!(repo.subscribers(42), 1);
        assert_eq!(limits.stats().active_producers, 1);
        assert!(limits.stats().peak_bytes <= 2 * 16384);
        let form = server.room(&alice).await.form("still-delivering");
        server.submit(&alice, &form).await.redirect();
        let latest = healthy.next().await.unwrap();
        assert!(latest.contains("still-delivering"));
        drop(stalled);
        let mut recovered = EventStream::open(&server, &bob).await;
        assert_eq!(recovered.next().await.unwrap(), latest);
        let room = repo.room(42, 2).await.unwrap();
        assert!(latest.contains(crate::views::timeline(&room, "").as_str()));
        drop((recovered, healthy));
        while repo.subscribers(42) != 0
            || limits.stats().active_streams != 0
            || limits.stats().active_producers != 0
        {
            tokio::task::yield_now().await;
        }
        let stats = repo.changes.stats();
        assert_eq!(
            (stats.topics, stats.subscriptions, stats.items, stats.bytes),
            (0, 0, 0, 0)
        );
        assert_eq!((limits.stats().frames, limits.stats().bytes), (0, 0));
        server.close().await;
    })
    .await
    .unwrap();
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
            "<li id=\"message-42-1\"><strong>System</strong><p style=\"white-space: pre-wrap\">Welcome to room 42!</p><small>Agent · #1 </small><span>Complete</span></li>",
            "<li id=\"message-42-2\"><strong>Alice</strong><p style=\"white-space: pre-wrap\">line\n",
            "data: elements \n",
            "data: elements event: fake\n",
            "data: elements &quot;&lt;button&gt;send&lt;/button&gt;</p><small>Human · #2 </small><span>Complete</span></li></ol>\n\n",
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
        let head = read(server.request_with("HEAD", LIVE, cookie, None, "").await).await;
        assert_eq!(head.status, 204);
        assert!(!head.headers.contains_key("content-type"));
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
        ("#room-42 .heading #connection", 1),
        ("head > link[rel=stylesheet][href^='/assets/']", 1),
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
    assert!(first.body.contains("agent_id"));
    assert!(!first.body.contains("name=\"author"));
    assert_eq!(
        s.submit(&alice, &first.form("hello&author=Bob&human=2"))
            .await
            .status,
        400
    );
    let form = first.form("hello");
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
async fn output_limit_without_viewers_preserves_partial_and_releases_capacity() {
    use crate::provider::{Fake, Provider};
    use std::sync::{Arc, atomic::Ordering};
    timeout(LIMIT, async {
        let (_file, repo) = database().await;
        let limits = seda::LiveLimits::default();
        let server = Server::with_limits(repo.clone(), limits.clone()).await;
        let alice = server.login(1).await;
        let mut viewer = EventStream::open(&server, &alice).await;
        assert!(viewer.next().await.unwrap().contains("Welcome"));
        assert!(viewer.next().await.unwrap().contains("chatCurrent"));
        let fake = Arc::new(Fake {
            gated: true,
            overflow_once: true.into(),
            ..Default::default()
        });
        let (stop, rx) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(crate::worker::run(
            repo.clone(),
            Provider::Fake(fake.clone()),
            rx,
        ));
        repo.idle.notified().await;
        let form = server.room(&alice).await.form("first");
        server
            .submit(&alice, &format!("{form}&agent_id=8"))
            .await
            .redirect();
        fake.started.notified().await;
        fake.first.notify_one();
        while !viewer.next().await.unwrap().contains("Hello,") {}
        drop(viewer);
        while repo.subscribers(42) != 0 || limits.stats().active_streams != 0 {
            tokio::task::yield_now().await;
        }
        let partial = repo.room(42, 1).await.unwrap().messages.pop().unwrap();
        assert_eq!(partial.state, "Streaming");
        assert!(!partial.body.is_empty());
        fake.finish.notify_one();
        repo.idle.notified().await;
        let room = repo.room(42, 1).await.unwrap();
        assert_eq!(room.revision, 4);
        assert_eq!(room.messages[2].body, partial.body);
        assert_eq!(room.messages[2].state, "Failed");
        let outcomes: Vec<String> = sqlx::query_scalar(
            "SELECT failure FROM runs WHERE status='failed' AND ended_ms IS NOT NULL",
        )
        .fetch_all(&repo.pool)
        .await
        .unwrap();
        assert_eq!(outcomes, ["limit"]);
        let form = server.room(&alice).await.form("second");
        server
            .submit(&alice, &format!("{form}&agent_id=8"))
            .await
            .redirect();
        fake.started.notified().await;
        fake.first.notify_one();
        fake.finish.notify_one();
        repo.idle.notified().await;
        assert_eq!(
            repo.room(42, 1).await.unwrap().messages[4].state,
            "Complete"
        );
        assert_eq!(fake.calls.load(Ordering::Relaxed), 2);
        stop.send_replace(true);
        worker.await.unwrap().unwrap();
        server.close().await;
        assert_eq!(repo.changes.stats().subscriptions, 0);
        let stats = limits.stats();
        assert_eq!(
            (
                stats.active_streams,
                stats.active_producers,
                stats.frames,
                stats.bytes
            ),
            (0, 0, 0, 0)
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replay_survives_agent_disablement() {
    let (_file, repo) = database().await;
    let server = Server::start(repo.clone()).await;
    let alice = server.login(1).await;
    let body = server.room(&alice).await.form("hello");
    let form = format!("{body}&agent_id=8");
    server.submit(&alice, &form).await.redirect();
    let wake = repo.wake.subscribe();
    let mut changes = repo.subscribe(42);
    sqlx::query("UPDATE agents SET enabled=0 WHERE room=42 AND id=8")
        .execute(&repo.pool)
        .await
        .unwrap();
    server.submit(&alice, &form).await.redirect();
    assert_eq!(
        server
            .submit(&alice, &format!("{body}&agent_id=2"))
            .await
            .status,
        409
    );
    let fresh = server.room(&alice).await.form("hello");
    assert_eq!(
        server
            .submit(&alice, &format!("{fresh}&agent_id=8"))
            .await
            .status,
        422
    );
    assert_eq!(state(&repo).await, (4, 1, 3, 1, 1, 2));
    assert!(!wake.has_changed().unwrap());
    assert!(changes.try_recv().is_none());
    server.close().await;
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
    let dom = Html::parse_document(&list.body);
    assert!(
        dom.select(&Selector::parse("a[href^='/rooms/']").unwrap())
            .next()
            .is_none()
    );
    assert!(
        !dom.root_element()
            .text()
            .any(|text| text.contains("Room 42"))
    );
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
