use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

#[test]
fn gap_and_initial_race() {
    let board = Board::default();
    let mut sub = board.subscribe();
    board.set(TaskId(1), true).expect("first");
    board.set(TaskId(1), true).expect("replay");
    assert_eq!(board.snapshot().revision, 1);
    board.set(TaskId(2), true).expect("second");
    assert!(matches!(
        sub.try_recv(),
        Some(Err(seda::relay::Gap::Lagged(1)))
    ));
    let state = board.snapshot();
    assert_eq!(state.revision, 2);
    assert!(views::event(&state).contains("2 of 3 complete"));
    assert_eq!(Board::default().snapshot().revision, 0);
    drop(sub);
    assert_eq!(board.changes.stats().subscriptions, 0);
}

#[tokio::test]
async fn mounted_and_live_requests() {
    timeout(Duration::from_secs(5), requests())
        .await
        .expect("bounded teardown");
}

async fn requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("address");
    let board = Arc::new(Board::default());
    let limits = LiveLimits::default();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let service = boundary::service(build(board.clone(), limits.clone()), root);
    let (stop, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(seda::serve(listener, service, async {
        let _ = rx.await;
    }));
    let open = async |method: &str, path: &str, data: &str| {
        let mut socket = TcpStream::connect(addr).await.expect("connect");
        socket.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{data}",data.len()).as_bytes()).await.expect("write");
        socket
    };
    let fetch = async |method: &str, path: &str, data: &str| {
        let mut result = String::new();
        open(method, path, data)
            .await
            .read_to_string(&mut result)
            .await
            .expect("read");
        result
    };
    for path in [
        "/assets",
        "/assets/no",
        "/assets/board.css?x=1",
        "/assetsother",
    ] {
        let res = fetch("GET", path, "").await;
        assert_eq!(res.contains("x-mount: assets"), path != "/assetsother");
        assert_eq!(res.starts_with("HTTP/1.1 200"), path.contains("css"));
        assert!(!res.contains("x-board-id"));
    }
    for (method, path, data, code) in [
        ("HEAD", "/board/live", "", 200),
        ("POST", "/board/tasks/x", "done=true", 400),
        ("POST", "/board/tasks/0", "done=true", 404),
        ("POST", "/board/tasks/1", "done=x", 400),
        ("POST", "/board/tasks/1", "done=true&done=false", 400),
        ("GET", "/board/tasks/1", "", 405),
        ("GET", "/board/missing", "", 404),
    ] {
        let res = fetch(method, path, data).await;
        assert!(res.starts_with(&format!("HTTP/1.1 {code}")), "{path} {res}");
        assert_eq!(res.matches("x-board-id:").count(), 1);
        if code == 405 {
            assert!(res.contains("allow: POST"));
        }
    }
    assert_eq!(board.snapshot().revision, 0);
    assert_eq!(board.changes.stats().subscriptions, 0);
    let mut live = open("GET", "/board/live", "").await;
    let mut buf = [0; 4096];
    let mut bytes = String::new();
    while !bytes.contains("0 of 3 complete") {
        let n = live.read(&mut buf).await.expect("first event");
        assert_ne!(n, 0);
        bytes.push_str(&String::from_utf8_lossy(&buf[..n]));
    }
    let action = SET.action(&SetParams { task: TaskId(1) }).expect("action");
    let (a, b) = tokio::join!(
        fetch(action.method.as_str(), &action.url, "done=true"),
        fetch("POST", "/board/tasks/2", "done=true")
    );
    let mut ids = std::collections::HashSet::new();
    for reply in [a, b] {
        assert!(reply.starts_with("HTTP/1.1 303"));
        let id = reply
            .lines()
            .find_map(|s| s.strip_prefix("x-request-id: "))
            .expect("id");
        assert!(ids.insert(id.to_owned()));
        assert!(reply.contains(&format!("x-board-id: {id}\r\n")));
    }
    assert_eq!(board.snapshot().done, [true, true, false]);
    drop(live);
    while board.changes.stats().subscriptions != 0 {
        tokio::task::yield_now().await;
    }
    let _active = open("GET", "/board/live", "").await;
    while board.changes.stats().subscriptions != 1 {
        tokio::task::yield_now().await;
    }
    stop.send(()).expect("stop");
    task.await.expect("join").expect("serve");
    assert_eq!(board.changes.stats().subscriptions, 0);
    let s = limits.stats();
    assert_eq!(
        (s.active_producers, s.active_streams, s.bytes, s.frames),
        (0, 0, 0, 0)
    );
}

#[tokio::test]
#[ignore = "real HTTP/2 flow control"]
async fn stalled_view_gap_and_disconnect() {
    timeout(Duration::from_secs(10), pressure())
        .await
        .expect("pressure timeout");
}

async fn pressure() {
    use http_body_util::{BodyExt, Empty};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("address");
    let board = Arc::new(Board::default());
    let limits = LiveLimits::default();
    let service = boundary::service(
        build(board.clone(), limits.clone()),
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("public"),
    );
    let (stop, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(seda::serve(listener, service, async {
        let _ = rx.await;
    }));
    let socket = TcpStream::connect(addr).await.expect("connect");
    let (mut client, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(256)
        .handshake(TokioIo::new(socket))
        .await
        .expect("handshake");
    let driver = tokio::spawn(connection);
    let open = || {
        http::Request::get(format!("http://{addr}/board/live"))
            .body(Empty::<hyper::body::Bytes>::new())
            .expect("request")
    };
    let stalled = client.send_request(open()).await.expect("stalled");
    let mut healthy = client
        .send_request(open())
        .await
        .expect("healthy")
        .into_body();
    let mut event = async || {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\n\n") {
            bytes.extend(
                healthy
                    .frame()
                    .await
                    .expect("frame")
                    .expect("read")
                    .into_data()
                    .expect("data"),
            );
        }
        String::from_utf8(bytes).expect("html")
    };
    assert!(event().await.contains("0 of 3"));
    for rev in 1..=20 {
        board.set(TaskId(1), rev % 2 == 1).expect("update");
        assert!(event().await.contains(&format!("data-revision=\"{rev}\"")));
    }
    assert!(board.changes.stats().dropped > 0);
    assert!(limits.stats().frames >= 4);
    drop(stalled);
    while board.changes.stats().subscriptions != 1 {
        tokio::task::yield_now().await;
    }
    assert_eq!(limits.stats().slow_sends, 0);
    let mut fresh = client
        .send_request(open())
        .await
        .expect("reconnect")
        .into_body();
    let first = fresh
        .frame()
        .await
        .expect("first")
        .expect("bytes")
        .into_data()
        .expect("data");
    assert!(String::from_utf8_lossy(&first).contains("data-revision=\"20\""));
    let dropped = board.changes.stats().dropped;
    for rev in 21..=40 {
        board.set(TaskId(1), rev % 2 == 1).expect("update");
        assert!(event().await.contains(&format!("data-revision=\"{rev}\"")));
    }
    let mut pending = TcpStream::connect(addr).await.expect("command");
    pending.write_all(format!("POST /board/tasks/2 HTTP/1.1\r\nHost: {addr}\r\nExpect: 100-continue\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 9\r\n\r\n").as_bytes()).await.expect("headers");
    let mut interim = [0; 25];
    pending
        .read_exact(&mut interim)
        .await
        .expect("handler polling body");
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert!(board.changes.stats().dropped > dropped);
    assert_eq!(board.changes.stats().subscriptions, 2);
    assert_eq!(limits.stats().frames, 4);
    stop.send(()).expect("stop");
    timeout(Duration::from_secs(1), task)
        .await
        .expect("shutdown before slow send timeout")
        .expect("join")
        .expect("serve");
    assert_eq!(board.snapshot().revision, 40);
    assert!(!board.snapshot().done[1]);
    assert!(TcpStream::connect(addr).await.is_err());
    assert_eq!(pending.read(&mut [0]).await.expect("closed command"), 0);
    assert_eq!(limits.stats().slow_sends, 0);
    drop((fresh, healthy, client));
    let _ = driver.await;
    assert_eq!(board.changes.stats().subscriptions, 0);
    let s = limits.stats();
    assert_eq!(
        (s.active_producers, s.active_streams, s.bytes, s.frames),
        (0, 0, 0, 0)
    );
}
