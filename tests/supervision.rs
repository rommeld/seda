use std::{
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use seda::{AppBuilder, HandlerExit, Html, LiveLimits, Prefix, WriteError, route};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Barrier, Notify, mpsc, oneshot},
    time::{advance, timeout},
};

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(SEND, POST, "/rooms/{room}/messages", { room: u64 });
route!(LIVE, GET, "/live", {});
const LIMIT: Duration = Duration::from_secs(3);

fn observe<B: Send + 'static>(app: &mut AppBuilder<B>) -> mpsc::UnboundedReceiver<HandlerExit> {
    let (tx, rx) = mpsc::unbounded_channel();
    app.on_handler_exit(move |exit| {
        let _ = tx.send(exit);
    });
    rx
}

#[tokio::test]
async fn dropping_a_pending_response_cancels_the_producer() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    let started = Arc::new(Notify::new());
    let notify = started.clone();
    let (alive, stopped) = oneshot::channel::<()>();
    builder.writer_route(&SHOW, move |req, _, writer| {
        let notify = notify.clone();
        async move {
            let _alive = req.into_body();
            notify.notify_one();
            pending::<()>().await;
            writer.html(Html::default()).await
        }
    });
    let app = builder.build().unwrap();
    let request = Request::get("/rooms/42").body(alive).unwrap();
    timeout(LIMIT, async {
        tokio::select! {
            _ = app.dispatch(request) => panic!("a pending handler sent a response"),
            _ = started.notified() => {}
        }
        assert_eq!(exits.recv().await, Some(HandlerExit::Cancelled));
        assert!(stopped.await.is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_and_missing_writes_do_not_hang_or_expose_errors() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    builder.writer_route(&SHOW, |_, params, writer| async move {
        match params.room {
            1 => writer.html(Html::text(&"x".repeat(1_048_577))).await,
            2 => Ok(()),
            3 => panic!("private detail"),
            4 => Err(WriteError::InvalidLine),
            _ => {
                let _ = writer.html(Html::text(&"x".repeat(1_048_577))).await;
                pending().await
            }
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(seda::serve(listener, builder.build().unwrap(), async {
        stopped.await.unwrap()
    }));
    for (room, exit) in [
        (1, HandlerExit::Failed(WriteError::TooLarge)),
        (2, HandlerExit::MissingReply),
        (3, HandlerExit::Panicked),
        (4, HandlerExit::Failed(WriteError::InvalidLine)),
        (5, HandlerExit::Failed(WriteError::TooLarge)),
    ] {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let request =
            format!("GET /rooms/{room} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        timeout(LIMIT, socket.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 500 "));
        assert_eq!(response.matches("HTTP/1.1").count(), 1);
        assert_eq!(response.split_once("\r\n\r\n").unwrap().1, "");
        assert_eq!(timeout(LIMIT, exits.recv()).await.unwrap(), Some(exit));
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn returned_public_error_uses_only_the_status_and_reason() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    let error = WriteError::Public(StatusCode::FORBIDDEN);
    let reject = move || async move {
        tokio::task::yield_now().await;
        Err(error)
    };
    builder.writer_route(&SHOW, move |_, _, _| reject());
    builder.writer_live(
        &LIVE,
        LiveLimits::default(),
        move |_, _, _| reject(),
        |_| Response::new(()),
    );
    let app = builder.build().unwrap();
    timeout(LIMIT, async {
        for path in ["/rooms/42", "/live"] {
            let reply = app.dispatch(Request::get(path).body(()).unwrap()).await;
            assert_eq!(reply.status(), StatusCode::FORBIDDEN, "{path}");
            assert_eq!(
                reply.into_body().collect().await.unwrap().to_bytes(),
                "Forbidden"
            );
            assert_eq!(exits.recv().await, Some(HandlerExit::Failed(error)));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn immediate_handler_failure_does_not_replace_a_committed_reply() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    builder.writer_route(&SEND, |_, _, writer| async move {
        writer.text(StatusCode::ACCEPTED, "queued".into()).await?;
        Err(WriteError::InvalidLine)
    });
    let app = builder.build().unwrap();
    let request = Request::post("/rooms/42/messages").body(()).unwrap();
    let response = timeout(LIMIT, app.dispatch(request)).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "queued"
    );
    assert_eq!(
        timeout(LIMIT, exits.recv()).await.unwrap(),
        Some(HandlerExit::Failed(WriteError::InvalidLine))
    );
}

#[tokio::test]
async fn writer_routes_keep_decoding_middleware_and_head_metadata() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    builder.scope(Prefix::new("/rooms").unwrap(), |mut req, next| async move {
        req.extensions_mut().insert("scope".to_owned());
        next.run(req).await
    });
    builder
        .writer_route(&SHOW, |req, params, writer| async move {
            assert_eq!(req.extensions().get::<String>().unwrap(), "scope endpoint");
            writer.html(Html::text(&params.room.to_string())).await
        })
        .middleware(|mut req, next| async move {
            req.extensions_mut()
                .get_mut::<String>()
                .unwrap()
                .push_str(" endpoint");
            next.run(req).await
        });
    let app = builder.build().unwrap();
    let bad = app
        .dispatch(Request::get("/rooms/bad").body(()).unwrap())
        .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    assert!(exits.try_recv().is_err());
    let head = app
        .dispatch(Request::head("/rooms/42").body(()).unwrap())
        .await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()["content-type"], "text/html; charset=utf-8");
    assert_eq!(head.headers()["content-length"], "2");
    assert!(
        head.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    assert_eq!(exits.recv().await, Some(HandlerExit::Completed));
}

#[tokio::test(start_paused = true)]
async fn deadline_begins_at_handoff_and_drops_the_work() {
    let mut builder = AppBuilder::new();
    let mut exits = observe(&mut builder);
    builder.writer_route(&SEND, |req, _, writer| async move {
        let _alive = req.into_body();
        tokio::time::sleep(Duration::from_secs(60)).await;
        writer.text(StatusCode::ACCEPTED, "ok".into()).await?;
        pending().await
    });
    let app = builder.build().unwrap();
    let (alive, stopped) = oneshot::channel::<()>();
    let request = Request::post("/rooms/42/messages").body(alive).unwrap();
    let response = app.dispatch(request).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    drop(response);
    advance(Duration::from_secs(29)).await;
    assert!(exits.try_recv().is_err());
    assert_eq!(
        timeout(LIMIT, exits.recv()).await.unwrap(),
        Some(HandlerExit::TimedOut)
    );
    assert!(stopped.await.is_err());
}

#[tokio::test]
async fn spawned_pending_handler_stops_on_disconnect_or_shutdown() {
    timeout(LIMIT, async {
        for disconnect in [true, false] {
            let mut builder = AppBuilder::new();
            let mut exits = observe(&mut builder);
            let started = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let (alive, mut dropped) = oneshot::channel::<()>();
            let alive = Mutex::new(Some(alive));
            let (start, gate) = (started.clone(), release.clone());
            builder
                .writer_route(&SHOW, move |_, _, writer| {
                    let (start, gate) = (start.clone(), gate.clone());
                    let alive = alive.lock().unwrap().take().unwrap();
                    async move {
                        let _alive = alive;
                        start.notify_one();
                        gate.notified().await;
                        writer.html(Html::text("late")).await
                    }
                })
                .middleware(|req, next| async move { tokio::spawn(next.run(req)).await.unwrap() });
            let app = builder.build().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stop, stopped) = oneshot::channel();
            let server = tokio::spawn(seda::serve(listener, app.clone(), async {
                stopped.await.unwrap()
            }));
            let mut client = TcpStream::connect(address).await.unwrap();
            client
                .write_all(b"GET /rooms/42 HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            started.notified().await;
            let client = if disconnect {
                drop(client);
                assert_eq!(exits.recv().await, Some(HandlerExit::Cancelled));
                None
            } else {
                Some(client)
            };
            stop.send(()).unwrap();
            server.await.unwrap().unwrap();
            if !disconnect {
                assert!(matches!(
                    exits.try_recv().unwrap(),
                    HandlerExit::Cancelled | HandlerExit::Shutdown
                ));
            }
            drop(client);
            assert!(matches!(
                dropped.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            ));
            release.notify_one();
            tokio::task::yield_now().await;
            assert!(exits.try_recv().is_err());
            drop(app);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn server_owns_work_after_connection_close_and_joins_it_on_shutdown() {
    timeout(LIMIT, async {
        let mut builder = AppBuilder::new();
        let mut exits = observe(&mut builder);
        let release = Arc::new(Barrier::new(2));
        let gate = release.clone();
        builder.scope(Prefix::new("/rooms").unwrap(), |req, next| async move {
            let mut reply = next.run(req).await;
            assert_eq!(reply.headers()["x-endpoint"], "ready");
            reply.headers_mut().insert("x-room-scope", "ready".parse().unwrap());
            reply
        });
        builder.writer_route(&SEND, move |_, params, writer| {
            let gate = gate.clone();
            async move {
                writer.text(StatusCode::ACCEPTED, "queued".into()).await?;
                gate.wait().await;
                match params.room {
                    2 => Err(WriteError::TooLarge),
                    3 => panic!("late panic"),
                    _ => Ok(()),
                }
            }
        }).middleware(|req, next| async move {
            let mut reply = tokio::spawn(next.run(req)).await.unwrap();
            reply.headers_mut().insert("x-endpoint", "ready".parse().unwrap());
            reply
        });
        let app = builder.build().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, app.clone(), async {
            stopped.await.unwrap();
        }));

        for (room, expected) in [
            (1, HandlerExit::Completed),
            (2, HandlerExit::Failed(WriteError::TooLarge)),
            (3, HandlerExit::Panicked),
            (4, HandlerExit::Shutdown),
        ] {
            let mut socket = TcpStream::connect(address).await.unwrap();
            let request = format!("POST /rooms/{room}/messages HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            socket.write_all(request.as_bytes()).await.unwrap();
            let mut reply = String::new();
            socket.read_to_string(&mut reply).await.unwrap();
            let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
            assert!(headers.starts_with("HTTP/1.1 202 "));
            assert!(headers.contains("content-type: text/plain; charset=utf-8"));
            assert!(headers.contains("x-endpoint: ready"));
            assert!(headers.contains("x-room-scope: ready"));
            assert_eq!(body, "queued");
            drop(socket);
            assert!(exits.try_recv().is_err());
            if expected != HandlerExit::Shutdown {
                release.wait().await;
                assert_eq!(exits.recv().await, Some(expected));
            }
        }
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        assert_eq!(exits.try_recv().unwrap(), HandlerExit::Shutdown);
    })
    .await
    .unwrap();
}
