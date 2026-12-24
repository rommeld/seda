use std::{
    future::{pending, ready},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use seda::{AppBuilder, HandlerExit, Html, LiveLimits, WriteError, Writer, route};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Barrier, mpsc, oneshot},
    time::timeout,
};

route!(LIVE, GET, "/live/{id}", { id: usize });
const LIMIT: Duration = Duration::from_secs(3);

fn metadata(_: LiveParams) -> Response<()> {
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(())
        .unwrap()
}

fn request(id: usize) -> Request<()> {
    Request::get(format!("/live/{id}")).body(()).unwrap()
}

fn restored(limits: &LiveLimits) {
    let s = limits.stats();
    assert_eq!(
        (s.available_bodies, s.available_producers, s.bytes, s.frames),
        (64, 64, 0, 0)
    );
}

#[tokio::test]
async fn comment_arrives_before_the_next_event_on_the_same_connection() {
    timeout(LIMIT, async {
        let limits = LiveLimits::default();
        let mut builder = AppBuilder::new();
        let release = Arc::new(Barrier::new(2));
        let gate = release.clone();
        builder
            .writer_live(
                &LIVE,
                limits.clone(),
                move |_, params, writer| {
                    let gate = gate.clone();
                    async move {
                        let mut stream = writer.start_sse().await?;
                        stream.comment("ready").await?;
                        gate.wait().await;
                        stream.event(&params.id.to_string()).await?;
                        stream.finish().await
                    }
                },
                metadata,
            )
            .middleware(|req, next| async move { tokio::spawn(next.run(req)).await.unwrap() });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, builder.build().unwrap(), async {
            stopped.await.unwrap()
        }));
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(b"GET /live/42 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b": ready\n\n") {
            bytes.push(socket.read_u8().await.unwrap());
        }
        let headers = std::str::from_utf8(&bytes).unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 "));
        assert!(headers.contains("content-type: text/event-stream"));
        release.wait().await;
        let mut rest = String::new();
        socket.read_to_string(&mut rest).await.unwrap();
        assert!(rest.contains("data: 42\n\n"));
        assert!(rest.ends_with("0\r\n\r\n"));
        restored(&limits);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn one_deadline_per_patch_or_comment() {
    let limits = LiveLimits::default();
    let mut builder = AppBuilder::new();
    let (exit, mut exits) = mpsc::unbounded_channel();
    builder.on_handler_exit(move |e| exit.send(e).unwrap());
    builder.writer_live(
        &LIVE,
        limits.clone(),
        |_, params, writer| async move {
            let mut stream = writer.start_sse().await?;
            let patch = format!("data: {}\n\n", "x".repeat(LiveLimits::PATCH_BYTES - 8));
            assert_eq!(
                stream.encoded_event(&format!("x{patch}")).await,
                Err(WriteError::TooLarge)
            );
            let result = if params.id == 0 {
                for _ in 0..4 {
                    stream.comment("idle").await?;
                }
                stream.comment("blocked").await
            } else {
                stream.encoded_event(&patch).await
            };
            if result.is_err() {
                assert_eq!(stream.event("late").await, Err(WriteError::Closed));
            }
            result?;
            stream.finish().await
        },
        metadata,
    );
    let app = builder.build().unwrap();
    let idle = app.dispatch(request(0)).await;
    let mut blocked = app.dispatch(request(1)).await.into_body();
    let healthy = app
        .dispatch(request(2))
        .await
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(healthy.len(), LiveLimits::PATCH_BYTES);
    assert_eq!(exits.recv().await, Some(HandlerExit::Completed));
    tokio::time::advance(LiveLimits::SEND_TIMEOUT / 2).await;
    blocked.frame().await.unwrap().unwrap();
    tokio::task::yield_now().await;
    assert_eq!(limits.stats().frames, 6);
    assert_eq!(limits.stats().slow_sends, 0);
    tokio::time::advance(LiveLimits::SEND_TIMEOUT / 2).await;
    for _ in 0..2 {
        assert_eq!(
            exits.recv().await,
            Some(HandlerExit::Failed(WriteError::SlowSend))
        );
    }
    assert_eq!(limits.stats().slow_sends, 2);
    assert!(limits.stats().peak_bytes <= 3 * 16384);
    drop((idle, blocked));
    restored(&limits);
}

#[tokio::test]
async fn frame_and_byte_backpressure_resume_on_poll_and_cancel_on_drop() {
    timeout(LIMIT, async {
        for (size, count) in [(1, 4), (8184, 2)] {
            let limits = LiveLimits::default();
            let mut builder = AppBuilder::new();
            let (exit, mut exits) = mpsc::unbounded_channel();
            builder.on_handler_exit(move |e| exit.send(e).unwrap());
            let (sent, mut progress) = mpsc::unbounded_channel();
            builder.writer_live(
                &LIVE,
                limits.clone(),
                move |_, _, writer| {
                    let sent = sent.clone();
                    async move {
                        let mut stream = writer.start_sse().await?;
                        let data = "x".repeat(size);
                        for i in 0..count + 2 {
                            if i == count {
                                assert_eq!(
                                    stream.event(&"x".repeat(8185)).await,
                                    Err(WriteError::TooLarge)
                                );
                            }
                            stream.event(&data).await?;
                            sent.send(i).unwrap();
                        }
                        stream.finish().await
                    }
                },
                metadata,
            );
            let app = builder.build().unwrap();
            let mut body = app.dispatch(request(1)).await.into_body();
            for i in 0..count {
                assert_eq!(progress.recv().await, Some(i));
            }
            assert!(progress.try_recv().is_err());
            let stats = limits.stats();
            assert_eq!(stats.frames, count);
            assert_eq!(stats.bytes, count * (size + 8));
            assert_eq!(stats.available_bodies, 63);
            assert_eq!(
                body.frame()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_data()
                    .unwrap()
                    .len(),
                size + 8
            );
            assert_eq!(progress.recv().await, Some(count));
            assert!(progress.try_recv().is_err());
            drop(body);
            assert_eq!(exits.recv().await, Some(HandlerExit::Cancelled));
            restored(&limits);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn drain_before_eof_or_error_and_release_the_body_permit() {
    timeout(LIMIT, async {
        let limits = LiveLimits::default();
        let mut builder = AppBuilder::new();
        let (tx, mut exits) = mpsc::unbounded_channel();
        builder.on_handler_exit(move |exit| tx.send(exit).unwrap());
        builder.writer_live(
            &LIVE,
            limits.clone(),
            |_, params, writer| async move {
                let mut stream = writer.start_sse().await?;
                stream.comment("first").await?;
                match params.id {
                    0 => stream.finish().await,
                    1 => Ok(()),
                    2 => Err(WriteError::InvalidLine),
                    3 => panic!("producer panic"),
                    _ => {
                        stream.finish().await?;
                        Err(WriteError::TooLarge)
                    }
                }
            },
            metadata,
        );
        let app = builder.build().unwrap();
        for (id, exit) in [
            HandlerExit::Completed,
            HandlerExit::Failed(WriteError::Incomplete),
            HandlerExit::Failed(WriteError::InvalidLine),
            HandlerExit::Panicked,
            HandlerExit::Failed(WriteError::TooLarge),
        ]
        .into_iter()
        .enumerate()
        {
            let response = app.dispatch(request(id)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body();
            assert_eq!(exits.recv().await, Some(exit));
            assert_eq!(limits.stats().available_bodies, 63);
            assert_eq!(
                body.frame().await.unwrap().unwrap().into_data().unwrap(),
                ": first\n\n"
            );
            if id != 0 {
                assert!(body.frame().await.unwrap().is_err());
            }
            assert!(body.frame().await.is_none());
            restored(&limits);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_exit_without_reply_does_not_wait_for_retained_writer() {
    let mut builder = AppBuilder::new();
    let (exited, mut exits) = mpsc::unbounded_channel();
    builder.on_handler_exit(move |exit| exited.send(exit).unwrap());
    let (tx, mut held) = mpsc::unbounded_channel();
    builder.writer_live(
        &LIVE,
        LiveLimits::default(),
        move |_, _, writer| {
            tx.send(writer).ok().unwrap();
            async { Ok(()) }
        },
        metadata,
    );
    let app = builder.build().unwrap();
    let response = timeout(LIMIT, app.dispatch(request(1))).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    assert_eq!(exits.try_recv().unwrap(), HandlerExit::MissingReply);
    let writer = held.try_recv().ok().unwrap();
    assert_eq!(
        writer.html(Html::text("too late")).await,
        Err(WriteError::Closed)
    );
}

#[tokio::test]
async fn live_exit_seals_the_response_before_notifying_the_observer() {
    timeout(LIMIT, async {
        let held = Arc::new(Mutex::new(None::<Writer>));
        let at_exit = held.clone();
        let (tx, mut exits) = mpsc::unbounded_channel();
        let mut builder = AppBuilder::new();
        builder.on_handler_exit(move |exit| {
            let writer = at_exit.lock().unwrap().take().unwrap();
            let mut write = std::pin::pin!(writer.html(Html::text("late")));
            let Poll::Ready(result) = write.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("expected a terminal write to be ready");
            };
            tx.send((exit, result)).unwrap();
        });
        let forbidden = WriteError::Public(StatusCode::FORBIDDEN);
        builder.writer_live(
            &LIVE,
            LiveLimits::default(),
            move |_, params, writer| {
                *held.lock().unwrap() = Some(writer);
                ready(if params.id == 0 {
                    Err(forbidden)
                } else {
                    Ok(())
                })
            },
            metadata,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(seda::serve(listener, builder.build().unwrap(), async {
            stopped.await.unwrap()
        }));
        for (id, exit, status, expected_body) in [
            (0, HandlerExit::Failed(forbidden), "403", "Forbidden"),
            (1, HandlerExit::MissingReply, "500", ""),
        ] {
            let mut client = TcpStream::connect(address).await.unwrap();
            let request =
                format!("GET /live/{id} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            client.write_all(request.as_bytes()).await.unwrap();
            let mut reply = String::new();
            client.read_to_string(&mut reply).await.unwrap();
            let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
            assert!(
                headers.starts_with(&format!("HTTP/1.1 {status} ")),
                "{reply:?}"
            );
            assert_eq!(body, expected_body);
            assert_eq!(exits.recv().await, Some((exit, Err(WriteError::Closed))));
        }
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_body_drains_and_releases_capacity_even_if_failed_handler_retained_sender() {
    timeout(LIMIT, async {
        let limits = LiveLimits::default();
        let mut builder = AppBuilder::new();
        let (exited, mut exits) = mpsc::unbounded_channel();
        builder.on_handler_exit(move |exit| exited.send(exit).unwrap());
        let (tx, mut held) = mpsc::unbounded_channel();
        builder.writer_live(
            &LIVE,
            limits.clone(),
            move |_, _, writer| {
                let tx = tx.clone();
                async move {
                    let mut stream = writer.start_sse().await?;
                    stream.comment("first").await?;
                    tx.send(stream).ok().unwrap();
                    Err(WriteError::InvalidLine)
                }
            },
            metadata,
        );
        let app = builder.build().unwrap();
        let response = app.dispatch(request(1)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut sender = held.recv().await.unwrap();
        assert_eq!(
            exits.recv().await,
            Some(HandlerExit::Failed(WriteError::InvalidLine))
        );
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            ": first\n\n"
        );
        assert!(body.frame().await.unwrap().is_err());
        assert!(body.frame().await.is_none());
        restored(&limits);
        assert_eq!(sender.event("too late").await, Err(WriteError::Closed));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn drained_producers_do_not_release_unpolled_bodies() {
    timeout(LIMIT, async {
        let limits = LiveLimits::default();
        let mut builder = AppBuilder::new();
        let (tx, mut exits) = mpsc::unbounded_channel();
        builder.on_handler_exit(move |exit| tx.send(exit).unwrap());
        builder.writer_live(
            &LIVE,
            limits.clone(),
            |_, _, writer| async move { writer.start_sse().await?.finish().await },
            metadata,
        );
        let app = builder.build().unwrap();
        let mut held = Vec::new();
        for _ in 0..64 {
            held.push(app.dispatch(request(1)).await);
            assert_eq!(exits.recv().await, Some(HandlerExit::Completed));
        }
        assert_eq!(limits.stats().available_producers, 64);
        assert_eq!(limits.stats().available_bodies, 0);
        assert_eq!(
            app.dispatch(request(1)).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            exits.recv().await,
            Some(HandlerExit::Failed(WriteError::Busy))
        );
        drop(held);
        restored(&limits);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn head_skips_capacity_and_dropping_an_idle_body_cancels_the_producer() {
    timeout(LIMIT, async {
        let limits = LiveLimits::default();
        let mut builder = AppBuilder::new();
        let (tx, mut exits) = mpsc::unbounded_channel();
        builder.on_handler_exit(move |exit| tx.send(exit).unwrap());
        builder.writer_live(
            &LIVE,
            limits.clone(),
            |_, _, writer| async move {
                let _stream = writer.start_sse().await?;
                pending().await
            },
            metadata,
        );
        let app = builder.build().unwrap();
        let mut held = Vec::new();
        for _ in 0..64 {
            held.push(app.dispatch(request(1)).await);
        }
        assert_eq!(limits.stats().available_producers, 0);
        assert_eq!(
            app.dispatch(request(1)).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let head = app
            .dispatch(Request::head("/live/1").body(()).unwrap())
            .await;
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(head.headers()["content-type"], "text/event-stream");
        assert!(!head.headers().contains_key("content-length"));
        assert!(exits.try_recv().is_err());
        drop(held);
        for _ in 0..64 {
            assert_eq!(exits.recv().await, Some(HandlerExit::Cancelled));
        }
        restored(&limits);
    })
    .await
    .unwrap();
}
