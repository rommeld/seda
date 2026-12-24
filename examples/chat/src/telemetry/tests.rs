use super::*;
use http::{Request, StatusCode};
use seda::{AppBuilder, WriteError, route};
use std::{future::poll_fn, task::Poll};

fn capture(metrics: Metrics) -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(metrics.with_filter(filter_fn(|m| m.target() == "seda.metrics"))),
    )
}

#[tokio::test]
async fn cancellation_is_not_an_enqueue() {
    let metrics = Metrics::default();
    let _guard = capture(metrics.clone());
    let limits = seda::LiveLimits::default();
    let (head, writer, _, _) = seda_writer::supervised(Some(limits.clone()));
    let mut stream = writer.start_sse().await.unwrap();
    let seda_writer::Body::Events(mut body) = head.receive().await.unwrap().into_body() else {
        panic!()
    };
    stream.comment("ping").await.unwrap();
    body.next().await.unwrap();
    let patch = format!("data: {}\n\n", "x".repeat(12000));
    stream.encoded_event(&patch).await.unwrap();
    assert_eq!(limits.stats().frames, 2);
    body.next().await.unwrap();
    body.next().await.unwrap();
    let oversized = format!("data: {}\n\n", "x".repeat(18000));
    {
        let mut pending = std::pin::pin!(stream.encoded_event(&oversized));
        poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(limits.stats().bytes, 16384);
    }
    drop(body);
    assert_eq!(limits.stats().active_streams, 0);
    assert_eq!(limits.stats().bytes, 0);
    let permits: Vec<_> = (0..64).map(|_| limits.producer().unwrap()).collect();
    assert!(limits.producer().is_none());
    drop(permits);
    assert_eq!(limits.stats().active_producers, 0);
    let totals = metrics.totals.lock().unwrap();
    for key in [
        "seda.writer.events kind=data",
        "seda.writer.events kind=heartbeat",
        "seda.writer.failed_sends",
        "seda.writer.wait.duration kind=bytes",
        "seda.writer.rejections kind=producer",
        "seda.writer.stream.duration kind=disconnect",
    ] {
        assert_eq!(totals[key].n, 1, "{key}");
    }
}

#[tokio::test]
async fn counts_only_consumed_bytes() {
    use http_body_util::{BodyExt, StreamBody};
    use hyper::body::{Bytes, Frame};
    let metrics = Metrics::default();
    let _guard = capture(metrics.clone());
    let frames = ["abc", "unread"].map(|s| Ok::<_, ()>(Frame::data(Bytes::from(s))));
    let mut body = seda::input::observed(StreamBody::new(futures_util::stream::iter(frames)));
    body.frame().await.unwrap().unwrap();
    drop(body);
    assert_eq!(
        metrics.totals.lock().unwrap()["http.server.request.body.size"].sum,
        3.
    );
}

#[tokio::test]
async fn reports_once_after_handoff() {
    route!(EARLY, GET, "/early", {});
    route!(PANIC, GET, "/panic", {});
    route!(MISSING, GET, "/missing", {});
    route!(WAIT, GET, "/wait", {});
    let metrics = Metrics::default();
    let _guard = capture(metrics.clone());
    let mut builder = AppBuilder::<()>::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    builder.on_handler_exit(move |exit| tx.send(exit).unwrap());
    let gate = Arc::new(tokio::sync::Notify::new());
    let hold = gate.clone();
    builder.writer_route(&EARLY, move |_, _, writer| {
        let hold = hold.clone();
        async move {
            writer.text(StatusCode::ACCEPTED, "ok".into()).await?;
            hold.notified().await;
            Err(WriteError::Incomplete)
        }
    });
    builder.writer_route(&PANIC, |_, _, _| async { panic!() });
    builder.writer_route(&MISSING, |_, _, _| async { Ok(()) });
    builder.writer_route(&WAIT, |_, _, _| std::future::pending());
    let app = builder.build().unwrap();
    let call = |path: &'static str| app.dispatch(Request::get(path).body(()).unwrap());
    let response = call("/early").await;
    assert_eq!(response.status(), 202);
    assert!(rx.try_recv().is_err());
    drop(response);
    gate.notify_one();
    assert_eq!(
        rx.recv().await,
        Some(seda::HandlerExit::Failed(WriteError::Incomplete))
    );
    for path in ["/panic", "/missing"] {
        assert_eq!(call(path).await.status(), 500);
    }
    {
        let mut waiting = std::pin::pin!(call("/wait"));
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    assert_eq!(rx.len(), 3);
    let totals = metrics.totals.lock().unwrap();
    assert_eq!(totals["http.server.active_requests"].sum, 0.);
    for (committed, kind) in [
        (true, "failure"),
        (false, "panic"),
        (false, "missing_reply"),
        (false, "cancelled"),
    ] {
        assert_eq!(
            totals[&format!("seda.handler.exits committed={committed} kind={kind}")].n,
            1
        );
    }
}
