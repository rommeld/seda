use super::*;
use http::{Request, StatusCode};
use seda::{AppBuilder, WriteError, route};
use std::{future::poll_fn, task::Poll};

pub(crate) fn test_metrics() -> impl Fn(&str) -> f64 {
    let metrics = Metrics::default();
    let guard = capture(metrics.clone());
    move |name| {
        let _keep = &guard;
        metrics
            .totals
            .lock()
            .unwrap()
            .get(name)
            .map_or(0.0, |summary| summary.sum)
    }
}

fn capture(metrics: Metrics) -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(metrics.with_filter(filter_fn(|m| m.target() == "seda.metrics"))),
    )
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn sibling_trace_links_and_unsampled_counts() {
    use crate::{
        SendMessage,
        provider::{Failure, Fake, Provider},
        repository::Control,
        storage_tests::{KEY, database},
        worker,
    };
    use opentelemetry::trace::TracerProvider;
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter};
    #[derive(Debug, Clone, Default)]
    struct Spans(Arc<Mutex<Vec<SpanData>>>);
    impl SpanExporter for Spans {
        async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0.lock().unwrap().extend(batch);
            Ok(())
        }
    }
    for sampled in [true, false] {
        let spans = Spans::default();
        let sdk = SdkTracerProvider::builder()
            .with_simple_exporter(spans.clone())
            .with_sampler(if sampled {
                Sampler::AlwaysOn
            } else {
                Sampler::AlwaysOff
            })
            .build();
        let metrics = Metrics::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(
                    tracing_opentelemetry::layer()
                        .with_tracer(sdk.tracer("chat"))
                        .with_filter(filter_fn(|m| m.is_span() && m.name().starts_with("chat."))),
                )
                .with(
                    metrics
                        .clone()
                        .with_filter(filter_fn(|m| m.target() == "seda.metrics")),
                ),
        );
        let (_file, repo) = database().await;
        let fake = Arc::new(Fake::default());
        let planner = fake.control((42, 3, 1));
        let critic = fake.control((42, 4, 1));
        *critic.error.lock().unwrap() = Some(Failure::Remote);
        repo.send(&SendMessage::validate(42, 1, KEY, "private draft", vec![8, 9]).unwrap())
            .await
            .unwrap();
        sqlx::query("UPDATE runs SET enqueued_ms=enqueued_ms-30000 WHERE output=3")
            .execute(&repo.pool)
            .await
            .unwrap();
        let (stop, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(worker::run(repo.clone(), Provider::Fake(fake), rx));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(planner.entered.notified(), critic.entered.notified());
            tokio::time::pause();
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            tokio::time::resume();
            critic.first.notify_one();
            critic.finish.notify_one();
            repo.control(42, 1, 3, &"a".repeat(32), Control::Cancel)
                .await
                .unwrap();
            repo.idle.notified().await;
            repo.control(42, 1, 4, &"b".repeat(32), Control::Retry)
                .await
                .unwrap();
            repo.idle.notified().await;
            stop.send_replace(true);
            task.await.unwrap().unwrap();
        })
        .await
        .unwrap();
        let totals = metrics.totals.lock().unwrap();
        for (key, n) in [
            ("queue.duration kind=wall", 3),
            ("attempt.duration kind=monotonic", 3),
            ("first.duration kind=monotonic", 2),
            ("outcomes kind=cancelled", 1),
            ("outcomes kind=remote", 1),
            ("outcomes kind=completed", 1),
        ] {
            assert_eq!(totals[&format!("chat.agent.{key}")].n, n);
        }
        let spans = spans.0.lock().unwrap();
        if !sampled {
            assert!(spans.is_empty());
            continue;
        }
        let commands: Vec<_> = spans.iter().filter(|s| s.name == "chat.command").collect();
        let attempts: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "chat.agent.attempt")
            .collect();
        assert_eq!(attempts.len(), 3);
        let queue_ms = |span: &SpanData| {
            span.attributes
                .iter()
                .find(|kv| kv.key.as_str() == "queue_ms")
                .unwrap()
                .value
                .to_string()
                .parse::<i64>()
                .unwrap()
        };
        let (delayed, others): (Vec<&SpanData>, Vec<&SpanData>) =
            attempts.iter().copied().partition(|s| queue_ms(s) >= 30000);
        assert_eq!(delayed.len(), 1);
        assert!(
            !delayed[0]
                .attributes
                .iter()
                .any(|kv| kv.key.as_str() == "first_ms")
        );
        assert!(
            others
                .iter()
                .all(|s| s.attributes.iter().any(|kv| kv.key.as_str() == "first_ms"))
        );
        let total: i64 = attempts.iter().map(|s| queue_ms(s)).sum();
        assert_eq!(
            total,
            (totals["chat.agent.queue.duration kind=wall"].sum * 1000.).round() as i64
        );
        for attempt in &attempts[..2] {
            assert_eq!(attempt.links.len(), 1);
            assert_eq!(attempt.links[0].span_context, commands[0].span_context);
        }
        let links = &attempts[2].links;
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].span_context, commands[2].span_context);
        let failed = attempts[..2]
            .iter()
            .find(|a| a.span_context == links[1].span_context)
            .unwrap();
        assert!(
            failed
                .attributes
                .iter()
                .any(|kv| kv.key.as_str() == "first_ms"
                    && matches!(kv.value,opentelemetry::Value::F64(ms) if ms>=1000.))
        );
        assert!(!format!("{spans:?}").contains("private draft"));
    }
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
