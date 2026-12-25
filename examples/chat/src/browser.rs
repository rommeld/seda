use std::{convert::Infallible, sync::Arc};

use futures_util::stream::{self, StreamExt};
use http::{Response, StatusCode, header};
use http_body_util::{Empty, StreamBody};
use hyper::body::{Bytes, Frame};
use seda::{AppBuilder, route};
use tokio::sync::Notify;

route!(ENTRY, GET, "/entry", {});
route!(STREAM_FIXTURE, GET, "/stream-fixture", {});
route!(RELEASE, POST, "/release", {});

pub async fn delay(stage: &str) {
    if std::env::var("SEDA_TEST_DELAY").as_deref() == Ok(stage) {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
}

pub fn routes(builder: &mut AppBuilder, fake: Arc<crate::provider::Fake>) {
    route!(ATTEMPT,POST,"/agent/{room}/{output}/{attempt}/{step}",{room:i64,output:i64,attempt:i64,step:i64});
    let keyed = fake.clone();
    builder.route(&ATTEMPT, move |_, params: AttemptParams| {
        let control = keyed.control((params.room, params.output, params.attempt));
        async move {
            match params.step {
                1 => control.first.notify_one(),
                2 => control.finish.notify_one(),
                3 => {
                    *control.error.lock().expect("error") = Some(crate::provider::Failure::Remote);
                    control.finish.notify_one();
                }
                4 => {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        control.entered.notified(),
                    )
                    .await;
                }
                _ => (),
            }
            let count = control.inputs.lock().expect("inputs").len();
            Response::new(http_body_util::Full::new(Bytes::from(count.to_string())))
        }
    });
    route!(GATE, POST,"/agent/{step}",{step:i64});
    builder.route(&GATE, move |_, params: GateParams| {
        match params.step {
            1 => fake.first.notify_one(),
            2 => fake.finish.notify_one(),
            _ => (),
        }
        let fake = fake.clone();
        async move {
            if params.step == 3 {
                fake.persisted.notified().await;
            }
            let count = fake.calls.load(std::sync::atomic::Ordering::Relaxed);
            Response::new(http_body_util::Full::new(Bytes::from(count.to_string())))
        }
    });
    builder.route(&ENTRY, |_, _| async {
        Response::builder()
            .status(StatusCode::SEE_OTHER)
            .header(header::LOCATION, "/rooms")
            .body(Empty::<Bytes>::new())
            .expect("static redirect")
    });

    let gate = Arc::new(Notify::new());
    let release = gate.clone();
    builder.route(&RELEASE, move |_, _| {
        release.notify_one();
        async { Response::new(Empty::<Bytes>::new()) }
    });
    builder.route(&STREAM_FIXTURE, move |_, _| {
        let gate = gate.clone();
        async move {
            let first = stream::once(async {
                Ok::<_, Infallible>(Frame::data(Bytes::from_static(
                    b"<!doctype html><ol aria-label='Live messages'><li>First message</li>",
                )))
            });
            let last = stream::once(async move {
                gate.notified().await;
                Ok(Frame::data(Bytes::from_static(
                    b"<li>Last message</li></ol>",
                )))
            });
            Response::builder()
                .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
                .body(StreamBody::new(first.chain(last)))
                .expect("static HTML headers")
        }
    });
}
