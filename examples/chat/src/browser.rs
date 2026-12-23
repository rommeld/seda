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

pub fn routes(builder: &mut AppBuilder) {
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
