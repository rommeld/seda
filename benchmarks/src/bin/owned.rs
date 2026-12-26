use std::{
    convert::Infallible,
    future::pending,
    pin::Pin,
    task::{Context, Poll, ready},
};

use http::{HeaderValue, Request, Response, header::CONTENT_TYPE};
use hyper::body::{Body, Bytes, Frame, Incoming};
use seda::{AppBuilder, route};
use seda_bench::{CADENCE, COMMENT, LIVE_EVENTS, PAGE, SLOW_EVENTS, SSE, message, room};
use tokio::{net::TcpListener, time::Interval};

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(LIVE, GET, "/rooms/{room}/live", { room: u64 });
route!(TASKS, GET, "/tasks", {});

fn tasks() -> Response<String> {
    Response::new(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
            .to_string(),
    )
}

async fn show(_: Request<Incoming>, params: ShowParams) -> Response<String> {
    let mut response = Response::new(room(params.room));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(PAGE));
    response
}

struct Feed {
    tick: Interval,
    sequence: usize,
    slow: bool,
}

impl Body for Feed {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let count = if self.slow { SLOW_EVENTS } else { LIVE_EVENTS };
        if self.sequence > count {
            return Poll::Ready(None);
        }
        let text = if self.sequence == 0 {
            format!(": {COMMENT}\n\n")
        } else {
            ready!(self.tick.poll_tick(cx));
            format!("data: {}\n\n", message(self.sequence, self.slow))
        };
        self.sequence += 1;
        Poll::Ready(Some(Ok(Frame::data(Bytes::from(text)))))
    }
}

fn metadata(_: LiveParams) -> Response<()> {
    let mut response = Response::new(());
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(SSE));
    response
}

async fn live(request: Request<Incoming>, params: LiveParams) -> Response<Feed> {
    let mut tick = tokio::time::interval(CADENCE);
    tick.reset();
    metadata(params).map(|()| Feed {
        tick,
        sequence: 0,
        slow: request.uri().query() == Some("slow"),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--hyper") {
        return direct().await;
    }
    let mut builder = AppBuilder::new();
    builder.route(&SHOW, show);
    builder.route(&TASKS, |_, _| async { tasks() });
    builder.live(&LIVE, live, metadata);
    let app = builder.build()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?);
    seda::serve(listener, app, pending()).await?;
    Ok(())
}

async fn direct() -> anyhow::Result<()> {
    use http_body_util::BodyExt;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?);
    loop {
        let (socket, _) = listener.accept().await?;
        let service = hyper::service::service_fn(|req: Request<Incoming>| async move {
            let reply = match req.uri().path() {
                "/tasks" => tasks().map(|b| b.boxed_unsync()),
                "/rooms/42" => show(req, ShowParams { room: 42 })
                    .await
                    .map(|b| b.boxed_unsync()),
                "/rooms/42/live" => live(req, LiveParams { room: 42 })
                    .await
                    .map(|b| b.boxed_unsync()),
                _ => Response::builder()
                    .status(404)
                    .body(String::new().boxed_unsync())
                    .expect("fixed status"),
            };
            Ok::<_, Infallible>(reply)
        });
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .max_buf_size(32768)
                .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                .await;
        });
    }
}
