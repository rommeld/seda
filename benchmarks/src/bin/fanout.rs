use http::{Response, header::CONTENT_TYPE};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Bytes, Frame};
use seda::{
    AppBuilder, LiveLimits,
    relay::{Limits, Policy, Relay, Subscription},
    route,
};
use std::{
    convert::Infallible,
    future::pending,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;

route!(LIVE, GET, "/live", {});
route!(PUBLISH, POST, "/publish", {});
route!(STATS, GET, "/stats", {});

struct Hub {
    revision: AtomicUsize,
    relay: Relay<Bytes>,
    limits: LiveLimits,
    rows: String,
}

impl Hub {
    fn subscribe(&self) -> Subscription<Bytes> {
        self.relay
            .subscribe(
                &["updates"],
                Limits {
                    policy: Policy::DropOldest,
                    items: 1,
                    bytes: 8192,
                },
            )
            .expect("topic")
    }
    fn publish(&self) -> Response<String> {
        let revision = self.revision.fetch_add(1, Ordering::Relaxed) + 1;
        let payload = Bytes::from(format!("id: {revision}\ndata: {}\n\n", self.rows));
        let viewers = self.relay.publish("updates", payload).expect("topic");
        Response::new(format!("{revision} {viewers}"))
    }
    fn stats(&self) -> Response<String> {
        let r = self.relay.stats();
        let w = self.limits.stats();
        let tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        Response::new(format!(
            "{} {} {} {} {} {} {}",
            r.subscriptions,
            r.dropped,
            w.active_producers,
            w.active_streams,
            w.bytes,
            w.frames,
            tasks
        ))
    }
    fn owned(&self) -> Response<impl hyper::body::Body<Data = Bytes, Error = Infallible> + use<>> {
        let events = futures_util::stream::unfold(self.subscribe(), |mut sub| async move {
            let bytes = next(&mut sub).await;
            Some((Ok::<_, Infallible>(Frame::data(bytes)), sub))
        });
        Response::builder()
            .header(CONTENT_TYPE, seda_bench::SSE)
            .body(StreamBody::new(events))
            .expect("SSE")
    }
}

async fn next(sub: &mut Subscription<Bytes>) -> Bytes {
    loop {
        if let Ok(item) = sub.recv().await {
            return (*item.value).clone();
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let mode = std::env::args().nth(1).expect("writer, owned or hyper");
    let hub = Arc::new(Hub {
        revision: AtomicUsize::new(0),
        relay: Relay::new(Bytes::len),
        limits: LiveLimits::default(),
        rows: seda_bench::room(42),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?);
    if mode == "hyper" {
        loop {
            let (socket, _) = listener.accept().await?;
            let hub = hub.clone();
            let service = hyper::service::service_fn(move |req| {
                let reply = match req.uri().path() {
                    "/live" => hub.owned().map(|b| b.boxed_unsync()),
                    "/publish" => hub.publish().map(|b| b.boxed_unsync()),
                    _ => hub.stats().map(|b| b.boxed_unsync()),
                };
                std::future::ready(Ok::<_, Infallible>(reply))
            });
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .max_buf_size(32768)
                    .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                    .await;
            });
        }
    }
    let mut app = AppBuilder::new();
    let publisher = hub.clone();
    app.route(&PUBLISH, move |_, _| {
        std::future::ready(publisher.publish())
    });
    let metrics = hub.clone();
    app.route(&STATS, move |_, _| std::future::ready(metrics.stats()));
    if mode == "writer" {
        app.writer_live(
            &LIVE,
            hub.limits.clone(),
            move |_, _, writer| {
                let mut sub = hub.subscribe();
                async move {
                    let mut stream = writer.start_sse().await?;
                    loop {
                        let bytes = next(&mut sub).await;
                        stream
                            .encoded_event(std::str::from_utf8(&bytes).expect("HTML"))
                            .await?;
                    }
                }
            },
            |_| Response::new(()),
        );
    } else {
        anyhow::ensure!(mode == "owned");
        app.live(
            &LIVE,
            move |_, _| std::future::ready(hub.owned()),
            |_| Response::new(()),
        );
    }
    seda::serve(listener, app.build()?, pending()).await?;
    Ok(())
}
