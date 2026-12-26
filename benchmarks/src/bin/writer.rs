use http::{HeaderValue, Response, header::CONTENT_TYPE};
use seda::{AppBuilder, Html, LiveLimits, route};
use seda_bench::{CADENCE, COMMENT, LIVE_EVENTS, SLOW_EVENTS, SSE, message, room};
use tokio::net::TcpListener;

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(LIVE, GET, "/rooms/{room}/live", { room: u64 });
route!(STATS, GET, "/stats", {});
route!(TASKS, GET, "/tasks", {});

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let mut builder = AppBuilder::new();
    builder.route(&TASKS, |_, _| async {
        Response::new(
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
                .to_string(),
        )
    });
    let limits = LiveLimits::default();
    builder.writer_route(&SHOW, |_, params, writer| async move {
        writer.html(Html::trusted_markup(room(params.room))).await
    });
    builder.writer_live(
        &LIVE,
        limits.clone(),
        |req, _, writer| async move {
            let slow = req.uri().query() == Some("slow");
            let count = if slow { SLOW_EVENTS } else { LIVE_EVENTS };
            let mut tick = tokio::time::interval(CADENCE);
            tick.reset();
            let mut stream = writer.start_sse().await?;
            stream.comment(COMMENT).await?;
            for i in 1..=count {
                tick.tick().await;
                stream.event(&message(i, slow)).await?;
            }
            stream.finish().await
        },
        |_| {
            let mut response = Response::new(());
            response
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static(SSE));
            response
        },
    );
    builder.route(&STATS, move |_, _| {
        let s = limits.stats();
        async move {
            Response::new(format!(
                "{} {} {} {} {} {} {}",
                s.available_bodies,
                s.available_producers,
                s.bytes,
                s.frames,
                s.peak_bytes,
                s.peak_frames,
                s.peak_producers
            ))
        }
    });
    let app = builder.build()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", listener.local_addr()?);
    seda::serve(listener, app, std::future::pending()).await?;
    Ok(())
}
