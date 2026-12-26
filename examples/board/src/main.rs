use http::{HeaderValue, Response, StatusCode, header};
use seda::{App, AppBuilder, LiveLimits, Prefix, WriteError, input, route};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tracing::Instrument;

mod boundary;
mod model;
#[cfg(test)]
mod tests;
mod views;
use model::{Board, TaskId};

route!(PAGE, GET, "/board", {});
route!(SET, POST, "/board/tasks/{task}", {task:TaskId});
route!(LIVE, GET, "/board/live", {});

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    done: Option<String>,
}

fn build(board: Arc<Board>, limits: LiveLimits) -> App {
    let mut builder = AppBuilder::new();
    builder.scope(
        Prefix::new("/board").expect("board prefix"),
        boundary::scope,
    );
    let page = board.clone();
    builder.writer_route(&PAGE, move |req, _, writer| {
        let page = page.clone();
        async move {
            boundary::record(&req);
            writer.html(views::page(&page.snapshot())).await
        }
    });
    let commands = board.clone();
    builder.writer_route(&SET, move |req, SetParams { task }, writer| {
        let board = commands.clone();
        async move {
            boundary::record(&req);
            let enhanced = req
                .headers()
                .get("datastar-request")
                .is_some_and(|v| v == "true");
            let change: Change = input::form(req, input::FormLimits::default()).await?;
            let desired = match change.done.as_deref() {
                Some("true") => true,
                Some("false") | None => false,
                _ => return Err(WriteError::Public(StatusCode::BAD_REQUEST)),
            };
            board.set(task, desired)?;
            if enhanced {
                writer.text(StatusCode::NO_CONTENT, String::new()).await
            } else {
                writer
                    .see_other(
                        PAGE.href(&PageParams {})
                            .expect("page")
                            .parse()
                            .expect("location"),
                    )
                    .await
            }
        }
    });
    builder.writer_live(
        &LIVE,
        limits,
        move |req, _, writer| {
            let board = board.clone();
            let id = req
                .extensions()
                .get::<tower_http::request_id::RequestId>()
                .and_then(|id| id.header_value().to_str().ok())
                .unwrap_or("none");
            let span = tracing::info_span!("board.live", receiver = id);
            async move {
                let mut updates = board.subscribe();
                let mut stream = writer.start_sse().await?;
                let mut last = None;
                loop {
                    let state = board.snapshot();
                    if last.is_none_or(|rev| rev < state.revision) {
                        stream.encoded_event(&views::event(&state)).await?;
                        last = Some(state.revision);
                        tracing::info!(revision = state.revision, "board enqueue");
                    }
                    match tokio::time::timeout(Duration::from_secs(15), updates.recv()).await {
                        Err(_) => stream.comment("keepalive").await?,
                        Ok(Err(_)) => tracing::info!("board gap"),
                        Ok(Ok(update)) => {
                            tracing::info!(revision = *update.value, "board delivery")
                        }
                    }
                }
            }
            .instrument(span)
        },
        |_| {
            let mut response = Response::new(());
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            response
        },
    );
    builder.build().expect("valid board routes")
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match std::env::var("BOARD_TRACE").as_deref() {
        Ok("local") => tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .try_init()?,
        Ok("off") | Err(std::env::VarError::NotPresent) => (),
        _ => return Err("expected BOARD_TRACE=local or off".into()),
    }
    let port = std::env::var("BOARD_PORT")
        .unwrap_or_else(|_| "8081".into())
        .parse::<u16>()?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("public");
    if !root.join("datastar-1.0.5.js").is_file() {
        return Err(
            "copy the pinned module into public as described in the board quick start".into(),
        );
    }
    let board = Arc::new(Board::default());
    let limits = LiveLimits::default();
    let app = boundary::service(build(board.clone(), limits.clone()), root);
    println!("http://{}/board", listener.local_addr()?);
    seda::serve(listener, app, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    let stats = limits.stats();
    let relay = board.changes.stats();
    assert_eq!(
        (
            stats.active_producers,
            stats.active_streams,
            stats.bytes,
            stats.frames,
            relay.subscriptions,
            relay.items
        ),
        (0, 0, 0, 0, 0, 0)
    );
    Ok(())
}
