use std::{sync::Arc, time::Duration};

use datastar::prelude::{ElementPatchMode, PatchElements, PatchSignals};
use http::{HeaderValue, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use seda::{AppBuilder, Html, LiveLimits, WriteError, Writer, assets::Assets, route};

use crate::{Rooms, repository::Error, views};

route!(pub LIVE, GET, "/rooms/{room}/live", { room: i64 });
route!(ASSET, GET, "/assets/{fingerprint}/{file}", { fingerprint: String, file: String });

pub struct Client {
    pub import_map: String,
    pub url: String,
}

pub fn assets(builder: &mut AppBuilder) -> anyhow::Result<Client> {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("assets");
    let assets = Arc::new(Assets::load(
        &directory,
        include_bytes!("../assets/manifest.json"),
    )?);
    let module = assets.url("datastar-1.0.5.js").expect("module in manifest");
    let client = Client {
        import_map: format!(r#"{{"imports":{{"datastar":"{module}"}}}}"#),
        url: assets
            .url("chat.js")
            .expect("chat client in manifest")
            .to_owned(),
    };
    builder.route(&ASSET, move |req, _| {
        let assets = assets.clone();
        async move { assets.serve(&req) }
    });
    Ok(client)
}

pub fn register(builder: &mut AppBuilder, rooms: Rooms, limits: LiveLimits) {
    builder.writer_live(
        &LIVE,
        limits,
        move |req, LiveParams { room }, writer| subscribe(rooms.clone(), req, room, writer),
        |_| {
            let mut metadata = Response::new(());
            metadata.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            metadata
        },
    );
}

fn elements(html: &Html, mode: ElementPatchMode) -> String {
    PatchElements::new(html.as_str().replace("\r\n", "\n").replace('\r', "\n"))
        .mode(mode)
        .into_datastar_event()
        .to_string()
}

pub async fn composer(writer: Writer, html: Html) -> Result<(), WriteError> {
    writer.sse(elements(&html, ElementPatchMode::Replace)).await
}

const IDLE: Duration = Duration::from_secs(15);

async fn subscribe(
    rooms: Rooms,
    req: Request<Incoming>,
    room: i64,
    writer: Writer,
) -> Result<(), WriteError> {
    let authorized = || rooms.sessions.require(req.headers()).ok();
    let Some(session) = authorized() else {
        return writer.text(StatusCode::NO_CONTENT, String::new()).await;
    };
    match rooms.repository.authorize(room, session.human).await {
        Ok(()) => {}
        Err(Error::Denied) => return writer.text(StatusCode::NO_CONTENT, String::new()).await,
        Err(error) => return Err(error.into()),
    }
    let mut stream = writer.start_sse().await?;
    let mut changes = rooms.repository.subscribe(room);
    #[cfg(test)]
    if let Some(gate) = &rooms.repository.before_snapshot {
        gate.pause().await;
    }
    let mut revision = None;
    let mut idle = false;
    loop {
        changes.revision.borrow_and_update();
        let snapshot = if authorized().is_some() {
            rooms.repository.room(room, session.human).await
        } else {
            Err(Error::Denied)
        };
        match snapshot {
            Ok(snapshot) if revision.is_none_or(|last| snapshot.revision > last) => {
                stream
                    .encoded_event(&elements(
                        &views::timeline(&snapshot),
                        ElementPatchMode::Outer,
                    ))
                    .await?;
                if revision.is_none() {
                    let current =
                        PatchSignals::new(r#"{"chatCurrent":true}"#).into_datastar_event();
                    stream.encoded_event(&current.to_string()).await?;
                }
                revision = Some(snapshot.revision);
            }
            Ok(_) if idle => stream.comment("keepalive").await?,
            Ok(_) => {}
            Err(Error::Denied) => {
                let lost = PatchSignals::new(r#"{"chatAccessLost":true}"#).into_datastar_event();
                stream.encoded_event(&lost.to_string()).await?;
                return stream.finish().await;
            }
            Err(error) => return Err(error.into()),
        }
        idle = tokio::select! {
            result = changes.revision.changed() => { result.map_err(|_| WriteError::Closed)?; false },
            () = tokio::time::sleep(IDLE) => true,
        };
    }
}
