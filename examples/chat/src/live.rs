use std::{sync::Arc, time::Duration};

use datastar::prelude::{ElementPatchMode, PatchElements, PatchSignals};
use http::{HeaderValue, Request, Response, StatusCode, header};
use seda::{AppBuilder, Html, LiveLimits, WriteError, Writer, assets::Assets, route};

use crate::telemetry::Timer;
use crate::{Rooms, repository::Error, views};
use tracing::Instrument;

route!(pub LIVE, GET, "/rooms/{room}/live", { room: i64 });
route!(ASSET, GET, "/assets/{fingerprint}/{file}", { fingerprint: String, file: String });

pub struct Client {
    pub stylesheet: String,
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
        stylesheet: assets
            .url("paper.css")
            .expect("stylesheet in manifest")
            .to_owned(),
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

pub fn register(
    builder: &mut AppBuilder,
    rooms: Rooms,
    limits: LiveLimits,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let head = rooms.clone();
    builder.writer_live_with_head(
        &LIVE,
        limits,
        move |req, LiveParams { room }, writer| {
            let mut shutdown = shutdown.clone();
            let rooms = rooms.clone();
            async move {
                tokio::select! {
                    Ok(_)=shutdown.wait_for(|v|*v)=>Err(WriteError::Closed),
                    result=subscribe(rooms, req, room, writer)=>result,
                }
            }
        },
        move |req, LiveParams { room }| {
            let rooms = head.clone();
            async move {
                let mut metadata = Response::new(());
                let status = match rooms.sessions.require(req.headers()) {
                    Ok(session) => match rooms.repository.authorize(room, session.human).await {
                        Ok(()) => StatusCode::OK,
                        Err(Error::Denied) => StatusCode::NO_CONTENT,
                        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
                    },
                    Err(_) => StatusCode::NO_CONTENT,
                };
                if status != StatusCode::OK {
                    *metadata.status_mut() = status;
                    return metadata;
                }
                metadata.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                metadata
            }
        },
    );
}

fn elements(html: &Html, mode: ElementPatchMode) -> String {
    let kind = if matches!(mode, ElementPatchMode::Replace) {
        "composer"
    } else {
        "timeline"
    };
    let _timer = Timer::new("chat.patch.encode.duration", kind);
    let _span = tracing::info_span!("chat.patch.encode", kind).entered();
    let event = PatchElements::new(html.as_str().replace("\r\n", "\n").replace('\r', "\n"))
        .mode(mode)
        .into_datastar_event()
        .to_string();
    tracing::info!(target:"seda.metrics",metric="chat.patch.size",kind,value=event.len() as f64);
    event
}

pub async fn composer(writer: Writer, html: Html) -> Result<(), WriteError> {
    writer.sse(elements(&html, ElementPatchMode::Replace)).await
}

const IDLE: Duration = Duration::from_secs(15);

pub(super) async fn subscribe<B>(
    rooms: Rooms,
    req: Request<B>,
    room: i64,
    writer: Writer,
) -> Result<(), WriteError> {
    let (parts, _) = req.into_parts();
    let headers = parts.headers;
    let authorized = || rooms.sessions.require(&headers).ok();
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
    let _ = changes.try_recv();
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + IDLE, IDLE);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut revision = None;
    let mut kind = "initial";
    let mut notice: Option<Arc<crate::telemetry::Notice>> = None;
    loop {
        let idle = kind == "idle";
        let update = tracing::info_span!("chat.update", kind, outcome = tracing::field::Empty);
        let finish=async {
        let snapshot = if authorized().is_some() {
            rooms.repository.snapshot(room, session.human,kind).await
        } else {
            Err(Error::Denied)
        };
        match snapshot {
            Ok(snapshot) if revision.is_none_or(|last| snapshot.revision > last) => {
                let source=notice.as_ref().filter(|n|kind=="notification" && n.revision==snapshot.revision);
                if let Some(n)=source { n.link(&update); }
                let outcome=match kind {
                    "initial"=>"initial", "idle"|"gap"=>"recovered", _ if source.is_none()=>"superseded", _=>"matched"
                };
                update.record("outcome",outcome);
                if let Some(last)=revision && snapshot.revision>last+1 {
                    tracing::info!(target:"seda.metrics",metric="chat.coalesced",count=(snapshot.revision-last-1) as u64);
                }
                let mut delivery=Delivery(false);
                #[cfg(feature="browser-tests")]
                if snapshot.messages.iter().any(|m|m.state=="Streaming" && !m.body.is_empty()) {
                    crate::browser::delay("delivery").await;
                }
                let event=elements(&views::timeline(&snapshot,&session.csrf),ElementPatchMode::Outer);
                let allowed=async || match rooms.repository.authorize(room,session.human).await {
                    Ok(())=>Ok(authorized().is_some()),Err(Error::Denied)=>Ok(false),Err(e)=>Err(WriteError::from(e)),
                };
                if !allowed().await? {
                    if stream.discard_pending(){return Err(WriteError::Closed);}
                    let lost=PatchSignals::new(r#"{"chatAccessLost":true}"#).into_datastar_event();
                    stream.encoded_event(&lost.to_string()).await?;
                    return Ok(true);
                }
                let sent=tokio::select! {
                    result=stream.encoded_event(&event).instrument(tracing::info_span!("chat.enqueue"))=>Some(result),
                    _=async {
                        loop {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            if !matches!(allowed().await,Ok(true)){break;}
                        }
                    }=>None,
                };
                if let Some(result)=sent {result?;} else {
                    stream.discard_pending();
                    return Err(WriteError::Closed);
                }
                delivery.0=true;
                if let Some(n)=source {
                    let elapsed=n.at.elapsed().as_secs_f64();
                    tracing::info!(target:"seda.metrics",metric="chat.update.propagation.duration",value=elapsed);
                    tracing::debug!(target:"seda_chat::delivery",revision=n.revision,enqueue_seconds=elapsed);
                }
                tracing::info!(target:"seda.metrics",metric="chat.deliveries",kind=outcome,count=1_u64);
                if revision.is_none() {
                    let current =
                        PatchSignals::new(r#"{"chatCurrent":true}"#).into_datastar_event();
                    stream.encoded_event(&current.to_string()).await?;
                }
                revision = Some(snapshot.revision);
            }
            Ok(_) => {
                update.record("outcome","unchanged");
                tracing::info!(target:"seda.metrics",metric="chat.unchanged",kind,count=1_u64);
                if idle {stream.comment("keepalive").await?;}
            }
            Err(Error::Denied) => {
                if stream.discard_pending(){return Err(WriteError::Closed);}
                let lost = PatchSignals::new(r#"{"chatAccessLost":true}"#).into_datastar_event();
                stream.encoded_event(&lost.to_string()).await?;
                return Ok(true);
            }
            Err(error) => return Err(error.into()),
        }
        Ok::<_,WriteError>(false)
        }.instrument(update.clone()).await?;
        drop(update);
        if finish {
            return stream.finish().await;
        }
        (kind, notice) = tokio::select! {
            result = changes.recv() => match result {
                Ok(item)=>("notification",Some(item.value)),
                Err(_)=>("gap",None),
            },
            _ = tick.tick() => ("idle",None),
        };
    }
}

struct Delivery(bool);
impl Drop for Delivery {
    fn drop(&mut self) {
        if !self.0 {
            tracing::info!(target:"seda.metrics",metric="chat.drops",kind="enqueue",count=1_u64);
        }
    }
}
