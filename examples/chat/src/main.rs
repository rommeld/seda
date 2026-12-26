use anyhow::{Context, Result};
use command::{Invalid, SendMessage};
use http::{Request, StatusCode};
use repository::{Error, Repository};
use seda::{App, AppBuilder, Prefix, WriteError, Writer, input, route};
use session::Sessions;
use std::{net::Ipv4Addr, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;
use tower_layer::Layer as _;
use views::Draft;

#[cfg(feature = "browser-tests")]
mod browser;
mod command;
mod deployment;
mod files;
mod live;
mod provider;
mod repository;
mod request_id;
mod session;
#[cfg(test)]
mod storage_tests;
mod telemetry;
#[cfg(test)]
mod tests;
mod views;
mod worker;

route!(LIST, GET, "/rooms", {});
route!(SHOW, GET, "/rooms/{room}", { room: i64 });
route!(SEND, POST, "/rooms/{room}/messages", { room: i64 });
route!(CANCEL, POST,"/rooms/{room}/runs/{run}/cancel",{room:i64,run:i64});
route!(RETRY, POST,"/rooms/{room}/runs/{run}/retry",{room:i64,run:i64});

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let started = tokio::time::Instant::now();
    let config = deployment::Config::load()?;
    let path = std::env::var_os("SEDA_CHAT_DB")
        .map(PathBuf::from)
        .unwrap_or_else(|| "chat.sqlite".into());
    let port = deployment::Config::number("SEDA_CHAT_PORT", 8080, 0..=65535)? as u16;
    let budget = std::time::Duration::from_secs(deployment::Config::number(
        "SEDA_CHAT_DRAIN_SECONDS",
        30,
        6..=300,
    )? as u64);
    let budgets = repository::Budgets {
        user: deployment::Config::number("SEDA_CHAT_USER_QUEUE", 16, 1..=16)?,
        room: deployment::Config::number("SEDA_CHAT_ROOM_QUEUE", 16, 1..=16)?,
        provider: deployment::Config::number("SEDA_CHAT_PROVIDER_QUEUE", 16, 1..=16)?,
    };
    let provider = provider::Provider::configured()?;
    let mut repository = Repository::open(&path).await?;
    repository.budgets = budgets;
    #[cfg(feature = "browser-tests")]
    let repository = match &provider {
        provider::Provider::Fake(fake) if fake.gated => Repository {
            fake: fake.clone(),
            ..repository
        },
        _ => repository,
    };
    let limits = seda::LiveLimits::default();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let app = configured_chat(repository.clone(), limits.clone(), config, shutdown.clone())?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    #[cfg(debug_assertions)]
    let pressure = std::env::var_os("SEDA_BENCH_PRESSURE").map(|_| limits.clone());
    let telemetry = telemetry::start(limits, repository.changes.clone())?;
    tracing::info!(target:"seda.metrics",metric="chat.startup.duration",value=started.elapsed().as_secs_f64());
    repository.recover().await?;
    let pool = repository.pool.clone();
    let (ready, started_worker) = tokio::sync::oneshot::channel();
    let mut task = tokio::spawn(worker::start(repository, provider, shutdown, Some(ready)));
    started_worker.await.context("worker startup failed")?;
    let monitor = telemetry
        .as_ref()
        .filter(|_| std::env::var("SEDA_CHAT_DASHBOARD").as_deref() == Ok("1"))
        .map(|t| t.monitor(pool.clone(), budgets.provider, stop.subscribe()));
    tracing::info!(target:"seda.metrics",metric="chat.ready.duration",value=started.elapsed().as_secs_f64());
    #[cfg(debug_assertions)]
    eprintln!("Local login: http://{address}/login");
    println!("Chat rooms: http://{address}/rooms");
    let (drain, draining) = tokio::sync::oneshot::channel();
    let server = seda::serve_until(listener, request_id::Layer.layer(app), async move {
        draining
            .await
            .unwrap_or_else(|_| tokio::time::Instant::now())
    });
    tokio::pin!(server);
    let mut worker_result = None;
    let mut server_result = None;
    tokio::select! {
        result=&mut server=>server_result=Some(result),
        result=&mut task=>worker_result=Some(result),
        signal=deployment::terminate()=>signal?,
    }
    let unexpected = worker_result.is_some();
    let start = tokio::time::Instant::now();
    let deadline = start + budget;
    let cleanup = deadline - std::time::Duration::from_secs(5);
    stop.send_replace(true);
    let _ = drain.send(cleanup - std::time::Duration::from_millis(500));
    let drained = tokio::time::timeout_at(cleanup, async {
        if server_result.is_none() {
            server_result = Some(server.await);
        }
        tracing::info!(target:"seda.metrics",metric="chat.drain.http.duration",value=start.elapsed().as_secs_f64());
        if worker_result.is_none() {
            worker_result = Some((&mut task).await);
        }
        if let Some(monitor)=monitor {let _=monitor.await;}
        pool.close().await;
    })
    .await;
    if drained.is_err() {
        task.abort();
        if worker_result.is_none() {
            let _ = task.await;
        }
    }
    tracing::info!(target:"seda.metrics",metric="chat.drain.duration",value=start.elapsed().as_secs_f64());
    #[cfg(debug_assertions)]
    if let Some(limits) = pressure {
        eprintln!("benchmark_slow_sends={}", limits.stats().slow_sends);
    }
    if let Some(telemetry) = telemetry {
        let (done, wait) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            telemetry.shutdown();
            let _ = done.send(());
        });
        tokio::time::timeout_at(deadline, wait)
            .await
            .context("telemetry shutdown timeout")??;
    }
    drained.context("drain timeout")?;
    server_result.context("server stopped")??;
    worker_result.context("worker stopped")???;
    anyhow::ensure!(!unexpected, "worker stopped unexpectedly");
    Ok(())
}

fn internal(_: impl std::fmt::Display) -> WriteError {
    WriteError::Public(StatusCode::INTERNAL_SERVER_ERROR)
}
impl From<Error> for WriteError {
    fn from(error: Error) -> Self {
        match error {
            Error::Denied => Self::Public(StatusCode::NOT_FOUND),
            Error::Conflict => Self::Public(StatusCode::CONFLICT),
            Error::Agent => Self::Public(StatusCode::UNPROCESSABLE_ENTITY),
            Error::Database(e) => internal(e),
        }
    }
}

#[cfg(any(debug_assertions, test))]
fn development(builder: &mut AppBuilder, sessions: Sessions, client: Arc<live::Client>) {
    use http::{Response, header};
    route!(LOGIN, GET, "/login", {});
    route!(SWITCH, POST, "/login/{human}", { human: i64 });
    builder.writer_route(&LOGIN, move |_, _, writer| {
        let page = views::login(&client);
        async move { writer.html(page).await }
    });
    builder.route(&SWITCH, move |req, SwitchParams { human }| {
        let host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let local = host
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|addr| addr.ip().is_loopback());
        let same_origin = req
            .headers()
            .get(header::ORIGIN)
            .is_none_or(|v| v == format!("http://{host}").as_str());
        let response = if local && same_origin && (1..=3).contains(&human) {
            Response::builder()
                .status(StatusCode::SEE_OTHER)
                .header(header::LOCATION, "/rooms")
                .header(header::SET_COOKIE, sessions.login(req.headers(), human))
        } else {
            Response::builder().status(StatusCode::FORBIDDEN)
        };
        async move {
            response
                .body(http_body_util::Empty::<hyper::body::Bytes>::new())
                .expect("login headers")
        }
    });
}

#[derive(Clone)]
struct Rooms {
    repository: Repository,
    sessions: Sessions,
    client: Arc<live::Client>,
}

#[cfg(test)]
fn build_chat(repository: Repository, limits: seda::LiveLimits) -> Result<App> {
    configured_chat(
        repository,
        limits,
        Default::default(),
        tokio::sync::watch::channel(false).1,
    )
}

fn configured_chat(
    repository: Repository,
    limits: seda::LiveLimits,
    config: deployment::Config,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<App> {
    let mut builder = AppBuilder::new();
    let rooms = Rooms {
        repository,
        sessions: Sessions::default(),
        client: Arc::new(live::assets(&mut builder)?),
    };
    #[cfg(any(debug_assertions, test))]
    if config.proxy.is_none() {
        development(&mut builder, rooms.sessions.clone(), rooms.client.clone());
    }
    #[cfg(all(feature = "browser-tests", debug_assertions))]
    if config.proxy.is_none() {
        browser::routes(&mut builder, rooms.repository.fake.clone());
    }
    deployment::register(&mut builder, &rooms, config.proxy, shutdown.clone())?;
    let uploads = config.root.is_some();
    if let Some(root) = config.root {
        files::register(&mut builder, &rooms, root)?;
    }
    live::register(&mut builder, rooms.clone(), limits, shutdown);
    builder.scope(Prefix::new("/rooms")?, |req, next| async move {
        let id = req.extensions().get::<request_id::Id>().cloned();
        let mut response = next.run(req).await;
        if let Some(id) = id {
            response.headers_mut().insert("x-room-request-id", id.0);
        }
        response.headers_mut().insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
        response
    });
    let list = rooms.clone();
    builder.writer_route(&LIST, move |req, _, writer| {
        let rooms = list.clone();
        async move {
            let session = rooms.sessions.require(req.headers())?;
            let mut links = vec![];
            for room in rooms.repository.rooms(session.human).await? {
                links.push((room, SHOW.href(&ShowParams { room }).map_err(internal)?));
            }
            writer.html(views::list(&links, &rooms.client)).await
        }
    });
    let cancel = rooms.clone();
    builder.writer_route(&CANCEL, move |req, CancelParams { room, run }, writer| {
        cancel
            .clone()
            .control(req, room, run, repository::Control::Cancel, writer)
    });
    let retry = rooms.clone();
    builder.writer_route(&RETRY, move |req, RetryParams { room, run }, writer| {
        retry
            .clone()
            .control(req, room, run, repository::Control::Retry, writer)
    });
    let show = rooms.clone();
    builder.writer_route(&SHOW, move |req, ShowParams { room }, writer| {
        let rooms = show.clone();
        async move {
            let session = rooms.sessions.require(req.headers())?;
            let timeline = rooms.repository.room(room, session.human).await?;
            let action = SEND.action(&SendParams { room }).map_err(internal)?;
            let draft = Draft {
                files: if uploads {
                    Some(files::list(&rooms, room, session.human).await?)
                } else {
                    None
                },
                agents: rooms.repository.agents(room).await?,
                submission_key: session::token(),
                csrf: session.csrf,
                ..Default::default()
            };
            writer
                .html(views::room(
                    &timeline,
                    &action,
                    &draft,
                    None,
                    None,
                    &rooms.client,
                ))
                .await
        }
    });
    builder
        .writer_route(&SEND, move |req, params, writer| {
            rooms.clone().send(req, params, writer, uploads)
        })
        .middleware(|mut req, next| async move {
            if let Some(id) = req.extensions().get::<request_id::Id>().cloned() {
                req.extensions_mut().insert(request_id::RoomId(id.0));
            }
            next.run(req).await
        });
    builder.build().context("failed to build chat routes")
}

impl Rooms {
    async fn control(
        self,
        req: Request<hyper::body::Incoming>,
        room: i64,
        run: i64,
        action: repository::Control,
        writer: Writer,
    ) -> Result<(), WriteError> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Form {
            csrf: String,
            submission_key: String,
        }
        let headers = req.headers().clone();
        let form: Form = input::form(req, input::FormLimits::default()).await?;
        let session = self.sessions.require(&headers)?;
        if session.csrf != form.csrf {
            return Err(WriteError::Public(StatusCode::FORBIDDEN));
        }
        if form.submission_key.len() != 32
            || !form.submission_key.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(WriteError::Public(StatusCode::BAD_REQUEST));
        }
        self.repository
            .control(room, session.human, run, &form.submission_key, action)
            .await?;
        if headers.get("datastar-request").is_some_and(|v| v == "true") {
            if action == repository::Control::Cancel {
                let reply = self.repository.reply(room, session.human, run).await?;
                return writer
                    .html(views::message_row(room, &reply, &session.csrf))
                    .await;
            }
            return writer.text(StatusCode::NO_CONTENT, String::new()).await;
        }
        writer
            .see_other(
                SHOW.href(&ShowParams { room })
                    .map_err(internal)?
                    .parse()
                    .map_err(internal)?,
            )
            .await
    }

    async fn send(
        self,
        req: Request<hyper::body::Incoming>,
        params: SendParams,
        writer: Writer,
        uploads: bool,
    ) -> Result<(), WriteError> {
        let headers = req.headers().clone();
        let session = self.sessions.require(&headers)?;
        let datastar = req
            .headers()
            .get("datastar-request")
            .is_some_and(|v| v == "true");
        let room = params.room;
        self.repository.authorize(room, session.human).await?;
        let id = req
            .extensions()
            .get::<request_id::RoomId>()
            .map(|id| id.0.clone());
        let mut draft: Draft = input::form(req, input::FormLimits::default()).await?;
        self.sessions.require(&headers)?;
        if draft.csrf != session.csrf {
            return Err(WriteError::Public(StatusCode::FORBIDDEN));
        }
        let action = SEND.action(&params).map_err(internal)?;
        draft.agents = self.repository.agents(room).await?;
        let validation = SendMessage::validate(
            room,
            session.human,
            &draft.submission_key,
            &draft.message,
            draft.agent_id.clone(),
        );
        let result = match validation {
            Ok(cmd) => match self.repository.send(&cmd).await {
                Err(Error::Agent) => Err(Invalid::Draft("Agent unavailable.")),
                accepted => Ok(accepted?),
            },
            Err(error) => Err(error),
        };
        match result {
            Ok(_) => (),
            Err(Invalid::Key) => return Err(WriteError::Public(StatusCode::BAD_REQUEST)),
            Err(Invalid::TooLarge) => {
                return Err(WriteError::Public(StatusCode::PAYLOAD_TOO_LARGE));
            }
            Err(Invalid::Draft(error)) => {
                if datastar {
                    return live::composer(writer, views::composer(&action, &draft, Some(error)))
                        .await;
                }
                let timeline = self.repository.room(room, session.human).await?;
                if uploads {
                    draft.files = Some(files::list(&self, room, session.human).await?);
                }
                let html = views::room(
                    &timeline,
                    &action,
                    &draft,
                    Some(error),
                    id.as_ref().and_then(|id| id.to_str().ok()),
                    &self.client,
                );
                return writer
                    .html_status(StatusCode::UNPROCESSABLE_ENTITY, html)
                    .await;
            }
        };
        let location = SHOW
            .href(&ShowParams { room })
            .map_err(internal)?
            .parse()
            .map_err(internal)?;
        if datastar {
            let draft = Draft {
                agents: draft.agents,
                submission_key: session::token(),
                csrf: session.csrf,
                ..Default::default()
            };
            return live::composer(writer, views::composer(&action, &draft, None)).await;
        }
        writer.see_other(location).await
    }
}
