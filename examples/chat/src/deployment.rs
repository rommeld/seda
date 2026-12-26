use crate::{AppBuilder, Prefix, Rooms};
use http::{Response, StatusCode, header};
use seda::route;
use std::{path::PathBuf, time::Duration};
use tokio::sync::watch;

#[derive(Default)]
pub struct Config {
    pub root: Option<PathBuf>,
    pub proxy: Option<Proxy>,
}
pub struct Proxy {
    origin: String,
    secret: String,
}

impl Config {
    pub fn number(
        name: &str,
        default: i64,
        range: std::ops::RangeInclusive<i64>,
    ) -> anyhow::Result<i64> {
        let n = match std::env::var(name) {
            Err(std::env::VarError::NotPresent) => default,
            Ok(value) => value
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid {name}"))?,
            Err(_) => anyhow::bail!("invalid {name}"),
        };
        anyhow::ensure!(range.contains(&n), "invalid {name}");
        Ok(n)
    }

    pub fn load() -> anyhow::Result<Self> {
        let proxy = match (
            std::env::var("SEDA_CHAT_ORIGIN"),
            std::env::var("SEDA_CHAT_PROXY_KEY"),
        ) {
            (Err(std::env::VarError::NotPresent), Err(std::env::VarError::NotPresent)) => None,
            (Ok(origin), Ok(secret)) => {
                let uri = origin.parse::<http::Uri>()?;
                anyhow::ensure!(
                    uri.scheme_str() == Some("https")
                        && !origin.contains('@')
                        && uri
                            .authority()
                            .is_some_and(|authority| origin == format!("https://{authority}")),
                    "invalid public origin"
                );
                anyhow::ensure!(
                    secret.len() == 64 && secret.bytes().all(|b| b.is_ascii_hexdigit()),
                    "invalid proxy key"
                );
                Some(Proxy { origin, secret })
            }
            _ => anyhow::bail!("configure both origin and proxy key"),
        };
        let root = std::env::var_os("SEDA_CHAT_FILES").map(PathBuf::from);
        if let Some(dir) = &root {
            anyhow::ensure!(
                dir.is_absolute() && dir.is_dir(),
                "expected absolute private directory"
            );
            let assets = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("assets")
                .canonicalize()?;
            anyhow::ensure!(
                !dir.canonicalize()?.starts_with(assets),
                "private files cannot use public assets"
            );
        }
        Ok(Self { proxy, root })
    }
}

route!(LIVE, GET, "/health/live", {});
route!(READY, GET, "/health/ready", {});
route!(SIGN_IN, POST, "/rooms/session", {});

fn principal(headers: &http::HeaderMap) -> Option<i64> {
    let mut values = headers.get_all("x-chat-principal").iter();
    let first = values.next()?;
    if values.next().is_some() {
        return None;
    }
    match first.as_bytes() {
        b"Alice" => Some(1),
        b"Bob" => Some(2),
        b"Eve" => Some(3),
        _ => None,
    }
}

pub fn register(
    builder: &mut AppBuilder,
    rooms: &Rooms,
    proxy: Option<Proxy>,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    builder.scope(Prefix::new("/health")?, |req, next| async move {
        let mut response = next.run(req).await;
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
        response
    });
    builder.writer_route(&LIVE, |req, _, writer| async move {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Probe {
            version: Option<u8>,
        }
        let query: Probe = seda::input::query(req.uri())?;
        if query.version.unwrap_or(1) != 1 {
            return Err(seda::WriteError::Public(StatusCode::BAD_REQUEST));
        }
        writer
            .json(StatusCode::OK, serde_json::json!({"live":true}))
            .await
    });
    let pool = rooms.repository.pool.clone();
    let stopping = shutdown.clone();
    builder.writer_route(&READY, move |_, _, writer| {
        let pool = pool.clone();
        let stopping = stopping.clone();
        async move {
            let ready = matches!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    sqlx::query("SELECT 1 FROM rooms LIMIT 1").execute(&pool)
                )
                .await,
                Ok(Ok(_))
            ) && !*stopping.borrow();
            writer
                .json(
                    if ready {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    },
                    serde_json::json!({"ready":ready}),
                )
                .await
        }
    });
    if proxy.is_some() {
        let sessions = rooms.sessions.clone();
        builder.route(&SIGN_IN, move |req, _| {
            let user = principal(req.headers());
            let response = if let Some(human) = user {
                Response::builder()
                    .status(303)
                    .header(header::LOCATION, "/rooms")
                    .header(
                        header::SET_COOKIE,
                        format!("{}; Secure", sessions.login(req.headers(), human)),
                    )
            } else {
                Response::builder().status(403)
            };
            async move {
                response
                    .body(http_body_util::Empty::<hyper::body::Bytes>::new())
                    .expect("session response")
            }
        });
    }
    let sessions = rooms.sessions.clone();
    builder.scope(Prefix::new("/rooms")?, move |req, next| {
        let headers = req.headers();
        let unique = |name: &'static str, expected: &str| {
            headers.get_all(name).iter().count() == 1
                && headers.get(name).is_some_and(|v| v == expected)
        };
        let forbidden = proxy.as_ref().is_some_and(|p| {
            !unique("x-chat-key", &p.secret)
                || principal(headers).is_none()
                || (req.uri().path() != "/rooms/session"
                    && sessions
                        .require(headers)
                        .is_ok_and(|s| Some(s.human) != principal(headers)))
                || (req.method() == http::Method::POST && !unique("origin", &p.origin))
        });
        let draining = *shutdown.borrow();
        async move {
            if forbidden || draining {
                let mut res = Response::default();
                *res.status_mut() = if forbidden {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                res.headers_mut().insert(
                    header::CACHE_CONTROL,
                    http::HeaderValue::from_static("no-store"),
                );
                return res;
            }
            next.run(req).await
        }
    });
    Ok(())
}

pub async fn terminate() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! { _=term.recv()=>Ok(()),r=tokio::signal::ctrl_c()=>r }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
