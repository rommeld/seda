use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::{Notify, mpsc};

pub const OUTPUT: usize = 16384;
const RECORD: usize = 65536;
#[cfg(test)]
mod tests;
#[derive(Clone, Default)]
pub struct Prompt {
    pub identity: (i64, i64, i64),
    pub version: i64,
    pub model: String,
    pub instructions: String,
    pub history: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Denied,
    Configuration,
    Limit,
    Length,
    Malformed,
    Eof,
    Remote,
    Http,
    Unavailable,
    Timeout,
    Interrupted,
    Empty,
}

impl Failure {
    pub fn category(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::Configuration => "configuration",
            Self::Limit => "limit",
            Self::Length => "length",
            Self::Malformed => "malformed",
            Self::Eof => "eof",
            Self::Remote => "remote",
            Self::Http => "http",
            Self::Unavailable => "unavailable",
            Self::Timeout => "timeout",
            Self::Interrupted => "interrupted",
            Self::Empty => "empty",
        }
    }
}

#[derive(Default)]
pub struct Fake {
    #[cfg(any(test, feature = "browser-tests"))]
    pub controls: std::sync::Mutex<std::collections::HashMap<Identity, Arc<Control>>>,
    pub calls: AtomicUsize,
    pub started: Notify,
    pub first: Notify,
    #[cfg(feature = "browser-tests")]
    pub persisted: Notify,
    pub finish: Notify,
    pub gated: bool,
    pub failure: Option<Failure>,
    #[cfg(test)]
    pub overflow_once: std::sync::atomic::AtomicBool,
}

#[cfg(any(test, feature = "browser-tests"))]
type Identity = (i64, i64, i64);
#[cfg(any(test, feature = "browser-tests"))]
#[derive(Default)]
pub struct Control {
    pub inputs: std::sync::Mutex<Vec<Prompt>>,
    pub entered: Notify,
    pub first: Notify,
    pub finish: Notify,
    pub error: std::sync::Mutex<Option<Failure>>,
}
#[cfg(any(test, feature = "browser-tests"))]
impl Fake {
    pub fn control(&self, id: Identity) -> Arc<Control> {
        self.controls
            .lock()
            .expect("controls")
            .entry(id)
            .or_default()
            .clone()
    }
}
#[derive(Clone)]
pub enum Provider {
    Fake(Arc<Fake>),
    Ollama(reqwest::Client, SocketAddr),
}

pub type Result<T> = std::result::Result<T, Failure>;
type Sender = mpsc::Sender<String>;

impl Provider {
    pub fn configured() -> anyhow::Result<Self> {
        match std::env::var("SEDA_CHAT_PROVIDER").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("fake") => Ok(Self::Fake(Default::default())),
            #[cfg(feature = "browser-tests")]
            Ok("gated") if cfg!(debug_assertions) => Ok(Self::Fake(Arc::new(Fake {
                gated: true,
                ..Default::default()
            }))),
            Ok("ollama") => {
                let address: SocketAddr = std::env::var("SEDA_OLLAMA_ADDR")
                    .unwrap_or_else(|_| "127.0.0.1:11434".into())
                    .parse()?;
                anyhow::ensure!(address.ip().is_loopback(), "local Ollama required");
                Ok(Self::Ollama(
                    reqwest::Client::builder()
                        .no_proxy()
                        .redirect(reqwest::redirect::Policy::none())
                        .retry(reqwest::retry::never())
                        .build()?,
                    address,
                ))
            }
            _ => anyhow::bail!("invalid chat provider"),
        }
    }

    pub async fn stream(&self, prompt: Prompt, out: Sender) -> Result<()> {
        if prompt.identity.2 < 1 || prompt.version < 1 || prompt.model.is_empty() {
            return Err(Failure::Configuration);
        }
        match self {
            Self::Fake(fake) => {
                fake.calls.fetch_add(1, Ordering::Relaxed);
                fake.started.notify_one();
                #[cfg(any(test, feature = "browser-tests"))]
                if let Some(control) = {
                    let map = fake.controls.lock().expect("controls");
                    map.get(&prompt.identity).cloned()
                } {
                    control.inputs.lock().expect("inputs").push(prompt);
                    control.entered.notify_one();
                    control.first.notified().await;
                    send(&out, "@Planner <b>partial</b>".into()).await?;
                    control.finish.notified().await;
                    if let Some(error) = *control.error.lock().expect("error") {
                        return Err(error);
                    }
                    return send(&out, "!".into()).await;
                }
                send(&out, String::new()).await?;
                if fake.gated {
                    fake.first.notified().await;
                }
                send(&out, "Hello, ".into()).await?;
                send(&out, "<b data-init='test'>世界</b>".into()).await?;
                if fake.gated {
                    fake.finish.notified().await;
                }
                if let Some(error) = fake.failure {
                    return Err(error);
                }
                #[cfg(test)]
                if fake.overflow_once.swap(false, Ordering::Relaxed) {
                    return send(&out, "x".repeat(OUTPUT)).await;
                }
                send(&out, "!".into()).await
            }
            Self::Ollama(client, address) => {
                let mut messages = vec![json!({"role":"system","content":prompt.instructions})];
                messages.extend(
                    prompt
                        .history
                        .into_iter()
                        .map(|text| json!({"role":"user","content":text})),
                );
                let mut response = client
                    .post(format!("http://{address}/api/chat"))
                    .json(&json!({
                        "model": prompt.model,
                        "messages": messages,
                        "stream": true,
                        "think": false,
                        "options": {"num_ctx":8192,"num_predict":1024}
                    }))
                    .send()
                    .await
                    .map_err(|_| Failure::Unavailable)?;
                if response.status() == 404 {
                    return Err(Failure::Unavailable);
                }
                if !response.status().is_success() {
                    return Err(Failure::Http);
                }
                let mut line = Vec::new();
                let mut remaining = 4 * 1024 * 1024;
                let mut visible = OUTPUT;
                while let Some(bytes) = response.chunk().await.map_err(|_| Failure::Eof)? {
                    if bytes.len() > remaining {
                        return Err(Failure::Limit);
                    }
                    remaining -= bytes.len();
                    for part in bytes.split_inclusive(|b| *b == b'\n') {
                        if line.len() + part.len() > RECORD {
                            return Err(Failure::Limit);
                        }
                        line.extend_from_slice(part);
                        if line.ends_with(b"\n") {
                            if record(&line, &out, &mut visible).await? {
                                return Ok(());
                            }
                            line.clear();
                        }
                    }
                }
                if !line.is_empty() && record(&line, &out, &mut visible).await? {
                    Ok(())
                } else {
                    Err(Failure::Eof)
                }
            }
        }
    }
}

async fn send(out: &Sender, text: String) -> Result<()> {
    out.send(text).await.map_err(|_| Failure::Interrupted)
}

async fn record(line: &[u8], out: &Sender, visible: &mut usize) -> Result<bool> {
    let data: Value = serde_json::from_slice(line).map_err(|_| Failure::Malformed)?;
    if data.get("error").is_some() {
        return Err(Failure::Remote);
    }
    let done = data["done"].as_bool().ok_or(Failure::Malformed)?;
    if let Some(text) = data["message"]["content"].as_str() {
        *visible = visible.checked_sub(text.len()).ok_or(Failure::Limit)?;
        if !text.is_empty() {
            send(out, text.to_owned()).await?;
        }
    } else if !done || data.get("message").is_some() {
        return Err(Failure::Malformed);
    }
    if !done {
        return Ok(false);
    }
    match data["done_reason"].as_str() {
        Some("stop") => Ok(true),
        Some("length") => Err(Failure::Length),
        _ => Err(Failure::Malformed),
    }
}
