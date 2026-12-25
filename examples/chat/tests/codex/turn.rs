---
[package]
edition = "2024"

[dependencies]
cupel-core = { path = "../../../../../cupel/crates/cupel-core" }
cupel-coding-agent = { path = "../../../../../cupel/crates/cupel-coding-agent" }
futures-util = "0.3"
http-body-util = "0.1"
hyper = { version = "1", features = ["http1", "server"] }
hyper-util = { version = "0.1", features = ["tokio"] }
reqwest = "0.13"
serde_json = "1"
tokio = { version = "1", features = ["macros", "net", "rt", "time"] }
---
use cupel_coding_agent::{auth, resources};
use cupel_core::{
    catalog,
    provider::Provider,
    providers::openai_codex_responses::OpenAiCodexResponsesProvider,
    types::{
        AssistantMessageEvent as Event, Context, Message, StopReason, StreamOptions,
        UserContentBody, UserMessage, now_ms,
    },
};
use futures_util::StreamExt;
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{env, time::Duration};
use tokio::{net::TcpListener, time::timeout};

const MODEL: &str = "codex/gpt-6.1-sol";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), &'static str> {
    if env::var_os("CI").is_some()
        || env::var_os("GITHUB_ACTIONS").is_some()
        || env::var("SEDA_CODEX_SMOKE").as_deref() != Ok("1")
    {
        return Err("local opt-in only");
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_| "bind failed")?;
    println!(
        "{} {MODEL}",
        listener.local_addr().map_err(|_| "address unavailable")?
    );
    let (socket, _) = timeout(Duration::from_secs(30), listener.accept())
        .await
        .map_err(|_| "no turn")?
        .map_err(|_| "accept failed")?;
    drop(listener);
    let connection = http1::Builder::new()
        .keep_alive(false)
        .serve_connection(TokioIo::new(socket), service_fn(turn));
    timeout(Duration::from_secs(90), connection)
        .await
        .map_err(|_| "turn timed out")?
        .map_err(|_| "turn failed")
}

async fn turn(
    req: Request<Incoming>,
) -> Result<Response<impl hyper::body::Body<Data = Bytes, Error = &'static str>>, &'static str> {
    if req.method() != "POST" || req.uri() != "/api/chat" || req.headers().contains_key("cookie") {
        return Err("unexpected request");
    }
    let body = Limited::new(req.into_body(), 4096)
        .collect()
        .await
        .map_err(|_| "invalid body")?;
    let request: Value = serde_json::from_slice(&body.to_bytes()).map_err(|_| "invalid JSON")?;
    let instructions = match request["messages"][0]["content"].as_str() {
        Some(text @ ("Plan the next steps briefly." | "Review the risks briefly.")) => text,
        _ => return Err("unexpected profile"),
    };
    let history = [
        "System: Welcome to room 42!",
        "Alice: Name a planet in one short sentence.",
    ];
    if request["model"] != MODEL
        || request["stream"] != true
        || request["messages"]
            != json!([
                {"role":"system", "content":instructions},
                {"role":"user", "content":history[0]},
                {"role":"user", "content":history[1]}
            ])
    {
        return Err("not the synthetic turn");
    }
    let model = catalog::builtin_models()
        .into_iter()
        .find(|m| {
            m.id == MODEL
                && m.provider.as_str() == "openai-codex"
                && m.base_url == "https://chatgpt.com/backend-api"
        })
        .ok_or("missing model")?;
    let wire_model = model
        .compat
        .as_ref()
        .and_then(|c| c["requestModel"].as_str())
        .unwrap_or(MODEL);
    println!("request_model={wire_model}");
    let token = auth::openai_codex_access_token(
        resources::config_home().as_deref(),
        &reqwest::Client::new(),
    )
    .await
    .ok_or("login required")?;
    let context = Context {
        system_prompt: Some(instructions.into()),
        messages: history
            .into_iter()
            .map(|line| {
                Message::User(UserMessage {
                    content: UserContentBody::Text(line.into()),
                    timestamp: now_ms(),
                })
            })
            .collect(),
        tools: None,
    };
    let options = StreamOptions {
        api_key: Some(token),
        max_retries: Some(0),
        timeout_ms: Some(85_000),
        ..Default::default()
    };
    let events = OpenAiCodexResponsesProvider::new().stream(&model, context, options);
    let frames = events.filter_map(|event| async move {
        let record = match event {
            Event::TextDelta { delta, .. } => json!({"message":{"content":delta},"done":false}),
            Event::Done {
                reason: StopReason::Stop,
                message,
            } => {
                println!(
                    "response_model={}",
                    message.response_model.as_deref().unwrap_or("unavailable")
                );
                json!({"done":true,"done_reason":"stop"})
            }
            Event::Done { .. } | Event::Error { .. } => json!({"error":"provider failed"}),
            _ => return None,
        };
        Some(Ok(Frame::data(Bytes::from(format!("{record}\n")))))
    });
    Ok(Response::new(StreamBody::new(frames)))
}
