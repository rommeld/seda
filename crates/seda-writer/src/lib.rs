//! Experimental handler contract: `async fn handler(Request<B>, Params, Writer) -> Result<(), WriteError>`.
//! `Params` is the route's generated parameter type. See `tests/writer.rs` in Seda.
//!
//! Moving the writer does not commit a reply. A successful `.await` freezes the
//! status and headers and confirms handoff, not delivery to a client. The
//! coordinator can receive a response while the handler still runs. It reports
//! a rejected write separately from a missing response.
//!
//! Persist important jobs before acknowledging them. The caller supervises the
//! handler and sets the deadline for follow-up work.

use std::{
    future::poll_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
    time::Instant,
};

use http::{HeaderValue, Response, StatusCode, header::CONTENT_TYPE};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

mod html;
mod limits;
pub use html::Html;
pub use limits::{LiveLimits, LiveStats};

const MAX_REPLY: usize = 1024 * 1024;
const MAX_FRAME: usize = 8 * 1024;
const QUEUE_FRAMES: usize = 4;
const QUEUE_BYTES: usize = 16 * 1024;

#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone, Copy)]
pub enum WriteError {
    #[error("live send deadline expired")]
    SlowSend,
    #[error("response path closed")]
    Closed,
    #[error("reply or event exceeds the size limit")]
    TooLarge,
    #[error("expected a single line of SSE text")]
    InvalidLine,
    #[error("a short response cannot start a live stream")]
    NotLive,
    #[error("live capacity exhausted")]
    Busy,
    #[error("stream ended without a finish marker")]
    Incomplete,
    #[error("handler rejected the request: {0}")]
    Public(StatusCode),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HandoffError {
    #[error("handler did not send a response")]
    Missing,
    #[error(transparent)]
    Failed(#[from] WriteError),
}

#[derive(Debug)]
pub enum Body {
    Full(String),
    Events(Events),
}

type Handoff = Result<Response<Body>, WriteError>;

pub struct Coordinator(oneshot::Receiver<Handoff>);
pub struct Writer {
    response: oneshot::Sender<Handoff>,
    receipt: Option<Receipt>,
    live: Option<LiveLimits>,
}

#[derive(Clone, Default)]
pub struct ResponseSeal(Arc<Mutex<bool>>);

impl ResponseSeal {
    /// Reject new writes without discarding a response already handed off.
    pub fn close(&self) {
        *self.0.lock().expect("response seal poisoned") = true;
    }
}

struct Receipt {
    send: oneshot::Sender<Result<Commit, WriteError>>,
    seal: ResponseSeal,
}

pub enum Commit {
    Full(StatusCode),
    Live(oneshot::Receiver<()>),
}

pub fn exchange() -> (Coordinator, Writer) {
    let (head, mut writer) = short_exchange();
    writer.live = Some(LiveLimits::default());
    (head, writer)
}

pub fn short_exchange() -> (Coordinator, Writer) {
    let (tx, rx) = oneshot::channel();
    (
        Coordinator(rx),
        Writer {
            response: tx,
            receipt: None,
            live: None,
        },
    )
}

/// Notify the supervisor at handoff, even if the client drops the response
/// before the coordinator next runs.
pub fn supervised(
    live: Option<LiveLimits>,
) -> (
    Coordinator,
    Writer,
    ResponseSeal,
    oneshot::Receiver<Result<Commit, WriteError>>,
) {
    let (response, head) = oneshot::channel();
    let (send, rx) = oneshot::channel();
    let seal = ResponseSeal::default();
    (
        Coordinator(head),
        Writer {
            response,
            receipt: Some(Receipt {
                send,
                seal: seal.clone(),
            }),
            live,
        },
        seal,
        rx,
    )
}

impl Coordinator {
    pub fn try_receive(&mut self) -> Result<Response<Body>, HandoffError> {
        self.0
            .try_recv()
            .map_err(|_| HandoffError::Missing)?
            .map_err(Into::into)
    }

    pub async fn receive(mut self) -> Result<Response<Body>, HandoffError> {
        self.wait().await
    }

    pub async fn wait(&mut self) -> Result<Response<Body>, HandoffError> {
        (&mut self.0)
            .await
            .map_err(|_| HandoffError::Missing)?
            .map_err(Into::into)
    }

    pub fn close(&mut self) {
        self.0.close();
    }
}

impl Writer {
    /// Hand off a complete HTML page of at most 1 MiB.
    pub async fn html(self, html: Html) -> Result<(), WriteError> {
        self.html_status(StatusCode::OK, html).await
    }

    pub async fn html_status(self, status: StatusCode, html: Html) -> Result<(), WriteError> {
        self.reply(status, "text/html; charset=utf-8", html.into_string())
    }

    /// Serialize before handing off headers. Do not expose serializer diagnostics.
    pub async fn json(
        self,
        status: StatusCode,
        value: impl serde::Serialize,
    ) -> Result<(), WriteError> {
        match serde_json::to_string(&value) {
            Ok(text) => self.reply(status, "application/json", text),
            Err(_) => Err(self.reject(WriteError::Public(StatusCode::INTERNAL_SERVER_ERROR))),
        }
    }

    /// Hand off a complete plain-text reply of at most 1 MiB.
    pub async fn text(self, status: StatusCode, text: String) -> Result<(), WriteError> {
        self.reply(status, "text/plain; charset=utf-8", text)
    }

    pub async fn see_other(self, location: HeaderValue) -> Result<(), WriteError> {
        let mut response = Response::new(Body::Full(String::new()));
        *response.status_mut() = StatusCode::SEE_OTHER;
        response
            .headers_mut()
            .insert(http::header::LOCATION, location);
        self.handoff(Ok(response), Ok(Commit::Full(StatusCode::SEE_OTHER)))
    }

    pub async fn sse(self, event: String) -> Result<(), WriteError> {
        if let Err(error) = check_event(&event) {
            return Err(self.reject(error));
        }
        self.reply(StatusCode::OK, "text/event-stream", event)
    }

    fn reply(
        self,
        status: StatusCode,
        content_type: &'static str,
        text: String,
    ) -> Result<(), WriteError> {
        if text.len() > MAX_REPLY {
            return Err(self.reject(WriteError::TooLarge));
        }
        self.commit(status, content_type, Body::Full(text), Commit::Full(status))
    }

    /// Hand off the receiver before sending any events. Finish with [`Stream::finish`].
    pub async fn start_sse(self) -> Result<Stream, WriteError> {
        let Some(limits) = self.live.clone() else {
            return Err(self.reject(WriteError::NotLive));
        };
        let Some(body) = limits.body() else {
            return Err(self.reject(WriteError::Busy));
        };
        let (tx, rx) = mpsc::channel(QUEUE_FRAMES);
        let discarded = Arc::new(AtomicBool::new(false));
        let (finish, finished) = oneshot::channel();
        let started = Instant::now();
        self.commit(
            StatusCode::OK,
            "text/event-stream",
            Body::Events(Events(Some(Queue {
                discarded: discarded.clone(),
                started,
                outcome: "disconnect",
                rx,
                body: Some(body),
            }))),
            Commit::Live(finished),
        )?;
        Ok(Stream {
            discarded,
            first: Some(started),
            tx: Some(tx),
            finish,
            bytes: Arc::new(Semaphore::new(QUEUE_BYTES)),
            limits,
        })
    }

    fn commit(
        self,
        status: StatusCode,
        content_type: &'static str,
        body: Body,
        commit: Commit,
    ) -> Result<(), WriteError> {
        let mut response = Response::new(body);
        *response.status_mut() = status;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        self.handoff(Ok(response), Ok(commit))
    }

    fn reject(self, error: WriteError) -> WriteError {
        self.handoff(Err(error), Err(error))
            .expect_err("rejection cannot commit")
    }

    fn handoff(
        self,
        response: Handoff,
        commit: Result<Commit, WriteError>,
    ) -> Result<(), WriteError> {
        if let Some(receipt) = self.receipt {
            let sealed = receipt.seal.0.lock().expect("response seal poisoned");
            if *sealed {
                return Err(WriteError::Closed);
            }
            let result = self
                .response
                .send(response)
                .map_err(|_| WriteError::Closed)
                .and(commit);
            let status = result.as_ref().map(|_| ()).map_err(|error| *error);
            let _ = receipt.send.send(result);
            status
        } else {
            let result = commit.map(|_| ());
            let sent = self.response.send(response);
            result.and_then(|()| sent.map_err(|_| WriteError::Closed))
        }
    }
}

#[derive(Debug)]
enum Frame {
    Data(String, limits::Charge),
    Finish,
}

/// Each queue holds at most four frames and 16 KiB, including SSE framing.
pub struct Stream {
    discarded: Arc<AtomicBool>,
    first: Option<Instant>,
    tx: Option<mpsc::Sender<Frame>>,
    finish: oneshot::Sender<()>,
    bytes: Arc<Semaphore>,
    limits: LiveLimits,
}

struct Attempt(bool);
impl Drop for Attempt {
    fn drop(&mut self) {
        if !self.0 {
            tracing::info!(target:"seda.metrics",metric="seda.writer.failed_sends",count=1_u64);
        }
    }
}

struct Wait(&'static str, Instant);
impl Drop for Wait {
    fn drop(&mut self) {
        tracing::info!(target:"seda.metrics",metric="seda.writer.wait.duration",kind=self.0,value=self.1.elapsed().as_secs_f64());
    }
}

impl Stream {
    pub fn discard_pending(&mut self) -> bool {
        if self
            .tx
            .as_ref()
            .is_some_and(|tx| tx.capacity() == tx.max_capacity())
        {
            return false;
        }
        self.discarded.store(true, Ordering::Release);
        self.tx.take();
        true
    }

    fn queued(&mut self, attempt: &mut Attempt, kind: &'static str) {
        attempt.0 = true;
        tracing::info!(target:"seda.metrics",metric="seda.writer.events",kind,count=1_u64);
        if kind == "data"
            && let Some(start) = self.first.take()
        {
            tracing::info!(target:"seda.metrics",metric="seda.writer.first.duration",value=start.elapsed().as_secs_f64());
        }
    }
    pub async fn comment(&mut self, text: &str) -> Result<(), WriteError> {
        self.line(": ", text).await
    }

    pub async fn event(&mut self, data: &str) -> Result<(), WriteError> {
        self.line("data: ", data).await
    }

    pub async fn encoded_event(&mut self, event: &str) -> Result<(), WriteError> {
        let mut attempt = Attempt(false);
        if event.len() > LiveLimits::PATCH_BYTES {
            return Err(WriteError::TooLarge);
        }
        check_event(event)?;
        self.send(event).await?;
        let kind = if event.starts_with(':')
            && event
                .lines()
                .filter(|s| !s.is_empty())
                .all(|s| s.starts_with(':'))
        {
            "heartbeat"
        } else {
            "data"
        };
        self.queued(&mut attempt, kind);
        Ok(())
    }

    async fn line(&mut self, prefix: &str, text: &str) -> Result<(), WriteError> {
        let mut attempt = Attempt(false);
        if text.len() > MAX_FRAME - prefix.len() - 2 {
            return Err(WriteError::TooLarge);
        }
        if text.contains(['\r', '\n']) {
            return Err(WriteError::InvalidLine);
        }
        self.send(&format!("{prefix}{text}\n\n")).await?;
        self.queued(
            &mut attempt,
            if prefix == ": " { "heartbeat" } else { "data" },
        );
        Ok(())
    }

    async fn send(&mut self, mut rest: &str) -> Result<(), WriteError> {
        let tx = self.tx.take().ok_or(WriteError::Closed)?;
        tokio::time::timeout(LiveLimits::SEND_TIMEOUT, async {
            while !rest.is_empty() {
                let end = rest.floor_char_boundary(MAX_FRAME);
                self.frame(&tx, &rest[..end]).await?;
                rest = &rest[end..];
            }
            Ok::<_, WriteError>(())
        })
        .await
        .map_err(|e| self.limits.slow_send(e))??;
        self.tx = Some(tx);
        Ok(())
    }

    async fn frame(&self, tx: &mpsc::Sender<Frame>, frame: &str) -> Result<(), WriteError> {
        let slot = match tx.try_reserve() {
            Ok(slot) => slot,
            Err(_) => {
                let _wait = Wait("frame", Instant::now());
                tx.reserve().await.map_err(|_| WriteError::Closed)?
            }
        };
        let n = frame.len() as u32;
        let permit = match self.bytes.clone().try_acquire_many_owned(n) {
            Ok(permit) => permit,
            Err(_) => {
                let _wait = Wait("bytes", Instant::now());
                self.bytes
                    .clone()
                    .acquire_many_owned(n)
                    .await
                    .map_err(|_| WriteError::Closed)?
            }
        };
        if tx.is_closed() {
            return Err(WriteError::Closed);
        }
        let charge = self.limits.charge(permit);
        slot.send(Frame::Data(frame.to_owned(), charge));
        Ok(())
    }

    /// Only this marker ends the body successfully. Dropping the sender is an error.
    pub async fn finish(self) -> Result<(), WriteError> {
        let tx = self.tx.ok_or(WriteError::Closed)?;
        tokio::time::timeout(LiveLimits::SEND_TIMEOUT, tx.send(Frame::Finish))
            .await
            .map_err(|e| self.limits.slow_send(e))?
            .map_err(|_| WriteError::Closed)?;
        let _ = self.finish.send(());
        Ok(())
    }
}

fn check_event(event: &str) -> Result<(), WriteError> {
    if event.len() > MAX_REPLY {
        return Err(WriteError::TooLarge);
    }
    let Some(body) = event.strip_suffix("\n\n") else {
        return Err(WriteError::InvalidLine);
    };
    if body.is_empty() || body.contains('\r') || body.split('\n').any(str::is_empty) {
        return Err(WriteError::InvalidLine);
    }
    Ok(())
}

#[derive(Debug)]
pub struct Events(Option<Queue>);

#[derive(Debug)]
struct Queue {
    discarded: Arc<AtomicBool>,
    started: Instant,
    outcome: &'static str,
    rx: mpsc::Receiver<Frame>,
    body: Option<OwnedSemaphorePermit>,
}

impl Drop for Queue {
    fn drop(&mut self) {
        tracing::info!(target:"seda.metrics",metric="seda.writer.stream.duration",kind=self.outcome,value=self.started.elapsed().as_secs_f64());
    }
}

#[derive(Debug, thiserror::Error)]
#[error("producer stopped without finishing the stream")]
pub struct IncompleteStream;

impl Events {
    pub fn take_body_permit(&mut self) -> Option<OwnedSemaphorePermit> {
        self.0.as_mut()?.body.take()
    }

    pub async fn next(&mut self) -> Result<Option<String>, IncompleteStream> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<String>, IncompleteStream>> {
        let Some(queue) = &mut self.0 else {
            return Poll::Ready(Ok(None));
        };
        let frame = ready!(queue.rx.poll_recv(cx));
        Poll::Ready(self.decode(frame))
    }

    /// Stop accepting new frames and drain without waiting for the producer.
    pub fn drain_next(&mut self) -> Result<Option<String>, IncompleteStream> {
        let Some(queue) = &mut self.0 else {
            return Ok(None);
        };
        queue.rx.close();
        let frame = queue.rx.try_recv().ok();
        self.decode(frame)
    }

    fn decode(&mut self, frame: Option<Frame>) -> Result<Option<String>, IncompleteStream> {
        if self
            .0
            .as_ref()
            .is_some_and(|q| q.discarded.load(Ordering::Acquire))
        {
            self.0.take();
            return Err(IncompleteStream);
        }
        if let Some(Frame::Data(bytes, _charge)) = frame {
            return Ok(Some(bytes));
        }
        if let Some(mut queue) = self.0.take() {
            queue.outcome = if frame.is_some() { "finished" } else { "error" };
        }
        frame.map(|_| None).ok_or(IncompleteStream)
    }
}
