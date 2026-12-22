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

use http::{HeaderValue, Response, StatusCode, header::CONTENT_TYPE};
use tokio::sync::{mpsc, oneshot};

const MAX_REPLY: usize = 1024 * 1024;
const MAX_FRAME: usize = 8 * 1024;
const QUEUE_FRAMES: usize = 4;

#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone, Copy)]
pub enum WriteError {
    #[error("response path closed")]
    Closed,
    #[error("reply or event exceeds the size limit")]
    TooLarge,
    #[error("expected a single line of SSE text")]
    InvalidLine,
    #[error("a short response cannot start a live stream")]
    NotLive,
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
    short: Option<oneshot::Sender<Result<(), WriteError>>>,
}

pub fn exchange() -> (Coordinator, Writer) {
    let (tx, rx) = oneshot::channel();
    (
        Coordinator(rx),
        Writer {
            response: tx,
            short: None,
        },
    )
}

/// Notify the supervisor at handoff, even if the client drops the response
/// before the coordinator next runs.
pub fn short_exchange() -> (
    Coordinator,
    Writer,
    oneshot::Receiver<Result<(), WriteError>>,
) {
    let (head, mut writer) = exchange();
    let (tx, rx) = oneshot::channel();
    writer.short = Some(tx);
    (head, writer, rx)
}

impl Coordinator {
    pub async fn receive(self) -> Result<Response<Body>, HandoffError> {
        self.0
            .await
            .map_err(|_| HandoffError::Missing)?
            .map_err(Into::into)
    }
}

impl Writer {
    /// Hand off a complete HTML page of at most 1 MiB.
    pub async fn html(self, html: String) -> Result<(), WriteError> {
        self.reply(StatusCode::OK, "text/html; charset=utf-8", html)
    }

    /// Hand off a complete plain-text reply of at most 1 MiB.
    pub async fn text(self, status: StatusCode, text: String) -> Result<(), WriteError> {
        self.reply(status, "text/plain; charset=utf-8", text)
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
        self.commit(status, content_type, Body::Full(text))
    }

    /// Hand off the receiver before sending any events. Finish with [`Stream::finish`].
    pub async fn start_sse(self) -> Result<Stream, WriteError> {
        if self.short.is_some() {
            return Err(self.reject(WriteError::NotLive));
        }
        let (tx, rx) = mpsc::channel(QUEUE_FRAMES);
        self.commit(
            StatusCode::OK,
            "text/event-stream",
            Body::Events(Events(Some(rx))),
        )?;
        Ok(Stream(tx))
    }

    fn commit(
        self,
        status: StatusCode,
        content_type: &'static str,
        body: Body,
    ) -> Result<(), WriteError> {
        let mut response = Response::new(body);
        *response.status_mut() = status;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        let result = self
            .response
            .send(Ok(response))
            .map_err(|_| WriteError::Closed);
        if let Some(short) = self.short {
            let _ = short.send(result);
        }
        result
    }

    fn reject(self, error: WriteError) -> WriteError {
        let _ = self.response.send(Err(error));
        if let Some(short) = self.short {
            let _ = short.send(Err(error));
        }
        error
    }
}

#[derive(Debug)]
enum Frame {
    Data(String),
    Finish,
}

/// One producer. At most four complete frames (32 KiB) can wait in the queue.
pub struct Stream(mpsc::Sender<Frame>);

impl Stream {
    pub async fn comment(&mut self, text: &str) -> Result<(), WriteError> {
        self.line(": ", text).await
    }

    pub async fn event(&mut self, data: &str) -> Result<(), WriteError> {
        self.line("data: ", data).await
    }

    async fn line(&mut self, prefix: &str, text: &str) -> Result<(), WriteError> {
        if text.len() > MAX_FRAME - prefix.len() - 2 {
            return Err(WriteError::TooLarge);
        }
        if text.contains(['\r', '\n']) {
            return Err(WriteError::InvalidLine);
        }
        let slot = self.0.reserve().await.map_err(|_| WriteError::Closed)?;
        slot.send(Frame::Data(format!("{prefix}{text}\n\n")));
        Ok(())
    }

    /// Only this marker ends the body successfully. Dropping the sender is an error.
    pub async fn finish(self) -> Result<(), WriteError> {
        self.0
            .send(Frame::Finish)
            .await
            .map_err(|_| WriteError::Closed)
    }
}

#[derive(Debug)]
pub struct Events(Option<mpsc::Receiver<Frame>>);

#[derive(Debug, thiserror::Error)]
#[error("producer stopped without finishing the stream")]
pub struct IncompleteStream;

impl Events {
    pub async fn next(&mut self) -> Result<Option<String>, IncompleteStream> {
        let Some(rx) = &mut self.0 else {
            return Ok(None);
        };
        match rx.recv().await {
            Some(Frame::Data(bytes)) => Ok(Some(bytes)),
            Some(Frame::Finish) => {
                self.0 = None;
                Ok(None)
            }
            None => Err(IncompleteStream),
        }
    }
}
