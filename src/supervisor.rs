use std::{
    future::{pending, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll, ready},
    time::Duration,
};

use crate::writer::{
    Body, Commit, Events, HandoffError, IncompleteStream, LiveLimits, ResponseSeal, WriteError,
    Writer, short_exchange, supervised,
};
use http::{Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame};
use tokio::{sync::oneshot, task::JoinSet, time::timeout};

use crate::ResponseBody;
use tracing::Instrument;

const FOLLOW_UP: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerExit {
    Completed,
    MissingReply,
    Failed(WriteError),
    Panicked,
    Cancelled,
    TimedOut,
    Shutdown,
}

type Observer = Arc<dyn Fn(HandlerExit) + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct Supervisor {
    tasks: Arc<Mutex<Tasks>>,
    observer: Arc<OnceLock<Observer>>,
}

#[derive(Default)]
struct Tasks {
    running: JoinSet<()>,
    stopped: bool,
}

pub(crate) struct RequestScope {
    pub server: Option<Supervisor>,
    pub cancelled: Option<oneshot::Receiver<()>>,
}

tokio::task_local! {
    pub(crate) static SERVER: Supervisor;
}

impl Supervisor {
    pub fn observe(&self, observe: impl Fn(HandlerExit) + Send + Sync + 'static) {
        assert!(
            self.observer.set(Arc::new(observe)).is_ok(),
            "observer already set"
        );
    }

    pub(crate) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().expect("handler task set poisoned");
        if !tasks.stopped {
            while tasks.running.try_join_next().is_some() {}
            tasks.running.spawn(task.in_current_span());
        }
    }

    pub async fn shutdown(&self) {
        let mut tasks = {
            let mut tasks = self.tasks.lock().expect("handler task set poisoned");
            tasks.stopped = true;
            std::mem::take(&mut tasks.running)
        };
        tasks.shutdown().await;
    }

    pub async fn short<F>(
        self,
        scope: RequestScope,
        start: impl FnOnce(Writer) -> F + Send + 'static,
    ) -> Response<ResponseBody>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        if scope.cancelled.is_some() {
            return self.supervised(scope, None, start).await;
        }
        let mut report = Report {
            observer: self.observer.get().cloned(),
            done: None,
            seal: None,
            status: None,
            exit: HandlerExit::Cancelled,
        };
        let (mut head, writer) = short_exchange();
        let mut handler = Box::pin(guarded(async move { start(writer).await }));
        let (response, exit) = tokio::select! {
            biased;
            exit = &mut handler => {
                head.close();
                (head.try_receive(), Poll::Ready(exit))
            },
            response = head.wait() => {
                let exit = if matches!(response, Err(HandoffError::Missing)) {
                    Poll::Ready(handler.as_mut().await)
                } else {
                    Poll::Pending
                };
                (response, exit)
            },
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                report.exit = match (error, exit) {
                    (HandoffError::Failed(error), _) => HandlerExit::Failed(error),
                    (_, Poll::Ready(exit)) if exit != HandlerExit::Completed => exit,
                    _ => HandlerExit::MissingReply,
                };
                return failure(report.exit);
            }
        };
        report.status = Some(response.status());
        match exit {
            Poll::Ready(exit) => report.exit = exit,
            Poll::Pending => {
                report.exit = HandlerExit::Shutdown;
                let work = timeout(FOLLOW_UP, handler);
                scope.server.as_ref().unwrap_or(&self).spawn(async move {
                    report.exit = work.await.unwrap_or(HandlerExit::TimedOut);
                    drop(report);
                });
            }
        }
        response.map(|body| {
            let Body::Full(text) = body else {
                unreachable!("short writer cannot open streams")
            };
            text.map_err(Into::into).boxed_unsync()
        })
    }

    pub async fn supervised<F>(
        self,
        scope: RequestScope,
        live: Option<LiveLimits>,
        start: impl FnOnce(Writer) -> F + Send + 'static,
    ) -> Response<ResponseBody>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        let producer = if let Some(limits) = &live {
            let Some(producer) = limits.producer() else {
                return failure(HandlerExit::Failed(WriteError::Busy));
            };
            Some(producer)
        } else {
            None
        };
        let (mut head, writer, seal, committed) = supervised(live);
        let (guard, cancelled) = oneshot::channel();
        let (done, outcome) = oneshot::channel();
        let mut outcome = LiveOutcome::Pending(outcome);
        let report = Report {
            observer: self.observer.get().cloned(),
            done: Some(done),
            seal: Some(seal.clone()),
            status: None,
            exit: HandlerExit::Shutdown,
        };
        scope.server.as_ref().unwrap_or(&self).spawn(async move {
            let mut report = report;
            let handler = async move { start(writer).await };
            report.exit = supervise(
                handler,
                committed,
                seal,
                cancelled,
                scope.cancelled,
                &mut report.status,
            )
            .await;
            drop(producer);
        });

        let response = tokio::select! {
            biased;
            response = head.wait() => response,
            _ = poll_fn(|cx| outcome.poll(cx)) => {
                head.close();
                head.try_receive()
            }
        };
        match response {
            Ok(response) => response.map(|body| match body {
                Body::Full(text) => text.map_err(Into::into).boxed_unsync(),
                Body::Events(mut events) => LiveBody {
                    permit: events.take_body_permit(),
                    events,
                    outcome,
                    _guard: guard,
                }
                .map_err(Into::into)
                .boxed_unsync(),
            }),
            Err(HandoffError::Failed(error)) => failure(HandlerExit::Failed(error)),
            Err(HandoffError::Missing) => failure(poll_fn(|cx| outcome.poll(cx)).await),
        }
    }
}

fn failure(exit: HandlerExit) -> Response<ResponseBody> {
    let mut response = Response::default();
    match exit {
        HandlerExit::Failed(WriteError::Public(status))
            if status.is_client_error() || status.is_server_error() =>
        {
            *response.status_mut() = status;
            let text = status
                .canonical_reason()
                .unwrap_or("Request failed")
                .to_owned();
            *response.body_mut() = text.map_err(Into::into).boxed_unsync();
        }
        HandlerExit::Failed(WriteError::Busy) => {
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE
        }
        _ => *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR,
    }
    response
}

struct LiveBody {
    events: Events,
    outcome: LiveOutcome,
    _guard: oneshot::Sender<()>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

enum LiveOutcome {
    Pending(oneshot::Receiver<HandlerExit>),
    Exited(HandlerExit),
}

impl LiveOutcome {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<HandlerExit> {
        match self {
            Self::Exited(exit) => Poll::Ready(*exit),
            Self::Pending(outcome) => {
                let exit = ready!(Pin::new(outcome).poll(cx)).unwrap_or(HandlerExit::Shutdown);
                *self = Self::Exited(exit);
                Poll::Ready(exit)
            }
        }
    }
}

impl hyper::body::Body for LiveBody {
    type Data = Bytes;
    type Error = IncompleteStream;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, IncompleteStream>>> {
        if self.permit.is_none() {
            return Poll::Ready(None);
        }
        let outcome = self.outcome.poll(cx);
        let frame = if outcome.is_ready() {
            self.events.drain_next()
        } else {
            ready!(self.events.poll_next(cx))
        };
        if let Ok(Some(bytes)) = frame {
            return Poll::Ready(Some(Ok(Frame::data(bytes.into()))));
        }
        let outcome = ready!(outcome);
        self.permit = None;
        if frame.is_ok() && outcome == HandlerExit::Completed {
            Poll::Ready(None)
        } else {
            Poll::Ready(Some(Err(IncompleteStream)))
        }
    }
}

async fn guarded(handler: impl Future<Output = Result<(), WriteError>>) -> HandlerExit {
    tokio::pin!(handler);
    poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| handler.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(Ok(()))) => Poll::Ready(HandlerExit::Completed),
            Ok(Poll::Ready(Err(WriteError::Closed))) => Poll::Ready(HandlerExit::Cancelled),
            Ok(Poll::Ready(Err(error))) => Poll::Ready(HandlerExit::Failed(error)),
            Err(_) => Poll::Ready(HandlerExit::Panicked),
        },
    )
    .await
}

async fn supervise(
    handler: impl Future<Output = Result<(), WriteError>>,
    mut committed: oneshot::Receiver<Result<Commit, WriteError>>,
    seal: ResponseSeal,
    mut cancelled: oneshot::Receiver<()>,
    mut request_cancelled: Option<oneshot::Receiver<()>>,
    status: &mut Option<StatusCode>,
) -> HandlerExit {
    let guarded = guarded(handler);
    tokio::pin!(guarded);
    let (commit, exit) = tokio::select! {
        biased;
        handoff = &mut committed => match handoff {
            Ok(handoff) => (Some(handoff), None),
            Err(_) => {
                let exit = tokio::select! {
                    biased;
                    _ = before_handoff_cancelled(&mut cancelled, &mut request_cancelled) => HandlerExit::Cancelled,
                    exit = &mut guarded => exit,
                };
                (None, Some(exit))
            }
        },
        body_dropped = before_handoff_cancelled(&mut cancelled, &mut request_cancelled) => {
            seal.close();
            match committed.try_recv() {
                Ok(Ok(commit)) if !body_dropped || matches!(commit, Commit::Full(_)) => (Some(Ok(commit)), None),
                _ => return HandlerExit::Cancelled,
            }
        },
        exit = &mut guarded => {
            seal.close();
            (committed.try_recv().ok(), Some(exit))
        },
    };
    match commit {
        None => exit
            .filter(|e| *e != HandlerExit::Completed)
            .unwrap_or(HandlerExit::MissingReply),
        Some(Err(WriteError::Closed)) => HandlerExit::Cancelled,
        Some(Err(error)) => HandlerExit::Failed(error),
        Some(Ok(Commit::Full(code))) => {
            *status = Some(code);
            if let Some(exit) = exit {
                return exit;
            }
            timeout(FOLLOW_UP, guarded)
                .await
                .unwrap_or(HandlerExit::TimedOut)
        }
        Some(Ok(Commit::Live(mut finished))) => {
            *status = Some(StatusCode::OK);
            let exit = match exit {
                Some(exit) => exit,
                None => tokio::select! {
                    biased;
                    _ = &mut cancelled => return HandlerExit::Cancelled,
                    exit = &mut guarded => exit,
                    finish = &mut finished => {
                        if finish.is_err() { return HandlerExit::Failed(WriteError::Incomplete); }
                        return tokio::select! {
                            _ = cancelled => HandlerExit::Cancelled,
                            result = timeout(FOLLOW_UP, guarded) => result.unwrap_or(HandlerExit::TimedOut),
                        };
                    }
                },
            };
            if exit == HandlerExit::Completed && finished.try_recv().is_err() {
                HandlerExit::Failed(WriteError::Incomplete)
            } else {
                exit
            }
        }
    }
}

async fn before_handoff_cancelled(
    cancelled: &mut oneshot::Receiver<()>,
    request: &mut Option<oneshot::Receiver<()>>,
) -> bool {
    tokio::select! {
        biased;
        _ = cancelled => true,
        _ = async {
            match request {
                Some(request) => { let _ = request.await; }
                None => pending().await,
            }
        } => false,
    }
}

struct Report {
    observer: Option<Observer>,
    done: Option<oneshot::Sender<HandlerExit>>,
    seal: Option<ResponseSeal>,
    status: Option<StatusCode>,
    exit: HandlerExit,
}

impl Drop for Report {
    fn drop(&mut self) {
        if let Some(seal) = &self.seal {
            seal.close();
        }
        let exit = if std::thread::panicking() {
            HandlerExit::Panicked
        } else {
            self.exit
        };
        if let Some(done) = self.done.take() {
            let _ = done.send(exit);
        }
        let kind = match exit {
            HandlerExit::Completed => "completed",
            HandlerExit::Cancelled => "cancelled",
            HandlerExit::Shutdown => "shutdown",
            HandlerExit::MissingReply => "missing_reply",
            HandlerExit::Panicked => "panic",
            HandlerExit::TimedOut => "timeout",
            HandlerExit::Failed(WriteError::Busy) => "busy",
            HandlerExit::Failed(WriteError::SlowSend) => "slow_send",
            HandlerExit::Failed(_) => "failure",
        };
        let committed = self.status.is_some();
        tracing::info!(target:"seda.metrics",metric="seda.handler.exits",kind,committed,count=1_u64);
        if matches!(
            exit,
            HandlerExit::MissingReply
                | HandlerExit::Panicked
                | HandlerExit::TimedOut
                | HandlerExit::Failed(_)
        ) {
            tracing::warn!(
                kind,
                committed,
                status = self.status.map(|s| s.as_u16()),
                "handler exit"
            );
        } else {
            tracing::debug!(kind, committed, "handler exit");
        }
        if let Some(observer) = &self.observer {
            observer(exit);
        }
    }
}
