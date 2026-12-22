use std::{
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll, ready},
    time::Duration,
};

use http::{Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame};
use seda_writer::{
    Body, Commit, Events, HandoffError, IncompleteStream, LiveLimits, WriteError, Writer,
    short_exchange, supervised,
};
use tokio::{sync::oneshot, task::JoinSet, time::timeout};

use crate::ResponseBody;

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
    tasks: Arc<Mutex<JoinSet<()>>>,
    observer: Arc<OnceLock<Observer>>,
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

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().expect("handler task set poisoned");
        while tasks.try_join_next().is_some() {}
        tasks.spawn(task);
    }

    pub async fn shutdown(&self) {
        let mut tasks = std::mem::take(&mut *self.tasks.lock().expect("handler task set poisoned"));
        tasks.shutdown().await;
    }

    fn owner(&self) -> Self {
        SERVER
            .try_with(Clone::clone)
            .unwrap_or_else(|_| self.clone())
    }

    pub async fn short<F>(
        self,
        start: impl FnOnce(Writer) -> F + Send + 'static,
    ) -> Response<ResponseBody>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        let (mut head, writer) = short_exchange();
        let mut handler = Box::pin(guarded(async move { start(writer).await }));
        let mut report = Report {
            observer: self.observer.get().cloned(),
            done: None,
            status: None,
            exit: HandlerExit::Cancelled,
        };
        let (response, exit) = tokio::select! {
            biased;
            exit = &mut handler => (head.try_receive(), Poll::Ready(exit)),
            response = head.wait() => (response, Poll::Pending),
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
                self.owner().spawn(async move {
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

    pub async fn live<F>(
        self,
        live: LiveLimits,
        start: impl FnOnce(Writer) -> F + Send + 'static,
    ) -> Response<ResponseBody>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        let Some(producer) = live.producer() else {
            return failure(HandlerExit::Failed(WriteError::Busy));
        };
        let (head, writer, committed) = supervised(live);
        let (guard, cancelled) = oneshot::channel();
        let (done, outcome) = oneshot::channel();
        let report = Report {
            observer: self.observer.get().cloned(),
            done: Some(done),
            status: None,
            exit: HandlerExit::Shutdown,
        };
        self.owner().spawn(async move {
            let mut report = report;
            let handler = async move { start(writer).await };
            report.exit = supervise(handler, committed, cancelled, &mut report.status).await;
            drop(producer);
        });

        match head.receive().await {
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
            Err(HandoffError::Missing) => failure(outcome.await.unwrap_or(HandlerExit::Shutdown)),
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
    outcome: oneshot::Receiver<HandlerExit>,
    _guard: oneshot::Sender<()>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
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
        let frame = ready!(self.events.poll_next(cx));
        if let Ok(Some(bytes)) = frame {
            return Poll::Ready(Some(Ok(Frame::data(bytes.into()))));
        }
        let outcome = ready!(Pin::new(&mut self.outcome).poll(cx));
        self.permit = None;
        if frame.is_ok() && matches!(outcome, Ok(HandlerExit::Completed)) {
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
    mut cancelled: oneshot::Receiver<()>,
    status: &mut Option<StatusCode>,
) -> HandlerExit {
    let guarded = guarded(handler);
    tokio::pin!(guarded);
    let (commit, exit) = tokio::select! {
        biased;
        handoff = &mut committed => (handoff.ok(), None),
        _ = &mut cancelled => return HandlerExit::Cancelled,
        exit = &mut guarded => (committed.try_recv().ok(), Some(exit)),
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

struct Report {
    observer: Option<Observer>,
    done: Option<oneshot::Sender<HandlerExit>>,
    status: Option<StatusCode>,
    exit: HandlerExit,
}

impl Drop for Report {
    fn drop(&mut self) {
        let exit = if std::thread::panicking() {
            HandlerExit::Panicked
        } else {
            self.exit
        };
        if let Some(done) = self.done.take() {
            let _ = done.send(exit);
        }
        if !matches!(
            exit,
            HandlerExit::Completed | HandlerExit::Cancelled | HandlerExit::Shutdown
        ) {
            eprintln!(
                "Writer handler exited: {exit:?}, committed status: {:?}",
                self.status
            );
        }
        if let Some(observer) = &self.observer {
            observer(exit);
        }
    }
}
