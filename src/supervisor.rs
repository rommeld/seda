use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use http::{Response, StatusCode};
use http_body_util::BodyExt;
use seda_writer::{Body, WriteError, Writer, short_exchange};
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

    pub async fn dispatch<F>(
        self,
        start: impl FnOnce(Writer) -> F + Send + 'static,
    ) -> Response<ResponseBody>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        let (head, writer, committed) = short_exchange();
        let (_guard, cancelled) = oneshot::channel();
        let mut report = Report {
            observer: self.observer.get().cloned(),
            exit: HandlerExit::Shutdown,
        };
        let owner = SERVER
            .try_with(Clone::clone)
            .unwrap_or_else(|_| self.clone());
        owner.spawn(async move {
            let handler = async move { start(writer).await };
            let exit = supervise(handler, committed, cancelled).await;
            report.exit = exit;
            drop(report);
        });

        match head.receive().await {
            Ok(response) => response.map(|body| match body {
                Body::Full(text) => text.map_err(Into::into).boxed_unsync(),
                Body::Events(_) => unreachable!("short writes reject streams before handoff"),
            }),
            Err(_) => {
                let mut response = Response::default();
                *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                response
            }
        }
    }
}

async fn supervise(
    handler: impl Future<Output = Result<(), WriteError>>,
    mut committed: oneshot::Receiver<Result<(), WriteError>>,
    cancelled: oneshot::Receiver<()>,
) -> HandlerExit {
    tokio::pin!(handler);
    let result = tokio::select! {
        biased;
        handoff = &mut committed => match handoff {
            Ok(Ok(())) => match timeout(FOLLOW_UP, handler).await {
                Ok(result) => result,
                Err(_) => return HandlerExit::TimedOut,
            },
            Ok(Err(error)) => Err(error),
            Err(_) => return HandlerExit::MissingReply,
        },
        _ = cancelled => return HandlerExit::Cancelled,
        result = &mut handler => match (committed.try_recv(), result) {
            (Ok(Err(error)), _) => Err(error),
            (Err(_), Ok(())) => return HandlerExit::MissingReply,
            (_, result) => result,
        },
    };
    match result {
        Ok(()) => HandlerExit::Completed,
        Err(WriteError::Closed) => HandlerExit::Cancelled,
        Err(error) => HandlerExit::Failed(error),
    }
}

struct Report {
    observer: Option<Observer>,
    exit: HandlerExit,
}

impl Drop for Report {
    fn drop(&mut self) {
        let exit = if std::thread::panicking() {
            HandlerExit::Panicked
        } else {
            self.exit
        };
        if let Some(observer) = &self.observer {
            observer(exit);
        } else if !matches!(
            exit,
            HandlerExit::Completed | HandlerExit::Cancelled | HandlerExit::Shutdown
        ) {
            eprintln!("Writer handler exited: {exit:?}");
        }
    }
}
