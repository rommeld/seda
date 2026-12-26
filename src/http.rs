use std::{error::Error, future::Future, io};

use http::{Request, Response};
use hyper::{
    body::{Body, Incoming},
    rt::Executor,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::TcpListener, task::JoinSet};
use tower_service::Service;

use crate::supervisor::{SERVER, Supervisor};

impl<F: Future<Output = ()> + Send + 'static> Executor<F> for Supervisor {
    fn execute(&self, future: F) {
        self.spawn(SERVER.scope(self.clone(), future));
    }
}

/// Serves HTTP/1 and prior-knowledge HTTP/2 on an already-bound listener.
///
/// Response bodies can stream data using Hyper's [`Body`] trait.
/// When `stop` resolves, cancels and joins active connections and Writer handlers.
/// Accept failures are returned; connection failures are reported through tracing.
pub async fn serve<S, B>(
    listener: TcpListener,
    service: S,
    stop: impl Future<Output = ()>,
) -> io::Result<()>
where
    S: Service<
            Request<Incoming>,
            Response = Response<B>,
            Future: Send,
            Error: Into<Box<dyn Error + Send + Sync>>,
        > + Clone
        + Send
        + 'static,
    B: Body<Data: Send, Error: Into<Box<dyn Error + Send + Sync>>> + Send + 'static,
{
    serve_until(listener, service, async move {
        stop.await;
        tokio::time::Instant::now()
    })
    .await
}

pub async fn serve_until<S, B>(
    listener: TcpListener,
    service: S,
    stop: impl Future<Output = tokio::time::Instant>,
) -> io::Result<()>
where
    S: Service<
            Request<Incoming>,
            Response = Response<B>,
            Future: Send,
            Error: Into<Box<dyn Error + Send + Sync>>,
        > + Clone
        + Send
        + 'static,
    B: Body<Data: Send, Error: Into<Box<dyn Error + Send + Sync>>> + Send + 'static,
{
    tokio::pin!(stop);
    let mut connections = JoinSet::new();
    let handlers = Supervisor::default();
    let (drain, _) = tokio::sync::watch::channel(());
    let (result, deadline) = loop {
        tokio::select! {
            biased;
            deadline = &mut stop => break (Ok(()),deadline),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    tracing::warn!(panic=error.is_panic(), "connection task failed");
                }
            }
            accepted = listener.accept() => {
                let (socket, _) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => break (Err(error),tokio::time::Instant::now()),
                };
                let service = TowerToHyperService::new(service.clone());
                let mut shutdown = drain.subscribe();
                let mut builder = hyper_util::server::conn::auto::Builder::new(handlers.clone());
                builder.http1().max_buf_size(32 * 1024).timer(TokioTimer::new());
                connections.spawn(SERVER.scope(handlers.clone(), async move {
                    let connection = builder.serve_connection(TokioIo::new(socket), service);
                    tokio::pin!(connection);
                    let result = tokio::select! {
                        biased;
                        _ = shutdown.changed() => {
                            connection.as_mut().graceful_shutdown();
                            connection.await
                        }
                        result = &mut connection => result,
                    };
                    if let Err(error) = result {
                        let http = error.downcast_ref::<hyper::Error>();
                        tracing::warn!(parse=http.is_some_and(hyper::Error::is_parse), timeout=http.is_some_and(hyper::Error::is_timeout), "connection failed");
                    }
                }));
            }
        }
    };

    drop(listener);
    drain.send_replace(());
    let _ = tokio::time::timeout_at(deadline, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    tracing::info!(target:"seda.metrics",metric="seda.connections.forced",count=connections.len() as u64);
    connections.shutdown().await;
    handlers.shutdown().await;
    result
}
