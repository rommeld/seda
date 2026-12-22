use std::{error::Error, future::Future, io};

use http::{Request, Response};
use hyper::{
    body::{Body, Incoming},
    server::conn::http1,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::TcpListener, task::JoinSet};
use tower_service::Service;

use crate::supervisor::{SERVER, Supervisor};

/// Serves HTTP/1 on an already-bound listener using a cloneable Tower service.
///
/// Response bodies can stream data using Hyper's [`Body`] trait.
/// When `stop` resolves, cancels and joins active connections and Writer handlers.
/// Accept failures are returned; connection failures are reported to stderr.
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
    tokio::pin!(stop);
    let mut connections = JoinSet::new();
    let handlers = Supervisor::default();
    let result = loop {
        tokio::select! {
            biased;
            () = &mut stop => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    eprintln!("HTTP connection task failed: {error}");
                }
            }
            accepted = listener.accept() => {
                let (socket, peer) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => break Err(error),
                };
                let service = TowerToHyperService::new(service.clone());
                connections.spawn(SERVER.scope(handlers.clone(), async move {
                    let result = http1::Builder::new()
                        .max_buf_size(32 * 1024)
                        .timer(TokioTimer::new())
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                    if let Err(error) = result {
                        eprintln!("HTTP connection from {peer} failed: {error}");
                    }
                }));
            }
        }
    };

    drop(listener);
    connections.shutdown().await;
    handlers.shutdown().await;
    result
}
