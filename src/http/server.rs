use std::{error::Error, future::Future, io};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::TcpListener, task::JoinSet};
use tower_service::Service;

/// Serves HTTP/1 on an already-bound listener using a cloneable Tower service.
///
/// When `stop` resolves, stops accepting and cancels and joins active connections.
/// Accept failures are returned; connection failures are reported to stderr.
pub async fn serve<S>(
    listener: TcpListener,
    service: S,
    stop: impl Future<Output = ()>,
) -> io::Result<()>
where
    S: Service<Request<Incoming>, Response = Response<Full<Bytes>>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<Box<dyn Error + Send + Sync>>,
{
    tokio::pin!(stop);
    let mut connections = JoinSet::new();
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
                connections.spawn(async move {
                    let result = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                    if let Err(error) = result {
                        eprintln!("HTTP connection from {peer} failed: {error}");
                    }
                });
            }
        }
    };

    drop(listener);
    connections.shutdown().await;
    result
}
