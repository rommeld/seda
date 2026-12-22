use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use http::{HeaderValue, Request, Response};
use tower_service::Service;

#[derive(Clone)]
pub struct Id(pub HeaderValue);

#[derive(Clone)]
pub struct RoomId(pub HeaderValue);

pub struct Layer;

impl<S> tower_layer::Layer<S> for Layer {
    type Service = WithId<S>;

    fn layer(&self, inner: S) -> Self::Service {
        WithId {
            inner,
            sequence: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[derive(Clone)]
pub struct WithId<S> {
    inner: S,
    sequence: Arc<AtomicU64>,
}

impl<S, B, R> Service<Request<B>> for WithId<S>
where
    S: Service<Request<B>, Response = Response<R>>,
    S::Future: Send + 'static,
{
    type Response = Response<R>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        let id = HeaderValue::from(self.sequence.fetch_add(1, Ordering::Relaxed));
        request.headers_mut().insert("x-request-id", id.clone());
        request.extensions_mut().insert(Id(id.clone()));
        let response = self.inner.call(request);
        Box::pin(async move {
            let mut response = response.await?;
            response.headers_mut().insert("x-request-id", id);
            Ok(response)
        })
    }
}
