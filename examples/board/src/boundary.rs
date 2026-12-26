use http::{HeaderValue, Request, Response, StatusCode, Uri};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes, Incoming};
use seda::{App, Next, ResponseBody};
use std::{
    convert::Infallible,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use tower::{Service, ServiceBuilder, ServiceExt, service_fn};
use tower_http::{
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    services::ServeDir,
};

type Reply = Response<ResponseBody>;
#[derive(Clone)]
struct Sequence;
impl MakeRequestId for Sequence {
    fn make_request_id<B>(&mut self, _: &Request<B>) -> Option<RequestId> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Some(RequestId::new(NEXT.fetch_add(1, Ordering::Relaxed).into()))
    }
}

pub async fn scope(req: Request<Incoming>, next: Next<Incoming>) -> Reply {
    let id = req.extensions().get::<RequestId>().cloned();
    let mut res = next.run(req).await;
    if let Some(id) = id {
        res.headers_mut()
            .append("x-board-id", id.into_header_value());
    }
    res.headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    res
}
pub fn record(req: &Request<Incoming>) {
    if let Some(id) = req.extensions().get::<RequestId>() {
        tracing::info!(id=?id.header_value(),"board request");
    }
}

async fn invoke<S, B, T>(service: S, req: Request<T>) -> Reply
where
    S: Service<Request<T>, Response = Response<B>>,
    B: Body<Data = Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>> + Send + 'static,
{
    match service.oneshot(req).await {
        Ok(res) => res.map(|body| body.map_err(Into::into).boxed_unsync()),
        Err(_) => {
            let mut res = Response::default();
            *res.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            res
        }
    }
}

fn mounted(uri: &Uri) -> Option<Uri> {
    let suffix = uri.path().strip_prefix("/assets")?;
    if !suffix.is_empty() && !suffix.starts_with('/') {
        return None;
    }
    let path = if suffix.is_empty() { "/" } else { suffix };
    let target = match uri.query() {
        Some(q) => format!("{path}?{q}"),
        None => path.to_owned(),
    };
    target.parse().ok()
}

pub fn service(
    app: App,
    root: PathBuf,
) -> impl Service<Request<Incoming>, Response = Reply, Error = Infallible, Future: Send> + Clone + Send
{
    let files = ServeDir::new(root).append_index_html_on_directories(false);
    let router = service_fn(move |mut req: Request<Incoming>| {
        let app = app.clone();
        let files = files.clone();
        async move {
            Ok::<_, Infallible>(if let Some(uri) = mounted(req.uri()) {
                *req.uri_mut() = uri;
                let mut res = invoke(files, req).await;
                res.headers_mut()
                    .insert("x-mount", HeaderValue::from_static("assets"));
                res
            } else {
                app.dispatch(req).await
            })
        }
    });
    ServiceBuilder::new()
        .map_request(|mut req: Request<Incoming>| {
            req.headers_mut().remove("x-request-id");
            req
        })
        .layer(SetRequestIdLayer::x_request_id(Sequence))
        .layer(PropagateRequestIdLayer::x_request_id())
        .service(router)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::{Ready, ready},
        task::{Context, Poll},
    };

    #[derive(Clone, Default)]
    struct Delayed(u8);
    impl Service<Request<()>> for Delayed {
        type Error = &'static str;
        type Response = Response<String>;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0 += 1;
            if self.0 == 1 {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }
        fn call(&mut self, _: Request<()>) -> Self::Future {
            assert_eq!(self.0, 2);
            ready(Err("private detail"))
        }
    }
    #[tokio::test]
    async fn mount_and_readiness() {
        for (path, target) in [
            ("/assets", Some("/")),
            ("/assets/sub/a?x=1", Some("/sub/a?x=1")),
            ("/assetsx", None),
        ] {
            assert_eq!(
                mounted(&Uri::from_static(path)),
                target.map(Uri::from_static)
            );
        }
        let response = invoke(Delayed::default(), Request::new(())).await;
        assert_eq!(response.status(), 500);
        assert!(
            response
                .collect()
                .await
                .expect("body")
                .to_bytes()
                .is_empty()
        );
    }
}
