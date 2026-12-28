use std::{
    collections::HashMap,
    convert::Infallible,
    error::Error,
    panic::Location,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use crate::path::{Pattern, RequestPath};
use crate::writer::LiveLimits;
use http::{
    HeaderValue, Method, Request, Response, StatusCode,
    header::{ALLOW, CONTENT_LENGTH, TRANSFER_ENCODING},
};
use http_body_util::{BodyExt, combinators::UnsyncBoxBody};
use hyper::body::{Body, Bytes, Incoming};
use std::time::Instant;
use tokio::sync::oneshot;
use tower_service::Service;
use tracing::Instrument;

use crate::{
    HandlerExit, Prefix, Route, WriteError, Writer,
    supervisor::{RequestScope, SERVER, Supervisor},
};

type BoxError = Box<dyn Error + Send + Sync>;
pub type ResponseBody = UnsyncBoxBody<Bytes, BoxError>;
type Reply = Response<ResponseBody>;
type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Layer<B> = Arc<dyn Fn(Request<B>, Next<B>) -> BoxFuture<Reply> + Send + Sync>;
type Handler<B> = dyn Fn(Request<B>, Vec<String>, RequestScope) -> BoxFuture<Reply> + Send + Sync;
type PathId = usize;
type Source = &'static Location<'static>;

pub struct Endpoint<B> {
    handler: Box<Handler<B>>,
    layers: Vec<Layer<B>>,
    source: Source,
    metadata: Option<Box<Handler<B>>>,
}

impl<B> Endpoint<B> {
    pub fn middleware<F>(
        &mut self,
        layer: impl Fn(Request<B>, Next<B>) -> F + Send + Sync + 'static,
    ) -> &mut Self
    where
        F: Future<Output = Reply> + Send + 'static,
    {
        self.layers
            .push(Arc::new(move |req, next| Box::pin(layer(req, next))));
        self
    }
}

pub struct Next<B> {
    scopes: Arc<[Layer<B>]>,
    index: usize,
    target: Target<B>,
    request: RequestScope,
}

enum Target<B> {
    Handler(Arc<Endpoint<B>>, Vec<String>),
    Fallback(Reply),
}

impl<B> Next<B> {
    pub fn run(mut self, request: Request<B>) -> BoxFuture<Reply> {
        let layer = if self.index < self.scopes.len() {
            self.scopes.get(self.index)
        } else if let Target::Handler(endpoint, _) = &self.target {
            endpoint.layers.get(self.index - self.scopes.len())
        } else {
            None
        };
        if let Some(layer) = layer.cloned() {
            self.index += 1;
            return layer(request, self);
        }
        match self.target {
            Target::Handler(endpoint, values) => (endpoint.handler)(request, values, self.request),
            Target::Fallback(response) => Box::pin(std::future::ready(response)),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{}", .0.join("\n"))]
pub struct BuildErrors(pub Vec<String>);

pub struct AppBuilder<B = Incoming> {
    routes: Vec<(Pattern, Method, Endpoint<B>)>,
    scopes: Vec<(Prefix, Layer<B>)>,
    supervisor: Supervisor,
}

impl<B> Default for AppBuilder<B> {
    fn default() -> Self {
        Self {
            routes: Vec::new(),
            scopes: Vec::new(),
            supervisor: Supervisor::default(),
        }
    }
}

impl<B: Send + 'static> AppBuilder<B> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Observe the outcome of each Writer handler, including work after a reply.
    pub fn on_handler_exit(&mut self, observe: impl Fn(HandlerExit) + Send + Sync + 'static) {
        self.supervisor.observe(observe);
    }

    pub fn scope<F>(
        &mut self,
        prefix: Prefix,
        layer: impl Fn(Request<B>, Next<B>) -> F + Send + Sync + 'static,
    ) where
        F: Future<Output = Reply> + Send + 'static,
    {
        self.scopes.push((
            prefix,
            Arc::new(move |req, next| Box::pin(layer(req, next))),
        ));
    }

    #[track_caller]
    pub fn route<P: 'static, F, R>(
        &mut self,
        route: &Route<P>,
        handler: impl Fn(Request<B>, P) -> F + Send + Sync + 'static,
    ) -> &mut Endpoint<B>
    where
        F: Future<Output = Response<R>> + Send + 'static,
        R: Body<Data = Bytes, Error: Into<BoxError>> + Send + 'static,
    {
        self.register(route, move |req, params, _| {
            let response = handler(req, params);
            Box::pin(async move {
                response
                    .await
                    .map(|body| body.map_err(Into::into).boxed_unsync())
            })
        })
    }

    /// Register a supervised short reply. A successful write hands the response
    /// to the service without waiting for the handler to return. Follow-up work
    /// has 30 seconds and stops on server shutdown, not on client disconnect.
    /// Persist important jobs before acknowledging them.
    #[track_caller]
    pub fn writer_route<P: Send + 'static, F>(
        &mut self,
        route: &Route<P>,
        handler: impl Fn(Request<B>, P, Writer) -> F + Send + Sync + 'static,
    ) -> &mut Endpoint<B>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        let supervisor = self.supervisor.clone();
        let handler = Arc::new(handler);
        self.register(route, move |req, params, scope| {
            let handler = handler.clone();
            Box::pin(
                supervisor
                    .clone()
                    .short(scope, move |writer| handler(req, params, writer)),
            )
        })
    }

    #[track_caller]
    fn register<P: 'static>(
        &mut self,
        route: &Route<P>,
        handler: impl Fn(Request<B>, P, RequestScope) -> BoxFuture<Reply> + Send + Sync + 'static,
    ) -> &mut Endpoint<B> {
        let decode = route.codec.decode;
        let handler = move |req, values: Vec<String>, scope| -> BoxFuture<Reply> {
            let Some(params) = decode(&values) else {
                return Box::pin(std::future::ready(error(StatusCode::BAD_REQUEST)));
            };
            handler(req, params, scope)
        };
        let (_, _, endpoint) = self.routes.push_mut((
            route.pattern.clone(),
            route.method.clone(),
            Endpoint {
                handler: Box::new(handler),
                layers: Vec::new(),
                source: Location::caller(),
                metadata: None,
            },
        ));
        endpoint
    }

    /// Register a supervised event stream. Clones of `limits` share the same
    /// producer and body permits. HEAD uses only `metadata`.
    #[track_caller]
    pub fn writer_live<P: Send + 'static, F>(
        &mut self,
        route: &Route<P>,
        limits: LiveLimits,
        subscribe: impl Fn(Request<B>, P, Writer) -> F + Send + Sync + 'static,
        metadata: impl Fn(P) -> Response<()> + Send + Sync + 'static,
    ) -> &mut Endpoint<B>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
    {
        self.writer_live_with_head(route, limits, subscribe, move |_, params| {
            std::future::ready(metadata(params))
        })
    }

    #[track_caller]
    pub fn writer_live_with_head<P: Send + 'static, F, H>(
        &mut self,
        route: &Route<P>,
        limits: LiveLimits,
        subscribe: impl Fn(Request<B>, P, Writer) -> F + Send + Sync + 'static,
        head: impl Fn(Request<B>, P) -> H + Send + Sync + 'static,
    ) -> &mut Endpoint<B>
    where
        F: Future<Output = Result<(), WriteError>> + Send + 'static,
        H: Future<Output = Response<()>> + Send + 'static,
    {
        let supervisor = self.supervisor.clone();
        let subscribe = Arc::new(subscribe);
        let endpoint =
            self.register(route, move |req, params, scope| {
                let subscribe = subscribe.clone();
                Box::pin(supervisor.clone().supervised(
                    scope,
                    Some(limits.clone()),
                    move |writer| subscribe(req, params, writer),
                ))
            });
        let decode = route.codec.decode;
        endpoint.metadata = Some(Box::new(move |req, values, _| {
            let Some(params) = decode(&values) else {
                return Box::pin(std::future::ready(error(StatusCode::BAD_REQUEST)));
            };
            let reply = head(req, params);
            Box::pin(async move { reply.await.map(|()| ResponseBody::default()) })
        }));
        endpoint
    }

    /// Registers a subscription without ever opening the stream for a HEAD request.
    #[track_caller]
    pub fn live<P: 'static, F, R>(
        &mut self,
        route: &Route<P>,
        subscribe: impl Fn(Request<B>, P) -> F + Send + Sync + 'static,
        metadata: impl Fn(P) -> Response<()> + Send + Sync + 'static,
    ) -> &mut Endpoint<B>
    where
        F: Future<Output = Response<R>> + Send + 'static,
        R: Body<Data = Bytes, Error: Into<BoxError>> + Send + 'static,
    {
        let endpoint = self.route(route, subscribe);
        Self::with_metadata(route, endpoint, metadata)
    }

    fn with_metadata<'a, P: 'static>(
        route: &Route<P>,
        endpoint: &'a mut Endpoint<B>,
        metadata: impl Fn(P) -> Response<()> + Send + Sync + 'static,
    ) -> &'a mut Endpoint<B> {
        let decode = route.codec.decode;
        endpoint.metadata = Some(Box::new(move |_, values, _| {
            let reply = match decode(&values) {
                Some(params) => metadata(params).map(|()| ResponseBody::default()),
                None => error(StatusCode::BAD_REQUEST),
            };
            Box::pin(std::future::ready(reply))
        }));
        endpoint
    }

    pub fn build(self) -> Result<App<B>, BuildErrors> {
        let mut groups: Vec<Group<B>> = Vec::new();
        let mut ids = HashMap::<String, PathId>::new();
        let mut errors = Vec::new();
        for (pattern, method, endpoint) in self.routes {
            let path = &pattern.canonical;
            let source = endpoint.source;
            if endpoint.metadata.is_some() && method != Method::GET {
                errors.push(format!("live route {path} at {source} requires GET"));
            }
            if let Some(&id) = ids.get(path) {
                let methods = &mut groups[id].methods;
                if let Some(previous) = methods.get(&method) {
                    errors.push(format!(
                        "duplicate {method} {path} at {source} and {}",
                        previous.source
                    ));
                } else {
                    methods.insert(method, endpoint);
                }
                continue;
            }
            ids.insert(path.clone(), groups.len());
            groups.push(Group {
                pattern,
                source,
                methods: HashMap::from([(method, endpoint)]),
            });
        }
        let mut matcher = matchit::Router::new();
        for (id, group) in groups.iter().enumerate() {
            let path = &group.pattern.canonical;
            if let Err(err) = matcher.insert(path.clone(), id) {
                let mut message = format!("{path} at {}: {err}", group.source);
                if let matchit::InsertError::Conflict { with } = err
                    && let Some(&other) = ids.get(&with)
                {
                    message.push_str(&format!(" at {}", groups[other].source));
                }
                errors.push(message);
            }
        }
        if !errors.is_empty() {
            return Err(BuildErrors(errors));
        }
        Ok(App(Arc::new(Compiled {
            matcher,
            paths: groups.into_iter().map(Group::compile).collect(),
            scopes: compile_scopes(self.scopes),
        })))
    }
}

type Scope<B> = (Prefix, Arc<[Layer<B>]>);

fn compile_scopes<B>(mut layers: Vec<(Prefix, Layer<B>)>) -> Vec<Scope<B>> {
    layers.sort_by_key(|(prefix, _)| prefix.as_str().len());
    let mut scopes = Vec::new();
    for (prefix, _) in layers.iter().rev() {
        let chain = layers
            .iter()
            .filter(|(parent, _)| parent.matches(prefix.as_str()))
            .map(|(_, layer)| layer.clone())
            .collect();
        scopes.push((prefix.clone(), chain));
    }
    scopes
}

struct Group<B> {
    pattern: Pattern,
    source: Source,
    methods: HashMap<Method, Endpoint<B>>,
}

impl<B> Group<B> {
    fn compile(mut self) -> Table<B> {
        let mut get_fallback = false;
        if !self.methods.contains_key(&Method::HEAD)
            && let Some(get) = self.methods.get_mut(&Method::GET)
        {
            if let Some(handler) = get.metadata.take() {
                let head = Endpoint {
                    handler,
                    layers: get.layers.clone(),
                    source: get.source,
                    metadata: None,
                };
                self.methods.insert(Method::HEAD, head);
            } else {
                get_fallback = true;
            }
        }
        let mut allow: Vec<_> = self.methods.keys().map(Method::as_str).collect();
        if get_fallback {
            allow.push("HEAD");
        }
        allow.sort_unstable();
        let allow = HeaderValue::from_str(&allow.join(", "))
            .expect("comma-separated HTTP method tokens form a valid Allow header");
        Table {
            pattern: self.pattern,
            allow,
            get_fallback,
            methods: self
                .methods
                .into_iter()
                .map(|(method, endpoint)| (method, Arc::new(endpoint)))
                .collect(),
        }
    }
}

struct Table<B> {
    pattern: Pattern,
    get_fallback: bool,
    methods: HashMap<Method, Arc<Endpoint<B>>>,
    allow: HeaderValue,
}

struct Compiled<B> {
    matcher: matchit::Router<PathId>,
    paths: Vec<Table<B>>,
    scopes: Vec<Scope<B>>,
}

pub struct App<B = Incoming>(Arc<Compiled<B>>);

impl<B> Clone for App<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

fn error(status: StatusCode) -> Reply {
    let mut response = Reply::default();
    *response.status_mut() = status;
    response
}

impl<B> App<B> {
    fn resolve(&self, method: &Method, path: RequestPath) -> (Target<B>, bool, &str) {
        let Ok(found) = self.0.matcher.at(&path.canonical) else {
            return (
                Target::Fallback(error(StatusCode::NOT_FOUND)),
                false,
                "unmatched",
            );
        };
        let table = &self.0.paths[*found.value];
        let get_fallback = method == Method::HEAD && table.get_fallback;
        let method = if get_fallback { &Method::GET } else { method };
        let Some(endpoint) = table.methods.get(method) else {
            let mut reply = error(StatusCode::METHOD_NOT_ALLOWED);
            reply.headers_mut().insert(ALLOW, table.allow.clone());
            return (Target::Fallback(reply), false, &table.pattern.canonical);
        };
        let values = table.pattern.values(path.segments);
        (
            Target::Handler(endpoint.clone(), values),
            get_fallback,
            &table.pattern.canonical,
        )
    }

    pub async fn dispatch(&self, request: Request<B>) -> Reply {
        let start = Instant::now();
        let method = request.method();
        let head = method == Method::HEAD;
        let path = RequestPath::parse(request.uri().path());
        let canonical = path.as_ref().map_or("/", |path| &path.canonical);
        let scopes = self
            .0
            .scopes
            .iter()
            .find(|(prefix, _)| prefix.matches(canonical))
            .map(|(_, chain)| chain.clone())
            .unwrap_or_default();
        let (target, get_fallback, route) = match path {
            Err(_) => (
                Target::Fallback(error(StatusCode::BAD_REQUEST)),
                false,
                "invalid",
            ),
            Ok(path) => self.resolve(method, path),
        };
        let verb = method.clone();
        let method = match verb.as_str() {
            m @ ("GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS" | "TRACE"
            | "CONNECT") => m,
            _ => "_OTHER",
        };
        let span = tracing::info_span!(
            "http.server",
            http.request.method = method,
            http.route = route,
            http.response.status_code = tracing::field::Empty
        );
        let mut exchange = Exchange {
            start,
            span: span.clone(),
            kind: "cancelled",
        };
        tracing::info!(target:"seda.metrics",metric="http.server.active_requests",delta=1_i64);
        let middleware = !scopes.is_empty()
            || matches!(&target, Target::Handler(endpoint, _) if !endpoint.layers.is_empty());
        let (_request_guard, cancelled) = if middleware {
            let (guard, cancelled) = oneshot::channel();
            (Some(guard), Some(cancelled))
        } else {
            (None, None)
        };
        let mut response = async move {
            Next {
                scopes,
                index: 0,
                target,
                request: RequestScope {
                    server: SERVER.try_with(Clone::clone).ok(),
                    cancelled,
                },
            }
            .run(request)
            .await
        }
        .instrument(span.clone())
        .await;
        let status = response.status().as_u16();
        span.record("http.response.status_code", status);
        tracing::info!(target:"seda.metrics",parent:&span,metric="seda.http.head.duration",route,method,class=status/100,value=exchange.start.elapsed().as_secs_f64());
        exchange.kind = if !head
            && response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
        {
            "sse"
        } else {
            "short"
        };
        if head {
            if get_fallback
                && !response.headers().contains_key(TRANSFER_ENCODING)
                && !response.status().is_informational()
                && !matches!(
                    response.status(),
                    StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
                )
                && let Some(size) = response.body().size_hint().exact()
            {
                response
                    .headers_mut()
                    .entry(CONTENT_LENGTH)
                    .or_insert(size.into());
            }
            *response.body_mut() = ResponseBody::default();
        }
        response.map(|body| {
            MeasuredBody {
                body,
                exchange,
                bytes: 0,
            }
            .boxed_unsync()
        })
    }
}

struct Exchange {
    start: Instant,
    span: tracing::Span,
    kind: &'static str,
}
impl Drop for Exchange {
    fn drop(&mut self) {
        tracing::info!(target:"seda.metrics",parent:&self.span,metric="http.server.request.duration",kind=self.kind,value=self.start.elapsed().as_secs_f64());
        tracing::info!(target:"seda.metrics",metric="http.server.active_requests",delta=-1_i64);
    }
}
struct MeasuredBody {
    body: ResponseBody,
    exchange: Exchange,
    bytes: u64,
}
impl Body for MeasuredBody {
    type Data = Bytes;
    type Error = BoxError;
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, BoxError>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if let Poll::Ready(Some(Ok(f))) = &frame
            && let Some(data) = f.data_ref()
        {
            self.bytes += data.len() as u64;
        }
        frame
    }
}
impl Drop for MeasuredBody {
    fn drop(&mut self) {
        tracing::info!(target:"seda.metrics",parent:&self.exchange.span,metric="http.server.response.body.size",value=self.bytes as f64);
    }
}

impl<B: Send + 'static> Service<Request<B>> for App<B> {
    type Response = Reply;
    type Error = Infallible;
    type Future = BoxFuture<Result<Reply, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let app = self.clone();
        Box::pin(async move { Ok(app.dispatch(request).await) })
    }
}
