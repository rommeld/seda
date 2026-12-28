use http::{Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use seda::{AppBuilder, Next, Prefix, ResponseBody, route};

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(SEND, POST, "/rooms/{room}/messages", { room: u64 });
route!(LIVE, GET, "/rooms/{room}/live", { room: u64 });
route!(HEAD, HEAD, "/rooms/{room}", { room: u64 });
route!(NEW, GET, "/rooms/new", {});
route!(OTHER, GET, "/{section}/{item}", { section: String, item: String });

mod nested {
    seda::route!(pub(crate) SHOW_ITEM, GET, "/items/{id}", { id: u32 },);
}

#[test]
fn generated_params_follow_route_name_and_visibility() {
    let item = nested::ShowItemParams { id: 7 };
    assert_eq!(nested::SHOW_ITEM.href(&item).unwrap(), "/items/7");
}

async fn show(_: Request<()>, params: ShowParams) -> Response<String> {
    Response::builder()
        .header("etag", "\"42\"")
        .body(params.room.to_string())
        .unwrap()
}

#[tokio::test]
async fn link_and_action_dispatch_to_typed_handlers() {
    let mut builder = AppBuilder::new();
    builder.route(&SHOW, show);
    builder.route(&SEND, |_, params| async move {
        Response::new(format!("sent to {}", params.room))
    });
    let app = builder.build().unwrap();
    let url = SHOW.href(&ShowParams { room: 42 }).unwrap();
    assert_eq!(url, "/rooms/42");
    let room = app.dispatch(Request::get(&url).body(()).unwrap()).await;
    assert_eq!(room.into_body().collect().await.unwrap().to_bytes(), "42");
    let action = SEND.action(&SendParams { room: 42 }).unwrap();
    assert_eq!(action.method, Method::POST);
    assert_eq!(action.url, "/rooms/42/messages");
    let send = Request::builder()
        .method(action.method)
        .uri(action.url)
        .body(())
        .unwrap();
    let sent = app.dispatch(send).await;
    assert_eq!(
        sent.into_body().collect().await.unwrap().to_bytes(),
        "sent to 42"
    );
}

#[tokio::test]
async fn static_wins_and_conversion_failure_does_not_retry_a_less_specific_path() {
    for static_first in [true, false] {
        let mut builder = AppBuilder::new();
        let new = |_, _| async { Response::new("new".to_owned()) };
        if static_first {
            builder.route(&NEW, new);
        }
        builder.route(&SHOW, show);
        if !static_first {
            builder.route(&NEW, new);
        }
        builder.route(&OTHER, |_, params| async move {
            Response::new(format!("{}:{}", params.section, params.item))
        });
        let app = builder.build().unwrap();
        let reply = app
            .dispatch(Request::get("/rooms/new").body(()).unwrap())
            .await;
        assert_eq!(reply.into_body().collect().await.unwrap().to_bytes(), "new");
        let reply = app
            .dispatch(Request::get("/rooms/abc").body(()).unwrap())
            .await;
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn head_preserves_metadata_and_never_subscribes() {
    let mut builder = AppBuilder::new();
    builder.route(&SHOW, show);
    builder.live(
        &LIVE,
        |req, params| async move {
            assert_eq!(req.method(), Method::GET);
            Response::new(params.room.to_string())
        },
        |params| {
            Response::builder()
                .header("x-room", params.room)
                .body(())
                .unwrap()
        },
    );
    let app = builder.build().unwrap();
    let live = LIVE.href(&LiveParams { room: 42 }).unwrap();
    let stream = app.dispatch(Request::get(&live).body(()).unwrap()).await;
    assert_eq!(stream.into_body().collect().await.unwrap().to_bytes(), "42");
    let reply = app.dispatch(Request::head(live).body(()).unwrap()).await;
    assert_eq!(reply.headers()["x-room"], "42");
    assert!(!reply.headers().contains_key("content-length"));
    assert!(
        reply
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    let reply = app
        .dispatch(Request::head("/rooms/42").body(()).unwrap())
        .await;
    assert_eq!(reply.headers()["etag"], "\"42\"");
    assert_eq!(reply.headers()["content-length"], "2");
    assert!(
        reply
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );

    let mut builder = AppBuilder::new();
    builder.route(&SHOW, show);
    builder.route(&HEAD, |_, params| async move {
        Response::builder()
            .header("content-length", params.room)
            .body(String::new())
            .unwrap()
    });
    let app = builder.build().unwrap();
    let reply = app
        .dispatch(Request::head("/rooms/42").body(()).unwrap())
        .await;
    assert_eq!(reply.headers()["content-length"], "42");
}

route!(ITEM, GET, "/café/{item}", { item: String });
route!(FILE, GET, "/files/{id}/{*tail}", { tail: String, id: u32 });

#[tokio::test]
async fn canonical_segments_round_trip_once() {
    let mut builder = AppBuilder::new();
    builder.route(&ITEM, |_, params| async move { Response::new(params.item) });
    builder.route(&FILE, |_, params| async move {
        Response::new(format!("{}:{}", params.id, params.tail))
    });
    let app = builder.build().unwrap();
    let value = "雪 %2F ?#";
    let item = ItemParams { item: value.into() };
    let link = ITEM
        .href_with(&item, &[("a&b", "? /"), ("q", "#")], Some("x#y"))
        .unwrap();
    assert_eq!(
        link,
        "/caf%C3%A9/%E9%9B%AA%20%252F%20%3F%23?a%26b=%3F%20%2F&q=%23#x%23y"
    );
    let path = link
        .split_once('#')
        .unwrap()
        .0
        .replace("caf%C3%A9", "%63af%c3%a9");
    let reply = app.dispatch(Request::get(path).body(()).unwrap()).await;
    assert_eq!(reply.into_body().collect().await.unwrap().to_bytes(), value);

    let path = FILE
        .href(&FileParams {
            id: 2,
            tail: "a b/%2F/".into(),
        })
        .unwrap();
    assert_eq!(path, "/files/2/a%20b/%252F/");
    let reply = app.dispatch(Request::get(path).body(()).unwrap()).await;
    assert_eq!(
        reply.into_body().collect().await.unwrap().to_bytes(),
        "2:a b/%2F/"
    );
}

#[tokio::test]
async fn rejects_unsafe_values_and_malformed_requests() {
    let mut builder = AppBuilder::new();
    builder.route(&ITEM, |_, params| async move { Response::new(params.item) });
    let app = builder.build().unwrap();
    for raw in [
        "%", "%G1", "%80", "%00", "%2F", "%5c", ".", "%2e%2E", "a//b",
    ] {
        let req = Request::get(format!("/caf%C3%A9/{raw}")).body(()).unwrap();
        assert_eq!(
            app.dispatch(req).await.status(),
            StatusCode::BAD_REQUEST,
            "{raw}"
        );
    }
    for value in ["", ".", "..", "\0", "a/b", "a\\b"] {
        assert!(ITEM.href(&ItemParams { item: value.into() }).is_err());
    }
    assert!(
        FILE.href(&FileParams {
            id: 1,
            tail: "a/../b".into()
        })
        .is_err()
    );
}

async fn record(mut req: Request<()>, next: Next<()>, name: &str) -> Response<ResponseBody> {
    let order = req.extensions_mut().get_or_insert_default::<String>();
    order.push_str(name);
    let order = order.clone();
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .entry("x-order")
        .or_insert(order.parse().unwrap());
    response
}

#[tokio::test]
async fn scopes_wrap_endpoint_and_fallback_in_prefix_order() {
    let mut builder = AppBuilder::new();
    builder.scope(Prefix::new("/rooms").unwrap(), |req, next| {
        record(req, next, "child")
    });
    builder
        .route(&SHOW, show)
        .middleware(|req, next| record(req, next, "endpoint"));
    builder.scope(Prefix::new("/").unwrap(), |req, next| {
        record(req, next, "root")
    });
    let app = builder.build().unwrap();
    for (path, status, order) in [
        ("/%72ooms/42", 200, "rootchildendpoint"),
        ("/rooms/missing/extra", 404, "rootchild"),
        ("/rooms2", 404, "root"),
    ] {
        let reply = app.dispatch(Request::get(path).body(()).unwrap()).await;
        assert_eq!(reply.status(), status);
        assert_eq!(reply.headers()["x-order"], order);
    }
    let reply = app
        .dispatch(Request::post("/rooms/42").body(()).unwrap())
        .await;
    assert_eq!(reply.status(), 405);
    assert_eq!(reply.headers()["allow"], "GET, HEAD");
    assert_eq!(reply.headers()["x-order"], "rootchild");
}

#[tokio::test]
async fn tower_preserves_readiness_and_route_layers_unwind_in_reverse_order() {
    use hyper::service::Service as _;
    use hyper_util::service::TowerToHyperService;
    use std::{
        convert::Infallible,
        sync::{Arc, Mutex},
    };
    use tower_service::Service;

    #[derive(Clone, Default)]
    struct Trace(Arc<Mutex<Vec<(&'static str, bool)>>>);
    impl Trace {
        fn record(&self, name: &'static str, enter: bool) {
            self.0.lock().unwrap().push((name, enter));
        }
    }

    struct Tower {
        app: seda::App<()>,
        ready: bool,
    }

    impl Clone for Tower {
        fn clone(&self) -> Self {
            Self {
                app: self.app.clone(),
                ready: false,
            }
        }
    }

    impl Service<Request<()>> for Tower {
        type Response = Response<ResponseBody>;
        type Error = Infallible;
        type Future =
            std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
        fn poll_ready(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::ready!(self.app.poll_ready(cx))?;
            self.ready = true;
            std::task::Poll::Ready(Ok(()))
        }
        fn call(&mut self, mut req: Request<()>) -> Self::Future {
            assert!(
                std::mem::take(&mut self.ready),
                "call on a service instance that was not readied"
            );
            let trace = req.extensions().get::<Trace>().unwrap().clone();
            trace.record("Tower", true);
            req.headers_mut()
                .insert("x-request-id", "room-request".parse().unwrap());
            let response = self.app.call(req);
            Box::pin(async move {
                let mut reply = response.await?;
                trace.record("Tower", false);
                reply
                    .headers_mut()
                    .insert("x-request-id", "room-request".parse().unwrap());
                Ok(reply)
            })
        }
    }

    async fn layer(req: Request<()>, next: Next<()>, name: &'static str) -> Response<ResponseBody> {
        assert_eq!(req.headers()["x-request-id"], "room-request");
        let trace = req.extensions().get::<Trace>().unwrap().clone();
        trace.record(name, true);
        let reply = next.run(req).await;
        trace.record(name, false);
        reply
    }

    let mut builder = AppBuilder::new();
    builder.scope(Prefix::new("/rooms").unwrap(), |req, next| {
        layer(req, next, "child")
    });
    builder.scope(Prefix::new("/").unwrap(), |req, next| {
        layer(req, next, "parent")
    });
    builder
        .writer_route(&SHOW, |req, _, writer| async move {
            assert_eq!(req.headers()["x-request-id"], "room-request");
            let trace = req.extensions().get::<Trace>().unwrap();
            trace.record("handler", true);
            writer.html(seda::Html::text("Room")).await
        })
        .middleware(|req, next| layer(req, next, "endpoint"));
    let tower = TowerToHyperService::new(Tower {
        app: builder.build().unwrap(),
        ready: false,
    });
    for (method, path, status, order) in [
        (
            Method::GET,
            "/rooms/42",
            200,
            &["Tower", "parent", "child", "endpoint", "handler"][..],
        ),
        (
            Method::GET,
            "/rooms/no/such/path",
            404,
            &["Tower", "parent", "child"][..],
        ),
        (
            Method::POST,
            "/rooms/42",
            405,
            &["Tower", "parent", "child"][..],
        ),
        (Method::GET, "/rooms2", 404, &["Tower", "parent"][..]),
    ] {
        let trace = Trace::default();
        let reply = tower
            .call(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .extension(trace.clone())
                    .body(())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reply.status(), status);
        assert_eq!(reply.headers()["x-request-id"], "room-request");
        if status == 405 {
            assert_eq!(reply.headers()["allow"], "GET, HEAD");
        }
        let expected: Vec<_> = order
            .iter()
            .map(|name| (*name, true))
            .chain(
                order
                    .iter()
                    .rev()
                    .filter(|&&name| name != "handler")
                    .map(|name| (*name, false)),
            )
            .collect();
        assert_eq!(*trace.0.lock().unwrap(), expected);
    }
}

#[tokio::test]
async fn trailing_slash_scope_preserves_the_boundary_for_routes_and_fallbacks() {
    route!(LIST, GET, "/rooms", {});
    route!(INDEX, GET, "/rooms/", {});
    let mut builder = AppBuilder::new();
    builder.scope(Prefix::new("/rooms/").unwrap(), |req, next| {
        record(req, next, "rooms")
    });
    builder.route(&LIST, |_, _| async { Response::new(String::new()) });
    builder.route(&INDEX, |_, _| async { Response::new(String::new()) });
    builder.route(&SHOW, show);
    let app = builder.build().unwrap();

    for (path, scoped) in [("/rooms", false), ("/rooms/", true), ("/rooms/42", true)] {
        let get = app.dispatch(Request::get(path).body(()).unwrap()).await;
        let post = app.dispatch(Request::post(path).body(()).unwrap()).await;
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(post.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(get.headers().contains_key("x-order"), scoped, "GET {path}");
        assert_eq!(
            post.headers().contains_key("x-order"),
            scoped,
            "POST {path}"
        );
    }
    let sibling = app
        .dispatch(Request::get("/rooms2").body(()).unwrap())
        .await;
    assert_eq!(sibling.status(), StatusCode::NOT_FOUND);
    assert!(!sibling.headers().contains_key("x-order"));
}
