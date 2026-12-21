use http::{Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use seda::{AppBuilder, Codec, Prefix, Route};

fn room(method: Method, path: &'static str) -> Route<u64> {
    Route::new(
        method,
        path,
        Codec {
            decode: |values| values.first()?.parse().ok(),
            encode: |room: &u64| vec![room.to_string()],
        },
    )
    .unwrap()
}

async fn show(_: Request<()>, room: u64) -> Response<String> {
    Response::new(format!("room {room}"))
}

#[tokio::test]
async fn manual_route_round_trips_and_selects_path_before_method() {
    let get = room(Method::GET, "/rooms/{room}");
    let post = room(Method::POST, "/rooms/{room}");
    let new = Route::new(
        Method::POST,
        "/rooms/new",
        Codec {
            decode: |_| Some(()),
            encode: |_| vec![],
        },
    )
    .unwrap();
    for static_first in [true, false] {
        let mut builder = AppBuilder::new();
        let create = |_, ()| async { Response::new("created".to_owned()) };
        if static_first {
            builder.route(&new, create);
        }
        builder.route(&get, show);
        builder.route(&post, |_, id| async move {
            Response::new(format!("posted {id}"))
        });
        if !static_first {
            builder.route(&new, create);
        }
        let app = builder.build().unwrap();
        let url = get.href(&42).unwrap();
        assert_eq!(url, "/rooms/42");
        for (method, body) in [(Method::GET, "room 42"), (Method::POST, "posted 42")] {
            let request = Request::builder()
                .method(method)
                .uri(&url)
                .body(())
                .unwrap();
            let reply = app.dispatch(request).await;
            assert_eq!(reply.into_body().collect().await.unwrap().to_bytes(), body);
        }
        for (path, status) in [
            ("/rooms/new", StatusCode::METHOD_NOT_ALLOWED),
            ("/rooms/no", StatusCode::BAD_REQUEST),
            ("/rooms/42/", StatusCode::NOT_FOUND),
        ] {
            let reply = app.dispatch(Request::get(path).body(()).unwrap()).await;
            assert_eq!(reply.status(), status);
            if status == StatusCode::METHOD_NOT_ALLOWED {
                assert_eq!(reply.headers()["allow"], "POST");
            }
        }
        let reply = app.dispatch(Request::delete(&url).body(()).unwrap()).await;
        assert_eq!(reply.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(reply.headers()["allow"], "GET, HEAD, POST");
    }
}

#[test]
fn reports_both_registrations_for_each_conflict() {
    let mut builder = AppBuilder::new();
    let first = line!() + 1;
    builder.route(&room(Method::GET, "/rooms/{id}"), show);
    let second = line!() + 1;
    builder.route(&room(Method::GET, "/rooms/{id}"), show);
    let third = line!() + 1;
    builder.route(&room(Method::POST, "/rooms/{room}"), show);
    let errors = builder.build().err().unwrap();
    assert_eq!(errors.0.len(), 2);
    assert_eq!(errors.to_string(), errors.0.join("\n"));
    for (message, line) in errors.0.iter().zip([second, third]) {
        for n in [first, line] {
            assert!(message.contains(&format!("manual.rs:{n}:")), "{message}");
        }
    }
}

#[test]
fn invalid_patterns_are_rejected_before_build() {
    for path in [
        "rooms",
        "/?q",
        "/rooms#fragment",
        "/a//b",
        "/{a}/{a}",
        "/{*a}/b",
        "/{}",
        "/:id",
        "/foo{id}",
        "/{x:[0-9]}",
        "/%2e",
        "/%2f",
        "/%",
        "/%ff",
        "/%00",
        "/%5c",
    ] {
        assert!(
            Route::new(
                Method::GET,
                path,
                Codec {
                    decode: |_| Some(()),
                    encode: |_| vec![]
                }
            )
            .is_err(),
            "{path}"
        );
    }
    let error = Prefix::new("/rooms/{id}").err().unwrap();
    assert_eq!(error.to_string(), "scope prefixes must be literal");
}
