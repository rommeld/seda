use std::{fs, sync::Arc};

use http::{Request, StatusCode, header::*};
use http_body_util::BodyExt;
use seda::{AppBuilder, assets::Assets, downloads::Downloads, route};

route!(ASSET, GET, "/assets/{*path}", { path: String });
route!(FILE, GET, "/private/{id}", { id: String });

const MANIFEST: &[u8] =
    br#"{"style.css":{"file":"style.css","content_type":"text/css","gzip":"style.css.gz"}}"#;
const GZIP: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 75, 76, 74, 6, 0, 194, 65, 36, 53, 3, 0, 0, 0,
];

#[tokio::test]
async fn asset_versions_cache_and_validate_each_representation() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("style.css"), b"abc").unwrap();
    fs::write(root.path().join("style.css.gz"), GZIP).unwrap();
    let assets = Arc::new(Assets::load(root.path(), MANIFEST).unwrap());
    let url = assets.url("style.css").unwrap().to_owned();
    fs::write(root.path().join("style.css"), b"def").unwrap();
    assert_ne!(
        Assets::load(root.path(), MANIFEST)
            .unwrap()
            .url("style.css"),
        Some(url.as_str())
    );
    assert!(assets.url("not-in-manifest").is_none());
    let mut builder = AppBuilder::new();
    builder.route(&ASSET, move |req, _| std::future::ready(assets.serve(&req)));
    let app = builder.build().unwrap();
    let response = app.dispatch(Request::get(&url).body(()).unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let identity = response.headers()[ETAG].clone();
    assert_eq!(response.headers()[CONTENT_LENGTH], "3");
    assert!(!response.headers().contains_key(CONTENT_ENCODING));
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "abc"
    );
    let response = app
        .dispatch(
            Request::get(&url)
                .header(ACCEPT_ENCODING, "gzip;Q=1, identity;q=0")
                .header(IF_NONE_MATCH, identity.clone())
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_ENCODING], "gzip");
    assert_eq!(response.headers()[VARY], "Accept-Encoding");
    assert_eq!(
        response.headers()[CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    let gzip = response.headers()[ETAG].clone();
    let get = response.headers().clone();
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        GZIP
    );
    let head = app
        .dispatch(
            Request::head(&url)
                .header(ACCEPT_ENCODING, "gzip")
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(head.headers(), &get);
    assert!(
        head.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    let response = app
        .dispatch(
            Request::get(&url)
                .header(ACCEPT_ENCODING, "gzip")
                .header(IF_NONE_MATCH, format!("W/{}", gzip.to_str().unwrap()))
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(response.headers()[ETAG], gzip);
    assert!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    for (tag, status) in [
        (&gzip, StatusCode::OK),
        (&identity, StatusCode::NOT_MODIFIED),
    ] {
        let response = app
            .dispatch(
                Request::get(&url)
                    .header(ACCEPT_ENCODING, "gzip;Q=0, *;q=1")
                    .header(IF_NONE_MATCH, tag)
                    .body(())
                    .unwrap(),
            )
            .await;
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()[ETAG], identity);
        assert!(!response.headers().contains_key(CONTENT_ENCODING));
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            body.as_ref(),
            if status == StatusCode::OK {
                &b"abc"[..]
            } else {
                b""
            }
        );
    }
    let response = app
        .dispatch(
            Request::get(&url)
                .header(ACCEPT_ENCODING, "gzip;q=0, identity;q=0")
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
}

#[derive(Clone, Copy, PartialEq)]
struct User(u8);

fn authorize(req: &Request<()>, id: &str) -> bool {
    req.extensions().get::<User>() == Some(&User(1)) && id != "denied"
}

#[tokio::test]
async fn downloads_authorize_before_head_and_ranges_and_stream_bounded_chunks() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("object");
    let data: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    fs::write(&file, &data).unwrap();
    let downloads = Downloads::open(root.path()).unwrap();
    let public = tempfile::tempdir().unwrap();
    fs::write(public.path().join("style.css"), b"abc").unwrap();
    fs::write(public.path().join("style.css.gz"), GZIP).unwrap();
    let assets = Assets::load(public.path(), MANIFEST).unwrap();
    let url = assets.url("style.css").unwrap().to_owned();
    let mut builder = AppBuilder::new();
    builder.route(&ASSET, move |req, _| std::future::ready(assets.serve(&req)));
    builder.route(&FILE, move |req, params| {
        let dc = downloads.clone();
        async move { dc.serve(&req, &params.id, authorize).await }
    });
    let app = builder.build().unwrap();
    for method in [http::Method::GET, http::Method::HEAD] {
        let response = app
            .dispatch(
                Request::builder()
                    .method(method)
                    .uri("/private/object")
                    .header(RANGE, "bytes=12-20")
                    .extension(User(2))
                    .body(())
                    .unwrap(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(!response.headers().contains_key(CONTENT_RANGE));
        assert!(
            response
                .headers()
                .get(CONTENT_LENGTH)
                .is_none_or(|value| value == "0")
        );
    }
    let head = app
        .dispatch(
            Request::head("/private/object")
                .header(RANGE, "bytes=12-20")
                .extension(User(1))
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()[CONTENT_LENGTH], "100000");
    assert!(
        head.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    for (range, value, bytes) in [
        ("bytes=12-20", "bytes 12-20/100000", &data[12..21]),
        ("bytes=-1", "bytes 99999-99999/100000", &data[99999..]),
    ] {
        let response = app
            .dispatch(
                Request::get("/private/object")
                    .header(RANGE, range)
                    .extension(User(1))
                    .body(())
                    .unwrap(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[CONTENT_RANGE], value);
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            bytes
        );
    }
    let response = app
        .dispatch(
            Request::get("/private/object")
                .header(RANGE, "bytes=100000-")
                .extension(User(1))
                .body(())
                .unwrap(),
        )
        .await;
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(response.headers()[CONTENT_RANGE], "bytes */100000");
    let mut full = app
        .dispatch(
            Request::get("/private/object")
                .extension(User(1))
                .body(())
                .unwrap(),
        )
        .await
        .into_body();
    let mut n = 0;
    while let Some(frame) = full.frame().await {
        let data_chunk = frame.unwrap().into_data().unwrap();
        assert!(data_chunk.len() <= 16 * 1024);
        assert_eq!(data_chunk, &data[n..n + data_chunk.len()]);
        n += data_chunk.len();
    }
    assert_eq!(n, data.len());
    let mut slow = app
        .dispatch(
            Request::get("/private/object")
                .extension(User(1))
                .body(())
                .unwrap(),
        )
        .await
        .into_body();
    assert!(
        slow.frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .len()
            <= 16 * 1024
    );
    drop(slow);
    assert_eq!(
        app.dispatch(Request::get(&url).body(()).unwrap())
            .await
            .status(),
        StatusCode::OK
    );
    for path in ["/assets/object".into(), url.replace("style.css", "object")] {
        assert_eq!(
            app.dispatch(Request::get(path).body(()).unwrap())
                .await
                .status(),
            StatusCode::NOT_FOUND
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn private_handles_refuse_symlinks_and_storage_ids_are_not_paths() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("link")).unwrap();
    let downloads = Downloads::open(root.path()).unwrap();
    for id in ["link", "../outside", ".", "/etc/passwd", "nested/file"] {
        assert_eq!(
            downloads
                .serve(&Request::new(()), id, |_, _| true)
                .await
                .status(),
            StatusCode::NOT_FOUND
        );
    }
}
