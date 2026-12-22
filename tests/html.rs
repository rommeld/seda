use http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use maud::html;
use scraper::{Html as Dom, Selector};
use seda::{AppBuilder, Html, route};

route!(POST, POST, "/preview/{room}", { room: String });

#[tokio::test]
async fn html_preserves_its_status_and_escapes_text_and_attributes_once() {
    let untrusted = "\" data-on:click=\"no </script><svg> &";
    let action = POST
        .action(&PostParams {
            room: "snow 雪".into(),
        })
        .unwrap();
    assert_eq!(action.method, Method::POST);
    assert_eq!(action.url, "/preview/snow%20%E9%9B%AA");
    for room in ["../escape", "javascript:alert(1)/other"] {
        assert!(POST.action(&PostParams { room: room.into() }).is_err());
    }
    let nested = Html::from_maud(html! { em { (Html::text(untrusted)) } });
    let page = Html::from_maud(
        html! { form method=(action.method.as_str()) action=(action.url) title=(untrusted) { (nested) } },
    );
    let mut builder = AppBuilder::new();
    builder.writer_route(&POST, move |_, _, writer| {
        writer.html_status(StatusCode::UNPROCESSABLE_ENTITY, page.clone())
    });
    let reply = builder
        .build()
        .unwrap()
        .dispatch(Request::post("/preview/x").body(()).unwrap())
        .await;
    assert_eq!(reply.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(reply.headers()["content-type"], "text/html; charset=utf-8");
    let output = reply.into_body().collect().await.unwrap().to_bytes();
    let dom = Dom::parse_fragment(std::str::from_utf8(&output).unwrap());
    let select = |value| Selector::parse(value).unwrap();
    let form = dom.select(&select("form")).next().unwrap();
    assert_eq!(form.attr("title"), Some(untrusted));
    assert_eq!(form.value().attrs().count(), 3);
    assert_eq!(form.attr("action"), Some("/preview/snow%20%E9%9B%AA"));
    assert_eq!(
        dom.select(&select("em"))
            .next()
            .unwrap()
            .text()
            .collect::<String>(),
        untrusted
    );
    assert!(dom.select(&select("script, svg")).next().is_none());
}
