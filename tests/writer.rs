use std::{sync::Arc, time::Duration};

use http::{Request, StatusCode};
use seda::writer::{Body, Coordinator, HandoffError, WriteError, Writer, exchange};
use seda::{Html, route};
use tokio::{sync::Barrier, time::timeout};

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(SEND, POST, "/rooms/{room}/messages", { room: u64 });
route!(LIVE, GET, "/rooms/{room}/live", { room: u64 });

async fn room(_: Request<()>, params: ShowParams, writer: Writer) -> Result<(), WriteError> {
    writer
        .html(Html::from_maud(
            maud::html! { h1 { "Room " (params.room) } },
        ))
        .await
}

async fn command(req: Request<()>, params: SendParams, writer: Writer) -> Result<(), WriteError> {
    writer
        .text(StatusCode::ACCEPTED, format!("queued for {}", params.room))
        .await?;
    let work = req.extensions().get::<Arc<Barrier>>().unwrap();
    timeout(Duration::from_secs(2), work.wait()).await.unwrap();
    Ok(())
}

async fn live(_: Request<()>, params: LiveParams, writer: Writer) -> Result<(), WriteError> {
    let mut stream = writer.start_sse().await?;
    stream.comment("ready").await?;
    stream.event(&format!("room {}", params.room)).await?;
    stream.finish().await
}

async fn receive(coordinator: Coordinator) -> Result<http::Response<Body>, HandoffError> {
    timeout(Duration::from_secs(1), coordinator.receive())
        .await
        .unwrap()
}

#[tokio::test]
async fn hands_off_html_in_one_response() {
    let (head, writer) = exchange();
    room(Request::new(()), ShowParams { room: 42 }, writer)
        .await
        .unwrap();
    let response = receive(head).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/html; charset=utf-8"
    );
    assert!(matches!(response.into_body(), Body::Full(html) if html == "<h1>Room 42</h1>"));
}

#[tokio::test]
async fn distinguishes_missing_and_failed_writes_without_waiting_for_a_response() {
    async fn no_reply(_: Request<()>, _: ShowParams, _: Writer) -> Result<(), WriteError> {
        Ok(())
    }

    let (head, writer) = exchange();
    no_reply(Request::new(()), ShowParams { room: 42 }, writer)
        .await
        .unwrap();
    assert_eq!(receive(head).await.unwrap_err(), HandoffError::Missing);

    let (head, writer) = exchange();
    drop(writer.html(Html::text("never polled")));
    assert_eq!(receive(head).await.unwrap_err(), HandoffError::Missing);

    let (head, writer) = exchange();
    let failure = writer
        .html(Html::text(&"a".repeat(1024 * 1024 + 1)))
        .await
        .unwrap_err();
    assert_eq!(failure, WriteError::TooLarge);
    assert_eq!(
        receive(head).await.unwrap_err(),
        HandoffError::Failed(failure)
    );

    let (head, writer) = exchange();
    drop(head);
    assert_eq!(writer.html(Html::default()).await, Err(WriteError::Closed));
}

#[tokio::test]
async fn acknowledgment_precedes_bounded_work() {
    let (head, writer) = exchange();
    let gate = Arc::new(Barrier::new(2));
    let request = Request::post("/rooms/42/messages")
        .extension(gate.clone())
        .body(())
        .unwrap();
    let handler = tokio::spawn(command(request, SendParams { room: 42 }, writer));
    let response = receive(head).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(matches!(response.into_body(), Body::Full(text) if text == "queued for 42"));
    assert!(!handler.is_finished());
    timeout(Duration::from_secs(1), gate.wait()).await.unwrap();
    handler.await.unwrap().unwrap();
}

#[tokio::test]
async fn stream_ends_only_on_explicit_finish() {
    let (head, writer) = exchange();
    let handler = tokio::spawn(live(Request::new(()), LiveParams { room: 42 }, writer));
    let response = receive(head).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let Body::Events(mut events) = response.into_body() else {
        panic!()
    };
    assert_eq!(events.next().await.unwrap().unwrap(), ": ready\n\n");
    assert_eq!(events.next().await.unwrap().unwrap(), "data: room 42\n\n");
    assert!(events.next().await.unwrap().is_none());
    assert!(events.next().await.unwrap().is_none());
    handler.await.unwrap().unwrap();

    let (head, writer) = exchange();
    let mut stream = writer.start_sse().await.unwrap();
    let Body::Events(mut events) = receive(head).await.unwrap().into_body() else {
        panic!()
    };
    assert_eq!(stream.event("a\nb").await, Err(WriteError::InvalidLine));
    assert_eq!(
        stream.comment(&"x".repeat(8192)).await,
        Err(WriteError::TooLarge)
    );
    drop(stream);
    assert!(events.next().await.is_err());
}

#[tokio::test]
async fn dropping_a_full_body_wakes_the_blocked_sender() {
    let (head, writer) = exchange();
    let mut stream = writer.start_sse().await.unwrap();
    let response = receive(head).await.unwrap();
    for _ in 0..4 {
        stream.event("queued").await.unwrap();
    }
    let blocked = stream.event("waiting");
    tokio::pin!(blocked);
    assert!(
        timeout(Duration::from_millis(10), &mut blocked)
            .await
            .is_err()
    );
    drop(response);
    assert_eq!(
        timeout(Duration::from_secs(1), blocked).await.unwrap(),
        Err(WriteError::Closed)
    );
}

#[tokio::test]
async fn encoded_events_cross_frames_without_changing_bytes() {
    let (head, writer) = exchange();
    let mut stream = writer.start_sse().await.unwrap();
    let Body::Events(mut body) = receive(head).await.unwrap().into_body() else {
        panic!()
    };
    assert_eq!(
        stream.encoded_event("data: a\n\ndata: b\n\n").await,
        Err(WriteError::InvalidLine)
    );
    let event = format!("event: snapshot\ndata: {}\n\n", "é".repeat(17000));
    let (sent, received) = tokio::join!(
        async {
            stream.encoded_event(&event).await.unwrap();
            stream.finish().await
        },
        async {
            let mut text = String::new();
            while let Some(frame) = body.next().await.unwrap() {
                assert!(frame.len() <= 8192);
                text.push_str(&frame);
            }
            text
        }
    );
    sent.unwrap();
    assert_eq!(received, event);

    let (head, writer) = exchange();
    let mut stream = writer.start_sse().await.unwrap();
    let response = receive(head).await.unwrap();
    let send = stream.encoded_event(&event);
    tokio::pin!(send);
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(send.as_mut().poll(cx).is_pending()))
            .await
    );
    drop(response);
    assert_eq!(
        timeout(Duration::from_secs(1), send).await.unwrap(),
        Err(WriteError::Closed)
    );
}
