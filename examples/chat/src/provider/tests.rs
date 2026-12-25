use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn exchange(status: u16, body: &str) -> (Result<()>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Provider::Ollama(
        reqwest::Client::builder().no_proxy().build().unwrap(),
        listener.local_addr().unwrap(),
    );
    let prompt = Prompt {
        identity: (42, 3, 1),
        version: 1,
        model: "fixture".into(),
        instructions: "short".into(),
        history: vec!["Alice: hi".into()],
    };
    let (tx, mut rx) = mpsc::channel(4);
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"}") {
            assert!(socket.read_buf(&mut request).await.unwrap() > 0);
        }
        let request = String::from_utf8(request).unwrap();
        assert!(request.starts_with("POST /api/chat "));
        let data: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(data["messages"][0]["role"], "system");
        assert_eq!(data["messages"][1]["content"], "Alice: hi");
        let header = format!(
            "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        socket.write_all(header.as_bytes()).await.unwrap();
        let split = body.find('世').map_or(0, |i| i + 1);
        let (first, last) = body.as_bytes().split_at(split);
        socket.write_all(first).await.unwrap();
        tokio::task::yield_now().await;
        socket.write_all(last).await.unwrap();
    };
    let (result, ()) = tokio::join!(provider.stream(prompt, tx), server);
    let mut output = String::new();
    while let Some(text) = rx.recv().await {
        output.push_str(&text);
    }
    (result, output)
}

#[tokio::test]
async fn ollama_stream_contract() {
    let text =
        r#"{"done":false,"message":{"content":"世界","thinking":"private","tool_calls":[{}]}}"#;
    let stop = r#"{"done":true,"done_reason":"stop"}"#;
    let stream = format!("{text}\n{text}\n{stop}\n");
    assert_eq!(exchange(200, &stream).await, (Ok(()), "世界世界".into()));
    assert_eq!(exchange(200, text).await.0, Err(Failure::Eof));
    assert_eq!(
        exchange(200, &stream.replace("stop", "length")).await.0,
        Err(Failure::Length)
    );
    assert_eq!(exchange(200, "bad\n").await.0, Err(Failure::Malformed));
    assert_eq!(
        exchange(200, r#"{"error":"private"}"#).await.0,
        Err(Failure::Remote)
    );
    assert_eq!(
        exchange(200, &"a".repeat(RECORD + 1)).await.0,
        Err(Failure::Limit)
    );
    assert_eq!(
        exchange(200, &text.replace("世界", &"x".repeat(OUTPUT + 1)))
            .await
            .0,
        Err(Failure::Limit)
    );
    assert_eq!(exchange(404, "").await.0, Err(Failure::Unavailable));
    assert_eq!(exchange(503, "").await.0, Err(Failure::Http));
}
