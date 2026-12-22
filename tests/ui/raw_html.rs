use seda::Writer;

async fn reply(writer: Writer, untrusted: String) {
    let _ = writer.html(untrusted).await;
}

fn main() {}
