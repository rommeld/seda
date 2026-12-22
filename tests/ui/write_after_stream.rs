use seda_writer::{WriteError, Writer};

async fn reply(writer: Writer) -> Result<(), WriteError> {
    let _stream = writer.start_sse().await?;
    writer.html("second".into()).await
}

fn main() {}
