use seda_writer::{Html, WriteError, Writer};

async fn reply(writer: Writer) -> Result<(), WriteError> {
    let _stream = writer.start_sse().await?;
    writer.html(Html::text("second")).await
}

fn main() {}
