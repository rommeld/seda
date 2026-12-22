use seda_writer::{WriteError, Writer};

async fn reply(writer: Writer) -> Result<(), WriteError> {
    writer.html("first".into()).await?;
    writer.html("second".into()).await
}

fn main() {}
