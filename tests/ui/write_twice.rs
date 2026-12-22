use seda_writer::{Html, WriteError, Writer};

async fn reply(writer: Writer) -> Result<(), WriteError> {
    writer.html(Html::text("first")).await?;
    writer.html(Html::text("second")).await
}

fn main() {}
