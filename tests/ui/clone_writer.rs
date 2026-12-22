use seda_writer::Writer;

fn duplicate(writer: Writer) {
    let _ = writer.clone();
}

fn main() {}
