use http::{Request, Response};
use seda::{AppBuilder, route};

route!(SHOW, GET, "/rooms/{room}", { room: u64 });
route!(SEND, POST, "/rooms/{room}/messages", { room: u64 });

async fn send(_: Request<()>, _: SendParams) -> Response<String> {
    Response::default()
}

fn main() {
    AppBuilder::<()>::new().route(&SHOW, send);
}
