use seda::route;

route!(SHOW, GET, "/rooms/{id}", ShowParams { room: u32 });
route!(LIST, GET, "/rooms/{id}", {});
route!(PAGE, GET, "/rooms", PageParams { id: u32 });

fn main() {}
