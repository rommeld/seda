use seda::route;

route!(BAD, GET, "/%2F", {});
route!(DUP, GET, "/{id}/{id}", DupParams { id: u32 });
route!(TAIL, GET, "/{*path}/more", TailParams { path: String });

fn main() {}
