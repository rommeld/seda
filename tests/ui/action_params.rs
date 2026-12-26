use seda::route;

route!(SET, POST, "/board/tasks/{task}", { task: u32 });
route!(SHOW, GET, "/rooms/{room}", { room: u32 });

fn main() {
    let _ = SET.action(&ShowParams { room: 42 });
}
