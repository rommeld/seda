use std::time::Duration;

pub const PAGE: &str = "text/html; charset=utf-8";
pub const SSE: &str = "text/event-stream";
pub const COMMENT: &str = "ready";
pub const CADENCE: Duration = Duration::from_millis(10);
pub const LIVE_EVENTS: usize = 4;
pub const SLOW_EVENTS: usize = 400;

pub fn room(room: u64) -> String {
    use std::fmt::Write;
    let mut html = format!("<!doctype html><title>Room {room}</title><h1>Room {room}</h1>");
    for i in 1..=rows() {
        if board() {
            write!(html,"<form action='/board/tasks/{i}' method='post'><label><input type='checkbox' name='done'>Task {i}</label></form>").expect("string");
        } else {
            write!(html,"<li id='message-42-{i}'><strong>Alice</strong><p>Message {i}</p><small>Human</small><span>Complete</span></li>").expect("string");
        }
    }
    html
}

fn board() -> bool {
    static BOARD: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| std::env::var("SEDA_CASE").as_deref() == Ok("board"));
    *BOARD
}

fn rows() -> usize {
    static ROWS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        if std::env::var("SEDA_ROWS").as_deref() == Ok("50") {
            50
        } else {
            0
        }
    });
    *ROWS
}

pub fn message(sequence: usize, slow: bool) -> String {
    if slow {
        format!("{sequence:08000}")
    } else if board() {
        format!("<output>{sequence} complete</output>")
    } else {
        format!("message {sequence}")
    }
}
