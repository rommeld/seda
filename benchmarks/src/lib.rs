use std::time::Duration;

pub const PAGE: &str = "text/html; charset=utf-8";
pub const SSE: &str = "text/event-stream";
pub const COMMENT: &str = "ready";
pub const CADENCE: Duration = Duration::from_millis(10);
pub const LIVE_EVENTS: usize = 4;
pub const SLOW_EVENTS: usize = 400;

pub fn room(room: u64) -> String {
    format!("<!doctype html><title>Room {room}</title><h1>Room {room}</h1>")
}

pub fn message(sequence: usize, slow: bool) -> String {
    if slow {
        format!("{sequence:08000}")
    } else {
        format!("message {sequence}")
    }
}
