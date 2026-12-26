use seda::{
    WriteError,
    relay::{Limits, Policy, Relay, Subscription},
};
use std::{fmt, str::FromStr, sync::Mutex};

#[derive(Clone, Copy)]
pub struct TaskId(pub u32);
impl FromStr for TaskId {
    type Err = std::num::ParseIntError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}
impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

pub const LABELS: [&str; 3] = [
    "Outline the next issue",
    "Review \"Ink & Paper\" <proofs>",
    "Send the final edition",
];

#[derive(Clone, Copy, Default)]
pub struct Snapshot {
    pub revision: u64,
    pub done: [bool; LABELS.len()],
}

pub struct Board {
    state: Mutex<Snapshot>,
    pub changes: Relay<u64>,
}
impl Default for Board {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            changes: Relay::new(std::mem::size_of_val),
        }
    }
}
impl Board {
    pub fn snapshot(&self) -> Snapshot {
        *self.state.lock().expect("board")
    }
    pub fn subscribe(&self) -> Subscription<u64> {
        self.changes
            .subscribe(
                &["tasks"],
                Limits {
                    policy: Policy::DropOldest,
                    items: 1,
                    bytes: 64,
                },
            )
            .expect("valid topic")
    }
    pub fn set(&self, id: TaskId, desired: bool) -> Result<(), WriteError> {
        let revision = {
            let mut state = self.state.lock().expect("board");
            let done = state
                .done
                .get_mut((id.0 as usize).wrapping_sub(1))
                .ok_or(WriteError::Public(http::StatusCode::NOT_FOUND))?;
            if *done == desired {
                return Ok(());
            }
            *done = desired;
            state.revision += 1;
            state.revision
        };
        let recipients = self
            .changes
            .publish("tasks", revision)
            .expect("valid topic");
        tracing::info!(revision, recipients, "board publication");
        Ok(())
    }
}
