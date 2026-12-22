use std::sync::Arc;

#[derive(Clone)]
pub(super) struct Repository(Arc<[Room]>);

impl Repository {
    pub(super) fn new(rooms: Vec<Room>) -> Self {
        Self(rooms.into())
    }

    pub(super) fn rooms(&self) -> &[Room] {
        &self.0
    }

    pub(super) fn room(&self, id: u64) -> Option<&Room> {
        self.rooms().iter().find(|room| room.id == id)
    }
}

#[derive(Clone, Copy)]
pub(super) enum State {
    Queued,
    Streaming,
    Complete,
    Failed,
}

pub(super) struct Message {
    pub sequence: u64,
    pub author: &'static str,
    pub body: String,
    pub state: State,
}

pub(super) struct Room {
    pub id: u64,
    pub messages: Vec<Message>,
}

pub(super) fn fixtures() -> Repository {
    let welcome = |id| Message {
        sequence: 1,
        author: "System",
        body: format!("Welcome to room {id}!"),
        state: State::Complete,
    };
    let mut messages = vec![welcome(43)];
    for (sequence, state) in [
        (2, State::Queued),
        (3, State::Streaming),
        (4, State::Failed),
    ] {
        messages.push(Message {
            sequence,
            author: "Fixture agent",
            body: "Example message".into(),
            state,
        });
    }
    Repository::new(vec![
        Room {
            id: 42,
            messages: vec![welcome(42)],
        },
        Room { id: 43, messages },
    ])
}
