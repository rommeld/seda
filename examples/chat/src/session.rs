use http::{HeaderMap, StatusCode, header};
use seda::WriteError;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

pub fn token() -> String {
    let mut random = [0; 16];
    getrandom::fill(&mut random).expect("OS randomness");
    format!("{:032x}", u128::from_be_bytes(random))
}

#[derive(Clone)]
pub struct Session {
    pub human: i64,
    pub csrf: String,
}

#[derive(Clone, Default)]
pub struct Sessions(Arc<Mutex<HashMap<String, Session>>>);

fn cookie(headers: &HeaderMap) -> Option<&str> {
    let mut ids = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|item| item.trim().strip_prefix("chat="));
    let id = ids.next()?;
    ids.next().is_none().then_some(id)
}

impl Sessions {
    pub fn require(&self, headers: &HeaderMap) -> Result<Session, WriteError> {
        cookie(headers)
            .and_then(|id| self.0.lock().expect("sessions").get(id).cloned())
            .ok_or(WriteError::Public(StatusCode::UNAUTHORIZED))
    }

    #[cfg(any(debug_assertions, test))]
    pub fn login(&self, headers: &HeaderMap, human: i64) -> String {
        let id = token();
        let mut sessions = self.0.lock().expect("sessions");
        if let Some(old) = cookie(headers) {
            sessions.remove(old);
        }
        sessions.insert(
            id.clone(),
            Session {
                human,
                csrf: token(),
            },
        );
        format!("chat={id}; HttpOnly; SameSite=Strict; Path=/")
    }
}
