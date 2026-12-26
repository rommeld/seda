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
    expires: tokio::time::Instant,
}

#[derive(Clone, Default)]
pub struct Sessions(Arc<Mutex<HashMap<String, Session>>>);

fn cookie(headers: &HeaderMap) -> Option<&str> {
    if headers
        .get_all(header::COOKIE)
        .iter()
        .any(|v| v.to_str().is_err())
    {
        return None;
    }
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
            .filter(|s| s.expires > tokio::time::Instant::now())
            .ok_or(WriteError::Public(StatusCode::UNAUTHORIZED))
    }

    pub fn login(&self, headers: &HeaderMap, human: i64) -> String {
        let id = token();
        let mut sessions = self.0.lock().expect("sessions");
        let now = tokio::time::Instant::now();
        sessions.retain(|_, s| s.expires > now);
        if let Some(old) = cookie(headers) {
            sessions.remove(old);
        }
        sessions.insert(
            id.clone(),
            Session {
                human,
                csrf: token(),
                expires: now + std::time::Duration::from_secs(3600),
            },
        );
        format!("chat={id}; HttpOnly; SameSite=Strict; Path=/")
    }
}

#[tokio::test(start_paused = true)]
async fn rotation_and_expiry_are_session_scoped() {
    let sessions = Sessions::default();
    let issue = |headers: &HeaderMap| {
        let mut next = HeaderMap::new();
        next.insert(
            header::COOKIE,
            sessions
                .login(headers, 2)
                .split(';')
                .next()
                .expect("cookie")
                .parse()
                .expect("cookie header"),
        );
        next
    };
    let old = issue(&HeaderMap::new());
    let csrf = sessions.require(&old).expect("first").csrf;
    let rotated = issue(&old);
    assert!(sessions.require(&old).is_err());
    assert_ne!(sessions.require(&rotated).expect("rotated").csrf, csrf);
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    let other = issue(&HeaderMap::new());
    tokio::time::advance(std::time::Duration::from_secs(3540)).await;
    assert!(sessions.require(&rotated).is_err());
    assert!(sessions.require(&other).is_ok());
}
