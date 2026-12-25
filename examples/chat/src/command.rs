use sha2::{Digest, Sha256};

pub const ACTION: &str = "send";

pub struct SendMessage<'a> {
    pub room: i64,
    pub human: i64,
    pub key: &'a str,
    pub text: &'a str,
    targets: Vec<i64>,
}

#[derive(Debug)]
pub enum Invalid {
    Key,
    TooLarge,
    Draft(&'static str),
}

impl<'a> SendMessage<'a> {
    pub fn validate(
        room: i64,
        human: i64,
        key: &'a str,
        text: &'a str,
        mut targets: Vec<i64>,
        enabled: &[i64],
    ) -> Result<Self, Invalid> {
        if key.len() != 32 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Invalid::Key);
        }
        if text.len() > 4096 {
            return Err(Invalid::TooLarge);
        }
        if text.trim().is_empty() {
            return Err(Invalid::Draft("Enter a message."));
        }
        targets.sort_unstable();
        targets.dedup();
        if targets == [0] {
            targets.clear();
        }
        if targets.len() > 1 || targets.iter().any(|id| !enabled.contains(id)) {
            return Err(Invalid::Draft("Agent unavailable."));
        }
        Ok(Self {
            room,
            human,
            key,
            text,
            targets,
        })
    }

    pub fn targets(&self) -> &[i64] {
        &self.targets
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update((self.text.len() as u64).to_be_bytes());
        hash.update(self.text.as_bytes());
        for id in &self.targets {
            hash.update(id.to_be_bytes());
        }
        hash.finalize().into()
    }
}

#[test]
fn payload_and_command_identity_are_independent() {
    let a = "a".repeat(32);
    let b = "b".repeat(32);
    let command = |key, text, ids| SendMessage::validate(42, 1, key, text, ids, &[7, 2]).unwrap();
    assert!(SendMessage::validate(42, 1, &a, "hi", vec![7, 2], &[7, 2]).is_err());
    let first = command(&a, "hi", vec![7, 7]);
    let second = command(&b, "hi", vec![7]);
    assert_ne!(first.key, second.key);
    assert_eq!(first.digest(), second.digest());
    assert_ne!(first.digest(), command(&a, "hi ", vec![7]).digest());
    assert_ne!(first.digest(), command(&a, "hi", vec![2]).digest());
}
