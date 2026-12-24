use crate::command::{ACTION, SendMessage};
use crate::telemetry::{Notice, Timer};
use sqlx::{
    SqliteConnection, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
};
use std::time::Instant;
use std::{
    collections::{HashMap, hash_map::Entry},
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Clone, Default)]
struct Revisions(Arc<Mutex<HashMap<i64, Channel>>>);

struct Channel {
    sender: watch::Sender<Option<Notice>>,
    readers: usize,
}

pub struct Subscription {
    revisions: Revisions,
    room: i64,
    pub revision: watch::Receiver<Option<Notice>>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut channels = self.revisions.0.lock().expect("revision channels");
        if let Entry::Occupied(mut entry) = channels.entry(self.room) {
            let channel = entry.get_mut();
            channel.readers -= 1;
            tracing::info!(target:"seda.metrics",metric="chat.subscribers",delta=-1_i64);
            if channel.readers == 0 {
                tracing::info!(target:"seda.metrics",metric="chat.subjects",delta=-1_i64);
                entry.remove();
            }
        }
    }
}

impl Revisions {
    fn subscribe(&self, room: i64) -> Subscription {
        let mut channels = self.0.lock().expect("revision channels");
        let channel = channels.entry(room).or_insert_with(|| Channel {
            sender: watch::channel(None).0,
            readers: 0,
        });
        if channel.readers == 0 {
            tracing::info!(target:"seda.metrics",metric="chat.subjects",delta=1_i64);
        }
        channel.readers += 1;
        tracing::info!(target:"seda.metrics",metric="chat.subscribers",delta=1_i64);
        Subscription {
            revisions: self.clone(),
            room,
            revision: channel.sender.subscribe(),
        }
    }

    fn publish(&self, room: i64, notice: Notice) {
        let _timer = Timer::new("chat.publish.duration", "watch");
        let channels = self.0.lock().expect("revision channels");
        let kind = if let Some(channel) = channels.get(&room) {
            if channel.sender.send_if_modified(|current| {
                if current
                    .as_ref()
                    .is_some_and(|old| notice.revision <= old.revision)
                {
                    return false;
                }
                *current = Some(notice);
                true
            }) {
                "published"
            } else {
                "superseded"
            }
        } else {
            "no_subscribers"
        };
        tracing::info!(target:"seda.metrics",metric="chat.publications",kind,count=1_u64);
    }
}

#[derive(Clone)]
pub struct Repository {
    pub(crate) pool: SqlitePool,
    changes: Revisions,
    #[cfg(test)]
    pub before_snapshot: Option<Gate>,
    #[cfg(test)]
    pub before_commit: Option<Gate>,
    #[cfg(test)]
    pub after_commit: Option<Gate>,
}

#[cfg(test)]
#[derive(Default, Clone)]
pub struct Gate {
    pub reached: std::sync::Arc<tokio::sync::Notify>,
    pub resume: std::sync::Arc<tokio::sync::Notify>,
}
#[cfg(test)]
impl Gate {
    pub async fn pause(&self) {
        self.reached.notify_one();
        self.resume.notified().await;
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("room unavailable")]
    Denied,
    #[error("submission key reused")]
    Conflict,
    #[error("agent unavailable")]
    Agent,
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct Accepted {
    pub sequence: i64,
    pub revision: i64,
}

#[derive(sqlx::FromRow)]
struct Receipt {
    action: String,
    digest: Vec<u8>,
    #[sqlx(flatten)]
    accepted: Accepted,
}

#[derive(sqlx::FromRow)]
pub struct Message {
    pub sequence: i64,
    pub author: String,
    pub body: String,
    pub state: String,
}
pub struct Room {
    pub id: i64,
    pub revision: i64,
    pub messages: Vec<Message>,
}

async fn member(db: &mut SqliteConnection, room: i64, human: i64) -> Result<(), Error> {
    sqlx::query("SELECT 1 FROM members WHERE room=? AND human=?")
        .bind(room)
        .bind(human)
        .fetch_optional(db)
        .await?
        .ok_or(Error::Denied)?;
    Ok(())
}

impl Repository {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .pragma("recursive_triggers", "ON")
            .journal_mode(SqliteJournalMode::Wal);
        let pool = SqlitePool::connect_with(options).await?;
        sqlx::migrate!().run(&pool).await?;
        Ok(Self {
            pool,
            changes: Revisions::default(),
            #[cfg(test)]
            before_snapshot: None,
            #[cfg(test)]
            before_commit: None,
            #[cfg(test)]
            after_commit: None,
        })
    }

    pub async fn rooms(&self, human: i64) -> Result<Vec<i64>, Error> {
        Ok(
            sqlx::query_scalar("SELECT room FROM members WHERE human=? ORDER BY room")
                .bind(human)
                .fetch_all(&self.pool)
                .await?,
        )
    }

    pub async fn authorize(&self, room: i64, human: i64) -> Result<(), Error> {
        member(&mut *self.pool.acquire().await?, room, human).await
    }

    pub fn subscribe(&self, room: i64) -> Subscription {
        self.changes.subscribe(room)
    }

    #[cfg(test)]
    pub fn subscribers(&self, room: i64) -> usize {
        self.changes
            .0
            .lock()
            .unwrap()
            .get(&room)
            .map_or(0, |channel| channel.readers)
    }

    pub async fn room(&self, id: i64, human: i64) -> Result<Room, Error> {
        self.snapshot(id, human, "page").await
    }

    #[tracing::instrument(name = "chat.snapshot", skip_all, fields(kind))]
    pub async fn snapshot(&self, id: i64, human: i64, kind: &'static str) -> Result<Room, Error> {
        let _timer = Timer::new("chat.snapshot.duration", kind);
        let mut tx = self.pool.begin().await?;
        member(&mut tx, id, human).await?;
        let revision = sqlx::query_scalar("SELECT revision FROM rooms WHERE id=?")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        let messages = sqlx::query_as(
            "SELECT sequence,author,body,state FROM timeline WHERE room=? ORDER BY sequence",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        tracing::info!(target:"seda.metrics",metric="chat.snapshot.messages",kind,value=messages.len() as f64);
        Ok(Room {
            id,
            revision,
            messages,
        })
    }

    #[tracing::instrument(name = "chat.command", skip_all)]
    pub async fn send(&self, cmd: &SendMessage<'_>) -> Result<Accepted, Error> {
        let start = Instant::now();
        let mut attempt = Timer::new("chat.write.duration", "rollback");
        let digest = cmd.digest();
        let wait = Timer::new("chat.database.wait.duration", "write");
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        drop(wait);
        member(&mut tx, cmd.room, cmd.human).await?;
        let receipt = sqlx::query_as::<_, Receipt>(
            "SELECT action, digest, sequence, revision FROM receipts
             WHERE room=? AND human=? AND submission_key=?",
        )
        .bind(cmd.room)
        .bind(cmd.human)
        .bind(cmd.key)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(receipt) = receipt {
            tx.rollback().await?;
            return if receipt.action == ACTION && receipt.digest == digest {
                attempt.kind = "replay";
                Ok(receipt.accepted)
            } else {
                attempt.kind = "conflict";
                Err(Error::Conflict)
            };
        }
        let mutation = Timer::new("chat.mutation.duration", "write");
        let count = 1 + cmd.targets().len() as i64;
        let accepted: Accepted = sqlx::query_as(
            "UPDATE rooms SET next_sequence=next_sequence+?1, revision=revision+1
             WHERE id=?2 RETURNING next_sequence-?1 AS sequence, revision",
        )
        .bind(count)
        .bind(cmd.room)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO messages(room,sequence,human,body,state) VALUES(?,?,?,?,'Complete')",
        )
        .bind(cmd.room)
        .bind(accepted.sequence)
        .bind(cmd.human)
        .bind(cmd.text)
        .execute(&mut *tx)
        .await?;
        for (index, agent) in cmd.targets().iter().enumerate() {
            reserve(
                &mut tx,
                cmd,
                accepted.sequence,
                *agent,
                accepted.sequence + 1 + index as i64,
            )
            .await?;
        }
        sqlx::query(
            "INSERT INTO receipts(room,human,submission_key,action,digest,sequence,revision)
             VALUES(?,?,?,?,?,?,?)",
        )
        .bind(cmd.room)
        .bind(cmd.human)
        .bind(cmd.key)
        .bind(ACTION)
        .bind(digest.as_slice())
        .bind(accepted.sequence)
        .bind(accepted.revision)
        .execute(&mut *tx)
        .await?;
        #[cfg(test)]
        if let Some(gate) = &self.before_commit {
            gate.pause().await;
        }
        tx.commit().await?;
        let notice = Notice::new(accepted.revision);
        drop(mutation);
        attempt.kind = "commit";
        tracing::info!(target:"seda.metrics",metric="chat.message.commit.duration",value=notice.at.duration_since(start).as_secs_f64());
        self.changes.publish(cmd.room, notice);
        #[cfg(test)]
        if let Some(gate) = &self.after_commit {
            gate.pause().await;
        }
        Ok(accepted)
    }
}

async fn reserve(
    db: &mut SqliteConnection,
    cmd: &SendMessage<'_>,
    trigger: i64,
    agent: i64,
    output: i64,
) -> Result<(), Error> {
    let result = sqlx::query(
        "INSERT INTO messages(room,sequence,agent,body,state)
        SELECT room,?,id,'','Queued' FROM agents WHERE room=? AND id=? AND enabled=1",
    )
    .bind(output)
    .bind(cmd.room)
    .bind(agent)
    .execute(&mut *db)
    .await?;
    if result.rows_affected() != 1 {
        return Err(Error::Agent);
    }
    sqlx::query(
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,version,config)
        SELECT room,?,id,?,?,version,config FROM agents WHERE room=? AND id=?",
    )
    .bind(output)
    .bind(trigger)
    .bind(cmd.human)
    .bind(cmd.room)
    .bind(agent)
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "INSERT INTO run_inputs(room,output,ordinal,sequence,speaker)
        SELECT room,?,row_number() OVER (ORDER BY sequence),sequence,author FROM timeline
        WHERE room=? AND state='Complete' AND sequence<=?",
    )
    .bind(output)
    .bind(cmd.room)
    .bind(trigger)
    .execute(db)
    .await?;
    Ok(())
}

#[tokio::test]
async fn watchers_see_only_new_commits_in_their_room() {
    use crate::storage_tests::{KEY, database};
    let (_file, repo) = database().await;
    let mut fast = repo.subscribe(42);
    let mut slow = repo.subscribe(42);
    let other = repo.subscribe(43);
    assert_eq!(repo.subscribers(42), 2);
    let mut gated = repo.clone();
    let gate = Gate::default();
    gated.before_commit = Some(gate.clone());
    let command = SendMessage::validate(42, 1, KEY, "first", vec![], &[]).unwrap();
    let (result, ()) = tokio::join!(gated.send(&command), async {
        gate.reached.notified().await;
        assert!(!fast.revision.has_changed().unwrap());
        assert!(!slow.revision.has_changed().unwrap());
        assert_eq!(repo.room(42, 1).await.unwrap().revision, 0);
        gate.resume.notify_one();
    });
    let first = result.unwrap();
    assert_eq!(
        fast.revision.borrow_and_update().as_ref().unwrap().revision,
        first.revision
    );
    assert_eq!(repo.send(&command).await.unwrap(), first);
    let conflict = SendMessage::validate(42, 1, KEY, "conflict", vec![], &[]).unwrap();
    assert!(matches!(repo.send(&conflict).await, Err(Error::Conflict)));
    sqlx::query(
        "CREATE TRIGGER fail AFTER INSERT ON receipts BEGIN SELECT RAISE(ABORT,'rollback'); END",
    )
    .execute(&repo.pool)
    .await
    .unwrap();
    let key = "b".repeat(32);
    let second = SendMessage::validate(42, 1, &key, "second", vec![], &[]).unwrap();
    assert!(matches!(repo.send(&second).await, Err(Error::Database(_))));
    assert!(!fast.revision.has_changed().unwrap());
    sqlx::query("DROP TRIGGER fail")
        .execute(&repo.pool)
        .await
        .unwrap();
    let second = repo.send(&second).await.unwrap();
    assert_eq!(
        slow.revision.borrow_and_update().as_ref().unwrap().revision,
        second.revision
    );
    let snapshot = repo.room(42, 2).await.unwrap();
    assert_eq!(snapshot.revision, second.revision);
    assert_eq!(
        snapshot
            .messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    repo.changes.publish(42, Notice::new(first.revision));
    assert!(!slow.revision.has_changed().unwrap());
    assert!(!other.revision.has_changed().unwrap());
    drop(fast);
    assert_eq!(repo.subscribers(42), 1);
    drop(slow);
    assert!(!repo.changes.0.lock().unwrap().contains_key(&42));
}
