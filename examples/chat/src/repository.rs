use crate::command::{ACTION, SendMessage};
use crate::telemetry::{Notice, Timer};
use crate::worker::{Job, Slots};
use seda::relay::{Limits, Policy, Relay, Subscription};
use sqlx::{
    SqliteConnection, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
};
use std::path::Path;
use std::time::Instant;
mod controls;
pub use controls::Control;

fn subject(room: i64) -> String {
    format!("room.{room}.timeline")
}

#[derive(Clone)]
pub struct Repository {
    pub budgets: Budgets,
    pub wake: tokio::sync::watch::Sender<Option<()>>,
    pub slots: std::sync::Arc<Slots>,
    #[cfg(feature = "browser-tests")]
    pub fake: std::sync::Arc<crate::provider::Fake>,
    pub(crate) pool: SqlitePool,
    pub(crate) changes: Relay<Notice>,
    pub(crate) inbox: Limits,
    #[cfg(test)]
    pub before_snapshot: Option<Gate>,
    #[cfg(test)]
    pub before_commit: Option<Gate>,
    #[cfg(test)]
    pub after_commit: Option<Gate>,
    #[cfg(test)]
    pub idle: std::sync::Arc<tokio::sync::Notify>,
    #[cfg(test)]
    pub claiming: std::sync::Arc<tokio::sync::Notify>,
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
    pub trigger_sequence: Option<i64>,
    pub predecessor: Option<i64>,
    pub owned: bool,
    pub agent: Option<i64>,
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

#[derive(Clone, Copy)]
pub struct Budgets {
    pub user: i64,
    pub room: i64,
    pub provider: i64,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            user: 16,
            room: 16,
            provider: 16,
        }
    }
}

impl Budgets {
    async fn admit(
        self,
        db: &mut SqliteConnection,
        room: i64,
        human: i64,
        count: i64,
    ) -> Result<(), Error> {
        let (all,local,personal):(i64,i64,i64)=sqlx::query_as("SELECT count(*),count(*) FILTER(WHERE room=?),count(*) FILTER(WHERE human=?) FROM runs WHERE status='queued'")
            .bind(room).bind(human).fetch_one(db).await?;
        if all + count > self.provider || local + count > self.room || personal + count > self.user
        {
            tracing::info!(target:"seda.metrics",metric="chat.agent.refused",kind="capacity",count=1_u64);
            return Err(Error::Agent);
        }
        Ok(())
    }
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
            budgets: Default::default(),
            wake: tokio::sync::watch::channel(None).0,
            slots: Default::default(),
            #[cfg(feature = "browser-tests")]
            fake: std::sync::Arc::new(crate::provider::Fake {
                gated: true,
                ..Default::default()
            }),
            pool,
            changes: Relay::new(std::mem::size_of_val),
            inbox: Limits {
                policy: Policy::LatestPerSubject,
                items: 1,
                bytes: 1024,
            },
            #[cfg(test)]
            before_snapshot: None,
            #[cfg(test)]
            before_commit: None,
            #[cfg(test)]
            after_commit: None,
            #[cfg(test)]
            idle: Default::default(),
            #[cfg(test)]
            claiming: Default::default(),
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

    pub fn subscribe(&self, room: i64) -> Subscription<Notice> {
        self.changes
            .subscribe(&[&subject(room)], self.inbox)
            .expect("numeric room subject")
    }

    #[cfg(test)]
    pub fn subscribers(&self, room: i64) -> usize {
        self.changes.subscribers(&subject(room))
    }

    pub async fn room(&self, id: i64, human: i64) -> Result<Room, Error> {
        self.snapshot(id, human, "page").await
    }

    #[tracing::instrument(name = "chat.snapshot", skip_all, fields(kind))]
    pub async fn snapshot(&self, id: i64, human: i64, kind: &'static str) -> Result<Room, Error> {
        self.read_room(id, human, kind, None).await
    }

    pub async fn reply(&self, room: i64, human: i64, output: i64) -> Result<Message, Error> {
        self.read_room(room, human, "reply", Some(output))
            .await?
            .messages
            .pop()
            .ok_or(Error::Denied)
    }

    async fn read_room(
        &self,
        id: i64,
        human: i64,
        kind: &'static str,
        output: Option<i64>,
    ) -> Result<Room, Error> {
        let _timer = Timer::new("chat.snapshot.duration", kind);
        let mut tx = self.pool.begin().await?;
        member(&mut tx, id, human).await?;
        let revision = sqlx::query_scalar("SELECT revision FROM rooms WHERE id=?")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        let mut messages = sqlx::query_as(
            "SELECT sequence,author,body,t.agent,r.trigger_sequence,r.predecessor,
             coalesce(r.human=? AND NOT EXISTS(SELECT 1 FROM runs s WHERE s.room=r.room AND s.predecessor=r.output),0) AS owned,
             CASE WHEN failure='cancelled' THEN 'Cancelled' WHEN status='interrupted' THEN 'Interrupted' ELSE state END AS state
             FROM timeline t LEFT JOIN runs r ON r.room=t.room AND r.output=t.sequence
             WHERE t.room=? AND sequence BETWEEN ? AND ? ORDER BY sequence DESC LIMIT 100",
        )
        .bind(human)
        .bind(id)
        .bind(output.unwrap_or(1))
        .bind(output.unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        messages.reverse();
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
        if !cmd.targets().is_empty() {
            self.budgets
                .admit(&mut tx, cmd.room, cmd.human, cmd.targets().len() as i64)
                .await?;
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
        #[cfg(test)]
        if let Some(gate) = &self.after_commit {
            gate.pause().await;
            return Ok(accepted);
        }
        #[cfg(feature = "browser-tests")]
        if accepted.revision <= 2 && std::env::var_os("SEDA_TEST_MISS_FIRST_TWO").is_some() {
            return Ok(accepted);
        }
        if !cmd.targets().is_empty() {
            for offset in 1..count {
                self.slots.enqueue(
                    Job {
                        room: cmd.room,
                        output: accepted.sequence + offset,
                    },
                    notice.clone(),
                    None,
                );
            }
            self.wake.send_replace(Some(()));
        }
        self.publish(cmd.room, notice);
        Ok(accepted)
    }

    pub async fn agents(&self, room: i64) -> Result<Vec<(i64, String)>, Error> {
        Ok(sqlx::query_as(
            "SELECT id,label FROM agents WHERE room=? AND enabled=1 AND id>0 ORDER BY id",
        )
        .bind(room)
        .fetch_all(&self.pool)
        .await?)
    }

    pub fn publish(&self, room: i64, notice: Notice) {
        let _publish = Timer::new("chat.publish.duration", "relay");
        let kind = match self.changes.publish(&subject(room), notice) {
            Ok(0) => "no_subscribers",
            Ok(_) => "published",
            Err(_) => "failed",
        };
        tracing::info!(target:"seda.metrics",metric="chat.publications",kind,count=1_u64);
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
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,version,config,enqueued_ms)
        SELECT room,?,id,?,?,version,config,CAST(unixepoch('subsec')*1000 AS INTEGER) FROM agents WHERE room=? AND id=?",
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
        SELECT room,?,row_number() OVER (ORDER BY sequence),sequence,author FROM
        (SELECT room,sequence,author FROM timeline WHERE room=? AND state='Complete'
         AND sequence<=? ORDER BY sequence DESC LIMIT 101)",
    )
    .bind(output)
    .bind(cmd.room)
    .bind(trigger)
    .execute(db)
    .await?;
    Ok(())
}

#[tokio::test]
async fn scoped_queue_limits_do_not_split_siblings_or_block_humans() {
    use crate::storage_tests::database;
    let (_file, mut repo) = database().await;
    repo.budgets.user = 1;
    let pair = SendMessage::validate(42, 1, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ask", vec![8, 9])
        .unwrap();
    assert!(matches!(repo.send(&pair).await, Err(Error::Agent)));
    let one =
        SendMessage::validate(42, 1, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "ask", vec![8]).unwrap();
    assert_eq!(repo.send(&one).await.unwrap().sequence, 2);
    repo.budgets.room = 1;
    let bob =
        SendMessage::validate(42, 2, "cccccccccccccccccccccccccccccccc", "ask", vec![8]).unwrap();
    assert!(matches!(repo.send(&bob).await, Err(Error::Agent)));
    let human =
        SendMessage::validate(42, 2, "dddddddddddddddddddddddddddddddd", "hello", vec![]).unwrap();
    assert_eq!(repo.send(&human).await.unwrap().sequence, 4);
    repo.budgets.room = 2;
    assert_eq!(repo.send(&bob).await.unwrap().sequence, 5);
}

#[tokio::test]
async fn watchers_see_only_new_commits_in_their_room() {
    use crate::storage_tests::{KEY, database};
    let (_file, repo) = database().await;
    let mut fast = repo.subscribe(42);
    let mut slow = repo.subscribe(42);
    let mut other = repo.subscribe(43);
    assert_eq!(repo.subscribers(42), 2);
    let mut gated = repo.clone();
    let gate = Gate::default();
    gated.before_commit = Some(gate.clone());
    let command = SendMessage::validate(42, 1, KEY, "first", vec![]).unwrap();
    let (result, ()) = tokio::join!(gated.send(&command), async {
        gate.reached.notified().await;
        assert!(fast.try_recv().is_none());
        assert!(slow.try_recv().is_none());
        assert_eq!(repo.room(42, 1).await.unwrap().revision, 0);
        gate.resume.notify_one();
    });
    let first = result.unwrap();
    assert_eq!(
        fast.try_recv().unwrap().unwrap().value.revision,
        first.revision
    );
    assert_eq!(repo.send(&command).await.unwrap(), first);
    let conflict = SendMessage::validate(42, 1, KEY, "conflict", vec![]).unwrap();
    assert!(matches!(repo.send(&conflict).await, Err(Error::Conflict)));
    sqlx::query(
        "CREATE TRIGGER fail AFTER INSERT ON receipts BEGIN SELECT RAISE(ABORT,'rollback'); END",
    )
    .execute(&repo.pool)
    .await
    .unwrap();
    let key = "b".repeat(32);
    let second = SendMessage::validate(42, 1, &key, "second", vec![]).unwrap();
    assert!(matches!(repo.send(&second).await, Err(Error::Database(_))));
    assert!(fast.try_recv().is_none());
    sqlx::query("DROP TRIGGER fail")
        .execute(&repo.pool)
        .await
        .unwrap();
    let second = repo.send(&second).await.unwrap();
    assert_eq!(
        slow.try_recv().unwrap().unwrap().value.revision,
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
    assert!(slow.try_recv().is_none());
    assert!(other.try_recv().is_none());
    drop(fast);
    assert_eq!(repo.subscribers(42), 1);
    drop(slow);
    assert_eq!(repo.subscribers(42), 0);
}
