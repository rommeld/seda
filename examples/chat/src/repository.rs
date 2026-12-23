use crate::command::{ACTION, SendMessage};
use sqlx::{
    SqliteConnection, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
};
use std::path::Path;

#[derive(Clone)]
pub struct Repository {
    pub(crate) pool: SqlitePool,
    changes: tokio::sync::broadcast::Sender<i64>,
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
    async fn pause(&self) {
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
            changes: tokio::sync::broadcast::channel(16).0,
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

    pub async fn room(&self, id: i64, human: i64) -> Result<Room, Error> {
        let mut tx = self.pool.begin().await?;
        member(&mut tx, id, human).await?;
        let messages = sqlx::query_as(
            "SELECT sequence,author,body,state FROM timeline WHERE room=? ORDER BY sequence",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Room { id, messages })
    }

    pub async fn send(&self, cmd: &SendMessage<'_>) -> Result<Accepted, Error> {
        let digest = cmd.digest();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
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
                Ok(receipt.accepted)
            } else {
                Err(Error::Conflict)
            };
        }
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
        let _ = self.changes.send(cmd.room);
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
