use super::{Accepted, Error, Job, Notice, Receipt, Repository, member};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Control {
    Cancel,
    Retry,
}

impl Repository {
    #[tracing::instrument(name = "chat.command", skip_all)]
    pub async fn control(
        &self,
        room: i64,
        human: i64,
        output: i64,
        key: &str,
        action: Control,
    ) -> Result<Accepted, Error> {
        let name = match action {
            Control::Cancel => "cancel",
            Control::Retry => "retry",
        };
        let digest = Sha256::digest(output.to_be_bytes());
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        member(&mut tx, room, human).await?;
        let (trigger,status,failure):(i64,String,Option<String>)=sqlx::query_as(
            "SELECT trigger_sequence,status,failure FROM runs WHERE room=? AND output=? AND human=?")
            .bind(room).bind(output).bind(human).fetch_optional(&mut *tx).await?.ok_or(Error::Denied)?;
        if let Some(old)=sqlx::query_as::<_,Receipt>("SELECT action,digest,coalesce(result_output,sequence) AS sequence,revision FROM receipts WHERE room=? AND human=? AND submission_key=?")
            .bind(room).bind(human).bind(key).fetch_optional(&mut *tx).await? {
            return if old.action==name && old.digest==digest.as_slice(){Ok(old.accepted)}else{Err(Error::Conflict)};
        }
        let job = Job { room, output };
        let mut changed = true;
        let accepted = match action {
            Control::Retry
                if matches!(status.as_str(), "failed" | "interrupted")
                    && failure.as_deref() != Some("cancelled") =>
            {
                self.budgets.admit(&mut tx, room, human, 1).await?;
                retry(&mut tx, job).await?
            }
            Control::Retry => return Err(Error::Conflict),
            Control::Cancel => {
                changed=sqlx::query("UPDATE runs SET status='failed',failure='cancelled',ended_ms=CAST(unixepoch('subsec')*1000 AS INTEGER)
                    WHERE room=? AND output=? AND status IN ('queued','running')")
                    .bind(room).bind(output).execute(&mut *tx).await?.rows_affected()==1;
                if changed {
                    sqlx::query("UPDATE messages SET state='Failed' WHERE room=? AND sequence=? AND state IN ('Queued','Streaming') RETURNING sequence")
                        .bind(room).bind(output).fetch_one(&mut *tx).await?;
                    sqlx::query("UPDATE rooms SET revision=revision+1 WHERE id=?")
                        .bind(room)
                        .execute(&mut *tx)
                        .await?;
                }
                let revision = sqlx::query_scalar("SELECT revision FROM rooms WHERE id=?")
                    .bind(room)
                    .fetch_one(&mut *tx)
                    .await?;
                Accepted {
                    sequence: output,
                    revision,
                }
            }
        };
        sqlx::query("INSERT INTO receipts(room,human,submission_key,action,digest,sequence,revision,result_output) VALUES(?,?,?,?,?,?,?,?)")
            .bind(room).bind(human).bind(key).bind(name).bind(digest.as_slice()).bind(trigger).bind(accepted.revision).bind(accepted.sequence).execute(&mut *tx).await?;
        tx.commit().await?;
        if changed {
            let notice = Notice::new(accepted.revision);
            match action {
                Control::Retry => {
                    self.slots.enqueue(
                        Job {
                            room,
                            output: accepted.sequence,
                        },
                        notice.clone(),
                        Some(job),
                    );
                    self.wake.send_replace(Some(()));
                }
                Control::Cancel => {
                    self.slots.cancel(job);
                    tracing::info!(target:"seda.metrics",metric="chat.agent.outcomes",kind="cancelled",count=1_u64);
                }
            }
            self.publish(room, notice);
        }
        Ok(accepted)
    }
}

async fn retry(db: &mut SqliteConnection, job: Job) -> Result<Accepted, Error> {
    let (version, config): (i64, String) =
        sqlx::query_as("SELECT version,config FROM runs WHERE room=? AND output=?")
            .bind(job.room)
            .bind(job.output)
            .fetch_one(&mut *db)
            .await?;
    crate::worker::Settings::parse(version, &config).map_err(|_| Error::Agent)?;
    let accepted:Accepted=sqlx::query_as("UPDATE rooms SET next_sequence=next_sequence+1,revision=revision+1 WHERE id=? RETURNING next_sequence-1 AS sequence,revision")
        .bind(job.room).fetch_one(&mut *db).await?;
    let added=sqlx::query("INSERT INTO messages(room,sequence,agent,body,state)
        SELECT r.room,?,r.agent,'','Queued' FROM runs r JOIN agents a ON a.room=r.room AND a.id=r.agent
        WHERE r.room=? AND r.output=? AND a.enabled=1
        AND EXISTS(SELECT 1 FROM run_inputs i WHERE i.room=r.room AND i.output=r.output AND i.sequence=r.trigger_sequence)
        AND NOT EXISTS(SELECT 1 FROM runs s WHERE s.room=r.room AND s.predecessor=r.output)")
        .bind(accepted.sequence).bind(job.room).bind(job.output).execute(&mut *db).await?;
    if added.rows_affected() != 1 {
        return Err(Error::Agent);
    }
    sqlx::query("INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config,enqueued_ms,predecessor)
        SELECT room,?,agent,trigger_sequence,human,attempt+1,version,config,CAST(unixepoch('subsec')*1000 AS INTEGER),output FROM runs WHERE room=? AND output=?")
        .bind(accepted.sequence).bind(job.room).bind(job.output).execute(&mut *db).await?;
    sqlx::query("INSERT INTO run_inputs(room,output,ordinal,sequence,speaker) SELECT room,?,ordinal,sequence,speaker FROM run_inputs WHERE room=? AND output=?")
        .bind(accepted.sequence).bind(job.room).bind(job.output).execute(db).await?;
    Ok(accepted)
}
