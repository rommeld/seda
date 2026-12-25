use crate::{
    Repository,
    provider::{Failure, OUTPUT, Prompt, Provider},
    telemetry::{Notice, Timer},
};
use anyhow::Result;
use tokio::{
    sync::{mpsc, watch},
    time::{Duration, Instant},
};
use tracing::Instrument;

#[derive(sqlx::FromRow, Clone, Copy)]
struct Job {
    room: i64,
    output: i64,
}

enum Change<'a> {
    Claim(&'a watch::Receiver<bool>),
    Partial(&'a str),
    Finish(Option<&'a str>, Option<Failure>),
}

impl Repository {
    pub async fn recover(&self) -> Result<()> {
        let abandoned =
            sqlx::query_as::<_, Job>("SELECT room,output FROM runs WHERE status='running'")
                .fetch_all(&self.pool)
                .await?;
        for job in abandoned {
            self.transition(job, Change::Finish(None, Some(Failure::Interrupted)))
                .await?;
        }
        Ok(())
    }

    async fn transition(&self, job: Job, change: Change<'_>) -> Result<bool> {
        let _timer = Timer::new("chat.write.duration", "agent");
        #[cfg(test)]
        if matches!(change, Change::Claim(_)) {
            self.claiming.notify_one();
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let (from, to, state, body, failure) = match change {
            Change::Claim(stop) if *stop.borrow() => return Ok(false),
            Change::Claim(_) => ("queued", "running", "Streaming", None, None),
            Change::Partial(body) => ("running", "running", "Streaming", Some(body), None),
            Change::Finish(body, None) => ("running", "completed", "Complete", body, None),
            Change::Finish(body, Some(error)) => (
                "running",
                if error == Failure::Interrupted {
                    "interrupted"
                } else {
                    "failed"
                },
                "Failed",
                body,
                Some(error.category()),
            ),
        };
        let times: Option<(Option<i64>, Option<i64>)> = sqlx::query_as(
            "UPDATE runs SET status=?1,failure=?2,
            claimed_ms=CASE WHEN status='queued' THEN CAST(unixepoch('subsec')*1000 AS INTEGER) ELSE claimed_ms END,
            ended_ms=CASE WHEN ?1!='running' THEN CAST(unixepoch('subsec')*1000 AS INTEGER) END
            WHERE room=?3 AND output=?4 AND status=?5 RETURNING enqueued_ms,claimed_ms",
        )
        .bind(to).bind(failure).bind(job.room).bind(job.output).bind(from)
        .fetch_optional(&mut *tx).await?;
        let Some((queued, claimed)) = times else {
            return Ok(false);
        };
        sqlx::query(
            "UPDATE messages SET state=?,body=coalesce(?,body)
             WHERE room=? AND sequence=? AND state=? RETURNING sequence",
        )
        .bind(state)
        .bind(body)
        .bind(job.room)
        .bind(job.output)
        .bind(if from == "queued" {
            "Queued"
        } else {
            "Streaming"
        })
        .fetch_one(&mut *tx)
        .await?;
        let revision = sqlx::query_scalar(
            "UPDATE rooms SET revision=revision+1 WHERE id=? RETURNING revision",
        )
        .bind(job.room)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        self.publish(job.room, Notice::new(revision));
        if from == "queued"
            && let (Some(start), Some(claimed)) = (queued, claimed)
            && (1..=claimed).contains(&start)
        {
            tracing::info!(target:"seda.metrics",metric="chat.agent.queue.duration",kind="wall",value=(claimed-start) as f64/1000.0);
        }
        if to != "running" {
            tracing::info!(target:"seda.metrics",metric="chat.agent.outcomes",kind=failure.unwrap_or(to),count=1_u64);
        }
        Ok(true)
    }

    async fn prompt(&self, job: Job) -> Result<Prompt, Failure> {
        let (version,config,trigger):(i64,String,i64)=sqlx::query_as(
            "SELECT r.version,r.config,r.trigger_sequence FROM runs r
            JOIN members m ON m.room=r.room AND m.human=r.human JOIN agents a ON a.room=r.room AND a.id=r.agent
            WHERE r.room=? AND r.output=? AND a.enabled=1 AND r.status='running'",
        )
            .bind(job.room).bind(job.output).fetch_one(&self.pool).await.map_err(|_|Failure::Denied)?;
        #[derive(serde::Deserialize)]
        struct Settings {
            model: String,
            #[serde(default)]
            instructions: String,
        }
        let settings: Settings =
            serde_json::from_str(&config).map_err(|_| Failure::Configuration)?;
        let inputs: Vec<(i64, String, String)> = sqlx::query_as(
            "SELECT i.sequence,i.speaker,m.body FROM run_inputs i
            JOIN messages m USING(room,sequence) WHERE i.room=? AND i.output=?
            AND m.state='Complete' AND i.sequence<=? ORDER BY ordinal DESC LIMIT 101",
        )
        .bind(job.room)
        .bind(job.output)
        .bind(trigger)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| Failure::Configuration)?;
        if inputs.first().map(|row| row.0) != Some(trigger) {
            return Err(Failure::Configuration);
        }
        let mut remaining = 6656usize
            .checked_sub(settings.instructions.len())
            .ok_or(Failure::Limit)?;
        let mut history = Vec::new();
        for (_, speaker, text) in inputs {
            let line = format!("{speaker}: {text}");
            if line.len() + 32 > remaining || history.len() == 100 {
                tracing::info!(target:"seda.metrics",metric="chat.agent.truncated",count=1_u64);
                break;
            }
            remaining -= line.len() + 32;
            history.push(line);
        }
        if history.is_empty() {
            return Err(Failure::Limit);
        }
        history.reverse();
        Ok(Prompt {
            version,
            model: settings.model,
            instructions: settings.instructions,
            history,
        })
    }
}

pub async fn run(
    repo: Repository,
    provider: Provider,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let mut wake = repo.wake.subscribe();
    while !*stop.borrow() {
        let next=sqlx::query_as::<_,Job>(
            "SELECT room,output FROM runs WHERE status='queued' ORDER BY enqueued_ms,room,output LIMIT 1",
        ).fetch_optional(&repo.pool).await?;
        let Some(job) = next else {
            #[cfg(test)]
            repo.idle.notify_one();
            tokio::select! {
                _ = wake.changed() => (),
                _ = tokio::time::sleep(Duration::from_secs(2)) => (),
                _ = stop.changed() => break,
            }
            continue;
        };
        #[cfg(feature = "browser-tests")]
        crate::browser::delay("queue").await;
        if *stop.borrow() || !repo.transition(job, Change::Claim(&stop)).await? {
            continue;
        }
        let span = tracing::info_span!("chat.agent.attempt");
        if let Some((room, output, source)) = wake.borrow_and_update().as_ref()
            && (*room, *output) == (job.room, job.output)
        {
            source.link(&span);
        }
        async {
            let _timer = Timer::new("chat.agent.attempt.duration", "monotonic");
            let mut text = String::new();
            let outcome = match repo.prompt(job).await {
                Ok(prompt) => generate(&repo, job, &provider, prompt, &mut text, &mut stop).await,
                Err(error) => Err(error),
            };
            repo.transition(job, Change::Finish(Some(&text), outcome.err()))
                .await
        }
        .instrument(span)
        .await?;
    }
    Ok(())
}

async fn generate(
    repo: &Repository,
    job: Job,
    provider: &Provider,
    prompt: Prompt,
    text: &mut String,
    stop: &mut watch::Receiver<bool>,
) -> Result<(), Failure> {
    let (tx, mut rx) = mpsc::channel(4);
    let stream = provider.stream(prompt, tx);
    tokio::pin!(stream);
    let start = Instant::now();
    #[cfg(feature = "browser-tests")]
    crate::browser::delay("provider").await;
    let timeout = tokio::time::sleep(Duration::from_secs(90));
    tokio::pin!(timeout);
    let mut flush = None;
    let mut result = None;
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return Err(Failure::Interrupted),
            _ = &mut timeout => return Err(Failure::Timeout),
            _ = tokio::time::sleep_until(flush.unwrap_or(start)), if flush.is_some() && result.is_none() => {
                let saved = repo.transition(job, Change::Partial(text)).await
                    .map_err(|_| Failure::Interrupted)?;
                if !saved { return Err(Failure::Interrupted); }
                #[cfg(feature="browser-tests")]
                repo.fake.persisted.notify_one();
                flush = None;
            }
            done = &mut stream, if result.is_none() => result = Some(done),
            fragment = rx.recv() => {
                let Some(chunk) = fragment else { break };
                if chunk.is_empty() { continue; }
                if text.len() + chunk.len() > OUTPUT { return Err(Failure::Limit); }
                if text.is_empty() {
                    tracing::info!(target:"seda.metrics", metric="chat.agent.first.duration",
                        kind="monotonic", value=start.elapsed().as_secs_f64());
                }
                text.push_str(&chunk);
                flush.get_or_insert_with(|| Instant::now() + Duration::from_millis(75));
            }
        }
    }
    result.ok_or(Failure::Eof)??;
    if text.is_empty() {
        return Err(Failure::Empty);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
