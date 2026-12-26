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

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

#[derive(sqlx::FromRow, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Job {
    pub room: i64,
    pub output: i64,
}

#[derive(Default)]
pub struct Slots {
    active: Mutex<HashMap<Job, Option<oneshot::Sender<()>>>>,
    sources: Mutex<VecDeque<(Job, Vec<Notice>)>>,
}

struct Permit(Arc<Slots>, Job);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.active.lock().expect("active slots").remove(&self.1);
    }
}

impl Slots {
    pub fn enqueue(&self, job: Job, command: Notice, previous: Option<Job>) {
        let mut sources = self.sources.lock().expect("attempt links");
        let mut links = vec![command];
        if let Some(old) = previous
            && let Some((_, contexts)) = sources.iter().rev().find(|(j, _)| *j == old)
        {
            links.extend_from_slice(contexts);
        }
        sources.push_back((job, links));
        if sources.len() > 128 {
            sources.pop_front();
        }
    }
    fn span(&self, job: Job) -> tracing::Span {
        let span = tracing::info_span!(
            "chat.agent.attempt",
            queue_ms = tracing::field::Empty,
            first_ms = tracing::field::Empty
        );
        let mut sources = self.sources.lock().expect("attempt links");
        if let Some(i) = sources.iter().position(|(j, _)| *j == job) {
            for source in sources.remove(i).expect("matched job").1 {
                source.link(&span);
            }
        }
        sources.push_back((job, vec![span.in_scope(|| Notice::new(0))]));
        if sources.len() > 128 {
            sources.pop_front();
        }
        span
    }
    pub fn cancel(&self, job: Job) {
        if let Some(sender) = self
            .active
            .lock()
            .expect("active slots")
            .get_mut(&job)
            .and_then(Option::take)
        {
            let _ = sender.send(());
        }
    }
    fn reserve(self: &Arc<Self>, job: Job) -> Option<(Permit, oneshot::Receiver<()>)> {
        let mut active = self.active.lock().expect("active slots");
        if active.len() >= 3
            || active.contains_key(&job)
            || active.keys().filter(|j| j.room == job.room).count() >= 2
        {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        active.insert(job, Some(tx));
        Some((Permit(self.clone(), job), rx))
    }
}

enum Change<'a> {
    Claim(&'a watch::Receiver<bool>),
    Partial(&'a str),
    Finish(Option<&'a str>, Option<Failure>),
}

enum Transition {
    Lost,
    Claimed(tracing::Span, Timer),
    Updated,
}

#[derive(serde::Deserialize)]
pub(crate) struct Settings {
    model: String,
    #[serde(default)]
    instructions: String,
}

impl Settings {
    pub(crate) fn parse(version: i64, config: &str) -> Result<Self, Failure> {
        let settings: Self = serde_json::from_str(config).map_err(|_| Failure::Configuration)?;
        if version < 1 || settings.model.is_empty() {
            return Err(Failure::Configuration);
        }
        if settings.instructions.len() > 1024 {
            return Err(Failure::Limit);
        }
        Ok(settings)
    }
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

    async fn transition(&self, job: Job, change: Change<'_>) -> Result<Transition> {
        let _timer = Timer::new("chat.write.duration", "agent");
        #[cfg(test)]
        if matches!(change, Change::Claim(_)) {
            self.claiming.notify_one();
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let (from, to, state, body, failure) = match change {
            Change::Claim(stop) if *stop.borrow() => return Ok(Transition::Lost),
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
            return Ok(Transition::Lost);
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
        if from == "queued" {
            let timer = Timer::new("chat.agent.attempt.duration", "monotonic");
            let span = self.slots.span(job);
            span.in_scope(|| {
                if let (Some(start),Some(end))=(queued,claimed) && (1..=end).contains(&start) {
                    span.record("queue_ms",end-start);
                    tracing::info!(target:"seda.metrics",metric="chat.agent.queue.duration",kind="wall",value=(end-start) as f64/1000.0);
                }
                self.publish(job.room,Notice::new(revision));
            });
            return Ok(Transition::Claimed(span, timer));
        }
        self.publish(job.room, Notice::new(revision));
        if to != "running" {
            tracing::info!(target:"seda.metrics",metric="chat.agent.outcomes",kind=failure.unwrap_or(to),count=1_u64);
        }
        Ok(Transition::Updated)
    }

    async fn prompt(&self, job: Job) -> Result<Prompt, Failure> {
        let (version,config,trigger,attempt):(i64,String,i64,i64)=sqlx::query_as(
            "SELECT r.version,r.config,r.trigger_sequence,r.attempt FROM runs r
            JOIN members m ON m.room=r.room AND m.human=r.human JOIN agents a ON a.room=r.room AND a.id=r.agent
            WHERE r.room=? AND r.output=? AND a.enabled=1 AND r.status='running'",
        )
            .bind(job.room).bind(job.output).fetch_one(&self.pool).await.map_err(|_|Failure::Denied)?;
        let settings = Settings::parse(version, &config)?;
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
        let mut remaining = 5632;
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
            identity: (job.room, job.output, attempt),
            version,
            model: settings.model,
            instructions: settings.instructions,
            history,
        })
    }
}

#[cfg(test)]
pub async fn run(repo: Repository, provider: Provider, stop: watch::Receiver<bool>) -> Result<()> {
    start(repo, provider, stop, None).await
}

pub async fn start(
    repo: Repository,
    provider: Provider,
    mut stop: watch::Receiver<bool>,
    mut ready: Option<oneshot::Sender<()>>,
) -> Result<()> {
    let mut wake = repo.wake.subscribe();
    let mut tasks = tokio::task::JoinSet::new();
    while !*stop.borrow() {
        while let Some(done) = tasks.try_join_next() {
            done??;
        }
        let queued=sqlx::query_as::<_,Job>(
            "SELECT room,output FROM runs WHERE status='queued' ORDER BY enqueued_ms,room,output LIMIT 16",
        ).fetch_all(&repo.pool).await?;
        if let Some(ready) = ready.take() {
            let _ = ready.send(());
        }
        tracing::info!(target:"seda.metrics",metric="chat.agent.queue.capacity",value=repo.budgets.provider as f64);
        tracing::info!(target:"seda.metrics",metric="chat.agent.queue.depth",value=queued.len() as f64);
        tracing::info!(target:"seda.metrics",metric="chat.agent.active",value=tasks.len() as f64);
        let Some((permit, mut cancel)) = queued.into_iter().find_map(|job| repo.slots.reserve(job))
        else {
            #[cfg(test)]
            if tasks.is_empty() {
                repo.idle.notify_one();
            }
            tokio::select! {
                Some(done)=tasks.join_next(),if !tasks.is_empty()=>done??,
                _ = wake.changed() => (),
                _ = tokio::time::sleep(Duration::from_secs(2)) => (),
                _ = stop.changed() => break,
            }
            continue;
        };
        let job = permit.1;
        #[cfg(feature = "browser-tests")]
        crate::browser::delay("queue").await;
        let Transition::Claimed(span, timer) = repo.transition(job, Change::Claim(&stop)).await?
        else {
            continue;
        };
        let repo = repo.clone();
        let provider = provider.clone();
        let mut stop = stop.clone();
        tasks.spawn(
            async move {
                let _permit = permit;
                let _timer = timer;
                let mut text = String::new();
                let outcome = tokio::select! {
                    biased;
                    _=&mut cancel=>return Ok::<_,anyhow::Error>(()),
                    result=async {
                        let prompt=repo.prompt(job).await?;
                        generate(&repo,job,&provider,prompt,&mut text,&mut stop).await
                    }=>result,
                };
                repo.transition(job, Change::Finish(Some(&text), outcome.err()))
                    .await?;
                Ok(())
            }
            .instrument(span),
        );
    }
    while let Some(done) = tasks.join_next().await {
        done??;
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
    let start = Instant::now();
    #[cfg(feature = "browser-tests")]
    crate::browser::delay("provider").await;
    let authorized=sqlx::query("SELECT 1 FROM runs JOIN members USING(room,human) JOIN agents ON agents.room=runs.room AND agents.id=runs.agent WHERE runs.room=? AND output=? AND status='running' AND enabled=1")
        .bind(job.room).bind(job.output).fetch_optional(&repo.pool).await.map_err(|_|Failure::Interrupted)?;
    if authorized.is_none() {
        return Err(Failure::Denied);
    }
    if *stop.borrow() {
        return Err(Failure::Interrupted);
    }
    let (tx, mut rx) = mpsc::channel(4);
    let stream = provider.stream(prompt, tx);
    tokio::pin!(stream);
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
                if !matches!(saved,Transition::Updated) { return Err(Failure::Interrupted); }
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
                    let elapsed=start.elapsed().as_secs_f64();
                    tracing::Span::current().record("first_ms",elapsed*1000.0);
                    tracing::info!(target:"seda.metrics", metric="chat.agent.first.duration",
                        kind="monotonic", value=elapsed);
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
