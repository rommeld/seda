use super::*;
use crate::{
    SendMessage,
    provider::Fake,
    storage_tests::{KEY, database},
};
use std::sync::{Arc, atomic::Ordering};

const JOB: Job = Job {
    room: 42,
    output: 3,
};

#[tokio::test]
async fn upgrade_existing_reservation() {
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    sqlx::raw_sql(include_str!("../../migrations/0001_rooms.sql"))
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO messages VALUES(42,2,1,NULL,'old','Complete'),(42,3,NULL,2,'','Queued');
    INSERT INTO receipts VALUES(42,1,'key','send',zeroblob(32),2,1);
    INSERT INTO runs VALUES(42,3,2,2,1,1,9,'{}');
    INSERT INTO run_inputs VALUES(42,3,1,2,'Alice','Complete');",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::raw_sql(include_str!("../../migrations/0002_attempts.sql"))
        .execute(&mut *conn)
        .await
        .unwrap();
    let jobs:Vec<(i64,i64,i64,String)>=sqlx::query_as("SELECT output,version,ordinal,submission_key FROM runs JOIN run_inputs USING(room,output) JOIN receipts USING(room,human) WHERE status='queued'").fetch_all(&mut *conn).await.unwrap();
    assert_eq!(jobs, [(3, 9, 1, "key".into())]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM runs")
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        1
    );
}

async fn enqueue(repo: &Repository, key: &str) {
    let cmd = SendMessage::validate(42, 1, key, "hello", vec![8, 8]).unwrap();
    repo.send(&cmd).await.unwrap();
}

async fn wait(repo: &Repository, sequence: i64, state: &str) -> String {
    let mut changes = repo.subscribe(42);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let room = repo.room(42, 2).await.unwrap();
            if let Some(message) = room.messages.iter().find(|m| {
                m.sequence == sequence
                    && m.state == state
                    && (state != "Streaming" || !m.body.is_empty())
            }) {
                return message.body.clone();
            }
            changes.recv().await.unwrap();
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn shutdown_while_waiting_for_write_lock_preserves_queue() {
    let (file, repo) = database().await;
    enqueue(&repo, KEY).await;
    let lock = repo.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let fake = Arc::new(Fake::default());
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(run(repo.clone(), Provider::Fake(fake.clone()), rx));
    tokio::time::timeout(Duration::from_secs(5), repo.claiming.notified())
        .await
        .unwrap();
    stop.send_replace(true);
    lock.rollback().await.unwrap();
    task.await.unwrap().unwrap();
    repo.pool.close().await;
    let repo = Repository::open(file.path()).await.unwrap();
    repo.recover().await.unwrap();
    let row: (String, Option<i64>) = sqlx::query_as("SELECT status,claimed_ms FROM runs")
        .fetch_one(&repo.pool)
        .await
        .unwrap();
    assert_eq!(row, ("queued".into(), None));
    assert_eq!(fake.calls.load(Ordering::Relaxed), 0);
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(run(repo.clone(), Provider::Fake(fake.clone()), rx));
    wait(&repo, 3, "Complete").await;
    stop.send_replace(true);
    task.await.unwrap().unwrap();
    assert_eq!(fake.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn restart_claim_and_frozen_history() {
    let (file, repo) = database().await;
    enqueue(&repo, KEY).await;
    let (_stop, rx) = watch::channel(false);
    let (a, b) = tokio::join!(
        repo.transition(JOB, Change::Claim(&rx)),
        repo.transition(JOB, Change::Claim(&rx))
    );
    assert_ne!(a.unwrap(), b.unwrap());
    repo.transition(JOB, Change::Partial("saved"))
        .await
        .unwrap();
    enqueue(&repo, &"c".repeat(32)).await;
    sqlx::query("UPDATE agents SET version=2,config='{}' WHERE id=8")
        .execute(&repo.pool)
        .await
        .unwrap();
    let prompt = repo.prompt(JOB).await.unwrap();
    assert_eq!(prompt.version, 1);
    assert_eq!(
        prompt.history,
        ["System: Welcome to room 42!", "Alice: hello"]
    );
    repo.pool.close().await;
    let repo = Repository::open(file.path()).await.unwrap();
    repo.recover().await.unwrap();
    assert_eq!(wait(&repo, 3, "Interrupted").await, "saved");
    assert!(!repo.transition(JOB, Change::Partial("late")).await.unwrap());
    let (stop, rx) = watch::channel(false);
    let fake = Arc::new(Fake::default());
    let task = tokio::spawn(run(repo.clone(), Provider::Fake(fake.clone()), rx));
    assert!(wait(&repo, 5, "Complete").await.ends_with('!'));
    assert_eq!(fake.calls.load(Ordering::Relaxed), 1);
    stop.send_replace(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn timer_repairs_a_missed_wakeup() {
    let (_file, repo) = database().await;
    let (stop, rx) = watch::channel(false);
    let fake = Arc::new(Fake::default());
    let task = tokio::spawn(run(repo.clone(), Provider::Fake(fake.clone()), rx));
    repo.idle.notified().await;
    let mut silent = repo.clone();
    silent.wake = watch::channel(None).0;
    enqueue(&silent, KEY).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();
    wait(&repo, 3, "Complete").await;
    assert_eq!(fake.calls.load(Ordering::Relaxed), 1);
    stop.send_replace(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn full_queue_only_refuses_agent_turns() {
    let (_file, repo) = database().await;
    for i in 0..16 {
        enqueue(&repo, &format!("{i:032x}")).await;
    }
    let cmd = SendMessage::validate(42, 1, KEY, "agent", vec![8]).unwrap();
    assert!(matches!(repo.send(&cmd).await, Err(crate::Error::Agent)));
    let human = SendMessage::validate(42, 1, KEY, "human", vec![]).unwrap();
    assert_eq!(repo.send(&human).await.unwrap().sequence, 34);
}

#[tokio::test]
async fn revoked_and_blocked_attempts_release_capacity() {
    let (_file, repo) = database().await;
    enqueue(&repo, KEY).await;
    sqlx::query("DELETE FROM members WHERE human=1")
        .execute(&repo.pool)
        .await
        .unwrap();
    let fake = Arc::new(Fake {
        gated: true,
        failure: Some(Failure::Remote),
        ..Default::default()
    });
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(run(repo.clone(), Provider::Fake(fake.clone()), rx));
    assert_eq!(wait(&repo, 3, "Failed").await, "");
    assert_eq!(fake.calls.load(Ordering::Relaxed), 0);
    sqlx::query("INSERT INTO members VALUES(42,1)")
        .execute(&repo.pool)
        .await
        .unwrap();
    let key = "d".repeat(32);
    enqueue(&repo, &key).await;
    fake.started.notified().await;
    enqueue(&repo, &key).await;
    repo.wake.send_replace(None);
    fake.first.notify_one();
    let partial = wait(&repo, 5, "Streaming").await;
    assert_eq!(repo.subscribers(42), 0);
    fake.finish.notify_one();
    assert_eq!(wait(&repo, 5, "Failed").await, partial);
    let human = SendMessage::validate(42, 2, KEY, "still here", vec![]).unwrap();
    repo.send(&human).await.unwrap();
    enqueue(&repo, &"e".repeat(32)).await;
    fake.started.notified().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(91)).await;
    tokio::time::resume();
    wait(&repo, 8, "Failed").await;
    enqueue(&repo, &"f".repeat(32)).await;
    fake.started.notified().await;
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    wait(&repo, 10, "Interrupted").await;
    assert_eq!(fake.calls.load(Ordering::Relaxed), 3);
}
