use super::{
    command::SendMessage,
    repository::{Accepted, Error, Repository},
};
use tempfile::NamedTempFile;

pub const KEY: &str = "0123456789abcdef0123456789abcdef";

pub async fn database() -> (NamedTempFile, Repository) {
    let file = NamedTempFile::new().unwrap();
    let repo = Repository::open(file.path()).await.unwrap();
    (file, repo)
}

pub async fn state(repo: &Repository) -> (i64, i64, i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT next_sequence,revision,
        (SELECT count(*) FROM messages WHERE room=42),
        (SELECT count(*) FROM receipts WHERE room=42),
        (SELECT count(*) FROM runs WHERE room=42),
        (SELECT count(*) FROM run_inputs WHERE room=42)
        FROM rooms WHERE id=42",
    )
    .fetch_one(&repo.pool)
    .await
    .unwrap()
}

fn send(room: i64, human: i64, key: &str) -> SendMessage<'_> {
    SendMessage::validate(room, human, key, "hello", vec![], &[]).unwrap()
}

#[tokio::test]
async fn competing_writers_replay_before_allocation() {
    let (file, left) = database().await;
    let right = Repository::open(file.path()).await.unwrap();
    let start = tokio::sync::Barrier::new(2);
    let compete = async |repo: &Repository| {
        start.wait().await;
        repo.send(&send(42, 1, KEY)).await.unwrap()
    };
    let (a, b) = tokio::join!(compete(&left), compete(&right));
    assert_eq!(a, b);
    assert_eq!(
        a,
        Accepted {
            sequence: 2,
            revision: 1
        }
    );
    assert_eq!(state(&left).await, (3, 1, 2, 1, 0, 0));
    let changed = SendMessage::validate(42, 1, KEY, "other", vec![], &[]).unwrap();
    assert!(matches!(right.send(&changed).await, Err(Error::Conflict)));
    sqlx::query("UPDATE receipts SET action='different'")
        .execute(&left.pool)
        .await
        .unwrap();
    assert!(matches!(
        left.send(&send(42, 1, KEY)).await,
        Err(Error::Conflict)
    ));
    assert_eq!(state(&left).await, (3, 1, 2, 1, 0, 0));
    assert_eq!(
        left.send(&send(42, 1, &"b".repeat(32)))
            .await
            .unwrap()
            .sequence,
        3
    );
    assert_eq!(right.send(&send(42, 2, KEY)).await.unwrap().sequence, 4);
    assert_eq!(right.send(&send(43, 1, KEY)).await.unwrap().sequence, 5);
    assert_eq!(state(&left).await, (5, 3, 4, 3, 0, 0));
    left.authorize(42, 1).await.unwrap();
    sqlx::query("DELETE FROM members WHERE human=1")
        .execute(&right.pool)
        .await
        .unwrap();
    for key in [KEY, &"c".repeat(32)] {
        assert!(matches!(
            left.send(&send(42, 1, key)).await,
            Err(Error::Denied)
        ));
    }
    assert_eq!(state(&left).await, (5, 3, 4, 3, 0, 0));
    assert_eq!(left.room(42, 2).await.unwrap().messages[1].author, "Alice");
}

#[tokio::test]
async fn rollback_and_frozen_agent_inputs_survive_reopen() {
    let (file, repo) = database().await;
    sqlx::raw_sql("UPDATE agents SET enabled=1,version=8,config='{ \"model\": \"fixture\" }' WHERE room=42;
        INSERT INTO messages VALUES(42,42,NULL,2,'partial','Streaming'),(42,43,1,NULL,'newer','Complete');
        UPDATE rooms SET next_sequence=44 WHERE id=42;
        CREATE TRIGGER fail AFTER INSERT ON receipts BEGIN SELECT RAISE(ABORT,'rollback'); END;")
        .execute(&repo.pool).await.unwrap();
    let cmd = SendMessage::validate(42, 2, KEY, "next", vec![2, 2], &[2]).unwrap();
    assert!(matches!(repo.send(&cmd).await, Err(Error::Database(_))));
    repo.pool.close().await;
    let repo = Repository::open(file.path()).await.unwrap();
    assert_eq!(state(&repo).await, (44, 0, 3, 0, 0, 0));
    sqlx::query("DROP TRIGGER fail")
        .execute(&repo.pool)
        .await
        .unwrap();
    let result = repo.send(&cmd).await.unwrap();
    assert_eq!(
        result,
        Accepted {
            sequence: 44,
            revision: 1
        }
    );
    sqlx::raw_sql(
        "UPDATE messages SET state='Complete' WHERE room=42 AND sequence=42;
        UPDATE agents SET version=9,config='{}',label='other' WHERE room=42;",
    )
    .execute(&repo.pool)
    .await
    .unwrap();
    repo.pool.close().await;
    let repo = Repository::open(file.path()).await.unwrap();
    assert_eq!(repo.send(&cmd).await.unwrap(), result);
    assert_eq!(state(&repo).await, (46, 1, 5, 1, 1, 3));
    let jobs: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT output,version,config FROM runs
         JOIN messages m ON m.room=runs.room AND m.sequence=output WHERE m.state='Queued'",
    )
    .fetch_all(&repo.pool)
    .await
    .unwrap();
    assert_eq!(jobs, [(45, 8, "{ \"model\": \"fixture\" }".into())]);
    let inputs: Vec<(i64, String)> =
        sqlx::query_as("SELECT sequence,speaker FROM run_inputs ORDER BY ordinal")
            .fetch_all(&repo.pool)
            .await
            .unwrap();
    assert_eq!(
        inputs,
        [
            (1, "System".into()),
            (43, "Alice".into()),
            (44, "Bob".into())
        ]
    );
}

#[tokio::test]
async fn sqlite_rejects_invalid_authors_triggers_and_attempts() {
    let (_file, repo) = database().await;
    let mut connections = vec![];
    for _ in 0..3 {
        let mut connection = repo.pool.acquire().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                .fetch_one(&mut *connection)
                .await
                .unwrap(),
            1
        );
        connections.push(connection);
    }
    sqlx::raw_sql(
        "INSERT INTO messages VALUES
        (43,10,1,NULL,'other','Complete'),(42,2,1,NULL,'trigger','Complete'),
        (42,3,NULL,2,'','Queued'),(42,4,NULL,2,'','Queued');
        INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,3,2,2,1,1,1,'{}');",
    )
    .execute(&repo.pool)
    .await
    .unwrap();
    for sql in [
        "INSERT INTO messages VALUES(42,5,NULL,NULL,'','Complete')",
        "INSERT INTO messages VALUES(42,5,1,2,'','Complete')",
        "INSERT INTO messages VALUES(42,2,2,NULL,'','Complete')",
        "UPDATE messages SET body='edit' WHERE room=42 AND sequence=2",
        "DELETE FROM messages WHERE room=42 AND sequence=1",
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,4,2,10,1,1,1,'{}')",
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,4,2,1,1,1,1,'{}')",
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,3,2,2,1,2,1,'{}')",
        "INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,4,2,2,1,1,1,'{}')",
    ] {
        let error = sqlx::query(sql).execute(&repo.pool).await.unwrap_err();
        assert!(
            error
                .as_database_error()
                .unwrap()
                .code()
                .unwrap()
                .parse::<i32>()
                .unwrap()
                & 255
                == 19,
            "{sql}: {error}"
        );
    }
    sqlx::query("INSERT INTO runs(room,output,agent,trigger_sequence,human,attempt,version,config) VALUES(42,4,2,2,1,2,1,'{}')")
        .execute(&repo.pool)
        .await
        .unwrap();
}
