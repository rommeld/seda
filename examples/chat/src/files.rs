use crate::{AppBuilder, Rooms, StatusCode, WriteError, internal, session};
use seda::{downloads::Downloads, input, route};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use tokio::io::AsyncReadExt;

route!(UPLOAD,POST,"/rooms/{room}/files",{room:i64});
route!(DOWNLOAD,GET,"/rooms/{room}/files/{id}",{room:i64,id:String});

pub async fn list(rooms: &Rooms, room: i64, human: i64) -> Result<Vec<String>, WriteError> {
    sqlx::query_scalar("SELECT id FROM attachments JOIN members USING(room) WHERE room=? AND human=? ORDER BY attachments.rowid DESC LIMIT 50")
        .bind(room).bind(human).fetch_all(&rooms.repository.pool).await.map_err(internal)
}

struct Pending(Option<PathBuf>);
impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub fn register(builder: &mut AppBuilder, rooms: &Rooms, root: PathBuf) -> anyhow::Result<()> {
    let files = Downloads::open(&root)?;
    let readers = rooms.clone();
    builder.route(&DOWNLOAD,move |request,DownloadParams{room,id}|{
        let files=files.clone();let rooms=readers.clone();
        async move {
            let allowed=if let Ok(session)=rooms.sessions.require(request.headers()) {
                sqlx::query("SELECT 1 FROM attachments JOIN members USING(room) WHERE id=? AND room=? AND human=?")
                    .bind(&id).bind(room).bind(session.human).fetch_optional(&rooms.repository.pool).await.is_ok_and(|r|r.is_some()) && rooms.sessions.require(request.headers()).is_ok()
            }else{false};
            let (parts,_)=request.into_parts();
            files.serve(&http::Request::from_parts(parts,()),&id,|_,_|allowed).await
        }
    });
    let writers = rooms.clone();
    builder.writer_route(&UPLOAD, move |request, UploadParams { room }, writer| {
        upload(writers.clone(), root.clone(), request, room, writer)
    });
    Ok(())
}

async fn upload(
    rooms: Rooms,
    root: PathBuf,
    request: http::Request<hyper::body::Incoming>,
    room: i64,
    writer: seda::Writer,
) -> Result<(), WriteError> {
    let headers = request.headers().clone();
    let user = rooms.sessions.require(&headers)?;
    rooms.repository.authorize(room, user.human).await?;
    let parts = input::multipart(
        request,
        &root,
        input::UploadLimits {
            parts: 3,
            part_bytes: 1048576,
            total_bytes: 1056768,
        },
    )
    .await?;
    let invalid = WriteError::Public(StatusCode::BAD_REQUEST);
    let [csrf, key, file] = parts.parts() else {
        return Err(invalid);
    };
    if csrf.name != "csrf"
        || csrf.filename.is_some()
        || csrf.bytes != 32
        || key.name != "submission_key"
        || key.filename.is_some()
        || key.bytes != 32
        || file.name != "file"
        || file.filename.as_deref().is_none_or(str::is_empty)
    {
        return Err(invalid);
    }
    let mut token = [0; 32];
    parts
        .open(0)
        .await
        .map_err(internal)?
        .read_exact(&mut token)
        .await
        .map_err(internal)?;
    if token != user.csrf.as_bytes() {
        return Err(WriteError::Public(StatusCode::FORBIDDEN));
    }
    let mut key = [0; 32];
    parts
        .open(1)
        .await
        .map_err(internal)?
        .read_exact(&mut key)
        .await
        .map_err(internal)?;
    if !key.iter().all(u8::is_ascii_hexdigit) {
        return Err(invalid);
    }
    let key = std::str::from_utf8(&key).map_err(internal)?;
    let mut source = parts.open(2).await.map_err(internal)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 16384];
    loop {
        let n = source.read(&mut buffer).await.map_err(internal)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    let digest = hash.finalize().to_vec();
    let mut tx = rooms
        .repository
        .pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(internal)?;
    rooms.sessions.require(&headers)?;
    let previous:Option<Option<Vec<u8>>>=sqlx::query_scalar("SELECT digest FROM members LEFT JOIN attachments ON attachments.room=members.room AND uploader=human AND submission_key=? WHERE members.room=? AND human=?")
        .bind(key).bind(room).bind(user.human).fetch_optional(&mut *tx).await.map_err(internal)?;
    match previous {
        None => return Err(WriteError::Public(StatusCode::NOT_FOUND)),
        Some(Some(saved)) if saved != digest => {
            return Err(WriteError::Public(StatusCode::CONFLICT));
        }
        Some(Some(_)) => tx.rollback().await.map_err(internal)?,
        Some(None) => {
            let id = session::token();
            let path = root.join(&id);
            sqlx::query(
                "INSERT INTO attachments(id,room,uploader,submission_key,digest) VALUES(?,?,?,?,?)",
            )
            .bind(&id)
            .bind(room)
            .bind(user.human)
            .bind(key)
            .bind(digest)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
            parts.link(2, &path).map_err(internal)?;
            let pending = Pending(Some(path));
            publish(tx, pending).await?;
        }
    }
    writer
        .see_other(format!("/rooms/{room}").parse().map_err(internal)?)
        .await
}

async fn publish(
    tx: sqlx::Transaction<'static, sqlx::Sqlite>,
    mut pending: Pending,
) -> Result<(), WriteError> {
    tokio::spawn(async move {
        tx.commit().await.map_err(internal)?;
        pending.0.take();
        Ok(())
    })
    .await
    .map_err(internal)?
}
