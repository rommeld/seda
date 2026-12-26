use crate::{AppBuilder, Rooms, StatusCode, WriteError, internal, session};
use seda::{downloads::Downloads, input, route};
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
    builder.writer_route(&UPLOAD,move |request,UploadParams{room},writer|{
        let rooms=writers.clone();let root=root.clone();
        async move {
            let headers=request.headers().clone();
            let user=rooms.sessions.require(&headers)?;
            rooms.repository.authorize(room,user.human).await?;
            let parts=input::multipart(request,&root,input::UploadLimits{parts:2,part_bytes:1048576,total_bytes:1056768}).await?;
            let invalid=WriteError::Public(StatusCode::BAD_REQUEST);
            let [csrf,file]=parts.parts() else{return Err(invalid)};
            if csrf.name!="csrf" || csrf.filename.is_some() || csrf.bytes!=32 || file.name!="file" || file.filename.is_none(){return Err(invalid);}
            let mut token=[0;32];
            parts.open(0).await.map_err(internal)?.read_exact(&mut token).await.map_err(internal)?;
            if token!=rooms.sessions.require(&headers)?.csrf.as_bytes(){return Err(WriteError::Public(StatusCode::FORBIDDEN));}
            let id=session::token();let path=root.join(&id);
            parts.link(1,&path).map_err(internal)?;
            let mut pending=Pending(Some(path));
            let saved=sqlx::query("INSERT INTO attachments(id,room,uploader) SELECT ?,room,human FROM members WHERE room=? AND human=?")
                .bind(&id).bind(room).bind(user.human).execute(&rooms.repository.pool).await.map_err(internal)?;
            if saved.rows_affected()!=1{return Err(WriteError::Public(StatusCode::NOT_FOUND));}
            pending.0=None;
            writer.see_other(format!("/rooms/{room}").parse().map_err(internal)?).await
        }
    });
    Ok(())
}
