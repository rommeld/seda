use std::{io, path::Path, sync::Arc};

use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use http::{Method, Request, Response, StatusCode, header::*};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

use crate::ResponseBody;

/// A separate directory for private files, addressed by opaque storage IDs.
#[derive(Clone)]
pub struct Downloads(Arc<Dir>);

impl Downloads {
    pub fn open(root: &Path) -> io::Result<Self> {
        Ok(Self(Arc::new(Dir::open_ambient_dir(
            root,
            ambient_authority(),
        )?)))
    }

    /// Authorize before opening a file or interpreting its range. Denials and
    /// missing files both return 404. The callback must use a verified identity.
    pub async fn serve<B>(
        &self,
        request: &Request<B>,
        id: &str,
        authorize: impl FnOnce(&Request<B>, &str) -> bool,
    ) -> Response<ResponseBody> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            let mut res = response(StatusCode::METHOD_NOT_ALLOWED);
            res.headers_mut()
                .insert(ALLOW, http::HeaderValue::from_static("GET, HEAD"));
            return res;
        }
        if !authorize(request, id) || !valid_id(id) {
            return response(StatusCode::NOT_FOUND);
        }
        let root = self.0.clone();
        let id = id.to_owned();
        let opened = tokio::task::spawn_blocking(move || {
            let mut options = OpenOptions::new();
            options.read(true).follow(FollowSymlinks::No);
            #[cfg(unix)]
            {
                use cap_std::fs::OpenOptionsExt;
                options.custom_flags(libc::O_NONBLOCK);
            }
            let file = root.open_with(id, &options)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err(io::ErrorKind::NotFound.into());
            }
            Ok::<_, io::Error>((file.into_std(), meta.len()))
        })
        .await;
        let Ok(Ok((file, len))) = opened else {
            return response(StatusCode::NOT_FOUND);
        };

        let parsed = if request.method() == Method::GET && !request.headers().contains_key(IF_RANGE)
        {
            let mut ranges = request.headers().get_all(RANGE).iter();
            match (ranges.next(), ranges.next()) {
                (Some(value), None) => Some(parse_range(value.to_str().unwrap_or_default(), len)),
                _ => None,
            }
            .flatten()
        } else {
            None
        };
        let (start, count, status) = match parsed {
            Some(Ok((start, end))) => (start, end - start + 1, StatusCode::PARTIAL_CONTENT),
            Some(Err(())) => {
                let mut reply = response(StatusCode::RANGE_NOT_SATISFIABLE);
                reply.headers_mut().insert(
                    CONTENT_RANGE,
                    format!("bytes */{len}").parse().expect("numeric range"),
                );
                return reply;
            }
            None => (0, len, StatusCode::OK),
        };
        let mut reply = response(status);
        let headers = reply.headers_mut();
        headers.insert(
            CONTENT_TYPE,
            http::HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            CONTENT_DISPOSITION,
            http::HeaderValue::from_static("attachment"),
        );
        headers.insert(ACCEPT_RANGES, http::HeaderValue::from_static("bytes"));
        headers.insert(CONTENT_LENGTH, count.into());
        if status == StatusCode::PARTIAL_CONTENT {
            headers.insert(
                CONTENT_RANGE,
                format!("bytes {start}-{}/{len}", start + count - 1)
                    .parse()
                    .expect("numeric range"),
            );
        }
        if request.method() == Method::GET && count != 0 {
            let mut file = tokio::fs::File::from_std(file);
            if start != 0 && file.seek(io::SeekFrom::Start(start)).await.is_err() {
                return response(StatusCode::INTERNAL_SERVER_ERROR);
            }
            *reply.body_mut() = StreamBody::new(FileChunks(ReaderStream::with_capacity(
                file.take(count),
                16 * 1024,
            )))
            .map_err(Into::into)
            .boxed_unsync();
        }
        reply
    }
}

struct FileChunks(ReaderStream<tokio::io::Take<tokio::fs::File>>);

impl futures_core::Stream for FileChunks {
    type Item = io::Result<Frame<hyper::body::Bytes>>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::pin::Pin::new(&mut self.0)
            .poll_next(cx)
            .map(|item| item.map(|chunk| chunk.map(Frame::data)))
    }
}

fn response(status: StatusCode) -> Response<ResponseBody> {
    let mut reply = Response::new(ResponseBody::default());
    *reply.status_mut() = status;
    reply.headers_mut().insert(
        CACHE_CONTROL,
        http::HeaderValue::from_static("private, no-store"),
    );
    reply
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn parse_range(value: &str, len: u64) -> Option<Result<(u64, u64), ()>> {
    let (unit, range) = value.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (start, end) = range.split_once('-')?;
    let number = |s: &str| {
        (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse::<u64>().unwrap_or(u64::MAX))
    };
    if start.is_empty() {
        let count = number(end)?;
        return Some(if count == 0 || len == 0 {
            Err(())
        } else {
            Ok((len.saturating_sub(count), len - 1))
        });
    }
    let start = number(start)?;
    let end = if end.is_empty() {
        u64::MAX
    } else {
        number(end)?
    };
    Some(if start >= len || start > end {
        Err(())
    } else {
        Ok((start, end.min(len - 1)))
    })
}
