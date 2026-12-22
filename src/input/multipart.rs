use std::{
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    task::{Context, Poll},
};

use futures_core::Stream;
use http::Request;
use http_body_util::{BodyDataStream, BodyExt, LengthLimitError, Limited};
use hyper::body::{Body, Bytes};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use super::{InputError, media};

const CHUNK_BYTES: usize = 16 * 1024;
const NO_PROGRESS_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug)]
pub struct UploadLimits {
    pub parts: usize,
    pub part_bytes: u64,
    pub total_bytes: usize,
}

#[derive(Debug)]
pub struct Part {
    pub name: String,
    pub filename: Option<String>,
    pub bytes: u64,
}

/// Owns the private temporary directory. Dropping this value deletes all parts.
#[derive(Debug)]
pub struct Uploads {
    dir: TempDir,
    parts: Vec<Part>,
}

impl Uploads {
    pub fn parts(&self) -> &[Part] {
        &self.parts
    }

    pub async fn open(&self, index: usize) -> std::io::Result<tokio::fs::File> {
        if index >= self.parts.len() {
            return Err(std::io::ErrorKind::NotFound.into());
        }
        tokio::fs::File::open(self.dir.path().join(index.to_string())).await
    }
}

/// Stream every part to a private, request-owned temporary directory.
/// Configure `scratch` outside any public asset root. Submitted names are metadata only.
/// Stop if the parser reads over 64 KiB without yielding a header or data chunk.
pub async fn multipart<B>(
    request: Request<B>,
    scratch: &Path,
    limits: UploadLimits,
) -> Result<Uploads, InputError>
where
    B: Body<Data = Bytes> + Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let media = media(request.headers(), "multipart/form-data")?;
    let boundary = media
        .get_param("boundary")
        .map(|v| v.as_str())
        .filter(|b| {
            !b.is_empty()
                && b.len() <= 70
                && !b.ends_with(' ')
                && b.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"'()+_,-./:=? ".contains(&c))
        })
        .ok_or(InputError::Invalid)?;
    let mut body = std::pin::pin!(Limited::new(request.into_body(), limits.total_bytes));
    let dir = tempfile::tempdir_in(scratch).map_err(|_| InputError::Storage)?;
    let mut parts = Vec::new();
    {
        let constraint = multer::Constraints::new()
            .size_limit(multer::SizeLimit::new().per_field(limits.part_bytes));
        let progress = Arc::new(AtomicUsize::new(0));
        let chunks = Chunks {
            stream: body.as_mut().into_data_stream(),
            pending: Bytes::new(),
            pause: false,
            progress: progress.clone(),
        };
        let mut parser = multer::Multipart::with_constraints(chunks, boundary, constraint);
        while let Some(mut field) = parser.next_field().await.map_err(parse_error)? {
            progress.store(0, Relaxed);
            if parts.len() >= limits.parts {
                return Err(InputError::Limit);
            }
            let name = field.name().ok_or(InputError::Invalid)?.to_owned();
            let filename = field.file_name().map(str::to_owned);
            let path = dir.path().join(parts.len().to_string());
            let mut file = tokio::fs::File::from_std(
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)
                    .map_err(|_| InputError::Storage)?,
            );
            let mut bytes = 0;
            while let Some(chunk) = field.chunk().await.map_err(parse_error)? {
                progress.store(0, Relaxed);
                file.write_all(&chunk)
                    .await
                    .map_err(|_| InputError::Storage)?;
                bytes += chunk.len() as u64;
            }
            progress.store(0, Relaxed);
            file.flush().await.map_err(|_| InputError::Storage)?;
            parts.push(Part {
                name,
                filename,
                bytes,
            });
        }
    }
    while let Some(frame) = body.frame().await {
        frame.map_err(|e| body_error(e.as_ref()))?;
    }
    Ok(Uploads { dir, parts })
}

struct Chunks<B> {
    stream: BodyDataStream<B>,
    pending: Bytes,
    pause: bool,
    progress: Arc<AtomicUsize>,
}

impl<B: Body<Data = Bytes> + Unpin> Stream for Chunks<B>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Item = Result<Bytes, Box<dyn std::error::Error + Send + Sync>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if std::mem::take(&mut self.pause) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        while self.pending.is_empty() {
            match std::task::ready!(Pin::new(&mut self.stream).poll_next(cx)) {
                Some(Ok(bytes)) => self.pending = bytes,
                Some(Err(error)) => return Poll::Ready(Some(Err(error.into()))),
                None => return Poll::Ready(None),
            }
        }
        self.pause = true;
        let len = self.pending.len().min(CHUNK_BYTES);
        if self.progress.fetch_add(len, Relaxed) + len > NO_PROGRESS_BYTES {
            return Poll::Ready(Some(Err(Box::new(InputError::Limit))));
        }
        Poll::Ready(Some(Ok(self.pending.split_to(len))))
    }
}

fn body_error(error: &(dyn std::error::Error + 'static)) -> InputError {
    if error.is::<LengthLimitError>()
        || error.downcast_ref::<InputError>() == Some(&InputError::Limit)
    {
        InputError::Limit
    } else {
        InputError::Invalid
    }
}

fn parse_error(error: multer::Error) -> InputError {
    match error {
        multer::Error::FieldSizeExceeded { .. } | multer::Error::StreamSizeExceeded { .. } => {
            InputError::Limit
        }
        multer::Error::StreamReadFailed(cause) => body_error(cause.as_ref()),
        _ => InputError::Invalid,
    }
}
