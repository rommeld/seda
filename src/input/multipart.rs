use std::{
    future::poll_fn,
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
    task::{Context, Poll},
};

use futures_core::Stream;
use http::{
    HeaderMap, Request,
    header::{CONTENT_DISPOSITION, CONTENT_TYPE},
};
use http_body_util::{BodyDataStream, BodyExt, LengthLimitError, Limited};
use hyper::body::{Body, Bytes};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use super::InputError;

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
    let boundary = boundary(request.headers())?;
    let mut body = std::pin::pin!(Limited::new(request.into_body(), limits.total_bytes));
    let dir = tempfile::tempdir_in(scratch).map_err(|_| InputError::Storage)?;
    let mut parts = Vec::new();
    {
        let constraint = multer::Constraints::new()
            .size_limit(multer::SizeLimit::new().per_field(limits.part_bytes));
        let input = Arc::new(ParserInput::default());
        let chunks = Chunks {
            stream: body.as_mut().into_data_stream(),
            pending: Bytes::new(),
            input: input.clone(),
        };
        let mut parser = multer::Multipart::with_constraints(chunks, boundary, constraint);
        while let Some(mut field) = input
            .parse(|cx| parser.poll_next_field(cx))
            .await
            .map_err(parse_error)?
        {
            if parts.len() >= limits.parts {
                return Err(InputError::Limit);
            }
            check_disposition(field.headers())?;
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
            while let Some(chunk) = input
                .parse(|cx| Pin::new(&mut field).poll_next(cx))
                .await
                .transpose()
                .map_err(parse_error)?
            {
                file.write_all(&chunk)
                    .await
                    .map_err(|_| InputError::Storage)?;
                bytes += chunk.len() as u64;
            }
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

fn boundary(headers: &HeaderMap) -> Result<String, InputError> {
    let header = headers.get(CONTENT_TYPE).ok_or(InputError::Media)?;
    let essence = header
        .as_bytes()
        .split(|&b| b == b';')
        .next()
        .unwrap_or_default();
    if !essence
        .trim_ascii()
        .eq_ignore_ascii_case(b"multipart/form-data")
    {
        return Err(InputError::Media);
    }
    let media: mime::Mime = header
        .to_str()
        .map_err(|_| InputError::Invalid)?
        .parse()
        .map_err(|_| InputError::Invalid)?;
    let mut boundaries = media.params().filter(|(name, _)| *name == "boundary");
    let (_, value) = boundaries.next().ok_or(InputError::Invalid)?;
    let value = value.as_str();
    if boundaries.next().is_some()
        || value.is_empty()
        || value.len() > 70
        || value.ends_with(' ')
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"'()+_,-./:=? ".contains(&c))
    {
        return Err(InputError::Invalid);
    }
    Ok(value.to_owned())
}

fn check_disposition(headers: &HeaderMap) -> Result<(), InputError> {
    let mut dispositions = headers.get_all(CONTENT_DISPOSITION).iter();
    let value = dispositions.next().ok_or(InputError::Invalid)?;
    let kind = value
        .as_bytes()
        .split(|&b| b == b';')
        .next()
        .unwrap_or_default();
    if dispositions.next().is_some() || !kind.trim_ascii().eq_ignore_ascii_case(b"form-data") {
        return Err(InputError::Invalid);
    }
    Ok(())
}

#[derive(Default)]
struct ParserInput {
    allow_chunk: AtomicBool,
    bytes_without_progress: AtomicUsize,
}

impl ParserInput {
    /// Let Multer parse buffered bytes first. Supply one more chunk only if it cannot advance.
    async fn parse<T>(&self, mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>) -> T {
        poll_fn(|cx| {
            let result = match poll(cx) {
                Poll::Pending => {
                    self.allow_chunk.store(true, Relaxed);
                    let result = poll(cx);
                    self.allow_chunk.store(false, Relaxed);
                    result
                }
                result => result,
            };
            if result.is_ready() {
                self.bytes_without_progress.store(0, Relaxed);
            }
            result
        })
        .await
    }
}

struct Chunks<B> {
    stream: BodyDataStream<B>,
    pending: Bytes,
    input: Arc<ParserInput>,
}

impl<B: Body<Data = Bytes> + Unpin> Stream for Chunks<B>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Item = Result<Bytes, Box<dyn std::error::Error + Send + Sync>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.input.allow_chunk.swap(false, Relaxed) {
            return Poll::Pending;
        }
        while self.pending.is_empty() {
            match std::task::ready!(Pin::new(&mut self.stream).poll_next(cx)) {
                Some(Ok(bytes)) => self.pending = bytes,
                Some(Err(error)) => return Poll::Ready(Some(Err(error.into()))),
                None => return Poll::Ready(None),
            }
        }
        let len = self.pending.len().min(CHUNK_BYTES);
        if self.input.bytes_without_progress.fetch_add(len, Relaxed) + len > NO_PROGRESS_BYTES {
            return Poll::Ready(Some(Err(Box::new(InputError::Limit))));
        }
        cx.waker().wake_by_ref();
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
