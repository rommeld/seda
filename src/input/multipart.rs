use std::path::Path;

use http::{HeaderMap, Request, header::CONTENT_TYPE};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use super::InputError;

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
/// In addition to `limits`, the parser caps part headers at 64 KiB.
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
    let constraints = multra::Constraints::new()
        .max_fields(limits.parts)
        .size_limit(
            multra::SizeLimit::new()
                .whole_stream(limits.total_bytes as u64)
                .per_field(limits.part_bytes),
        );
    let mut parser = multra::Multipart::with_constraints(
        request.into_body().into_data_stream(),
        boundary,
        constraints,
    )
    .map_err(parse_error)?;
    let dir = tempfile::tempdir_in(scratch).map_err(|_| InputError::Storage)?;
    let mut parts = Vec::new();
    while let Some(mut field) = parser.next_field().await.map_err(parse_error)? {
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
    multra::parse_boundary(header.to_str().map_err(|_| InputError::Invalid)?).map_err(parse_error)
}

fn parse_error(error: multra::Error) -> InputError {
    if error.is_limit_exceeded() {
        InputError::Limit
    } else {
        InputError::Invalid
    }
}
