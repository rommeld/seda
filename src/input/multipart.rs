use std::{collections::HashSet, path::Path};

use http::{
    HeaderMap, Request,
    header::{CONTENT_DISPOSITION, CONTENT_TYPE},
};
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
    /// Link a staged part into a trusted directory on the same filesystem.
    /// Never replaces an existing destination. The caller owns cleanup of the link.
    pub fn link(&self, index: usize, destination: &Path) -> std::io::Result<()> {
        if index >= self.parts.len() {
            return Err(std::io::ErrorKind::NotFound.into());
        }
        std::fs::hard_link(self.dir.path().join(index.to_string()), destination)
    }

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
        super::observed(request.into_body()).into_data_stream(),
        boundary,
        constraints,
    )
    .map_err(parse_error)?;
    let dir = tempfile::tempdir_in(scratch).map_err(|_| InputError::Storage)?;
    let mut parts = Vec::new();
    while let Some(mut field) = parser.next_field().await.map_err(parse_error)? {
        validate_disposition(field.headers())?;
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

fn validate_disposition(headers: &HeaderMap) -> Result<(), InputError> {
    let value = headers
        .get(CONTENT_DISPOSITION)
        .ok_or(InputError::Invalid)?;
    let (kind, mut rest) = take_token(value.as_bytes().trim_ascii_start());
    if !kind.eq_ignore_ascii_case(b"form-data") {
        return Err(InputError::Invalid);
    }
    let mut keys = HashSet::new();
    rest = rest.trim_ascii_start();
    while !rest.is_empty() {
        let parameters = rest.strip_prefix(b";").ok_or(InputError::Invalid)?;
        let (key, after_key) = take_token(parameters.trim_ascii_start());
        if key.is_empty() || !keys.insert(key.to_ascii_lowercase()) {
            return Err(InputError::Invalid);
        }
        let value = after_key
            .trim_ascii_start()
            .strip_prefix(b"=")
            .ok_or(InputError::Invalid)?;
        let value = value.trim_ascii_start();
        rest = if let Some(quoted) = value.strip_prefix(b"\"") {
            after_quoted_value(quoted).ok_or(InputError::Invalid)?
        } else {
            let (token, tail) = take_token(value);
            if token.is_empty() {
                return Err(InputError::Invalid);
            }
            tail
        };
        rest = rest.trim_ascii_start();
    }
    Ok(())
}

fn take_token(bytes: &[u8]) -> (&[u8], &[u8]) {
    let end = bytes
        .iter()
        .position(|byte| !(b'!'..=b'~').contains(byte) || b"()<>@,;:\\\"/[]?=".contains(byte))
        .unwrap_or(bytes.len());
    bytes.split_at(end)
}

fn after_quoted_value(mut bytes: &[u8]) -> Option<&[u8]> {
    loop {
        match bytes {
            [b'"', tail @ ..] => return Some(tail),
            [b'\\', _, tail @ ..] => bytes = tail,
            [b'\\'] | [] => return None,
            [_, tail @ ..] => bytes = tail,
        }
    }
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
