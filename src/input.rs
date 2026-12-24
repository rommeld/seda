use http::{HeaderMap, Request, StatusCode, Uri, header::CONTENT_TYPE};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes};
use serde::de::DeserializeOwned;

mod multipart;
pub use multipart::{Part, UploadLimits, Uploads, multipart};

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InputError {
    #[error("unsupported media type")]
    Media,
    #[error("request input exceeds its limit")]
    Limit,
    #[error("malformed request input")]
    Invalid,
    #[error("temporary storage failed")]
    Storage,
}

impl From<InputError> for crate::WriteError {
    fn from(error: InputError) -> Self {
        Self::Public(match error {
            InputError::Media => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            InputError::Limit => StatusCode::PAYLOAD_TOO_LARGE,
            InputError::Invalid => StatusCode::BAD_REQUEST,
            InputError::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FormLimits {
    pub bytes: usize,
    pub fields: usize,
}

impl Default for FormLimits {
    fn default() -> Self {
        Self {
            bytes: 16 * 1024,
            fields: 64,
        }
    }
}

fn media(headers: &HeaderMap, expected: &str) -> Result<mime::Mime, InputError> {
    let value = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .ok_or(InputError::Media)?;
    let media: mime::Mime = value.parse().map_err(|_| InputError::Media)?;
    if media.essence_str() != expected {
        return Err(InputError::Media);
    }
    Ok(media)
}

/// Observe only consumed frames. Use for custom readers instead of the built-in decoders.
pub fn observed<B: Body<Data = Bytes>>(body: B) -> impl Body<Data = Bytes, Error = B::Error> {
    struct ReadBytes(u64, tracing::Span);
    impl ReadBytes {
        fn add(&mut self, n: usize) {
            self.0 += n as u64;
        }
    }
    impl Drop for ReadBytes {
        fn drop(&mut self) {
            tracing::info!(target:"seda.metrics",parent:&self.1,metric="http.server.request.body.size",value=self.0 as f64);
        }
    }
    let mut bytes = ReadBytes(0, tracing::Span::current());
    body.map_frame(move |frame| {
        if let Some(data) = frame.data_ref() {
            ReadBytes::add(&mut bytes, data.len());
        }
        frame
    })
}

async fn collect<B: Body<Data = Bytes>>(body: B, limit: usize) -> Result<Vec<u8>, InputError> {
    let mut body = std::pin::pin!(observed(body));
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|_| InputError::Invalid)?.into_data() {
            if data.len() > limit - bytes.len() {
                return Err(InputError::Limit);
            }
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes)
}

/// Consume the body once; validate business rules on the returned value.
pub async fn form<T: DeserializeOwned, B: Body<Data = Bytes>>(
    request: Request<B>,
    limits: FormLimits,
) -> Result<T, InputError> {
    media(request.headers(), "application/x-www-form-urlencoded")?;
    let bytes = collect(request.into_body(), limits.bytes).await?;
    decode_pairs(&bytes, limits.fields)
}

/// Decode the query without touching the request body.
pub fn query<T: DeserializeOwned>(uri: &Uri) -> Result<T, InputError> {
    decode_pairs(uri.query().unwrap_or_default().as_bytes(), usize::MAX)
}

fn decode_pairs<T: DeserializeOwned>(bytes: &[u8], max_fields: usize) -> Result<T, InputError> {
    for (index, field) in bytes
        .split(|&b| b == b'&')
        .filter(|field| !field.is_empty())
        .enumerate()
    {
        if index >= max_fields {
            return Err(InputError::Limit);
        }
        for (i, &b) in field.iter().enumerate() {
            if b == b'%'
                && !field
                    .get(i + 1..i + 3)
                    .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
            {
                return Err(InputError::Invalid);
            }
        }
        percent_encoding::percent_decode(field)
            .decode_utf8()
            .map_err(|_| InputError::Invalid)?;
    }
    serde_html_form::from_bytes(bytes).map_err(|_| InputError::Invalid)
}

/// Decode a JSON body only after checking its media type and byte limit.
pub async fn json<T: DeserializeOwned, B: Body<Data = Bytes>>(
    request: Request<B>,
    limit: usize,
) -> Result<T, InputError> {
    media(request.headers(), "application/json")?;
    let bytes = collect(request.into_body(), limit).await?;
    serde_json::from_slice(&bytes).map_err(|_| InputError::Invalid)
}
