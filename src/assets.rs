use std::{collections::HashMap, fmt::Write, io, path::Path};

use cap_std::{ambient_authority, fs::Dir};
use http::{HeaderValue, Method, Request, Response, StatusCode, header::*};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::ResponseBody;

/// A startup snapshot of public release assets. Only manifest entries are served.
pub struct Assets {
    urls: HashMap<String, String>,
    entries: HashMap<String, Asset>,
}

#[derive(Deserialize)]
struct Entry {
    file: String,
    content_type: String,
    gzip: Option<String>,
}

struct Asset {
    content_type: HeaderValue,
    identity: Variant,
    gzip: Option<Variant>,
}

struct Variant {
    bytes: Bytes,
    etag: HeaderValue,
}

impl Variant {
    fn new(bytes: Vec<u8>, encoding: &str) -> Self {
        Self {
            etag: format!("\"{encoding}-{}\"", hex(&Sha256::digest(&bytes)))
                .parse()
                .expect("hex tag"),
            bytes: bytes.into(),
        }
    }
}

impl Assets {
    /// Load a JSON map of logical names to `{file, content_type, gzip?}` entries.
    /// Use a dedicated release directory and a trusted build manifest, never uploads.
    pub fn load(root: &Path, manifest: &[u8]) -> io::Result<Self> {
        let root = Dir::open_ambient_dir(root, ambient_authority())?;
        let manifest: HashMap<String, Entry> = serde_json::from_slice(manifest)?;
        let mut assets = Self {
            urls: HashMap::new(),
            entries: HashMap::new(),
        };
        for (name, entry) in manifest {
            if name.is_empty()
                || matches!(name.as_str(), "." | "..")
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid asset name",
                ));
            }
            let content_type: HeaderValue = entry.content_type.parse().map_err(io::Error::other)?;
            let identity = Variant::new(root.read(entry.file)?, "identity");
            let gzip = entry
                .gzip
                .map(|file| root.read(file).map(|bytes| Variant::new(bytes, "gzip")))
                .transpose()?;
            let mut handle = Sha256::new();
            handle.update(identity.etag.as_bytes());
            if let Some(gzip) = &gzip {
                handle.update(gzip.etag.as_bytes());
            }
            handle.update(content_type.as_bytes());
            let url = format!("/assets/{}/{name}", hex(&handle.finalize()));
            assets.urls.insert(name, url.clone());
            assets.entries.insert(
                url,
                Asset {
                    content_type,
                    identity,
                    gzip,
                },
            );
        }
        Ok(assets)
    }

    pub fn url(&self, name: &str) -> Option<&str> {
        self.urls.get(name).map(String::as_str)
    }

    pub fn serve<B>(&self, request: &Request<B>) -> Response<ResponseBody> {
        let mut reply = Response::<ResponseBody>::default();
        let Some(asset) = self.entries.get(request.uri().path()) else {
            *reply.status_mut() = StatusCode::NOT_FOUND;
            return reply;
        };
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            *reply.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
            reply
                .headers_mut()
                .insert(ALLOW, HeaderValue::from_static("GET, HEAD"));
            return reply;
        }
        reply
            .headers_mut()
            .insert(VARY, HeaderValue::from_static("Accept-Encoding"));
        let (identity, gzip) = preferences(request.headers());
        let (variant, encoded) = match &asset.gzip {
            Some(variant) if gzip != 0 && gzip >= identity => (variant, true),
            _ if identity != 0 => (&asset.identity, false),
            _ => {
                *reply.status_mut() = StatusCode::NOT_ACCEPTABLE;
                return reply;
            }
        };
        let unchanged = matches_tag(request.headers(), &variant.etag);
        let headers = reply.headers_mut();
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=31536000, immutable"),
        );
        headers.insert(ETAG, variant.etag.clone());
        headers.insert(CONTENT_TYPE, asset.content_type.clone());
        if encoded {
            headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        }
        if unchanged {
            *reply.status_mut() = StatusCode::NOT_MODIFIED;
        } else {
            headers.insert(CONTENT_LENGTH, variant.bytes.len().into());
            if request.method() == Method::GET {
                *reply.body_mut() = Full::new(variant.bytes.clone())
                    .map_err(Into::into)
                    .boxed_unsync();
            }
        }
        reply
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").expect("writing to String cannot fail");
    }
    text
}

fn preferences(headers: &http::HeaderMap) -> (u16, u16) {
    let (mut identity, mut gzip, mut wildcard) = (None, None, None);
    for token in headers
        .get_all(ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
    {
        let (coding, q) = if let Some((coding, parameter)) = token.split_once(';') {
            let Some((name, weight)) = parameter.trim().split_once('=') else {
                continue;
            };
            if !name.eq_ignore_ascii_case("q") {
                continue;
            }
            let Some(q) = quality(weight) else {
                continue;
            };
            (coding, q)
        } else {
            (token, 1000)
        };
        match coding.trim().to_ascii_lowercase().as_str() {
            "identity" => identity = Some(q),
            "gzip" => gzip = Some(q),
            "*" => wildcard = Some(q),
            _ => {}
        }
    }
    (
        identity.unwrap_or(if wildcard == Some(0) { 0 } else { 1000 }),
        gzip.or(wildcard).unwrap_or(0),
    )
}

fn quality(value: &str) -> Option<u16> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match whole {
        "1" if fraction.bytes().all(|b| b == b'0') => Some(1000),
        "0" => Some(
            fraction
                .bytes()
                .zip([100, 10, 1])
                .map(|(b, place)| u16::from(b - b'0') * place)
                .sum(),
        ),
        _ => None,
    }
}

fn matches_tag(headers: &http::HeaderMap, etag: &HeaderValue) -> bool {
    headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|field| {
            if field.trim() == "*" {
                return true;
            }
            let mut rest = field;
            while !rest.trim().is_empty() {
                rest = rest.trim_start();
                if let Some(next) = rest.strip_prefix(',') {
                    rest = next;
                    continue;
                }
                let candidate = rest.strip_prefix("W/").unwrap_or(rest);
                let Some(end) = candidate
                    .strip_prefix('"')
                    .and_then(|tag| tag.find('"'))
                    .map(|i| i + 2)
                else {
                    break;
                };
                rest = candidate[end..].trim_start();
                if !rest.is_empty() && !rest.starts_with(',') {
                    break;
                }
                if &candidate.as_bytes()[..end] == etag.as_bytes() {
                    return true;
                }
            }
            false
        })
}
