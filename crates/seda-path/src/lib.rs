use std::{error::Error, fmt};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathError(&'static str);

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl Error for PathError {}

pub fn encode(value: &str) -> String {
    utf8_percent_encode(value, COMPONENT).to_string()
}

fn validate(value: &str) -> Result<(), PathError> {
    if matches!(value, "." | "..") || value.contains(['/', '\\', '\0']) {
        return Err(PathError("forbidden path segment"));
    }
    Ok(())
}

fn decode(raw: &str) -> Result<String, PathError> {
    for (index, _) in raw.match_indices('%') {
        if !raw.as_bytes()[index + 1..]
            .get(..2)
            .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
        {
            return Err(PathError("invalid percent escape"));
        }
    }
    let value = percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| PathError("invalid UTF-8"))?;
    validate(&value)?;
    Ok(value.into_owned())
}

fn parts(path: &str) -> Result<impl Iterator<Item = &str>, PathError> {
    let rest = path
        .strip_prefix('/')
        .ok_or(PathError("expected an absolute path"))?;
    if path.contains(['?', '#']) || path.contains("//") {
        return Err(PathError(
            "unexpected query, fragment or empty path segment",
        ));
    }
    Ok(rest.split('/'))
}

pub struct RequestPath {
    pub canonical: String,
    pub segments: Vec<String>,
}

impl RequestPath {
    pub fn parse(path: &str) -> Result<Self, PathError> {
        let mut canonical = String::new();
        let mut segments = Vec::new();
        for raw in parts(path)? {
            let value = decode(raw)?;
            canonical.push('/');
            canonical.push_str(&encode(&value));
            segments.push(value);
        }
        Ok(Self {
            canonical,
            segments,
        })
    }
}

#[derive(Clone)]
pub struct Pattern {
    pub canonical: String,
    captures: Vec<Capture>,
}

#[derive(Clone)]
struct Capture {
    name: String,
    position: usize,
    catch_all: bool,
    range: std::ops::Range<usize>,
}

impl Pattern {
    pub fn parse(path: &str) -> Result<Self, PathError> {
        let mut canonical = String::new();
        let mut captures: Vec<Capture> = Vec::new();
        let mut segments = parts(path)?.enumerate().peekable();
        while let Some((position, raw)) = segments.next() {
            canonical.push('/');
            if let Some(inner) = raw.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                let catch_all = inner.starts_with('*');
                let name = inner.strip_prefix('*').unwrap_or(inner);
                if name.is_empty()
                    || name.starts_with(|c: char| c.is_ascii_digit())
                    || !name.bytes().all(|c| c == b'_' || c.is_ascii_alphanumeric())
                {
                    return Err(PathError("expected a capture name"));
                }
                if catch_all && segments.peek().is_some() {
                    return Err(PathError("catch-all must be last"));
                }
                if captures.iter().any(|capture| capture.name == name) {
                    return Err(PathError("duplicate capture name"));
                }
                if !catch_all && captures.len() >= 25 {
                    return Err(PathError("matchit supports at most 25 named segments"));
                }
                let start = canonical.len();
                canonical.push_str(raw);
                captures.push(Capture {
                    name: name.into(),
                    position,
                    catch_all,
                    range: start..canonical.len(),
                });
            } else {
                if raw.contains(['{', '}', '*']) || raw.starts_with(':') {
                    return Err(PathError("unsupported route syntax"));
                }
                canonical.push_str(&encode(&decode(raw)?));
            }
        }
        Ok(Self {
            canonical,
            captures,
        })
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.captures.iter().map(|capture| capture.name.as_str())
    }

    pub fn values(&self, mut segments: Vec<String>) -> Vec<String> {
        self.captures
            .iter()
            .map(|capture| {
                if capture.catch_all {
                    segments[capture.position..].join("/")
                } else {
                    std::mem::take(&mut segments[capture.position])
                }
            })
            .collect()
    }

    pub fn render(&self, values: &[String]) -> Result<String, PathError> {
        if values.len() != self.captures.len() {
            return Err(PathError("wrong number of captures"));
        }
        let mut path = String::new();
        let mut start = 0;
        for (capture, value) in self.captures.iter().zip(values) {
            path.push_str(&self.canonical[start..capture.range.start]);
            if value.is_empty() || value.starts_with('/') || value.contains("//") {
                return Err(PathError("empty capture segment"));
            }
            if capture.catch_all {
                for (i, part) in value.split('/').enumerate() {
                    if i != 0 {
                        path.push('/');
                    }
                    validate(part)?;
                    path.push_str(&encode(part));
                }
            } else {
                validate(value)?;
                path.push_str(&encode(value));
            }
            start = capture.range.end;
        }
        path.push_str(&self.canonical[start..]);
        Ok(path)
    }
}

#[derive(Clone)]
pub struct Prefix(String);

impl Prefix {
    pub fn new(path: &str) -> Result<Self, PathError> {
        let pattern = Pattern::parse(path)?;
        if !pattern.captures.is_empty() {
            return Err(PathError("scope prefixes must be literal"));
        }
        Ok(Self(pattern.canonical))
    }

    pub fn matches(&self, path: &str) -> bool {
        path.strip_prefix(&self.0)
            .is_some_and(|rest| self.0.ends_with('/') || rest.is_empty() || rest.starts_with('/'))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}
