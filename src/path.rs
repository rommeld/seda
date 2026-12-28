use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct PathError(&'static str);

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
    let mut buf = vec![0; raw.len()];
    let len = decode_into(raw, &mut buf)?;
    buf.truncate(len);
    String::from_utf8(buf).map_err(|_| PathError("invalid UTF-8"))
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

const fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

const fn decode_into(raw: &str, buf: &mut [u8]) -> Result<usize, PathError> {
    let mut bytes = raw.as_bytes();
    let mut len = 0;
    while let [first, rest @ ..] = bytes {
        let byte = if *first == b'%' {
            let [a, b, tail @ ..] = rest else {
                return Err(PathError("invalid percent escape"));
            };
            let (Some(hi), Some(lo)) = (hex(*a), hex(*b)) else {
                return Err(PathError("invalid percent escape"));
            };
            bytes = tail;
            hi * 16 + lo
        } else {
            bytes = rest;
            *first
        };
        if matches!(byte, b'/' | b'\\' | 0) {
            return Err(PathError("forbidden path segment"));
        }
        buf[len] = byte;
        len += 1;
    }
    let decoded = buf.split_at(len).0;
    if matches!(decoded, b"." | b"..") {
        return Err(PathError("forbidden path segment"));
    }
    Ok(len)
}

enum Segment<'a, 'b> {
    Literal(&'b str),
    Capture { name: &'a str, catch_all: bool },
}

const fn next_segment<'a, 'b>(
    path: &mut &'a str,
    count: usize,
    buf: &'b mut [u8],
) -> Result<Segment<'a, 'b>, PathError> {
    let [b'/', rest @ ..] = path.as_bytes() else {
        return Err(PathError("expected an absolute path"));
    };
    let mut len = 0;
    let mut reserved = false;
    while len < rest.len() {
        match rest[len] {
            b'/' if len > 0 => break,
            b'/' | b'?' | b'#' => {
                return Err(PathError(
                    "unexpected query, fragment or empty path segment",
                ));
            }
            b'{' | b'}' | b'*' => reserved = true,
            _ => {}
        }
        len += 1;
    }
    let (raw, tail) = path.split_at(1 + len);
    *path = tail;
    let raw = raw.split_at(1).1;
    if let [b'{', inner @ .., b'}'] = raw.as_bytes() {
        let catch_all = matches!(inner, [b'*', ..]);
        let name = raw.split_at(len - 1).0.split_at(1 + catch_all as usize).1;
        let mut bytes = name.as_bytes();
        if bytes.is_empty() || bytes[0].is_ascii_digit() {
            return Err(PathError("expected a capture name"));
        }
        while let [byte, rest @ ..] = bytes {
            if *byte != b'_' && !byte.is_ascii_alphanumeric() {
                return Err(PathError("expected a capture name"));
            }
            bytes = rest;
        }
        if catch_all && !tail.is_empty() {
            return Err(PathError("catch-all must be last"));
        }
        if !catch_all && count >= 25 {
            return Err(PathError("matchit supports at most 25 named segments"));
        }
        Ok(Segment::Capture { name, catch_all })
    } else if reserved || matches!(raw.as_bytes(), [b':', ..]) {
        Err(PathError("unsupported route syntax"))
    } else {
        let len = match decode_into(raw, buf) {
            Ok(len) => len,
            Err(error) => return Err(error),
        };
        match str::from_utf8(buf.split_at(len).0) {
            Ok(value) => Ok(Segment::Literal(value)),
            Err(_) => Err(PathError("invalid UTF-8")),
        }
    }
}

const fn same_name(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a.as_bytes()[i] != b.as_bytes()[i] {
            return false;
        }
        i += 1;
    }
    true
}

pub const fn route_indices<const N: usize>(
    mut path: &str,
    fields: [&str; N],
    buf: &mut [u8],
) -> [usize; N] {
    assert!(!path.is_empty(), "expected an absolute route path");
    let mut indices = [usize::MAX; N];
    let mut count = 0;
    while !path.is_empty() {
        let name = match next_segment(&mut path, count, buf) {
            Ok(Segment::Capture { name, .. }) => name,
            Ok(Segment::Literal(_)) => continue,
            Err(error) => panic!("{}", error.0),
        };
        let mut field = 0;
        while field < N && !same_name(fields[field], name) {
            field += 1;
        }
        assert!(field < N, "route capture has no matching field");
        assert!(indices[field] == usize::MAX, "duplicate route capture");
        indices[field] = count;
        count += 1;
    }
    assert!(count == N, "field has no matching route capture");
    indices
}

impl Pattern {
    pub fn parse(mut path: &str) -> Result<Self, PathError> {
        let mut canonical = String::new();
        let mut captures: Vec<Capture> = Vec::new();
        let mut buf = vec![0; path.len()];
        let mut position = 0;
        loop {
            canonical.push('/');
            match next_segment(&mut path, captures.len(), &mut buf)? {
                Segment::Literal(value) => canonical.push_str(&encode(value)),
                Segment::Capture { name, catch_all } => {
                    if captures.iter().any(|capture| capture.name == name) {
                        return Err(PathError("duplicate capture name"));
                    }
                    let start = canonical.len();
                    canonical.push_str(if catch_all { "{*" } else { "{" });
                    canonical.push_str(name);
                    canonical.push('}');
                    captures.push(Capture {
                        name: name.into(),
                        position,
                        catch_all,
                        range: start..canonical.len(),
                    });
                }
            }
            if path.is_empty() {
                break;
            }
            position += 1;
        }
        Ok(Self {
            canonical,
            captures,
        })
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
