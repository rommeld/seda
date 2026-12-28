use crate::path::{PathError, Pattern, encode};
use http::Method;

/// Both functions use capture order, with a final catch-all joined by `/`.
pub struct Codec<P> {
    pub decode: fn(&[String]) -> Option<P>,
    pub encode: fn(&P) -> Vec<String>,
}

pub struct Route<P> {
    pub(crate) method: Method,
    pub(crate) pattern: Pattern,
    pub(crate) codec: Codec<P>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Action {
    pub method: Method,
    pub url: String,
}

impl<P> Route<P> {
    pub fn new(method: Method, path: &'static str, codec: Codec<P>) -> Result<Self, PathError> {
        Ok(Self {
            method,
            pattern: Pattern::parse(path)?,
            codec,
        })
    }

    pub fn href(&self, params: &P) -> Result<String, PathError> {
        self.pattern.render(&(self.codec.encode)(params))
    }

    pub fn href_with(
        &self,
        params: &P,
        query: &[(&str, &str)],
        fragment: Option<&str>,
    ) -> Result<String, PathError> {
        let mut url = self.href(params)?;
        for (i, (key, value)) in query.iter().enumerate() {
            url.push(if i == 0 { '?' } else { '&' });
            url.push_str(&encode(key));
            url.push('=');
            url.push_str(&encode(value));
        }
        if let Some(fragment) = fragment {
            url.push('#');
            url.push_str(&encode(fragment));
        }
        Ok(url)
    }

    pub fn action(&self, params: &P) -> Result<Action, PathError> {
        Ok(Action {
            method: self.method.clone(),
            url: self.href(params)?,
        })
    }
}
