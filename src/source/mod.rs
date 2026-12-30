//! Where files are fetched from. An application adds its own sources by implementing [`Source`].

#[cfg(feature = "source-http")]
mod address;
#[cfg(feature = "source-http")]
mod http;

#[cfg(feature = "source-http")]
pub use http::{HttpConfig, HttpSource};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::pin::Pin;

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, SourceError>> + Send>>;

/// What to ask a source for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Request {
    /// The key of the origin.
    pub key: String,
    pub headers: Headers,
}

impl Request {
    pub fn new(key: impl Into<String>, headers: Headers) -> Self {
        let key = key.into();
        Self { key, headers }
    }
}

/// Names and values a source is to send along, such as `Referer` or `Cookie`. The values may be
/// secrets, so only the names are printed. The index keeps them as plain text.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }
}

impl<N: Into<String>, V: Into<String>> FromIterator<(N, V)> for Headers {
    fn from_iter<I: IntoIterator<Item = (N, V)>>(headers: I) -> Self {
        let headers = headers.into_iter();
        Self(headers.map(|(n, v)| (n.into(), v.into())).collect())
    }
}

impl<N: Into<String>, V: Into<String>, const LEN: usize> From<[(N, V); LEN]> for Headers {
    fn from(headers: [(N, V); LEN]) -> Self {
        headers.into_iter().collect()
    }
}

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.iter().map(|(name, _)| name))
            .finish()
    }
}

/// What a source knows about its content before sending it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceInfo {
    pub size: Option<u64>,
    pub mime: Option<String>,
    /// Changes whenever the content does.
    pub version: Option<String>,
    /// Whether `open` can start in the middle and stop before the end.
    pub ranges: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    /// Worth another try later.
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    Permanent(String),
    /// The content is no longer the version that was asked for.
    #[error("the content changed at its source")]
    Changed,
}

#[async_trait]
pub trait Source: Send + Sync {
    async fn probe(&self, request: &Request) -> Result<SourceInfo, SourceError>;

    /// Send the bytes from `start` to `end`, or to the end of the content without one. A source
    /// without `ranges` is asked only for all of it. With a `version`, any other version is
    /// [`SourceError::Changed`].
    async fn open(
        &self,
        request: &Request,
        start: u64,
        end: Option<u64>,
        version: Option<&str>,
    ) -> Result<ByteStream, SourceError>;
}
