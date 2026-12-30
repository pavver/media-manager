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
use std::pin::Pin;

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, SourceError>> + Send>>;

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
    async fn probe(&self, key: &str) -> Result<SourceInfo, SourceError>;

    /// Send the bytes from `start` to `end`, or to the end of the content without one. A source
    /// without `ranges` is asked only for all of it. With a `version`, any other version is
    /// [`SourceError::Changed`].
    async fn open(
        &self,
        key: &str,
        start: u64,
        end: Option<u64>,
        version: Option<&str>,
    ) -> Result<ByteStream, SourceError>;
}
