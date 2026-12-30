//! The server as a source of files: a phone that registers it in its own store gets a cache.

use super::wire::{DownloadFile, FileError, MediaService, Part, StatFile};
use crate::ranges::ByteRange;
use crate::source::{ByteStream, Source, SourceError, SourceInfo};
use crate::types::FileId;
use async_trait::async_trait;
use pv_link::TransportError;
use pv_protocol_core::{CallError, CoreError, Includes, Protocol, ProtocolClient};
use std::sync::Arc;

/// Files of the server; the key is the id the file has there.
///
/// Without a connection downloads wait instead of failing, also while the server refuses the device:
/// after a login or an update of the application they go on.
pub struct RemoteFiles<P: Protocol> {
    client: Arc<ProtocolClient<P>>,
}

impl<P: Protocol> RemoteFiles<P> {
    pub fn new(client: Arc<ProtocolClient<P>>) -> Self {
        Self { client }
    }

    async fn online(&self) -> Result<(), SourceError> {
        let mut state = self.client.transport().state();
        let online = state.wait_for(|state| state.is_online()).await;
        online
            .map(drop)
            .map_err(|_| SourceError::Transient(TransportError::Shutdown.to_string()))
    }
}

#[async_trait]
impl<P> Source for RemoteFiles<P>
where
    P: Protocol + Includes<MediaService>,
{
    async fn probe(&self, key: &str) -> Result<SourceInfo, SourceError> {
        let id = parse(key)?;
        self.online().await?;
        let content = self.client.call(StatFile { id }).await.map_err(failure)?;
        Ok(SourceInfo {
            size: content.size,
            mime: content.mime,
            version: content.version,
            ranges: true,
        })
    }

    async fn open(
        &self,
        key: &str,
        range: Option<ByteRange>,
        version: Option<&str>,
    ) -> Result<ByteStream, SourceError> {
        let part = Part {
            id: parse(key)?,
            start: range.map_or(0, |range| range.start),
            end: range.map(|range| range.end),
            version: version.map(str::to_owned),
        };
        self.online().await?;
        let items = self.client.call_stream(DownloadFile(part));
        let items = items.map_err(failure)?;
        Ok(Box::pin(futures_util::stream::unfold(
            items,
            |mut items| async move {
                let item = items.next().await?;
                Some((item.map_err(failure), items))
            },
        )))
    }
}

fn parse(key: &str) -> Result<FileId, SourceError> {
    let id = key.parse();
    id.map_err(|_| SourceError::Permanent(format!("not a file id: {key:?}")))
}

fn failure(error: CallError<FileError>) -> SourceError {
    let text = error.to_string();
    match error {
        CallError::Domain(FileError::Changed) => SourceError::Changed,
        // The server lacks the bytes for now.
        CallError::Domain(FileError::Download | FileError::Incomplete)
        | CallError::Core(CoreError::Timeout | CoreError::Unavailable | CoreError::Internal) => {
            SourceError::Transient(text)
        }
        CallError::Domain(_) | CallError::Core(_) | CallError::Codec(_) => {
            SourceError::Permanent(text)
        }
        CallError::Transport(_) => SourceError::Transient(text),
    }
}
