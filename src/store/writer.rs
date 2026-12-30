//! Writes files whose bytes come from the application: generated content, uploads, recordings.

use super::live::{Role, WriteClaim};
use super::sink::Sink;
use super::{Inner, RemoveBy};
use crate::error::Error;
use crate::ranges::ByteRange;
use crate::types::{FileId, FileInfo, FileState};
use std::sync::Arc;

/// The only writer of a file. Readers get the bytes as they are written.
///
/// Dropped without [`Writer::finish`], an upload stays `Partial` and can be continued with
/// `Store::resume_writing`; a recording is closed as it is and marked `interrupted`.
pub struct Writer {
    /// Taken by `finish` and by drop.
    sink: Option<Sink>,
    position: u64,
}

impl Writer {
    pub(super) async fn open(inner: Arc<Inner>, claim: WriteClaim) -> Result<Self, Error> {
        let position = claim.live.progress.borrow().ranges.available_from(0);
        let sink = Sink::open(inner, claim).await?;
        Ok(Self {
            sink: Some(sink),
            position,
        })
    }

    fn sink(&mut self) -> &mut Sink {
        self.sink
            .as_mut()
            .expect("the sink is taken only when the writer is consumed")
    }

    pub fn id(&mut self) -> FileId {
        self.sink().claim.live.id
    }

    /// Append after the last byte written.
    pub async fn write(&mut self, data: &[u8]) -> Result<(), Error> {
        self.write_at(self.position, data).await
    }

    /// Write anywhere: an upload may send only the ranges that are missing. A recording is
    /// written only at its end.
    pub async fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<(), Error> {
        self.sink().write_at(offset, data).await?;
        self.position = offset + data.len() as u64;
        Ok(())
    }

    /// Ranges still to be written; empty when the size was not declared.
    pub fn missing(&mut self) -> Vec<ByteRange> {
        let progress = self.sink().claim.live.progress.borrow();
        progress
            .size
            .map_or_else(Vec::new, |size| progress.ranges.missing(size))
    }

    /// Make everything written so far survive a crash. It also happens by itself every few
    /// megabytes.
    pub async fn save(&mut self) -> Result<(), Error> {
        self.sink().save().await
    }

    /// Save what is written and let the file go. Once this returns, an upload can be continued by
    /// another writer, while after a plain drop that takes a moment more.
    pub async fn close(mut self) -> Result<(), Error> {
        let sink = self
            .sink
            .take()
            .expect("the sink is taken only when the writer is consumed");
        let inner = Arc::clone(&sink.inner);
        inner.to_end(abandon(sink)).await
    }

    /// Declare the file complete. When bytes are missing it fails and the file stays `Partial`.
    pub async fn finish(mut self) -> Result<FileInfo, Error> {
        let mut sink = self
            .sink
            .take()
            .expect("the sink is taken only when the writer is consumed");
        let inner = Arc::clone(&sink.inner);
        let finish = async move {
            let inner = Arc::clone(&sink.inner);
            let id = sink.claim.live.id;
            if let Err(error) = sink.complete(false).await {
                abandon(sink).await?;
                return Err(error);
            }
            drop(sink);
            inner.info(id).await
        };
        inner.to_end(finish).await
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let Some(sink) = self.sink.take() else {
            return;
        };
        let inner = Arc::clone(&sink.inner);
        inner.spawn(async move {
            let id = sink.claim.live.id;
            match abandon(sink).await {
                Ok(()) | Err(Error::Removed) => {}
                Err(error) => tracing::error!(%id, %error, "cannot close an abandoned file"),
            }
        });
    }
}

async fn abandon(mut sink: Sink) -> Result<(), Error> {
    let (state, empty) = {
        let progress = sink.claim.live.progress.borrow();
        (progress.state, progress.ranges.as_slice().is_empty())
    };
    match (state, empty) {
        (FileState::Recording, false) => sink.complete(true).await,
        (FileState::Recording, true) => {
            let id = sink.claim.live.id;
            match sink.inner.remove(id, RemoveBy::NothingWritten).await {
                Err(Error::Locked(_)) => sink.complete(true).await,
                done => done.map(drop),
            }
        }
        _ => sink.save().await,
    }
}

impl Inner {
    /// Continue an upload that was left `Partial`.
    pub(super) async fn resume_writing(self: &Arc<Self>, id: FileId) -> Result<Writer, Error> {
        let (record, live) = self.open_live(id).await?;
        if record.info.origin.is_some() || record.info.state != FileState::Partial {
            return Err(Error::NotWritable(id));
        }
        let claim = live
            .claim(Role::Application, &self.stop)
            .ok_or(Error::Busy(id))?;
        Writer::open(Arc::clone(self), claim).await
    }
}
