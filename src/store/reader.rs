//! Reads a file from the disk, waiting for the bytes that are still on their way.

use super::live::{Live, Presence, Progress};
use super::{Inner, now_ms};
use crate::error::Error;
use crate::types::{FileId, FileInfo, FileState};
use bytes::Bytes;
use futures_util::Stream;
use std::io::{ErrorKind, SeekFrom};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::watch;

const CHUNK: u64 = 128 * 1024;

/// An open file. While it exists, cleanup does not touch the file; deleted by hand, the file
/// can still be read to its end, and a download goes on for it.
pub struct Reader {
    inner: Arc<Inner>,
    live: Arc<Live>,
    presence: Presence,
    progress: watch::Receiver<Progress>,
    info: FileInfo,
    /// Opened with the first byte: the file of a download that has not begun does not exist yet.
    file: Option<File>,
    position: u64,
    end: Option<u64>,
    epoch: u64,
}

enum Step {
    Read(u64),
    Wait,
    Done,
}

impl Reader {
    pub(super) fn new(
        inner: Arc<Inner>,
        live: Arc<Live>,
        info: FileInfo,
        start: u64,
        end: Option<u64>,
    ) -> Self {
        let progress = live.progress.subscribe();
        let epoch = progress.borrow().epoch;
        let presence = live.enter(start);
        Self {
            inner,
            live,
            presence,
            progress,
            info,
            file: None,
            position: start,
            end,
            epoch,
        }
    }

    pub fn id(&self) -> FileId {
        self.live.id
    }

    /// The file as it was when the reader was opened.
    pub fn info(&self) -> &FileInfo {
        &self.info
    }

    /// Open the file on the disk now, so that a deletion can no longer take it away. Without this
    /// it is opened with the first read.
    pub(super) async fn open_now(&mut self) -> Result<(), Error> {
        match File::open(&self.live.path).await {
            Ok(file) => {
                self.file = Some(file);
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(&self.live.path)(e)),
        }
    }

    /// Size of the file, once it is known. Waits for a download to learn it; `None` when it is
    /// known only at the end, as with a recording.
    pub async fn size(&mut self) -> Result<Option<u64>, Error> {
        if self.progress.borrow().size.is_none() {
            // It counts as waiting for bytes, so the download does not wait for a free slot.
            self.presence.waits_at(self.position);
        }
        let known = self
            .progress
            .wait_for(|p| {
                p.size.is_some()
                    || p.removed
                    || p.active.is_none()
                    || !p.ranges.as_slice().is_empty()
                    || p.state == FileState::Recording
            })
            .await
            .map_err(|_| Error::Closed)
            .and_then(|known| match known.size {
                Some(size) => Ok(Some(size)),
                None if known.removed => Err(Error::Removed),
                None if known.state == FileState::Failed => Err(failure(&known)),
                None => Ok(None),
            });
        // Only now, when the progress is not borrowed: whoever holds both takes the readers first.
        self.presence.at(self.position);
        known
    }

    /// Fail now if the next byte cannot come: it is not there and nothing is loading it.
    #[cfg(feature = "http")]
    pub(crate) fn check(&self) -> Result<(), Error> {
        self.step(&self.progress.borrow()).map(drop)
    }

    /// Read only this range from now on.
    #[cfg(feature = "http")]
    pub(crate) fn narrow(&mut self, range: crate::ranges::ByteRange) {
        self.position = range.start;
        self.end = Some(range.end);
        self.presence.at(self.position);
    }

    /// Bytes that can be read without waiting; waits for the first of them. Zero at the end.
    #[cfg(feature = "http")]
    pub(crate) async fn ready(&mut self) -> Result<u64, Error> {
        loop {
            let step = self.step(&self.progress.borrow())?;
            match step {
                Step::Read(_) => {
                    let progress = self.progress.borrow();
                    return Ok(progress.ranges.available_from(self.position));
                }
                Step::Done => return Ok(0),
                Step::Wait => self.wait().await?,
            }
        }
    }

    /// Next piece of the file; `None` at its end.
    pub async fn next(&mut self) -> Result<Option<Bytes>, Error> {
        loop {
            let step = self.step(&self.progress.borrow())?;
            match step {
                Step::Read(len) => return self.read(len).await.map(Some),
                Step::Done => return Ok(None),
                Step::Wait => self.wait().await?,
            }
        }
    }

    pub fn into_stream(self) -> impl Stream<Item = Result<Bytes, Error>> + Send {
        futures_util::stream::try_unfold(self, |mut reader| async move {
            Ok(reader.next().await?.map(|bytes| (bytes, reader)))
        })
    }

    fn step(&self, progress: &Progress) -> Result<Step, Error> {
        if progress.epoch != self.epoch {
            return Err(Error::SourceChanged);
        }
        let end = match (progress.size, self.end) {
            (Some(size), Some(end)) => Some(size.min(end)),
            (size, end) => size.or(end),
        };
        let left = end.map_or(u64::MAX, |end| end.saturating_sub(self.position));
        if left == 0 {
            return Ok(Step::Done);
        }
        let ready = progress.ranges.available_from(self.position).min(left);
        if ready > 0 {
            return Ok(Step::Read(ready.min(CHUNK)));
        }
        if progress.removed {
            return Err(Error::Removed);
        }
        match (&progress.active, progress.state) {
            (Some(_), _) => Ok(Step::Wait),
            (None, FileState::Failed) => Err(failure(progress)),
            (None, FileState::Missing) => Err(Error::Missing),
            (None, _) => Err(Error::Incomplete(self.position)),
        }
    }

    async fn wait(&mut self) -> Result<(), Error> {
        self.presence.waits_at(self.position);
        // The receiver remembers which change it has seen, so none is missed in between.
        let (position, epoch) = (self.position, self.epoch);
        self.progress
            .wait_for(|p| {
                p.ranges.available_from(position) > 0
                    || p.size.is_some_and(|size| size <= position)
                    || p.active.is_none()
                    || p.removed
                    || p.epoch != epoch
            })
            .await
            .map_err(|_| Error::Closed)?;
        self.presence.at(self.position);
        Ok(())
    }

    async fn read(&mut self, len: u64) -> Result<Bytes, Error> {
        let read = async {
            let file = match &mut self.file {
                Some(file) => file,
                None => self.file.insert(File::open(&self.live.path).await?),
            };
            let mut buffer = vec![0; len as usize];
            file.seek(SeekFrom::Start(self.position)).await?;
            file.read_exact(&mut buffer).await?;
            Ok(buffer)
        };
        let buffer = match read.await {
            Ok(buffer) => buffer,
            Err(_) if self.progress.borrow().removed => return Err(Error::Removed),
            Err(e) => return Err(Error::io(&self.live.path)(e)),
        };
        // Bytes thrown away during the read may already have been overwritten.
        if self.progress.borrow().epoch != self.epoch {
            return Err(Error::SourceChanged);
        }
        self.position += len;
        self.presence.at(self.position);
        Ok(buffer.into())
    }
}

fn failure(progress: &Progress) -> Error {
    Error::Download(progress.error.clone().unwrap_or_default())
}

impl Drop for Reader {
    fn drop(&mut self) {
        if self.inner.stop.is_cancelled() {
            return;
        }
        let inner = Arc::clone(&self.inner);
        let id = self.live.id;
        self.file = None;
        if self.presence.leave() {
            let live = Arc::clone(&self.live);
            self.inner.spawn(async move { inner.let_go(&live).await });
            return;
        }
        self.inner.spawn(async move {
            inner.touch(id, now_ms()).await;
            inner.cleanup_wanted.notify_one();
        });
    }
}
