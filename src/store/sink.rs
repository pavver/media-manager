//! The only place that writes managed files. Bytes reach the disk first, then the readers, and the
//! index last, so the index never promises bytes a crash could take away.

use super::Inner;
use super::disk;
use super::event::Event;
use super::index::Progress as Saved;
use super::live::{Live, WriteClaim};
use crate::error::Error;
use crate::ranges::{ByteRange, RangeSet};
use crate::types::FileState;
use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::time::Instant;

const SAVE_BYTES: u64 = 4 * 1024 * 1024;
const SAVE_EVERY: Duration = Duration::from_secs(2);
const REPORT_EVERY: Duration = Duration::from_millis(250);

pub(super) struct Sink {
    pub inner: Arc<Inner>,
    pub claim: WriteClaim,
    file: File,
    unsaved: u64,
    saved_at: Instant,
    reported_at: Option<Instant>,
    /// Bytes came since the last report.
    unreported: bool,
}

impl Sink {
    pub async fn open(inner: Arc<Inner>, claim: WriteClaim) -> Result<Self, Error> {
        let path = claim.live.path.clone();
        // A deletion takes the same lock, so it cannot erase the file just before it is created.
        let lock = inner.live.lock().await;
        if claim.live.progress.borrow().removed {
            return Err(Error::Removed);
        }
        disk::make_parent(&path)?;
        let is_new = disk::size_of(&path)?.is_none();
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .await
            .map_err(Error::io(&path))?;
        if is_new {
            disk::sync_parent(&path)?;
        }
        drop(lock);
        Ok(Self {
            inner,
            claim,
            file,
            unsaved: 0,
            saved_at: Instant::now(),
            reported_at: None,
            unreported: false,
        })
    }

    pub async fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        let len = data.len() as u64;
        let end = offset.checked_add(len).ok_or(Error::TooLarge(u64::MAX))?;
        {
            let progress = self.claim.live.progress.borrow();
            if progress.removed {
                return Err(Error::Removed);
            }
            if let Some(size) = progress.size
                && end > size
            {
                return Err(Error::PastEnd(size));
            }
            // A crash leaves only the length of the file to tell what was recorded.
            let written = progress.ranges.total();
            if progress.state == FileState::Recording && offset != written {
                return Err(Error::NotAtEnd(written));
            }
        }
        self.write_file(offset, data)
            .await
            .map_err(Error::io(&self.claim.live.path))?;
        self.claim.live.progress.send_modify(|progress| {
            progress.ranges.insert(ByteRange::new(offset, end));
        });
        self.unsaved += len;
        if self.unsaved >= SAVE_BYTES || self.saved_at.elapsed() >= SAVE_EVERY {
            self.save().await?;
        }
        self.report();
        Ok(())
    }

    async fn write_file(&mut self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(offset)).await?;
        self.file.write_all(data).await?;
        // Without this the bytes may still be on their way when a reader looks for them.
        self.file.flush().await
    }

    fn report(&mut self) {
        if self
            .reported_at
            .is_some_and(|at| at.elapsed() < REPORT_EVERY)
        {
            self.unreported = true;
            return;
        }
        self.reported_at = Some(Instant::now());
        self.report_now();
    }

    fn report_now(&mut self) {
        self.unreported = false;
        let progress = self.claim.live.progress.borrow();
        let told = Event::Progress {
            id: self.claim.live.id,
            loaded: progress.ranges.total(),
            size: progress.size,
        };
        drop(progress);
        self.inner.emit_of(&self.claim.live, told);
    }

    /// Make everything written so far survive a crash.
    pub async fn save(&mut self) -> Result<(), Error> {
        if self.unsaved == 0 {
            return Ok(());
        }
        self.sync_data().await?;
        let state = self.claim.live.progress.borrow().state;
        self.inner.save_state(&self.claim.live, state, None).await?;
        self.unsaved = 0;
        self.saved_at = Instant::now();
        Ok(())
    }

    /// Save and tell everything now, for no more bytes may come for long.
    pub async fn rest(&mut self) -> Result<(), Error> {
        if self.unreported {
            self.report_now();
        }
        self.save().await
    }

    async fn sync_data(&self) -> Result<(), Error> {
        let done = self.file.sync_data().await;
        done.map_err(Error::io(&self.claim.live.path))
    }

    /// Throw away what is loaded: the source has other content now.
    pub async fn reset(&mut self) -> Result<(), Error> {
        self.claim.live.progress.send_modify(|progress| {
            progress.ranges = RangeSet::default();
            progress.size = None;
            progress.version = None;
            progress.epoch += 1;
        });
        // The index lets go of the bytes before the disk does.
        let live = &self.claim.live;
        self.inner
            .save_state(live, FileState::Partial, None)
            .await?;
        self.unsaved = 0;
        let cut = self.file.set_len(0).await;
        cut.map_err(Error::io(&self.claim.live.path))?;
        self.report_now();
        Ok(())
    }

    /// Every byte is there: from now on the file is complete. Without a known size, the bytes
    /// written so far are the whole file.
    pub async fn complete(&mut self, interrupted: bool) -> Result<(), Error> {
        let path = &self.claim.live.path;
        let size = {
            let progress = self.claim.live.progress.borrow();
            let end = progress.ranges.as_slice().last().map_or(0, |r| r.end);
            let size = progress.size.unwrap_or(end);
            if let Some(gap) = progress.ranges.next_gap(0, size) {
                return Err(Error::Incomplete(gap.start));
            }
            size
        };
        self.file.set_len(size).await.map_err(Error::io(path))?;
        self.file.sync_all().await.map_err(Error::io(path))?;
        disk::sync_parent(path)?;
        let ranges = RangeSet::full(size);
        let saved = Saved {
            ranges: &ranges,
            size: Some(size),
            state: FileState::Complete,
            last_error: None,
            interrupted,
        };
        let id = self.claim.live.id;
        let saved = self.inner.index.save_progress(id, &saved).await;
        self.inner.unless_leaving(&self.claim.live, saved).await?;
        self.unsaved = 0;
        self.claim.live.progress.send_modify(|progress| {
            progress.ranges = ranges;
            progress.size = Some(size);
            progress.state = FileState::Complete;
        });
        self.unreported = false;
        self.inner
            .emit_of(&self.claim.live, Event::Completed { id });
        self.inner.cleanup_wanted.notify_one();
        Ok(())
    }

    /// Give up the download, keeping what is loaded.
    pub async fn fail(&mut self, error: &str) -> Result<(), Error> {
        self.sync_data().await?;
        self.unsaved = 0;
        self.inner.fail(&self.claim.live, error).await
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        if self.unreported {
            self.report_now();
        }
    }
}

impl Inner {
    /// Save the progress of an unfinished file. Its bytes must be synced already.
    pub(super) async fn save_state(
        &self,
        live: &Live,
        state: FileState,
        error: Option<&str>,
    ) -> Result<(), Error> {
        let (ranges, size) = {
            let progress = live.progress.borrow();
            (progress.ranges.clone(), progress.size)
        };
        let saved = Saved {
            ranges: &ranges,
            size,
            state,
            last_error: error,
            interrupted: false,
        };
        let saved = self.index.save_progress(live.id, &saved).await;
        self.unless_leaving(live, saved).await
    }
}
