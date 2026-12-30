//! Brings the index and the disk back into agreement after a crash, before the store is used.

use super::index::{ListQuery, Progress, Record};
use super::{Inner, disk};
use crate::error::Error;
use crate::ranges::RangeSet;
use crate::types::{FileId, FileState, Ownership};
use std::path::PathBuf;
use std::sync::Arc;

/// What the store found and mended when it was opened.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Deletions that were begun and are now finished.
    pub deletions_finished: usize,
    /// Recordings that were cut short; what was written is kept.
    pub interrupted: Vec<FileId>,
    /// Complete files that vanished and can be fetched again; they are `Partial` now.
    pub to_fetch_again: Vec<FileId>,
    /// Files that vanished and cannot be fetched again; they are `Missing` now.
    pub missing: Vec<FileId>,
    /// Files in the directory of the store that the index does not know. They are left alone;
    /// `Store::remove_orphans` erases them.
    pub orphans: Vec<PathBuf>,
}

impl Inner {
    pub(super) async fn recover(self: &Arc<Self>, resume: bool) -> Result<RecoveryReport, Error> {
        let mut report = RecoveryReport {
            deletions_finished: self.finish_deletions().await?,
            ..Default::default()
        };
        for record in self.index.list(&ListQuery::default()).await? {
            self.mend(&record, &mut report).await?;
        }
        report.orphans = self.orphans().await?;
        if resume {
            self.resume_downloads().await?;
        }
        Ok(report)
    }

    async fn mend(&self, record: &Record, report: &mut RecoveryReport) -> Result<(), Error> {
        let info = &record.info;
        let on_disk = disk::size_of(&info.path)?;
        match info.state {
            FileState::Partial | FileState::Failed => self.mend_partial(record, on_disk).await,
            FileState::Recording => match on_disk {
                Some(size) if size > 0 || info.locked => {
                    report.interrupted.push(info.id);
                    self.close_recording(record, size).await
                }
                None if info.locked => {
                    report.missing.push(info.id);
                    self.save(record, &RangeSet::default(), FileState::Missing)
                        .await
                }
                _ => {
                    self.index.begin_delete(&[info.id]).await?;
                    self.finish_deletions().await.map(drop)
                }
            },
            FileState::Complete if on_disk == info.size => Ok(()),
            FileState::Complete
                if info.origin.is_some() && info.ownership == Ownership::Managed =>
            {
                report.to_fetch_again.push(info.id);
                self.save(record, &RangeSet::default(), FileState::Partial)
                    .await
            }
            FileState::Complete => {
                report.missing.push(info.id);
                self.save(record, &RangeSet::default(), FileState::Missing)
                    .await
            }
            // It may be back: a disk that was not connected last time.
            FileState::Missing if on_disk.is_some() && on_disk == info.size => {
                self.save(record, &RangeSet::default(), FileState::Complete)
                    .await
            }
            FileState::Missing => {
                report.missing.push(info.id);
                Ok(())
            }
        }
    }

    /// Believe only the ranges the disk really holds.
    async fn mend_partial(&self, record: &Record, on_disk: Option<u64>) -> Result<(), Error> {
        let mut ranges = record.ranges.clone();
        ranges.truncate(on_disk.unwrap_or(0));
        if ranges == record.ranges {
            return Ok(());
        }
        self.save(record, &ranges, record.info.state).await
    }

    async fn close_recording(&self, record: &Record, size: u64) -> Result<(), Error> {
        disk::sync(&record.info.path)?;
        let progress = Progress {
            ranges: &RangeSet::full(size),
            size: Some(size),
            state: FileState::Complete,
            last_error: None,
            interrupted: true,
        };
        self.index.save_progress(record.info.id, &progress).await
    }

    async fn save(
        &self,
        record: &Record,
        ranges: &RangeSet,
        state: FileState,
    ) -> Result<(), Error> {
        let progress = Progress {
            ranges,
            size: record.info.size,
            state,
            last_error: record.info.last_error.as_deref(),
            interrupted: record.info.interrupted,
        };
        self.index.save_progress(record.info.id, &progress).await
    }

    async fn resume_downloads(self: &Arc<Self>) -> Result<(), Error> {
        for record in self.index.list(&ListQuery::default()).await? {
            if record.info.state == FileState::Partial && record.info.origin.is_some() {
                match self.resume(record.info.id).await {
                    // The application may have dropped a source; its files can still be read.
                    Ok(()) | Err(Error::UnknownSource(_)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }
}
