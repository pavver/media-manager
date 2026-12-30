//! Deletion: mark in the index, erase from the disk, forget. After the mark it only goes forward,
//! and what a crash leaves behind is finished at the next start.

use super::event::Event;
use super::index::Record;
use super::{Inner, disk};
use crate::error::Error;
use crate::types::{FileId, FileInfo, FileState, Ownership};
use std::sync::Weak;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RemoveBy {
    Application,
    /// A rule spares files that are in use; its name goes to the event.
    Rule(String),
    /// A recording that ended before its first byte.
    EmptyRecording,
}

impl Inner {
    /// Delete the file and everything derived from it.
    pub(super) async fn remove(&self, id: FileId, by: RemoveBy) -> Result<(), Error> {
        let mut live = self.live.lock().await;
        let group = self.index.group(id).await?;
        self.refuse_locked(&group).await?;
        let in_use = |record: &&Record| live.get(&record.info.id).is_some_and(is_alive);
        match &by {
            RemoveBy::Application => {
                if let Some(record) = group.iter().find(|r| r.info.state == FileState::Recording) {
                    return Err(Error::Recording(record.info.id));
                }
            }
            RemoveBy::Rule(_) => {
                if let Some(record) = group.iter().find(in_use) {
                    return Err(Error::Busy(record.info.id));
                }
            }
            RemoveBy::EmptyRecording => {}
        }
        let ids: Vec<FileId> = group.iter().map(|record| record.info.id).collect();
        self.index.begin_delete(&ids).await?;
        for id in &ids {
            if let Some(file) = live.remove(id).and_then(|file| file.upgrade()) {
                file.mark_removed();
            }
        }
        drop(live);

        let rule = match by {
            RemoveBy::Rule(rule) => Some(rule),
            RemoveBy::Application | RemoveBy::EmptyRecording => None,
        };
        for id in ids {
            self.emit(Event::Removed {
                id,
                rule: rule.clone(),
            });
        }
        self.erase(group.iter().map(|record| &record.info)).await
    }

    async fn refuse_locked(&self, group: &[Record]) -> Result<(), Error> {
        if let Some(record) = group.iter().find(|record| record.info.locked) {
            return Err(Error::Locked(record.info.id));
        }
        let mut parent = group.first().and_then(|record| record.info.attrs.parent);
        while let Some(id) = parent {
            let above = match self.index.get(id).await {
                Ok(above) => above.info,
                Err(Error::NotFound) => break,
                Err(error) => return Err(error),
            };
            if above.locked {
                return Err(Error::Locked(id));
            }
            parent = above.attrs.parent;
        }
        Ok(())
    }

    /// Finish the deletions that were begun: after a crash, or when a file could not be erased.
    pub(super) async fn finish_deletions(&self) -> Result<usize, Error> {
        let begun = self.index.deleting().await?;
        self.erase(begun.iter().map(|record| &record.info)).await?;
        Ok(begun.len())
    }

    /// Erase what can be erased; the first failure is returned, and that file stays marked.
    async fn erase(&self, files: impl Iterator<Item = &FileInfo>) -> Result<(), Error> {
        let mut result = Ok(());
        for file in files {
            let erased = match file.ownership {
                Ownership::Managed => disk::erase(&file.path),
                Ownership::External => Ok(()),
            };
            let done = match erased {
                Ok(()) => self.index.forget(file.id).await,
                Err(error) => Err(error),
            };
            result = result.and(done);
        }
        result
    }
}

pub(super) fn is_alive<T>(file: &Weak<T>) -> bool {
    file.strong_count() > 0
}
