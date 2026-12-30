//! Deletion: mark in the index, erase from the disk, forget. After the mark it only goes forward,
//! and what a crash leaves behind is finished at the next start.

use super::event::Event;
use super::index::Record;
use super::live::Live;
use super::{Inner, disk, now_ms};
use crate::cleanup::{Rule, still_chosen};
use crate::error::Error;
use crate::types::{FileId, FileInfo, FileState, Ownership};
use std::collections::HashMap;
use std::sync::Weak;

pub(super) enum RemoveBy {
    Application,
    /// The rule must still choose the file, now that nothing can change it.
    Rule(Rule),
    /// A new file whose writer has not written a byte.
    NothingWritten,
}

impl Inner {
    /// Delete the file and everything derived from it.
    pub(super) async fn remove(&self, id: FileId, by: RemoveBy) -> Result<(), Error> {
        let mut live = self.live.lock().await;
        let group = self.index.group(id).await?;
        self.refuse_locked(&group).await?;
        match &by {
            RemoveBy::Application => {
                if let Some(id) = recorded_now(&group, &live) {
                    return Err(Error::Recording(id));
                }
            }
            RemoveBy::Rule(rule) => {
                let in_use = |record: &&Record| live.get(&record.info.id).is_some_and(is_alive);
                if let Some(record) = group.iter().find(in_use) {
                    return Err(Error::Busy(record.info.id));
                }
                let files: Vec<FileInfo> = group.iter().map(|r| r.info.clone()).collect();
                if !still_chosen(rule, &files, now_ms(), self.criteria.as_deref()) {
                    return Err(Error::Busy(id));
                }
            }
            RemoveBy::NothingWritten => {}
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
            RemoveBy::Rule(rule) => Some(rule.name),
            RemoveBy::Application | RemoveBy::NothingWritten => None,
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

/// A recording that has a writer. One without it is an ordinary file to delete.
fn recorded_now(group: &[Record], live: &HashMap<FileId, Weak<Live>>) -> Option<FileId> {
    let is_written = |id: &FileId| {
        let file = live.get(id).and_then(Weak::upgrade);
        file.is_some_and(|file| file.progress.borrow().active.is_some())
    };
    let recordings = group
        .iter()
        .filter(|r| r.info.state == FileState::Recording);
    recordings.map(|r| r.info.id).find(is_written)
}

pub(super) fn is_alive<T>(file: &Weak<T>) -> bool {
    file.strong_count() > 0
}
