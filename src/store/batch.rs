//! Operations on every file that matches a filter.

use super::event::Event;
use super::remove::RemoveBy;
use super::{Inner, ListQuery, now_ms};
use crate::cleanup::Filter;
use crate::error::Error;
use crate::types::{Category, FileId, FileInfo, Ownership};
use std::collections::HashMap;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RemoveReport {
    /// With everything derived from the files that matched.
    pub removed: Vec<FileId>,
    /// Matched, but locked or being recorded.
    pub kept: Vec<FileId>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub files: u64,
    /// Bytes loaded so far, not the full size. An external file takes nothing of the store.
    pub bytes: u64,
}

impl Usage {
    fn add(&mut self, file: &FileInfo) {
        self.files += 1;
        if file.ownership == Ownership::Managed {
            self.bytes += file.loaded;
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub total: Usage,
    /// Only the categories that have files.
    pub by_category: HashMap<Category, Usage>,
}

impl Inner {
    async fn select(&self, filter: &Filter) -> Result<Vec<FileInfo>, Error> {
        if filter.uses_custom() && self.criteria.is_none() {
            return Err(Error::NoCriteria);
        }
        let mut files = self.list(&ListQuery::default()).await?;
        files.retain(|file| filter.matches(file, self.criteria.as_deref()));
        Ok(files)
    }

    pub(super) async fn set_locked_where(
        &self,
        filter: &Filter,
        locked: bool,
    ) -> Result<usize, Error> {
        let files = self.select(filter).await?;
        let ids = ids_of(&files, |file| file.locked != locked);
        // Under the lock, so that a cleanup sees it before it deletes a file.
        let live = self.live.lock().await;
        self.index.set_all_locked(&ids, locked).await?;
        drop(live);
        Ok(self.tell_changed(&ids))
    }

    pub(super) async fn set_consumed_where(
        &self,
        filter: &Filter,
        consumed: bool,
    ) -> Result<usize, Error> {
        let files = self.select(filter).await?;
        let ids = ids_of(&files, |file| file.consumed_at.is_some() != consumed);
        let at = consumed.then(now_ms);
        self.index.set_all_consumed(&ids, at).await?;
        self.cleanup_wanted.notify_one();
        Ok(self.tell_changed(&ids))
    }

    fn tell_changed(&self, ids: &[FileId]) -> usize {
        for &id in ids {
            self.emit(Event::Changed { id });
        }
        ids.len()
    }

    pub(super) async fn remove_where(&self, filter: &Filter) -> Result<RemoveReport, Error> {
        let mut report = RemoveReport::default();
        for file in self.select(filter).await? {
            let by = RemoveBy::Filter(filter.clone());
            match self.remove(file.id, by).await {
                Ok(removed) => report.removed.extend(removed),
                Err(Error::Locked(_) | Error::Recording(_)) => report.kept.push(file.id),
                // It went together with its parent, or does not match any more.
                Err(Error::NotFound | Error::Busy(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(report)
    }

    pub(super) async fn stats(&self, filter: &Filter) -> Result<Stats, Error> {
        let mut stats = Stats::default();
        for file in self.select(filter).await? {
            stats.total.add(&file);
            let category = stats.by_category.entry(file.attrs.category.clone());
            category.or_default().add(&file);
        }
        Ok(stats)
    }
}

fn ids_of(files: &[FileInfo], wanted: impl Fn(&FileInfo) -> bool) -> Vec<FileId> {
    let files = files.iter().filter(|file| wanted(file));
    files.map(|file| file.id).collect()
}
