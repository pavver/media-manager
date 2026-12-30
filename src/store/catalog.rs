//! Adds files and finds them, with the state in memory of those in use. The callers that pass a
//! `live` map hold its lock.

use super::index::Record;
use super::live::{Live, Role};
use super::remove::RemoveBy;
use super::{Event, Inner, ListQuery, Writer, now_ms};
use crate::error::Error;
use crate::ranges::RangeSet;
use crate::source::Headers;
use crate::types::{CopyKind, FileAttrs, FileId, FileInfo, FileState, Origin, Ownership};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

type LiveMap = HashMap<FileId, Weak<Live>>;

impl Inner {
    pub(super) fn new_info(&self, attrs: FileAttrs, copy: CopyKind) -> FileInfo {
        let id = FileId::random();
        let now = now_ms();
        FileInfo {
            id,
            attrs,
            origin: None,
            version: None,
            ownership: Ownership::Managed,
            path: self.index.managed_path(id),
            locked: false,
            sole_copy: copy == CopyKind::Sole,
            size: None,
            loaded: 0,
            state: FileState::Partial,
            last_error: None,
            interrupted: false,
            created_at: now,
            accessed_at: now,
            consumed_at: None,
        }
    }

    /// Insert a new file.
    pub(super) async fn add(&self, info: FileInfo, headers: Headers) -> Result<Record, Error> {
        if let Some(parent) = info.attrs.parent {
            self.index.get(parent).await?;
        }
        let ranges = match (info.state, info.size) {
            (FileState::Complete, Some(size)) => RangeSet::full(size),
            _ => RangeSet::default(),
        };
        let record = Record {
            info,
            ranges,
            headers,
        };
        self.index.insert(&record).await?;
        self.emit(Event::Added { id: record.info.id });
        Ok(record)
    }

    /// The file and the state shared by everyone who uses it now.
    pub(super) async fn share(
        &self,
        live: &mut LiveMap,
        id: FileId,
    ) -> Result<(Record, Arc<Live>), Error> {
        // Taken before the query: a writer saves the row before it lets go of the state, so when
        // the state is gone already, the row is final.
        let shared = live.get(&id).and_then(Weak::upgrade);
        let mut record = self.index.get(id).await?;
        let file = match shared {
            Some(file) => {
                overlay(&mut record.info, &file);
                file
            }
            None => {
                let file = Arc::new(Live::new(&record));
                live.insert(id, Arc::downgrade(&file));
                file
            }
        };
        Ok((record, file))
    }

    pub(super) async fn open_live(&self, id: FileId) -> Result<(Record, Arc<Live>), Error> {
        let mut live = self.live.lock().await;
        self.share(&mut live, id).await
    }

    pub(super) async fn fetch(
        self: &Arc<Self>,
        origin: Origin,
        attrs: FileAttrs,
        headers: Option<Headers>,
    ) -> Result<FileInfo, Error> {
        if !self.sources.contains_key(&origin.source) {
            return Err(Error::UnknownSource(origin.source));
        }
        let mut live = self.live.lock().await;
        let id = match self.index.find_origin(&attrs.namespace, &origin).await? {
            Some(id) => {
                if let Some(headers) = &headers {
                    self.index.set_headers(id, headers).await?;
                }
                id
            }
            None => {
                let mut info = self.new_info(attrs, CopyKind::Replaceable);
                info.origin = Some(origin);
                self.add(info, headers.unwrap_or_default()).await?.info.id
            }
        };
        let (record, file) = self.share(&mut live, id).await?;
        drop(live);
        self.start_download(&record, &file).await?;
        self.info(id).await
    }

    pub(super) async fn write_new(self: &Arc<Self>, info: FileInfo) -> Result<Writer, Error> {
        let mut live = self.live.lock().await;
        let id = self.add(info, Headers::default()).await?.info.id;
        let (_, file) = self.share(&mut live, id).await?;
        let claim = file.claim(Role::Application, &self.stop);
        drop(live);
        let claim = claim.ok_or(Error::Busy(id))?;
        match Writer::open(Arc::clone(self), claim).await {
            Ok(writer) => Ok(writer),
            Err(error) => {
                // Nothing was written, and the application never learned the id.
                self.remove(id, RemoveBy::NothingWritten).await?;
                Err(error)
            }
        }
    }

    pub(super) async fn info(&self, id: FileId) -> Result<FileInfo, Error> {
        let live = self.live.lock().await;
        let shared = live.get(&id).and_then(Weak::upgrade);
        let mut info = self.index.get(id).await?.info;
        if let Some(file) = shared {
            overlay(&mut info, &file);
        }
        Ok(info)
    }

    pub(super) async fn list(&self, query: &ListQuery) -> Result<Vec<FileInfo>, Error> {
        // Taken before the query, as in `share`. The lock is not held for a query that may be long.
        let shared: HashMap<FileId, Arc<Live>> = {
            let live = self.live.lock().await;
            let in_use = live
                .iter()
                .filter_map(|(id, file)| Some((*id, file.upgrade()?)));
            in_use.collect()
        };
        let mut files = Vec::new();
        for record in self.index.list(query).await? {
            let mut info = record.info;
            if let Some(file) = shared.get(&info.id) {
                overlay(&mut info, file);
            }
            files.push(info);
        }
        Ok(files)
    }
}

/// The row lags behind a file that is being written; show what is really there.
fn overlay(info: &mut FileInfo, file: &Live) {
    let progress = file.progress.borrow();
    info.size = progress.size;
    info.loaded = progress.ranges.total();
    info.state = progress.state;
    info.last_error.clone_from(&progress.error);
    info.version.clone_from(&progress.version);
}
