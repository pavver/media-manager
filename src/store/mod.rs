//! The engine: files on the disk, their index in a database, and the tasks that load and clean.

mod builder;
mod cleaner;
mod disk;
mod download;
mod entity;
mod event;
mod index;
mod live;
mod reader;
mod recover;
mod remove;
mod sink;
mod writer;

pub use builder::StoreBuilder;
pub use cleaner::CleanupReport;
pub use download::DownloadConfig;
pub use event::Event;
pub use index::ListQuery;
pub use reader::Reader;
pub use recover::RecoveryReport;
pub use writer::Writer;

use crate::cleanup::{Criteria, Plan, Policy};
use crate::error::Error;
use crate::ranges::RangeSet;
use crate::source::Source;
use crate::types::{CopyKind, FileAttrs, FileId, FileInfo, FileState, Origin, Ownership};
use index::{Index, Record};
use live::{Live, Role};
use remove::RemoveBy;
use sea_orm::DatabaseConnection;
use std::collections::{HashMap, HashSet};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore, broadcast};
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::TaskTracker;

/// A store of files. Clones share it; it stops when the last clone is dropped.
///
/// One store takes one directory and one database (a schema of its own on a shared server).
#[derive(Clone)]
pub struct Store {
    inner: Arc<Inner>,
    recovery: Arc<RecoveryReport>,
    _stop: Arc<DropGuard>,
}

struct Inner {
    dir: PathBuf,
    index: Index,
    /// Files in use. Whatever decides if a file exists (opening, adding, deleting) holds this lock.
    live: AsyncMutex<HashMap<FileId, Weak<Live>>>,
    sources: HashMap<String, Arc<dyn Source>>,
    downloads: DownloadConfig,
    slots: Semaphore,
    events: broadcast::Sender<Event>,
    policy: Mutex<Arc<Policy>>,
    criteria: Option<Arc<dyn Criteria>>,
    /// Rules whose limit does not hold, as already told to the application.
    unmet: Mutex<HashSet<String>>,
    cleanup_wanted: Notify,
    stop: CancellationToken,
    tasks: TaskTracker,
    runtime: Handle,
    _lock: disk::DirLock,
}

impl Store {
    pub fn builder(dir: impl Into<PathBuf>, db: DatabaseConnection) -> StoreBuilder {
        StoreBuilder::new(dir.into(), db)
    }

    /// What was mended when the store was opened.
    pub fn recovery(&self) -> &RecoveryReport {
        &self.recovery
    }

    /// Events from now on. A receiver that lags far behind loses the oldest ones.
    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.inner.events.subscribe()
    }

    /// Add a file by its origin and start to download it. The same origin in the same namespace
    /// gives the file that is already there.
    pub async fn fetch(&self, origin: Origin, attrs: FileAttrs) -> Result<FileInfo, Error> {
        let inner = &self.inner;
        if !inner.sources.contains_key(&origin.source) {
            return Err(Error::UnknownSource(origin.source));
        }
        let mut live = inner.live.lock().await;
        let record = match inner.index.find_origin(&attrs.namespace, &origin).await? {
            Some(record) => record,
            None => {
                let mut info = new_info(inner, attrs, CopyKind::Replaceable);
                info.origin = Some(origin);
                inner.add(info).await?
            }
        };
        let file = share(&mut live, &record);
        drop(live);
        inner.ensure_download(&record.info, &file)?;
        inner.info(record.info.id).await
    }

    /// Register a file that is already on the disk elsewhere. The store never erases it.
    pub async fn import(
        &self,
        path: impl AsRef<Path>,
        attrs: FileAttrs,
        copy: CopyKind,
    ) -> Result<FileInfo, Error> {
        let path = std::path::absolute(&path).map_err(Error::io(path.as_ref()))?;
        let size = disk::size_of(&path)?.ok_or(Error::NotFound)?;
        let _live = self.inner.live.lock().await;
        let mut info = new_info(&self.inner, attrs, copy);
        info.ownership = Ownership::External;
        info.path = path;
        info.size = Some(size);
        info.loaded = size;
        info.state = FileState::Complete;
        Ok(self.inner.add(info).await?.info)
    }

    /// Add a file the application writes itself: generated content or an upload. With a `size`,
    /// the ranges may come in any order and `Writer::finish` checks that none is missing.
    pub async fn create(
        &self,
        attrs: FileAttrs,
        copy: CopyKind,
        size: Option<u64>,
    ) -> Result<Writer, Error> {
        let mut info = new_info(&self.inner, attrs, copy);
        info.size = size;
        self.write_new(info).await
    }

    /// Add a live recording: readers follow it while it is written.
    pub async fn record(&self, attrs: FileAttrs, copy: CopyKind) -> Result<Writer, Error> {
        let mut info = new_info(&self.inner, attrs, copy);
        info.state = FileState::Recording;
        self.write_new(info).await
    }

    async fn write_new(&self, info: FileInfo) -> Result<Writer, Error> {
        let mut live = self.inner.live.lock().await;
        let id = info.id;
        let record = self.inner.add(info).await?;
        let file = share(&mut live, &record);
        drop(live);
        let claim = file
            .claim(Role::Application, &self.inner.stop)
            .ok_or(Error::Busy(id))?;
        Writer::open(Arc::clone(&self.inner), claim).await
    }

    /// Continue an upload whose writer was dropped; `Writer::missing` says what to send.
    pub async fn resume_writing(&self, id: FileId) -> Result<Writer, Error> {
        self.inner.resume_writing(id).await
    }

    /// Read a part of the file. What is not loaded yet is fetched first, and the reader waits.
    pub async fn read(&self, id: FileId, range: impl RangeBounds<u64>) -> Result<Reader, Error> {
        let start = match range.start_bound() {
            Bound::Included(&start) => start,
            Bound::Excluded(&start) => start.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&end) => Some(end.saturating_add(1)),
            Bound::Excluded(&end) => Some(end),
            Bound::Unbounded => None,
        };
        let mut live = self.inner.live.lock().await;
        let record = self.inner.index.get(id).await?;
        let file = share(&mut live, &record);
        let mut reader = Reader::new(
            Arc::clone(&self.inner),
            Arc::clone(&file),
            record.info.clone(),
            start,
            end,
        );
        reader.open_now().await?;
        drop(live);
        if record.info.origin.is_some() {
            match self.inner.ensure_download(&record.info, &file) {
                // What is loaded can be read without the source.
                Ok(()) | Err(Error::UnknownSource(_)) => {}
                Err(error) => return Err(error),
            }
        }
        self.inner.touch(id, now_ms()).await;
        Ok(reader)
    }

    pub async fn get(&self, id: FileId) -> Result<FileInfo, Error> {
        self.inner.info(id).await
    }

    pub async fn list(&self, query: &ListQuery) -> Result<Vec<FileInfo>, Error> {
        self.inner.list(query).await
    }

    /// Stop the download, keeping what is loaded.
    pub async fn pause(&self, id: FileId) -> Result<(), Error> {
        self.inner.pause(id).await
    }

    /// Go on with a paused or failed download.
    pub async fn resume(&self, id: FileId) -> Result<(), Error> {
        self.inner.resume(id).await
    }

    /// Forbid or allow deleting the file, both by rules and by hand.
    pub async fn set_locked(&self, id: FileId, locked: bool) -> Result<(), Error> {
        let _live = self.inner.live.lock().await;
        self.inner.index.set_locked(id, locked).await.map_err(gone)
    }

    pub async fn set_copy_kind(&self, id: FileId, copy: CopyKind) -> Result<(), Error> {
        self.inner.index.set_copy_kind(id, copy).await.map_err(gone)
    }

    /// Say that the file was listened to or watched to the end, or take that back.
    pub async fn set_consumed(&self, id: FileId, consumed: bool) -> Result<(), Error> {
        let at = consumed.then(now_ms);
        self.inner.index.set_consumed(id, at).await.map_err(gone)?;
        self.inner.cleanup_wanted.notify_one();
        Ok(())
    }

    /// Delete the file and everything derived from it. A download is stopped; readers finish with
    /// what they can already read; a locked file and a running recording are refused.
    pub async fn remove(&self, id: FileId) -> Result<(), Error> {
        self.inner.remove(id, RemoveBy::Application).await
    }

    pub fn set_cleanup(&self, policy: Policy) -> Result<(), Error> {
        self.inner.set_policy(policy)
    }

    /// What the rules would delete now, without deleting it.
    pub async fn plan_cleanup(&self) -> Result<Plan, Error> {
        self.inner.plan_cleanup().await
    }

    /// Run the rules now instead of waiting for the background task.
    pub async fn clean_up(&self) -> Result<CleanupReport, Error> {
        self.inner.clean_up().await
    }

    /// Erase the files in the directory of the store that the index does not know. Look at
    /// [`RecoveryReport::orphans`] first: after a lost database these are all of the files.
    pub async fn remove_orphans(&self) -> Result<Vec<PathBuf>, Error> {
        let orphans = self.inner.orphans().await?;
        orphans.iter().try_for_each(|path| disk::erase(path))?;
        Ok(orphans)
    }

    /// Stop the downloads, save their state and wait until every task has ended. The directory
    /// is free for another store once the readers and writers are gone too.
    pub async fn close(self) {
        self.inner.stop.cancel();
        self.inner.tasks.close();
        self.inner.tasks.wait().await;
    }
}

impl Inner {
    fn emit(&self, event: Event) {
        // An error only says that nobody listens.
        drop(self.events.send(event));
    }

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.spawn_on(task, &self.runtime);
    }

    /// Insert a new file. The caller holds the lock of `live`.
    async fn add(&self, info: FileInfo) -> Result<Record, Error> {
        if let Some(parent) = info.attrs.parent {
            self.index.get(parent).await?;
        }
        let ranges = match (info.state, info.size) {
            (FileState::Complete, Some(size)) => RangeSet::full(size),
            _ => RangeSet::default(),
        };
        let record = Record { info, ranges };
        self.index.insert(&record).await?;
        self.emit(Event::Added { id: record.info.id });
        Ok(record)
    }

    async fn open_live(&self, id: FileId) -> Result<(Record, Arc<Live>), Error> {
        let mut live = self.live.lock().await;
        let record = self.index.get(id).await?;
        let file = share(&mut live, &record);
        Ok((record, file))
    }

    async fn resume(self: &Arc<Self>, id: FileId) -> Result<(), Error> {
        let (record, live) = self.open_live(id).await?;
        self.ensure_download(&record.info, &live)
    }

    async fn info(&self, id: FileId) -> Result<FileInfo, Error> {
        let live = self.live.lock().await;
        let mut info = self.index.get(id).await?.info;
        overlay(&mut info, &live);
        Ok(info)
    }

    async fn list(&self, query: &ListQuery) -> Result<Vec<FileInfo>, Error> {
        let live = self.live.lock().await;
        let records = self.index.list(query).await?;
        let mut files: Vec<FileInfo> = records.into_iter().map(|record| record.info).collect();
        files.iter_mut().for_each(|info| overlay(info, &live));
        Ok(files)
    }

    async fn touch(&self, id: FileId, at: i64) {
        match self.index.touch(id, at).await {
            Ok(()) | Err(Error::Removed) => {}
            Err(error) => tracing::warn!(%id, %error, "cannot save the time of the last read"),
        }
    }
}

/// The state shared by everyone who uses this file now.
fn share(live: &mut HashMap<FileId, Weak<Live>>, record: &Record) -> Arc<Live> {
    let entry = live.entry(record.info.id).or_default();
    entry.upgrade().unwrap_or_else(|| {
        let file = Arc::new(Live::new(record));
        *entry = Arc::downgrade(&file);
        file
    })
}

/// The index lags behind a file that is being written; show what is really there.
fn overlay(info: &mut FileInfo, live: &HashMap<FileId, Weak<Live>>) {
    if let Some(file) = live.get(&info.id).and_then(Weak::upgrade) {
        let progress = file.progress.borrow();
        info.size = progress.size;
        info.loaded = progress.ranges.total();
        info.state = progress.state;
        info.last_error.clone_from(&progress.error);
        info.version.clone_from(&progress.version);
    }
}

fn new_info(inner: &Inner, attrs: FileAttrs, copy: CopyKind) -> FileInfo {
    let id = FileId::random();
    let now = now_ms();
    FileInfo {
        id,
        attrs,
        origin: None,
        version: None,
        ownership: Ownership::Managed,
        path: inner.index.managed_path(id),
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

fn gone(error: Error) -> Error {
    match error {
        Error::Removed => Error::NotFound,
        error => error,
    }
}

fn now_ms() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

/// Open (or create) an SQLite database set up for a store.
#[cfg(feature = "sqlite")]
pub async fn connect_sqlite(path: impl AsRef<Path>) -> Result<DatabaseConnection, Error> {
    use sea_orm::sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal);
    let pool = SqlitePoolOptions::new()
        .connect_with(options)
        .await
        .map_err(|e| {
            Error::Db(sea_orm::DbErr::Conn(sea_orm::RuntimeErr::SqlxError(
                e.into(),
            )))
        })?;
    Ok(sea_orm::SqlxSqliteConnector::from_sqlx_sqlite_pool(pool))
}
