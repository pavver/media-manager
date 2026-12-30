//! The engine: files on the disk, their index in a database, and the tasks that load and clean.

mod batch;
mod builder;
mod catalog;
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

pub use batch::{RemoveReport, Stats, Usage};
pub use builder::StoreBuilder;
pub use cleaner::CleanupReport;
pub use download::DownloadConfig;
pub use event::Event;
pub use index::ListQuery;
pub use reader::Reader;
pub use recover::RecoveryReport;
pub use writer::Writer;

use crate::cleanup::{Criteria, Filter, Plan, Policy};
use crate::error::Error;
use crate::ranges::ByteRange;
use crate::source::{Headers, Source};
use crate::types::{CopyKind, FileAttrs, FileId, FileInfo, FileState, Origin, Ownership};
use index::Index;
use live::Live;
use remove::RemoveBy;
use sea_orm::DatabaseConnection;
use std::collections::{HashMap, HashSet};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore, broadcast, watch};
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
    /// Deleted files that are still being read: they are erased when the last reader closes.
    leaving: Mutex<HashSet<FileId>>,
    sources: HashMap<String, Arc<dyn Source>>,
    downloads: DownloadConfig,
    read_ahead: watch::Sender<Option<u64>>,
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
        self.fetch_by(origin, attrs, None).await
    }

    /// [`Store::fetch`] with headers for the source, such as `Referer` or `Cookie`. They are kept
    /// with the file, so that the download can go on after a restart. A file that is already there
    /// takes them instead of its old ones.
    pub async fn fetch_with(
        &self,
        origin: Origin,
        attrs: FileAttrs,
        headers: Headers,
    ) -> Result<FileInfo, Error> {
        self.fetch_by(origin, attrs, Some(headers)).await
    }

    async fn fetch_by(
        &self,
        origin: Origin,
        attrs: FileAttrs,
        headers: Option<Headers>,
    ) -> Result<FileInfo, Error> {
        let inner = Arc::clone(&self.inner);
        let fetch = async move { inner.fetch(origin, attrs, headers).await };
        self.inner.to_end(fetch).await
    }

    /// Replace the headers for the source, say when a token has expired. A running download takes
    /// them with its next start: pause and resume it to have that now.
    pub async fn set_headers(&self, id: FileId, headers: Headers) -> Result<(), Error> {
        self.inner
            .index
            .set_headers(id, &headers)
            .await
            .map_err(gone)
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
        let mut info = self.inner.new_info(attrs, copy);
        info.ownership = Ownership::External;
        info.path = path;
        info.size = Some(size);
        info.loaded = size;
        info.state = FileState::Complete;
        let _live = self.inner.live.lock().await;
        Ok(self.inner.add(info, Headers::default()).await?.info)
    }

    /// Add a file the application writes itself: generated content or an upload. With a `size`,
    /// the ranges may come in any order and `Writer::finish` checks that none is missing.
    pub async fn create(
        &self,
        attrs: FileAttrs,
        copy: CopyKind,
        size: Option<u64>,
    ) -> Result<Writer, Error> {
        let mut info = self.inner.new_info(attrs, copy);
        info.size = size;
        let inner = Arc::clone(&self.inner);
        let open = async move { inner.write_new(info).await };
        self.inner.to_end(open).await
    }

    /// Add a live recording: readers follow it while it is written, from the first byte on.
    pub async fn record(&self, attrs: FileAttrs, copy: CopyKind) -> Result<Writer, Error> {
        let mut info = self.inner.new_info(attrs, copy);
        info.state = FileState::Recording;
        let inner = Arc::clone(&self.inner);
        let open = async move { inner.write_new(info).await };
        self.inner.to_end(open).await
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
        let (record, file) = self.inner.share(&mut live, id).await?;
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
            match self.inner.start_download(&record, &file).await {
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

    /// The file that was fetched from this origin, if there is one.
    pub async fn find(&self, namespace: &str, origin: &Origin) -> Result<Option<FileInfo>, Error> {
        match self.inner.index.find_origin(namespace, origin).await? {
            Some(id) => self.inner.info(id).await.map(Some),
            None => Ok(None),
        }
    }

    /// Ranges that are not there yet; empty while the size is unknown.
    pub async fn missing(&self, id: FileId) -> Result<Vec<ByteRange>, Error> {
        let (_, file) = self.inner.open_live(id).await?;
        let progress = file.progress.borrow();
        let missing = progress.size.map(|size| progress.ranges.missing(size));
        Ok(missing.unwrap_or_default())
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

    /// Load only so many bytes ahead of each reader, and nothing of a file nobody reads: this saves
    /// traffic on a mobile network. Even the size of such a file is not asked for. `None`, as by default, loads every file in full. At least one
    /// megabyte is loaded. Running downloads obey at once, but a source that cannot start in the
    /// middle, or does not know the size, still sends everything.
    pub fn set_read_ahead(&self, bytes: Option<u64>) {
        self.inner.read_ahead.send_if_modified(|limit| {
            let changed = *limit != bytes;
            *limit = bytes;
            changed
        });
    }

    /// Forbid or allow deleting the file, both by rules and by hand.
    pub async fn set_locked(&self, id: FileId, locked: bool) -> Result<(), Error> {
        let _live = self.inner.live.lock().await;
        self.inner
            .index
            .set_locked(id, locked)
            .await
            .map_err(gone)?;
        self.inner.emit(Event::Changed { id });
        Ok(())
    }

    pub async fn set_copy_kind(&self, id: FileId, copy: CopyKind) -> Result<(), Error> {
        // Under the lock, so that a cleanup sees it before it deletes the file.
        let _live = self.inner.live.lock().await;
        self.inner
            .index
            .set_copy_kind(id, copy)
            .await
            .map_err(gone)?;
        self.inner.emit(Event::Changed { id });
        Ok(())
    }

    /// Say that the file was listened to or watched to the end, or take that back.
    pub async fn set_consumed(&self, id: FileId, consumed: bool) -> Result<(), Error> {
        let at = consumed.then(now_ms);
        self.inner.index.set_consumed(id, at).await.map_err(gone)?;
        self.inner.emit(Event::Changed { id });
        self.inner.cleanup_wanted.notify_one();
        Ok(())
    }

    /// Delete the file and everything derived from it. It is gone at once for everyone but the
    /// readers that are open: they finish, a download goes on for them, and the disk is freed when
    /// the last of them closes. Without readers a download is stopped. A locked file and a running
    /// recording are refused.
    pub async fn remove(&self, id: FileId) -> Result<(), Error> {
        let inner = Arc::clone(&self.inner);
        let remove = async move { inner.remove(id, RemoveBy::Application).await.map(drop) };
        self.inner.to_end(remove).await
    }

    /// Lock or unlock every file that matches. Returns how many were changed.
    pub async fn set_locked_where(&self, filter: &Filter, locked: bool) -> Result<usize, Error> {
        self.inner.set_locked_where(filter, locked).await
    }

    /// Mark every file that matches as listened to the end, or take that back. Returns how many
    /// were changed; one that is marked already keeps its time.
    pub async fn set_consumed_where(
        &self,
        filter: &Filter,
        consumed: bool,
    ) -> Result<usize, Error> {
        self.inner.set_consumed_where(filter, consumed).await
    }

    /// [`Store::remove`] for every file that matches, with everything derived from them. Locked
    /// files and running recordings stay, and the report names them. After an error the files before
    /// it are deleted.
    pub async fn remove_where(&self, filter: Filter) -> Result<RemoveReport, Error> {
        let inner = Arc::clone(&self.inner);
        let remove = async move { inner.remove_where(&filter).await };
        self.inner.to_end(remove).await
    }

    /// How many files match and how much of the disk they take, without a look at the disk.
    pub async fn stats(&self, filter: &Filter) -> Result<Stats, Error> {
        self.inner.stats(filter).await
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
        let inner = Arc::clone(&self.inner);
        self.inner
            .to_end(async move { inner.clean_up().await })
            .await
    }

    /// Erase the files in the directory of the store that the index does not know. Look at
    /// [`RecoveryReport::orphans`] first: after a lost database these are all of the files.
    pub async fn remove_orphans(&self) -> Result<Vec<PathBuf>, Error> {
        let orphans = self.inner.orphans().await?;
        orphans.iter().try_for_each(|path| disk::erase(path))?;
        Ok(orphans)
    }

    /// Stop the downloads, save their state and wait until every task has ended. Drop the readers
    /// and writers first: while one exists, the directory is not free for another store.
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

    /// Run an operation of several steps to its end even when the application stops waiting for it,
    /// as it does on a timeout or when its client disconnects.
    async fn to_end<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, Error>> + Send + 'static,
    ) -> Result<T, Error> {
        match self.tasks.spawn_on(work, &self.runtime).await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => Err(Error::Closed),
        }
    }

    async fn touch(&self, id: FileId, at: i64) {
        match self.index.touch(id, at).await {
            Ok(()) | Err(Error::Removed) => {}
            Err(error) => tracing::warn!(%id, %error, "cannot save the time of the last read"),
        }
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
