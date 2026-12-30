//! Opens a store with the settings of the application.

use super::index::Index;
use super::{DownloadConfig, Inner, Store, cleaner, disk};
use crate::cleanup::{Criteria, Policy};
use crate::error::Error;
use crate::source::Source;
use sea_orm::DatabaseConnection;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore, broadcast, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const EVENTS_KEPT: usize = 1024;

pub struct StoreBuilder {
    dir: PathBuf,
    db: DatabaseConnection,
    sources: HashMap<String, Arc<dyn Source>>,
    downloads: DownloadConfig,
    policy: Policy,
    criteria: Option<Arc<dyn Criteria>>,
    cleanup_every: Duration,
    auto_resume: bool,
}

impl StoreBuilder {
    pub(super) fn new(dir: PathBuf, db: DatabaseConnection) -> Self {
        Self {
            dir,
            db,
            sources: HashMap::new(),
            downloads: DownloadConfig::default(),
            policy: Policy::default(),
            criteria: None,
            cleanup_every: Duration::from_secs(60),
            auto_resume: false,
        }
    }

    /// Make a source available under the name used in [`Origin`].
    pub fn source(mut self, name: impl Into<String>, source: impl Source + 'static) -> Self {
        self.sources.insert(name.into(), Arc::new(source));
        self
    }

    pub fn downloads(mut self, config: DownloadConfig) -> Self {
        self.downloads = config;
        self
    }

    /// Rules of automatic cleanup. Without them nothing is ever deleted by itself.
    pub fn cleanup(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    /// Filters and orders of the application for the `Custom` parts of the rules.
    pub fn criteria(mut self, criteria: impl Criteria + 'static) -> Self {
        self.criteria = Some(Arc::new(criteria));
        self
    }

    /// How often the rules run while nothing changes; a minute by default, a second at least.
    pub fn cleanup_every(mut self, period: Duration) -> Self {
        self.cleanup_every = period.max(Duration::from_secs(1));
        self
    }

    /// Go on with unfinished downloads right after the store is opened.
    pub fn auto_resume(mut self, resume: bool) -> Self {
        self.auto_resume = resume;
        self
    }

    /// Open the store and mend what a crash left behind. Call it inside a tokio runtime.
    pub async fn build(self) -> Result<Store, Error> {
        let lock = disk::lock(&self.dir)?;
        let index = Index::open(self.db, disk::files_dir(&self.dir)).await?;
        let known = index.setting("store_id").await?;
        if let Some(id) = disk::check_mark(&self.dir, known.as_deref())? {
            index.set_setting("store_id", &id).await?;
        }
        let stop = CancellationToken::new();
        // From here on: if opening fails, the tasks it has started stop too.
        let guard = stop.clone().drop_guard();
        let inner = Arc::new(Inner {
            dir: self.dir,
            index,
            live: AsyncMutex::default(),
            sources: self.sources,
            slots: Semaphore::new(self.downloads.parallel.min(Semaphore::MAX_PERMITS)),
            read_ahead: watch::Sender::new(self.downloads.read_ahead),
            downloads: self.downloads,
            events: broadcast::Sender::new(EVENTS_KEPT),
            policy: Mutex::default(),
            criteria: self.criteria,
            leaving: Mutex::default(),
            unmet: Mutex::default(),
            cleanup_wanted: Notify::new(),
            stop,
            tasks: TaskTracker::new(),
            runtime: Handle::current(),
            _lock: lock,
        });
        inner.set_policy(self.policy)?;
        let recovery = inner.recover(self.auto_resume).await?;
        inner.spawn(cleaner::run(Arc::clone(&inner), self.cleanup_every));
        Ok(Store {
            inner,
            recovery: Arc::new(recovery),
            _stop: Arc::new(guard),
        })
    }
}
