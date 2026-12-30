//! The state in memory of a file that is being read or written, shared by all who use it.

use super::index::Record;
use crate::error::Error;
use crate::ranges::{ByteRange, RangeSet};
use crate::types::{FileId, FileState};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

pub(super) struct Live {
    pub id: FileId,
    pub path: PathBuf,
    pub progress: watch::Sender<Progress>,
    readers: Mutex<Readers>,
    demanded: Notify,
}

pub(super) struct Progress {
    pub ranges: RangeSet,
    pub size: Option<u64>,
    pub version: Option<String>,
    pub state: FileState,
    pub error: Option<String>,
    /// Grows when the loaded bytes are thrown away; a reader of an older epoch must stop.
    pub epoch: u64,
    pub removed: bool,
    /// The one who writes the file now.
    pub active: Option<Active>,
}

#[derive(Clone)]
pub(super) struct Active {
    pub role: Role,
    pub cancel: CancellationToken,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Download,
    Application,
}

/// Where the open readers are, by a number each gets when it is opened.
#[derive(Default)]
struct Readers {
    next: u64,
    /// Grows with every wait, to tell the latest one.
    waits: u64,
    places: HashMap<u64, Place>,
}

struct Place {
    offset: u64,
    /// Number of the wait, while the reader waits for the byte at `offset`.
    waiting: Option<u64>,
}

impl Live {
    pub fn new(record: &Record) -> Self {
        let info = &record.info;
        Self {
            id: info.id,
            path: info.path.clone(),
            progress: watch::Sender::new(Progress {
                ranges: record.ranges.clone(),
                size: info.size,
                version: info.version.clone(),
                state: info.state,
                error: info.last_error.clone(),
                epoch: 0,
                removed: false,
                active: None,
            }),
            readers: Mutex::default(),
            demanded: Notify::new(),
        }
    }

    /// Become the only writer; `None` when there is one already.
    pub fn claim(self: &Arc<Self>, role: Role, stop: &CancellationToken) -> Option<WriteClaim> {
        let cancel = stop.child_token();
        let claimed = self.progress.send_if_modified(|progress| {
            let closed = progress.removed || progress.state == FileState::Complete;
            if progress.active.is_some() || closed {
                return false;
            }
            progress.active = Some(Active {
                role,
                cancel: cancel.clone(),
            });
            if progress.state == FileState::Failed {
                progress.state = FileState::Partial;
            }
            progress.error = None;
            true
        });
        claimed.then(|| WriteClaim {
            live: Arc::clone(self),
            cancel,
        })
    }

    /// Wait until a writer that was told to stop has stopped.
    pub async fn settled(&self) -> Result<(), Error> {
        let mut progress = self.progress.subscribe();
        let is_stopping = |p: &Progress| p.active.as_ref().is_some_and(|a| a.cancel.is_cancelled());
        let settled = progress.wait_for(|p| !is_stopping(p)).await;
        settled.map(drop).map_err(|_| Error::Closed)
    }

    pub fn mark_removed(&self) {
        self.progress.send_modify(|progress| {
            progress.removed = true;
            if let Some(active) = &progress.active {
                active.cancel.cancel();
            }
        });
    }

    fn readers(&self) -> MutexGuard<'_, Readers> {
        self.readers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Enter a reader; its position leads the download.
    pub fn enter(self: &Arc<Self>, offset: u64) -> Presence {
        let mut readers = self.readers();
        let key = readers.next;
        readers.next += 1;
        let waiting = None;
        readers.places.insert(key, Place { offset, waiting });
        drop(readers);
        Presence {
            live: Arc::clone(self),
            key,
        }
    }

    /// The offset the latest waiting reader needs, if it is still missing.
    pub fn wanted(&self) -> Option<u64> {
        let readers = self.readers();
        let progress = self.progress.borrow();
        let waiting = readers.places.values().filter(|place| {
            place.waiting.is_some() && progress.ranges.available_from(place.offset) == 0
        });
        let latest = waiting.max_by_key(|place| place.waiting);
        latest.map(|place| place.offset)
    }

    /// Whether some reader, waiting or not, is in this range.
    pub fn has_reader_in(&self, range: ByteRange) -> bool {
        let readers = self.readers();
        let mut places = readers.places.values();
        places.any(|place| (range.start..range.end).contains(&place.offset))
    }

    /// Wait until a reader needs bytes that are not there.
    pub async fn wait_for_demand(&self) {
        while self.wanted().is_none() {
            self.new_demand().await;
        }
    }

    /// Resolves once after a reader began to wait. Only the download may call it.
    pub async fn new_demand(&self) {
        self.demanded.notified().await;
    }
}

/// An open reader, for as long as it exists.
pub(super) struct Presence {
    live: Arc<Live>,
    key: u64,
}

impl Presence {
    pub fn at(&self, offset: u64) {
        self.set(offset, None);
    }

    pub fn waits_at(&self, offset: u64) {
        let number = {
            let mut readers = self.live.readers();
            readers.waits += 1;
            readers.waits
        };
        self.set(offset, Some(number));
        self.live.demanded.notify_one();
    }

    fn set(&self, offset: u64, waiting: Option<u64>) {
        let place = Place { offset, waiting };
        self.live.readers().places.insert(self.key, place);
    }
}

impl Drop for Presence {
    fn drop(&mut self) {
        self.live.readers().places.remove(&self.key);
    }
}

/// The right to write the file, given back on drop.
pub(super) struct WriteClaim {
    pub live: Arc<Live>,
    pub cancel: CancellationToken,
}

impl Drop for WriteClaim {
    fn drop(&mut self) {
        self.live
            .progress
            .send_modify(|progress| progress.active = None);
    }
}
