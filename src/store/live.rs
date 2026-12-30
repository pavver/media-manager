//! The state in memory of a file that is being read or written, shared by all who use it.

use super::index::Record;
use crate::error::Error;
use crate::ranges::{ByteRange, RangeSet};
use crate::types::{FileId, FileState};
use std::cmp::Reverse;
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
    moved: Notify,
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
    /// Deleted, but not for the readers that are open: they finish, and the download goes on for
    /// them. Set before `removed`, which follows when the last of them has closed.
    pub leaving: bool,
    /// The one who writes the file now.
    pub active: Option<Active>,
}

#[derive(Clone)]
pub(super) struct Active {
    pub role: Role,
    pub cancel: CancellationToken,
    /// It has nothing to do until a reader comes or moves on, or the limit of reading ahead changes.
    pub parked: bool,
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
                leaving: false,
                active: None,
            }),
            readers: Mutex::default(),
            demanded: Notify::new(),
            moved: Notify::new(),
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
                parked: false,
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

    /// Leave a file that is being deleted to its readers. `false` when nobody reads it, or when the
    /// application writes it, for then the bytes they wait for will not come.
    pub fn leave_to_readers(&self) -> bool {
        // Under the lock of the readers, so that the last of them cannot close unnoticed.
        let readers = self.readers();
        self.progress.send_if_modified(|progress| {
            let written = progress
                .active
                .as_ref()
                .is_some_and(|active| active.role == Role::Application);
            progress.leaving = !readers.places.is_empty() && !written;
            progress.leaving
        })
    }

    /// Whether cleanup must spare the file. A download that waits for a reader to come is no use.
    pub fn is_in_use(&self) -> bool {
        let readers = self.readers();
        let progress = self.progress.borrow();
        !readers.places.is_empty() || !progress.active.as_ref().is_some_and(|a| a.parked)
    }

    pub fn has_readers(&self) -> bool {
        !self.readers().places.is_empty()
    }

    pub fn set_parked(&self, parked: bool) {
        self.progress.send_if_modified(|progress| {
            if let Some(active) = &mut progress.active {
                active.parked = parked;
            }
            // Nobody waits for this.
            false
        });
    }

    pub fn is_leaving(&self) -> bool {
        self.progress.borrow().leaving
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
        self.moved.notify_one();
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

    /// What to fetch when only `ahead` bytes after each reader may be: first for the latest that
    /// waits, then for the one that runs out soonest. One that has more than half of it is left
    /// alone, or every step of a reader would cost a request to the source.
    pub fn gap_ahead(&self, ahead: u64, size: u64) -> Option<ByteRange> {
        let readers = self.readers();
        let progress = self.progress.borrow();
        let gaps = readers.places.values().filter_map(|place| {
            let end = place.offset.saturating_add(ahead).min(size);
            let gap = progress.ranges.next_gap(place.offset, end)?;
            let left = gap.start - place.offset;
            let waiting = place.waiting.filter(|_| left == 0);
            (left <= ahead / 2).then_some((waiting, Reverse(left), gap))
        });
        let first = gaps.max_by_key(|&(waiting, left, _)| (waiting, left));
        first.map(|(_, _, gap)| gap)
    }

    /// Resolves once after a reader was opened, moved or began to wait. Only the download may call
    /// it.
    pub async fn new_place(&self) {
        self.moved.notified().await;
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

    /// Close the reader. `true` when it was the last one of a file that is left to its readers.
    pub fn leave(&self) -> bool {
        let mut readers = self.live.readers();
        readers.places.remove(&self.key);
        readers.places.is_empty() && self.live.is_leaving()
    }

    fn set(&self, offset: u64, waiting: Option<u64>) {
        let place = Place { offset, waiting };
        self.live.readers().places.insert(self.key, place);
        self.live.moved.notify_one();
    }
}

impl Drop for Presence {
    fn drop(&mut self) {
        self.leave();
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
