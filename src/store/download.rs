//! Fetches a file from its source: one download per file, whatever the number of readers.
//! Positions readers wait for are fetched first.

use super::index::{Content, Record};
use super::live::{Live, Role, WriteClaim};
use super::sink::Sink;
use super::{Event, Inner};
use crate::error::Error;
use crate::ranges::ByteRange;
use crate::source::{ByteStream, Request, Source, SourceError, SourceInfo};
use crate::types::{Category, FileId, FileState};
use futures_util::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{SemaphorePermit, watch};
use tokio_util::sync::CancellationToken;

/// How far ahead of the download a reader may wait without a jump, and the least that is fetched
/// for one reader before the download leaves it for another.
const NEAR: u64 = 1024 * 1024;
/// The least a reader gets ahead, however small the limit is.
const LEAST_AHEAD: u64 = 1024 * 1024;
/// How many times in a row the content may change under a download before it gives up.
const MAX_RESTARTS: u32 = 3;

#[derive(Clone, Debug)]
pub struct DownloadConfig {
    /// Downloads at once. One a reader waits for does not count.
    pub parallel: usize,
    /// Tries in a row without a single new byte before the download fails.
    pub attempts: u32,
    /// Pause after the first failure; it doubles with every next one.
    pub first_pause: Duration,
    pub longest_pause: Duration,
    /// See [`Store::set_read_ahead`](super::Store::set_read_ahead).
    pub read_ahead: Option<u64>,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            parallel: 4,
            attempts: 6,
            first_pause: Duration::from_millis(500),
            longest_pause: Duration::from_secs(30),
            read_ahead: None,
        }
    }
}

enum Stop {
    /// Paused, deleted, or the store is closing.
    Cancelled,
    Source(SourceError),
    Store(Error),
}

impl From<Error> for Stop {
    fn from(error: Error) -> Self {
        match error {
            Error::Removed => Self::Cancelled,
            error => Self::Store(error),
        }
    }
}

impl From<SourceError> for Stop {
    fn from(error: SourceError) -> Self {
        Self::Source(error)
    }
}

impl Inner {
    /// Start the download of an unfinished file unless one runs already.
    pub(super) async fn start_download(
        self: &Arc<Self>,
        record: &Record,
        live: &Arc<Live>,
    ) -> Result<(), Error> {
        let info = &record.info;
        if !matches!(info.state, FileState::Partial | FileState::Failed) {
            return Ok(());
        }
        let origin = info.origin.as_ref().ok_or(Error::NoOrigin)?;
        let source = self
            .sources
            .get(&origin.source)
            .ok_or_else(|| Error::UnknownSource(origin.source.clone()))?;
        // One that is being paused would not go on.
        live.settled().await?;
        let Some(claim) = live.claim(Role::Download, &self.stop) else {
            return Ok(());
        };
        let retried = info.state == FileState::Failed;
        if retried {
            self.emit(Event::Changed { id: info.id });
        }
        let download = Download {
            inner: Arc::clone(self),
            source: Arc::clone(source),
            request: Request::new(origin.key.as_str(), record.headers.clone()),
            mime: info.attrs.mime.clone(),
            category: info.attrs.category.clone(),
            retried,
        };
        self.spawn(download.run(claim));
        Ok(())
    }

    pub(super) async fn pause(self: &Arc<Self>, id: FileId) -> Result<(), Error> {
        let (_, live) = self.open_live(id).await?;
        let active = live.progress.borrow().active.clone();
        match active {
            None => return Ok(()),
            Some(active) if active.role == Role::Application => return Err(Error::Busy(id)),
            Some(active) => active.cancel.cancel(),
        }
        live.settled().await
    }

    /// Go on with a paused or failed download.
    pub(super) async fn resume(self: &Arc<Self>, id: FileId) -> Result<(), Error> {
        let (record, live) = self.open_live(id).await?;
        self.start_download(&record, &live).await
    }

    /// Wait until a download may run: for a free slot, or for a reader, who needs none. While
    /// reading ahead is limited, only a reader makes it run.
    async fn turn(&self, live: &Live) -> Option<SemaphorePermit<'_>> {
        let mut limit = self.read_ahead.subscribe();
        loop {
            let limited = limit.borrow_and_update().is_some();
            if limited && live.has_readers() {
                return None;
            }
            live.set_parked(limited);
            let slot = tokio::select! {
                slot = self.slots.acquire(), if !limited => Some(slot.ok()),
                () = live.wait_for_demand(), if !limited => Some(None),
                () = live.new_place(), if limited => None,
                _ = limit.changed() => None,
            };
            live.set_parked(false);
            if let Some(slot) = slot {
                return slot;
            }
        }
    }

    async fn save_partial(&self, live: &Live) -> Result<(), Error> {
        self.save_state(live, FileState::Partial, None).await
    }

    /// Record that the download gave up.
    pub(super) async fn fail(&self, live: &Live, error: &str) -> Result<(), Error> {
        tracing::warn!(id = %live.id, %error, "download failed");
        let saved = self.save_state(live, FileState::Failed, Some(error)).await;
        // The readers must learn it even if the index cannot.
        live.progress.send_modify(|progress| {
            progress.state = FileState::Failed;
            progress.error = Some(error.to_owned());
        });
        let id = live.id;
        let error = error.to_owned();
        self.emit_of(live, Event::Failed { id, error });
        saved
    }
}

struct Download {
    inner: Arc<Inner>,
    source: Arc<dyn Source>,
    request: Request,
    mime: Option<String>,
    category: Category,
    /// The index still says that it failed.
    retried: bool,
}

impl Download {
    async fn run(self, claim: WriteClaim) {
        let id = claim.live.id;
        let cancel = claim.cancel.clone();
        let inner = Arc::clone(&self.inner);
        let live = Arc::clone(&claim.live);
        if self.retried
            && let Err(error) = inner.save_partial(&live).await
        {
            tracing::error!(%id, %error, "cannot save that a download goes on");
        }
        let slot = tokio::select! {
            () = cancel.cancelled() => return,
            slot = inner.turn(&live) => slot,
        };
        let done = match Sink::open(Arc::clone(&inner), claim).await {
            Ok(sink) => {
                let mut transfer = Transfer {
                    inner: &inner,
                    download: self,
                    sink,
                    cancel,
                    slot,
                };
                let end = transfer.run().await;
                transfer.settle(end).await
            }
            Err(Error::Removed) => return,
            Err(error) => inner.fail(&live, &error.to_string()).await,
        };
        match done {
            Ok(()) | Err(Error::Removed) => {}
            Err(error) => tracing::error!(%id, %error, "cannot save the state of a download"),
        }
    }
}

struct Transfer<'a> {
    inner: &'a Inner,
    download: Download,
    sink: Sink,
    cancel: CancellationToken,
    slot: Option<SemaphorePermit<'a>>,
}

impl Transfer<'_> {
    /// Record how the download ended.
    async fn settle(&mut self, end: Result<(), Stop>) -> Result<(), Error> {
        match end {
            Ok(()) => Ok(()),
            Err(Stop::Cancelled) => self.sink.save().await,
            Err(Stop::Source(error)) => self.sink.fail(&error.to_string()).await,
            Err(Stop::Store(error)) => self.sink.fail(&error.to_string()).await,
        }
    }

    async fn run(&mut self) -> Result<(), Stop> {
        let config = self.inner.downloads.clone();
        let mut failures = 0;
        let mut restarts = 0;
        loop {
            let before = self.loaded();
            match self.attempt().await {
                Err(Stop::Source(SourceError::Changed)) if restarts < MAX_RESTARTS => {
                    restarts += 1;
                    self.sink.reset().await?;
                }
                Err(Stop::Source(SourceError::Transient(error))) => {
                    failures = if self.loaded() > before {
                        1
                    } else {
                        failures + 1
                    };
                    if failures >= config.attempts {
                        return Err(SourceError::Transient(error).into());
                    }
                    let id = self.sink.claim.live.id;
                    tracing::debug!(%id, %error, failures, "download will be tried again");
                    let pause = config.first_pause * 2u32.saturating_pow(failures - 1);
                    let pause = tokio::time::sleep(pause.min(config.longest_pause));
                    self.or_cancel(pause).await?;
                }
                end => return end,
            }
        }
    }

    async fn attempt(&mut self) -> Result<(), Stop> {
        let probe = self.download.source.probe(&self.download.request);
        let content = self.or_cancel(probe).await??;
        self.adopt(&content).await?;
        match content.size {
            Some(size) if content.ranges => self.fetch_ranges(size).await?,
            None if content.ranges => {
                let start = self
                    .sink
                    .claim
                    .live
                    .progress
                    .borrow()
                    .ranges
                    .available_from(0);
                self.fetch_to_end(start, None).await?;
            }
            size => self.fetch_to_end(0, size).await?,
        }
        self.sink.complete(false).await?;
        Ok(())
    }

    fn loaded(&self) -> u64 {
        self.sink.claim.live.progress.borrow().ranges.total()
    }

    async fn or_cancel<T>(&self, work: impl Future<Output = T>) -> Result<T, Stop> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(Stop::Cancelled),
            done = work => Ok(done),
        }
    }

    /// Take over what the source says, provided the bytes on the disk are of the same content.
    async fn adopt(&mut self, content: &SourceInfo) -> Result<(), Stop> {
        let live = Arc::clone(&self.sink.claim.live);
        {
            let progress = live.progress.borrow();
            // The end of a recording tells its size, and what is loaded stays good.
            let ended = progress.size.is_none()
                && content.version.is_some()
                && content.size >= Some(progress.ranges.total());
            let same = progress.version == content.version
                && (progress.size == content.size || ended)
                && (content.version.is_some() || content.size.is_some());
            if !same && progress.ranges.total() > 0 {
                return Err(SourceError::Changed.into());
            }
        }
        if self.download.mime.is_none() {
            self.download.mime.clone_from(&content.mime);
        }
        if self.download.category == Category::Other
            && let Some(mime) = &self.download.mime
        {
            self.download.category = Category::from_mime(mime);
        }
        let known = Content {
            size: content.size,
            version: content.version.as_deref(),
            mime: self.download.mime.as_deref(),
            category: &self.download.category,
        };
        let inner = self.inner;
        let saved = inner.index.save_content(live.id, &known).await;
        inner.unless_leaving(&live, saved).await?;
        live.progress.send_modify(|progress| {
            progress.size = content.size;
            progress.version.clone_from(&content.version);
        });
        inner.emit_of(&live, Event::Changed { id: live.id });
        Ok(())
    }

    async fn fetch_ranges(&mut self, size: u64) -> Result<(), Stop> {
        let live = Arc::clone(&self.sink.claim.live);
        let mut cursor = 0;
        let mut limit = self.inner.read_ahead.subscribe();
        loop {
            let ahead = *limit.borrow_and_update();
            if let Some(wanted) = live.wanted().filter(|&offset| offset < size) {
                cursor = wanted;
            }
            let gap = {
                let progress = live.progress.borrow();
                let ahead = progress.ranges.next_gap(cursor, size);
                ahead.or_else(|| progress.ranges.next_gap(0, size))
            };
            let Some(gap) = gap else { return Ok(()) };
            let gap = match ahead {
                Some(ahead) => live.gap_ahead(ahead.max(LEAST_AHEAD), size),
                None => Some(gap),
            };
            match gap {
                Some(gap) => cursor = self.fetch_gap(gap, &mut limit).await?,
                None => self.rest(&live, &mut limit).await?,
            }
        }
    }

    /// Wait until a reader comes or moves on, or the limit of reading ahead changes. Meanwhile the
    /// download takes no slot and does not keep the file from cleanup.
    async fn rest(
        &mut self,
        live: &Live,
        limit: &mut watch::Receiver<Option<u64>>,
    ) -> Result<(), Stop> {
        self.sink.rest().await?;
        self.slot = None;
        live.set_parked(true);
        if !live.has_readers() {
            self.inner.cleanup_wanted.notify_one();
        }
        let news = async {
            tokio::select! {
                () = live.new_place() => {}
                _ = limit.changed() => {}
            }
        };
        let news = self.or_cancel(news).await;
        live.set_parked(false);
        news?;
        if limit.borrow().is_none() {
            let turn = self.or_cancel(self.inner.turn(live)).await?;
            self.slot = turn;
        }
        Ok(())
    }

    /// Fetch a missing range, or its beginning when a reader starts to wait elsewhere or the limit
    /// of reading ahead changes. Returns where it stopped.
    async fn fetch_gap(
        &mut self,
        gap: ByteRange,
        limit: &mut watch::Receiver<Option<u64>>,
    ) -> Result<u64, Stop> {
        let mut stream = self.open(gap.start, Some(gap.end)).await?;
        let mut offset = gap.start;
        while offset < gap.end {
            let next = async {
                tokio::select! {
                    biased;
                    () = self.sink.claim.live.new_demand() => None,
                    chunk = stream.next() => Some(chunk),
                }
            };
            let next = async {
                tokio::select! {
                    biased;
                    _ = limit.changed() => Err(()),
                    next = next => Ok(next),
                }
            };
            let Ok(next) = self.or_cancel(next).await? else {
                break;
            };
            if let Some(chunk) = next {
                let mut chunk = chunk.ok_or_else(closed_early)??;
                chunk.truncate(usize::try_from(gap.end - offset).unwrap_or(usize::MAX));
                self.sink.write_at(offset, &chunk).await?;
                offset += chunk.len() as u64;
            }
            if self.should_jump(offset, offset - gap.start) {
                break;
            }
        }
        Ok(offset)
    }

    /// Whether to leave this stream for a reader who waits elsewhere. A stream that has a reader of
    /// its own first sends its share, or two readers would tear the download apart.
    fn should_jump(&self, offset: u64, fetched: u64) -> bool {
        let live = &self.sink.claim.live;
        let wanted_elsewhere = live
            .wanted()
            .is_some_and(|wanted| !(offset..offset + NEAR).contains(&wanted));
        let around = ByteRange::new(offset.saturating_sub(NEAR), offset + NEAR);
        wanted_elsewhere && (fetched >= NEAR || !live.has_reader_in(around))
    }

    /// Fetch in one go: the source cannot start in the middle, so it sends everything again, or it
    /// does not know the size yet, and what is loaded is not asked for again.
    async fn fetch_to_end(&mut self, start: u64, size: Option<u64>) -> Result<(), Stop> {
        let mut stream = self.open(start, None).await?;
        let mut offset = start;
        while let Some(chunk) = self.or_cancel(stream.next()).await? {
            let chunk = chunk?;
            if size.is_some_and(|size| offset + chunk.len() as u64 > size) {
                return Err(SourceError::Changed.into());
            }
            self.sink.write_at(offset, &chunk).await?;
            offset += chunk.len() as u64;
        }
        if size.is_some_and(|size| offset < size) {
            return Err(closed_early());
        }
        Ok(())
    }

    async fn open(&self, start: u64, end: Option<u64>) -> Result<ByteStream, Stop> {
        let version = self.sink.claim.live.progress.borrow().version.clone();
        let open =
            self.download
                .source
                .open(&self.download.request, start, end, version.as_deref());
        Ok(self.or_cancel(open).await??)
    }
}

fn closed_early() -> Stop {
    SourceError::Transient("the source closed the connection too early".to_owned()).into()
}
