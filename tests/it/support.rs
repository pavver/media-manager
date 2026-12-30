//! A store in a temporary directory and a source that misbehaves on request.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use media_manager::source::{ByteStream, Headers, Request, Source, SourceError, SourceInfo};
use media_manager::{
    CopyKind, DownloadConfig, Error, FileAttrs, FileId, FileInfo, Origin, Reader, Store,
    StoreBuilder, connect_sqlite,
};
use sea_orm::{ConnectionTrait, DbBackend, Statement};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::watch;

pub const MB: usize = 1024 * 1024;
const PIECE: usize = 64 * 1024;

/// Bytes that differ at every offset a test may confuse with another.
pub fn content(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i ^ (i >> 8) ^ (i >> 16)) as u8).collect()
}

pub async fn builder(dir: &Path) -> StoreBuilder {
    let db = connect_sqlite(dir.join("index.db")).await.unwrap();
    let quick = DownloadConfig {
        attempts: 3,
        first_pause: Duration::from_millis(5),
        ..Default::default()
    };
    Store::builder(dir.join("store"), db).downloads(quick)
}

pub async fn open(dir: &TempDir) -> Store {
    builder(dir.path()).await.build().await.unwrap()
}

pub async fn open_with(dir: &TempDir, source: &Fake) -> Store {
    let builder = builder(dir.path()).await.source("fake", source.clone());
    builder.build().await.unwrap()
}

/// What the index would still know after a crash right now.
pub async fn saved(dir: &TempDir, id: FileId) -> String {
    let db = connect_sqlite(dir.path().join("index.db"));
    let db = db.await.unwrap();
    let id = id.to_string().replace('-', "");
    let sql = format!("SELECT ranges FROM media_files WHERE hex(id) = upper('{id}')");
    let row = db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql));
    let ranges = row.await.unwrap().unwrap().try_get("", "ranges");
    ranges.unwrap()
}

pub fn origin() -> Origin {
    Origin::new("fake", "key")
}

pub async fn put(store: &Store, attrs: FileAttrs, copy: CopyKind, bytes: &[u8]) -> FileInfo {
    let mut writer = store.create(attrs, copy, None).await.unwrap();
    writer.write(bytes).await.unwrap();
    writer.finish().await.unwrap()
}

pub async fn read_all(reader: Reader) -> Result<Vec<u8>, Error> {
    read_some(reader, usize::MAX).await
}

/// Read until at least `len` bytes have come.
pub async fn read_some(mut reader: Reader, len: usize) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    while out.len() < len
        && let Some(bytes) = reader.next().await?
    {
        out.extend_from_slice(&bytes);
    }
    Ok(out)
}

/// Wait until the file gets where the test needs it.
pub async fn wait_until(store: &Store, id: FileId, ready: impl Fn(&FileInfo) -> bool) -> FileInfo {
    // Only against a hang: encryption is slow in a debug build on a busy machine.
    let limit = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let info = store.get(id).await.unwrap();
        if ready(&info) {
            return info;
        }
        assert!(tokio::time::Instant::now() < limit, "stuck at {info:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[derive(Clone)]
pub enum Fault {
    /// The next `open` sends this many bytes and closes.
    CloseAfter(usize),
    /// The next `open` sends this many bytes and breaks.
    BreakAfter(usize),
    /// The next `open` is refused.
    Refuse(SourceError),
}

#[derive(Clone)]
pub struct Fake {
    state: Arc<Mutex<State>>,
    allowed: Arc<watch::Sender<usize>>,
}

struct State {
    content: Vec<u8>,
    info: SourceInfo,
    faults: VecDeque<Fault>,
    opened: Vec<(u64, Option<u64>)>,
    headers: Vec<Headers>,
}

impl Fake {
    pub fn new(content: Vec<u8>) -> Self {
        let info = SourceInfo {
            size: Some(content.len() as u64),
            mime: Some("audio/mpeg".into()),
            version: Some("1".into()),
            ranges: true,
        };
        let state = State {
            content,
            info,
            faults: VecDeque::new(),
            opened: Vec::new(),
            headers: Vec::new(),
        };
        Self {
            state: Arc::new(Mutex::new(state)),
            allowed: Arc::new(watch::Sender::new(usize::MAX)),
        }
    }

    pub fn describe(self, change: impl FnOnce(&mut SourceInfo)) -> Self {
        change(&mut self.state.lock().unwrap().info);
        self
    }

    pub fn fault(self, fault: Fault) -> Self {
        self.state.lock().unwrap().faults.push_back(fault);
        self
    }

    /// Let each opened stream send only this many bytes, then hang.
    pub fn allow(&self, bytes: usize) {
        self.allowed.send_replace(bytes);
    }

    pub fn change(&self, content: Vec<u8>, version: &str) {
        let mut state = self.state.lock().unwrap();
        state.info.size = Some(content.len() as u64);
        state.info.version = Some(version.into());
        state.content = content;
    }

    /// The headers of every `open`.
    pub fn headers(&self) -> Vec<Headers> {
        self.state.lock().unwrap().headers.clone()
    }

    pub fn opened(&self) -> Vec<(u64, Option<u64>)> {
        self.state.lock().unwrap().opened.clone()
    }
}

#[async_trait]
impl Source for Fake {
    async fn probe(&self, _request: &Request) -> Result<SourceInfo, SourceError> {
        Ok(self.state.lock().unwrap().info.clone())
    }

    async fn open(
        &self,
        request: &Request,
        start: u64,
        end: Option<u64>,
        version: Option<&str>,
    ) -> Result<ByteStream, SourceError> {
        let mut state = self.state.lock().unwrap();
        state.opened.push((start, end));
        state.headers.push(request.headers.clone());
        let mut limit = usize::MAX;
        let mut broken = None;
        match state.faults.pop_front() {
            Some(Fault::Refuse(error)) => return Err(error),
            Some(Fault::CloseAfter(bytes)) => limit = bytes,
            Some(Fault::BreakAfter(bytes)) => {
                limit = bytes;
                broken = Some(Err(SourceError::Transient("broken".into())));
            }
            None => {}
        }
        if version != state.info.version.as_deref() {
            return Err(SourceError::Changed);
        }
        let end = end.map_or(state.content.len(), |end| end as usize);
        let mut bytes = state.content[start as usize..end].to_vec();
        bytes.truncate(limit);
        let allowed = self.allowed.subscribe();
        let sent = stream::unfold(
            (Bytes::from(bytes), 0, allowed),
            |(mut left, sent, mut allowed)| async move {
                if left.is_empty() {
                    return None;
                }
                let piece = left.split_to(left.len().min(PIECE));
                let sent = sent + piece.len();
                allowed.wait_for(|&allowed| sent <= allowed).await.ok()?;
                Some((Ok(piece), (left, sent, allowed)))
            },
        );
        Ok(Box::pin(sent.chain(stream::iter(broken))))
    }
}
