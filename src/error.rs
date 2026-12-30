//! The one error type of the store.

use crate::types::FileId;
use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("no such file")]
    NotFound,
    #[error("file {0} is locked")]
    Locked(FileId),
    #[error("file {0} is being recorded")]
    Recording(FileId),
    #[error("file {0} is already being written")]
    Busy(FileId),
    #[error("the file was deleted")]
    Removed,
    #[error("the content changed at its source")]
    SourceChanged,
    #[error("bytes at offset {0} are missing and nothing is loading them")]
    Incomplete(u64),
    #[error("download failed: {0}")]
    Download(String),
    #[error("no source named {0:?}")]
    UnknownSource(String),
    #[error("the file has no origin to fetch it from")]
    NoOrigin,
    #[error("write past the declared size of {0} bytes")]
    PastEnd(u64),
    #[error("a file of {0} bytes is over the size the store can keep")]
    TooLarge(u64),
    #[error("file {0} is not one the application writes")]
    NotWritable(FileId),
    #[error("the policy uses custom criteria, but the store has none")]
    NoCriteria,
    #[error("the policy has two rules named {0:?}")]
    DuplicateRule(String),
    #[error("a recording can only be continued at its end, byte {0}")]
    NotAtEnd(u64),
    #[error("the file is gone from the disk")]
    Missing,
    #[error("another process uses the store at {0}")]
    InUse(PathBuf),
    #[error("{dir} does not belong to this database: {reason}")]
    WrongDirectory { dir: PathBuf, reason: &'static str },
    #[error("the database has schema version {found}, and this crate needs {needed}")]
    OtherSchema { found: String, needed: &'static str },
    #[error("bad record in the database: {0}")]
    Corrupt(String),
    #[error("the store is closed")]
    Closed,
    #[error("{path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error(transparent)]
    Db(#[from] sea_orm::DbErr),
}

impl Error {
    pub(crate) fn io(path: impl Into<PathBuf>) -> impl FnOnce(std::io::Error) -> Self {
        let path = path.into();
        move |source| Self::Io { path, source }
    }
}
