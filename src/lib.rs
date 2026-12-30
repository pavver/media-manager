//! Embeddable file store: keeps files of any kind, fetches them from sources and serves them while
//! they are still loading. See `docs/design.md` for the whole picture.
//!
//! Without features the crate holds only plain types and the cleanup rules, and builds for wasm.

pub mod cleanup;
mod ranges;
mod types;

#[cfg(feature = "store")]
mod error;
#[cfg(feature = "http")]
pub mod http;
#[cfg(feature = "link-client")]
pub mod link;
#[cfg(feature = "store")]
pub mod source;
#[cfg(feature = "store")]
mod store;

#[cfg(feature = "store")]
pub use error::Error;
pub use ranges::{ByteRange, RangeSet};
#[cfg(feature = "sqlite")]
pub use store::connect_sqlite;
#[cfg(feature = "store")]
pub use store::{
    CleanupReport, DownloadConfig, Event, ListQuery, Reader, RecoveryReport, RemoveReport, Stats,
    Store, StoreBuilder, Usage, Writer,
};
pub use types::{
    Category, CopyKind, Disposition, FileAttrs, FileId, FileInfo, FileState, Origin, Ownership,
};
