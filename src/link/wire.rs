//! What goes over the connection. Any change here changes [`wire_version`].

use crate::ranges::ByteRange;
use crate::types::{Category, Disposition, FileAttrs, FileId, FileInfo, FileState, Origin};
use bytes::Bytes;
use pv_link::Priority;
use pv_protocol_core::{Collection, Diffable, Request, StreamRequest, service, version};
use serde::{Deserialize, Serialize};

/// Both sides must have the same one: the application mixes it into the version of its protocol.
pub fn wire_version() -> String {
    version::combine(&[
        version::CORE_WIRE_VERSION,
        include_str!("wire.rs"),
        include_str!("../types.rs"),
        include_str!("../ranges.rs"),
    ])
}

/// A file as the clients see it: without its origin, its place on the disk of the server and the
/// text of a failure, which can name both.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Diffable)]
pub struct FileView {
    #[diff(key)]
    pub id: FileId,
    #[diff(value)]
    pub attrs: FileAttrs,
    #[diff(value)]
    pub locked: bool,
    #[diff(value)]
    pub sole_copy: bool,
    #[diff(value)]
    pub size: Option<u64>,
    /// Bytes the server has.
    #[diff(value)]
    pub loaded: u64,
    #[diff(value)]
    pub state: FileState,
    #[diff(value)]
    pub interrupted: bool,
    /// Milliseconds since the Unix epoch.
    #[diff(immutable)]
    pub created_at: i64,
    #[diff(value)]
    pub consumed_at: Option<i64>,
}

impl FileView {
    /// What to give to `Store::fetch` to keep the file on this device, when the server is
    /// registered there as the source `source`.
    pub fn for_cache(&self, source: &str) -> (Origin, FileAttrs) {
        let mut attrs = self.attrs.clone();
        // The server names the parent by an id of its own.
        attrs.parent = None;
        (Origin::new(source, self.id.to_string()), attrs)
    }
}

impl From<FileInfo> for FileView {
    fn from(info: FileInfo) -> Self {
        Self {
            id: info.id,
            attrs: info.attrs,
            locked: info.locked,
            sole_copy: info.sole_copy,
            size: info.size,
            loaded: info.loaded,
            state: info.state,
            interrupted: info.interrupted,
            created_at: info.created_at,
            consumed_at: info.consumed_at,
        }
    }
}

/// Why the server cannot do it. A missing file and a forbidden action are errors of the protocol
/// itself (`CoreError`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum FileError {
    #[error("the file is locked")]
    Locked,
    /// Somebody else writes the file now.
    #[error("the file is being written")]
    Busy,
    #[error("the content of the file changed")]
    Changed,
    #[error("the server does not have these bytes yet")]
    Incomplete,
    /// The reason stays in the log of the server: it can name addresses and paths.
    #[error("the server could not download the file")]
    Download,
    #[error("outside the declared size of {0} bytes")]
    PastEnd(u64),
    #[error("the file is not an unfinished upload")]
    NotWritable,
    #[error("the server has no source named {0:?}")]
    UnknownSource(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GetFile {
    pub id: FileId,
}
impl Request for GetFile {
    type Response = FileView;
    type Error = FileError;
}

/// Let the server download a file from one of its sources, such as a URL.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FetchFile {
    pub origin: Origin,
    pub attrs: FileAttrs,
}
impl Request for FetchFile {
    type Response = FileView;
    type Error = FileError;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoveFile {
    pub id: FileId,
}
impl Request for RemoveFile {
    type Response = ();
    type Error = FileError;
}

/// Ask for the token of a temporary link, which the application puts into its URL.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateLink {
    pub id: FileId,
    pub disposition: Disposition,
    /// The server may give less.
    pub lifetime_secs: u32,
}
impl Request for CreateLink {
    type Response = String;
    type Error = FileError;
}

/// What a copy of the file has to know before its bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Content {
    /// `None` when it is known only at the end, as with a recording.
    pub size: Option<u64>,
    pub mime: Option<String>,
    /// Changes whenever the bytes do.
    pub version: Option<String>,
}

/// Waits until the server itself learns the size from its source.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatFile {
    pub id: FileId,
}
impl Request for StatFile {
    type Response = Content;
    type Error = FileError;
    const CONCURRENT: bool = true;
}

/// A part of the content of a file.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Part {
    pub id: FileId,
    pub start: u64,
    /// `None` for all that follows, also what is not written yet.
    pub end: Option<u64>,
    /// Refuse to send any other version.
    pub version: Option<String>,
}

/// The bytes of a part for a player.
///
/// Ask for no more than will be taken at once: a stream that is not read stops the whole
/// connection as soon as its buffer is full.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlayFile(pub Part);
impl StreamRequest for PlayFile {
    type Item = Bytes;
    type Error = FileError;
    const PRIORITY: Priority = Priority::Stream;
}

/// The bytes of a part to keep; it gives way to everything else on the connection.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DownloadFile(pub Part);
impl StreamRequest for DownloadFile {
    type Item = Bytes;
    type Error = FileError;
}

/// Announce a file the client is going to send.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateUpload {
    pub attrs: FileAttrs,
    pub size: u64,
}
impl Request for CreateUpload {
    type Response = FileView;
    type Error = FileError;
}

/// What the server still lacks of an upload. With nothing missing, the file is complete.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MissingParts {
    pub id: FileId,
}
impl Request for MissingParts {
    type Response = Vec<ByteRange>;
    type Error = FileError;
}

/// Send a piece of an upload; the one that fills the last gap completes the file.
///
/// A request of its own for every piece: a streamed body would have to fit whole into the request
/// timeout of the connection.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WritePart {
    pub id: FileId,
    pub offset: u64,
    pub data: Bytes,
}
impl Request for WritePart {
    type Response = FileView;
    type Error = FileError;
    const PRIORITY: Priority = Priority::Bulk;
    const CONCURRENT: bool = true;
}

/// Which files to watch. Unset fields do not narrow the list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesQuery {
    pub namespace: Option<String>,
    pub owner: Option<String>,
    pub category: Option<Category>,
    pub parent: Option<FileId>,
}

/// The files the client may see, newest first, with their progress.
pub struct Files;
impl Collection for Files {
    const NAME: &'static str = "media.files";
    type Item = FileView;
    type Query = FilesQuery;
}

service! {
    /// The service to include in the protocol of the application.
    pub MediaService => MediaRequest {
        requests: [
            GetFile, FetchFile, RemoveFile, CreateLink, StatFile, CreateUpload, MissingParts,
            WritePart,
        ],
        streams: [PlayFile, DownloadFile],
        collections: [Files],
    }
}
