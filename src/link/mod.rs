//! The files of a server over a `pv_link` connection.
//!
//! The application includes [`MediaService`] in its `protocol!`. On the server [`MediaServer`]
//! answers it from a store, and the application says through [`Access`] who may do what. A phone
//! registers [`RemoteFiles`] as a source of its own store and so gets a cache; a browser makes the
//! typed calls directly.

mod upload;
mod wire;

#[cfg(feature = "store")]
mod remote;
#[cfg(feature = "link-server")]
mod server;

#[cfg(feature = "store")]
pub use remote::RemoteFiles;
#[cfg(feature = "link-server")]
pub use server::{Access, Action, MediaServer, NewContent, NewFile};
#[cfg(feature = "store")]
pub use upload::upload_file;
pub use upload::{UploadError, upload};
pub use wire::{
    Content, CreateLink, CreateUpload, DownloadFile, FetchFile, FileError, FileView, Files,
    FilesQuery, GetFile, MediaRequest, MediaService, MissingParts, Part, PlayFile, RemoveFile,
    StatFile, WritePart, wire_version,
};
