//! Plain types that describe a file. They build for every target, wasm included.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FileId(pub(crate) Uuid);

impl FileId {
    #[cfg(feature = "store")]
    pub(crate) fn random() -> Self {
        Self(Uuid::new_v4())
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for FileId {
    type Err = uuid::Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        text.parse().map(Self)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Category {
    Audio,
    Video,
    Image,
    Document,
    /// Not known yet: a download refines it from the MIME type of its source.
    #[default]
    Other,
    Custom(String),
}

impl Category {
    pub fn from_mime(mime: &str) -> Self {
        let mime = mime.to_ascii_lowercase();
        let full = mime.split(';').next().unwrap_or_default().trim();
        let (kind, sub) = full.split_once('/').unwrap_or((full, ""));
        match kind {
            "audio" => Self::Audio,
            "video" => Self::Video,
            "image" => Self::Image,
            "text" => Self::Document,
            "application" if is_document(sub) => Self::Document,
            _ => Self::Other,
        }
    }
}

fn is_document(subtype: &str) -> bool {
    matches!(subtype, "pdf" | "epub+zip" | "rtf" | "msword")
        || subtype.starts_with("vnd.openxmlformats-officedocument")
        || subtype.starts_with("vnd.oasis.opendocument")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileState {
    /// Some bytes are missing: a download or an upload that has not ended.
    Partial,
    /// A live recording is being written.
    Recording,
    Complete,
    /// The download gave up; `FileInfo::last_error` says why. Reading or resuming tries again.
    Failed,
    /// The file is gone from the disk and there is no origin to fetch it from.
    Missing,
}

/// Where the bytes can be fetched from: a registered source and the key inside it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Origin {
    pub source: String,
    pub key: String,
}

impl Origin {
    pub fn new(source: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            key: key.into(),
        }
    }
}

/// How the browser is told to treat the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Disposition {
    /// Play or show it. Types that could run scripts are still saved instead.
    Inline,
    /// Save it.
    Attachment,
}

/// The store erases a managed file; it only forgets an external one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Ownership {
    Managed,
    External,
}

/// Whether the file can be obtained again once it is deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CopyKind {
    Replaceable,
    Sole,
}

/// What the application says about a file when it adds it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileAttrs {
    /// Section of the application the file belongs to.
    pub namespace: String,
    /// Any id of the application.
    pub owner: Option<String>,
    /// The file this one is derived from (a cover, a thumbnail); it is deleted with its parent.
    pub parent: Option<FileId>,
    /// Name to offer when the file is saved.
    pub name: Option<String>,
    pub category: Category,
    pub mime: Option<String>,
    pub tags: Vec<String>,
    #[serde(with = "json")]
    pub meta: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FileInfo {
    pub id: FileId,
    #[serde(flatten)]
    pub attrs: FileAttrs,
    pub origin: Option<Origin>,
    /// Version of the content as the source names it (an ETag).
    pub version: Option<String>,
    pub ownership: Ownership,
    /// Absolute path on the disk of the store.
    pub path: PathBuf,
    /// The file cannot be deleted, by rules or by hand, until this is cleared.
    pub locked: bool,
    /// The only copy: it cannot be obtained again.
    pub sole_copy: bool,
    /// `None` until the size is known.
    pub size: Option<u64>,
    /// Bytes on the disk.
    pub loaded: u64,
    pub state: FileState,
    pub last_error: Option<String>,
    /// The recording was cut short by a crash or a dropped writer.
    pub interrupted: bool,
    /// Milliseconds since the Unix epoch, as every time here.
    pub created_at: i64,
    pub accessed_at: i64,
    /// When the application said the file was listened to or watched to the end.
    pub consumed_at: Option<i64>,
}

/// Any JSON. A compact format such as postcard cannot tell its type when reading, so there it goes
/// as text.
mod json {
    use serde::de::Error as _;
    use serde::ser::Error as _;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::Value;

    pub fn serialize<S: Serializer>(value: &Value, to: S) -> Result<S::Ok, S::Error> {
        if to.is_human_readable() {
            return value.serialize(to);
        }
        let text = serde_json::to_string(value).map_err(S::Error::custom)?;
        to.serialize_str(&text)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Value, D::Error> {
        if from.is_human_readable() {
            return Value::deserialize(from);
        }
        let text = String::deserialize(from)?;
        serde_json::from_str(&text).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_comes_from_mime() {
        for (mime, category) in [
            ("audio/mpeg", Category::Audio),
            ("Video/MP4; codecs=avc1", Category::Video),
            ("image/png", Category::Image),
            ("text/plain", Category::Document),
            ("application/pdf", Category::Document),
            (
                "application/vnd.oasis.opendocument.text",
                Category::Document,
            ),
            ("application/octet-stream", Category::Other),
            ("", Category::Other),
        ] {
            assert_eq!(Category::from_mime(mime), category, "{mime}");
        }
    }
}
