//! What the store tells the application as it happens.

use crate::types::FileId;

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    Added {
        id: FileId,
    },
    /// Something else than the loaded bytes: a lock, a copy kind, a listening, or what the source
    /// says of the content.
    Changed {
        id: FileId,
    },
    /// Sent a few times a second while a file is loading.
    Progress {
        id: FileId,
        loaded: u64,
        size: Option<u64>,
    },
    Completed {
        id: FileId,
    },
    Failed {
        id: FileId,
        error: String,
    },
    Removed {
        id: FileId,
        /// The cleanup rule that deleted it; `None` when the application did.
        rule: Option<String>,
    },
    /// The rule cannot get below its limit, because the rest of its files are protected.
    LimitUnmet {
        rule: String,
        excess: u64,
    },
}
