//! What the application decides.

use crate::link::FileView;
use crate::types::{FileAttrs, Origin};
use pv_protocol_core::CoreError;

/// What a client wants to do with a file that exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Know that the file exists. Whoever may not do this may do nothing else.
    See,
    /// Get its bytes.
    Read,
    /// Give out a link that works for anybody who has it.
    Link,
    /// Send its bytes, or add files derived from it.
    Write,
    /// Delete it together with everything derived from it, whoever owns that.
    Remove,
}

/// A file a client wants to add.
#[derive(Clone, Debug, PartialEq)]
pub struct NewFile {
    pub attrs: FileAttrs,
    pub content: NewContent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NewContent {
    Fetched(Origin),
    Uploaded { size: u64 },
}

/// The rights of clients. `Ctx` is what the application knows of a connection, such as its user.
pub trait Access<Ctx>: Send + Sync + 'static {
    fn allows(&self, ctx: &Ctx, action: Action, file: &FileView) -> bool;

    /// Allow a new file or refuse it. One origin is one file in a namespace, so users who must not
    /// learn what others have fetched need namespaces of their own.
    ///
    /// The attributes come from the client and can claim anything:
    /// this is the place to set the namespace and the owner.
    fn admit(&self, ctx: &Ctx, new: &mut NewFile) -> Result<(), CoreError>;
}
