//! The rules themselves: plain serializable data, so an application can store and edit them.

use crate::types::{Category, FileId, FileInfo, FileState};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Policy {
    pub rules: Vec<Rule>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    pub name: String,
    /// Which files the rule is about.
    pub select: Filter,
    /// Whether it is about replaceable files, sole copies or both.
    #[serde(default)]
    pub copies: Copies,
    /// When it acts.
    pub trigger: Trigger,
    /// Who goes first; a later criterion breaks the ties of the earlier ones.
    #[serde(default)]
    pub order: Vec<OrderBy>,
    /// Whom it spares.
    #[serde(default)]
    pub guard: Guard,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Copies {
    #[default]
    Replaceable,
    SoleOnly,
    Any,
}

impl Copies {
    pub(super) fn include(self, sole_copy: bool) -> bool {
        match self {
            Self::Replaceable => !sole_copy,
            Self::SoleOnly => sole_copy,
            Self::Any => true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Filter {
    Category(Category),
    Namespace(String),
    Owner(String),
    Tag(String),
    Source(String),
    /// Derived directly from this file.
    Parent(FileId),
    State(FileState),
    /// At least this many bytes on the disk.
    MinSize(u64),
    /// At most this many bytes on the disk.
    MaxSize(u64),
    Consumed,
    /// Every filter matches; an empty list matches every file.
    All(Vec<Filter>),
    /// At least one filter matches.
    Any(Vec<Filter>),
    Not(Box<Filter>),
    /// Decided by [`Criteria::matches`] of the application.
    Custom(String),
}

impl Filter {
    pub fn everything() -> Self {
        Self::All(Vec::new())
    }

    pub(crate) fn matches(&self, file: &FileInfo, criteria: Option<&dyn Criteria>) -> bool {
        match self {
            Self::Category(category) => file.attrs.category == *category,
            Self::Namespace(namespace) => file.attrs.namespace == *namespace,
            Self::Owner(owner) => file.attrs.owner.as_ref() == Some(owner),
            Self::Tag(tag) => file.attrs.tags.contains(tag),
            Self::Source(source) => file.origin.as_ref().is_some_and(|o| o.source == *source),
            Self::Parent(parent) => file.attrs.parent == Some(*parent),
            Self::State(state) => file.state == *state,
            Self::MinSize(size) => file.loaded >= *size,
            Self::MaxSize(size) => file.loaded <= *size,
            Self::Consumed => file.consumed_at.is_some(),
            Self::All(filters) => filters.iter().all(|f| f.matches(file, criteria)),
            Self::Any(filters) => filters.iter().any(|f| f.matches(file, criteria)),
            Self::Not(filter) => !filter.matches(file, criteria),
            Self::Custom(name) => criteria.is_some_and(|c| c.matches(name, file)),
        }
    }

    pub(crate) fn uses_custom(&self) -> bool {
        match self {
            Self::Custom(_) => true,
            Self::All(filters) | Self::Any(filters) => filters.iter().any(Self::uses_custom),
            Self::Not(filter) => filter.uses_custom(),
            _ => false,
        }
    }
}

/// Limits delete until they hold again; the time triggers delete every file that is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Trigger {
    /// The files of the rule take more bytes than this.
    TotalBytes(u64),
    /// There are more files than this.
    Count(u64),
    /// The disk has less free space than this.
    FreeSpaceBelow(u64),
    /// Time since the file was added.
    Age(Duration),
    /// Time since the file was last read.
    Idle(Duration),
    /// Time since the file was marked as consumed.
    SinceConsumed(Duration),
}

impl Trigger {
    /// Whether it deletes every file that is due rather than down to a limit.
    pub(super) fn is_time(self) -> bool {
        matches!(self, Self::Age(_) | Self::Idle(_) | Self::SinceConsumed(_))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderBy {
    Oldest,
    LeastRecentlyUsed,
    Largest,
    Smallest,
    ReplaceableFirst,
    ConsumedFirst,
    /// The category that fills the largest part of its own limit. The limit of a category is the
    /// `TotalBytes` of a rule whose `select` is just that category; those without one go last.
    FullestCategory,
    /// Decided by [`Criteria::compare`] of the application.
    Custom(String),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Guard {
    /// Spare files added more recently than this.
    pub min_age: Duration,
    /// Spare files read more recently than this.
    pub min_idle: Duration,
}

/// Filters and orders of the application, called by the name used in `Custom`.
pub trait Criteria: Send + Sync {
    fn matches(&self, name: &str, file: &FileInfo) -> bool;
    /// `Less` when `a` is to be deleted before `b`.
    fn compare(&self, name: &str, a: &FileInfo, b: &FileInfo) -> Ordering;
}

impl Policy {
    /// Whether a rule needs [`Criteria`].
    pub fn uses_custom(&self) -> bool {
        self.rules.iter().any(|rule| {
            rule.select.uses_custom() || rule.order.iter().any(|o| matches!(o, OrderBy::Custom(_)))
        })
    }
}
