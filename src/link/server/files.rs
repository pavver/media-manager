//! The live list of files.

use super::{Access, Action, MediaServer};
use crate::error::Error;
use crate::link::{FileView, Files, FilesQuery};
use crate::store::{Event, ListQuery};
use crate::types::FileId;
use async_trait::async_trait;
use pv_protocol_core::server::{Change, CollectionSource, SubscriptionHub, Window};
use pv_protocol_core::{CoreError, codec};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::MissedTickBehavior;

/// A change of a file outside the window of a subscriber makes it read the list again, so progress
/// must not come too often.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);
/// Half of the size of a message that a connection takes by default.
const MOST_BYTES: usize = 2 * 1024 * 1024;

impl<A> MediaServer<A> {
    /// Tell the subscribers of [`Files`] what happens in the store. Runs until it is dropped, so
    /// the application spawns it once.
    pub async fn publish<Ctx>(self, hub: SubscriptionHub<Ctx>)
    where
        Ctx: Clone + Send + Sync + 'static,
    {
        let mut events = self.store.events();
        // Files whose progress is still to be told.
        let mut progressed = HashSet::new();
        let mut ticks = tokio::time::interval(PROGRESS_EVERY);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let event = tokio::select! {
                event = events.recv() => event,
                _ = ticks.tick(), if !progressed.is_empty() => {
                    for id in progressed.drain() {
                        self.tell(&hub, id, false).await;
                    }
                    continue;
                }
            };
            let (id, is_new) = match event {
                Ok(Event::Added { id }) => (id, true),
                Ok(Event::Changed { id } | Event::Completed { id } | Event::Failed { id, .. }) => {
                    (id, false)
                }
                Ok(Event::Progress { id, .. }) => {
                    progressed.insert(id);
                    continue;
                }
                Ok(Event::Removed { id, .. }) => {
                    progressed.remove(&id);
                    hub.publish::<Files>(Change::Removed(id));
                    continue;
                }
                Ok(Event::LimitUnmet { .. }) => continue,
                Err(RecvError::Lagged(_)) => {
                    hub.refresh::<Files>();
                    continue;
                }
                Err(RecvError::Closed) => return,
            };
            progressed.remove(&id);
            self.tell(&hub, id, is_new).await;
        }
    }

    async fn tell<Ctx>(&self, hub: &SubscriptionHub<Ctx>, id: FileId, is_new: bool)
    where
        Ctx: Clone + Send + Sync + 'static,
    {
        match self.store.get(id).await {
            Ok(info) if is_new => hub.publish::<Files>(Change::Created(info.into())),
            Ok(info) => hub.publish::<Files>(Change::Updated(info.into())),
            // Its removal is one of the next events.
            Err(Error::NotFound) => {}
            Err(error) => {
                tracing::error!(%id, %error, "cannot tell the clients about a file");
                hub.refresh::<Files>();
            }
        }
    }
}

impl<A> MediaServer<A> {
    /// Every file of the query that `ctx` may see, newest first.
    async fn visible<Ctx>(&self, ctx: &Ctx, query: &FilesQuery) -> Result<Vec<FileView>, CoreError>
    where
        A: Access<Ctx>,
    {
        let query = ListQuery {
            namespace: query.namespace.clone(),
            owner: query.owner.clone(),
            category: query.category.clone(),
            parent: query.parent,
            ..Default::default()
        };
        let files = self.store.list(&query).await.map_err(|error| {
            tracing::error!(%error, "cannot list the files");
            CoreError::Internal
        })?;
        let files = files.into_iter().map(FileView::from);
        let visible = files.filter(|file| self.access.allows(ctx, Action::See, file));
        Ok(visible.collect())
    }
}

#[async_trait]
impl<A, Ctx> CollectionSource<Files, Ctx> for MediaServer<A>
where
    A: Access<Ctx>,
    Ctx: Send + Sync + 'static,
{
    async fn fetch(
        &self,
        ctx: &Ctx,
        query: &FilesQuery,
        after: Option<&FileView>,
        limit: u32,
    ) -> Result<Window<FileView>, CoreError> {
        let mut files = self.visible(ctx, query).await?;
        let total_count = files.len() as u64;
        if let Some(last) = after {
            files.retain(|file| newest_first(last, file) == Ordering::Less);
        }
        Ok(Window {
            items: page(files, 0, limit),
            total_count,
        })
    }

    /// The default takes a page from the start of the list and cuts it, but a page has a most size.
    async fn fetch_at(
        &self,
        ctx: &Ctx,
        query: &FilesQuery,
        offset: u32,
        limit: u32,
    ) -> Result<Window<FileView>, CoreError> {
        let files = self.visible(ctx, query).await?;
        let total_count = files.len() as u64;
        Ok(Window {
            items: page(files, offset, limit),
            total_count,
        })
    }

    fn admit(&self, ctx: &Ctx, query: &FilesQuery, file: &FileView) -> Option<FileView> {
        let attrs = &file.attrs;
        let fits = query
            .namespace
            .as_ref()
            .is_none_or(|n| *n == attrs.namespace)
            && (query.owner.is_none() || query.owner == attrs.owner)
            && query.category.as_ref().is_none_or(|c| *c == attrs.category)
            && (query.parent.is_none() || query.parent == attrs.parent);
        (fits && self.access.allows(ctx, Action::See, file)).then(|| file.clone())
    }

    fn compare(&self, _query: &FilesQuery, a: &FileView, b: &FileView) -> Ordering {
        newest_first(a, b)
    }
}

/// Up to `limit` files from `offset` on, no more than one message carries.
fn page(files: Vec<FileView>, offset: u32, limit: u32) -> Vec<FileView> {
    let rest = files.into_iter().skip(offset as usize);
    let mut files: Vec<FileView> = rest.take(limit as usize).collect();
    // A snapshot over the size of a message would never arrive.
    let mut bytes = 0;
    let fits = files.iter().take_while(|file| {
        bytes += codec::encode(file).map_or(0, |file| file.len());
        bytes <= MOST_BYTES
    });
    let fits = fits.count().max(1);
    files.truncate(fits);
    files
}

/// The order of `Store::list`.
fn newest_first(a: &FileView, b: &FileView) -> Ordering {
    (b.created_at, b.id).cmp(&(a.created_at, a.id))
}
