//! Answers the media service from a store.

mod access;
mod files;

pub use access::{Access, Action, NewContent, NewFile};

use super::wire::{
    Content, CreateLink, CreateUpload, DownloadFile, FetchFile, FileError, FileView, GetFile,
    MissingParts, Part, PlayFile, RemoveFile, StatFile, WritePart,
};
use crate::error::Error;
use crate::http::LinkSigner;
use crate::ranges::ByteRange;
use crate::store::Store;
use crate::types::{CopyKind, FileAttrs, FileId, FileInfo, FileState, Ownership};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use pv_protocol_core::server::{Handler, ItemStream, RequestContext, StreamHandler};
use pv_protocol_core::{CoreError, Fault, codec};
use std::sync::Arc;
use std::time::Duration;

/// Attributes go to every client with every list, and all of them have to fit into one message.
const MOST_ATTRS: usize = 16 * 1024;
/// How often to look whether an unfinished upload has got the bytes a client waits for.
const UPLOAD_CHECK: Duration = Duration::from_millis(500);

type Answer<T> = Result<T, Fault<FileError>>;

/// The handler of the media service, and the source of its [`super::Files`] collection. Clones
/// share everything.
///
/// The application forwards the requests to it with `pv_protocol_core::delegate_handlers!`,
/// registers a clone in its `SubscriptionHub` and runs [`MediaServer::publish`].
pub struct MediaServer<A> {
    store: Store,
    access: Arc<A>,
    links: Option<Links>,
}

#[derive(Clone)]
struct Links {
    signer: LinkSigner,
    longest: Duration,
}

impl<A> Clone for MediaServer<A> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            access: Arc::clone(&self.access),
            links: self.links.clone(),
        }
    }
}

impl<A> MediaServer<A> {
    pub fn new(store: Store, access: A) -> Self {
        Self {
            store,
            access: Arc::new(access),
            links: None,
        }
    }

    /// Give out temporary links that live at most `longest`. Without this they are refused.
    pub fn links(mut self, signer: LinkSigner, longest: Duration) -> Self {
        self.links = Some(Links { signer, longest });
        self
    }

    /// The file, if the client may do this with it.
    async fn allowed<Ctx>(&self, ctx: &Ctx, action: Action, id: FileId) -> Answer<FileInfo>
    where
        A: Access<Ctx>,
    {
        let info = self.store.get(id).await.map_err(fault)?;
        let view = FileView::from(info.clone());
        if !self.access.allows(ctx, Action::See, &view) {
            // Do not tell that there is such a file.
            return Err(CoreError::NotFound.into());
        }
        if !self.access.allows(ctx, action, &view) {
            return Err(CoreError::AccessDenied.into());
        }
        Ok(info)
    }

    /// Let the application decide about a new file.
    async fn admitted<Ctx>(&self, ctx: &Ctx, mut new: NewFile) -> Answer<FileAttrs>
    where
        A: Access<Ctx>,
    {
        self.access.admit(ctx, &mut new)?;
        let size = codec::encode(&new.attrs).map_err(|_| CoreError::BadRequest)?;
        if size.len() > MOST_ATTRS {
            return Err(invalid("attrs"));
        }
        if let Some(parent) = new.attrs.parent {
            self.allowed(ctx, Action::Write, parent).await?;
        }
        Ok(new.attrs)
    }

    async fn view(&self, id: FileId) -> Answer<FileView> {
        self.store.get(id).await.map(Into::into).map_err(fault)
    }

    /// The version is compared after the reader is open: from then on it notices a change itself.
    async fn send<Ctx>(&self, ctx: &Ctx, part: Part) -> Answer<BoxStream<'static, Answer<Bytes>>>
    where
        A: Access<Ctx>,
    {
        self.allowed(ctx, Action::Read, part.id).await?;
        let end = part.end.unwrap_or(u64::MAX);
        let reader = self.store.read(part.id, part.start..end).await;
        let reader = reader.map_err(fault)?;
        let info = self.store.get(part.id).await.map_err(fault)?;
        if part.version.is_some() && part.version != version(&info) {
            return Err(Fault::Domain(FileError::Changed));
        }
        let is_upload = info.origin.is_none();
        let bytes = futures_util::stream::try_unfold(reader, move |mut reader| async move {
            loop {
                match reader.next().await {
                    Ok(bytes) => return Ok(bytes.map(|bytes| (bytes, reader))),
                    // Its other pieces are still to be sent, and nothing tells when.
                    Err(Error::Incomplete(_)) if is_upload => {
                        tokio::time::sleep(UPLOAD_CHECK).await;
                    }
                    Err(error) => return Err(fault(error)),
                }
            }
        });
        Ok(bytes.boxed())
    }

    /// The upload, if it is one: a file of unknown size is written by the application itself.
    async fn upload<Ctx>(&self, ctx: &Ctx, id: FileId) -> Answer<(FileInfo, u64)>
    where
        A: Access<Ctx>,
    {
        let info = self.allowed(ctx, Action::Write, id).await?;
        match (info.size, info.state) {
            (Some(size), FileState::Partial | FileState::Complete) if info.origin.is_none() => {
                Ok((info, size))
            }
            _ => Err(Fault::Domain(FileError::NotWritable)),
        }
    }

    /// Write what is missing of this piece, and complete the file when it was the last one. What
    /// is there already stays: somebody may have read it.
    async fn write(&self, id: FileId, offset: u64, data: &[u8]) -> Result<(), Error> {
        let mut writer = match self.store.resume_writing(id).await {
            // The same piece came before, but the client did not get the answer.
            Err(Error::NotWritable(_))
                if self.store.get(id).await?.state == FileState::Complete =>
            {
                return Ok(());
            }
            writer => writer?,
        };
        let end = offset + data.len() as u64;
        for gap in writer.missing() {
            let (from, to) = (gap.start.max(offset), gap.end.min(end));
            if from >= to {
                continue;
            }
            let piece = &data[(from - offset) as usize..(to - offset) as usize];
            if let Err(error) = writer.write_at(from, piece).await {
                writer.close().await?;
                return Err(error);
            }
        }
        if writer.missing().is_empty() {
            writer.finish().await.map(drop)
        } else {
            writer.close().await
        }
    }
}

/// Names the bytes; `None` when nothing says that they stay the same.
fn version(info: &FileInfo) -> Option<String> {
    match (&info.version, &info.origin, info.ownership) {
        (Some(version), _, _) => Some(version.clone()),
        // No byte of it is written twice.
        (None, None, Ownership::Managed) => Some(info.id.to_string()),
        _ => None,
    }
}

fn invalid(field: &str) -> Fault<FileError> {
    let field = field.to_owned();
    let code = "too_large".to_owned();
    CoreError::Validation { field, code }.into()
}

fn fault(error: Error) -> Fault<FileError> {
    Fault::Domain(match error {
        Error::NotFound | Error::Removed | Error::Missing => return CoreError::NotFound.into(),
        Error::Locked(_) => FileError::Locked,
        Error::Busy(_) | Error::Recording(_) => FileError::Busy,
        Error::SourceChanged => FileError::Changed,
        Error::Incomplete(_) => FileError::Incomplete,
        Error::Download(_) => FileError::Download,
        Error::PastEnd(size) => FileError::PastEnd(size),
        Error::NotWritable(_) => FileError::NotWritable,
        Error::UnknownSource(name) => FileError::UnknownSource(name),
        Error::TooLarge(_) => return invalid("size"),
        Error::Closed => return CoreError::Unavailable.into(),
        error => {
            tracing::error!(%error, "cannot answer a request for a file");
            return CoreError::Internal.into();
        }
    })
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<GetFile, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: GetFile) -> Answer<FileView> {
        let info = self.allowed(&cx.ctx, Action::See, request.id).await?;
        Ok(info.into())
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<FetchFile, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: FetchFile) -> Answer<FileView> {
        let new = NewFile {
            attrs: request.attrs,
            content: NewContent::Fetched(request.origin.clone()),
        };
        let attrs = self.admitted(&cx.ctx, new).await?;
        // Somebody else may have added it before.
        let known = self.store.find(&attrs.namespace, &request.origin).await;
        if let Some(known) = known.map_err(fault)?
            && !self.access.allows(&cx.ctx, Action::See, &known.into())
        {
            return Err(CoreError::AccessDenied.into());
        }
        let info = self.store.fetch(request.origin, attrs).await;
        Ok(info.map_err(fault)?.into())
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<RemoveFile, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: RemoveFile) -> Answer<()> {
        self.allowed(&cx.ctx, Action::Remove, request.id).await?;
        self.store.remove(request.id).await.map_err(fault)
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<CreateLink, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: CreateLink) -> Answer<String> {
        self.allowed(&cx.ctx, Action::Link, request.id).await?;
        let links = self.links.as_ref().ok_or(CoreError::Unavailable)?;
        let lifetime = Duration::from_secs(request.lifetime_secs.into()).min(links.longest);
        let token = links.signer.sign(request.id, request.disposition, lifetime);
        Ok(token)
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<StatFile, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: StatFile) -> Answer<Content> {
        self.allowed(&cx.ctx, Action::Read, request.id).await?;
        let mut reader = self.store.read(request.id, ..).await.map_err(fault)?;
        reader.size().await.map_err(fault)?;
        // Read together, or the content could change between the size and the version.
        let info = self.store.get(request.id).await.map_err(fault)?;
        Ok(Content {
            size: info.size,
            version: version(&info),
            mime: info.attrs.mime,
        })
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> StreamHandler<PlayFile, Ctx> for MediaServer<A> {
    async fn handle_stream(
        &self,
        cx: &RequestContext<Ctx>,
        request: PlayFile,
    ) -> Answer<ItemStream<PlayFile>> {
        self.send(&cx.ctx, request.0).await
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> StreamHandler<DownloadFile, Ctx>
    for MediaServer<A>
{
    async fn handle_stream(
        &self,
        cx: &RequestContext<Ctx>,
        request: DownloadFile,
    ) -> Answer<ItemStream<DownloadFile>> {
        self.send(&cx.ctx, request.0).await
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<CreateUpload, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: CreateUpload) -> Answer<FileView> {
        let size = request.size;
        let new = NewFile {
            attrs: request.attrs,
            content: NewContent::Uploaded { size },
        };
        let attrs = self.admitted(&cx.ctx, new).await?;
        let writer = self.store.create(attrs, CopyKind::Sole, Some(size)).await;
        let mut writer = writer.map_err(fault)?;
        let id = writer.id();
        let done = if size == 0 {
            writer.finish().await.map(drop)
        } else {
            writer.close().await
        };
        done.map_err(fault)?;
        self.view(id).await
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<MissingParts, Ctx> for MediaServer<A> {
    async fn handle(
        &self,
        cx: &RequestContext<Ctx>,
        request: MissingParts,
    ) -> Answer<Vec<ByteRange>> {
        let id = request.id;
        let (info, _) = self.upload(&cx.ctx, id).await?;
        let missing = self.store.missing(id).await.map_err(fault)?;
        if missing.is_empty() && info.state == FileState::Partial {
            // The last piece came, but its request was cut off before the end.
            self.write(id, 0, &[]).await.map_err(fault)?;
        }
        Ok(missing)
    }
}

#[async_trait]
impl<A: Access<Ctx>, Ctx: Send + Sync + 'static> Handler<WritePart, Ctx> for MediaServer<A> {
    async fn handle(&self, cx: &RequestContext<Ctx>, request: WritePart) -> Answer<FileView> {
        let WritePart { id, offset, data } = request;
        let (_, size) = self.upload(&cx.ctx, id).await?;
        let end = offset.checked_add(data.len() as u64);
        if end.is_none_or(|end| end > size) {
            return Err(Fault::Domain(FileError::PastEnd(size)));
        }
        self.write(id, offset, &data).await.map_err(fault)?;
        self.view(id).await
    }
}
