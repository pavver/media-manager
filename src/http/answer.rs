//! Turns a request for a file into a response.

use super::link::{LinkError, LinkSigner};
use super::range::{Asked, Unsatisfiable, parse};
use crate::error::Error;
use crate::ranges::ByteRange;
use crate::store::{Reader, Store};
use crate::types::{Disposition, FileId, FileInfo, FileState, Ownership};
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures_util::Stream;
use http::header::{
    ACCEPT_RANGES, ALLOW, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, IF_NONE_MATCH, IF_RANGE, RANGE, X_CONTENT_TYPE_OPTIONS,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode};
use http_body::{Frame, SizeHint};
use sha2::{Digest, Sha256};
use std::pin::Pin;
use std::task::{Context, Poll};

type Chunks = Pin<Box<dyn Stream<Item = Result<Bytes, Error>> + Send>>;

/// The body of an answer: the bytes of the file as they become available.
pub struct FileBody {
    chunks: Option<Chunks>,
    /// Bytes still to come; `None` for a file that is still growing.
    left: Option<u64>,
}

impl FileBody {
    fn empty() -> Self {
        Self {
            chunks: None,
            left: Some(0),
        }
    }

    fn of(reader: Reader, len: Option<u64>) -> Self {
        Self {
            chunks: Some(Box::pin(reader.into_stream())),
            left: len,
        }
    }
}

impl http_body::Body for FileBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        let Some(chunks) = &mut self.chunks else {
            return Poll::Ready(None);
        };
        let chunk = std::task::ready!(chunks.as_mut().poll_next(context));
        if let (Some(Ok(bytes)), Some(left)) = (&chunk, &mut self.left) {
            *left = left.saturating_sub(bytes.len() as u64);
        }
        Poll::Ready(chunk.map(|chunk| chunk.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.chunks.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        self.left
            .map_or_else(SizeHint::default, SizeHint::with_exact)
    }
}

/// Answer a request that came with a temporary link.
pub async fn serve_link(
    store: &Store,
    signer: &LinkSigner,
    token: &str,
    method: &Method,
    headers: &HeaderMap,
) -> Response<FileBody> {
    match signer.verify(token) {
        Ok(link) => serve_file(store, link.file, link.disposition, method, headers).await,
        Err(LinkError::Invalid) => bare(StatusCode::NOT_FOUND),
        Err(LinkError::Expired) => bare(StatusCode::GONE),
    }
}

/// Answer a request for a file the application has already allowed.
pub async fn serve_file(
    store: &Store,
    id: FileId,
    disposition: Disposition,
    method: &Method,
    headers: &HeaderMap,
) -> Response<FileBody> {
    if method != Method::GET && method != Method::HEAD {
        let mut response = bare(StatusCode::METHOD_NOT_ALLOWED);
        set(&mut response, ALLOW, "GET, HEAD");
        return response;
    }
    let mut response = match answer(store, id, disposition, headers).await {
        Ok(response) => response,
        Err(error) => refusal(id, &error),
    };
    if method == Method::HEAD {
        *response.body_mut() = FileBody::empty();
    }
    response
}

async fn answer(
    store: &Store,
    id: FileId,
    disposition: Disposition,
    headers: &HeaderMap,
) -> Result<Response<FileBody>, Error> {
    let mut reader = store.read(id, ..).await?;
    let size = reader.size().await?;
    // Only now the source of a new download has told the type and the version.
    let info = store.get(id).await?;
    let tag = size.and_then(|size| tag(&info, size));
    let header = |name| headers.get(name).and_then(|value| value.to_str().ok());

    if let (Some(tag), Some(known)) = (&tag, header(IF_NONE_MATCH))
        && known.split(',').any(|known| known.trim() == tag)
    {
        let mut response = bare(StatusCode::NOT_MODIFIED);
        set(&mut response, ETAG, tag);
        return Ok(response);
    }
    // A client that continues another version gets the whole file instead of a wrong piece.
    let same_version = header(IF_RANGE).is_none_or(|known| Some(known) == tag.as_deref());
    let asked = header(RANGE).filter(|_| same_version).and_then(parse);

    let mut response = match size {
        Some(size) => sized(reader, asked, size)?,
        None => growing(reader, asked).await?,
    };
    describe(&mut response, &info, disposition);
    if let Some(tag) = tag {
        set(&mut response, ETAG, &tag);
    }
    Ok(response)
}

fn sized(mut reader: Reader, asked: Option<Asked>, size: u64) -> Result<Response<FileBody>, Error> {
    let range = match asked.map(|asked| asked.within(size)) {
        // An empty file has no range to give, and players ask for one all the same.
        None => None,
        Some(Err(Unsatisfiable)) if size == 0 => None,
        Some(Ok(range)) => Some(range),
        Some(Err(Unsatisfiable)) => return Ok(past_end(Some(size))),
    };
    let whole = ByteRange::new(0, size);
    let sent = range.unwrap_or(whole);
    reader.narrow(sent);
    reader.check()?;
    let mut response = Response::new(FileBody::of(reader, Some(sent.len())));
    set(&mut response, CONTENT_LENGTH, &sent.len().to_string());
    if range.is_some() {
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
        let place = format!("bytes {}-{}/{size}", sent.start, sent.end - 1);
        set(&mut response, CONTENT_RANGE, &place);
    }
    Ok(response)
}

/// A recording, or a download whose source does not tell the size. From the start it is sent as
/// it grows; from the middle, a range must have an end, so it is the part that is there by now,
/// and the player asks for the next one.
async fn growing(mut reader: Reader, asked: Option<Asked>) -> Result<Response<FileBody>, Error> {
    let (start, end) = match asked {
        None | Some(Asked::Last(_) | Asked::From(0, None)) => {
            return Ok(Response::new(FileBody::of(reader, None)));
        }
        Some(Asked::From(start, end)) => (start, end),
    };
    reader.narrow(ByteRange::new(start, u64::MAX));
    let ready = reader.ready().await?;
    if ready == 0 {
        return Ok(past_end(None));
    }
    let there = start + ready;
    let end = end.map_or(there, |end| end.saturating_add(1).min(there));
    let sent = ByteRange::new(start, end);
    reader.narrow(sent);
    let mut response = Response::new(FileBody::of(reader, Some(sent.len())));
    *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    set(&mut response, CONTENT_LENGTH, &sent.len().to_string());
    let place = format!("bytes {}-{}/*", sent.start, sent.end - 1);
    set(&mut response, CONTENT_RANGE, &place);
    Ok(response)
}

fn describe(response: &mut Response<FileBody>, info: &FileInfo, disposition: Disposition) {
    let mime = info.attrs.mime.as_deref().filter(|mime| is_one_type(mime));
    let mime = mime.unwrap_or("application/octet-stream");
    let inline = disposition == Disposition::Inline && is_safe_inline(mime);
    let kind = if inline { "inline" } else { "attachment" };
    let shown_as = match &info.attrs.name {
        Some(name) => format!("{kind}; filename*=UTF-8''{}", escape(name)),
        None => kind.to_owned(),
    };
    set(response, CONTENT_TYPE, mime);
    set(response, CONTENT_DISPOSITION, &shown_as);
    set(response, X_CONTENT_TYPE_OPTIONS, "nosniff");
    set(response, ACCEPT_RANGES, "bytes");
    set(response, CACHE_CONTROL, "private");
}

/// Whether it is a single well-formed type. A browser takes the last one of a list, so a list could
/// pass for a picture here and be shown as a page there.
fn is_one_type(mime: &str) -> bool {
    let is_token = |text: &str| {
        !text.is_empty()
            && text
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+-._".contains(&b))
    };
    let essence = mime.split(';').next().unwrap_or_default().trim();
    let is_type = essence
        .split_once('/')
        .is_some_and(|(a, b)| is_token(a) && is_token(b));
    is_type && !mime.contains(',')
}

/// Files come from anywhere, and a page or an SVG shown from the address of the application could
/// run scripts with its rights.
fn is_safe_inline(mime: &str) -> bool {
    let mime = mime.to_ascii_lowercase();
    let full = mime.split(';').next().unwrap_or_default().trim();
    let kind = full.split('/').next().unwrap_or_default();
    match kind {
        "audio" | "video" => true,
        "image" => !full.contains("svg"),
        _ => matches!(full, "application/pdf" | "text/plain"),
    }
}

/// Percent-encode for `filename*`.
fn escape(name: &str) -> String {
    let mut out = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Names the exact bytes; `None` when nothing says that they stay the same.
fn tag(info: &FileInfo, size: u64) -> Option<String> {
    let version = match (&info.version, &info.origin) {
        (Some(version), _) => version.as_str(),
        // An external file can be rewritten behind the back of the store.
        (None, None) if is_final(info) => "",
        _ => return None,
    };
    let mut hash = Sha256::new();
    hash.update(info.id.0.as_bytes());
    hash.update(size.to_be_bytes());
    hash.update(version);
    let hash = BASE64_URL_SAFE_NO_PAD.encode(&hash.finalize()[..16]);
    Some(format!("\"{hash}\""))
}

fn is_final(info: &FileInfo) -> bool {
    info.state == FileState::Complete && info.ownership == Ownership::Managed
}

fn refusal(id: FileId, error: &Error) -> Response<FileBody> {
    bare(match error {
        Error::NotFound | Error::Removed | Error::Missing => StatusCode::NOT_FOUND,
        Error::Download(_) | Error::SourceChanged => StatusCode::BAD_GATEWAY,
        Error::Incomplete(_) | Error::Closed => StatusCode::SERVICE_UNAVAILABLE,
        error => {
            tracing::error!(%id, %error, "cannot serve a file");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    })
}

fn past_end(size: Option<u64>) -> Response<FileBody> {
    let mut response = bare(StatusCode::RANGE_NOT_SATISFIABLE);
    if let Some(size) = size {
        set(&mut response, CONTENT_RANGE, &format!("bytes */{size}"));
    }
    response
}

fn bare(status: StatusCode) -> Response<FileBody> {
    let mut response = Response::new(FileBody::empty());
    *response.status_mut() = status;
    response
}

/// Set a header; a value the source made up that HTTP cannot carry is left out.
fn set(response: &mut Response<FileBody>, name: HeaderName, value: &str) {
    match HeaderValue::from_str(value) {
        Ok(value) => {
            response.headers_mut().insert(name, value);
        }
        Err(error) => tracing::warn!(%name, %error, "header left out"),
    }
}
