//! Sends a file to the server piece by piece and goes on after a broken connection.

use super::wire::{FileError, FileView, GetFile, MediaService, MissingParts, WritePart};
use crate::ranges::ByteRange;
use crate::types::{FileId, FileState};
use bytes::Bytes;
use pv_link::TransportError;
use pv_link::runtime::{Duration, Instant, sleep};
use pv_protocol_core::{CallError, CoreError, Includes, Protocol, ProtocolClient};

const FIRST_PIECE: u64 = 256 * 1024;
const LEAST_PIECE: u64 = 16 * 1024;
/// Half of the size of a message that a connection takes by default.
const MOST_PIECE: u64 = 2 * 1024 * 1024;
/// A piece that goes faster than this can be larger; a slow one must not outlast the request.
const QUICK: Duration = Duration::from_secs(1);
/// Failures in a row, without a piece getting through, before the upload gives up.
const ATTEMPTS: u32 = 6;
const PAUSE: Duration = Duration::from_millis(250);

#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    #[error("cannot read the file to send: {0}")]
    Read(#[from] std::io::Error),
    #[error(transparent)]
    Call(#[from] CallError<FileError>),
}

/// Send what the server lacks of the file made with [`super::CreateUpload`]. `read` gives the bytes
/// of a range.
///
/// While the device is offline it waits, for as long as it takes: drop it to give up. Dropped or
/// failed, it can be called again, also after a restart of the application: only the missing parts
/// are sent.
pub async fn upload<P, F, R>(
    client: &ProtocolClient<P>,
    id: FileId,
    mut read: F,
) -> Result<FileView, UploadError>
where
    P: Protocol + Includes<MediaService>,
    F: FnMut(ByteRange) -> R,
    R: Future<Output = std::io::Result<Bytes>>,
{
    let mut piece = FIRST_PIECE;
    let mut failures = 0;
    loop {
        let error = match send_missing(client, id, &mut read, &mut piece, &mut failures).await {
            Err(UploadError::Call(error)) if is_passing(&error) => error,
            end => return end,
        };
        failures += 1;
        if failures >= ATTEMPTS {
            return Err(error.into());
        }
        tracing::debug!(%id, %error, failures, "upload will be tried again");
        if is_too_much(&error) {
            piece = (piece / 4).max(LEAST_PIECE);
        }
        sleep(PAUSE * failures).await;
        online(client).await?;
    }
}

async fn send_missing<P, F, R>(
    client: &ProtocolClient<P>,
    id: FileId,
    read: &mut F,
    piece: &mut u64,
    failures: &mut u32,
) -> Result<FileView, UploadError>
where
    P: Protocol + Includes<MediaService>,
    F: FnMut(ByteRange) -> R,
    R: Future<Output = std::io::Result<Bytes>>,
{
    let mut last = None;
    for gap in client.call(MissingParts { id }).await? {
        let mut offset = gap.start;
        while offset < gap.end {
            let range = ByteRange::new(offset, gap.end.min(offset + *piece));
            let data = read(range).await?;
            if data.len() as u64 != range.len() {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            let began = Instant::now();
            last = Some(client.call(WritePart { id, offset, data }).await?);
            *failures = 0;
            if began.elapsed() < QUICK {
                *piece = (*piece * 2).min(MOST_PIECE);
            }
            offset = range.end;
        }
    }
    let view = match last {
        Some(view) => view,
        None => client.call(GetFile { id }).await?,
    };
    if view.state != FileState::Complete {
        return Err(CallError::Domain(FileError::Busy).into());
    }
    Ok(view)
}

/// Wait for a connection; fails when the server refuses this device.
async fn online<P: Protocol>(client: &ProtocolClient<P>) -> Result<(), TransportError> {
    let mut state = client.transport().state();
    let state = state
        .wait_for(|state| state.is_online() || state.is_terminal())
        .await
        .map_err(|_| TransportError::Shutdown)?;
    if state.is_online() {
        return Ok(());
    }
    Err(TransportError::ConnectionFailed(format!("{:?}", *state)))
}

/// Whether the same call can succeed later.
fn is_passing(error: &CallError<FileError>) -> bool {
    match error {
        CallError::Transport(
            TransportError::ConnectionLost
            | TransportError::ConnectionFailed(_)
            | TransportError::Offline
            | TransportError::Cancelled
            | TransportError::Protocol(_),
        )
        // The writer of the broken connection has not let the file go yet.
        | CallError::Domain(FileError::Busy)
        // The server is being restarted.
        | CallError::Core(CoreError::Unavailable) => true,
        error => is_too_much(error),
    }
}

fn is_too_much(error: &CallError<FileError>) -> bool {
    matches!(
        error,
        CallError::Core(CoreError::Timeout)
            | CallError::Transport(
                TransportError::RequestTimeout | TransportError::MessageTooLarge { .. }
            )
    )
}

impl From<TransportError> for UploadError {
    fn from(error: TransportError) -> Self {
        Self::Call(error.into())
    }
}

/// [`upload`] from a file on the disk.
#[cfg(feature = "store")]
pub async fn upload_file<P>(
    client: &ProtocolClient<P>,
    id: FileId,
    path: impl AsRef<std::path::Path>,
) -> Result<FileView, UploadError>
where
    P: Protocol + Includes<MediaService>,
{
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    let file = tokio::fs::File::open(path).await?;
    let file = std::sync::Arc::new(tokio::sync::Mutex::new(file));
    let read = |range: ByteRange| {
        let file = std::sync::Arc::clone(&file);
        async move {
            let mut file = file.lock().await;
            // A piece has at most `MOST_PIECE` bytes.
            let mut data = vec![0; range.len() as usize];
            file.seek(std::io::SeekFrom::Start(range.start)).await?;
            file.read_exact(&mut data).await?;
            Ok(Bytes::from(data))
        }
    };
    upload(client, id, read).await
}
