//! A phone on a bad network: long outages and a slow connection.

use crate::link_support::{TestServer, attrs, phone};
use crate::support::{MB, content, open, put, read_all, wait_until};
use bytes::Bytes;
use media_manager::link::{CreateUpload, FileView, upload};
use media_manager::{ByteRange, CopyKind, FileState, Origin};
use std::net::SocketAddr;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Stands between a phone and the server. Stopped on drop.
struct Network {
    addr: SocketAddr,
    /// While it is false, every connection breaks.
    works: watch::Sender<bool>,
    _task: JoinSet<()>,
}

impl Network {
    async fn before(server: SocketAddr, bytes_per_second: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let works = watch::Sender::new(true);
        let seen = works.subscribe();
        let mut task = JoinSet::new();
        task.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let (phone, _) = listener.accept().await.unwrap();
                let mut works = seen.clone();
                if !*works.borrow() {
                    continue;
                }
                connections.spawn(async move {
                    let (from_phone, to_phone) = phone.into_split();
                    let server = TcpStream::connect(server).await.unwrap();
                    let (from_server, to_server) = server.into_split();
                    tokio::select! {
                        () = pass(from_phone, to_server, bytes_per_second) => {}
                        () = pass(from_server, to_phone, bytes_per_second) => {}
                        _ = works.wait_for(|works| !works) => {}
                    }
                });
            }
        });
        Self {
            addr,
            works,
            _task: task,
        }
    }
}

/// Until either side closes.
async fn pass(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, bytes_per_second: usize) {
    let mut buffer = vec![0; 16 * 1024];
    while let Ok(len @ 1..) = from.read(&mut buffer).await {
        if to.write_all(&buffer[..len]).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_secs_f64(
            len as f64 / bytes_per_second as f64,
        ))
        .await;
    }
}

#[tokio::test]
async fn a_download_and_an_upload_wait_out_a_long_outage() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let network = Network::before(server.addr(), usize::MAX).await;
    let client = server.connect_by(network.addr, "ann", Duration::from_millis(500));
    let bytes = content(MB);
    let book = put(&store, attrs("book"), CopyKind::Sole, &bytes).await;
    let new = CreateUpload {
        attrs: attrs("photo"),
        size: bytes.len() as u64,
    };
    let photo = client.call(new).await.unwrap().id;
    let phone = phone(&dir.path().join("phone"), &client).await;

    network.works.send_replace(false);
    let origin = Origin::new("server", book.id.to_string());
    let attrs = FileView::from(book).for_cache("server").1;
    let copy = phone.fetch(origin, attrs).await.unwrap().id;
    let read = |range: ByteRange| {
        let piece = &bytes[range.start as usize..range.end as usize];
        async { Ok(Bytes::copy_from_slice(piece)) }
    };
    // Longer than all the tries of either would take without waiting for the connection.
    let outage = async {
        tokio::time::sleep(Duration::from_secs(9)).await;
        assert_eq!(phone.get(copy).await.unwrap().state, FileState::Partial);
        network.works.send_replace(true);
    };
    let (sent, ()) = tokio::join!(upload(&client, photo, read), outage);
    assert_eq!(sent.unwrap().state, FileState::Complete);
    wait_until(&phone, copy, |i| i.state == FileState::Complete).await;
    for reader in [store.read(photo, ..).await, phone.read(copy, ..).await] {
        assert!(read_all(reader.unwrap()).await.unwrap() == bytes);
    }
}

#[tokio::test]
async fn an_upload_takes_smaller_pieces_when_the_connection_is_slow() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    // The first piece alone, 256 KiB, takes longer than a request may.
    let network = Network::before(server.addr(), 400_000).await;
    let client = server.connect_by(network.addr, "ann", Duration::from_millis(300));
    let bytes = content(MB);
    let new = CreateUpload {
        attrs: attrs("photo"),
        size: bytes.len() as u64,
    };
    let photo = client.call(new).await.unwrap().id;
    let mut pieces = Vec::new();
    let read = |range: ByteRange| {
        pieces.push(range.len());
        let piece = &bytes[range.start as usize..range.end as usize];
        async { Ok(Bytes::copy_from_slice(piece)) }
    };
    let sent = upload(&client, photo, read).await.unwrap();
    assert_eq!(sent.state, FileState::Complete);
    assert!(pieces.iter().any(|&len| len < pieces[0]), "{pieces:?}");
    let reader = store.read(photo, ..).await.unwrap();
    assert!(read_all(reader).await.unwrap() == bytes);
}
