//! Files over the protocol: a phone that caches, uploads, rights.

use crate::link_support::{App, LONGEST_LINK, SECRET, TestServer, asking_phone, attrs, phone};
use crate::support::{
    Fake, MB, content, open, open_with, origin, put, read_all, read_some, wait_until,
};
use bytes::Bytes;
use media_manager::http::LinkSigner;
use media_manager::link::{
    CreateLink, CreateUpload, DownloadFile, FetchFile, FileError, FileView, GetFile, MissingParts,
    Part, PlayFile, RemoveFile, StatFile, UploadError, WritePart, upload, upload_file,
};
use media_manager::{
    ByteRange, CopyKind, Disposition, Error, FileAttrs, FileId, FileState, Origin, Store,
};
use pv_protocol_core::{CallError, CoreError, ProtocolClient};
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;

type Client = Arc<ProtocolClient<App>>;

/// A server that downloads one file for the user `ann`.
async fn book(source: &Fake) -> (TempDir, Store, TestServer, Client, FileView) {
    let dir = TempDir::new().unwrap();
    let store = open_with(&dir, source).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let origin = origin();
    let attrs = attrs("book");
    let view = client.call(FetchFile { origin, attrs }).await.unwrap();
    (dir, store, server, client, view)
}

async fn cache(phone: &Store, view: &FileView) -> FileId {
    let (origin, attrs) = view.for_cache("server");
    phone.fetch(origin, attrs).await.unwrap().id
}

#[tokio::test]
async fn a_phone_reads_what_the_server_is_still_downloading() {
    let bytes = content(4 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(MB);
    let (dir, _store, _server, client, view) = book(&source).await;
    assert_eq!(view.attrs.owner.as_deref(), Some("ann"));
    assert_eq!(view.attrs.meta, attrs("book").meta);

    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    let begin = phone.read(id, ..).await.unwrap();
    let begin = tokio::time::timeout(Duration::from_secs(5), read_some(begin, MB / 2)).await;
    let begin = begin
        .expect("the bytes the server has did not come")
        .unwrap();
    assert_eq!(begin, bytes[..begin.len()]);

    // A seek goes through both stores to the source.
    let far = 3 * MB;
    let seek = phone.read(id, far as u64..).await.unwrap();
    let seek = tokio::time::timeout(Duration::from_secs(5), read_some(seek, 1000)).await;
    let seek = seek.expect("the seek did not reach the source").unwrap();
    assert_eq!(seek, bytes[far..far + seek.len()]);
    assert!(phone.get(id).await.unwrap().loaded < 3 * MB as u64);

    source.allow(usize::MAX);
    let info = wait_until(&phone, id, |i| i.state == FileState::Complete).await;
    assert_eq!(info.attrs.mime.as_deref(), Some("audio/mpeg"));
    assert_eq!(info.attrs.meta, attrs("book").meta);
    assert!(read_all(phone.read(id, ..).await.unwrap()).await.unwrap() == bytes);
}

#[tokio::test]
async fn a_cached_file_survives_broken_connections_and_plays_offline() {
    let bytes = content(5 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(0);
    let (dir, _store, server, client, view) = book(&source).await;
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    for part in 1..5 {
        source.allow(part * MB);
        wait_until(&phone, id, |i| i.loaded == (part * MB) as u64).await;
        assert_eq!(server.disconnect(), 1);
    }
    source.allow(usize::MAX);
    wait_until(&phone, id, |i| i.state == FileState::Complete).await;
    drop(server);
    assert!(read_all(phone.read(id, ..).await.unwrap()).await.unwrap() == bytes);
}

#[tokio::test]
async fn a_phone_drops_its_copy_of_changed_content() {
    let old = content(2 * MB);
    let source = Fake::new(old);
    source.allow(MB);
    let (dir, store, _server, client, view) = book(&source).await;
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    wait_until(&phone, id, |i| i.loaded == MB as u64).await;

    let new: Vec<u8> = content(3 * MB).into_iter().rev().collect();
    store.pause(view.id).await.unwrap();
    source.change(new.clone(), "2");
    source.allow(usize::MAX);
    store.resume(view.id).await.unwrap();
    wait_until(&store, view.id, |i| i.state == FileState::Complete).await;
    let done = |i: &media_manager::FileInfo| {
        i.state == FileState::Complete || i.state == FileState::Failed
    };
    phone.resume(id).await.unwrap();
    let info = wait_until(&phone, id, done).await;
    assert_eq!(info.state, FileState::Complete, "{:?}", info.last_error);
    assert!(read_all(phone.read(id, ..).await.unwrap()).await.unwrap() == new);
}

#[tokio::test]
async fn a_phone_follows_a_recording_on_the_server() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let mut writer = store.record(attrs("camera"), CopyKind::Sole).await.unwrap();
    writer.write(b"first ").await.unwrap();
    let view = FileView::from(store.get(writer.id()).await.unwrap());
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    let mut reader = phone.read(id, ..).await.unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), &b"first "[..]);
    writer.write(b"second").await.unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap(), &b"second"[..]);
    writer.finish().await.unwrap();
    assert_eq!(reader.next().await.unwrap(), None);
    wait_until(&phone, id, |i| i.state == FileState::Complete).await;
}

#[tokio::test]
async fn a_phone_never_asks_twice_for_a_piece_of_a_live_recording() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let mut writer = store.record(attrs("camera"), CopyKind::Sole).await.unwrap();
    writer.write(b"first ").await.unwrap();
    let view = FileView::from(store.get(writer.id()).await.unwrap());
    let starts = Arc::default();
    let at = dir.path().join("phone");
    let phone = asking_phone(&at, &client, &starts).await;
    let id = cache(&phone, &view).await;
    wait_until(&phone, id, |i| i.loaded == 6).await;

    assert_eq!(server.disconnect(), 1);
    writer.write(b"second ").await.unwrap();
    wait_until(&phone, id, |i| i.loaded == 13).await;
    assert_eq!(*starts.lock().unwrap(), [0, 6]);

    // The application on the phone is closed and opened again.
    phone.close().await;
    writer.write(b"third").await.unwrap();
    let phone = asking_phone(&at, &client, &starts).await;
    phone.resume(id).await.unwrap();
    wait_until(&phone, id, |i| i.loaded == 18).await;
    // Nothing is left to ask for once it ends at the very byte the phone has.
    assert_eq!(server.disconnect(), 1);
    writer.finish().await.unwrap();
    wait_until(&phone, id, |i| i.state == FileState::Complete).await;
    let bytes = read_all(phone.read(id, ..).await.unwrap()).await.unwrap();
    assert_eq!(bytes, b"first second third");
    let starts = starts.lock().unwrap();
    assert_eq!(starts[..3], [0, 6, 13]);
    assert!(starts[3..].iter().all(|&start| start == 18), "{starts:?}");
}

#[tokio::test]
async fn a_recording_that_ends_while_the_phone_is_away_keeps_the_copy() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let mut writer = store.record(attrs("camera"), CopyKind::Sole).await.unwrap();
    writer.write(b"first ").await.unwrap();
    let view = FileView::from(store.get(writer.id()).await.unwrap());
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    wait_until(&phone, id, |i| i.loaded == 6).await;
    let reader = phone.read(id, ..).await.unwrap();
    phone.pause(id).await.unwrap();
    writer.write(b"second").await.unwrap();
    writer.finish().await.unwrap();
    phone.resume(id).await.unwrap();
    // The reader was opened before the end: a copy thrown away would break it.
    assert_eq!(read_all(reader).await.unwrap(), b"first second");
}

#[tokio::test]
async fn a_phone_waits_for_an_upload_that_has_not_ended() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let request = CreateUpload {
        attrs: attrs("photo"),
        size: 6,
    };
    let view = client.call(request).await.unwrap();
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    let write = |offset, data| WritePart {
        id: view.id,
        offset,
        data: Bytes::from_static(data),
    };
    client.call(write(0, b"abc")).await.unwrap();
    // Longer than all the tries of a download that fails.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(phone.get(id).await.unwrap().state, FileState::Partial);
    // What is there stays, and only the rest of the piece is taken.
    client.call(write(2, b"xdef")).await.unwrap();
    wait_until(&phone, id, |i| i.state == FileState::Complete).await;
    let bytes = read_all(phone.read(id, ..).await.unwrap()).await.unwrap();
    assert_eq!(bytes, b"abcdef");
}

#[tokio::test]
async fn an_upload_cut_off_before_its_end_is_completed_when_asked_again() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let request = CreateUpload {
        attrs: attrs("photo"),
        size: 3,
    };
    let id = client.call(request).await.unwrap().id;
    let mut writer = store.resume_writing(id).await.unwrap();
    writer.write(b"abc").await.unwrap();
    writer.close().await.unwrap();
    assert_eq!(store.get(id).await.unwrap().state, FileState::Partial);
    let done = upload(&client, id, |_| async { panic!("nothing is missing") });
    assert_eq!(done.await.unwrap().state, FileState::Complete);
}

#[tokio::test]
async fn an_upload_goes_on_after_broken_connections() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let bytes = content(6 * MB);
    let size = bytes.len() as u64;
    let attrs = attrs("photo");
    let view = client.call(CreateUpload { attrs, size }).await.unwrap();
    assert!(view.sole_copy);

    let (sent, reads) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let read = |range: ByteRange| {
        let piece = &bytes[range.start as usize..range.end as usize];
        sent.fetch_add(piece.len(), Ordering::Relaxed);
        if reads.fetch_add(1, Ordering::Relaxed) % 2 == 1 {
            server.disconnect();
        }
        async { Ok(Bytes::copy_from_slice(piece)) }
    };
    let done = upload(&client, view.id, read).await.unwrap();
    assert_eq!(done.state, FileState::Complete);
    let sent = sent.into_inner();
    assert!(sent < 2 * bytes.len(), "{sent} bytes were sent");
    assert!(
        read_all(store.read(view.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );

    // Asked again, it has nothing to send.
    let again = upload(&client, view.id, |_| async { panic!("nothing is missing") });
    let again = again.await.unwrap();
    assert_eq!(again.state, FileState::Complete);
}

#[tokio::test]
async fn an_upload_whose_file_became_shorter_fails_instead_of_sending_other_bytes() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let (attrs, size) = (attrs("photo"), 6);
    let id = client.call(CreateUpload { attrs, size }).await.unwrap().id;
    let short = upload(&client, id, |_| async { Ok(Bytes::from_static(b"abc")) }).await;
    assert!(matches!(short, Err(UploadError::Read(e)) if e.kind() == ErrorKind::UnexpectedEof));
    assert_eq!(store.get(id).await.unwrap().loaded, 0);
}

#[tokio::test]
async fn an_upload_left_by_one_program_is_finished_by_the_next() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let bytes = content(3 * MB);
    let path = dir.path().join("photo");
    std::fs::write(&path, &bytes).unwrap();
    let size = bytes.len() as u64;
    let request = CreateUpload {
        attrs: attrs("photo"),
        size,
    };
    let id = client.call(request).await.unwrap().id;
    let middle = WritePart {
        id,
        offset: MB as u64,
        data: Bytes::copy_from_slice(&bytes[MB..2 * MB]),
    };
    let view = client.call(middle).await.unwrap();
    assert_eq!((view.loaded, view.state), (MB as u64, FileState::Partial));
    drop(client);

    let client = server.connect("ann");
    let missing = client.call(MissingParts { id }).await.unwrap();
    let mb = MB as u64;
    assert_eq!(
        missing,
        [ByteRange::new(0, mb), ByteRange::new(2 * mb, 3 * mb)]
    );
    let beyond = WritePart {
        id,
        offset: size,
        data: Bytes::from_static(b"x"),
    };
    let refused = client.call(beyond).await;
    assert_eq!(
        refused.unwrap_err(),
        CallError::Domain(FileError::PastEnd(size))
    );
    let done = upload_file(&client, id, &path).await.unwrap();
    assert_eq!(done.state, FileState::Complete);
    assert!(read_all(store.read(id, ..).await.unwrap()).await.unwrap() == bytes);

    let empty = CreateUpload {
        attrs: attrs("empty"),
        size: 0,
    };
    assert_eq!(client.call(empty).await.unwrap().state, FileState::Complete);
}

#[tokio::test]
async fn a_client_does_only_what_the_application_allows() {
    let (_dir, store, server, ann, public) = book(&Fake::new(content(MB))).await;
    let id = public.id;
    let bob = server.connect("bob");
    let hidden = CreateUpload {
        attrs: FileAttrs::default(),
        size: 5,
    };
    let hidden = ann.call(hidden).await.unwrap().id;

    let not_found = CallError::Core(CoreError::NotFound);
    let denied = CallError::Core(CoreError::AccessDenied);
    let data = Bytes::from_static(b"x");
    let write = WritePart {
        id: hidden,
        offset: 0,
        data,
    };
    assert_eq!(
        bob.call(GetFile { id: hidden }).await.unwrap_err(),
        not_found
    );
    assert_eq!(
        bob.call(RemoveFile { id: hidden }).await.unwrap_err(),
        not_found
    );
    assert_eq!(bob.call(write).await.unwrap_err(), not_found);
    let part = |id| Part {
        id,
        start: 0,
        end: Some(1),
        version: None,
    };
    let mut stream = bob.call_stream(PlayFile(part(hidden))).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap_err(), not_found);
    let mut stream = bob.call_stream(DownloadFile(part(hidden))).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap_err(), not_found);
    let refused = bob.call(StatFile { id: hidden }).await;
    assert_eq!(refused.unwrap_err(), not_found);
    let refused = bob.call(MissingParts { id: hidden }).await;
    assert_eq!(refused.unwrap_err(), not_found);

    let origin = Origin::new("fake", "secret");
    let fetch = FetchFile {
        origin,
        attrs: FileAttrs::default(),
    };
    let secret = ann.call(fetch.clone()).await.unwrap().id;
    wait_until(&store, secret, |i| i.state == FileState::Complete).await;
    assert_eq!(bob.call(fetch).await.unwrap_err(), denied);
    let wordy = FileAttrs {
        meta: "x".repeat(20_000).into(),
        ..Default::default()
    };
    let refused = ann
        .call(CreateUpload {
            attrs: wordy,
            size: 5,
        })
        .await;
    let is_invalid = |e: &_| matches!(e, CallError::Core(CoreError::Validation { .. }));
    assert!(refused.is_err_and(|e| is_invalid(&e)));

    assert_eq!(bob.call(GetFile { id }).await.unwrap().id, id);
    let mut stream = bob.call_stream(PlayFile(part(id))).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().len(), 1);
    assert_eq!(stream.next().await, None);
    assert_eq!(bob.call(RemoveFile { id }).await.unwrap_err(), denied);
    let disposition = Disposition::Inline;
    let link = CreateLink {
        id,
        disposition,
        lifetime_secs: 9999,
    };
    assert_eq!(bob.call(link.clone()).await.unwrap_err(), denied);
    let mut child = FileAttrs {
        parent: Some(id),
        ..Default::default()
    };
    let request = CreateUpload {
        attrs: child.clone(),
        size: 5,
    };
    assert_eq!(bob.call(request).await.unwrap_err(), denied);
    child.parent = None;
    let huge = CreateUpload {
        attrs: child,
        size: u64::MAX,
    };
    assert_eq!(bob.call(huge).await.unwrap_err(), denied);

    let token = ann.call(link).await.unwrap();
    let link = LinkSigner::new(&SECRET).verify(&token).unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    assert_eq!(link.file, id);
    let longest = (now + LONGEST_LINK).as_secs();
    assert!((longest - 5..=longest).contains(&link.expires_at));

    // What the server downloads by itself nobody may write.
    let parts = ann.call(MissingParts { id }).await;
    assert_eq!(parts, Err(CallError::Domain(FileError::NotWritable)));
    let content = ann.call(StatFile { id }).await.unwrap();
    assert_eq!(content.version.as_deref(), Some("1"));

    store.set_locked(id, true).await.unwrap();
    let locked = ann.call(RemoveFile { id }).await.unwrap_err();
    assert_eq!(locked, CallError::Domain(FileError::Locked));
    store.set_locked(id, false).await.unwrap();
    ann.call(RemoveFile { id }).await.unwrap();
    assert!(matches!(store.get(id).await, Err(Error::NotFound)));
}

#[tokio::test]
async fn failures_the_client_can_do_nothing_about_are_told_at_once() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let unknown = Origin::new("nowhere", "x");
    let request = FetchFile {
        origin: unknown,
        attrs: FileAttrs::default(),
    };
    let refused = client.call(request).await.unwrap_err();
    assert_eq!(
        refused,
        CallError::Domain(FileError::UnknownSource("nowhere".into()))
    );

    let written = put(&store, attrs("book"), CopyKind::Sole, b"book").await;
    let view = FileView::from(written);
    store.remove(view.id).await.unwrap();
    let phone = phone(&dir.path().join("phone"), &client).await;
    let id = cache(&phone, &view).await;
    let failed = wait_until(&phone, id, |i| i.state == FileState::Failed).await;
    assert_eq!(failed.last_error.as_deref(), Some("not found"));
    let began = Instant::now();
    let gone = upload(&client, view.id, |_| async { Ok(Bytes::new()) }).await;
    assert!(began.elapsed() < Duration::from_secs(1));
    let not_found = CallError::Core(CoreError::NotFound);
    assert!(matches!(gone, Err(UploadError::Call(error)) if error == not_found));
}

#[tokio::test]
async fn a_piece_sent_again_after_the_last_one_is_accepted() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("ann");
    let (attrs, size) = (attrs("photo"), 5);
    let new = client.call(CreateUpload { attrs, size }).await.unwrap();
    // The answer to the first may be lost, and what is there already is not written again.
    for data in [&b"photo"[..], b"other"] {
        let piece = WritePart {
            id: new.id,
            offset: 0,
            data: Bytes::from_static(data),
        };
        let view = client.call(piece).await.unwrap();
        assert_eq!(view.state, FileState::Complete);
    }
    let reader = store.read(new.id, ..).await.unwrap();
    assert_eq!(read_all(reader).await.unwrap(), b"photo");
}
