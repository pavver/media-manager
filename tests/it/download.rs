//! Downloads: reading while loading, seeking, failures and changes of the source.

use crate::support::*;
use media_manager::source::{Headers, SourceError};
use media_manager::{Category, Error, Event, FileAttrs, FileState, ListQuery};
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test]
async fn a_download_can_be_read_while_it_loads() {
    let dir = TempDir::new().unwrap();
    let bytes = content(3 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let mut reader = store.read(info.id, ..).await.unwrap();
    assert_eq!(reader.size().await.unwrap(), Some(3 * MB as u64));
    let mut got = Vec::new();
    while got.len() < MB {
        got.extend_from_slice(&reader.next().await.unwrap().unwrap());
    }
    let blocked = tokio::time::timeout(Duration::from_millis(50), reader.next()).await;
    assert!(
        blocked.is_err(),
        "the source has sent only the first megabyte"
    );
    assert_eq!(store.get(info.id).await.unwrap().state, FileState::Partial);
    source.allow(usize::MAX);
    got.extend(read_all(reader).await.unwrap());
    assert!(got == bytes);
    let info = wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert_eq!(info.attrs.category, Category::Audio);
    assert_eq!(info.attrs.mime.as_deref(), Some("audio/mpeg"));
    assert_eq!(source.opened().len(), 1);
}

#[tokio::test]
async fn a_seek_is_served_before_the_rest() {
    let dir = TempDir::new().unwrap();
    let bytes = content(20 * MB);
    let source = Fake::new(bytes.clone());
    // Every stream hangs after two megabytes, so the end can come only by a jump.
    source.allow(2 * MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded >= MB as u64 / 2).await;
    let at = 15 * MB;
    let reader = store.read(info.id, at as u64..).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), read_some(reader, MB)).await;
    let got = got
        .expect("the download did not jump to the reader")
        .unwrap();
    assert!(got[..] == bytes[at..at + got.len()]);
    assert!(store.get(info.id).await.unwrap().loaded < 5 * MB as u64);
    source.allow(usize::MAX);
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
}

#[tokio::test]
async fn many_readers_share_one_download() {
    let dir = TempDir::new().unwrap();
    let bytes = content(2 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(0);
    let store = open_with(&dir, &source).await;
    let first = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let second = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    assert_eq!(first.id, second.id);
    let mut readers = Vec::new();
    for _ in 0..8 {
        readers.push(tokio::spawn(read_all(
            store.read(first.id, ..).await.unwrap(),
        )));
    }
    source.allow(usize::MAX);
    for reader in readers {
        assert!(reader.await.unwrap().unwrap() == bytes);
    }
    assert_eq!(source.opened().len(), 1);
    assert_eq!(store.list(&ListQuery::default()).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_broken_connection_goes_on_where_it_stopped() {
    let dir = TempDir::new().unwrap();
    let bytes = content(2 * MB);
    let refuse = Fault::Refuse(SourceError::Transient("busy".into()));
    let source = Fake::new(bytes.clone())
        .fault(Fault::CloseAfter(700_000))
        .fault(refuse.clone())
        .fault(Fault::CloseAfter(100_000))
        .fault(refuse);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
    let starts: Vec<u64> = source.opened().iter().map(|part| part.0).collect();
    assert_eq!(starts, [0, 700_000, 700_000, 800_000, 800_000]);
}

#[tokio::test]
async fn a_failed_download_tells_why_and_can_be_resumed() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let source = Fake::new(bytes.clone())
        .fault(Fault::CloseAfter(300_000))
        .fault(Fault::Refuse(SourceError::Permanent("no access".into())));
    let store = open_with(&dir, &source).await;
    let mut events = store.events();
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let failed = wait_until(&store, info.id, |i| i.state == FileState::Failed).await;
    assert_eq!(failed.last_error.as_deref(), Some("no access"));
    assert_eq!(failed.loaded, 300_000);
    let expected = Event::Failed {
        id: info.id,
        error: "no access".into(),
    };
    while events.recv().await.unwrap() != expected {}
    store.close().await;

    let store = open_with(&dir, &source).await;
    assert_eq!(store.get(info.id).await.unwrap().state, FileState::Failed);
    store.resume(info.id).await.unwrap();
    let info = wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert_eq!(info.last_error, None);
    assert_eq!(source.opened().last().unwrap().0, 300_000);
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
}

#[tokio::test]
async fn readers_of_a_failing_download_get_the_error() {
    let dir = TempDir::new().unwrap();
    let busy = || Fault::Refuse(SourceError::Transient("busy".into()));
    let source = Fake::new(content(MB))
        .fault(busy())
        .fault(busy())
        .fault(busy());
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let read = read_all(store.read(info.id, ..).await.unwrap()).await;
    assert!(matches!(read, Err(Error::Download(why)) if why == "busy"));
}

#[tokio::test]
async fn changed_content_is_never_mixed_with_the_old() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(3 * MB));
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == MB as u64).await;
    let reader = store.read(info.id, ..).await.unwrap();
    store.pause(info.id).await.unwrap();
    let new: Vec<u8> = content(2 * MB).iter().map(|b| !b).collect();
    source.change(new.clone(), "2");
    source.allow(usize::MAX);
    store.resume(info.id).await.unwrap();
    let info = wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert_eq!(
        (info.size, info.version.as_deref()),
        (Some(2 * MB as u64), Some("2"))
    );
    assert!(matches!(read_all(reader).await, Err(Error::SourceChanged)));
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == new
    );
}

#[tokio::test]
async fn a_source_without_ranges_or_size_is_read_from_the_start() {
    for size in [None, Some(2 * MB as u64)] {
        let dir = TempDir::new().unwrap();
        let bytes = content(2 * MB);
        let source = Fake::new(bytes.clone())
            .describe(|info| {
                info.ranges = false;
                info.size = size;
            })
            .fault(Fault::Refuse(SourceError::Transient("busy".into())));
        let store = open_with(&dir, &source).await;
        let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
        let end = store.read(info.id, 1_500_000..).await.unwrap();
        assert!(read_all(end).await.unwrap() == bytes[1_500_000..]);
        let info = wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
        assert_eq!(info.size, Some(2 * MB as u64));
        assert_eq!(source.opened(), [(0, None), (0, None)]);
    }
}

#[tokio::test]
async fn a_broken_stream_of_unknown_size_goes_on_where_it_stopped() {
    // Without a version nothing says that the bytes are still the same.
    for (version, ranges, again) in [
        (Some("1"), true, 700_000),
        (Some("1"), false, 0),
        (None, true, 0),
    ] {
        let dir = TempDir::new().unwrap();
        let bytes = content(2 * MB);
        let source = Fake::new(bytes.clone())
            .describe(|info| {
                info.size = None;
                info.ranges = ranges;
                info.version = version.map(str::to_owned);
            })
            .fault(Fault::BreakAfter(700_000));
        let store = open_with(&dir, &source).await;
        let id = store
            .fetch(origin(), FileAttrs::default())
            .await
            .unwrap()
            .id;
        wait_until(&store, id, |i| i.state == FileState::Complete).await;
        assert!(read_all(store.read(id, ..).await.unwrap()).await.unwrap() == bytes);
        assert_eq!(source.opened(), [(0, None), (again, None)]);
    }
}

#[tokio::test]
async fn an_empty_file_downloads() {
    let dir = TempDir::new().unwrap();
    let store = open_with(&dir, &Fake::new(Vec::new())).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
}

#[tokio::test]
async fn a_paused_download_keeps_its_bytes_over_a_restart() {
    let dir = TempDir::new().unwrap();
    let bytes = content(2 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == MB as u64).await;
    store.pause(info.id).await.unwrap();
    store.close().await;
    source.allow(usize::MAX);

    let store = open_with(&dir, &source).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let paused = store.get(info.id).await.unwrap();
    assert_eq!(
        (paused.state, paused.loaded),
        (FileState::Partial, MB as u64)
    );
    store.close().await;

    let resuming = builder(dir.path()).await.source("fake", source.clone());
    let store = resuming.auto_resume(true).build().await.unwrap();
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert_eq!(source.opened().last().unwrap().0, MB as u64);
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
}

#[tokio::test]
async fn a_deleted_download_goes_on_for_its_readers_and_for_nobody_else() {
    let dir = TempDir::new().unwrap();
    let bytes = content(9 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let reader = store.read(info.id, ..).await.unwrap();
    let early = store.read(info.id, ..).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == MB as u64).await;
    let mut events = store.events();
    store.remove(info.id).await.unwrap();
    assert!(matches!(store.get(info.id).await, Err(Error::NotFound)));
    assert!(matches!(
        store.read(info.id, ..).await,
        Err(Error::NotFound)
    ));
    drop(early);
    source.allow(usize::MAX);
    assert!(read_all(reader).await.unwrap() == bytes);
    let (id, rule) = (info.id, None);
    assert_eq!(events.recv().await.unwrap(), Event::Removed { id, rule });
    assert!(events.try_recv().is_err(), "nothing more is told of it");
    // The same origin starts from nothing, as a new file.
    let again = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    assert_ne!(again.id, info.id);
    wait_until(&store, again.id, |i| i.state == FileState::Complete).await;
    store.close().await;
    assert!(!info.path.exists());
}

#[tokio::test]
async fn a_deleted_download_stops_with_its_last_reader() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(3 * MB));
    source.allow(MB);
    // With one download at a time, the next begins only when the one before has stopped.
    let config = media_manager::DownloadConfig {
        parallel: 1,
        ..Default::default()
    };
    let builder = builder(dir.path()).await.source("fake", source.clone());
    let store = builder.downloads(config).build().await.unwrap();
    let fetch = async || {
        let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
        wait_until(&store, info.id, |i| i.loaded == MB as u64).await;
        info
    };
    let unread = fetch().await;
    store.remove(unread.id).await.unwrap();
    assert!(!unread.path.exists());
    let info = fetch().await;
    let reader = store.read(info.id, ..).await.unwrap();
    store.remove(info.id).await.unwrap();
    assert!(info.path.exists());
    drop(reader);
    let erased = async {
        while info.path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let erased = tokio::time::timeout(Duration::from_secs(5), erased).await;
    erased.expect("the file is still on the disk");
    fetch().await;
}

#[tokio::test]
async fn a_reader_does_not_wait_for_a_free_slot() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(MB));
    source.allow(MB / 2);
    let config = media_manager::DownloadConfig {
        parallel: 1,
        ..Default::default()
    };
    let builder = builder(dir.path()).await.source("fake", source.clone());
    let store = builder.downloads(config).build().await.unwrap();
    let attrs = |namespace: &str| FileAttrs {
        namespace: namespace.into(),
        ..Default::default()
    };
    let first = store.fetch(origin(), attrs("1")).await.unwrap();
    wait_until(&store, first.id, |i| i.loaded > 0).await;
    let second = store.fetch(origin(), attrs("2")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(store.get(second.id).await.unwrap().loaded, 0);
    let reader = store.read(second.id, ..).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), read_some(reader, 1000)).await;
    got.expect("the reader waited for the slot").unwrap();
}

#[tokio::test]
async fn a_seek_does_not_wait_for_a_slow_connection() {
    let dir = TempDir::new().unwrap();
    let bytes = content(20 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(200_000);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded > 150_000).await;
    // The first stream hangs now, far before a megabyte has come.
    let at = 15 * MB;
    let reader = store.read(info.id, at as u64..).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), read_some(reader, 1000)).await;
    let got = got
        .expect("the download did not leave the slow stream")
        .unwrap();
    assert!(got[..] == bytes[at..at + got.len()]);
}

#[tokio::test]
async fn two_readers_far_apart_both_get_ahead() {
    let dir = TempDir::new().unwrap();
    let bytes = content(20 * MB);
    let source = Fake::new(bytes.clone());
    let store = open_with(&dir, &source).await;
    source.allow(0);
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let near = tokio::spawn(read_some(store.read(info.id, ..).await.unwrap(), 4 * MB));
    let far = 12 * MB;
    let far_reader = store.read(info.id, far as u64..).await.unwrap();
    let far_read = tokio::spawn(read_some(far_reader, 4 * MB));
    source.allow(usize::MAX);
    assert!(near.await.unwrap().unwrap()[..4 * MB] == bytes[..4 * MB]);
    assert!(far_read.await.unwrap().unwrap()[..4 * MB] == bytes[far..far + 4 * MB]);
    // Jumping back and forth for every piece would open hundreds of streams.
    assert!(
        source.opened().len() < 40,
        "{} streams",
        source.opened().len()
    );
}

#[tokio::test]
async fn asking_for_the_size_does_not_wait_for_a_free_slot() {
    let dir = TempDir::new().unwrap();
    let config = media_manager::DownloadConfig {
        parallel: 0,
        ..Default::default()
    };
    let builder = builder(dir.path())
        .await
        .source("fake", Fake::new(content(MB)));
    let store = builder.downloads(config).build().await.unwrap();
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let mut reader = store.read(info.id, ..).await.unwrap();
    let size = tokio::time::timeout(Duration::from_secs(5), reader.size()).await;
    assert_eq!(
        size.expect("it waited for a slot").unwrap(),
        Some(MB as u64)
    );
}

#[tokio::test]
async fn resuming_right_after_an_abandoned_pause_goes_on() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(2 * MB));
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == MB as u64).await;
    for patience in [50, 100, 200, 400, 800] {
        let patience = Duration::from_micros(patience);
        drop(tokio::time::timeout(patience, store.pause(info.id)).await);
        store.resume(info.id).await.unwrap();
    }
    source.allow(usize::MAX);
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
}

#[tokio::test]
async fn a_retried_download_goes_on_after_a_restart() {
    let dir = TempDir::new().unwrap();
    let refuse = Fault::Refuse(SourceError::Permanent("no".into()));
    let source = Fake::new(content(MB)).fault(refuse);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.state == FileState::Failed).await;
    source.allow(0);
    store.resume(info.id).await.unwrap();
    while source.opened().len() < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    store.close().await;
    source.allow(usize::MAX);
    let builder = builder(dir.path()).await.source("fake", source.clone());
    let store = builder.auto_resume(true).build().await.unwrap();
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
}

#[tokio::test]
async fn a_change_is_noticed_by_the_size_or_the_version_alone() {
    let other: Vec<u8> = content(2 * MB).iter().map(|b| !b).collect();
    for (new, version) in [(&other[..MB + 1], "1"), (&other[..], "2")] {
        let dir = TempDir::new().unwrap();
        let source = Fake::new(content(2 * MB));
        source.allow(MB);
        let store = open_with(&dir, &source).await;
        let id = store
            .fetch(origin(), FileAttrs::default())
            .await
            .unwrap()
            .id;
        wait_until(&store, id, |i| i.loaded == MB as u64).await;
        store.pause(id).await.unwrap();
        source.change(new.to_vec(), version);
        source.allow(usize::MAX);
        store.resume(id).await.unwrap();
        wait_until(&store, id, |i| i.state == FileState::Complete).await;
        assert!(read_all(store.read(id, ..).await.unwrap()).await.unwrap() == new);
    }
}

#[tokio::test]
async fn content_that_never_stops_changing_fails_the_download() {
    let dir = TempDir::new().unwrap();
    let mut source = Fake::new(content(MB));
    for _ in 0..20 {
        source = source.fault(Fault::Refuse(SourceError::Changed));
    }
    let store = open_with(&dir, &source).await;
    let id = store
        .fetch(origin(), FileAttrs::default())
        .await
        .unwrap()
        .id;
    wait_until(&store, id, |i| i.state == FileState::Failed).await;
    assert_eq!(source.opened().len(), 4);
}

#[tokio::test]
async fn a_whole_answer_cut_short_is_asked_again() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let source = Fake::new(bytes.clone())
        .describe(|info| info.ranges = false)
        .fault(Fault::CloseAfter(500_000));
    let store = open_with(&dir, &source).await;
    let id = store
        .fetch(origin(), FileAttrs::default())
        .await
        .unwrap()
        .id;
    wait_until(&store, id, |i| i.state == FileState::Complete).await;
    assert!(read_all(store.read(id, ..).await.unwrap()).await.unwrap() == bytes);
    assert_eq!(source.opened(), [(0, None), (0, None)]);
}

#[tokio::test]
async fn headers_stay_with_the_file_over_a_restart_until_they_are_replaced() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(2 * MB));
    // Every stream sends one piece and hangs.
    source.allow(100_000);
    let headers = |value: &str| Headers::from([("Referer", value)]);
    let store = open_with(&dir, &source).await;
    let attrs = FileAttrs::default();
    let started = store.fetch_with(origin(), attrs.clone(), headers("1"));
    let id = started.await.unwrap().id;
    wait_until(&store, id, |i| i.loaded > 0).await;
    store.close().await;

    let store = open_with(&dir, &source).await;
    let wait_for_opens = async |count| {
        while source.headers().len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    store.resume(id).await.unwrap();
    wait_for_opens(2).await;
    store.pause(id).await.unwrap();
    store.set_headers(id, headers("2")).await.unwrap();
    store.resume(id).await.unwrap();
    wait_for_opens(3).await;
    store.pause(id).await.unwrap();
    // Asked without headers, the file keeps those it has.
    store.fetch(origin(), attrs.clone()).await.unwrap();
    wait_for_opens(4).await;
    store.pause(id).await.unwrap();
    source.allow(usize::MAX);
    store
        .fetch_with(origin(), attrs, headers("3"))
        .await
        .unwrap();
    wait_until(&store, id, |i| i.state == FileState::Complete).await;
    let sent = ["1", "1", "2", "2", "3"].map(headers);
    assert_eq!(source.headers(), sent);
}
