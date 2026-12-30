//! Downloads that stay only so far ahead of the readers.

use crate::support::*;
use media_manager::cleanup::{Copies, Filter, Guard, Policy, Rule, Trigger};
use media_manager::{
    DownloadConfig, Event, FileAttrs, FileId, FileInfo, FileState, Origin, Reader, Store,
};
use sea_orm::{ConnectionTrait, DbBackend, Statement};
use std::time::Duration;
use tempfile::TempDir;

const AHEAD: u64 = 2 * MB as u64;

/// A file of 20 megabytes in a store that loads two ahead.
async fn limited(dir: &TempDir, source: &Fake) -> (Store, FileInfo) {
    let store = open_with(dir, source).await;
    store.set_read_ahead(Some(AHEAD));
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    (store, info)
}

/// How much is loaded once nothing more comes.
async fn settled(store: &Store, id: FileId) -> u64 {
    let mut loaded = store.get(id).await.unwrap().loaded;
    loop {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let now = store.get(id).await.unwrap().loaded;
        if now == loaded {
            return now;
        }
        loaded = now;
    }
}

async fn read_to(reader: &mut Reader, mut left: usize) {
    while left > 0 {
        let piece = reader.next().await.unwrap().unwrap();
        left = left.saturating_sub(piece.len());
    }
}

#[tokio::test]
async fn only_the_window_ahead_of_a_reader_is_loaded() {
    let dir = TempDir::new().unwrap();
    let bytes = content(20 * MB);
    let source = Fake::new(bytes.clone());
    let (store, info) = limited(&dir, &source).await;
    assert_eq!(settled(&store, info.id).await, 0, "nobody reads it");

    let mut reader = store.read(info.id, ..).await.unwrap();
    assert_eq!(settled(&store, info.id).await, AHEAD);
    // Less than half of the window is used up: no new request yet.
    read_to(&mut reader, MB / 2).await;
    assert_eq!(settled(&store, info.id).await, AHEAD);
    read_to(&mut reader, MB).await;
    let loaded = settled(&store, info.id).await;
    assert!(
        (AHEAD + 1..=AHEAD + 2 * MB as u64).contains(&loaded),
        "{loaded}"
    );
    assert_eq!(source.opened().len(), 2);

    // A seek moves the window; what was between is not loaded.
    drop(reader);
    let far = 15 * MB as u64;
    let reader = store.read(info.id, far..).await.unwrap();
    assert_eq!(settled(&store, info.id).await, loaded + AHEAD);
    assert_eq!(source.opened()[2], (far, Some(far + AHEAD)));

    // Played to the end it is right, and still not complete.
    assert!(read_all(reader).await.unwrap() == bytes[far as usize..]);
    let info = store.get(info.id).await.unwrap();
    assert_eq!(info.state, FileState::Partial);
    let reader = store.read(info.id, ..).await.unwrap();
    assert!(read_all(reader).await.unwrap() == bytes);
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
}

#[tokio::test]
async fn the_limit_takes_effect_on_running_downloads() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(20 * MB));
    source.allow(5 * MB);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == 5 * MB as u64).await;
    // The stream hangs; without the limit it would go on now.
    store.set_read_ahead(Some(AHEAD));
    tokio::time::sleep(Duration::from_millis(100)).await;
    source.allow(usize::MAX);
    assert_eq!(settled(&store, info.id).await, 5 * MB as u64);
    store.set_read_ahead(None);
    wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
    assert_eq!(
        source.opened().last(),
        Some(&(5 * MB as u64, Some(20 * MB as u64)))
    );
}

#[tokio::test]
async fn a_limited_download_can_be_paused_and_closed_while_it_waits() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(20 * MB));
    let (store, info) = limited(&dir, &source).await;
    let _reader = store.read(info.id, ..).await.unwrap();
    assert_eq!(settled(&store, info.id).await, AHEAD);
    let pause = store.pause(info.id);
    let paused = tokio::time::timeout(Duration::from_secs(5), pause).await;
    paused.expect("the pause hangs").unwrap();
    store.resume(info.id).await.unwrap();
    let close = tokio::time::timeout(Duration::from_secs(5), store.close()).await;
    close.expect("the store does not close");
}

#[tokio::test]
async fn a_download_that_waits_tells_and_saves_what_it_has() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(20 * MB));
    let (store, info) = limited(&dir, &source).await;
    let mut events = store.events();
    let _reader = store.read(info.id, ..).await.unwrap();
    assert_eq!(settled(&store, info.id).await, AHEAD);
    let mut told = 0;
    while let Ok(event) = events.try_recv() {
        if let Event::Progress { loaded, .. } = event {
            told = loaded;
        }
    }
    assert_eq!(told, AHEAD);
    // What a crash would leave: only the index knows.
    let db = media_manager::connect_sqlite(dir.path().join("index.db"))
        .await
        .unwrap();
    let sql = "SELECT ranges FROM media_files";
    let row = db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql));
    let ranges: String = row.await.unwrap().unwrap().try_get("", "ranges").unwrap();
    assert!(ranges.contains(&AHEAD.to_string()), "{ranges}");
}

#[tokio::test]
async fn downloads_that_wait_block_neither_others_nor_cleanup() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(20 * MB));
    let config = DownloadConfig {
        parallel: 1,
        read_ahead: Some(AHEAD),
        ..Default::default()
    };
    let store = builder(dir.path()).await.source("fake", source.clone());
    let store = store.downloads(config).build().await.unwrap();
    let fetch = async |key: &str| {
        let origin = Origin::new("fake", key);
        store.fetch(origin, FileAttrs::default()).await.unwrap().id
    };
    let (first, second) = (fetch("1").await, fetch("2").await);
    for id in [first, second] {
        let reader = store.read(id, ..).await.unwrap();
        assert_eq!(settled(&store, id).await, AHEAD);
        drop(reader);
    }
    // Without the limit both go on, one after the other.
    store.set_read_ahead(None);
    for id in [first, second] {
        wait_until(&store, id, |i| i.state == FileState::Complete).await;
    }

    store.set_read_ahead(Some(AHEAD));
    let third = fetch("3").await;
    let reader = store.read(third, ..).await.unwrap();
    assert_eq!(settled(&store, third).await, AHEAD);
    let policy = Policy {
        rules: vec![Rule {
            name: "partial".into(),
            select: Filter::State(FileState::Partial),
            copies: Copies::Replaceable,
            trigger: Trigger::Count(0),
            order: vec![],
            guard: Guard::default(),
        }],
    };
    store.set_cleanup(policy).unwrap();
    assert!(
        store.clean_up().await.unwrap().deleted.is_empty(),
        "it is read"
    );
    drop(reader);
    let gone = async {
        while store.get(third).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let gone = tokio::time::timeout(Duration::from_secs(5), gone).await;
    gone.expect("the cleanup leaves it");
}
