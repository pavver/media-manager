//! What a crash can leave between two steps of an operation, and what opening makes of it.
//! Each test puts the index and the disk into that state by hand.

use crate::support::*;
use media_manager::{CopyKind, Error, FileAttrs, FileId, FileInfo, FileState, ListQuery};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};
use std::fs;
use tempfile::TempDir;

/// Change the row of a file behind the back of a closed store.
async fn patch(dir: &TempDir, id: FileId, change: &str) {
    let db: DatabaseConnection = media_manager::connect_sqlite(dir.path().join("index.db"))
        .await
        .unwrap();
    let id = id.to_string().replace('-', "");
    let sql = format!("UPDATE media_files SET {change} WHERE hex(id) = upper('{id}')");
    assert_eq!(
        db.execute_unprepared(&sql).await.unwrap().rows_affected(),
        1
    );
    db.close().await.unwrap();
}

async fn closed_with(dir: &TempDir, bytes: &[u8]) -> FileInfo {
    let store = open(dir).await;
    let info = put(&store, FileAttrs::default(), CopyKind::Sole, bytes).await;
    store.close().await;
    info
}

#[tokio::test]
async fn a_begun_deletion_is_finished() {
    for erased in [false, true] {
        let dir = TempDir::new().unwrap();
        let info = closed_with(&dir, b"zombie").await;
        patch(&dir, info.id, "deleting = 1").await;
        if erased {
            fs::remove_file(&info.path).unwrap();
        }
        let store = open(&dir).await;
        assert_eq!(store.recovery().deletions_finished, 1);
        assert!(!info.path.exists());
        assert!(matches!(store.get(info.id).await, Err(Error::NotFound)));
        store.close().await;
        assert_eq!(*open(&dir).await.recovery(), Default::default());
    }
}

#[tokio::test]
async fn a_running_recording_is_closed_with_what_it_has() {
    let dir = TempDir::new().unwrap();
    let info = closed_with(&dir, b"half a recording").await;
    let empty = closed_with(&dir, b"").await;
    let never_created = closed_with(&dir, b"").await;
    fs::remove_file(&never_created.path).unwrap();
    for id in [info.id, empty.id, never_created.id] {
        patch(&dir, id, "state = 1, size = NULL, ranges = '[]'").await;
    }
    let store = open(&dir).await;
    assert_eq!(store.recovery().interrupted, [info.id]);
    let files = store.list(&ListQuery::default()).await.unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].interrupted);
    assert_eq!(
        (files[0].state, files[0].size),
        (FileState::Complete, Some(16))
    );
    assert!(!empty.path.exists());
}

#[tokio::test]
async fn ranges_the_disk_does_not_hold_are_fetched_again() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let source = Fake::new(bytes.clone());
    source.allow(MB / 2);
    let store = open_with(&dir, &source).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, info.id, |i| i.loaded == MB as u64 / 2).await;
    store.close().await;
    let file = fs::OpenOptions::new().write(true).open(&info.path).unwrap();
    file.set_len(1000).unwrap();
    source.allow(usize::MAX);
    let store = open_with(&dir, &source).await;
    assert_eq!(store.get(info.id).await.unwrap().loaded, 1000);
    assert!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
}

#[tokio::test]
async fn a_vanished_file_is_fetched_again_or_reported() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let source = Fake::new(bytes.clone());
    let store = open_with(&dir, &source).await;
    let fetched = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    wait_until(&store, fetched.id, |i| i.state == FileState::Complete).await;
    let sole = put(&store, FileAttrs::default(), CopyKind::Sole, b"only copy").await;
    store.close().await;
    let away = dir.path().join("away");
    fs::remove_file(&fetched.path).unwrap();
    fs::rename(&sole.path, &away).unwrap();

    let store = open_with(&dir, &source).await;
    assert_eq!(store.recovery().to_fetch_again, [fetched.id]);
    assert_eq!(store.recovery().missing, [sole.id]);
    assert!(
        read_all(store.read(fetched.id, ..).await.unwrap())
            .await
            .unwrap()
            == bytes
    );
    assert_eq!(store.get(sole.id).await.unwrap().state, FileState::Missing);
    assert!(
        read_all(store.read(sole.id, ..).await.unwrap())
            .await
            .is_err()
    );
    store.close().await;

    fs::rename(&away, &sole.path).unwrap();
    let store = open_with(&dir, &source).await;
    assert!(store.recovery().missing.is_empty());
    assert_eq!(
        read_all(store.read(sole.id, ..).await.unwrap())
            .await
            .unwrap(),
        b"only copy"
    );
}

#[tokio::test]
async fn unknown_files_are_reported_and_erased_only_on_request() {
    let dir = TempDir::new().unwrap();
    let info = closed_with(&dir, b"known").await;
    let stray = info.path.with_file_name("stray");
    fs::write(&stray, b"?").unwrap();
    let store = open(&dir).await;
    assert_eq!(store.recovery().orphans, std::slice::from_ref(&stray));
    assert!(stray.exists());
    assert_eq!(
        store.remove_orphans().await.unwrap(),
        std::slice::from_ref(&stray)
    );
    assert!(!stray.exists() && info.path.exists());
}

#[tokio::test]
async fn a_locked_recording_stays_in_the_list_even_without_its_bytes() {
    let dir = TempDir::new().unwrap();
    let (empty, lost) = (closed_with(&dir, b"").await, closed_with(&dir, b"").await);
    fs::remove_file(&lost.path).unwrap();
    for id in [empty.id, lost.id] {
        patch(&dir, id, "state = 1, size = NULL, locked = 1").await;
    }
    let store = open(&dir).await;
    let state = async |id| store.get(id).await.unwrap().state;
    assert_eq!(state(empty.id).await, FileState::Complete);
    assert_eq!(state(lost.id).await, FileState::Missing);
}

#[tokio::test]
async fn a_file_that_came_back_different_is_still_missing() {
    let dir = TempDir::new().unwrap();
    let info = closed_with(&dir, b"right").await;
    fs::remove_file(&info.path).unwrap();
    open(&dir).await.close().await;
    fs::write(&info.path, b"wrong size").unwrap();
    let store = open(&dir).await;
    assert_eq!(store.recovery().missing, [info.id]);
}

#[tokio::test]
async fn an_unfinished_upload_does_not_get_in_the_way_of_resuming_downloads() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(MB));
    source.allow(MB / 2);
    let store = open_with(&dir, &source).await;
    let fetched = store
        .fetch(origin(), FileAttrs::default())
        .await
        .unwrap()
        .id;
    wait_until(&store, fetched, |i| i.loaded == MB as u64 / 2).await;
    let (attrs, copy) = (FileAttrs::default(), CopyKind::Sole);
    let writer = store.create(attrs, copy, Some(5)).await.unwrap();
    writer.close().await.unwrap();
    store.close().await;
    source.allow(usize::MAX);
    let builder = builder(dir.path()).await.source("fake", source);
    let store = builder.auto_resume(true).build().await.unwrap();
    wait_until(&store, fetched, |i| i.state == FileState::Complete).await;
}

/// What the index would still know after a crash right now.
async fn saved(dir: &TempDir, id: FileId) -> String {
    let db = media_manager::connect_sqlite(dir.path().join("index.db"));
    let db = db.await.unwrap();
    let id = id.to_string().replace('-', "");
    let sql = format!("SELECT ranges FROM media_files WHERE hex(id) = upper('{id}')");
    let row = db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql));
    let ranges = row.await.unwrap().unwrap().try_get("", "ranges");
    ranges.unwrap()
}

#[tokio::test]
async fn what_is_written_is_saved_on_request_and_every_few_megabytes() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let (attrs, copy) = (FileAttrs::default(), CopyKind::Sole);
    let size = Some(9 * MB as u64);
    let mut writer = store.create(attrs, copy, size).await.unwrap();
    writer.write(b"first").await.unwrap();
    writer.save().await.unwrap();
    assert!(saved(&dir, writer.id()).await.contains("\"end\":5}"));
    writer.write(&content(5 * MB)).await.unwrap();
    assert!(saved(&dir, writer.id()).await.contains("5242885"));
}

#[tokio::test]
async fn a_file_deleted_while_it_was_read_is_erased_at_the_next_start() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let info = put(&store, FileAttrs::default(), CopyKind::Sole, b"read").await;
    let reader = store.read(info.id, ..).await.unwrap();
    store.remove(info.id).await.unwrap();
    store.close().await;
    drop(reader);
    assert!(info.path.exists());
    let store = open(&dir).await;
    assert_eq!(store.recovery().deletions_finished, 1);
    assert!(store.recovery().orphans.is_empty());
    assert!(!info.path.exists());
}
