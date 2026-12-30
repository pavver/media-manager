//! Adding, reading, locking and deleting files without any download.

use crate::support::*;
use media_manager::{
    ByteRange, Category, CopyKind, Error, Event, FileAttrs, FileState, ListQuery, Origin, Ownership,
};
use sea_orm::ConnectionTrait;
use serde_json::json;
use std::time::Duration;
use tempfile::TempDir;

/// Wait until the file is erased.
async fn gone(path: &std::path::Path) {
    let erased = async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let erased = tokio::time::timeout(Duration::from_secs(5), erased).await;
    erased.expect("the file is still on the disk");
}

fn named(namespace: &str) -> FileAttrs {
    FileAttrs {
        namespace: namespace.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_written_file_keeps_its_bytes_and_attributes_over_a_restart() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let attrs = FileAttrs {
        namespace: "books".into(),
        owner: Some("42".into()),
        name: Some("Книга.mp3".into()),
        category: Category::Custom("audiobook".into()),
        mime: Some("audio/mpeg".into()),
        tags: vec!["offline".into()],
        meta: json!({ "chapter": 3 }),
        parent: None,
    };
    let store = open(&dir).await;
    let added = put(&store, attrs.clone(), CopyKind::Sole, &bytes).await;
    store.close().await;

    let store = open(&dir).await;
    let info = store.get(added.id).await.unwrap();
    assert_eq!(info, added);
    assert_eq!(info.attrs, attrs);
    assert!(info.sole_copy && !info.interrupted);
    assert_eq!(
        (info.state, info.size),
        (FileState::Complete, Some(MB as u64))
    );
    let all = read_all(store.read(info.id, ..).await.unwrap())
        .await
        .unwrap();
    assert!(all == bytes);
    let part = store.read(info.id, 300_000..=600_000).await.unwrap();
    assert!(read_all(part).await.unwrap() == bytes[300_000..=600_000]);
    let past = store.read(info.id, 2 * MB as u64..).await.unwrap();
    assert!(read_all(past).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_upload_continues_with_the_missing_ranges() {
    let dir = TempDir::new().unwrap();
    let bytes = content(1000);
    let store = open(&dir).await;
    let attrs = FileAttrs::default();
    let mut writer = store
        .create(attrs, CopyKind::Replaceable, Some(1000))
        .await
        .unwrap();
    let id = writer.id();
    writer.write(&bytes[..100]).await.unwrap();
    writer.write_at(500, &bytes[500..600]).await.unwrap();
    assert!(matches!(
        writer.write_at(950, &[0; 51]).await,
        Err(Error::PastEnd(1000))
    ));
    assert!(matches!(
        store.resume_writing(id).await,
        Err(Error::Busy(_))
    ));
    assert!(matches!(writer.finish().await, Err(Error::Incomplete(100))));
    store.close().await;

    let store = open(&dir).await;
    let mut writer = store.resume_writing(id).await.unwrap();
    let missing = writer.missing();
    assert_eq!(
        missing,
        [ByteRange::new(100, 500), ByteRange::new(600, 1000)]
    );
    for gap in missing {
        let part = &bytes[gap.start as usize..gap.end as usize];
        writer.write_at(gap.start, part).await.unwrap();
    }
    let info = writer.finish().await.unwrap();
    assert_eq!(info.state, FileState::Complete);
    assert!(read_all(store.read(id, ..).await.unwrap()).await.unwrap() == bytes);
    assert!(matches!(
        store.resume_writing(id).await,
        Err(Error::NotWritable(_))
    ));
}

#[tokio::test]
async fn readers_follow_a_recording_until_it_ends() {
    let dir = TempDir::new().unwrap();
    let bytes = content(300_000);
    let store = open(&dir).await;
    let mut writer = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    let id = writer.id();
    let early = tokio::spawn(read_all(store.read(id, ..).await.unwrap()));
    writer.write(&bytes[..100_000]).await.unwrap();
    // A viewer who leaves must not disturb the others.
    drop(
        read_some(store.read(id, ..).await.unwrap(), 10)
            .await
            .unwrap(),
    );
    let late = tokio::spawn(read_all(store.read(id, 50_000..).await.unwrap()));
    assert!(matches!(store.remove(id).await, Err(Error::Recording(_))));
    for part in bytes[100_000..].chunks(7_000) {
        writer.write(part).await.unwrap();
    }
    let info = writer.finish().await.unwrap();
    assert_eq!((info.size, info.interrupted), (Some(300_000), false));
    assert!(early.await.unwrap().unwrap() == bytes);
    assert!(late.await.unwrap().unwrap() == bytes[50_000..]);
}

#[tokio::test]
async fn a_dropped_recording_is_kept_and_an_empty_one_is_not() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let mut kept = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    let mut empty = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    let (kept_id, empty_id) = (kept.id(), empty.id());
    kept.write(b"frames").await.unwrap();
    drop((kept, empty));
    let info = wait_until(&store, kept_id, |i| i.state == FileState::Complete).await;
    assert!(info.interrupted);
    store.close().await;
    let store = open(&dir).await;
    assert!(matches!(store.get(empty_id).await, Err(Error::NotFound)));
    assert!(store.recovery().orphans.is_empty());
}

#[tokio::test]
async fn removing_a_file_erases_it_with_everything_derived() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let child = |parent| FileAttrs {
        parent: Some(parent),
        ..Default::default()
    };
    let video = put(&store, FileAttrs::default(), CopyKind::Sole, b"video").await;
    let cover = put(&store, child(video.id), CopyKind::Replaceable, b"cover").await;
    let small = put(&store, child(cover.id), CopyKind::Replaceable, b"small").await;
    let other = put(&store, FileAttrs::default(), CopyKind::Sole, b"other").await;

    // Neither what is above a locked file nor what is derived from it can go.
    for locked in [small.id, video.id] {
        store.set_locked(locked, true).await.unwrap();
        for target in [video.id, cover.id, small.id] {
            let result = store.remove(target).await;
            assert!(matches!(result, Err(Error::Locked(id)) if id == locked));
        }
        store.set_locked(locked, false).await.unwrap();
    }

    store.remove(video.id).await.unwrap();
    for file in [&video, &cover, &small] {
        assert!(matches!(store.get(file.id).await, Err(Error::NotFound)));
        assert!(matches!(
            store.read(file.id, ..).await,
            Err(Error::NotFound)
        ));
        assert!(!file.path.exists());
    }
    assert!(matches!(store.remove(video.id).await, Err(Error::NotFound)));
    assert!(matches!(
        store.set_locked(video.id, true).await,
        Err(Error::NotFound)
    ));
    let orphaned = store.create(child(video.id), CopyKind::Sole, None).await;
    assert!(matches!(orphaned, Err(Error::NotFound)));
    let all = store.list(&ListQuery::default()).await.unwrap();
    assert_eq!(all, [other]);
}

#[tokio::test]
async fn an_open_reader_finishes_a_deleted_file() {
    let dir = TempDir::new().unwrap();
    let bytes = content(MB);
    let store = open(&dir).await;
    let info = put(&store, FileAttrs::default(), CopyKind::Sole, &bytes).await;
    let reader = store.read(info.id, ..).await.unwrap();
    let mut events = store.events();
    store.remove(info.id).await.unwrap();
    let (id, rule) = (info.id, None);
    assert_eq!(events.try_recv().unwrap(), Event::Removed { id, rule });
    assert!(store.list(&ListQuery::default()).await.unwrap().is_empty());
    // The background task must not take the file away from its reader.
    store.set_cleanup(Default::default()).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(info.path.exists());
    assert!(read_all(reader).await.unwrap() == bytes);
    gone(&info.path).await;
}

#[tokio::test]
async fn deleting_an_upload_stops_its_writer_and_leaves_no_file() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let mut writer = store
        .create(FileAttrs::default(), CopyKind::Sole, None)
        .await
        .unwrap();
    writer.write(b"begin").await.unwrap();
    let info = store.get(writer.id()).await.unwrap();
    store.remove(info.id).await.unwrap();
    assert!(matches!(writer.write(b"more").await, Err(Error::Removed)));
    assert!(matches!(writer.finish().await, Err(Error::Removed)));
    assert!(!info.path.exists());
}

#[tokio::test]
async fn an_external_file_is_forgotten_but_not_erased() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("photo.jpg");
    std::fs::write(&path, b"photo").unwrap();
    let store = open(&dir).await;
    let info = store
        .import(&path, named("photos"), CopyKind::Sole)
        .await
        .unwrap();
    assert_eq!((info.ownership, &info.path), (Ownership::External, &path));
    assert_eq!(
        read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap(),
        b"photo"
    );
    store.remove(info.id).await.unwrap();
    assert!(path.exists());
    assert!(matches!(store.get(info.id).await, Err(Error::NotFound)));
    let nothing = store
        .import(dir.path().join("none"), named(""), CopyKind::Sole)
        .await;
    assert!(matches!(nothing, Err(Error::NotFound)));
}

#[tokio::test]
async fn lists_are_filtered_and_paged() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let mut ids = Vec::new();
    for (namespace, owner, category) in [
        ("a", "1", Category::Image),
        ("a", "2", Category::Video),
        ("b", "1", Category::Image),
        ("a", "1", Category::Video),
    ] {
        let attrs = FileAttrs {
            owner: Some(owner.into()),
            category,
            ..named(namespace)
        };
        ids.push(put(&store, attrs, CopyKind::Sole, b"x").await.id);
        tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    }
    let list = async |query: ListQuery| -> Vec<usize> {
        let files = store.list(&query).await.unwrap();
        let place = |id| ids.iter().position(|&known| known == id).unwrap();
        files.iter().map(|file| place(file.id)).collect()
    };
    let all = ListQuery::default;
    assert_eq!(list(all()).await, [3, 2, 1, 0]);
    assert_eq!(
        list(ListQuery {
            namespace: Some("a".into()),
            ..all()
        })
        .await,
        [3, 1, 0]
    );
    assert_eq!(
        list(ListQuery {
            owner: Some("1".into()),
            ..all()
        })
        .await,
        [3, 2, 0]
    );
    assert_eq!(
        list(ListQuery {
            category: Some(Category::Image),
            ..all()
        })
        .await,
        [2, 0]
    );
    assert_eq!(
        list(ListQuery {
            offset: 1,
            limit: Some(2),
            ..all()
        })
        .await,
        [2, 1]
    );
    assert_eq!(list(ListQuery { offset: 3, ..all() }).await, [0]);
}

#[tokio::test]
async fn a_store_refuses_a_second_owner_and_a_wrong_directory() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let info = put(&store, FileAttrs::default(), CopyKind::Sole, b"x").await;
    let second = builder(dir.path()).await.build().await;
    assert!(matches!(second.map(drop), Err(Error::InUse(_))));
    store.close().await;

    // The disk is not mounted: the directory is there but empty.
    let (real, away) = (dir.path().join("store"), dir.path().join("away"));
    std::fs::rename(&real, &away).unwrap();
    let unmounted = builder(dir.path()).await.build().await;
    assert!(matches!(
        unmounted.map(drop),
        Err(Error::WrongDirectory { .. })
    ));
    std::fs::remove_dir_all(&real).unwrap();
    std::fs::rename(&away, &real).unwrap();
    assert_eq!(
        open(&dir).await.get(info.id).await.unwrap().state,
        FileState::Complete
    );

    // The database is lost: the files must not be taken for garbage.
    let lost = connect(dir.path()).await;
    assert!(matches!(lost.map(drop), Err(Error::WrongDirectory { .. })));
    assert!(info.path.exists());
}

async fn connect(dir: &std::path::Path) -> Result<media_manager::Store, Error> {
    let db = media_manager::connect_sqlite(dir.join("fresh.db"))
        .await
        .unwrap();
    media_manager::Store::builder(dir.join("store"), db)
        .build()
        .await
}

#[tokio::test]
async fn unknown_sources_are_refused() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let fetched = store
        .fetch(Origin::new("nowhere", "x"), FileAttrs::default())
        .await;
    assert!(matches!(fetched, Err(Error::UnknownSource(name)) if name == "nowhere"));
    assert!(store.list(&ListQuery::default()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_recording_has_no_gaps_and_a_locked_one_is_never_lost() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let mut writer = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    writer.write(b"abc").await.unwrap();
    assert!(matches!(
        writer.write_at(5, b"x").await,
        Err(Error::NotAtEnd(3))
    ));
    assert!(matches!(
        writer.write_at(0, b"x").await,
        Err(Error::NotAtEnd(3))
    ));
    writer.write(b"def").await.unwrap();
    assert_eq!(writer.finish().await.unwrap().size, Some(6));

    let mut empty = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    let id = empty.id();
    store.set_locked(id, true).await.unwrap();
    drop(empty);
    let info = wait_until(&store, id, |i| i.state == FileState::Complete).await;
    assert_eq!(info.size, Some(0));
    store.set_locked(id, false).await.unwrap();
    store.remove(id).await.unwrap();
}

#[tokio::test]
async fn a_read_is_remembered_and_a_writer_cannot_be_paused() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let info = put(&store, FileAttrs::default(), CopyKind::Sole, b"x").await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    drop(store.read(info.id, ..).await.unwrap());
    let read = store.get(info.id).await.unwrap();
    assert!(read.accessed_at > info.accessed_at);

    let (attrs, copy) = (FileAttrs::default(), CopyKind::Sole);
    let mut writer = store.create(attrs, copy, Some(2)).await.unwrap();
    let paused = store.pause(writer.id()).await;
    assert!(matches!(paused, Err(Error::Busy(_))));
    writer.write(b"ab").await.unwrap();
    writer.finish().await.unwrap();
}

#[tokio::test]
async fn progress_is_told_seldom_but_to_the_last_byte() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let mut events = store.events();
    let (attrs, copy) = (FileAttrs::default(), CopyKind::Sole);
    let mut writer = store.create(attrs, copy, Some(1000)).await.unwrap();
    for _ in 0..200 {
        writer.write(b"x").await.unwrap();
    }
    writer.close().await.unwrap();
    let mut told = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Event::Progress { loaded, .. } = event {
            told.push(loaded);
        }
    }
    assert_eq!(told.last(), Some(&200));
    assert!(told.len() < 50, "{} times", told.len());
}

#[tokio::test]
async fn a_new_database_takes_an_empty_directory_but_no_store_takes_that_of_another() {
    let dir = TempDir::new().unwrap();
    open(&dir).await.close().await;
    // As after a crash before the database learned the mark.
    connect(dir.path()).await.unwrap().close().await;

    let other = TempDir::new().unwrap();
    open(&other).await.close().await;
    let stolen = dir.path().join("store");
    std::fs::remove_dir_all(&stolen).unwrap();
    std::fs::rename(other.path().join("store"), &stolen).unwrap();
    let wrong = builder(dir.path()).await.build().await;
    assert!(matches!(wrong.map(drop), Err(Error::WrongDirectory { .. })));
}

#[tokio::test]
async fn an_index_of_another_version_is_refused() {
    let dir = TempDir::new().unwrap();
    open(&dir).await.close().await;
    let db = media_manager::connect_sqlite(dir.path().join("index.db"));
    let sql = "UPDATE media_store SET value = '1' WHERE name = 'schema_version'";
    db.await.unwrap().execute_unprepared(sql).await.unwrap();
    let refused = builder(dir.path()).await.build().await.err();
    assert!(matches!(refused, Some(Error::OtherSchema { found, .. }) if found == "1"));
}
