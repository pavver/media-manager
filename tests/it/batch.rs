//! Operations on every file that matches a filter.

use crate::support::*;
use media_manager::cleanup::Filter;
use media_manager::{Category, CopyKind, Error, FileAttrs, FileId, FileState, Store, Usage};
use tempfile::TempDir;

/// A book of two chapters, one of them with a cover, and a file that has nothing to do with it.
struct Shelf {
    book: FileId,
    chapters: [FileId; 2],
    cover: FileId,
    other: FileId,
}

async fn shelf(store: &Store) -> Shelf {
    let add = async |parent, category, bytes: &[u8]| {
        let attrs = FileAttrs {
            parent,
            category,
            ..Default::default()
        };
        put(store, attrs, CopyKind::Replaceable, bytes).await.id
    };
    let book = add(None, Category::Document, b"about").await;
    let first = add(Some(book), Category::Audio, &[1; 100]).await;
    let second = add(Some(book), Category::Audio, &[2; 200]).await;
    Shelf {
        book,
        chapters: [first, second],
        cover: add(Some(second), Category::Image, &[3; 10]).await,
        other: add(None, Category::Audio, &[4; 1000]).await,
    }
}

#[tokio::test]
async fn flags_are_set_on_the_files_that_match_and_only_once() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let Shelf {
        book,
        chapters,
        other,
        ..
    } = shelf(&store).await;
    let filter = Filter::Parent(book);
    assert_eq!(store.set_locked_where(&filter, true).await.unwrap(), 2);
    assert_eq!(store.set_locked_where(&filter, true).await.unwrap(), 0);
    for (id, locked) in [(chapters[0], true), (chapters[1], true), (other, false)] {
        assert_eq!(store.get(id).await.unwrap().locked, locked);
    }
    store.set_locked(chapters[0], false).await.unwrap();
    assert_eq!(store.set_locked_where(&filter, false).await.unwrap(), 1);

    store.set_consumed(chapters[0], true).await.unwrap();
    let at = async |id| store.get(id).await.unwrap().consumed_at;
    let first = at(chapters[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert_eq!(store.set_consumed_where(&filter, true).await.unwrap(), 1);
    assert_eq!(at(chapters[0]).await, first);
    assert!(at(chapters[1]).await > first);
    assert_eq!(at(other).await, None);
    assert_eq!(store.set_consumed_where(&filter, false).await.unwrap(), 2);
    assert_eq!(at(chapters[1]).await, None);
}

#[tokio::test]
async fn everything_that_matches_is_removed_but_what_is_locked_or_recorded() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let shelf = shelf(&store).await;
    let locked = put(&store, FileAttrs::default(), CopyKind::Sole, b"x")
        .await
        .id;
    store.set_locked(locked, true).await.unwrap();
    let mut recording = store
        .record(FileAttrs::default(), CopyKind::Sole)
        .await
        .unwrap();
    recording.write(b"frame").await.unwrap();

    // The cover does not match itself, but goes with its chapter.
    let chapters = Filter::Parent(shelf.book);
    let mut report = store.remove_where(chapters.clone()).await.unwrap();
    let mut expected = vec![shelf.chapters[0], shelf.chapters[1], shelf.cover];
    report.removed.sort();
    expected.sort();
    assert_eq!((report.removed, report.kept), (expected, vec![]));
    assert_eq!(
        store.remove_where(chapters).await.unwrap(),
        Default::default()
    );

    let mut report = store.remove_where(Filter::everything()).await.unwrap();
    let (mut kept, mut removed) = ([locked, recording.id()], [shelf.book, shelf.other]);
    for ids in [&mut report.kept, &mut report.removed] {
        ids.sort();
    }
    kept.sort();
    removed.sort();
    assert_eq!(
        (&report.kept[..], &report.removed[..]),
        (&kept[..], &removed[..])
    );
    let recorded = recording.finish().await.unwrap();
    assert_eq!(recorded.state, FileState::Complete);
}

#[tokio::test]
async fn stats_count_the_bytes_that_are_on_the_disk() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(2 * MB));
    source.allow(MB);
    let store = open_with(&dir, &source).await;
    let shelf = shelf(&store).await;
    let half = store
        .fetch(origin(), FileAttrs::default())
        .await
        .unwrap()
        .id;
    wait_until(&store, half, |i| i.loaded == MB as u64).await;
    let outside = dir.path().join("outside");
    std::fs::write(&outside, b"not ours").unwrap();
    let attrs = FileAttrs {
        category: Category::Image,
        ..Default::default()
    };
    store.import(&outside, attrs, CopyKind::Sole).await.unwrap();

    let stats = store.stats(&Filter::everything()).await.unwrap();
    let usage = |files, bytes| Usage { files, bytes };
    assert_eq!(stats.total, usage(7, MB as u64 + 1315));
    let by = |category| stats.by_category[&category];
    // The download is audio, as its source says.
    assert_eq!(by(Category::Audio), usage(4, MB as u64 + 1300));
    assert_eq!(by(Category::Image), usage(2, 10));
    assert_eq!(by(Category::Document), usage(1, 5));
    assert_eq!(stats.by_category.len(), 3);
    let book = store.stats(&Filter::Parent(shelf.book)).await.unwrap();
    assert_eq!(book.total, usage(2, 300));

    let custom = Filter::Custom("mine".into());
    assert!(matches!(store.stats(&custom).await, Err(Error::NoCriteria)));
}
