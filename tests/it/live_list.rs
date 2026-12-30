//! The live list of files over the protocol: rights, filters, windows.

use crate::link_support::{TestServer, attrs};
use crate::support::{Fake, MB, builder, content, open, origin, put};
use media_manager::link::{FileView, Files, FilesQuery};
use media_manager::{Category, CopyKind, FileAttrs, FileId, FileState, ListQuery};
use pv_protocol_core::Subscription;
use pv_protocol_core::SubscriptionUpdate;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// The next state of the list that is as the test needs it.
async fn until(
    list: &mut Subscription<Files>,
    ready: impl Fn(&[FileView], u32) -> bool,
) -> Arc<Vec<FileView>> {
    let wait = async {
        loop {
            match list.next().await.expect("the list ended") {
                SubscriptionUpdate::Changes { items, offset, .. } if ready(&items, offset) => {
                    return items;
                }
                SubscriptionUpdate::Changes { .. } => {}
                SubscriptionUpdate::Reset(reason) => panic!("{reason:?}"),
            }
        }
    };
    // Only against a hang: encryption is slow in a debug build on a busy machine.
    let waited = tokio::time::timeout(Duration::from_secs(20), wait).await;
    waited.expect("the list did not change as it should")
}

fn ids(files: &[FileView]) -> Vec<FileId> {
    files.iter().map(|file| file.id).collect()
}

#[tokio::test]
async fn the_list_of_files_is_live_and_shows_only_what_may_be_seen() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(2 * MB));
    source.allow(MB);
    let store = builder(dir.path()).await.source("fake", source.clone());
    let store = store.build().await.unwrap();
    let server = TestServer::start(&store).await;
    let first = put(&store, attrs("first"), CopyKind::Sole, b"1").await;
    put(&store, FileAttrs::default(), CopyKind::Sole, b"hidden").await;

    let client = server.connect("bob");
    let mut list = client.watch::<Files>(FilesQuery::default(), 50).unwrap();
    until(&mut list, |files, _| {
        files.len() == 1 && files[0].id == first.id
    })
    .await;
    let added = store.fetch(origin(), attrs("second")).await.unwrap().id;
    until(&mut list, |files, _| {
        files.len() == 2 && files[0].id == added && files[0].loaded > 0
    })
    .await;
    put(&store, FileAttrs::default(), CopyKind::Sole, b"hidden too").await;
    source.allow(usize::MAX);
    store.pause(added).await.unwrap();
    store.resume(added).await.unwrap();
    until(&mut list, |files, _| {
        files[0].state == FileState::Complete && files.len() == 2
    })
    .await;
    store.set_locked(first.id, true).await.unwrap();
    until(&mut list, |files, _| files[1].locked).await;
    store.remove(added).await.unwrap();
    until(&mut list, |files, _| {
        files.len() == 1 && files[0].id == first.id
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_far_down_a_heavy_list_is_not_empty() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir).await;
    // Together more than one message may carry.
    let meta = serde_json::json!("x".repeat(15 * 1024));
    for _ in 0..300 {
        let heavy = FileAttrs {
            owner: Some("bob".into()),
            meta: meta.clone(),
            ..Default::default()
        };
        put(&store, heavy, CopyKind::Sole, b"x").await;
    }
    let all = store.list(&ListQuery::default()).await.unwrap();
    let last: Vec<FileId> = all[295..].iter().map(|file| file.id).collect();

    let server = TestServer::start(&store).await;
    let client = server.connect("bob");
    let mut list = client.watch::<Files>(FilesQuery::default(), 300).unwrap();
    // As many as fit come, instead of a message that is never delivered.
    let shown = until(&mut list, |_, _| true).await;
    assert!(shown.len() > 100 && shown.len() < 300, "{}", shown.len());
    list.set_window(295, 5);
    let far = until(&mut list, |_, offset| offset == 295).await;
    assert_eq!(ids(&far), last);
}

#[tokio::test]
async fn a_filtered_list_takes_only_its_files_from_the_start_and_later() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("bob");
    let of_bob = FileAttrs {
        tags: vec!["public".into()],
        owner: Some("bob".into()),
        ..Default::default()
    };
    let add = async |attrs: &FileAttrs| {
        let copy = CopyKind::Sole;
        put(&store, attrs.clone(), copy, b"x").await.id
    };
    let book = add(&of_bob).await;
    let wanted = [
        FileAttrs {
            namespace: "books".into(),
            ..of_bob.clone()
        },
        FileAttrs {
            category: Category::Audio,
            ..of_bob.clone()
        },
        FileAttrs {
            parent: Some(book),
            ..of_bob.clone()
        },
        FileAttrs {
            owner: Some("ann".into()),
            ..of_bob.clone()
        },
    ];
    let queries = [
        FilesQuery {
            namespace: Some("books".into()),
            ..Default::default()
        },
        FilesQuery {
            category: Some(Category::Audio),
            ..Default::default()
        },
        FilesQuery {
            parent: Some(book),
            ..Default::default()
        },
        FilesQuery {
            owner: Some("ann".into()),
            ..Default::default()
        },
    ];
    for (wanted, query) in wanted.iter().zip(queries) {
        let first = add(wanted).await;
        add(&of_bob).await;
        let mut list = client.watch::<Files>(query, 50).unwrap();
        let shown = until(&mut list, |_, _| true).await;
        assert_eq!(ids(&shown), [first]);
        add(&of_bob).await;
        let second = add(wanted).await;
        // Whatever comes first after the snapshot is already without the other file.
        let shown = until(&mut list, |_, _| true).await;
        assert_eq!(ids(&shown), [second, first]);
    }
}

#[tokio::test]
async fn a_list_grows_downwards_on_request() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = TestServer::start(&store).await;
    let client = server.connect("bob");
    let attrs = FileAttrs {
        owner: Some("bob".into()),
        ..Default::default()
    };
    for _ in 0..5 {
        put(&store, attrs.clone(), CopyKind::Sole, b"x").await;
    }
    let all = store.list(&ListQuery::default()).await.unwrap();
    let all: Vec<FileId> = all.iter().map(|file| file.id).collect();
    let mut list = client.watch::<Files>(FilesQuery::default(), 2).unwrap();
    assert_eq!(ids(&until(&mut list, |_, _| true).await), all[..2]);
    list.extend(2);
    assert_eq!(ids(&until(&mut list, |_, _| true).await), all[..4]);
    list.extend(2);
    assert_eq!(ids(&until(&mut list, |_, _| true).await), all);
    assert_eq!(list.total_count(), 5);
}
