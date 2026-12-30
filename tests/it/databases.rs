//! The same life of a file on the other databases. Set the URL of an empty database to run them.

use crate::support::*;
use media_manager::cleanup::Filter;
use media_manager::{CopyKind, Error, FileAttrs, FileState, ListQuery, Origin, Store};
use tempfile::TempDir;

async fn live_through(variable: &str) {
    let Ok(url) = std::env::var(variable) else {
        println!("SKIPPED: {variable} is not set");
        return;
    };
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(MB));
    let open = async || {
        let db = sea_orm::Database::connect(&url).await.unwrap();
        let builder = Store::builder(dir.path(), db).source("fake", source.clone());
        builder.build().await.unwrap()
    };
    let store = open().await;
    let mut ids = Vec::new();
    for key in ["abc", "ABC", "abc"] {
        let origin = Origin::new("fake", key);
        ids.push(store.fetch(origin, FileAttrs::default()).await.unwrap().id);
    }
    assert!(ids[0] == ids[2] && ids[0] != ids[1], "keys differ in case");
    for id in &ids[..2] {
        store.remove(*id).await.unwrap();
    }
    let fetched = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let info = wait_until(&store, fetched.id, |i| i.state == FileState::Complete).await;
    let child = FileAttrs {
        parent: Some(info.id),
        ..Default::default()
    };
    let child = put(&store, child, CopyKind::Sole, b"cover").await;
    store.set_locked(child.id, true).await.unwrap();
    store.set_locked(child.id, true).await.unwrap();
    store.close().await;

    let store = open().await;
    assert_eq!(*store.recovery(), Default::default());
    assert_eq!(store.list(&ListQuery::default()).await.unwrap().len(), 2);
    assert!(matches!(store.remove(info.id).await, Err(Error::Locked(_))));
    let derived = Filter::Parent(info.id);
    assert_eq!(store.set_locked_where(&derived, false).await.unwrap(), 1);
    assert_eq!(store.set_consumed_where(&derived, true).await.unwrap(), 1);
    assert_eq!(store.stats(&derived).await.unwrap().total.bytes, 5);
    store.remove(info.id).await.unwrap();
    assert!(store.list(&ListQuery::default()).await.unwrap().is_empty());
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres() {
    live_through("TEST_POSTGRES_URL").await;
}

#[cfg(feature = "mysql")]
#[tokio::test]
async fn mysql() {
    live_through("TEST_MYSQL_URL").await;
}
