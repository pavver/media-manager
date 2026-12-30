//! Cleanup rules on a real store. The choice of files is tested next to the planner.

use crate::support::*;
use media_manager::cleanup::{Copies, Criteria, Filter, Guard, OrderBy, Policy, Rule, Trigger};
use media_manager::{CopyKind, Error, Event, FileAttrs, FileInfo, FileState, ListQuery};
use std::cmp::Ordering;
use std::time::Duration;
use tempfile::TempDir;

fn rule(name: &str, trigger: Trigger, order: Vec<OrderBy>) -> Rule {
    Rule {
        name: name.into(),
        select: Filter::everything(),
        copies: Copies::Replaceable,
        trigger,
        order,
        guard: Guard::default(),
    }
}

fn policy(rules: Vec<Rule>) -> Policy {
    Policy { rules }
}

#[tokio::test]
async fn the_background_task_keeps_a_limit() {
    let dir = TempDir::new().unwrap();
    let limit = rule("limit", Trigger::TotalBytes(250), vec![OrderBy::Oldest]);
    let builder = builder(dir.path()).await.cleanup(policy(vec![limit]));
    let store = builder.build().await.unwrap();
    let mut events = store.events();
    let mut files = Vec::new();
    for _ in 0..3 {
        files.push(
            put(
                &store,
                FileAttrs::default(),
                CopyKind::Replaceable,
                &[0; 100],
            )
            .await,
        );
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let expected = Event::Removed {
        id: files[0].id,
        rule: Some("limit".into()),
    };
    let removed = async { while events.recv().await.unwrap() != expected {} };
    tokio::time::timeout(Duration::from_secs(5), removed)
        .await
        .unwrap();
    let left = store.list(&ListQuery::default()).await.unwrap();
    assert_eq!(left, [files[2].clone(), files[1].clone()]);
    assert!(!files[0].path.exists());
}

#[tokio::test]
async fn a_consumed_book_goes_when_its_reader_closes() {
    let dir = TempDir::new().unwrap();
    let consumed = Trigger::SinceConsumed(Duration::ZERO);
    let builder = builder(dir.path()).await;
    let store = builder
        .cleanup(policy(vec![rule("listened", consumed, vec![])]))
        .build()
        .await
        .unwrap();
    let book = put(&store, FileAttrs::default(), CopyKind::Replaceable, b"book").await;
    let other = put(
        &store,
        FileAttrs::default(),
        CopyKind::Replaceable,
        b"other",
    )
    .await;
    let reader = store.read(book.id, ..).await.unwrap();
    store.set_consumed(book.id, true).await.unwrap();
    assert!(store.plan_cleanup().await.unwrap().deletions.is_empty());
    tokio::time::sleep(Duration::from_millis(50)).await;
    store.get(book.id).await.unwrap();
    drop(reader);
    let gone = async {
        while !matches!(store.get(book.id).await, Err(Error::NotFound)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), gone)
        .await
        .unwrap();
    store.get(other.id).await.unwrap();
}

#[tokio::test]
async fn a_plan_deletes_nothing_and_an_unmet_limit_is_told_once() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let locked = put(
        &store,
        FileAttrs::default(),
        CopyKind::Replaceable,
        &[0; 100],
    )
    .await;
    let free = put(
        &store,
        FileAttrs::default(),
        CopyKind::Replaceable,
        &[0; 100],
    )
    .await;
    store.set_locked(locked.id, true).await.unwrap();
    let mut events = store.events();
    // Too young to be touched by the background task, so that only the calls below act.
    let mut limit = rule("limit", Trigger::TotalBytes(60), vec![]);
    limit.guard.min_age = Duration::from_millis(400);
    store.set_cleanup(policy(vec![limit])).unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    let plan = store.plan_cleanup().await.unwrap();
    assert_eq!(plan.deletions.len(), 1);
    assert_eq!(store.list(&ListQuery::default()).await.unwrap().len(), 2);
    let report = store.clean_up().await.unwrap();
    assert_eq!(
        (report.deleted[0].id, report.deleted[0].bytes),
        (free.id, 100)
    );
    assert_eq!(
        (report.unmet[0].rule.as_str(), report.unmet[0].excess),
        ("limit", 40)
    );
    store.clean_up().await.unwrap();
    let mut told = 0;
    while let Ok(event) = events.try_recv() {
        told += usize::from(matches!(event, Event::LimitUnmet { .. }));
    }
    assert_eq!(told, 1);
    assert_eq!(
        store.get(locked.id).await.unwrap().state,
        FileState::Complete
    );
}

struct ByName;

impl Criteria for ByName {
    fn matches(&self, name: &str, file: &FileInfo) -> bool {
        file.attrs.name.as_deref() == Some(name)
    }

    fn compare(&self, _name: &str, a: &FileInfo, b: &FileInfo) -> Ordering {
        a.attrs.name.cmp(&b.attrs.name)
    }
}

#[tokio::test]
async fn custom_criteria_need_the_application() {
    let mut custom = rule("custom", Trigger::Count(0), vec![]);
    custom.select = Filter::Not(Box::new(Filter::Custom("keep".into())));
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let refused = store.set_cleanup(policy(vec![custom.clone()]));
    assert!(matches!(refused, Err(Error::NoCriteria)));
    let mut nested = custom.clone();
    nested.select = Filter::All(vec![Filter::Any(vec![Filter::Custom("keep".into())])]);
    let refused = store.set_cleanup(policy(vec![nested]));
    assert!(matches!(refused, Err(Error::NoCriteria)));
    let twins = vec![rule("a", Trigger::Count(1), vec![]); 2];
    let refused = store.set_cleanup(policy(twins));
    assert!(matches!(refused, Err(Error::DuplicateRule(name)) if name == "a"));
    store.close().await;

    let builder = builder(dir.path()).await.criteria(ByName);
    let store = builder.build().await.unwrap();
    for name in ["keep", "drop"] {
        let attrs = FileAttrs {
            name: Some(name.into()),
            ..Default::default()
        };
        put(&store, attrs, CopyKind::Replaceable, b"x").await;
    }
    store.set_cleanup(policy(vec![custom])).unwrap();
    store.clean_up().await.unwrap();
    let left = store.list(&ListQuery::default()).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].attrs.name.as_deref(), Some("keep"));
}

#[tokio::test]
async fn rules_obey_a_changed_copy_kind_and_an_order_of_the_application() {
    let dir = TempDir::new().unwrap();
    let store = builder(dir.path()).await.criteria(ByName);
    let store = store.build().await.unwrap();
    let mut files = Vec::new();
    for name in ["b", "a", "c"] {
        let attrs = FileAttrs {
            name: Some(name.into()),
            ..Default::default()
        };
        files.push(put(&store, attrs, CopyKind::Sole, b"x").await.id);
    }
    let by_name = vec![OrderBy::Custom("name".into())];
    let limit = rule("limit", Trigger::Count(2), by_name);
    store.set_cleanup(policy(vec![limit])).unwrap();
    // The only copies are not for this rule.
    assert!(store.clean_up().await.unwrap().deleted.is_empty());
    for &id in &files {
        store
            .set_copy_kind(id, CopyKind::Replaceable)
            .await
            .unwrap();
    }
    store.clean_up().await.unwrap();
    let mut left = store.list(&ListQuery::default()).await.unwrap();
    left.sort_by_key(|file| file.attrs.name.clone());
    let left: Vec<_> = left.iter().map(|file| file.id).collect();
    assert_eq!(left, [files[0], files[2]]);
}
