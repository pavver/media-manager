//! Kills a process that is writing, downloading and deleting, again and again, and checks that
//! the store it leaves behind is whole.

use crate::support::*;
use media_manager::{CopyKind, FileAttrs, FileState, ListQuery, Origin, Store};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

const DIR: &str = "MEDIA_MANAGER_CRASH_DIR";
const ROUNDS: u64 = 12;

async fn open_at(dir: &std::path::Path) -> Store {
    let source = Fake::new(content(MB));
    let builder = builder(dir).await.source("fake", source);
    builder.build().await.unwrap()
}

/// The victim: does nothing unless the test below starts it.
#[tokio::test(flavor = "multi_thread")]
async fn victim() {
    let Some(dir) = std::env::var_os(DIR).map(PathBuf::from) else {
        return;
    };
    let store = open_at(&dir).await;
    let mut round = 0u64;
    loop {
        round += 1;
        let key = format!("{}-{round}", std::process::id());
        let fetched = store
            .fetch(Origin::new("fake", key), FileAttrs::default())
            .await
            .unwrap();
        let mut recording = store
            .record(FileAttrs::default(), CopyKind::Sole)
            .await
            .unwrap();
        recording.write(&content(200_000)).await.unwrap();
        recording.save().await.unwrap();
        recording.finish().await.unwrap();
        let old = store.list(&ListQuery::default()).await.unwrap();
        for file in old.iter().skip(6) {
            store.remove(file.id).await.unwrap();
        }
        drop(fetched);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_process_leaves_a_whole_store() {
    let dir = TempDir::new().unwrap();
    let mut mended = 0;
    for round in 0..ROUNDS {
        let mut victim = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash::victim"])
            .env(DIR, dir.path())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300 + round * 37)).await;
        assert!(
            victim.try_wait().unwrap().is_none(),
            "the victim ended by itself"
        );
        victim.kill().unwrap();
        victim.wait().unwrap();

        let store = open_at(dir.path()).await;
        let report = store.recovery().clone();
        assert!(report.orphans.is_empty(), "{report:?}");
        assert!(report.missing.is_empty(), "{report:?}");
        assert!(report.to_fetch_again.is_empty(), "{report:?}");
        mended += report.deletions_finished + report.interrupted.len();
        let whole = content(MB);
        for file in store.list(&ListQuery::default()).await.unwrap() {
            assert_ne!(file.state, FileState::Recording);
            let got = read_all(store.read(file.id, ..).await.unwrap())
                .await
                .unwrap();
            assert!(got == whole[..got.len()], "wrong bytes in {file:?}");
            assert!(!got.is_empty());
        }
        store.close().await;
        assert_eq!(*open_at(dir.path()).await.recovery(), Default::default());
    }
    println!("deletions and recordings mended: {mended}");
}
