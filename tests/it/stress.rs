//! Many tasks at once, with calls abandoned in the middle as an application does on a timeout.

use crate::support::*;
use media_manager::{CopyKind, Error, FileAttrs, FileState, ListQuery, Origin, Store};
use std::time::Duration;
use tempfile::TempDir;

const TASKS: u64 = 12;
const STEPS: u64 = 60;
const SIZE: usize = 600_000;

/// A small generator, so that a failure can be repeated with the same seed.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % sides
    }
}

fn is_expected(error: &Error) -> bool {
    matches!(
        error,
        Error::NotFound
            | Error::Removed
            | Error::Incomplete(_)
            | Error::Busy(_)
            | Error::Recording(_)
            | Error::NotWritable(_)
    )
}

async fn step(store: &Store, dice: &mut Dice, whole: &[u8]) -> Result<(), Error> {
    let action = dice.roll(8);
    if action < 2 {
        let origin = Origin::new("fake", dice.roll(10).to_string());
        return store.fetch(origin, FileAttrs::default()).await.map(drop);
    }
    if action == 2 {
        let mut writer = store.record(FileAttrs::default(), CopyKind::Sole).await?;
        writer.write(&whole[..100_000]).await?;
        writer.write(&whole[100_000..200_000]).await?;
        return writer.finish().await.map(drop);
    }
    let files = store.list(&ListQuery::default()).await?;
    if files.is_empty() {
        return Ok(());
    }
    let id = files[dice.roll(files.len() as u64) as usize].id;
    match action {
        3 => store.remove(id).await,
        4 => store.pause(id).await,
        _ => {
            let start = dice.roll(SIZE as u64);
            let got = read_all(store.read(id, start..start + 150_000).await?).await?;
            let end = (start as usize + got.len()).min(whole.len());
            assert!(got == whole[(start as usize).min(end)..end], "wrong bytes");
            Ok(())
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn abandoned_and_concurrent_calls_leave_a_whole_store() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(SIZE));
    let store = open_with(&dir, &source).await;
    let tasks = (1..=TASKS).map(|seed| {
        let store = store.clone();
        tokio::spawn(async move {
            let whole = content(SIZE);
            let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            for _ in 0..STEPS {
                let patience = Duration::from_micros(200 + dice.roll(20_000));
                let done = tokio::time::timeout(patience, step(&store, &mut dice, &whole)).await;
                if let Ok(Err(error)) = done {
                    assert!(is_expected(&error), "seed {seed}: {error:?}");
                }
            }
        })
    });
    for task in tasks.collect::<Vec<_>>() {
        task.await.unwrap();
    }
    let settled = async {
        let recording = |f: &media_manager::FileInfo| f.state == FileState::Recording;
        while store
            .list(&ListQuery::default())
            .await
            .unwrap()
            .iter()
            .any(recording)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let settled = tokio::time::timeout(Duration::from_secs(5), settled).await;
    assert!(settled.is_ok(), "a recording was left without a writer");
    store.close().await;

    let store = open_with(&dir, &source).await;
    assert_eq!(*store.recovery(), Default::default());
    let whole = content(SIZE);
    for file in store.list(&ListQuery::default()).await.unwrap() {
        let got = read_all(store.read(file.id, ..).await.unwrap())
            .await
            .unwrap();
        assert!(got == whole[..got.len()]);
    }
}
