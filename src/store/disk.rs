//! The directory of the store: its lock, the mark that ties it to a database, the managed files.

use crate::error::Error;
use crate::types::FileId;
use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;

const LOCK: &str = "lock";
const MARK: &str = "store-id";
const FILES: &str = "files";

pub(super) fn files_dir(dir: &Path) -> PathBuf {
    dir.join(FILES)
}

/// Held for as long as the store is open; the system releases it even after a crash.
pub(super) struct DirLock {
    _file: File,
}

pub(super) fn lock(dir: &Path) -> Result<DirLock, Error> {
    let files = files_dir(dir);
    fs::create_dir_all(&files).map_err(Error::io(files))?;
    let path = dir.join(LOCK);
    let file = File::create(&path).map_err(Error::io(&path))?;
    match file.try_lock() {
        Ok(()) => Ok(DirLock { _file: file }),
        Err(TryLockError::WouldBlock) => Err(Error::InUse(dir.to_owned())),
        Err(TryLockError::Error(source)) => Err(Error::Io { path, source }),
    }
}

/// Check that the directory belongs to the database that knows it as `known`. Returns the id the
/// database must save when it has none yet.
pub(super) fn check_mark(dir: &Path, known: Option<&str>) -> Result<Option<String>, Error> {
    let path = dir.join(MARK);
    let wrong = |reason| Error::WrongDirectory {
        dir: dir.to_owned(),
        reason,
    };
    let mark = match fs::read_to_string(&path) {
        Ok(mark) => Some(mark),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(source) => return Err(Error::Io { path, source }),
    };
    match (known, mark) {
        (Some(known), Some(mark)) if known == mark => Ok(None),
        (Some(_), Some(_)) => Err(wrong("it holds the files of another store")),
        (Some(_), None) => Err(wrong("it has no store-id file; is the disk mounted?")),
        // The mark is written before the database learns it, so a crash in between ends here.
        (None, Some(mark)) if managed_files(dir)?.is_empty() => Ok(Some(mark)),
        (None, Some(_)) => Err(wrong("it holds files the database knows nothing about")),
        (None, None) => {
            let mark = Uuid::new_v4().to_string();
            write_durably(&path, mark.as_bytes())?;
            Ok(Some(mark))
        }
    }
}

fn write_durably(path: &Path, content: &[u8]) -> Result<(), Error> {
    let temporary = path.with_extension("new");
    let mut file = File::create(&temporary).map_err(Error::io(&temporary))?;
    file.write_all(content).map_err(Error::io(&temporary))?;
    file.sync_all().map_err(Error::io(&temporary))?;
    fs::rename(&temporary, path).map_err(Error::io(path))?;
    sync_parent(path)
}

/// Make the content of a file that somebody else wrote survive a power loss.
pub(super) fn sync(path: &Path) -> Result<(), Error> {
    let file = File::options().write(true).open(path);
    let file = file.map_err(Error::io(path))?;
    file.sync_all().map_err(Error::io(path))?;
    sync_parent(path)
}

/// Make the entry of `path` in its directory survive a power loss.
pub(super) fn sync_parent(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        let opened = File::open(dir).map_err(Error::io(dir))?;
        opened.sync_all().map_err(Error::io(dir))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Make the directory for a managed file, durably.
pub(super) fn make_parent(path: &Path) -> Result<(), Error> {
    let Some(dir) = path.parent() else {
        return Ok(());
    };
    match fs::create_dir(dir) {
        Ok(()) => sync_parent(dir),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(source) => Err(Error::Io {
            path: dir.to_owned(),
            source,
        }),
    }
}

/// Erase a managed file; one that is already gone is fine.
pub(super) fn erase(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path) {
        Ok(()) => sync_parent(path),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::Io {
            path: path.to_owned(),
            source,
        }),
    }
}

/// Size of a regular file; `None` when there is none.
pub(super) fn size_of(path: &Path) -> Result<Option<u64>, Error> {
    match fs::metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
        Ok(_) => Ok(None),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(None),
        Err(source) => Err(Error::Io {
            path: path.to_owned(),
            source,
        }),
    }
}

/// Everything under `files/` that the index does not know.
pub(super) fn orphans(dir: &Path, known: &HashSet<FileId>) -> Result<Vec<PathBuf>, Error> {
    let mut found = managed_files(dir)?;
    found.retain(|path| {
        let name = path.file_name().and_then(|name| name.to_str());
        let id = name.and_then(|name| name.parse().ok());
        !id.is_some_and(|id| known.contains(&id))
    });
    Ok(found)
}

fn managed_files(dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let mut found = Vec::new();
    let mut dirs = vec![files_dir(dir)];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).map_err(Error::io(&dir))? {
            let entry = entry.map_err(Error::io(&dir))?;
            let kind = entry.file_type().map_err(Error::io(entry.path()))?;
            if kind.is_dir() {
                dirs.push(entry.path());
            } else {
                found.push(entry.path());
            }
        }
    }
    Ok(found)
}
