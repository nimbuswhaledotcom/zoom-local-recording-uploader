//! Single-runner guard.
//!
//! Starting a run re-queues jobs an earlier run left `uploading`, which is only correct if
//! that earlier run is really gone. [`RunLock`] makes sure of it with an operating-system
//! advisory file lock: it is exclusive, never blocks, is released when the guard is dropped,
//! and is released by the OS when the process exits or is killed, so a crash never leaves a
//! stale lock behind (unlike a pid file). Any process that uses the same ledger, such as a
//! desktop app and a scheduled command-line run, takes the same lock.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};

use crate::{CoreError, Result};

/// Held for the duration of an upload run. Dropping it releases the lock.
#[derive(Debug)]
pub struct RunLock {
    // Kept open for as long as the lock is held. `None` for in-memory ledgers, which cannot
    // be shared with another process.
    file: Option<File>,
    path: Option<PathBuf>,
}

impl RunLock {
    /// Take the exclusive lock stored in the file at `path`, creating the file if needed.
    ///
    /// Returns [`CoreError::Busy`] immediately if another holder, in this or any other
    /// process, has it.
    pub fn acquire(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self {
                file: Some(file),
                path: Some(path.to_path_buf()),
            }),
            Err(TryLockError::WouldBlock) => Err(CoreError::Busy(format!(
                "another upload run is active (lock held on {}); wait for it to finish",
                path.display()
            ))),
            Err(TryLockError::Error(error)) => Err(CoreError::Io(error)),
        }
    }

    /// A guard that holds nothing, for ledgers that live only in memory.
    pub fn unshared() -> Self {
        Self {
            file: None,
            path: None,
        }
    }

    /// The lock file, when this guard holds one.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

impl Drop for RunLock {
    fn drop(&mut self) {
        // Closing the file releases the lock; unlocking first just makes that explicit.
        if let Some(file) = &self.file {
            let _ = file.unlock();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_is_exclusive_and_released_on_drop() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("run.lock");
        let first = RunLock::acquire(&path).unwrap();
        assert_eq!(first.path(), Some(path.as_path()));
        let error = RunLock::acquire(&path).unwrap_err();
        assert!(matches!(error, CoreError::Busy(_)), "{error}");
        assert!(error.to_string().contains("another upload run is active"));
        drop(first);
        RunLock::acquire(&path).expect("released after drop");
    }

    #[test]
    fn unshared_guards_never_conflict() {
        let _a = RunLock::unshared();
        let _b = RunLock::unshared();
    }
}
