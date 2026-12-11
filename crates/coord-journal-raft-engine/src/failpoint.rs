//! A journal file system that can fail its syncs on purpose (task-j05
//! step 5).
//!
//! [`FailpointFs`] is the real file system, `DefaultFileSystem`, with one
//! failpoint: once armed with a count, every sync of a log file after that
//! many fails with an I/O error and persists nothing. The pinned engine
//! panics on a failed sync inside a write, which is the fail-stop step 5
//! qualifies: the appender's panic ends the domain thread and the process
//! with the reason, a restart reopens the journal rather than reuse the
//! handle, and the uncertain record is either in the reopened journal and
//! replayed, or absent and never acknowledged.
//!
//! Unarmed it is the real file system and nothing else: each call goes
//! straight to `DefaultFileSystem`, with one relaxed load before a sync.
//! A node arms it only from a test's environment (`coordd` reads
//! `COORDD_TEST_FAIL_JOURNAL_SYNC_AFTER`), as `coordd`'s other test knobs.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission};

use crate::journal::DirSync;

/// The message a failed sync carries, so the reason the process gives
/// names the failpoint.
pub const INJECTED_SYNC_FAILURE: &str = "injected journal sync failure (task-j05 step 5)";

/// What every handle of one [`FailpointFs`] shares.
#[derive(Debug, Default)]
struct Armed {
    /// Syncs still allowed before they fail; `u64::MAX` when unarmed.
    left: AtomicU64,
}

/// The real file system, with a failpoint on syncs (module docs).
pub struct FailpointFs {
    inner: DefaultFileSystem,
    armed: Arc<Armed>,
}

impl std::fmt::Debug for FailpointFs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailpointFs")
            .field("armed", &self.armed)
            .finish_non_exhaustive()
    }
}

impl Default for FailpointFs {
    fn default() -> Self {
        FailpointFs::new(None)
    }
}

impl FailpointFs {
    /// The real file system; with `fail_after`, every sync after that
    /// many fails.
    pub fn new(fail_after: Option<u64>) -> Self {
        FailpointFs {
            inner: DefaultFileSystem,
            armed: Arc::new(Armed {
                left: AtomicU64::new(fail_after.unwrap_or(u64::MAX)),
            }),
        }
    }
}

/// A handle of a [`FailpointFs`].
pub struct FailpointHandle {
    inner: Arc<<DefaultFileSystem as FileSystem>::Handle>,
    armed: Arc<Armed>,
}

impl Handle for FailpointHandle {
    fn truncate(&self, offset: usize) -> std::io::Result<()> {
        self.inner.truncate(offset)
    }

    fn file_size(&self) -> std::io::Result<usize> {
        self.inner.file_size()
    }

    fn sync(&self) -> std::io::Result<()> {
        let left = self.armed.left.load(Ordering::Relaxed);
        if left != u64::MAX {
            // Armed: take one, or fail once none are left. A failed sync
            // persists nothing past what earlier syncs did.
            let taken = self
                .armed
                .left
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            if taken.is_err() {
                return Err(std::io::Error::other(INJECTED_SYNC_FAILURE));
            }
        }
        self.inner.sync()
    }
}

impl DirSync for FailpointFs {}

impl FileSystem for FailpointFs {
    type Handle = FailpointHandle;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = <DefaultFileSystem as FileSystem>::Writer;

    fn create<P: AsRef<Path>>(&self, path: P) -> std::io::Result<Self::Handle> {
        Ok(FailpointHandle {
            inner: Arc::new(self.inner.create(path)?),
            armed: self.armed.clone(),
        })
    }

    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> std::io::Result<Self::Handle> {
        Ok(FailpointHandle {
            inner: Arc::new(self.inner.open(path, perm)?),
            armed: self.armed.clone(),
        })
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> std::io::Result<()> {
        self.inner.delete(path)
    }

    fn rename<P: AsRef<Path>>(&self, src: P, dst: P) -> std::io::Result<()> {
        self.inner.rename(src, dst)
    }

    fn new_reader(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Reader> {
        self.inner.new_reader(handle.inner.clone())
    }

    fn new_writer(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Writer> {
        self.inner.new_writer(handle.inner.clone())
    }
}
