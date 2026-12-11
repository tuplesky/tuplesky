//! A journal file system that can fail its syncs on purpose (task-j05
//! step 5).
//!
//! [`FailpointFs`] is the real file system, `DefaultFileSystem`, with one
//! failpoint: armed with a marker, it watches the bytes written to the
//! journal's log files, and once a write has carried the marker, every
//! sync after it fails with an I/O error and persists nothing. A test puts
//! the marker in one request, so the sync that fails is the one that
//! request's journal group waited on, whatever else the journal wrote.
//! The pinned engine panics on a failed sync inside a write, which is the
//! fail-stop step 5 qualifies: the appender's panic ends the domain thread
//! and the process with the reason, a restart reopens the journal rather
//! than reuse the handle, and the marked request is either in the
//! reopened journal and replayed, or absent, and was never acknowledged.
//!
//! Unarmed it is the real file system and nothing else: each call goes
//! straight to `DefaultFileSystem`, after one branch on whether a marker
//! was set. A node arms it only from a test's environment (`coordd` reads
//! `COORDD_TEST_FAIL_JOURNAL_SYNC_AFTER_WRITE_OF`), as `coordd`'s other
//! test knobs.
//!
//! It also carries an optional hook, called before each write and each
//! sync of a log file reaches the kernel (task-j05 step 6): a test that
//! kills the process from the hook kills it at a chosen point among the
//! journal's writes. No hook, no call.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission};

use crate::journal::DirSync;

/// The message a failed sync carries, so the reason the process gives
/// names the failpoint.
pub const INJECTED_SYNC_FAILURE: &str = "injected journal sync failure (task-j05 step 5)";

/// A journal operation about to reach the kernel, as a hook sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalIo {
    /// A write of a log file's bytes.
    Write,
    /// A sync of a log file.
    Sync,
}

/// Called before each [`JournalIo`] (module docs).
pub type JournalIoHook = Arc<dyn Fn(JournalIo) + Send + Sync>;

/// What every handle and writer of one [`FailpointFs`] shares.
#[derive(Default)]
struct Armed {
    /// The bytes whose write arms the failure; none when unarmed.
    marker: Option<Vec<u8>>,
    /// Whether a write has carried the marker: every sync from then on
    /// fails.
    tripped: AtomicBool,
    /// Called before each write and sync, if set.
    hook: Option<JournalIoHook>,
}

impl std::fmt::Debug for JournalIoHookSet<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() { "Some(..)" } else { "None" })
    }
}

/// How [`Armed`]'s hook shows in its `Debug`.
struct JournalIoHookSet<'a>(&'a Option<JournalIoHook>);

impl Armed {
    fn hook(&self, io: JournalIo) {
        if let Some(hook) = &self.hook {
            hook(io);
        }
    }
}

impl std::fmt::Debug for Armed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Armed")
            .field("marker", &self.marker)
            .field("tripped", &self.tripped)
            .field("hook", &JournalIoHookSet(&self.hook))
            .finish()
    }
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
    /// The real file system; with `marker`, every sync after a write that
    /// carried those bytes fails. An empty marker arms nothing.
    pub fn new(marker: Option<Vec<u8>>) -> Self {
        FailpointFs {
            inner: DefaultFileSystem,
            armed: Arc::new(Armed {
                marker: marker.filter(|m| !m.is_empty()),
                tripped: AtomicBool::new(false),
                hook: None,
            }),
        }
    }

    /// This file system, calling `hook` before each write and sync.
    #[must_use]
    pub fn with_hook(self, hook: JournalIoHook) -> Self {
        let armed = Arc::new(Armed {
            marker: self.armed.marker.clone(),
            tripped: AtomicBool::new(self.armed.tripped.load(Ordering::SeqCst)),
            hook: Some(hook),
        });
        FailpointFs { armed, ..self }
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
        self.armed.hook(JournalIo::Sync);
        // A failed sync persists nothing past what earlier syncs did.
        if self.armed.marker.is_some() && self.armed.tripped.load(Ordering::SeqCst) {
            return Err(std::io::Error::other(INJECTED_SYNC_FAILURE));
        }
        self.inner.sync()
    }
}

/// A writer of a [`FailpointFs`]: the real one, watching for the marker.
pub struct FailpointWriter {
    inner: <DefaultFileSystem as FileSystem>::Writer,
    armed: Arc<Armed>,
}

impl std::io::Write for FailpointWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.armed.hook(JournalIo::Write);
        let written = self.inner.write(buf)?;
        if let Some(marker) = &self.armed.marker
            && buf[..written]
                .windows(marker.len())
                .any(|w| w == marker.as_slice())
        {
            self.armed.tripped.store(true, Ordering::SeqCst);
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl std::io::Seek for FailpointWriter {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl raft_engine::env::WriteExt for FailpointWriter {
    fn truncate(&mut self, offset: usize) -> std::io::Result<()> {
        self.inner.truncate(offset)
    }

    fn allocate(&mut self, offset: usize, size: usize) -> std::io::Result<()> {
        self.inner.allocate(offset, size)
    }
}

impl DirSync for FailpointFs {}

impl FileSystem for FailpointFs {
    type Handle = FailpointHandle;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = FailpointWriter;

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
        Ok(FailpointWriter {
            inner: self.inner.new_writer(handle.inner.clone())?,
            armed: self.armed.clone(),
        })
    }
}
