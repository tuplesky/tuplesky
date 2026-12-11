//! A hook on the projection file's writes and syncs (task-j05 step 6).
//!
//! A process that sets one ([`set_io_hook`]) has every generation it then
//! creates or opens run over [`HookedBackend`]: redb's own file backend,
//! with the hook called before each write, length change and sync reaches
//! the kernel. A test that kills the process from the hook kills it at a
//! chosen point among the projection's writes, as `coord-journal-raft-engine`'s
//! `FailpointFs` does for the journal's. A test's knob: `coordd` sets it only
//! from a test's environment, and only in a debug build. With none set, a
//! database is opened exactly as before.

use std::fs::File;
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};

/// A projection operation about to reach the kernel, as a hook sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionIo {
    /// A write of the database file's bytes.
    Write,
    /// A change of the database file's length.
    SetLen,
    /// A sync of the database file.
    Sync,
}

/// Called before each [`ProjectionIo`] (module docs).
pub type ProjectionIoHook = Arc<dyn Fn(ProjectionIo) + Send + Sync>;

static HOOK: OnceLock<ProjectionIoHook> = OnceLock::new();

/// Set this process's hook. The first call wins; a later one is refused
/// and returns its hook.
///
/// # Errors
/// The hook, when one was already set.
pub fn set_io_hook(hook: ProjectionIoHook) -> Result<(), ProjectionIoHook> {
    HOOK.set(hook)
}

/// Open the database file at `path` with `builder`, as redb's own
/// `create` (with `create`) or `open` does, under this process's hook if
/// one was set. Every file this crate opens is opened here.
pub(crate) fn open_file(
    builder: &redb::Builder,
    path: &std::path::Path,
    create: bool,
) -> Result<redb::Database, redb::DatabaseError> {
    let Some(hook) = HOOK.get() else {
        return if create {
            builder.create(path)
        } else {
            builder.open(path)
        };
    };
    let file = File::options()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .open(path)?;
    // `create_with_backend` opens a file that holds a database as it is,
    // and initializes only an empty one: the opens here have checked that
    // the file is not empty (an open never initializes).
    builder.create_with_backend(HookedBackend::new(file, hook.clone())?)
}

/// redb's file backend, with a hook before each write, length change and
/// sync (module docs).
pub struct HookedBackend {
    inner: FileBackend,
    hook: ProjectionIoHook,
}

impl std::fmt::Debug for HookedBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HookedBackend")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl HookedBackend {
    /// `file`, opened for reading and writing, under `hook`.
    ///
    /// # Errors
    /// What redb's file backend returns.
    pub fn new(file: File, hook: ProjectionIoHook) -> Result<Self, redb::DatabaseError> {
        Ok(HookedBackend {
            inner: FileBackend::new(file)?,
            hook,
        })
    }
}

impl StorageBackend for HookedBackend {
    fn len(&self) -> Result<u64, std::io::Error> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), std::io::Error> {
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), std::io::Error> {
        (self.hook)(ProjectionIo::SetLen);
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), std::io::Error> {
        (self.hook)(ProjectionIo::Sync);
        self.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
        (self.hook)(ProjectionIo::Write);
        self.inner.write(offset, data)
    }

    fn close(&self) -> Result<(), std::io::Error> {
        self.inner.close()
    }

    fn try_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.inner.try_lock_range(start, end)
    }

    fn try_lock_shared_range(
        &self,
        start: Bound<u64>,
        end: Bound<u64>,
    ) -> Result<bool, BackendError> {
        self.inner.try_lock_shared_range(start, end)
    }

    fn lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.inner.lock_range(start, end)
    }

    fn lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.inner.lock_shared_range(start, end)
    }

    fn unlock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.inner.unlock_range(start, end)
    }

    fn query_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.inner.query_lock_range(start, end)
    }
}
