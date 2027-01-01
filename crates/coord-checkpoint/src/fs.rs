//! The file system the checkpoint image stores write through (task-j05,
//! step 4).
//!
//! [`crate::store`]'s two stores do every file and directory operation
//! through [`ImageFs`], so a crash test can put the images on a seam that
//! keeps what the process sees apart from what survives a crash
//! (`coord-checkpoint-faultkit`), on the same power line as the journal's
//! and the projection's kits. A running node uses [`RealFs`], which is
//! `std::fs` and nothing else.
//!
//! The operations are the stores' own, not a general file system: a
//! file is only ever written whole and synced ([`ImageFs::write_synced`]),
//! because an image's files are written once and never appended to. An
//! image's file is only ever read whole and bounded
//! ([`ImageFs::read_bounded`]), and a segment's of executed history, whose
//! length its own index gives, a range at a time ([`ImageFs::read_range`]).

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

/// What of a file goes to the device at a time.
const PIECE_BYTES: usize = 256 * 1024;

/// The slowest a file is written, however long it may take.
const SLOWEST_BYTES_A_SECOND: f64 = (8 << 20) as f64;

/// How long a process waits for one that is ending to let go of a file it
/// holds ([`ImageFs::hold`]).
const HOLDER_ENDS_WITHIN: Duration = Duration::from_millis(500);

/// What keeps a file held ([`ImageFs::hold`]).
pub type Held = Arc<dyn Any + Send + Sync>;

/// One entry of a directory listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The entry's name. A name that is not UTF-8 is never one of the
    /// stores', so it is left out of the listing.
    pub name: String,
    /// Whether the entry is a directory.
    pub is_dir: bool,
}

/// The operations the image stores perform, each one the store's unit of
/// crash safety.
pub trait ImageFs: fmt::Debug + Send + Sync {
    /// Create `path` and every missing parent.
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;
    /// Create the directory `path`, whose parent exists.
    fn create_dir(&self, path: &Path) -> io::Result<()>;
    /// Remove `path` and everything under it.
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;
    /// Create (or replace) the file `path`, write `bytes`, and sync the
    /// file itself. Its directory entry is durable only once a
    /// [`ImageFs::sync_dir`] of its directory follows.
    fn write_synced(&self, path: &Path, bytes: &[u8]) -> io::Result<()>;
    /// [`ImageFs::write_synced`], taking up to `over` about it, to leave the
    /// device to others.
    fn write_synced_over(&self, path: &Path, bytes: &[u8], over: Duration) -> io::Result<()> {
        let _ = over;
        self.write_synced(path, bytes)
    }
    /// Sync one directory's own entries, so a creation, rename or removal
    /// inside it survives a crash.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    /// Rename `from` to `to` within one directory.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// The entries of the directory `path`.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<Entry>>;
    /// The file `path`'s bytes, at most `bound + 1` of them: one byte over
    /// is read deliberately, so a file that is too long is seen as such.
    fn read_bounded(&self, path: &Path, bound: u64) -> io::Result<Vec<u8>>;
    /// The file `path`'s length.
    fn file_len(&self, path: &Path) -> io::Result<u64>;
    /// `len` bytes of the file `path` from `offset`; fewer is an error.
    fn read_range(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    /// Remove the file `path`.
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    /// Whether anything is at `path`.
    fn exists(&self, path: &Path) -> bool;
    /// Whether a directory is at `path`.
    fn is_dir(&self, path: &Path) -> bool;
    /// Hold the file `path` against every other process until what is returned
    /// is dropped, creating it if it isn't there. One that another process
    /// holds is refused as [`io::ErrorKind::ResourceBusy`]. This process may
    /// hold it more than once. A file system that no other process sees has
    /// nothing to hold.
    fn hold(&self, path: &Path) -> io::Result<Held> {
        let _ = path;
        Ok(Arc::new(()))
    }
}

/// The files this process holds ([`ImageFs::hold`]): a lock is an open file's,
/// so a second one here would be refused as another process's is.
static HELD: Mutex<BTreeMap<PathBuf, Weak<File>>> = Mutex::new(BTreeMap::new());

/// The real file system, through `std::fs`.
#[derive(Clone, Copy, Debug, Default)]
pub struct RealFs;

impl ImageFs for RealFs {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::remove_dir_all(path)
    }

    fn write_synced(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.write_synced_over(path, bytes, Duration::ZERO)
    }

    /// A piece at a time, each on its way to the device before the next is
    /// written: the sync at the end would otherwise hand it all of them at
    /// once, and the journal's syncs wait behind them.
    fn write_synced_over(&self, path: &Path, bytes: &[u8], over: Duration) -> io::Result<()> {
        let mut file = File::create(path)?;
        if !coord_writeback::supported(&file) {
            file.write_all(bytes)?;
            return file.sync_all();
        }
        let started = Instant::now();
        let over = over.min(Duration::from_secs_f64(
            bytes.len() as f64 / SLOWEST_BYTES_A_SECOND,
        ));
        let (mut at, mut before) = (0, 0..0);
        for piece in bytes.chunks(PIECE_BYTES) {
            file.write_all(piece)?;
            let range = at..at + piece.len() as u64;
            // An error of either is told once, and the sync after it would
            // succeed over what the device never took: the file is given up.
            coord_writeback::start(&file, range.clone())?;
            coord_writeback::wait(&file, before)?;
            at = range.end;
            before = range;
            let due = over.mul_f64(at as f64 / bytes.len() as f64);
            std::thread::sleep(due.saturating_sub(started.elapsed()));
        }
        file.sync_all()
    }

    /// Opening a directory for reading is enough to sync it on the
    /// platforms this build supports.
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        File::open(path)?.sync_all()
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<Entry>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            out.push(Entry {
                name,
                is_dir: entry.file_type()?.is_dir(),
            });
        }
        Ok(out)
    }

    fn read_bounded(&self, path: &Path, bound: u64) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take(bound.saturating_add(1))
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn file_len(&self, path: &Path) -> io::Result<u64> {
        Ok(fs::metadata(path)?.len())
    }

    fn read_range(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    fn is_dir(&self, path: &Path) -> bool {
        path.is_dir()
    }

    fn hold(&self, path: &Path) -> io::Result<Held> {
        let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        };
        let at = fs::canonicalize(dir)?.join(name);
        let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(file) = held.get(&at).and_then(Weak::upgrade) {
            return Ok(file);
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&at)?;
        let asked = Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(TryLockError::Error(e)) => return Err(e),
                Err(TryLockError::WouldBlock) if asked.elapsed() < HOLDER_ENDS_WITHIN => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(TryLockError::WouldBlock) => {
                    return Err(io::Error::new(
                        io::ErrorKind::ResourceBusy,
                        format!("another process holds {}", at.display()),
                    ));
                }
            }
        }
        let file = Arc::new(file);
        held.retain(|_, file| file.strong_count() > 0);
        held.insert(at, Arc::downgrade(&file));
        Ok(file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file written over a time is the bytes given, and takes that time;
    /// but never longer than the slowest rate allows, and an empty one none.
    #[test]
    fn a_file_is_written_whole_over_the_time_it_may_take() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        let bytes: Vec<u8> = (0..PIECE_BYTES as u32 * 5 / 2)
            .map(|i| (i / 3) as u8)
            .collect();
        let slowest = Duration::from_secs_f64(bytes.len() as f64 / SLOWEST_BYTES_A_SECOND);
        for (over, least) in [
            (Duration::ZERO, Duration::ZERO),
            (slowest / 2, slowest / 2),
            (Duration::MAX, slowest),
        ] {
            let started = Instant::now();
            RealFs.write_synced_over(&path, &bytes, over).unwrap();
            assert!(started.elapsed() >= least);
            assert!(fs::read(&path).unwrap() == bytes);
        }
        RealFs.write_synced_over(&path, b"", Duration::MAX).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"");
    }
}
