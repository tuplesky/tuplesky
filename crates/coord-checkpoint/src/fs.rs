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

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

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
}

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
        let mut file = File::create(path)?;
        file.write_all(bytes)?;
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
}
