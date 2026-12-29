//! The tail guard: the only truncations the pinned engine may make at
//! open are of a torn, unacknowledged write (task-j05 step 2, #211).
//!
//! Under `TolerateTailCorruption` the pinned engine treats the first broken
//! batch it reads in the last log file as a torn tail, truncates the file
//! there and syncs (`pipe_builder.rs`), and a broken file header the same
//! way, at offset 0. It also truncates at a last batch whose entries block
//! fails its checksum, in any file. One damaged byte anywhere in the last
//! file then silently drops every acknowledged group after it, and the
//! file's own evidence with them.
//!
//! [`TailGuard`] wraps the engine's [`FileSystem`]. Every truncation the
//! engine asks of a file handle (`Handle::truncate`, which the pinned
//! engine calls only from recovery) is checked first, against the file's
//! bytes, and refused unless what it would remove is the remains of one
//! write that never finished:
//!
//! * **Only the last file of its queue.** Rotation closes, and so syncs, a
//!   file before it creates the next, so nothing in a file with a later
//!   one after it is torn.
//! * **A file header only if nothing follows it.** A file's header is
//!   synced before anything in the file is acknowledged: a rotated file's
//!   by `rotate_imp` before its first batch, the first file's by `create`
//!   with the identity record, and a header the engine's open rewrites by
//!   the adapter's sync once the open returns. So a truncation at offset
//!   0 is let through only where the file holds nothing but zeros, and a
//!   header that does not decode, zeros or not, with any data after it is
//!   refused: only a creation never acknowledged could leave that, and
//!   refusing it loses nothing.
//! * **Only one batch, the last.** Recycling is off and the adapter writes
//!   every group with `sync`, so after the last synced batch there are only
//!   the engine's preallocated zeros and those [`GuardedWriter`] writes over
//!   them, or the remains of the one batch in flight. Refused: a non-zero byte past the end the broken batch's
//!   header claims. Inside that end nothing is searched: those are the
//!   batch's own bytes, a tenant's payload among them, which can hold
//!   anything a batch looks like. Where the broken batch's header doesn't
//!   decode, its end is unknown, and a whole batch anywhere after it (a
//!   well-formed header whose item block's checksum matches) is refused.
//! * **Only a batch that was not written whole.** A batch's item block is
//!   its last part and ends in a checksum. If the block's checksum matches
//!   at some end, the batch was written whole there, and a header that
//!   claims another length is damage. (A length flipped upward would
//!   otherwise claim the preallocated zeros after the batch as its own
//!   unwritten sectors.)
//! * **Only a write that did not finish.** A batch whose checksum, its last
//!   four bytes, is zero, or that claims to run past the end of the file,
//!   was cut short: a buffered write can stop at any byte. Otherwise
//!   (etcd's torn-entry test) the broken batch is split at sector
//!   boundaries ([`SECTOR_BYTES`]) and is torn only if one of those parts
//!   is all zeros: a write that did not finish leaves at least one sector
//!   it never reached, still holding the preallocated zeros, and a bit
//!   flip, or any damage to a batch written whole, leaves none. A batch
//!   header that does not decode is torn only if one of its own parts is
//!   all zeros; the batch's end is then unknown, and the write is taken to
//!   run to the end of the file.
//!
//! A refusal happens before the truncation reaches the file, so the file
//! keeps its evidence, and the open fails with
//! [`TailRefused`](crate::guard::TailRefused), which names the file, the
//! position and the reason. A voter that refuses to open is recovered from
//! its peers; one that opened short would have forgotten votes it
//! acknowledged.
//!
//! **What it assumes.** A sector is written whole or not at all. A device
//! that tears inside a sector can leave a torn write with no all-zero
//! part, which is refused as damage: safe, but a crash that needs its
//! peers. So is a torn write whose only unwritten part is a sliver too
//! short to tell from a batch's own zeros.
//!
//! **What it lets through.** It reads the tail of one file, so damage that
//! leaves a tail shaped like a torn write is taken for one. Each of these
//! loses acknowledged groups with no refusal; what would catch them is an
//! independent record of the synced head (the projection's stamp, under
//! `strict` and only for records it had committed, or the peers):
//! * damage to the last batch, with nothing after it, when the batch has a
//!   sector part of zeros, whether its own bytes were zeros there or the
//!   device lost a sector it had written;
//! * the last batch's four checksum bytes zeroed, read as a write that
//!   stopped short;
//! * zeros from a sector boundary to the end of the file, over whole
//!   batches: that batch and every later one go;
//! * the file cut at a sector or batch boundary (a cut on a batch boundary
//!   never reaches the guard: the engine reads a clean end);
//! * the last file deleted;
//! * two damages to one batch: its length flipped to claim an end in the
//!   zeros past the data, together with any byte its item block's
//!   checksum covers (not only the checksum itself) or its item offset.
//!   That batch and every later one go, since nothing inside the claimed
//!   extent is searched (above); on a file's first batch the open then
//!   answers `NotInitialized` (#211 re-review).
//!
//! **What it refuses that a crash can leave:**
//! * nothing a purge leaves: it writes several batches to the `.rewrite`
//!   queue before it syncs, so a crash inside the run could leave a torn
//!   batch with another after it, which this guard would refuse. The
//!   guard's writer syncs a rewrite file after each write
//!   ([`GuardedWriter`], task-d141), so a rewrite file, like an append
//!   file, has at most one unfinished write;
//! * where a broken batch's header doesn't decode, the bytes after it are
//!   searched, so a tenant's payload holding a whole batch's shape, in a
//!   write torn inside its header's sector, is refused. So is a payload
//!   with too many batch-shaped headers to rule one out within the
//!   search's bound (a few passes over the tail). In a 64 KiB tail, 24
//!   such headers reach it: 384 bytes of a value (#211 re-review).
//!
//! **After a refusal.** It names the file, the offset and the reason. The
//! voter stays down: it is rebuilt from its peers by replacing it
//! (task-d41, with task-d32's learner), and until that lands there is no
//! supported repair, which a domain of three or five tolerates for one
//! voter. A majority refusing is a lost quorum, and recovery is a restore
//! from backup (`docs/operations/disaster-recovery.md`). Truncating by
//! hand at the named offset is not a supported step: it discards every
//! acknowledged group after that offset.
//!
//! **A file header of zeros** with data after it is refused: a header is
//! synced before anything in its file is acknowledged (by `rotate_imp`
//! for a rotated file, with the identity record by `create`, which also
//! syncs the directory, for the first, and by the adapter's open for a
//! header the engine's recovery rewrote), so only damage, or a creation
//! never acknowledged, leaves one. The recovery truncates a last file
//! whose header did not read and writes a new one, in the pin's default
//! format, version 1 (`pipe_builder.rs`): so a version 2 journal can hold
//! a version 1 file, whose batches are unsigned (#211 re-review).
//!
//! The kit's recovery test crashes at every operation recovery issues,
//! its truncation and syncs among them, on the fault seam.
//!
//! Reads go through the wrapped file system, so the check sees what the
//! engine sees.

use std::fmt;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use raft_engine::env::{FileSystem, Handle, Permission, WriteExt};

/// Sector size the torn-write test splits at: the smallest a device
/// writes atomically.
pub const SECTOR_BYTES: usize = 512;

/// The pinned engine's batch header: `{ u56 len | u8 compression | u64
/// item offset }`, big-endian (`log_batch.rs`).
const BATCH_HEADER_LEN: usize = 16;

/// The pinned engine's file header magic (`format.rs`).
const FILE_MAGIC_LEN: usize = 53;

/// The pinned engine's version-2 file header: its magic, a `u64` version
/// and a `u64` alignment (`format.rs`).
const FILE_HEADER_LEN: usize = FILE_MAGIC_LEN + 8 + 8;

/// A batch's footer checksum (`log_batch.rs`).
const FOOTER_CHECKSUM_LEN: usize = 4;

/// Leading zero bytes a batch header's 7-byte length field can have: a
/// batch is at least a header long, so its last byte or the one before is
/// not zero.
const LEN_FIELD_ZERO_PREFIX: usize = 6;

/// File name suffixes of the pinned engine's two queues (`format.rs`).
const QUEUE_SUFFIXES: [&str; 2] = [".raftlog", ".rewrite"];

/// Width of the sequence number in a log file's name.
const SEQ_WIDTH: usize = 16;

/// A truncation the guard refused: damage, not a torn tail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailRefused {
    /// The log file.
    pub file: PathBuf,
    /// Where the engine asked to truncate it.
    pub offset: usize,
    /// The file's length.
    pub len: usize,
    /// Why it is not a torn tail.
    pub reason: &'static str,
}

impl fmt::Display for TailRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "journal file {} is corrupt at offset {} of {}: {}; recovery would have \
             truncated it there, discarding acknowledged records, and was refused",
            self.file.display(),
            self.offset,
            self.len,
            self.reason
        )
    }
}

impl std::error::Error for TailRefused {}

/// The [`TailRefused`] an engine I/O error carries, if it is one.
pub fn tail_refusal(e: &io::Error) -> Option<&TailRefused> {
    e.get_ref()
        .and_then(|inner| inner.downcast_ref::<TailRefused>())
}

/// A [`FileSystem`] whose handles refuse every truncation that is not of
/// a torn tail.
pub struct TailGuard<F: FileSystem> {
    inner: Arc<F>,
    /// Set while the journal purges: a rewrite file's writes are then
    /// synced one by one ([`GuardedWriter`]).
    purging: Arc<AtomicBool>,
    /// The lowest sequence of each queue (`QUEUE_SUFFIXES`' order) the
    /// engine has read a file of (task-d141). Its open reads every file it
    /// keeps, and only those: the files before a gap in a queue's sequence
    /// it skips unread (`pipe_builder.rs`).
    first_read: std::sync::Mutex<[Option<u64>; 2]>,
    /// How far past its data an append file is kept written with zeroes
    /// ([`GuardedWriter`]). Zero writes none.
    zero_ahead: usize,
}

impl<F: FileSystem> TailGuard<F> {
    /// Guard `inner`.
    pub fn new(inner: Arc<F>) -> Self {
        TailGuard {
            inner,
            purging: Arc::default(),
            first_read: std::sync::Mutex::default(),
            zero_ahead: 0,
        }
    }

    /// This guard, writing `bytes` of zeroes ahead of an append file's
    /// data ([`GuardedWriter`]).
    #[must_use]
    pub fn zeroing_ahead(self, bytes: usize) -> Self {
        TailGuard {
            zero_ahead: bytes,
            ..self
        }
    }

    /// The lowest sequence of the queue whose files end in `suffix` that
    /// the engine has read a file of, if it has read one (task-d141).
    /// Right after the engine's open, every file of the queue below it is
    /// one the engine skipped.
    pub fn first_read(&self, suffix: &str) -> Option<u64> {
        let queue = QUEUE_SUFFIXES.iter().position(|s| *s == suffix)?;
        self.first_read
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[queue]
    }

    /// Mark the start or the end of a purge (task-d141).
    pub fn set_purging(&self, purging: bool) {
        self.purging.store(purging, Ordering::SeqCst);
    }

    fn handle(&self, path: &Path, inner: F::Handle) -> GuardedHandle<F> {
        GuardedHandle {
            inner: Arc::new(inner),
            fs: self.inner.clone(),
            path: path.to_path_buf(),
        }
    }
}

/// A file handle under [`TailGuard`].
pub struct GuardedHandle<F: FileSystem> {
    inner: Arc<F::Handle>,
    fs: Arc<F>,
    path: PathBuf,
}

impl<F: FileSystem> FileSystem for TailGuard<F> {
    type Handle = GuardedHandle<F>;
    type Reader = F::Reader;
    type Writer = GuardedWriter<F>;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<Self::Handle> {
        let inner = self.inner.create(path.as_ref())?;
        Ok(self.handle(path.as_ref(), inner))
    }

    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> io::Result<Self::Handle> {
        let inner = self.inner.open(path.as_ref(), perm)?;
        Ok(self.handle(path.as_ref(), inner))
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.inner.delete(path)
    }

    fn rename<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> io::Result<()> {
        self.inner.rename(src_path, dst_path)
    }

    fn reuse<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> io::Result<()> {
        self.inner.reuse(src_path, dst_path)
    }

    fn reuse_and_open<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> io::Result<Self::Handle> {
        let inner = self
            .inner
            .reuse_and_open(src_path.as_ref(), dst_path.as_ref())?;
        Ok(self.handle(dst_path.as_ref(), inner))
    }

    fn delete_metadata<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.inner.delete_metadata(path)
    }

    fn exists_metadata<P: AsRef<Path>>(&self, path: P) -> bool {
        self.inner.exists_metadata(path)
    }

    fn new_reader(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Reader> {
        if let Some((seq, suffix)) = handle
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_log_name)
            && let Some(queue) = QUEUE_SUFFIXES.iter().position(|s| *s == suffix)
        {
            let mut first = self
                .first_read
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            first[queue] = Some(first[queue].map_or(seq, |f| f.min(seq)));
        }
        self.inner.new_reader(handle.inner.clone())
    }

    fn new_writer(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Writer> {
        let rewrite = handle
            .path
            .file_name()
            .is_some_and(|n| n.to_string_lossy().ends_with(REWRITE_SUFFIX));
        Ok(GuardedWriter {
            inner: self.inner.new_writer(handle.inner.clone())?,
            sync_each_write: rewrite.then(|| (handle.inner.clone(), self.purging.clone())),
            ahead: Ahead {
                step: if rewrite { 0 } else { self.zero_ahead },
                ..Ahead::default()
            },
        })
    }
}

/// Suffix of the engine's rewrite-queue files.
const REWRITE_SUFFIX: &str = ".rewrite";

/// A writer under [`TailGuard`]. While the journal purges, a rewrite
/// file's is synced after each write (task-d141).
///
/// The engine's purge writes its rewrite batches with no sync between
/// them, and syncs once they are all written (`purge.rs`'s
/// `rewrite_memtables`). A crash inside that run could leave a torn batch
/// with a whole one after it, which the guard refuses as damage, and the
/// voter would stay down over a purge that lost nothing: the append files
/// those batches copy are deleted only after the run's sync. Synced
/// write by write, a rewrite file has at most one unfinished write, its
/// last, as an append file does under the adapter's synced groups, and
/// the guard's rules hold for both queues. The cost is a sync a rewrite
/// batch (at most 128 KiB), during a purge only. Outside one the engine
/// writes a rewrite file only to give it its header, which it syncs
/// itself.
///
/// # Zeroes ahead of an append file's data
///
/// The engine preallocates an append file two megabytes at a time, and a
/// file system records those blocks as allocated and never written. The
/// first write to each makes it written, and the sync that covers the write
/// waits for the file system to commit that change to its own journal: two
/// or three device writes in a row where the bytes need one, and one behind
/// another when the projection's sync needs a commit too. So once an
/// append has used up the zeroes ahead of it, this writer writes the next
/// step of them after its data, and the appends that land on them change
/// no block's state: their syncs wait for their bytes and the device's
/// flush alone.
///
/// What a file can hold does not change. The zeroes go only past the end
/// of the append just written, inside what the engine preallocated, where
/// nothing was ever written and a read finds zeroes already. A crash that
/// keeps any part of them leaves what one that keeps none does, so the tail
/// after the last synced group is still zeroes or the one write in flight,
/// as the module's rules have it. They are part of no group: a write of
/// them that fails is no append's failure ([`GuardedWriter::write_ahead`]).
/// One the device refuses later fails the next sync, as any of the file's
/// pages would.
pub struct GuardedWriter<F: FileSystem> {
    inner: F::Writer,
    sync_each_write: Option<(Arc<F::Handle>, Arc<AtomicBool>)>,
    ahead: Ahead,
}

/// Where a [`GuardedWriter`]'s zeroes stand, as offsets in its file.
#[derive(Clone, Copy, Debug, Default)]
struct Ahead {
    /// Zeroes to write at once. Zero writes none.
    step: usize,
    /// Where the next write goes.
    at: usize,
    /// The end of what the engine preallocated.
    allocated: usize,
    /// The end of the zeroes written.
    zeroed: usize,
}

impl Ahead {
    /// Where the next step of zeroes ends, starting at the next write, if
    /// one is due: the data has passed the last step's end and the
    /// preallocated bytes go on.
    fn due(&self) -> Option<usize> {
        (self.step > 0 && self.at > self.zeroed && self.at < self.allocated)
            .then(|| self.at.saturating_add(self.step).min(self.allocated))
    }
}

/// Zeroes to write ahead from.
static ZEROES: [u8; 64 * 1024] = [0; 64 * 1024];

impl<F: FileSystem> GuardedWriter<F> {
    /// Write the next step of zeroes, if one is due, and come back to where
    /// the next append goes. A write that fails leaves the rest of what is
    /// preallocated as it is and is not reported: the append before it is
    /// whole, and the ones after it write the same bytes to the same places.
    /// Only not coming back is an error.
    fn write_ahead(&mut self) -> io::Result<()> {
        let Some(end) = self.ahead.due() else {
            return Ok(());
        };
        let mut from = self.ahead.at;
        while from < end {
            match self.inner.write(&ZEROES[..(end - from).min(ZEROES.len())]) {
                Ok(n) if n > 0 => from += n,
                _ => break,
            }
        }
        // Past a failure too: trying it again at every append would cost
        // each of them a write.
        self.ahead.zeroed = end;
        self.inner
            .seek(SeekFrom::Start(self.ahead.at as u64))
            .map(drop)
    }
}

impl<F: FileSystem> io::Write for GuardedWriter<F> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        if let Some((handle, purging)) = &self.sync_each_write
            && purging.load(Ordering::SeqCst)
        {
            handle.sync()?;
        }
        self.ahead.at += n;
        if n == buf.len() {
            self.write_ahead()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<F: FileSystem> Seek for GuardedWriter<F> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let at = self.inner.seek(pos)?;
        self.ahead.at = usize::try_from(at).map_err(io::Error::other)?;
        Ok(at)
    }
}

impl<F: FileSystem> WriteExt for GuardedWriter<F> {
    fn truncate(&mut self, offset: usize) -> io::Result<()> {
        self.inner.truncate(offset)?;
        self.ahead.at = offset;
        self.ahead.allocated = self.ahead.allocated.min(offset);
        self.ahead.zeroed = self.ahead.zeroed.min(offset);
        Ok(())
    }

    fn allocate(&mut self, offset: usize, size: usize) -> io::Result<()> {
        self.inner.allocate(offset, size)?;
        self.ahead.allocated = offset.saturating_add(size);
        Ok(())
    }
}

impl<F: FileSystem> GuardedHandle<F> {
    /// The file's bytes as [`torn_tail`] reads them for a truncation at
    /// `offset`, reading only the parts it looks at: the file header and
    /// everything from `offset` on. The bytes between are left zero, so a
    /// truncation near the end of a large file reads little more than its
    /// tail (#211 review). [`torn_tail`] reads only the header (for the
    /// version and, at `offset` 0, the header itself) and `offset` onward.
    /// Its scans back from the end stop at the tail's last non-zero byte,
    /// which is where the tail is not all zeros, the only case that
    /// reaches them.
    fn header_and_tail(&self, offset: usize, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0u8; len];
        let mut reader = self.fs.new_reader(self.inner.clone())?;
        let header_end = FILE_HEADER_LEN.min(len);
        if header_end < offset {
            reader.seek(SeekFrom::Start(0))?;
            reader.read_exact(&mut bytes[..header_end])?;
        }
        let from = if header_end < offset { offset } else { 0 };
        reader.seek(SeekFrom::Start(from as u64))?;
        reader.read_exact(&mut bytes[from..])?;
        Ok(bytes)
    }
}

impl<F: FileSystem> Handle for GuardedHandle<F> {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        // The checks that need no read of the file come first.
        let len = self.inner.file_size()?;
        let refused = |reason| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                TailRefused {
                    file: self.path.clone(),
                    offset,
                    len,
                    reason,
                },
            )
        };
        let Some((seq, suffix)) = self
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_log_name)
        else {
            return Err(refused("not a log file the engine names"));
        };
        if later_file(&self.path, seq, suffix)? {
            return Err(refused(
                "a later file of the same queue exists, so this one was finished and synced",
            ));
        }
        if offset > len {
            return Err(refused("the truncation point is past the end of the file"));
        }
        let bytes = self.header_and_tail(offset, len)?;
        if let Err(reason) = torn_tail(&bytes, offset, seq) {
            return Err(refused(reason));
        }
        self.inner.truncate(offset)
    }

    fn file_size(&self) -> io::Result<usize> {
        self.inner.file_size()
    }

    fn sync(&self) -> io::Result<()> {
        self.inner.sync()
    }
}

/// Whether a file of `suffix`'s queue with a sequence above `seq` is in
/// `path`'s directory.
fn later_file(path: &Path, seq: u64, suffix: &str) -> io::Result<bool> {
    let Some(dir) = path.parent() else {
        return Ok(false);
    };
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        // Only a regular file is one the engine reads (`pipe_builder.rs`
        // skips anything else), so only one counts as a later file.
        if let Some((other, other_suffix)) = name.to_str().and_then(parse_log_name)
            && other_suffix == suffix
            && other > seq
            && entry.path().is_file()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn parse_log_name(name: &str) -> Option<(u64, &'static str)> {
    let suffix = QUEUE_SUFFIXES.into_iter().find(|s| name.ends_with(s))?;
    if name.len() != SEQ_WIDTH + suffix.len() {
        return None;
    }
    Some((name[..SEQ_WIDTH].parse().ok()?, suffix))
}

/// `Ok` if what lies at and after `offset` in `bytes` is the remains of
/// one write that never finished, and the reason otherwise.
pub fn torn_tail(bytes: &[u8], offset: usize, seq: u64) -> Result<(), &'static str> {
    if offset > bytes.len() {
        return Err("the truncation point is past the end of the file");
    }
    let tail = &bytes[offset..];
    if tail.iter().all(|&b| b == 0) {
        // Only preallocated zeros: nothing is removed.
        return Ok(());
    }
    if offset == 0 {
        // A file's header is synced before anything in the file is
        // acknowledged: a rotated file's by `rotate_imp` before its first
        // batch, and the first file's with the identity record, which
        // `create` syncs, together with the directory, before it returns
        // (#210, #211 re-review). So a header of zeros with data after it
        // is damage, never a crash's: only a creation that was never
        // acknowledged could leave one, and refusing it loses nothing.
        if !bytes[..FILE_HEADER_LEN.min(bytes.len())]
            .iter()
            .all(|&b| b == 0)
        {
            return Err("the file header does not decode, and it is not unwritten");
        }
        return Err("the file header is zeros, but data follows it");
    }
    // Where the one write in flight would have ended, and whether its
    // end is known.
    let (end, unfinished, end_known) = match batch_header(tail) {
        Some((len, item_offset)) => {
            let claimed = offset.saturating_add(len);
            if let Some(whole) = whole_batch_end(bytes, offset + item_offset, signature(bytes, seq))
                && whole != claimed
            {
                return Err("a whole batch is there, but its header claims another length");
            }
            // A batch written whole ends in its checksum, zero by chance once
            // in 2^32, and lies inside the file. A write that stopped short
            // (a buffered write can stop at any byte) leaves neither.
            let unfinished = claimed > bytes.len()
                || bytes[claimed - FOOTER_CHECKSUM_LEN..claimed]
                    .iter()
                    .all(|&b| b == 0)
                || torn_checksum_suffix(bytes, offset, offset + item_offset, claimed, seq);
            (claimed.min(bytes.len()), unfinished, true)
        }
        None => {
            // The header's own sector parts, through the end of the sector
            // its last byte is in: one of them unwritten, or damage.
            let header_sector_end =
                (offset + BATCH_HEADER_LEN).div_ceil(SECTOR_BYTES) * SECTOR_BYTES;
            if !has_unwritten_part(bytes, offset, header_sector_end.min(bytes.len())) {
                return Err("a batch header that neither decodes nor was torn");
            }
            // The batch's length is unknown; whatever was written of it
            // runs to the end of the file.
            (bytes.len(), true, false)
        }
    };
    if bytes[end..].iter().any(|&b| b != 0) {
        return Err("data follows the broken batch, so it was not the last write");
    }
    // Where the header gives the batch's end, everything past it is
    // zeros (above), and nothing inside it is searched: inside it are the
    // batch's own bytes, a tenant's payload among them, which may hold
    // anything a batch looks like. Where it doesn't, the write is taken to
    // run to the end of the file, and a whole batch in it can only mean
    // the header was damaged with batches after it.
    if !end_known {
        match batches_follow(bytes, offset, signature(bytes, seq)) {
            Scan::NoneFollows => {}
            Scan::Follows => {
                return Err("a whole batch follows the broken one, so it was not the last write");
            }
            Scan::OverBudget => {
                return Err(
                    "too many batch-shaped headers after the broken one to rule out a whole batch",
                );
            }
        }
    }
    if unfinished || has_unwritten_part(bytes, offset, end) {
        Ok(())
    } else {
        Err("the broken batch was written whole: no sector of it is unwritten")
    }
}

/// Whether the batch `bytes[start..end]`, its item block from `items`,
/// lost only the last one to three bytes of its checksum to an unwritten
/// sector (Codex review on #211). Such a piece is shorter than
/// [`has_unwritten_part`] counts, since zeros that short can be a whole
/// batch's own bytes, and the checksum's surviving bytes are not all
/// zero, so neither test above sees it. The item block before the
/// checksum is all there, so its checksum is computed: the piece is torn
/// when the surviving bytes are that checksum's first bytes. A whole
/// batch damaged elsewhere would match them only by chance, once in at
/// least 2^8.
fn torn_checksum_suffix(bytes: &[u8], start: usize, items: usize, end: usize, seq: u64) -> bool {
    let piece_start = ((end - 1) / SECTOR_BYTES * SECTOR_BYTES).max(start);
    let lost = end - piece_start;
    let checksum_at = end - FOOTER_CHECKSUM_LEN;
    if lost >= FOOTER_CHECKSUM_LEN || items > checksum_at || end > bytes.len() {
        return false;
    }
    if !bytes[piece_start..end].iter().all(|&b| b == 0) {
        return false;
    }
    let expected =
        (crc32(&bytes[items..checksum_at]) ^ signature(bytes, seq).unwrap_or(0)).to_le_bytes();
    bytes[checksum_at..piece_start] == expected[..FOOTER_CHECKSUM_LEN - lost]
}

/// Whether some part of `bytes[start..end]`, split at sector boundaries,
/// is unwritten: all zeros, and longer than a batch's own bytes are zero
/// by nature. The first part starts with the batch header, whose length
/// field has at most [`LEN_FIELD_ZERO_PREFIX`] leading zero bytes; any
/// other part counts from [`BATCH_HEADER_LEN`] bytes.
fn has_unwritten_part(bytes: &[u8], start: usize, end: usize) -> bool {
    let mut at = start;
    while at < end {
        let part_end = ((at / SECTOR_BYTES + 1) * SECTOR_BYTES).min(end);
        let len = part_end - at;
        let long_enough = if at == start {
            len > LEN_FIELD_ZERO_PREFIX
        } else {
            len >= BATCH_HEADER_LEN
        };
        if long_enough && bytes[at..part_end].iter().all(|&b| b == 0) {
            return true;
        }
        at = part_end;
    }
    false
}

/// What [`batches_follow`] found.
#[derive(Debug, PartialEq, Eq)]
enum Scan {
    NoneFollows,
    Follows,
    /// The checksums it would have to compute exceed [`scan_budget`], so it
    /// stopped without an answer.
    OverBudget,
}

/// The most bytes [`batches_follow`] checksums for a tail of `len` bytes:
/// a few passes over it. A torn write's tail holds few batch-shaped
/// headers, each checksummed only up to the data's end, so this is far
/// from reached; a tail crafted with thousands of them is refused instead
/// of read for minutes (#211 re-review: 7 KB of such headers in a 64 MiB
/// file took 74 s).
fn scan_budget(len: usize) -> usize {
    len.saturating_mul(4).saturating_add(1 << 20)
}

/// Whether a whole batch starts after `offset`: a well-formed header
/// whose item block's checksum matches at the end the header claims. A
/// header alone proves nothing (the broken batch's own header, read a byte
/// later, is often well formed); a matching checksum does.
///
/// A whole batch ends in its checksum, so it ends within
/// [`FOOTER_CHECKSUM_LEN`] bytes of the last non-zero byte or before it: a
/// candidate claiming an end further out is skipped without a checksum.
/// What remains is bounded by [`scan_budget`].
fn batches_follow(bytes: &[u8], offset: usize, signature: Option<u32>) -> Scan {
    batches_follow_counting(bytes, offset, signature).0
}

/// [`batches_follow`], and the bytes it checksummed.
fn batches_follow_counting(bytes: &[u8], offset: usize, signature: Option<u32>) -> (Scan, usize) {
    let last = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    let reach = (last + FOOTER_CHECKSUM_LEN).min(bytes.len());
    let budget = scan_budget(last.saturating_sub(offset));
    let mut work = 0usize;
    for at in offset + 1..last {
        let Some((len, item_offset)) = batch_header(&bytes[at..]) else {
            continue;
        };
        let end = at.saturating_add(len);
        if end > reach {
            continue;
        }
        work = work.saturating_add(len - item_offset);
        if work > budget {
            return (Scan::OverBudget, work);
        }
        if whole_at(bytes, at + item_offset, end, signature) {
            return (Scan::Follows, work);
        }
    }
    (Scan::NoneFollows, work)
}

/// Whether the item block `bytes[items..end]` ends in its own checksum.
fn whole_at(bytes: &[u8], items: usize, end: usize, signature: Option<u32>) -> bool {
    if end < items + FOOTER_CHECKSUM_LEN + 1 {
        return false;
    }
    let body = &bytes[items..end - FOOTER_CHECKSUM_LEN];
    let stored = u32::from_le_bytes(
        bytes[end - FOOTER_CHECKSUM_LEN..end]
            .try_into()
            .expect("four bytes"),
    );
    crc32(body) == stored ^ signature.unwrap_or(0)
}

fn crc32(data: &[u8]) -> u32 {
    !data.iter().fold(!0u32, |state, &b| crc_step(state, b))
}

fn crc_step(state: u32, byte: u8) -> u32 {
    CRC_TABLE[((state ^ u32::from(byte)) & 0xff) as usize] ^ (state >> 8)
}

/// The length and item offset a well-formed batch header at the start of
/// `tail` claims.
fn batch_header(tail: &[u8]) -> Option<(usize, usize)> {
    let header = tail.get(..BATCH_HEADER_LEN)?;
    let len_and_type = u64::from_be_bytes(header[..8].try_into().ok()?);
    let item_offset = u64::from_be_bytes(header[8..].try_into().ok()?);
    let compression = (len_and_type & 0xff) as u8;
    let len = len_and_type >> 8;
    // The pinned engine's two compression types: none and lz4.
    let well_formed =
        compression <= 1 && item_offset >= BATCH_HEADER_LEN as u64 && item_offset <= len;
    if !well_formed {
        return None;
    }
    Some((
        usize::try_from(len).ok()?,
        usize::try_from(item_offset).ok()?,
    ))
}

/// The signature a version-2 file XORs into every batch's footer checksum:
/// the low 32 bits of its sequence (`pipe_log.rs`). `None` for version 1.
fn signature(bytes: &[u8], seq: u64) -> Option<u32> {
    let version = bytes.get(FILE_MAGIC_LEN..FILE_MAGIC_LEN + 8)?;
    (u64::from_be_bytes(version.try_into().ok()?) >= 2).then_some(seq as u32)
}

/// Where a batch whose item block starts at `items` ends, if it was
/// written whole: the first end at which the block's trailing checksum
/// (`crc32` of the block, XOR the file's signature, little-endian) matches.
/// The item block is the batch's last part, so it bounds the batch whatever
/// its header claims.
fn whole_batch_end(bytes: &[u8], items: usize, signature: Option<u32>) -> Option<usize> {
    let last = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    let limit = (last + FOOTER_CHECKSUM_LEN).min(bytes.len());
    let mut state = !0u32;
    let mut at = items;
    while at + FOOTER_CHECKSUM_LEN <= limit {
        if at > items {
            let stored = u32::from_le_bytes(bytes[at..at + FOOTER_CHECKSUM_LEN].try_into().ok()?);
            if !state == stored ^ signature.unwrap_or(0) {
                return Some(at + FOOTER_CHECKSUM_LEN);
            }
        }
        state = crc_step(state, bytes[at]);
        at += 1;
    }
    None
}

/// CRC-32 (IEEE), the engine's checksum (`crc32fast`).
const CRC_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

#[cfg(test)]
mod tests {
    use super::*;

    fn header(len: u64, item_offset: u64) -> [u8; 16] {
        let mut h = [0u8; 16];
        h[..8].copy_from_slice(&(len << 8).to_be_bytes());
        h[8..].copy_from_slice(&item_offset.to_be_bytes());
        h
    }

    /// A file of `prefix` bytes of earlier batches, then one batch of
    /// `len` bytes at `prefix`, then zeros to `total`.
    fn file(prefix: usize, len: usize, total: usize) -> Vec<u8> {
        let mut bytes = vec![0xab; prefix];
        bytes.extend_from_slice(&header(len as u64, 16));
        bytes.extend(std::iter::repeat_n(0xcd, len - 16));
        bytes.resize(total, 0);
        bytes
    }

    #[test]
    fn preallocated_zeros_are_a_torn_tail() {
        assert_eq!(torn_tail(&file(700, 600, 4096), 1300, 1), Ok(()));
    }

    #[test]
    fn a_batch_cut_at_a_sector_boundary_is_torn() {
        let mut bytes = file(700, 1500, 4096);
        // The write reached 1024 and no further.
        bytes[1024..2200].fill(0);
        assert_eq!(torn_tail(&bytes, 700, 1), Ok(()));
    }

    #[test]
    fn a_batch_whose_header_sector_was_not_written_is_torn() {
        let mut bytes = file(700, 1500, 4096);
        // Sectors after the first landed; the header's did not.
        bytes[700..1024].fill(0);
        assert_eq!(torn_tail(&bytes, 700, 1), Ok(()));
    }

    #[test]
    fn a_bit_flip_in_a_batch_written_whole_is_damage() {
        let mut bytes = file(700, 1500, 4096);
        bytes[1500] ^= 0x01;
        assert_eq!(
            torn_tail(&bytes, 700, 1),
            Err("the broken batch was written whole: no sector of it is unwritten")
        );
    }

    #[test]
    fn a_batch_followed_by_data_is_damage() {
        let mut bytes = file(700, 600, 4096);
        // A later, well-formed batch.
        bytes[1300..1316].copy_from_slice(&header(200, 16));
        bytes[1316..1500].fill(0x11);
        // Damage the earlier one so the engine stops there.
        bytes[900] ^= 0x01;
        assert_eq!(
            torn_tail(&bytes, 700, 1),
            Err("data follows the broken batch, so it was not the last write")
        );
    }

    #[test]
    fn a_damaged_header_is_damage() {
        let mut bytes = file(700, 600, 4096);
        bytes[703] = 0xff;
        bytes[708] = 0x07;
        assert!(torn_tail(&bytes, 700, 1).is_err());
    }

    #[test]
    fn a_damaged_file_header_is_damage_and_an_unwritten_one_is_not() {
        let mut bytes = file(0, 600, 4096);
        bytes[..69].fill(0x42);
        assert!(
            torn_tail(&bytes, 0, 1).is_err(),
            "a batch follows the header"
        );
        let mut alone = vec![0x42; 69];
        alone.resize(4096, 0);
        assert!(torn_tail(&alone, 0, 1).is_err(), "the header was synced");
        assert_eq!(torn_tail(&[0; 4096], 0, 1), Ok(()), "never written");
        assert_eq!(torn_tail(&[], 0, 1), Ok(()), "created, nothing written");
    }

    #[test]
    fn a_header_across_a_sector_boundary_is_torn_if_one_side_is_unwritten() {
        // The batch starts 7 bytes before a boundary; the sector after it
        // landed, the one holding the header's start did not.
        let mut bytes = file(505, 1000, 4096);
        bytes[505..512].fill(0);
        assert_eq!(torn_tail(&bytes, 505, 1), Ok(()));
        // Both sides landed but the header is garbage: damage.
        let mut bytes = file(505, 1000, 4096);
        bytes[505..521].fill(0xee);
        assert!(torn_tail(&bytes, 505, 1).is_err());
    }

    #[test]
    fn a_length_flipped_past_a_whole_batch_is_damage_unless_its_own_footer_is_too() {
        // Two whole batches, then the preallocated zeros.
        let (clean, batches) = signed_file(5, &[(600, 30), (400, 20)]);
        let (a, a_len) = batches[0];
        // The first one's length now reaches past the second into the
        // zeros. Its own block still verifies where it really ends.
        let mut bytes = clean.clone();
        bytes[a..a + 16].copy_from_slice(&header(a_len as u64 + 2000, 616));
        assert_eq!(
            torn_tail(&bytes, a, 5),
            Err("a whole batch is there, but its header claims another length")
        );
        // A known gap: with its footer damaged too, nothing says where it
        // really ends, and the batch inside the extent it claims is not
        // searched for (a payload may hold anything a batch looks like).
        // Two independent damages to one batch are taken for a torn write.
        bytes[a + a_len - 1] ^= 0x01;
        assert_eq!(torn_tail(&bytes, a, 5), Ok(()));
    }

    #[test]
    fn batch_shaped_bytes_in_a_torn_payload_are_the_payload() {
        // The last write carries a tenant's value holding a whole 21-byte
        // batch (a header, one byte, its checksum signed with the file's
        // sequence), and its last sector part never landed.
        let seq = 6;
        let (mut bytes, offset, len) = signed(seq, 1200, 40);
        let at = offset + 16 + 300;
        bytes[at..at + 16].copy_from_slice(&header(21, 16));
        bytes[at + 16] = 0x77;
        bytes[at + 17..at + 21].copy_from_slice(&(crc32(&[0x77]) ^ seq as u32).to_le_bytes());
        assert!(whole_at(&bytes, at + 16, at + 21, Some(seq as u32)));
        bytes[offset + len - 200..offset + len].fill(0);
        assert_eq!(torn_tail(&bytes, offset, seq), Ok(()));
    }

    #[test]
    fn a_zeroed_file_header_with_whole_batches_after_it_is_damage() {
        // A file whose batches were synced, then its header zeroed.
        let (mut bytes, _) = signed_file(9, &[(300, 20), (200, 20)]);
        bytes[..FILE_HEADER_LEN].fill(0);
        assert_eq!(
            torn_tail(&bytes, 0, 9),
            Err("the file header is zeros, but data follows it")
        );
        // A version-1 file's batches are unsigned.
        let (mut unsigned, _) = signed_file(0, &[(300, 20)]);
        unsigned[..FILE_HEADER_LEN].fill(0);
        assert!(torn_tail(&unsigned, 0, 9).is_err());
        // A first write torn with its first sector lost: a zero header,
        // and after it the rest of one batch that never ended. A header is
        // synced before anything in its file is acknowledged, so this is
        // refused too: it empties a last file holding one batch otherwise
        // (#211 re-review), and only an unacknowledged creation leaves it.
        let (mut torn, offset, len) = signed(9, 900, 40);
        torn[..SECTOR_BYTES].fill(0);
        assert!(offset < SECTOR_BYTES && offset + len > SECTOR_BYTES);
        assert_eq!(
            torn_tail(&torn, 0, 9),
            Err("the file header is zeros, but data follows it")
        );
    }

    #[test]
    fn a_length_fields_own_zeros_are_not_an_unwritten_sector() {
        // The header starts 4 bytes before a boundary: those 4 bytes are
        // the length field's leading zeros. A flip elsewhere in the batch.
        let mut bytes = file(508, 600, 4096);
        assert_eq!(bytes[508..512], [0, 0, 0, 0]);
        bytes[800] ^= 0x01;
        assert_eq!(
            torn_tail(&bytes, 508, 1),
            Err("the broken batch was written whole: no sector of it is unwritten")
        );
    }

    #[test]
    fn the_checksum_is_crc32_ieee() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    /// A version-2 file of sequence `seq` holding `batches` (entries and
    /// item block lengths), each written whole with its footer checksum
    /// signed, then zeros to 4096 bytes. Returns the file and each batch's
    /// offset and length.
    fn signed_file(seq: u64, batches: &[(usize, usize)]) -> (Vec<u8>, Vec<(usize, usize)>) {
        let mut bytes = vec![0x5a; FILE_MAGIC_LEN];
        bytes.extend_from_slice(&2u64.to_be_bytes());
        bytes.extend_from_slice(&0u64.to_be_bytes());
        let mut placed = Vec::new();
        for &(entries, items) in batches {
            let offset = bytes.len();
            let len = BATCH_HEADER_LEN + entries + items + FOOTER_CHECKSUM_LEN;
            bytes.extend_from_slice(&header(len as u64, (BATCH_HEADER_LEN + entries) as u64));
            bytes.extend(std::iter::repeat_n(0xcd, entries));
            let item_block: Vec<u8> = (0..items).map(|i| i as u8 | 1).collect();
            bytes.extend_from_slice(&item_block);
            bytes.extend_from_slice(&(crc32(&item_block) ^ seq as u32).to_le_bytes());
            placed.push((offset, len));
        }
        bytes.resize(4096, 0);
        (bytes, placed)
    }

    fn signed(seq: u64, entries: usize, items: usize) -> (Vec<u8>, usize, usize) {
        let (bytes, placed) = signed_file(seq, &[(entries, items)]);
        (bytes, placed[0].0, placed[0].1)
    }

    /// A batch ending one to three bytes past a sector boundary, whose
    /// last sector never landed, lost only the end of its checksum: a
    /// torn write, not damage (Codex review on #211). The batch starts at
    /// 69, after the file header, as in the review's example.
    #[test]
    fn a_checksum_cut_short_by_its_last_sector_is_torn() {
        for lost in 1..FOOTER_CHECKSUM_LEN {
            let items = SECTOR_BYTES + lost - FILE_HEADER_LEN - BATCH_HEADER_LEN - 25 - 4;
            let (mut bytes, offset, len) = signed(7, 25, items);
            let end = offset + len;
            assert_eq!(end, SECTOR_BYTES + lost);
            assert!(
                bytes[end - FOOTER_CHECKSUM_LEN..SECTOR_BYTES]
                    .iter()
                    .any(|&b| b != 0),
                "the surviving checksum bytes are not all zero"
            );
            bytes[SECTOR_BYTES..end].fill(0);
            assert_eq!(torn_tail(&bytes, offset, 7), Ok(()), "{lost} bytes lost");
            // Damage before the checksum: the surviving bytes are no
            // longer its prefix, so the batch is refused.
            bytes[offset + BATCH_HEADER_LEN + 30] ^= 0x01;
            assert_eq!(
                torn_tail(&bytes, offset, 7),
                Err("the broken batch was written whole: no sector of it is unwritten"),
                "{lost} bytes lost, damaged"
            );
        }
    }

    /// A broken batch whose header sector never landed, then `count`
    /// batch-shaped headers in what follows, each claiming an end `claim`
    /// bytes before the end of `total` bytes of non-zero data.
    fn crafted(total: usize, count: usize, claim: usize) -> (Vec<u8>, usize) {
        let offset = 4096;
        let mut bytes = vec![0x5a; total];
        bytes[..offset].fill(0x11);
        // The broken batch's header sector: unwritten.
        bytes[offset..offset + SECTOR_BYTES].fill(0);
        for i in 0..count {
            let at = offset + SECTOR_BYTES + 64 * i;
            let len = (total - claim - at) as u64;
            bytes[at..at + 16].copy_from_slice(&header(len, 16));
        }
        (bytes, offset)
    }

    /// The scan for a whole batch after a broken one costs a bounded
    /// number of checksummed bytes however many batch-shaped headers the
    /// payload holds, and refuses where it would run over (#211
    /// re-review: 7 KB of such headers in a 64 MiB file took 74 s).
    #[test]
    fn the_scan_after_a_broken_batch_is_bounded() {
        let total = 2 << 20;
        let (bytes, offset) = crafted(total, 128, 0);
        let (scan, work) = batches_follow_counting(&bytes, offset, None);
        assert_eq!(scan, Scan::OverBudget);
        let budget = scan_budget(total - offset);
        assert!(work <= budget + total, "work {work}, budget {budget}");
        assert_eq!(
            torn_tail(&bytes, offset, 1),
            Err("too many batch-shaped headers after the broken one to rule out a whole batch")
        );
        // A few such headers fit the budget and are read as the payload.
        let (bytes, offset) = crafted(total, 2, 0);
        assert_eq!(
            batches_follow_counting(&bytes, offset, None).0,
            Scan::NoneFollows
        );
    }

    /// A candidate claiming an end past the data costs no checksum: a whole
    /// batch ends in its checksum, so within four bytes of the last
    /// non-zero byte.
    #[test]
    fn a_candidate_ending_past_the_data_costs_nothing() {
        let total = 1 << 20;
        let (mut bytes, offset) = crafted(total, 512, 0);
        // Zeros after the data: every header claims an end in them.
        bytes.resize(total + 64 * 1024, 0);
        for i in 0..512 {
            let at = offset + SECTOR_BYTES + 64 * i;
            let len = (total + 1024 - at) as u64;
            bytes[at..at + 16].copy_from_slice(&header(len, 16));
        }
        let (scan, work) = batches_follow_counting(&bytes, offset, None);
        assert_eq!((scan, work), (Scan::NoneFollows, 0));
    }

    #[test]
    fn a_whole_last_batch_with_its_length_flipped_upward_is_damage() {
        let (mut bytes, offset, len) = signed(7, 900, 40);
        assert_eq!(
            whole_batch_end(&bytes, offset + 16 + 900, Some(7)),
            Some(offset + len)
        );
        // The length now reaches into the preallocated zeros.
        bytes[offset..offset + 16].copy_from_slice(&header(len as u64 + 1500, 916));
        assert_eq!(
            torn_tail(&bytes, offset, 7),
            Err("a whole batch is there, but its header claims another length")
        );
        // Under another file's signature the block doesn't verify, and the
        // zeros read as unwritten: the signature is what tells them apart.
        assert_eq!(torn_tail(&bytes, offset, 8), Ok(()));
    }

    #[test]
    fn a_whole_batch_with_damaged_entries_is_damage_and_torn_entries_are_not() {
        // The engine's broken-entries-block truncation: the item block
        // verifies, the entries block does not.
        let (mut bytes, offset, _) = signed(3, 1500, 40);
        bytes[offset + 600] ^= 0x01;
        assert_eq!(
            torn_tail(&bytes, offset, 3),
            Err("the broken batch was written whole: no sector of it is unwritten")
        );
        let (mut bytes, offset, _) = signed(3, 1500, 40);
        bytes[512..1024].fill(0);
        assert_eq!(torn_tail(&bytes, offset, 3), Ok(()));
    }

    #[test]
    fn a_batch_whose_write_stopped_short_is_torn() {
        // The write stopped mid-sector: its end, the checksum, is zeros.
        let (mut bytes, offset, len) = signed(4, 700, 40);
        bytes[offset + 500..offset + len].fill(0);
        assert_eq!(torn_tail(&bytes, offset, 4), Ok(()));
        // The same batch written whole with a flip near its end is damage.
        let (mut bytes, offset, len) = signed(4, 700, 40);
        bytes[offset + len - 10] ^= 0x01;
        assert!(torn_tail(&bytes, offset, 4).is_err());
        // And a file that ends inside the batch: never all written.
        let (bytes, offset, len) = signed(4, 700, 40);
        assert_eq!(torn_tail(&bytes[..offset + len - 100], offset, 4), Ok(()));
    }

    #[test]
    fn log_names_parse_by_queue() {
        assert_eq!(
            parse_log_name("0000000000000003.raftlog"),
            Some((3, ".raftlog"))
        );
        assert_eq!(
            parse_log_name("0000000000000001.rewrite"),
            Some((1, ".rewrite"))
        );
        assert_eq!(parse_log_name("0000000000000003.raftlog.reserved"), None);
        assert_eq!(parse_log_name("LOCK"), None);
    }

    /// The real file system, counting the bytes its readers return.
    struct CountingFs {
        inner: raft_engine::env::DefaultFileSystem,
        read: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct CountingReader {
        inner: <raft_engine::env::DefaultFileSystem as FileSystem>::Reader,
        read: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Read for CountingReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.read.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
            Ok(n)
        }
    }

    impl Seek for CountingReader {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }

    impl FileSystem for CountingFs {
        type Handle = <raft_engine::env::DefaultFileSystem as FileSystem>::Handle;
        type Reader = CountingReader;
        type Writer = <raft_engine::env::DefaultFileSystem as FileSystem>::Writer;

        fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<Self::Handle> {
            self.inner.create(path)
        }
        fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> io::Result<Self::Handle> {
            self.inner.open(path, perm)
        }
        fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
            self.inner.delete(path)
        }
        fn rename<P: AsRef<Path>>(&self, src: P, dst: P) -> io::Result<()> {
            self.inner.rename(src, dst)
        }
        fn new_reader(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Reader> {
            Ok(CountingReader {
                inner: self.inner.new_reader(handle)?,
                read: self.read.clone(),
            })
        }
        fn new_writer(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Writer> {
            self.inner.new_writer(handle)
        }
    }

    /// A log file of `seq` holding `bytes`, opened through the guard over
    /// a counting file system: the handle, the bytes read so far, and the
    /// directory, kept alive.
    fn guarded(
        seq: u64,
        bytes: &[u8],
    ) -> (
        GuardedHandle<CountingFs>,
        Arc<std::sync::atomic::AtomicUsize>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join(format!("{seq:016}.raftlog"));
        std::fs::write(&path, bytes).expect("write the log file");
        let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let guard = TailGuard::new(Arc::new(CountingFs {
            inner: raft_engine::env::DefaultFileSystem,
            read: read.clone(),
        }));
        let handle = guard
            .open(&path, Permission::ReadWrite)
            .expect("open the log file");
        (handle, read, dir)
    }

    /// `signed`'s file with `gap` bytes of earlier data between its file
    /// header and its batch, `gap` a whole number of sectors.
    fn signed_far(seq: u64, gap: usize) -> (Vec<u8>, usize, usize) {
        let (bytes, offset, len) = signed(seq, 900, 40);
        let mut far = bytes[..offset].to_vec();
        far.extend(std::iter::repeat_n(0xab, gap));
        far.extend_from_slice(&bytes[offset..]);
        (far, offset + gap, len)
    }

    #[test]
    fn a_truncation_reads_the_file_header_and_the_tail_only() {
        // A torn last batch a mebibyte into the file: the write stopped
        // mid-sector, so its checksum is zeros.
        let (mut bytes, offset, len) = signed_far(4, 1 << 20);
        bytes[offset + 500..offset + len].fill(0);
        assert_eq!(torn_tail(&bytes, offset, 4), Ok(()));
        let (handle, read, _dir) = guarded(4, &bytes);
        handle.truncate(offset).expect("a torn tail is truncated");
        assert_eq!(handle.file_size().expect("size"), offset);
        let tail = bytes.len() - offset;
        let read = read.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            read <= FILE_HEADER_LEN + tail,
            "read {read} bytes of a {} byte file for a {tail} byte tail",
            bytes.len()
        );
    }

    #[test]
    fn a_far_truncation_still_reads_the_signature_from_the_file_header() {
        // `a_whole_last_batch_with_its_length_flipped_upward_is_damage`,
        // a mebibyte into the file: only the file header's version says
        // the footer is signed, and only the signature tells the whole
        // batch from a torn one.
        let (mut bytes, offset, len) = signed_far(7, 1 << 20);
        bytes[offset..offset + 16].copy_from_slice(&header(len as u64 + 1500, 916));
        let (handle, _, _dir) = guarded(7, &bytes);
        let refused = handle.truncate(offset).expect_err("damage is refused");
        assert_eq!(
            tail_refusal(&refused).map(|r| r.reason),
            Some("a whole batch is there, but its header claims another length")
        );
        assert_eq!(handle.file_size().expect("size"), bytes.len());
        let (handle, _, _dir) = guarded(8, &bytes);
        handle
            .truncate(offset)
            .expect("under another file's signature the tail reads as torn");
    }

    #[test]
    fn a_truncation_refused_by_its_position_reads_nothing() {
        let (mut bytes, offset, len) = signed_far(4, 1 << 20);
        bytes[offset + 500..offset + len].fill(0);
        let (handle, read, dir) = guarded(4, &bytes);
        std::fs::write(dir.path().join(format!("{:016}.raftlog", 5)), b"").expect("later file");
        let refused = handle
            .truncate(offset)
            .expect_err("a finished file is refused");
        assert!(tail_refusal(&refused).is_some());
        let past = handle
            .truncate(bytes.len() + 1)
            .expect_err("past the end is refused");
        assert_eq!(
            tail_refusal(&past).map(|r| r.reason),
            Some("a later file of the same queue exists, so this one was finished and synced")
        );
        assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 0);
        std::fs::remove_file(dir.path().join(format!("{:016}.raftlog", 5))).expect("remove");
        let past = handle
            .truncate(bytes.len() + 1)
            .expect_err("past the end is refused");
        assert_eq!(
            tail_refusal(&past).map(|r| r.reason),
            Some("the truncation point is past the end of the file")
        );
        assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
