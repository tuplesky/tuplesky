//! The projection file's syncs, sent to the device a piece at a time.
//!
//! A durable commit under the replay profile carries every page two seconds
//! of working commits changed, ten megabytes or more, and `sync_data` alone
//! would queue them on the device together. The journal's syncs share that
//! device, and each write waits for one. [`Paced`] remembers what redb
//! wrote since the last sync, and at the next one starts it in file order,
//! [`STEP`] bytes at a time with two pieces out at most, before the sync
//! itself. In file order because redb writes its pages in the order of its
//! cache, and neighbours sent together reach the device as one write.
//!
//! The sync is as strong as before: `sync_data` still runs over the whole
//! file, and what came before it only wrote pages the kernel was free to
//! write at any moment, in any order. A crash part way leaves what a crash
//! before the sync could leave already.
//!
//! **A writeback error fails the sync, and every sync after it**: the
//! kernel tells an open file of one once, so the `sync_data` behind a
//! failed wait would succeed over pages the device never took
//! (`coord-writeback`).

use std::fs::File;
use std::io;
use std::ops::{Bound, Range};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};

/// Bytes of one piece. Small enough that a journal sync behind two of them
/// waits a millisecond or two on a disk of a few hundred MB/s.
const STEP: u64 = 256 * 1024;

/// Where pieces are started and awaited: the file, or a test's record.
pub(crate) trait Writeback: std::fmt::Debug + Send + Sync + 'static {
    /// Hand `range`'s dirty bytes to the device.
    fn start(&self, range: Range<u64>) -> io::Result<()>;
    /// Wait for what of `range` is on its way there.
    fn wait(&self, range: Range<u64>) -> io::Result<()>;
}

impl Writeback for File {
    fn start(&self, range: Range<u64>) -> io::Result<()> {
        coord_writeback::start(self, range)
    }

    fn wait(&self, range: Range<u64>) -> io::Result<()> {
        coord_writeback::wait(self, range)
    }
}

/// A storage backend whose syncs are paced (module docs).
#[derive(Debug)]
pub(crate) struct Paced<B, W> {
    inner: B,
    /// `None` where the system has no such call: syncs are then `inner`'s.
    writeback: Option<W>,
    /// Offset and length of each write since the last sync.
    written: Mutex<Vec<(u64, u64)>>,
    /// Whether a writeback error was reported here, and so nowhere else.
    failed: AtomicBool,
}

impl Paced<FileBackend, File> {
    /// redb's own file backend over `file`, opened for reading and writing.
    pub(crate) fn over_file(file: File) -> Result<Self, redb::DatabaseError> {
        let writeback = coord_writeback::supported(&file)
            .then(|| file.try_clone())
            .transpose()?;
        Ok(Paced::new(FileBackend::new(file)?, writeback))
    }
}

impl<B, W: Writeback> Paced<B, W> {
    fn new(inner: B, writeback: Option<W>) -> Self {
        Paced {
            inner,
            writeback,
            written: Mutex::default(),
            failed: AtomicBool::new(false),
        }
    }

    /// Start what was written since the last sync, piece by piece, and wait
    /// for all but the last two. The caller's sync waits for those.
    fn pace(&self, writeback: &W) -> io::Result<()> {
        let written =
            std::mem::take(&mut *self.written.lock().unwrap_or_else(PoisonError::into_inner));
        let pieces = pieces(written, STEP);
        // One piece is what the sync alone would send.
        if pieces.len() < 2 {
            return Ok(());
        }
        let mut before: Option<Range<u64>> = None;
        for piece in pieces {
            writeback.start(piece.clone())?;
            if let Some(before) = before.replace(piece) {
                writeback.wait(before)?;
            }
        }
        Ok(())
    }
}

/// `written` in file order, cut where a piece reaches `step` bytes. A piece
/// spans what lies between its writes, of which nothing is dirty.
fn pieces(mut written: Vec<(u64, u64)>, step: u64) -> Vec<Range<u64>> {
    written.sort_unstable();
    let mut pieces: Vec<Range<u64>> = Vec::new();
    let mut open = 0;
    for (at, len) in written {
        let end = at.saturating_add(len);
        match pieces.last_mut() {
            Some(piece) if open < step => {
                piece.end = piece.end.max(end);
                open += len;
            }
            _ => {
                pieces.push(at..end);
                open = len;
            }
        }
    }
    pieces
}

impl<B: StorageBackend, W: Writeback> StorageBackend for Paced<B, W> {
    fn len(&self) -> Result<u64, io::Error> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), io::Error> {
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), io::Error> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), io::Error> {
        if let Some(writeback) = &self.writeback {
            if self.failed.load(Ordering::Acquire) {
                return Err(io::Error::other(
                    "an earlier writeback of this file failed; what it holds is unknown",
                ));
            }
            self.pace(writeback)
                .inspect_err(|_| self.failed.store(true, Ordering::Release))?;
        }
        self.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), io::Error> {
        self.inner.write(offset, data)?;
        if self.writeback.is_some() {
            self.written
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((offset, data.len() as u64));
        }
        Ok(())
    }

    fn close(&self) -> Result<(), io::Error> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use redb::ReadableDatabase;
    use redb::backends::InMemoryBackend;
    use std::sync::Arc;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Did {
        Start(Range<u64>),
        Wait(Range<u64>),
        Sync,
    }

    /// Records what a sync asks of the kernel, and fails the call it is told to.
    #[derive(Debug, Clone, Default)]
    struct Record {
        did: Arc<Mutex<Vec<Did>>>,
        fail: Arc<Mutex<Option<Did>>>,
    }

    impl Record {
        fn took(&self, did: Did) -> io::Result<()> {
            let fails = self.fail.lock().unwrap().as_ref() == Some(&did);
            self.did.lock().unwrap().push(did);
            if fails {
                Err(io::Error::other("the device failed"))
            } else {
                Ok(())
            }
        }

        fn did(&self) -> Vec<Did> {
            std::mem::take(&mut self.did.lock().unwrap())
        }
    }

    impl Writeback for Record {
        fn start(&self, range: Range<u64>) -> io::Result<()> {
            self.took(Did::Start(range))
        }

        fn wait(&self, range: Range<u64>) -> io::Result<()> {
            self.took(Did::Wait(range))
        }
    }

    /// Memory, whose syncs are recorded beside the writeback's calls.
    #[derive(Debug)]
    struct Memory(InMemoryBackend, Record);

    impl StorageBackend for Memory {
        fn len(&self) -> Result<u64, io::Error> {
            self.0.len()
        }

        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), io::Error> {
            self.0.read(offset, out)
        }

        fn set_len(&self, len: u64) -> Result<(), io::Error> {
            self.0.set_len(len)
        }

        fn sync_data(&self) -> Result<(), io::Error> {
            self.1.took(Did::Sync)
        }

        fn write(&self, offset: u64, data: &[u8]) -> Result<(), io::Error> {
            self.0.write(offset, data)
        }
    }

    fn paced(record: &Record, writeback: bool) -> Paced<Memory, Record> {
        Paced::new(
            Memory(InMemoryBackend::new(), record.clone()),
            writeback.then(|| record.clone()),
        )
    }

    const PAGE: u64 = 64 * 1024;

    /// Write the `pages`, in that order, each four to a piece.
    fn write(backend: &Paced<Memory, Record>, pages: &[u64]) {
        backend
            .set_len((pages.iter().max().unwrap() + 1) * PAGE)
            .unwrap();
        for page in pages {
            backend.write(page * PAGE, &[1; PAGE as usize]).unwrap();
        }
    }

    /// Pieces go out in file order whatever order the writes came in, two
    /// out at most, and the sync comes last. The next sync has only what was
    /// written after this one.
    #[test]
    fn a_sync_starts_its_pieces_in_file_order_with_two_out_at_most() {
        let record = Record::default();
        let backend = paced(&record, true);
        write(&backend, &[30, 2, 9, 0, 11, 1, 3, 10, 8]);
        backend.sync_data().unwrap();
        let (a, b, c) = (0..4 * PAGE, 8 * PAGE..12 * PAGE, 30 * PAGE..31 * PAGE);
        assert_eq!(
            record.did(),
            [
                Did::Start(a.clone()),
                Did::Start(b.clone()),
                Did::Wait(a),
                Did::Start(c),
                Did::Wait(b),
                Did::Sync,
            ]
        );
        backend.sync_data().unwrap();
        assert_eq!(record.did(), [Did::Sync], "nothing was written since");
        write(&backend, &[5, 6]);
        backend.sync_data().unwrap();
        assert_eq!(record.did(), [Did::Sync], "one piece is the sync's own");
    }

    /// A writeback error comes back from the sync it was met in, before the
    /// file is synced, and from every sync after it: the kernel would report
    /// it to nobody again.
    #[test]
    fn a_writeback_error_fails_its_sync_and_every_later_one() {
        for failing in [Did::Start(4 * PAGE..8 * PAGE), Did::Wait(0..4 * PAGE)] {
            let record = Record::default();
            let backend = paced(&record, true);
            write(&backend, &[0, 1, 2, 3, 4, 5, 6, 7]);
            *record.fail.lock().unwrap() = Some(failing.clone());
            backend.sync_data().unwrap_err();
            assert_eq!(record.did().last(), Some(&failing));
            *record.fail.lock().unwrap() = None;
            backend.sync_data().unwrap_err();
            write(&backend, &[0]);
            backend.sync_data().unwrap_err();
            assert_eq!(record.did(), [], "a sync after it reported success");
        }
    }

    /// A commit over a failed writeback is a failed commit, and redb takes
    /// no more: the store above stops on it as on a failed sync.
    #[test]
    fn a_commit_whose_writeback_failed_is_no_commit() {
        const TABLE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("t");
        let (fails, waited) = (Arc::new(AtomicBool::new(false)), Arc::default());
        let writeback = Fails(Arc::clone(&fails), Arc::clone(&waited));
        let db = redb::Database::builder()
            .create_with_backend(Paced::new(InMemoryBackend::new(), Some(writeback)))
            .unwrap();
        let commit = |of: u64| -> Result<(), redb::Error> {
            let txn = db.begin_write()?;
            {
                let mut table = txn.open_table(TABLE)?;
                for row in 0..400 {
                    table.insert(row * 8 + of, [9; 3000].as_slice())?;
                }
            }
            Ok(txn.commit()?)
        };
        commit(1).unwrap();
        assert!(waited.load(Ordering::Acquire), "the commit was not paced");
        fails.store(true, Ordering::Release);
        assert!(commit(2).is_err());
        fails.store(false, Ordering::Release);
        assert!(commit(3).is_err(), "a commit after it succeeded");
    }

    /// Fails every wait while the first says so, and notes in the second
    /// that there was one.
    #[derive(Debug)]
    struct Fails(Arc<AtomicBool>, Arc<AtomicBool>);

    impl Writeback for Fails {
        fn start(&self, _: Range<u64>) -> io::Result<()> {
            Ok(())
        }

        fn wait(&self, _: Range<u64>) -> io::Result<()> {
            self.1.store(true, Ordering::Release);
            if self.0.load(Ordering::Acquire) {
                Err(io::Error::other("the device failed"))
            } else {
                Ok(())
            }
        }
    }

    /// Where the system has no such call, a sync is the file's own.
    #[test]
    fn without_the_call_a_sync_is_only_a_sync() {
        let record = Record::default();
        let backend = paced(&record, false);
        write(&backend, &[0, 1, 2, 3, 4, 5, 6, 7, 8]);
        backend.sync_data().unwrap();
        assert_eq!(record.did(), [Did::Sync]);
        assert!(backend.written.lock().unwrap().is_empty());
    }

    /// Every written byte is in some piece, pieces are in order and do not
    /// overlap a neighbour's start, and all but the last reach the step.
    #[test]
    fn pieces_cover_what_was_written() {
        let mut state = 7_u64;
        let mut draw = |n: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        for _ in 0..200 {
            let written: Vec<(u64, u64)> = (0..draw(60))
                .map(|_| (draw(500) * 4096, (1 + draw(4)) * 4096))
                .collect();
            let cut = pieces(written.clone(), 32 * 1024);
            for (at, len) in &written {
                let covered = (*at..at + len)
                    .step_by(4096)
                    .all(|page| cut.iter().any(|p| p.contains(&page)));
                assert!(covered, "{at}+{len} is in no piece of {cut:?}");
            }
            assert!(cut.is_sorted_by(|a, b| a.start <= b.start));
            assert_eq!(cut.is_empty(), written.is_empty());
        }
    }

    /// Over a real file: a database written in large commits, then closed,
    /// opens with all of it.
    #[test]
    fn a_paced_files_commits_are_all_there() {
        const TABLE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("t");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paced.redb");
        let open = || {
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .unwrap();
            redb::Database::builder()
                .create_with_backend(Paced::over_file(file).unwrap())
                .unwrap()
        };
        let db = open();
        for commit in 0..8_u64 {
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(TABLE).unwrap();
                for row in 0..200 {
                    table
                        .insert(row * 8 + commit, [commit as u8; 4000].as_slice())
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }
        drop(db);
        let db = open();
        let table = db.begin_read().unwrap().open_table(TABLE).unwrap();
        for key in 0..1600_u64 {
            let value = table.get(key).unwrap().unwrap();
            assert_eq!(value.value(), [(key % 8) as u8; 4000]);
        }
    }
}
