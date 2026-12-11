//! Fault-injecting `redb::StorageBackend` (task-09; design Sections 17.3,
//! 17.14, 21.2 fidelity level B).
//!
//! The real redb engine runs over [`FaultBackend`], which keeps two byte
//! images:
//!
//! * the **volatile** image, what the process sees (OS page cache);
//! * the **durable** image, what survives a crash.
//!
//! Writes and length changes go to the volatile image and are remembered,
//! in order, as unsynced operations; `sync_data` moves them to the durable
//! image. A [`FaultPlan`] scripts, by operation ordinal, a write failure
//! (optionally after a controlled prefix of the buffer landed, as a real
//! short write does), a sync failure (which may persist any permitted subset
//! of the unsynced operations), an ENOSPC window and a crash. A crash **freezes** the backend: every later
//! operation fails, so a destructor or background flush can never reach the
//! durable image, and the crash image is derived from the durable image
//! plus a seeded, possibly torn and reordered, subset of the unsynced tail.
//! The next process is a fresh backend over that crash image.
//!
//! This qualifies the engine's use of write/sync boundaries under
//! controlled schedules. It is not a model of arbitrary OS power loss,
//! Fjall, raft-engine or the composed journal boundary (task-j05).
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use rand_chacha::ChaCha12Rng;
use rand_core::{Rng, SeedableRng};

/// Which unsynced writes survive a crash or a failed sync.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tail {
    /// Nothing unsynced survives.
    #[default]
    None,
    /// Everything unsynced survives (as if the OS had flushed it).
    All,
    /// A seeded subset survives, each write possibly torn to a prefix and
    /// applied in an arbitrary order.
    Seeded(u64),
}

/// Granularity at which a failing write is torn: a real disk persists or
/// drops whole sectors, never part of one. (The seeded crash tail still
/// tears at byte granularity as a deliberately pessimistic model.)
pub const SECTOR_BYTES: usize = 512;

/// Scripted faults by operation ordinal (1-based, counting every write,
/// set_len and sync call).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    /// Fail this write with a generic I/O error.
    pub fail_write_at: Option<u64>,
    /// Bytes of the failing write that reach the volatile image (and the
    /// unsynced log) before the error is returned: a short or torn write.
    /// Rounded down to whole sectors ([`SECTOR_BYTES`]), because a disk
    /// tears a write at sector granularity, and capped below the buffer
    /// length, because a write that landed completely does not fail. Zero
    /// (the default) fails before any byte lands.
    pub fail_write_prefix: usize,
    /// Fail this sync; the unsynced tail is persisted per `tail`.
    pub fail_sync_at: Option<u64>,
    /// Inclusive ENOSPC window: writes and length changes fail with
    /// `StorageFull` while the ordinal lies inside it.
    pub enospc: Option<(u64, u64)>,
    /// Crash immediately after this operation completes.
    pub crash_after: Option<u64>,
    /// Tail policy for crashes and failed syncs.
    pub tail: Tail,
    /// Hold this operation before it takes effect, until the test calls
    /// [`Shared::release`]: the writer's thread waits there with what it
    /// wrote before it unsynced, so another device can be crashed with
    /// this one dirty (task-j05 step 3, both devices dirty at once). If
    /// the power is cut while it waits, the operation is rejected as any
    /// operation after a crash is.
    pub park_before: Option<u64>,
}

/// One recorded operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// `write(offset, len)`.
    Write {
        /// Offset.
        offset: u64,
        /// Length.
        len: usize,
    },
    /// `set_len(len)`.
    SetLen {
        /// New length.
        len: u64,
    },
    /// `sync_data()`.
    Sync,
    /// A read (not counted as an ordinal).
    Read {
        /// Offset.
        offset: u64,
        /// Length.
        len: usize,
    },
    /// An operation rejected because the backend was frozen.
    Rejected,
    /// An operation that failed by script.
    Failed,
}

/// One unsynced operation, in issue order.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Unsynced {
    Write { offset: u64, bytes: Vec<u8> },
    SetLen { len: u64 },
}

#[derive(Debug, Default)]
struct Images {
    durable: Vec<u8>,
    volatile: Vec<u8>,
    /// Unsynced writes and length changes in the order they were issued;
    /// `apply_tail` replays a subset in an order the tail policy chooses.
    unsynced: Vec<Unsynced>,
}

/// Shared state so the test can inspect and derive images after a crash.
#[derive(Debug, Default)]
pub struct Shared {
    images: Mutex<Images>,
    ops: AtomicU64,
    /// The power line: shared with another kit's (see
    /// [`FaultBackend::with_power`]), a crash in either halts both.
    frozen: Arc<AtomicBool>,
    log: Mutex<Vec<Op>>,
    plan: Mutex<FaultPlan>,
    park: Mutex<Park>,
    parked: Condvar,
}

/// Where a writer held by [`FaultPlan::park_before`] stands.
#[derive(Debug, Default)]
struct Park {
    /// The ordinal it is held at, once it reached it.
    at: Option<u64>,
    released: bool,
}

impl Shared {
    /// Number of counted operations so far.
    pub fn ops(&self) -> u64 {
        self.ops.load(Ordering::SeqCst)
    }

    /// Wait up to `timeout` for a writer to reach
    /// [`FaultPlan::park_before`]; the ordinal it is held at, or `None` if
    /// none got there.
    pub fn wait_parked(&self, timeout: Duration) -> Option<u64> {
        let park = self.park.lock().unwrap();
        let (park, _) = self
            .parked
            .wait_timeout_while(park, timeout, |p| p.at.is_none() && !p.released)
            .unwrap();
        park.at
    }

    /// Let a writer held by [`FaultPlan::park_before`] go on, and any that
    /// reaches it later pass.
    pub fn release(&self) {
        self.park.lock().unwrap().released = true;
        self.parked.notify_all();
    }

    /// Whether the backend is frozen (crashed).
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::SeqCst)
    }

    /// Operation log.
    pub fn log(&self) -> Vec<Op> {
        self.log.lock().unwrap().clone()
    }

    /// Current durable image (what a crash right now would preserve
    /// before any tail policy).
    pub fn durable(&self) -> Vec<u8> {
        self.images.lock().unwrap().durable.clone()
    }

    /// Current volatile image.
    pub fn volatile(&self) -> Vec<u8> {
        self.images.lock().unwrap().volatile.clone()
    }

    /// Number of unsynced writes.
    pub fn unsynced(&self) -> usize {
        self.images.lock().unwrap().unsynced.len()
    }

    /// Freeze now (a crash not scheduled by the plan).
    pub fn crash(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    /// Replace the plan (for example to open an ENOSPC window later).
    pub fn set_plan(&self, plan: FaultPlan) {
        *self.plan.lock().unwrap() = plan;
    }

    /// The image the next process sees after a crash under `tail`.
    pub fn crash_image(&self, tail: Tail) -> Vec<u8> {
        let images = self.images.lock().unwrap();
        apply_tail(&images, tail)
    }
}

fn apply_tail(images: &Images, tail: Tail) -> Vec<u8> {
    split_tail(images, tail).0
}

/// The image `tail` leaves, and the unsynced operations it did not
/// persist, in issue order: the ones it dropped, and the unwritten rest of
/// a write it tore. A failed sync keeps exactly those pending, so a later
/// crash image never replays an operation the failed sync already
/// persisted over what came after it.
fn split_tail(images: &Images, tail: Tail) -> (Vec<u8>, Vec<Unsynced>) {
    let seed = match tail {
        Tail::None => return (images.durable.clone(), images.unsynced.clone()),
        // Everything unsynced survives in issue order: exactly the volatile
        // image, including a shrink that followed an earlier write.
        Tail::All => return (images.volatile.clone(), Vec::new()),
        Tail::Seeded(seed) => seed,
    };
    let mut rng = ChaCha12Rng::seed_from_u64(seed);
    // Keep each operation with probability 1/2, tear surviving writes to a
    // prefix sometimes, and shuffle the survivors. A length change is one
    // of the operations: it survives, or not, and lands wherever the
    // shuffle puts it.
    let (mut kept, mut rest) = (Vec::new(), Vec::new());
    for (i, op) in images.unsynced.iter().enumerate() {
        if rng.next_u32() % 2 == 0 {
            kept.push((i, op.clone()));
        } else {
            rest.push((i, op.clone()));
        }
    }
    for (i, op) in &mut kept {
        if let Unsynced::Write { offset, bytes } = op
            && rng.next_u32() % 4 == 0
        {
            let keep = (rng.next_u32() as usize) % (bytes.len() + 1);
            let unwritten = bytes.split_off(keep);
            if !unwritten.is_empty() {
                rest.push((
                    *i,
                    Unsynced::Write {
                        offset: *offset + keep as u64,
                        bytes: unwritten,
                    },
                ));
            }
        }
    }
    for i in (1..kept.len()).rev() {
        let j = (rng.next_u32() as usize) % (i + 1);
        kept.swap(i, j);
    }
    let mut out = images.durable.clone();
    for (_, op) in kept {
        match op {
            Unsynced::Write { offset, bytes } => {
                let end = offset as usize + bytes.len();
                if end > out.len() {
                    out.resize(end, 0);
                }
                out[offset as usize..end].copy_from_slice(&bytes);
            }
            Unsynced::SetLen { len } => out.resize(len as usize, 0),
        }
    }
    rest.sort_by_key(|(i, _)| *i);
    (out, rest.into_iter().map(|(_, op)| op).collect())
}

/// The backend.
#[derive(Debug)]
pub struct FaultBackend {
    shared: Arc<Shared>,
}

impl FaultBackend {
    /// New backend over an initial durable image (empty for a fresh
    /// database) with a plan.
    pub fn new(image: Vec<u8>, plan: FaultPlan) -> (FaultBackend, Arc<Shared>) {
        Self::with_power(image, plan, Arc::default())
    }

    /// [`FaultBackend::new`] on a power line shared with other devices
    /// (task-j05): a crash any of them schedules freezes every one at the
    /// same instant, as one machine's power loss would, and none of them
    /// takes a write after it.
    pub fn with_power(
        image: Vec<u8>,
        plan: FaultPlan,
        power: Arc<AtomicBool>,
    ) -> (FaultBackend, Arc<Shared>) {
        let shared = Arc::new(Shared {
            frozen: power,
            ..Shared::default()
        });
        {
            let mut images = shared.images.lock().unwrap();
            images.durable = image.clone();
            images.volatile = image;
        }
        *shared.plan.lock().unwrap() = plan;
        (
            FaultBackend {
                shared: shared.clone(),
            },
            shared,
        )
    }

    fn frozen_err() -> io::Error {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            "backend frozen after simulated crash",
        )
    }

    /// Count an operation; returns its ordinal or the frozen error.
    fn begin(&self, op: Op) -> io::Result<u64> {
        if self.shared.frozen.load(Ordering::SeqCst) {
            self.shared.log.lock().unwrap().push(Op::Rejected);
            return Err(Self::frozen_err());
        }
        let n = self.shared.ops.fetch_add(1, Ordering::SeqCst) + 1;
        let plan = *self.shared.plan.lock().unwrap();
        if plan.park_before == Some(n) {
            let mut park = self.shared.park.lock().unwrap();
            if !park.released {
                park.at = Some(n);
                self.shared.parked.notify_all();
                drop(
                    self.shared
                        .parked
                        .wait_while(park, |p| !p.released)
                        .unwrap(),
                );
            }
            if self.shared.frozen.load(Ordering::SeqCst) {
                self.shared.log.lock().unwrap().push(Op::Rejected);
                return Err(Self::frozen_err());
            }
        }
        self.shared.log.lock().unwrap().push(op);
        Ok(n)
    }

    fn maybe_crash(&self, n: u64) {
        let plan = *self.shared.plan.lock().unwrap();
        if plan.crash_after == Some(n) {
            self.shared.frozen.store(true, Ordering::SeqCst);
        }
    }

    fn in_enospc(&self, n: u64) -> bool {
        let plan = *self.shared.plan.lock().unwrap();
        plan.enospc.is_some_and(|(lo, hi)| n >= lo && n <= hi)
    }
}

impl redb::StorageBackend for FaultBackend {
    fn len(&self) -> io::Result<u64> {
        if self.shared.frozen.load(Ordering::SeqCst) {
            return Err(Self::frozen_err());
        }
        Ok(self.shared.images.lock().unwrap().volatile.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        if self.shared.frozen.load(Ordering::SeqCst) {
            self.shared.log.lock().unwrap().push(Op::Rejected);
            return Err(Self::frozen_err());
        }
        self.shared.log.lock().unwrap().push(Op::Read {
            offset,
            len: out.len(),
        });
        let images = self.shared.images.lock().unwrap();
        let end = offset as usize + out.len();
        if end > images.volatile.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read past end",
            ));
        }
        out.copy_from_slice(&images.volatile[offset as usize..end]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let n = self.begin(Op::SetLen { len })?;
        if self.in_enospc(n) {
            self.shared.log.lock().unwrap().push(Op::Failed);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated ENOSPC",
            ));
        }
        {
            let mut images = self.shared.images.lock().unwrap();
            images.volatile.resize(len as usize, 0);
            images.unsynced.push(Unsynced::SetLen { len });
        }
        self.maybe_crash(n);
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        let n = self.begin(Op::Sync)?;
        let plan = *self.shared.plan.lock().unwrap();
        let mut images = self.shared.images.lock().unwrap();
        if plan.fail_sync_at == Some(n) {
            // A failed sync may have persisted any permitted subset; what
            // it did not persist, and only that, stays pending against the
            // new image.
            let (persisted, pending) = split_tail(&images, plan.tail);
            images.durable = persisted;
            images.unsynced = pending;
            drop(images);
            self.shared.log.lock().unwrap().push(Op::Failed);
            self.maybe_crash(n);
            return Err(io::Error::other("simulated sync failure"));
        }
        images.durable = images.volatile.clone();
        images.unsynced.clear();
        drop(images);
        self.maybe_crash(n);
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let n = self.begin(Op::Write {
            offset,
            len: data.len(),
        })?;
        let plan = *self.shared.plan.lock().unwrap();
        if self.in_enospc(n) {
            self.shared.log.lock().unwrap().push(Op::Failed);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated ENOSPC",
            ));
        }
        let failing = plan.fail_write_at == Some(n);
        // A failing write may still have modified a prefix of the buffer,
        // as a real short write does; that prefix is unsynced like any
        // other write.
        let landed = if failing {
            let capped = plan.fail_write_prefix.min(data.len().saturating_sub(1));
            &data[..capped / SECTOR_BYTES * SECTOR_BYTES]
        } else {
            data
        };
        if !landed.is_empty() {
            let mut images = self.shared.images.lock().unwrap();
            let end = offset as usize + landed.len();
            if end > images.volatile.len() {
                images.volatile.resize(end, 0);
            }
            images.volatile[offset as usize..end].copy_from_slice(landed);
            images.unsynced.push(Unsynced::Write {
                offset,
                bytes: landed.to_vec(),
            });
        }
        if failing {
            self.shared.log.lock().unwrap().push(Op::Failed);
            return Err(io::Error::other("simulated write failure"));
        }
        self.maybe_crash(n);
        Ok(())
    }

    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn images(durable: &[u8]) -> Images {
        Images {
            durable: durable.to_vec(),
            volatile: durable.to_vec(),
            unsynced: Vec::new(),
        }
    }

    #[test]
    fn tail_all_reproduces_a_shrink_after_a_write() {
        // Write past the end, then shrink: the volatile image is short.
        let mut im = images(&[1; 8]);
        im.volatile.resize(16, 0);
        im.volatile[8..16].copy_from_slice(&[9; 8]);
        im.unsynced.push(Unsynced::Write {
            offset: 8,
            bytes: vec![9; 8],
        });
        im.volatile.truncate(4);
        im.unsynced.push(Unsynced::SetLen { len: 4 });
        assert_eq!(apply_tail(&im, Tail::All), vec![1; 4]);
        assert_eq!(apply_tail(&im, Tail::None), vec![1; 8]);
        // A seeded tail keeps, tears and reorders the two operations, so it
        // produces a length between the shrink and the (possibly torn)
        // write, never something the operations cannot produce.
        let mut shrunk = false;
        for seed in 0..64 {
            let out = apply_tail(&im, Tail::Seeded(seed));
            assert!((4..=16).contains(&out.len()), "{seed}: {}", out.len());
            shrunk |= out.len() == 4;
        }
        assert!(shrunk, "some schedule keeps the shrink last");
    }

    /// A failed sync keeps pending only what it did not persist: one that
    /// persisted everything leaves nothing a later crash image could
    /// replay over it, and one that persisted nothing keeps everything.
    #[test]
    fn a_failed_sync_keeps_pending_only_what_it_did_not_persist() {
        use redb::StorageBackend;
        for seed in 0..16 {
            let (backend, shared) = FaultBackend::new(
                Vec::new(),
                FaultPlan {
                    fail_sync_at: Some(3),
                    tail: Tail::All,
                    ..FaultPlan::default()
                },
            );
            backend.write(0, b"aaaa").unwrap();
            backend.write(0, b"bb").unwrap();
            assert!(backend.sync_data().is_err());
            assert_eq!(shared.durable(), b"bbaa");
            assert_eq!(shared.unsynced(), 0);
            assert_eq!(shared.crash_image(Tail::Seeded(seed)), b"bbaa", "{seed}");
        }
        let (backend, shared) = FaultBackend::new(
            Vec::new(),
            FaultPlan {
                fail_sync_at: Some(3),
                tail: Tail::None,
                ..FaultPlan::default()
            },
        );
        backend.write(0, b"aaaa").unwrap();
        backend.write(0, b"bb").unwrap();
        assert!(backend.sync_data().is_err());
        assert_eq!(shared.durable(), b"");
        assert_eq!(shared.unsynced(), 2);
    }

    #[test]
    fn a_failing_write_lands_only_its_prefix() {
        use redb::StorageBackend;
        let (backend, shared) = FaultBackend::new(
            vec![0; 2048],
            FaultPlan {
                fail_write_at: Some(1),
                fail_write_prefix: 1000,
                ..FaultPlan::default()
            },
        );
        assert!(backend.write(0, &[7; 1536]).is_err());
        let mut expected = vec![0; 2048];
        expected[..512].fill(7);
        assert_eq!(shared.volatile(), expected, "one whole sector landed");
        assert_eq!(shared.unsynced(), 1);
        assert_eq!(shared.durable(), vec![0; 2048]);
        assert_eq!(shared.crash_image(Tail::All), expected);
        // A prefix covering the whole buffer lands all but the last sector.
        let (backend, shared) = FaultBackend::new(
            vec![0; 2048],
            FaultPlan {
                fail_write_at: Some(1),
                fail_write_prefix: usize::MAX,
                ..FaultPlan::default()
            },
        );
        assert!(backend.write(0, &[7; 1536]).is_err());
        let mut expected = vec![0; 2048];
        expected[..1024].fill(7);
        assert_eq!(shared.volatile(), expected);
        // A sub-sector write never lands partially; the default lands nothing.
        let (backend, shared) = FaultBackend::new(
            vec![0; 8],
            FaultPlan {
                fail_write_at: Some(1),
                fail_write_prefix: usize::MAX,
                ..FaultPlan::default()
            },
        );
        assert!(backend.write(0, &[7; 6]).is_err());
        assert_eq!(shared.volatile(), vec![0; 8]);
        assert_eq!(shared.unsynced(), 0);
    }
}
