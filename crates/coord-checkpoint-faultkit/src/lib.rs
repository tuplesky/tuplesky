//! Fault-injecting [`ImageFs`] for the checkpoint image stores (task-j05
//! step 4; design Sections 17.16.3, 21.4).
//!
//! [`FaultFs`] is an in-memory file system that keeps, for every file and
//! every directory, what the process sees apart from what survives a
//! crash:
//!
//! * a **file** has a volatile image (its bytes as written) and a durable
//!   one (its bytes at its last sync);
//! * a **directory** has its durable entries (as of its last directory
//!   sync) and the log of entry changes since: each creation, removal and
//!   rename inside it, in order. What the process lists is the durable
//!   entries with the whole log applied.
//!
//! Every mutating operation is counted. [`ImageFs::write_synced`] counts
//! three, its creation (or its truncation in place, of a file already
//! there), its write and its file sync, so a crash can fall
//! between them, as a crash can between the three system calls `std::fs`
//! makes. [`ImageFs::create_dir_all`] counts one a directory it creates.
//! Reads are never counted or faulted, and are allowed after a crash.
//!
//! A [`FaultPlan`] scripts, by operation ordinal, a crash, a failure (EIO
//! with no effect), a stall (the operation starts late, as on a slow
//! device), a hold until the test releases it, and for negative controls a file sync or a directory sync
//! that reports success and makes nothing durable. A crash **halts**
//! the device, as the journal's and the projection's kits do: every later
//! mutating operation returns success and changes nothing, as if the
//! process had died at the crash. The three kits can share one power line
//! ([`FaultFs::with_power`]), so a crash in any of them halts all three.
//! A test therefore counts nothing it observes once [`Shared::is_frozen`]
//! holds.
//!
//! [`Shared::crash_image`] then gives the next boot's file system: every
//! file and directory reachable from the root through the surviving
//! entries, under a [`Tail`] policy for what wasn't synced:
//!
//! * a directory keeps a prefix of its entry log: none of it, all of it,
//!   or a seeded length. Changes inside one directory survive in the
//!   order they were made, which is what a journaling file system's
//!   metadata gives; changes in different directories survive
//!   independently;
//! * a file keeps its durable bytes, its volatile bytes, or, seeded, a
//!   torn prefix of its volatile bytes (for a file truncated in place and
//!   rewritten, the prefix may be empty).
//!
//! # What this does not control
//!
//! - **A removal is one operation.** `remove_dir_all` takes a whole tree
//!   out of its parent's entries in one step, and a crash cannot fall
//!   between the removal of a tree's files. The stores only remove trees
//!   that nothing selects, so a partial removal would leave the same
//!   unselected leftover the store already tolerates.
//! - **A rename stays within one directory,** as every rename the stores
//!   make does. One across directories is refused.
//! - **A sync after a failed sync** succeeds and persists what is
//!   volatile. Linux can mark pages clean after a failed `fsync`; the
//!   stores give up on a failed sync and leave the previous baseline,
//!   so nothing here relies on a retry.
//!
//! This qualifies the stores' order of writes, syncs and renames under
//! controlled schedules. It is not a model of arbitrary OS power loss.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use coord_checkpoint::fs::{Entry, ImageFs};
use rand_chacha::ChaCha12Rng;
use rand_core::{Rng, SeedableRng};

/// `EIO`, the error a failing device returns.
const EIO: i32 = 5;

/// Scripted faults by operation ordinal (1-based, counting every mutating
/// operation; see the crate's documentation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    /// Crash immediately after this operation completes.
    pub crash_after: Option<u64>,
    /// Fail this operation with `EIO`, with no effect.
    pub fail_at: Option<u64>,
    /// A lying device, for negative controls: this file sync reports
    /// success and makes nothing durable.
    pub lie_on_sync_at: Option<u64>,
    /// A lying directory, for negative controls: this directory sync
    /// reports success and makes no entry durable.
    pub lie_on_dir_sync_at: Option<u64>,
    /// A slow device: this operation waits this long before it starts,
    /// for a test of what a deadline cuts short (task-d126).
    pub stall_before: Option<(u64, Duration)>,
    /// Hold this operation before it starts, until the test calls
    /// [`Shared::release`], so a test can look at what the caller holds
    /// at that point (#378 review). If the power is cut while it waits,
    /// the operation is rejected as any after a crash is.
    pub park_before: Option<u64>,
}

/// What survives a crash of what was not synced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tail {
    /// Nothing unsynced survives.
    #[default]
    None,
    /// Everything unsynced survives (as if the OS had flushed it).
    All,
    /// A seeded prefix of each directory's entry log survives, and each
    /// file unsynced keeps its durable bytes, its volatile bytes or a
    /// torn prefix of them.
    Seeded(u64),
}

/// One recorded operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// A file created (or replaced) at `path`.
    Create {
        /// The path.
        path: String,
    },
    /// `len` bytes written to the file at `path`.
    Write {
        /// The path.
        path: String,
        /// The length.
        len: usize,
    },
    /// A sync of the file at `path`.
    Sync {
        /// The path.
        path: String,
    },
    /// A directory created at `path`.
    Mkdir {
        /// The path.
        path: String,
    },
    /// The tree at `path` removed.
    Remove {
        /// The path.
        path: String,
    },
    /// A rename within one directory.
    Rename {
        /// From.
        from: String,
        /// To.
        to: String,
    },
    /// A sync of the directory at `path`.
    DirSync {
        /// The path.
        path: String,
    },
    /// An operation that did nothing because the device was halted.
    Rejected,
    /// An operation that failed by script.
    Failed,
}

type Ino = usize;

/// One change to a directory's entries.
#[derive(Clone, Debug)]
enum Change {
    Insert(String, Ino),
    Remove(String),
    Rename(String, String),
}

fn apply(entries: &mut BTreeMap<String, Ino>, change: &Change) {
    match change {
        Change::Insert(name, ino) => {
            entries.insert(name.clone(), *ino);
        }
        Change::Remove(name) => {
            entries.remove(name);
        }
        Change::Rename(from, to) => {
            if let Some(ino) = entries.remove(from) {
                entries.insert(to.clone(), ino);
            }
        }
    }
}

#[derive(Clone, Debug)]
enum Node {
    File {
        volatile: Vec<u8>,
        durable: Vec<u8>,
    },
    Dir {
        durable: BTreeMap<String, Ino>,
        log: Vec<Change>,
        volatile: BTreeMap<String, Ino>,
    },
}

impl Node {
    fn dir() -> Self {
        Node::Dir {
            durable: BTreeMap::new(),
            log: Vec::new(),
            volatile: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
struct Tree {
    /// `nodes[0]` is the root directory, which always exists.
    nodes: Vec<Node>,
}

impl Default for Tree {
    fn default() -> Self {
        Tree {
            nodes: vec![Node::dir()],
        }
    }
}

fn names(path: &Path) -> io::Result<Vec<String>> {
    let mut out = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
            Component::ParentDir => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the checkpoint fault kit takes no `..` in a path",
                ));
            }
            Component::Normal(name) => out.push(
                name.to_str()
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "a name that is not UTF-8")
                    })?
                    .to_owned(),
            ),
        }
    }
    Ok(out)
}

fn not_found() -> io::Error {
    io::Error::from(io::ErrorKind::NotFound)
}

impl Tree {
    fn lookup(&self, path: &Path) -> Option<Ino> {
        let mut at = 0;
        for name in names(path).ok()? {
            match &self.nodes[at] {
                Node::Dir { volatile, .. } => at = *volatile.get(&name)?,
                Node::File { .. } => return None,
            }
        }
        Some(at)
    }

    /// The directory that holds `path`'s entry, and the entry's name.
    fn parent(&self, path: &Path) -> io::Result<(Ino, String)> {
        let mut names = names(path)?;
        let name = names
            .pop()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "the root has no parent"))?;
        let mut at = 0;
        for part in names {
            match &self.nodes[at] {
                Node::Dir { volatile, .. } => at = *volatile.get(&part).ok_or_else(not_found)?,
                Node::File { .. } => return Err(not_found()),
            }
        }
        match self.nodes[at] {
            Node::Dir { .. } => Ok((at, name)),
            Node::File { .. } => Err(not_found()),
        }
    }

    fn change(&mut self, dir: Ino, change: Change) {
        if let Node::Dir { log, volatile, .. } = &mut self.nodes[dir] {
            apply(volatile, &change);
            log.push(change);
        }
    }

    fn add(&mut self, node: Node) -> Ino {
        self.nodes.push(node);
        self.nodes.len() - 1
    }

    fn unsynced(&self, ino: Ino, out: &mut usize, seen: &mut Vec<bool>) {
        if std::mem::replace(&mut seen[ino], true) {
            return;
        }
        match &self.nodes[ino] {
            Node::File { volatile, durable } => {
                if volatile != durable {
                    *out += 1;
                }
            }
            Node::Dir { log, volatile, .. } => {
                *out += log.len();
                for child in volatile.values() {
                    self.unsynced(*child, out, seen);
                }
            }
        }
    }

    /// The node `ino` as it survives under `tail`, copied into `into`.
    fn survive(&self, ino: Ino, tail: Tail, rng: &mut ChaCha12Rng, into: &mut Tree) -> Ino {
        match &self.nodes[ino] {
            Node::File { volatile, durable } => {
                let bytes = if volatile == durable {
                    durable.clone()
                } else {
                    match tail {
                        Tail::None => durable.clone(),
                        Tail::All => volatile.clone(),
                        Tail::Seeded(_) => match rng.next_u32() % 3 {
                            0 => durable.clone(),
                            1 => volatile.clone(),
                            _ => {
                                let keep = rng.next_u32() as usize % (volatile.len() + 1);
                                volatile[..keep].to_vec()
                            }
                        },
                    }
                };
                into.add(Node::File {
                    volatile: bytes.clone(),
                    durable: bytes,
                })
            }
            Node::Dir { durable, log, .. } => {
                let keep = match tail {
                    Tail::None => 0,
                    Tail::All => log.len(),
                    Tail::Seeded(_) => rng.next_u32() as usize % (log.len() + 1),
                };
                let mut entries = durable.clone();
                for change in &log[..keep] {
                    apply(&mut entries, change);
                }
                let mut kept = BTreeMap::new();
                for (name, child) in entries {
                    let copied = self.survive(child, tail, rng, into);
                    kept.insert(name, copied);
                }
                into.add(Node::Dir {
                    durable: kept.clone(),
                    log: Vec::new(),
                    volatile: kept,
                })
            }
        }
    }
}

/// The state every handle of one [`FaultFs`] shares, and the test's view
/// of it.
#[derive(Debug, Default)]
pub struct Shared {
    plan: Mutex<FaultPlan>,
    ops: AtomicU64,
    /// The power line: shared with other kits (see
    /// [`FaultFs::with_power`]), a crash in any halts all.
    frozen: Arc<AtomicBool>,
    log: Mutex<Vec<Op>>,
    tree: Mutex<Tree>,
    /// Directories whose sync is refused as this process may not read
    /// them.
    unreadable: Mutex<Vec<std::path::PathBuf>>,
    /// Paths under which every read fails with `EIO`.
    failing_reads: Mutex<Vec<std::path::PathBuf>>,
    /// Where an operation held by [`FaultPlan::park_before`] stands.
    park: Mutex<Park>,
    parked: Condvar,
}

/// Where an operation held by [`FaultPlan::park_before`] stands, by
/// ordinal, so a device can hold one operation after another (#378
/// review).
#[derive(Debug, Default)]
struct Park {
    /// The ordinal an operation is held at, once one reached it.
    at: Option<u64>,
    /// Ordinals [`Shared::release`] has let go, before or after an
    /// operation reached them.
    released: BTreeSet<u64>,
}

/// What a counted operation is to do once begun.
enum Begun {
    /// Go ahead, as the operation with this ordinal.
    Run(u64),
    /// The device is halted: report success and change nothing.
    Halted,
}

impl Shared {
    /// Counted operations so far.
    pub fn ops(&self) -> u64 {
        self.ops.load(Ordering::SeqCst)
    }

    /// Whether a crash has halted the device.
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::SeqCst)
    }

    /// Every operation so far, in order.
    pub fn log(&self) -> Vec<Op> {
        self.log.lock().unwrap().clone()
    }

    /// Crash now: the device halts.
    pub fn crash(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    /// Refuse a sync of the directory `path` with `PermissionDenied`, as
    /// for an ancestor this process may search and not read.
    pub fn unreadable(&self, path: &Path) {
        self.unreadable.lock().unwrap().push(path.to_path_buf());
    }

    /// Fail every read of a file under `path` with `EIO`.
    pub fn fail_reads_under(&self, path: &Path) {
        self.failing_reads.lock().unwrap().push(path.to_path_buf());
    }

    /// Wait up to `timeout` for an operation to reach the current plan's
    /// [`FaultPlan::park_before`]; that ordinal once one is held there,
    /// or `None` if none got there (or it was released first).
    pub fn wait_parked(&self, timeout: Duration) -> Option<u64> {
        let target = self.plan.lock().unwrap().park_before?;
        let park = self.park.lock().unwrap();
        let (park, _) = self
            .parked
            .wait_timeout_while(park, timeout, |p| {
                p.at != Some(target) && !p.released.contains(&target)
            })
            .unwrap();
        (park.at == Some(target)).then_some(target)
    }

    /// Let the operation held at `ordinal` (the one
    /// [`Shared::wait_parked`] returned) go on, or let it pass if it has
    /// not reached it yet. Naming it lets a test arm the next hold before
    /// it lets this one go (#378 review).
    pub fn release(&self, ordinal: u64) {
        self.park.lock().unwrap().released.insert(ordinal);
        self.parked.notify_all();
    }

    /// Replace the plan (ordinals keep counting).
    pub fn set_plan(&self, plan: FaultPlan) {
        *self.plan.lock().unwrap() = plan;
    }

    /// Changes a crash now could lose: directory entry changes not yet
    /// synced, and files whose bytes are not all durable.
    pub fn unsynced(&self) -> usize {
        let tree = self.tree.lock().unwrap();
        let mut out = 0;
        let mut seen = vec![false; tree.nodes.len()];
        tree.unsynced(0, &mut out, &mut seen);
        out
    }

    /// Halt, then give the file system the next boot finds: what survives
    /// under `tail`, every bit of it durable, on a fresh device with its
    /// own power line and no plan.
    pub fn crash_image(&self, tail: Tail) -> (Arc<FaultFs>, Arc<Shared>) {
        self.crash();
        let tree = self.tree.lock().unwrap();
        let seed = match tail {
            Tail::Seeded(seed) => seed,
            _ => 0,
        };
        let mut rng = ChaCha12Rng::seed_from_u64(seed);
        // The root is node 0 of the copy: a placeholder, replaced by the
        // copied root once its children are in.
        let mut into = Tree {
            nodes: vec![Node::dir()],
        };
        let root = tree.survive(0, tail, &mut rng, &mut into);
        into.nodes.swap(0, root);
        // The swap moved whatever was at 0 (the placeholder) to `root`,
        // and nothing refers to either slot but the root itself.
        FaultFs::from_tree(into)
    }

    /// Whether the device is halted, logging the operation as rejected
    /// if so. Checked before a mutating operation resolves its path, so a
    /// halted device answers success for a path it never created, as a
    /// dead process would never have asked.
    fn halted(&self) -> bool {
        if self.is_frozen() {
            self.log.lock().unwrap().push(Op::Rejected);
            return true;
        }
        false
    }

    /// Begin a counted operation.
    fn begin(&self) -> io::Result<Begun> {
        if self.is_frozen() {
            self.log.lock().unwrap().push(Op::Rejected);
            return Ok(Begun::Halted);
        }
        let n = self.ops.fetch_add(1, Ordering::SeqCst) + 1;
        let plan = *self.plan.lock().unwrap();
        if plan.fail_at == Some(n) {
            self.log.lock().unwrap().push(Op::Failed);
            return Err(io::Error::from_raw_os_error(EIO));
        }
        if let Some((at, wait)) = plan.stall_before
            && at == n
        {
            std::thread::sleep(wait);
        }
        if plan.park_before == Some(n) {
            let mut park = self.park.lock().unwrap();
            if !park.released.contains(&n) {
                park.at = Some(n);
                self.parked.notify_all();
                drop(
                    self.parked
                        .wait_while(park, |p| !p.released.contains(&n))
                        .unwrap(),
                );
            }
            if self.is_frozen() {
                self.log.lock().unwrap().push(Op::Rejected);
                return Ok(Begun::Halted);
            }
        }
        Ok(Begun::Run(n))
    }

    /// End the counted operation `n`, which did `op`.
    fn end(&self, n: u64, op: Op) {
        self.log.lock().unwrap().push(op);
        if self.plan.lock().unwrap().crash_after == Some(n) {
            self.crash();
        }
    }
}

/// The fault-injecting file system. Cheap to share: every clone of the
/// [`Arc`] is the same device.
#[derive(Debug)]
pub struct FaultFs {
    shared: Arc<Shared>,
}

impl FaultFs {
    /// An empty device with `plan` and a power line of its own.
    pub fn new(plan: FaultPlan) -> (Arc<FaultFs>, Arc<Shared>) {
        Self::with_power(plan, Arc::default())
    }

    /// An empty device with `plan` on the power line `power`: a crash
    /// scheduled on any device sharing it halts this one too.
    pub fn with_power(plan: FaultPlan, power: Arc<AtomicBool>) -> (Arc<FaultFs>, Arc<Shared>) {
        let shared = Arc::new(Shared {
            plan: Mutex::new(plan),
            frozen: power,
            ..Shared::default()
        });
        (
            Arc::new(FaultFs {
                shared: shared.clone(),
            }),
            shared,
        )
    }

    fn from_tree(tree: Tree) -> (Arc<FaultFs>, Arc<Shared>) {
        let shared = Arc::new(Shared {
            tree: Mutex::new(tree),
            ..Shared::default()
        });
        (
            Arc::new(FaultFs {
                shared: shared.clone(),
            }),
            shared,
        )
    }

    /// The device's shared state.
    pub fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        let (parent, name) = self.shared.tree.lock().unwrap().parent(path)?;
        if self.exists(path) {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        {
            let mut tree = self.shared.tree.lock().unwrap();
            let ino = tree.add(Node::dir());
            tree.change(parent, Change::Insert(name, ino));
        }
        self.shared.end(n, Op::Mkdir { path: show(path) });
        Ok(())
    }
}

fn show(path: &Path) -> String {
    path.display().to_string()
}

impl FaultFs {
    /// Take the entry `path` out of its directory.
    fn remove(&self, path: &Path) -> io::Result<()> {
        let (parent, name) = self.shared.tree.lock().unwrap().parent(path)?;
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        self.shared
            .tree
            .lock()
            .unwrap()
            .change(parent, Change::Remove(name));
        self.shared.end(n, Op::Remove { path: show(path) });
        Ok(())
    }

    /// Read the file `path`'s bytes, as the process sees them.
    fn bytes<T>(&self, path: &Path, read: impl FnOnce(&[u8]) -> io::Result<T>) -> io::Result<T> {
        if self
            .shared
            .failing_reads
            .lock()
            .unwrap()
            .iter()
            .any(|p| path.starts_with(p))
        {
            return Err(io::Error::from_raw_os_error(EIO));
        }
        let tree = self.shared.tree.lock().unwrap();
        let ino = tree.lookup(path).ok_or_else(not_found)?;
        let Node::File { volatile, .. } = &tree.nodes[ino] else {
            return Err(io::Error::from(io::ErrorKind::IsADirectory));
        };
        read(volatile)
    }
}

impl ImageFs for FaultFs {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let mut at = std::path::PathBuf::from("/");
        for name in names(path)? {
            at.push(name);
            let found = {
                let tree = self.shared.tree.lock().unwrap();
                tree.lookup(&at)
                    .map(|ino| matches!(tree.nodes[ino], Node::Dir { .. }))
            };
            match found {
                Some(true) => {}
                Some(false) => return Err(io::Error::from(io::ErrorKind::AlreadyExists)),
                None => self.mkdir(&at)?,
            }
        }
        Ok(())
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.mkdir(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        if !self.is_dir(path) {
            return Err(not_found());
        }
        self.remove(path)
    }

    fn write_synced(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        let (parent, name) = self.shared.tree.lock().unwrap().parent(path)?;
        if self.is_dir(path) {
            return Err(io::Error::from(io::ErrorKind::IsADirectory));
        }
        // The creation.
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        // `File::create` truncates a file already there in place: its
        // durable bytes stay until the sync, and a crash before it can
        // leave them, nothing, or a torn prefix of the new bytes. A new
        // file is a new entry, durable once its directory is synced.
        let ino = {
            let mut tree = self.shared.tree.lock().unwrap();
            match tree.lookup(path) {
                Some(ino) => {
                    if let Node::File { volatile, .. } = &mut tree.nodes[ino] {
                        volatile.clear();
                    }
                    ino
                }
                None => {
                    let ino = tree.add(Node::File {
                        volatile: Vec::new(),
                        durable: Vec::new(),
                    });
                    tree.change(parent, Change::Insert(name, ino));
                    ino
                }
            }
        };
        self.shared.end(n, Op::Create { path: show(path) });
        // The write.
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        if let Node::File { volatile, .. } = &mut self.shared.tree.lock().unwrap().nodes[ino] {
            *volatile = bytes.to_vec();
        }
        self.shared.end(
            n,
            Op::Write {
                path: show(path),
                len: bytes.len(),
            },
        );
        // The file's sync.
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        let lie = self.shared.plan.lock().unwrap().lie_on_sync_at == Some(n);
        if !lie
            && let Node::File { volatile, durable } =
                &mut self.shared.tree.lock().unwrap().nodes[ino]
        {
            *durable = volatile.clone();
        }
        self.shared.end(n, Op::Sync { path: show(path) });
        Ok(())
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        let ino = self
            .shared
            .tree
            .lock()
            .unwrap()
            .lookup(path)
            .ok_or_else(not_found)?;
        if self
            .shared
            .unreadable
            .lock()
            .unwrap()
            .iter()
            .any(|p| p == path)
        {
            return Err(io::Error::from(io::ErrorKind::PermissionDenied));
        }
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        let lie = self.shared.plan.lock().unwrap().lie_on_dir_sync_at == Some(n);
        if !lie
            && let Node::Dir {
                durable,
                log,
                volatile,
            } = &mut self.shared.tree.lock().unwrap().nodes[ino]
        {
            *durable = volatile.clone();
            log.clear();
        }
        self.shared.end(n, Op::DirSync { path: show(path) });
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        let (parent, from_name) = self.shared.tree.lock().unwrap().parent(from)?;
        let (to_parent, to_name) = self.shared.tree.lock().unwrap().parent(to)?;
        if parent != to_parent {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the checkpoint fault kit renames only within one directory",
            ));
        }
        if !self.exists(from) {
            return Err(not_found());
        }
        let occupied = {
            let tree = self.shared.tree.lock().unwrap();
            tree.lookup(to)
                .is_some_and(|target| match &tree.nodes[target] {
                    Node::Dir { volatile, .. } => !volatile.is_empty(),
                    Node::File { .. } => false,
                })
        };
        if occupied {
            return Err(io::Error::new(
                io::ErrorKind::DirectoryNotEmpty,
                "renamed onto a directory that is not empty",
            ));
        }
        let Begun::Run(n) = self.shared.begin()? else {
            return Ok(());
        };
        self.shared
            .tree
            .lock()
            .unwrap()
            .change(parent, Change::Rename(from_name, to_name));
        self.shared.end(
            n,
            Op::Rename {
                from: show(from),
                to: show(to),
            },
        );
        Ok(())
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<Entry>> {
        let tree = self.shared.tree.lock().unwrap();
        let ino = tree.lookup(path).ok_or_else(not_found)?;
        let Node::Dir { volatile, .. } = &tree.nodes[ino] else {
            return Err(io::Error::from(io::ErrorKind::NotADirectory));
        };
        Ok(volatile
            .iter()
            .map(|(name, child)| Entry {
                name: name.clone(),
                is_dir: matches!(tree.nodes[*child], Node::Dir { .. }),
            })
            .collect())
    }

    fn read_bounded(&self, path: &Path, bound: u64) -> io::Result<Vec<u8>> {
        self.bytes(path, |bytes| {
            let take = usize::try_from(bound.saturating_add(1)).unwrap_or(usize::MAX);
            Ok(bytes[..bytes.len().min(take)].to_vec())
        })
    }

    fn file_len(&self, path: &Path) -> io::Result<u64> {
        self.bytes(path, |bytes| Ok(bytes.len() as u64))
    }

    fn read_range(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.bytes(path, |bytes| {
            usize::try_from(offset)
                .ok()
                .and_then(|from| bytes.get(from..from.checked_add(len)?))
                .map(<[u8]>::to_vec)
                .ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
        })
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        if self.shared.halted() {
            return Ok(());
        }
        if !self.exists(path) {
            return Err(not_found());
        }
        if self.is_dir(path) {
            return Err(io::Error::from(io::ErrorKind::IsADirectory));
        }
        self.remove(path)
    }

    fn exists(&self, path: &Path) -> bool {
        self.shared.tree.lock().unwrap().lookup(path).is_some()
    }

    fn is_dir(&self, path: &Path) -> bool {
        let tree = self.shared.tree.lock().unwrap();
        tree.lookup(path)
            .is_some_and(|ino| matches!(tree.nodes[ino], Node::Dir { .. }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn p(s: &str) -> PathBuf {
        PathBuf::from(s)
    }

    /// A created file's entry survives only once its directory is synced,
    /// and its bytes only once the file is.
    #[test]
    fn an_entry_needs_its_directory_synced_and_bytes_their_file() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        fs.create_dir_all(&p("/a")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.write_synced(&p("/a/f"), b"bytes").unwrap();
        let (after, _) = kit.crash_image(Tail::All);
        assert_eq!(after.read_bounded(&p("/a/f"), 64).unwrap(), b"bytes");
        let (after, _) = kit.crash_image(Tail::None);
        assert!(after.is_dir(&p("/a")));
        assert!(!after.exists(&p("/a/f")), "no directory sync covered it");

        let (fs, kit) = FaultFs::new(FaultPlan::default());
        fs.create_dir_all(&p("/a")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.write_synced(&p("/a/f"), b"bytes").unwrap();
        fs.sync_dir(&p("/a")).unwrap();
        let (after, _) = kit.crash_image(Tail::None);
        assert_eq!(after.read_bounded(&p("/a/f"), 64).unwrap(), b"bytes");
    }

    /// One device holds one operation and then another (#378 review):
    /// each hold is its own ordinal's, so the second is held and observed
    /// after the first was released.
    #[test]
    fn a_device_holds_one_operation_after_another() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        for (ordinal, dir) in [(1, "/a"), (2, "/b")] {
            kit.set_plan(FaultPlan {
                park_before: Some(ordinal),
                ..FaultPlan::default()
            });
            let writer = fs.clone();
            let made = std::thread::spawn(move || writer.create_dir(&p(dir)));
            assert_eq!(kit.wait_parked(Duration::from_secs(10)), Some(ordinal));
            assert!(!fs.exists(&p(dir)), "held before it takes effect");
            kit.release(ordinal);
            made.join().unwrap().unwrap();
            assert!(fs.is_dir(&p(dir)));
        }
        // A release before the operation reaches its hold lets it pass.
        kit.set_plan(FaultPlan {
            park_before: Some(3),
            ..FaultPlan::default()
        });
        kit.release(3);
        fs.create_dir(&p("/c")).unwrap();
        assert_eq!(kit.wait_parked(Duration::from_millis(10)), None);
    }

    /// One write is held at its creation and then at its write: the
    /// test arms the second hold before it lets the first go.
    #[test]
    fn one_write_is_held_at_each_of_its_steps() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        let created = kit.ops() + 1;
        kit.set_plan(FaultPlan {
            park_before: Some(created),
            ..FaultPlan::default()
        });
        let writer = fs.clone();
        let wrote = std::thread::spawn(move || writer.write_synced(&p("/f"), b"bytes"));
        assert_eq!(kit.wait_parked(Duration::from_secs(10)), Some(created));
        kit.set_plan(FaultPlan {
            park_before: Some(created + 1),
            ..FaultPlan::default()
        });
        kit.release(created);
        assert_eq!(kit.wait_parked(Duration::from_secs(10)), Some(created + 1));
        assert!(
            matches!(kit.log().last(), Some(Op::Create { .. })),
            "created, and held before its write: {:?}",
            kit.log()
        );
        kit.release(created + 1);
        wrote.join().unwrap().unwrap();
        assert_eq!(fs.read_bounded(&p("/f"), 64).unwrap(), b"bytes");
    }

    /// An unsynced rename is undone by a crash that keeps nothing, and a
    /// directory's changes survive as a prefix, in order.
    #[test]
    fn a_rename_survives_only_once_its_directory_is_synced() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        fs.create_dir(&p("/pending")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.rename(&p("/pending"), &p("/image")).unwrap();
        assert!(fs.is_dir(&p("/image")) && !fs.exists(&p("/pending")));
        let (after, _) = kit.crash_image(Tail::None);
        assert!(after.is_dir(&p("/pending")) && !after.exists(&p("/image")));
        let mut both = [false, false];
        for seed in 0..64 {
            let (after, _) = kit.crash_image(Tail::Seeded(seed));
            let renamed = after.is_dir(&p("/image"));
            assert_ne!(renamed, after.is_dir(&p("/pending")), "seed {seed}");
            both[usize::from(renamed)] = true;
        }
        assert_eq!(both, [true, true], "seeds reach both outcomes");
    }

    /// A crash halts the device: later operations report success and
    /// change nothing, and the ordinal counts each of a write's three
    /// steps.
    #[test]
    fn a_crash_halts_the_device_between_a_writes_steps() {
        let (fs, kit) = FaultFs::new(FaultPlan {
            crash_after: Some(2),
            ..FaultPlan::default()
        });
        fs.write_synced(&p("/f"), b"bytes").unwrap();
        assert!(kit.is_frozen());
        assert_eq!(
            kit.ops(),
            2,
            "the creation and the write ran; the sync did not"
        );
        fs.sync_dir(&p("/")).unwrap();
        let (after, _) = kit.crash_image(Tail::None);
        assert!(!after.exists(&p("/f")));
        let (after, _) = kit.crash_image(Tail::All);
        assert_eq!(after.read_bounded(&p("/f"), 64).unwrap(), b"bytes");
    }

    /// The lying syncs make nothing durable.
    #[test]
    fn a_lying_sync_makes_nothing_durable() {
        let (fs, kit) = FaultFs::new(FaultPlan {
            lie_on_sync_at: Some(3),
            ..FaultPlan::default()
        });
        fs.write_synced(&p("/f"), b"bytes").unwrap();
        fs.sync_dir(&p("/")).unwrap();
        let (after, _) = kit.crash_image(Tail::None);
        assert_eq!(after.read_bounded(&p("/f"), 64).unwrap(), b"");

        let (fs, kit) = FaultFs::new(FaultPlan {
            lie_on_dir_sync_at: Some(4),
            ..FaultPlan::default()
        });
        fs.write_synced(&p("/f"), b"bytes").unwrap();
        fs.sync_dir(&p("/")).unwrap();
        let (after, _) = kit.crash_image(Tail::None);
        assert!(!after.exists(&p("/f")));
    }

    /// A failed operation has no effect and reports EIO.
    #[test]
    fn a_failed_operation_has_no_effect() {
        let (fs, _) = FaultFs::new(FaultPlan {
            fail_at: Some(1),
            ..FaultPlan::default()
        });
        assert_eq!(
            fs.create_dir(&p("/d")).unwrap_err().raw_os_error(),
            Some(EIO)
        );
        assert!(!fs.exists(&p("/d")));
        fs.create_dir(&p("/d")).unwrap();
        assert!(fs.is_dir(&p("/d")));
    }
}

#[cfg(test)]
mod store_tests {
    use super::*;
    use coord_checkpoint::store::LocalCheckpointStore;
    use std::path::PathBuf;

    /// Opening an image store whose root is several directories deep
    /// syncs each created directory's entry into its parent, so a crash
    /// right after the open keeps the whole path (task-j05 step 4: the
    /// open synced only the root's parent before).
    #[test]
    fn an_opened_root_survives_a_crash_however_deep() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        let root = PathBuf::from("/var/node/state/checkpoints");
        LocalCheckpointStore::open_on(&root, fs).unwrap();
        let (after, _) = kit.crash_image(Tail::None);
        assert!(after.is_dir(&root));
    }

    /// An ancestor this process may only search ends the open's walk
    /// rather than failing it (#366 review), and what is below it is still
    /// synced.
    #[test]
    fn an_unreadable_ancestor_ends_the_walk_and_not_the_open() {
        let (fs, kit) = FaultFs::new(FaultPlan::default());
        fs.create_dir(&PathBuf::from("/srv")).unwrap();
        fs.sync_dir(&PathBuf::from("/")).unwrap();
        kit.unreadable(&PathBuf::from("/srv"));
        let root = PathBuf::from("/srv/node/checkpoints");
        LocalCheckpointStore::open_on(&root, fs.clone()).expect("opens");
        LocalCheckpointStore::open_on(&root, fs).expect("opens again");
        let synced: Vec<String> = kit
            .log()
            .into_iter()
            .filter_map(|op| match op {
                Op::DirSync { path } => Some(path),
                _ => None,
            })
            .collect();
        assert!(synced.iter().any(|p| p == "/srv/node"), "{synced:?}");
    }
}
