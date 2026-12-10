//! The redb adapter for the portable engine contract.

use std::ops::Bound;
use std::sync::Arc;

use coord_core::effect::CollectionId;
use coord_store_api::engine::{
    CommitFailure, Direction, EngineError, ErrorClass, LocalEngine, OrderedRead, Row, RowPage,
    ScanRequest, SnapshotSource, WriteTxn,
};
use coord_store_api::registry::Collection;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

/// Table definition of a registered collection.
pub fn table_definition(c: Collection) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
    TableDefinition::new(c.name())
}

fn collection(id: CollectionId) -> Result<Collection, EngineError> {
    Collection::from_id(id)
        .ok_or_else(|| EngineError::new(ErrorClass::Unsupported, "unregistered collection"))
}

fn classify(e: &redb::StorageError) -> ErrorClass {
    match e {
        redb::StorageError::Corrupted(_) => ErrorClass::Corrupt,
        redb::StorageError::ValueTooLarge(_) => ErrorClass::Limit,
        redb::StorageError::Io(io) if io.kind() == std::io::ErrorKind::StorageFull => {
            ErrorClass::NoSpace
        }
        redb::StorageError::Io(_) | redb::StorageError::PreviousIo => ErrorClass::Io,
        redb::StorageError::DatabaseClosed | redb::StorageError::LockPoisoned(_) => {
            ErrorClass::Corrupt
        }
        _ => ErrorClass::Io,
    }
}

fn storage_error(e: redb::StorageError) -> EngineError {
    EngineError::new(classify(&e), redact(&e))
}

fn table_error(e: redb::TableError) -> EngineError {
    match e {
        redb::TableError::Storage(s) => storage_error(s),
        redb::TableError::TableDoesNotExist(_) => {
            EngineError::new(ErrorClass::Corrupt, "registered table missing")
        }
        other => EngineError::new(ErrorClass::Corrupt, redact(&other)),
    }
}

/// Diagnostics never carry key or value bytes; redb messages are type-level.
fn redact(e: &dyn std::fmt::Display) -> String {
    let s = e.to_string();
    if s.len() > 120 {
        s[..120].to_owned()
    } else {
        s
    }
}

/// One raw row from a redb range iterator.
type RawItem<'a> = Result<
    (
        redb::AccessGuard<'a, &'static [u8]>,
        redb::AccessGuard<'a, &'static [u8]>,
    ),
    redb::StorageError,
>;

fn scan<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    request: &ScanRequest,
) -> Result<RowPage, EngineError> {
    let mut lower: Bound<&[u8]> = match &request.lower {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(b) => Bound::Included(b.as_slice()),
        Bound::Excluded(b) => Bound::Excluded(b.as_slice()),
    };
    let mut upper: Bound<&[u8]> = match &request.upper {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(b) => Bound::Included(b.as_slice()),
        Bound::Excluded(b) => Bound::Excluded(b.as_slice()),
    };
    // The cursor narrows the range itself: starting every page at the
    // interval's edge and skipping to the cursor walks the rows before it
    // again, which makes a whole scan quadratic in its rows.
    if let Some(cursor) = request.resume_after.as_deref() {
        let (near, far) = match request.direction {
            Direction::Forward => (&mut lower, upper),
            Direction::Reverse => (&mut upper, lower),
        };
        let inside = match *near {
            Bound::Unbounded => true,
            Bound::Included(b) | Bound::Excluded(b) => match request.direction {
                Direction::Forward => cursor >= b,
                Direction::Reverse => cursor <= b,
            },
        };
        if inside {
            *near = Bound::Excluded(cursor);
        }
        let past_far = match far {
            Bound::Unbounded => false,
            Bound::Included(b) | Bound::Excluded(b) => match request.direction {
                Direction::Forward => cursor >= b,
                Direction::Reverse => cursor <= b,
            },
        };
        if past_far {
            return Ok(RowPage {
                rows: Vec::new(),
                exhausted: true,
            });
        }
    }
    let iter = table
        .range::<&[u8]>((lower, upper))
        .map_err(storage_error)?;
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    let mut process = |item: RawItem<'_>| -> Result<Option<RowPage>, EngineError> {
        let (k, v) = item.map_err(storage_error)?;
        let (key, value) = (k.value(), v.value());
        if !request.past_cursor(key) {
            return Ok(None);
        }
        if rows.len() as u32 >= request.max_rows.get() {
            return Ok(Some(RowPage {
                rows: std::mem::take(&mut rows),
                exhausted: false,
            }));
        }
        let cost = key.len() + value.len();
        if bytes + cost > request.max_bytes.get() as usize {
            if rows.is_empty() {
                return Err(EngineError::new(
                    ErrorClass::Limit,
                    "next row exceeds page byte budget",
                ));
            }
            return Ok(Some(RowPage {
                rows: std::mem::take(&mut rows),
                exhausted: false,
            }));
        }
        bytes += cost;
        rows.push(Row {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        Ok(None)
    };
    match request.direction {
        Direction::Forward => {
            for item in iter {
                if let Some(page) = process(item)? {
                    return Ok(page);
                }
            }
        }
        Direction::Reverse => {
            for item in iter.rev() {
                if let Some(page) = process(item)? {
                    return Ok(page);
                }
            }
        }
    }
    Ok(RowPage {
        rows,
        exhausted: true,
    })
}

/// Where the database bytes live.
enum Source {
    /// A verified file under a generation directory.
    File {
        path: std::path::PathBuf,
        cache_bytes: usize,
    },
    /// A caller-supplied storage backend (fault harnesses, in-memory tests).
    Backend,
}

/// In-memory persistent snapshot of all collections for `COORD_POC=mem`.
#[derive(Clone)]
struct MemSnapshot {
    tables: [imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>; Collection::ALL.len()],
}

impl Default for MemSnapshot {
    fn default() -> Self {
        Self {
            tables: std::array::from_fn(|_| imbl::OrdMap::new()),
        }
    }
}

/// Shared pointer to the latest committed in-memory snapshot.
#[derive(Default)]
struct MemShared {
    current: std::sync::RwLock<Option<Arc<MemSnapshot>>>,
}

fn collection_slot(id: CollectionId) -> Result<usize, EngineError> {
    let collection = collection(id)?;
    Ok(Collection::ALL
        .iter()
        .position(|known| *known == collection)
        .expect("a registered collection is in the registry"))
}

fn mem_bound(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(k) => Bound::Included(k.as_slice()),
        Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn empty_interval(lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
    match (lower, upper) {
        (Bound::Included(l), Bound::Included(u)) => l > u,
        (Bound::Included(l) | Bound::Excluded(l), Bound::Excluded(u))
        | (Bound::Excluded(l), Bound::Included(u)) => l >= u,
        _ => false,
    }
}

fn mem_scan(
    table: &imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>,
    request: &ScanRequest,
) -> Result<RowPage, EngineError> {
    let mut lower = mem_bound(&request.lower);
    let mut upper = mem_bound(&request.upper);
    if let Some(cursor) = request.resume_after.as_deref() {
        let (near, far) = match request.direction {
            Direction::Forward => (&mut lower, upper),
            Direction::Reverse => (&mut upper, lower),
        };
        let inside = match *near {
            Bound::Unbounded => true,
            Bound::Included(b) | Bound::Excluded(b) => match request.direction {
                Direction::Forward => cursor >= b,
                Direction::Reverse => cursor <= b,
            },
        };
        if inside {
            *near = Bound::Excluded(cursor);
        }
        let past_far = match far {
            Bound::Unbounded => false,
            Bound::Included(b) | Bound::Excluded(b) => match request.direction {
                Direction::Forward => cursor >= b,
                Direction::Reverse => cursor <= b,
            },
        };
        if past_far {
            return Ok(RowPage {
                rows: Vec::new(),
                exhausted: true,
            });
        }
    }
    if empty_interval(lower, upper) {
        return Ok(RowPage {
            rows: Vec::new(),
            exhausted: true,
        });
    }
    let range = table.range::<_, [u8]>((lower, upper));
    let iter: Box<dyn Iterator<Item = (&Arc<[u8]>, &Arc<[u8]>)>> = match request.direction {
        Direction::Forward => Box::new(range),
        Direction::Reverse => Box::new(range.rev()),
    };
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    for (k, v) in iter {
        let key: &[u8] = k;
        let value: &[u8] = v;
        if !request.past_cursor(key) {
            continue;
        }
        if rows.len() as u32 >= request.max_rows.get() {
            return Ok(RowPage {
                rows,
                exhausted: false,
            });
        }
        let cost = key.len() + value.len();
        if bytes + cost > request.max_bytes.get() as usize {
            if rows.is_empty() {
                return Err(EngineError::new(
                    ErrorClass::Limit,
                    "next row exceeds page byte budget",
                ));
            }
            return Ok(RowPage {
                rows,
                exhausted: false,
            });
        }
        bytes += cost;
        rows.push(Row {
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }
    Ok(RowPage {
        rows,
        exhausted: true,
    })
}

/// The engine: one redb database (or its in-memory projection when
/// `COORD_POC=mem` is enabled).
pub struct RedbEngine {
    db: Option<Arc<redb::Database>>,
    mem: Arc<MemShared>,
    source: Source,
    writer_open: bool,
    /// Set when a reopen failed: the file could not be verified again, so
    /// nothing is served or accepted until a later reopen succeeds. The
    /// placeholder database installed during reopen is never exposed.
    quarantined: bool,
    /// Commit in one phase, the torn commit detected by redb's checksums
    /// (task-d48): set once a journal is underneath. Two-phase otherwise.
    one_phase: bool,
}

impl RedbEngine {
    /// Wrap an opened database (the lifecycle module verifies it first).
    pub(crate) fn from_database(
        db: redb::Database,
        path: std::path::PathBuf,
        cache_bytes: usize,
    ) -> Self {
        RedbEngine {
            db: Some(Arc::new(db)),
            mem: Arc::new(MemShared::default()),
            source: Source::File { path, cache_bytes },
            writer_open: false,
            quarantined: false,
            one_phase: false,
        }
    }

    /// Whether a failed reopen left the engine unavailable.
    pub fn is_quarantined(&self) -> bool {
        self.quarantined
    }

    /// Whether commits are one-phase (task-d48): the journal is
    /// underneath, see [`LocalEngine::commit_under_journal`].
    pub fn commits_in_one_phase(&self) -> bool {
        self.one_phase
    }

    /// Populate the in-memory projection from `self.db` and release the redb
    /// database handle immediately.
    pub(crate) fn activate_mem_projection(&mut self) {
        if self.mem.current.read().unwrap().is_some() {
            self.db = None;
            return;
        }
        if let Some(db) = self.db.take() {
            if let Ok(read_txn) = db.begin_read() {
                let mut snap = MemSnapshot::default();
                for (slot, c) in Collection::ALL.iter().enumerate() {
                    if let Ok(table) = read_txn.open_table(table_definition(*c)) {
                        if let Ok(iter) = table.iter() {
                            for entry in iter.flatten() {
                                snap.tables[slot].insert(
                                    Arc::from(entry.0.value()),
                                    Arc::from(entry.1.value()),
                                );
                            }
                        }
                    }
                }
                drop(read_txn);
                *self.mem.current.write().unwrap() = Some(Arc::new(snap));
            }
            drop(db);
        }
    }

    fn quarantine_error() -> EngineError {
        EngineError::new(
            ErrorClass::Corrupt,
            "engine quarantined after a failed reopen",
        )
    }

    /// Open a database over a caller-supplied storage backend. This bypasses
    /// the generation lifecycle (no manifest, lock or identity checks) and
    /// exists for fault harnesses and in-memory tests; production roots go
    /// through [`crate::Generation`]. An empty backend is refused: opening
    /// never initializes.
    pub fn from_backend(
        backend: impl redb::StorageBackend,
        cache_bytes: usize,
    ) -> Result<Self, EngineError> {
        let len = backend
            .len()
            .map_err(|e| EngineError::new(ErrorClass::Io, redact(&e)))?;
        if len == 0 {
            return Err(EngineError::new(
                ErrorClass::Corrupt,
                "empty backend; opening never initializes",
            ));
        }
        let db = redb::Database::builder()
            .set_cache_size(cache_bytes)
            .create_with_backend(backend)
            .map_err(|e| EngineError::new(ErrorClass::Corrupt, redact(&e)))?;
        Ok(RedbEngine {
            db: Some(Arc::new(db)),
            mem: Arc::new(MemShared::default()),
            source: Source::Backend,
            writer_open: false,
            quarantined: false,
            one_phase: false,
        })
    }

    /// Initialize a brand-new database over a backend and create every
    /// registered table. Test-composition counterpart of `Generation::create`.
    pub fn create_on_backend(
        backend: impl redb::StorageBackend,
        cache_bytes: usize,
    ) -> Result<Self, EngineError> {
        let len = backend
            .len()
            .map_err(|e| EngineError::new(ErrorClass::Io, redact(&e)))?;
        if len != 0 {
            return Err(EngineError::new(
                ErrorClass::Corrupt,
                "backend not empty; create never reinitializes",
            ));
        }
        let db = redb::Database::builder()
            .set_cache_size(cache_bytes)
            .create_with_backend(backend)
            .map_err(|e| EngineError::new(ErrorClass::Corrupt, redact(&e)))?;
        {
            let mut txn = db
                .begin_write()
                .map_err(|e| EngineError::new(ErrorClass::Io, redact(&e)))?;
            txn.set_durability(redb::Durability::Immediate)
                .map_err(|e| EngineError::new(ErrorClass::Unsupported, redact(&e)))?;
            txn.set_two_phase_commit(true);
            for c in Collection::ALL {
                txn.open_table(table_definition(c)).map_err(table_error)?;
            }
            txn.commit()
                .map_err(|e| EngineError::new(ErrorClass::Io, redact(&e)))?;
        }
        Ok(RedbEngine {
            db: Some(Arc::new(db)),
            mem: Arc::new(MemShared::default()),
            source: Source::Backend,
            writer_open: false,
            quarantined: false,
            one_phase: false,
        })
    }

    /// Verify every table's checksums. Used by the lifecycle after an open
    /// that redb reports as not cleanly shut down; failure is quarantine.
    pub fn verify_integrity(&mut self) -> Result<(), EngineError> {
        if self.writer_open {
            return Err(EngineError::new(ErrorClass::Busy, "handles outstanding"));
        }
        if self.mem.current.read().unwrap().is_some() {
            return Ok(());
        }
        let db = self
            .db
            .as_mut()
            .ok_or_else(|| EngineError::new(ErrorClass::Corrupt, "database handle missing"))?;
        if Arc::strong_count(db) > 1 {
            return Err(EngineError::new(ErrorClass::Busy, "handles outstanding"));
        }
        let db = Arc::get_mut(db).expect("sole owner");
        check_integrity(db)
    }

    /// Process-model crash: drop every handle to the database file and
    /// reopen the same, already verified file. Fails closed while readers or
    /// a writer are outstanding, because a live handle would keep the file
    /// open. Backend-sourced engines cannot reopen this way (the harness
    /// rebuilds them from its durable image). Real disk-level faults are
    /// task-09.
    pub fn reopen(&mut self) -> Result<(), EngineError> {
        if self.writer_open {
            return Err(EngineError::new(ErrorClass::Busy, "writer outstanding"));
        }
        if let Some(db) = &self.db {
            if Arc::strong_count(db) > 1 {
                return Err(EngineError::new(ErrorClass::Busy, "readers outstanding"));
            }
        }
        let Source::File { path, cache_bytes } = &self.source else {
            return Err(EngineError::new(
                ErrorClass::Unsupported,
                "backend-sourced engine cannot reopen",
            ));
        };
        let (path, cache_bytes) = (path.clone(), *cache_bytes);
        *self.mem.current.write().unwrap() = None;
        let closed = self.db.replace(Arc::new(placeholder_database()?));
        drop(closed);
        // Until the file is open again the engine is quarantined: a failed
        // open must not leave the in-memory placeholder serving reads or
        // accepting "durable" commits that vanish with the process.
        self.quarantined = true;
        let cache_bytes = if crate::lifecycle::mem_engine_enabled() {
            1024 * 1024
        } else {
            cache_bytes
        };
        let mut db = redb::Database::builder()
            .set_cache_size(cache_bytes)
            .open(&path)
            .map_err(|e| EngineError::new(ErrorClass::Corrupt, redact(&e)))?;
        // Corruption outside the meta pages does not stop `open`; every
        // generation reopen verifies the tables before serving anything.
        check_integrity(&mut db)?;
        self.db = Some(Arc::new(db));
        self.quarantined = false;
        Ok(())
    }

    /// Path of the database file, when file-sourced.
    pub fn path(&self) -> Option<&std::path::Path> {
        match &self.source {
            Source::File { path, .. } => Some(path),
            Source::Backend => None,
        }
    }
}

/// Verify every table's checksums; a repair or an inconsistency is
/// corruption (nothing is repaired into a different state silently).
pub(crate) fn check_integrity(db: &mut redb::Database) -> Result<(), EngineError> {
    match db.check_integrity() {
        Ok(true) => Ok(()),
        Ok(false) => Err(EngineError::new(
            ErrorClass::Corrupt,
            "integrity check repaired or found inconsistencies",
        )),
        Err(e) => Err(EngineError::new(ErrorClass::Corrupt, redact(&e))),
    }
}

/// An in-memory database used only as a swap placeholder during reopen.
fn placeholder_database() -> Result<redb::Database, EngineError> {
    redb::Database::builder()
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .map_err(|e| EngineError::new(ErrorClass::Io, redact(&e)))
}

/// Reader handle.
#[derive(Clone)]
pub struct RedbReader {
    db: Option<Arc<redb::Database>>,
    mem: Arc<MemShared>,
    quarantined: bool,
}

/// A table of a read transaction, opened.
type ReadTable = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;

/// Pinned redb read transaction view.
struct RedbInnerView {
    txn: redb::ReadTransaction,
    tables: [std::cell::OnceCell<ReadTable>; Collection::ALL.len()],
}

impl RedbInnerView {
    fn new(txn: redb::ReadTransaction) -> Self {
        RedbInnerView {
            txn,
            tables: std::array::from_fn(|_| std::cell::OnceCell::new()),
        }
    }

    /// `c`'s table, opened once. A failed open is not kept: the next
    /// read tries again and fails the same way.
    fn table(&self, c: CollectionId) -> Result<&ReadTable, EngineError> {
        let collection = collection(c)?;
        let slot = Collection::ALL
            .iter()
            .position(|known| *known == collection)
            .expect("a registered collection is in the registry");
        if let Some(table) = self.tables[slot].get() {
            return Ok(table);
        }
        let table = self
            .txn
            .open_table(table_definition(collection))
            .map_err(table_error)?;
        Ok(self.tables[slot].get_or_init(|| table))
    }
}

enum ViewInner {
    Redb(RedbInnerView),
    Mem(Arc<MemSnapshot>),
}

/// A pinned cross-table snapshot (either redb or in-memory `imbl`).
pub struct RedbView(ViewInner);

impl OrderedRead for RedbView {
    fn get(&self, c: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        match &self.0 {
            ViewInner::Redb(inner) => Ok(inner
                .table(c)?
                .get(key)
                .map_err(storage_error)?
                .map(|g| g.value().to_vec())),
            ViewInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                Ok(snap.tables[slot].get(key).map(|v| v.to_vec()))
            }
        }
    }

    fn scan_page(&self, c: CollectionId, request: &ScanRequest) -> Result<RowPage, EngineError> {
        match &self.0 {
            ViewInner::Redb(inner) => scan(inner.table(c)?, request),
            ViewInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                mem_scan(&snap.tables[slot], request)
            }
        }
    }
}

impl SnapshotSource for RedbReader {
    type View = RedbView;

    fn snapshot(&self) -> Result<RedbView, EngineError> {
        if self.quarantined {
            return Err(RedbEngine::quarantine_error());
        }
        if let Some(snap) = self.mem.current.read().unwrap().as_ref().cloned() {
            return Ok(RedbView(ViewInner::Mem(snap)));
        }
        let db = self
            .db
            .as_ref()
            .ok_or_else(RedbEngine::quarantine_error)?;
        let txn = db.begin_read().map_err(|e| match e {
            redb::TransactionError::Storage(s) => storage_error(s),
            other => EngineError::new(ErrorClass::Busy, redact(&other)),
        })?;
        Ok(RedbView(ViewInner::Redb(RedbInnerView::new(txn))))
    }
}

enum WriteInner {
    Redb(redb::WriteTransaction),
    Mem(MemSnapshot),
}

/// The unique write transaction.
pub struct RedbWrite<'a> {
    engine: &'a mut RedbEngine,
    inner: Option<WriteInner>,
}

impl RedbWrite<'_> {
    fn inner(&self) -> &WriteInner {
        self.inner.as_ref().expect("transaction open")
    }

    fn inner_mut(&mut self) -> &mut WriteInner {
        self.inner.as_mut().expect("transaction open")
    }
}

impl OrderedRead for RedbWrite<'_> {
    fn get(&self, c: CollectionId, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        match self.inner() {
            WriteInner::Redb(txn) => {
                let table = txn
                    .open_table(table_definition(collection(c)?))
                    .map_err(table_error)?;
                Ok(table
                    .get(key)
                    .map_err(storage_error)?
                    .map(|g| g.value().to_vec()))
            }
            WriteInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                Ok(snap.tables[slot].get(key).map(|v| v.to_vec()))
            }
        }
    }

    fn scan_page(&self, c: CollectionId, request: &ScanRequest) -> Result<RowPage, EngineError> {
        match self.inner() {
            WriteInner::Redb(txn) => {
                let table = txn
                    .open_table(table_definition(collection(c)?))
                    .map_err(table_error)?;
                scan(&table, request)
            }
            WriteInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                mem_scan(&snap.tables[slot], request)
            }
        }
    }
}

impl WriteTxn for RedbWrite<'_> {
    fn put(&mut self, c: CollectionId, key: &[u8], value: &[u8]) -> Result<(), EngineError> {
        match self.inner_mut() {
            WriteInner::Redb(txn) => {
                let mut table = txn
                    .open_table(table_definition(collection(c)?))
                    .map_err(table_error)?;
                table.insert(key, value).map_err(storage_error)?;
                Ok(())
            }
            WriteInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                snap.tables[slot].insert(Arc::from(key), Arc::from(value));
                Ok(())
            }
        }
    }

    fn delete(&mut self, c: CollectionId, key: &[u8]) -> Result<(), EngineError> {
        match self.inner_mut() {
            WriteInner::Redb(txn) => {
                let mut table = txn
                    .open_table(table_definition(collection(c)?))
                    .map_err(table_error)?;
                table.remove(key).map_err(storage_error)?;
                Ok(())
            }
            WriteInner::Mem(snap) => {
                let slot = collection_slot(c)?;
                snap.tables[slot].remove(key);
                Ok(())
            }
        }
    }

    /// Each collection's table is opened once for the batch, where a
    /// put or a delete opens it every call: 5 to 6.5% of the
    /// materializer's thread at the bar's mix, about eleven rows a
    /// command (task-d86). The rows go in the order given, so a key
    /// written twice keeps its last value as it would one call at a time.
    fn apply_updates<'u>(
        &mut self,
        updates: impl IntoIterator<Item = &'u coord_core::effect::StoreUpdate>,
    ) -> Result<(), EngineError> {
        match self.inner_mut() {
            WriteInner::Redb(txn) => {
                let mut tables: [Option<redb::Table<'_, &'static [u8], &'static [u8]>>;
                    Collection::ALL.len()] = std::array::from_fn(|_| None);
                for update in updates {
                    let collection = collection(update.collection)?;
                    let slot = Collection::ALL
                        .iter()
                        .position(|known| *known == collection)
                        .expect("a registered collection is in the registry");
                    let table = match &mut tables[slot] {
                        Some(table) => table,
                        empty => empty.insert(
                            txn.open_table(table_definition(collection))
                                .map_err(table_error)?,
                        ),
                    };
                    match &update.value {
                        Some(value) => {
                            table
                                .insert(update.key.as_slice(), value.as_slice())
                                .map_err(storage_error)?;
                        }
                        None => {
                            table.remove(update.key.as_slice()).map_err(storage_error)?;
                        }
                    }
                }
                Ok(())
            }
            WriteInner::Mem(snap) => {
                for update in updates {
                    let slot = collection_slot(update.collection)?;
                    match &update.value {
                        Some(value) => {
                            snap.tables[slot].insert(
                                Arc::from(update.key.as_slice()),
                                Arc::from(value.as_slice()),
                            );
                        }
                        None => {
                            snap.tables[slot].remove(update.key.as_slice());
                        }
                    }
                }
                Ok(())
            }
        }
    }

    fn abort(mut self) -> Result<(), EngineError> {
        match self.inner.take().expect("transaction open") {
            WriteInner::Redb(txn) => txn.abort().map_err(storage_error),
            WriteInner::Mem(_) => Ok(()),
        }
    }

    fn commit_durable(mut self) -> Result<(), CommitFailure> {
        match self.inner.take().expect("transaction open") {
            WriteInner::Redb(txn) => commit(txn),
            WriteInner::Mem(snap) => {
                *self.engine.mem.current.write().unwrap() = Some(Arc::new(snap));
                Ok(())
            }
        }
    }

    /// One `Durability::None` commit (task-j06): visible at once, made
    /// durable by the next Immediate commit, rolled back by a crash
    /// before one. redb never leaves part of a commit: the header names
    /// the last durable commit until a durable one replaces it.
    fn commit_working(mut self) -> Result<(), CommitFailure> {
        match self.inner.take().expect("transaction open") {
            WriteInner::Redb(mut txn) => {
                if let Err(e) = txn.set_durability(redb::Durability::None) {
                    // Nothing was written: the transaction is dropped unapplied.
                    return Err(CommitFailure::DefinitelyNotCommitted(EngineError::new(
                        ErrorClass::Unsupported,
                        redact(&e),
                    )));
                }
                commit(txn)
            }
            WriteInner::Mem(snap) => {
                *self.engine.mem.current.write().unwrap() = Some(Arc::new(snap));
                Ok(())
            }
        }
    }
}

/// Commit `txn`, sorting a failure into what is known of its outcome.
fn commit(txn: redb::WriteTransaction) -> Result<(), CommitFailure> {
    match txn.commit() {
        Ok(()) => Ok(()),
        // A poisoned transaction never reached the commit path.
        Err(redb::CommitError::TransactionPoisoned) => Err(CommitFailure::DefinitelyNotCommitted(
            EngineError::new(ErrorClass::Io, "transaction poisoned before commit"),
        )),
        // Anything during commit/sync is indeterminate: redb may have
        // written the commit record before reporting the failure.
        Err(redb::CommitError::Storage(s)) => Err(CommitFailure::Indeterminate(storage_error(s))),
        Err(other) => Err(CommitFailure::Indeterminate(EngineError::new(
            ErrorClass::Io,
            redact(&other),
        ))),
    }
}

impl Drop for RedbWrite<'_> {
    fn drop(&mut self) {
        // Dropping an uncommitted redb transaction aborts it.
        self.inner.take();
        self.engine.writer_open = false;
    }
}

impl LocalEngine for RedbEngine {
    type Reader = RedbReader;
    type Write<'a> = RedbWrite<'a>;

    fn reader(&self) -> RedbReader {
        RedbReader {
            db: self.db.clone(),
            mem: self.mem.clone(),
            quarantined: self.quarantined,
        }
    }

    fn begin_write(&mut self) -> Result<RedbWrite<'_>, EngineError> {
        if self.quarantined {
            return Err(RedbEngine::quarantine_error());
        }
        if self.writer_open {
            return Err(EngineError::new(ErrorClass::Busy, "writer already open"));
        }
        let mem_snap = self.mem.current.read().unwrap().as_ref().cloned();
        if let Some(snap) = mem_snap {
            self.writer_open = true;
            return Ok(RedbWrite {
                engine: self,
                inner: Some(WriteInner::Mem((*snap).clone())),
            });
        }
        let db = self
            .db
            .as_ref()
            .ok_or_else(RedbEngine::quarantine_error)?;
        let mut txn = db.begin_write().map_err(|e| match e {
            redb::TransactionError::Storage(s) => storage_error(s),
            other => EngineError::new(ErrorClass::Busy, redact(&other)),
        })?;
        // Strict profile: Immediate durability, every commit synced; quick
        // repair stays off (Section 17.3.4). Two-phase commit, unless a
        // journal is underneath (task-d48): then one phase, one sync, and
        // a commit a crash tore fails redb's checksums at the next open
        // and rolls back to the one before it, which the journal replay
        // carries forward again.
        txn.set_durability(redb::Durability::Immediate)
            .map_err(|e| EngineError::new(ErrorClass::Unsupported, redact(&e)))?;
        txn.set_two_phase_commit(!self.one_phase);
        txn.set_quick_repair(false);
        self.writer_open = true;
        Ok(RedbWrite {
            engine: self,
            inner: Some(WriteInner::Redb(txn)),
        })
    }

    fn commit_under_journal(&mut self) {
        self.one_phase = true;
        if crate::lifecycle::mem_engine_enabled() {
            self.activate_mem_projection();
        }
    }

    const WORKING_STATE: bool = true;

    /// An empty Immediate commit: redb persists every `Durability::None`
    /// commit before it with it (task-j06).
    fn sync_working(&mut self) -> Result<(), CommitFailure> {
        let txn = self
            .begin_write()
            .map_err(CommitFailure::DefinitelyNotCommitted)?;
        txn.commit_durable()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use coord_core::effect::StoreUpdate;

    use super::*;

    #[test]
    fn mem_engine_preserves_scan_write_abort_and_drops_redb() {
        let backend = redb::backends::InMemoryBackend::new();
        let mut engine = RedbEngine::create_on_backend(backend, 1024 * 1024).unwrap();
        let kv = Collection::KvCurrentV1.id();
        {
            let mut tx = engine.begin_write().unwrap();
            tx.put(kv, b"k1", b"v1").unwrap();
            tx.put(kv, b"k3", b"v3").unwrap();
            tx.commit_durable().unwrap();
        }
        engine.activate_mem_projection();
        assert!(engine.db.is_none());
        engine.verify_integrity().unwrap();

        let reader = engine.reader();
        let snap1 = reader.snapshot().unwrap();
        assert_eq!(snap1.get(kv, b"k1").unwrap(), Some(b"v1".to_vec()));

        // Write and abort leaves snapshot untouched.
        {
            let mut tx = engine.begin_write().unwrap();
            tx.put(kv, b"k2", b"v2").unwrap();
            tx.abort().unwrap();
        }
        assert_eq!(reader.snapshot().unwrap().get(kv, b"k2").unwrap(), None);

        // Apply batch updates (put + delete) and commit.
        {
            let mut tx = engine.begin_write().unwrap();
            let updates = vec![
                StoreUpdate {
                    collection: kv,
                    key: b"k2".to_vec(),
                    value: Some(b"v2".to_vec()),
                },
                StoreUpdate {
                    collection: kv,
                    key: b"k1".to_vec(),
                    value: None,
                },
                StoreUpdate {
                    collection: kv,
                    key: b"k4".to_vec(),
                    value: Some(b"val4_long".to_vec()),
                },
            ];
            tx.apply_updates(&updates).unwrap();
            assert_eq!(tx.get(kv, b"k2").unwrap(), Some(b"v2".to_vec()));
            assert_eq!(tx.get(kv, b"k1").unwrap(), None);
            tx.commit_durable().unwrap();
        }

        // Old snapshot retains pre-commit view; new snapshot sees committed state.
        assert_eq!(snap1.get(kv, b"k1").unwrap(), Some(b"v1".to_vec()));
        let snap2 = reader.snapshot().unwrap();
        assert_eq!(snap2.get(kv, b"k1").unwrap(), None);

        // Paging contract: forward, reverse, resume_after, empty interval, Limit error.
        let p1 = snap2
            .scan_page(
                kv,
                &ScanRequest {
                    lower: Bound::Included(b"k0".to_vec()),
                    upper: Bound::Unbounded,
                    direction: Direction::Forward,
                    resume_after: None,
                    max_rows: NonZeroU32::new(1).unwrap(),
                    max_bytes: NonZeroU32::new(1024).unwrap(),
                },
            )
            .unwrap();
        assert_eq!(p1.rows.len(), 1);
        assert_eq!(p1.rows[0].key, b"k2");
        assert!(!p1.exhausted);

        let rev = snap2
            .scan_page(
                kv,
                &ScanRequest {
                    lower: Bound::Unbounded,
                    upper: Bound::Included(b"k4".to_vec()),
                    direction: Direction::Reverse,
                    resume_after: Some(b"k4".to_vec()),
                    max_rows: NonZeroU32::new(10).unwrap(),
                    max_bytes: NonZeroU32::new(1024).unwrap(),
                },
            )
            .unwrap();
        let rev_keys: Vec<_> = rev.rows.iter().map(|r| r.key.as_slice()).collect();
        assert_eq!(rev_keys, vec![b"k3", b"k2"]);
        assert!(rev.exhausted);

        let empty = snap2
            .scan_page(
                kv,
                &ScanRequest {
                    lower: Bound::Included(b"z".to_vec()),
                    upper: Bound::Included(b"a".to_vec()),
                    direction: Direction::Forward,
                    resume_after: None,
                    max_rows: NonZeroU32::new(10).unwrap(),
                    max_bytes: NonZeroU32::new(1024).unwrap(),
                },
            )
            .unwrap();
        assert!(empty.rows.is_empty() && empty.exhausted);

        let too_big = snap2.scan_page(
            kv,
            &ScanRequest {
                lower: Bound::Included(b"k4".to_vec()),
                upper: Bound::Unbounded,
                direction: Direction::Forward,
                resume_after: None,
                max_rows: NonZeroU32::new(10).unwrap(),
                max_bytes: NonZeroU32::new(2).unwrap(),
            },
        );
        assert_eq!(too_big.unwrap_err().class, ErrorClass::Limit);
    }
}
