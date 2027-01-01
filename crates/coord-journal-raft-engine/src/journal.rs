//! `RaftEngineJournal`: the `JournalEngine` implementation over the pinned
//! engine (design Sections 17.3.1-17.3.3, 17.15, 17.16.3-17.16.4).
//!
//! Mapping: one engine region per `StorageStreamId`, one entry per
//! `JournalRecordV1` at index `LocalJournalSeq`, region `0` for journal
//! metadata. Every group is validated against the accepted durable head
//! (mapping durable, origin, index, predecessor chain, digest) before a
//! `LogBatch` is built, so every rejection at that stage is definite. The
//! batch is written with `sync = true`; the engine's return value is a byte
//! count that the receipt records as evidence while the completions come
//! from the caller-owned group.
//!
//! Fail-stop: at the pinned revision a synchronization failure inside a
//! nonempty write panics (`expect("pipe::sync()")`). The adapter neither
//! catches that panic nor retries: it propagates to the supervisor, the
//! journal mutex is poisoned, and every later call reports a fail-stop
//! error. An ordinary error returned after submission is treated the same
//! way (the shared engine state is uncertain). Recovery is a fresh open,
//! which derives the actual valid records and heads from the log files:
//! every retained entry of every stream is decoded and verified against
//! the stream's origin, its index, the predecessor chain and its digest
//! before the journal is assembled, so a well-framed record that breaks the
//! chain anywhere in the retained suffix refuses the open rather than
//! letting the head be vouched for and extended.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use coord_journal_api::engine::{JournalEngine, ReadBudget, RecordPage};
use coord_journal_api::failure::{JournalError, JournalErrorClass, JournalFailure};
use coord_journal_api::frontier::CheckpointPointerV1;
use coord_journal_api::group::{GroupReceipt, GroupWrite};
use coord_journal_api::head::WrittenBytes;
use coord_journal_api::record::{
    GENESIS_PREDECESSOR, JournalRecordV1, RecordBody, RecordExpectation, RecordOrigin,
};
use coord_journal_api::stream::{
    StorageStreamId, StreamAllocator, StreamHighWater, StreamMappingV1,
};
use coord_types::identity::Digest32;
use coord_types::ids::{ClusterId, LocalJournalSeq, ReplicaId};
use raft_engine::env::{DefaultFileSystem, FileSystem};
use raft_engine::{Command, Config, Engine, LogBatch, ReadableSize, RecoveryMode};

use crate::codec::{RecordCodec, RecordExt};
use crate::guard::{TailGuard, tail_refusal};
use crate::metadata::{
    HIGH_WATER_KEY, IDENTITY_KEY, JOURNAL_FORMAT_V1, JournalIdentityV1, METADATA_REGION,
    MetadataValueV1, POINTER_KEY, STREAM_KEY_PREFIX, decode_value, encode_value, stream_key,
    stream_key_end,
};

/// Identity a journal directory is created for and must match on open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalIdentity {
    /// Cluster/restore identity.
    pub cluster: ClusterId,
    /// Replica.
    pub replica: ReplicaId,
}

/// Engine recovery mode. `TolerateAnyCorruption` is never offered: a
/// permissive mode cannot silently discard acknowledged state (Section
/// 17.16.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryPolicy {
    /// Any corruption stops recovery.
    AbsoluteConsistency,
    /// Only a torn tail is tolerated: the remains of the one write in
    /// flight at a crash, in the last file of its queue, are truncated.
    /// The engine alone would truncate at the first broken batch of the
    /// last file, whatever followed it; [`TailGuard`](crate::guard::TailGuard)
    /// refuses every truncation that is not of a torn write, so damage
    /// anywhere else stops recovery with [`OpenError::Corrupt`] and leaves
    /// the files as they were.
    TolerateTailCorruption,
}

/// Engine tuning recorded by the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalOptions {
    /// Target size of one log file.
    pub target_file_size_bytes: u64,
    /// Total size of the append files above which a purge
    /// ([`RaftEngineJournal::maintain`]) rewrites what is still live in
    /// the oldest and deletes them. Its suggestions to compact streams are
    /// never acted on.
    pub purge_threshold_bytes: u64,
    /// Zeroes kept written past an append file's data, so a group's sync
    /// changes no block's state ([`TailGuard`](crate::guard::TailGuard)'s
    /// writer). Zero writes none.
    pub zero_ahead_bytes: usize,
    /// Recovery mode.
    pub recovery: RecoveryPolicy,
    /// How many recent receipts to keep for diagnostics.
    pub recent_receipts: usize,
}

impl Default for JournalOptions {
    fn default() -> Self {
        JournalOptions {
            target_file_size_bytes: 64 * 1024 * 1024,
            purge_threshold_bytes: 1024 * 1024 * 1024,
            zero_ahead_bytes: 128 * 1024,
            recovery: RecoveryPolicy::TolerateTailCorruption,
            recent_receipts: 64,
        }
    }
}

/// Why a journal could not be created or opened. Every variant is a hard
/// stop; none invites creation or reinitialization.
#[derive(Debug)]
pub enum OpenError {
    /// The directory is held by another opener.
    Busy,
    /// Creation on a directory that already has contents.
    AlreadyInitialized,
    /// Open on a directory that does not exist or carries no identity row.
    NotInitialized,
    /// Identity row field differs from the expectation.
    IdentityMismatch(&'static str),
    /// Directory format not supported by this build.
    UnsupportedFormat(u16),
    /// Options the engine refuses.
    InvalidOptions(String),
    /// Metadata or entries are inconsistent with the contract.
    Corrupt(String),
    /// The engine failed to open or write.
    Engine(String),
    /// I/O failure.
    Io(std::io::Error),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Busy => f.write_str("journal directory is locked by another opener"),
            OpenError::AlreadyInitialized => f.write_str("journal directory already has contents"),
            OpenError::NotInitialized => f.write_str("journal directory not initialized"),
            OpenError::IdentityMismatch(field) => {
                write!(f, "journal {field} does not match expected identity")
            }
            OpenError::UnsupportedFormat(v) => write!(f, "unsupported journal format {v}"),
            OpenError::InvalidOptions(e) => write!(f, "invalid journal options: {e}"),
            OpenError::Corrupt(e) => write!(f, "journal corrupt or inconsistent: {e}"),
            OpenError::Engine(e) => write!(f, "engine: {e}"),
            OpenError::Io(e) => write!(f, "io: {e}"),
        }
    }
}

impl std::error::Error for OpenError {}

impl From<std::io::Error> for OpenError {
    fn from(e: std::io::Error) -> Self {
        OpenError::Io(e)
    }
}

/// Measured write activity (Section 17.3.3: measure actual bytes, records
/// and syncs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteStats {
    /// Groups written successfully.
    pub groups: u64,
    /// Records written successfully.
    pub records: u64,
    /// Bytes the engine reported for successful groups.
    pub bytes: u64,
    /// Synced writes issued (groups, mapping updates and compactions).
    pub syncs: u64,
    /// Synced compactions issued.
    pub compactions: u64,
    /// Log files the engine's purge deleted ([`RaftEngineJournal::maintain`]).
    pub purged_files: u64,
}

/// Recovered or maintained state of one stream.
#[derive(Clone, Copy, Debug)]
struct StreamState {
    /// Origin of the stream's records (`None` before the first record).
    origin: Option<RecordOrigin>,
    /// First retained sequence (`ZERO` when nothing was retired and
    /// nothing written).
    first: LocalJournalSeq,
    /// Durable head.
    durable: LocalJournalSeq,
    /// Digest of the record at the head.
    last_digest: Digest32,
    /// Sequence of the latest durable checkpoint publication.
    pointer: Option<LocalJournalSeq>,
}

impl StreamState {
    const EMPTY: StreamState = StreamState {
        origin: None,
        first: LocalJournalSeq::ZERO,
        durable: LocalJournalSeq::ZERO,
        last_digest: GENESIS_PREDECESSOR,
        pointer: None,
    };
}

struct Inner<F: FileSystem> {
    engine: Engine<TailGuard<F>>,
    /// The engine's file system, kept to mark a purge (task-d141).
    guard: Arc<TailGuard<F>>,
    identity: JournalIdentityV1,
    high_water: StreamHighWater,
    mappings: BTreeMap<StorageStreamId, StreamMappingV1>,
    streams: BTreeMap<StorageStreamId, StreamState>,
    stats: WriteStats,
    receipts: VecDeque<GroupReceipt>,
    recent_limit: usize,
    fail_stop: Option<String>,
}

/// The raft-engine journal of one shard set.
pub struct RaftEngineJournal<F: FileSystem = DefaultFileSystem> {
    inner: Mutex<Inner<F>>,
    dir: PathBuf,
    /// The file system under the guard, for the directory sync after a
    /// purge (task-d141).
    file_system: Arc<F>,
}

fn redact(e: &dyn fmt::Display) -> String {
    let s = e.to_string();
    if s.len() > 200 {
        s[..200].to_owned()
    } else {
        s
    }
}

fn definite(diagnostic: impl Into<String>) -> JournalFailure {
    JournalFailure::rejected_before_append(diagnostic)
}

fn fail_stop_error(reason: &str) -> JournalError {
    JournalError::new(
        JournalErrorClass::Corrupt,
        format!("journal fail-stop: {reason}"),
    )
}

fn classify_engine(e: &raft_engine::Error) -> JournalError {
    let class = match e {
        raft_engine::Error::Corruption(_)
        | raft_engine::Error::Codec(_)
        | raft_engine::Error::Protobuf(_)
        | raft_engine::Error::EntryCompacted
        | raft_engine::Error::EntryNotFound => JournalErrorClass::Corrupt,
        raft_engine::Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull => {
            JournalErrorClass::NoSpace
        }
        raft_engine::Error::Io(_) | raft_engine::Error::Other(_) => JournalErrorClass::Io,
        raft_engine::Error::TryAgain(_) | raft_engine::Error::Full => JournalErrorClass::Busy,
        raft_engine::Error::InvalidArgument(_) => JournalErrorClass::Unsupported,
    };
    JournalError::new(class, redact(e))
}

fn engine_open_error(e: raft_engine::Error) -> OpenError {
    match e {
        raft_engine::Error::InvalidArgument(m) => OpenError::InvalidOptions(m),
        raft_engine::Error::Corruption(m) => OpenError::Corrupt(m),
        raft_engine::Error::Io(io) => match tail_refusal(&io) {
            Some(refused) => OpenError::Corrupt(refused.to_string()),
            None => OpenError::Io(io),
        },
        raft_engine::Error::Other(o) if o.to_string().contains("lock") => OpenError::Busy,
        other => OpenError::Engine(redact(&other)),
    }
}

/// Suffixes of the files the pinned engine writes under its directory. A
/// directory carrying none of them was never opened by the engine, so it
/// cannot hold an identity row.
const ENGINE_FILE_SUFFIXES: [&str; 2] = [".raftlog", ".rewrite"];

/// Whether `dir` holds at least one engine log file. Only names are
/// inspected: the engine validates the contents when it opens.
fn has_engine_files(dir: &Path) -> Result<bool, OpenError> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if ENGINE_FILE_SUFFIXES.iter().any(|s| name.ends_with(s)) && entry.file_type()?.is_file() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn config(dir: &Path, options: &JournalOptions) -> Result<Config, OpenError> {
    // The engine takes its directory as a string; a lossy conversion would
    // hand it a path other than the one that was checked and recorded.
    let Some(dir) = dir.to_str() else {
        return Err(OpenError::InvalidOptions(
            "journal directory path is not valid UTF-8".to_owned(),
        ));
    };
    Ok(Config {
        dir: dir.to_owned(),
        recovery_mode: match options.recovery {
            RecoveryPolicy::AbsoluteConsistency => RecoveryMode::AbsoluteConsistency,
            RecoveryPolicy::TolerateTailCorruption => RecoveryMode::TolerateTailCorruption,
        },
        target_file_size: ReadableSize(options.target_file_size_bytes),
        purge_threshold: ReadableSize(options.purge_threshold_bytes),
        // Files are never recycled: a fresh file never carries stale
        // records from an earlier use.
        enable_log_recycle: false,
        prefill_for_recycle: false,
        ..Config::default()
    })
}

/// Entries fetched per step of the open-time walk over a stream.
const OPEN_VERIFY_ENTRIES: u64 = 256;

/// Bytes fetched per step of the open-time walk; the engine still returns
/// at least one entry, so a single maximal record makes progress.
const OPEN_VERIFY_BYTES: usize = 8 * 1024 * 1024;

/// Verify every retained entry of `region` against the stream's origin, its
/// index, the predecessor chain and its re-derived digest, and return the
/// head's sequence and digest. The engine's checksums catch physical damage
/// at open but not a well-framed record that breaks the chain; without this
/// walk such a record below the head would go unseen, `durable_head` would
/// vouch for the head, and appends would extend a broken chain. The first
/// retained entry's predecessor is taken from the entry itself unless it is
/// the genesis position, because the record it names has been retired.
///
/// `origin.incarnation` is the generation the stream's mapping serves now,
/// and it bounds the records from above rather than naming each one's
/// generation: an authorized replacement carries a stream forward
/// (task-58), so its prefix keeps the generation that wrote it and the
/// records after the adoption carry the new one -- and a node that stops
/// before the new generation appends anything comes back to a stream
/// written entirely under the old one. The generation still never
/// decreases along the stream and never exceeds the mapping's.
fn verify_retained<F: FileSystem>(
    engine: &Engine<TailGuard<F>>,
    region: u64,
    origin: RecordOrigin,
    first: u64,
    last: u64,
) -> Result<(LocalJournalSeq, Digest32), OpenError> {
    let corrupt = |what: String| OpenError::Corrupt(format!("stream {region} {what}"));
    let mut expect: Option<RecordExpectation> = None;
    let mut head: Option<(LocalJournalSeq, Digest32)> = None;
    let mut begin = first;
    let mut records: Vec<JournalRecordV1> = Vec::new();
    while begin <= last {
        let end = last.min(begin.saturating_add(OPEN_VERIFY_ENTRIES - 1)) + 1;
        records.clear();
        engine
            .fetch_entries_to_with::<RecordExt, RecordCodec>(
                region,
                begin,
                end,
                Some(OPEN_VERIFY_BYTES),
                &mut records,
            )
            .map_err(|e| corrupt(format!("retained entries: {}", redact(&e))))?;
        if records.is_empty() {
            return Err(corrupt(format!("entry {begin} missing")));
        }
        for record in &records {
            let mut current = match expect {
                Some(e) => e,
                None => RecordExpectation {
                    origin: RecordOrigin {
                        incarnation: record.origin().incarnation.min(origin.incarnation),
                        ..origin
                    },
                    seq: LocalJournalSeq::new(begin)
                        .map_err(|_| corrupt("first index".to_owned()))?,
                    predecessor: if begin == 1 {
                        GENESIS_PREDECESSOR
                    } else {
                        record.predecessor()
                    },
                },
            };
            let written_at = record.origin().incarnation;
            if written_at >= current.origin.incarnation && written_at <= origin.incarnation {
                current.origin.incarnation = written_at;
            }
            record
                .verify(&current)
                .map_err(|e| corrupt(format!("retained record: {e}")))?;
            expect = Some(
                current
                    .after(record)
                    .map_err(|_| corrupt("sequence".to_owned()))?,
            );
            head = Some((record.seq(), record.digest()));
        }
        begin = begin.saturating_add(records.len() as u64);
    }
    match head {
        Some((seq, digest)) if seq.get() == last => Ok((seq, digest)),
        _ => Err(corrupt("head index disagrees with its record".to_owned())),
    }
}

fn put_value(
    batch: &mut LogBatch,
    region: u64,
    key: &[u8],
    value: &MetadataValueV1,
) -> Result<(), JournalFailure> {
    let bytes = encode_value(value).map_err(|e| definite(format!("metadata encode: {e}")))?;
    batch
        .put(region, key.to_vec(), bytes)
        .map_err(|e| definite(format!("metadata put: {}", redact(&e))))
}

/// A directory sync: what makes an entry created in a directory survive
/// a power loss (#210 review).
///
/// raft-engine's `FileSystem` has no directory operation of its own, and
/// the pinned engine syncs a log directory only when it rotates to a new
/// file (`pipe.rs`'s `rotate_imp`). The first log file, created when the
/// engine opens an empty directory, never gets one, and neither does a
/// directory `create_dir_all` made. So the adapter syncs them itself,
/// through this trait, before [`RaftEngineJournal::create_with_file_system`]
/// acknowledges the creation. A fault-injecting file system implements it
/// to see the sync; the default is the real `fsync` of the directory.
pub trait DirSync {
    /// Make the entries of `dir` durable.
    fn sync_dir(&self, dir: &Path) -> std::io::Result<()> {
        std::fs::File::open(dir)?.sync_all()
    }
}

impl DirSync for DefaultFileSystem {}

/// `dir` and the directories above it, the last of a relative path's
/// being the current directory, `.`: the empty path `Path::ancestors`
/// ends with exists nowhere, so a relative path whose first component
/// was created found no directory that existed before it, and its sync
/// stopped at `dir` (#210 review).
fn ancestors(dir: &Path) -> impl Iterator<Item = &Path> {
    dir.ancestors().map(|d| {
        if d.as_os_str().is_empty() {
            Path::new(".")
        } else {
            d
        }
    })
}

/// The nearest of `dir` and the directories above it that exists.
fn existing_ancestor(dir: &Path) -> Option<PathBuf> {
    ancestors(dir).find(|d| d.exists()).map(Path::to_path_buf)
}

/// Sync `dir`, then each directory above it up to and including
/// `existed`, the nearest one that existed before `create_dir_all`: each
/// holds an entry made by this creation.
fn sync_created_dirs(
    file_system: &impl DirSync,
    dir: &Path,
    existed: Option<&Path>,
) -> std::io::Result<()> {
    for d in ancestors(dir) {
        file_system.sync_dir(d)?;
        if existed.is_none_or(|e| e == d) {
            break;
        }
    }
    Ok(())
}

impl RaftEngineJournal<DefaultFileSystem> {
    /// Create a journal in an empty (or absent) directory.
    pub fn create(
        dir: &Path,
        identity: JournalIdentity,
        options: &JournalOptions,
    ) -> Result<Self, OpenError> {
        Self::create_with_file_system(dir, identity, options, Arc::new(DefaultFileSystem))
    }

    /// Open an existing journal whose identity must match.
    pub fn open_existing(
        dir: &Path,
        identity: JournalIdentity,
        options: &JournalOptions,
    ) -> Result<Self, OpenError> {
        Self::open_existing_with_file_system(dir, identity, options, Arc::new(DefaultFileSystem))
    }
}

impl<F: FileSystem + DirSync> RaftEngineJournal<F> {
    /// [`RaftEngineJournal::create`] over a caller-provided file system
    /// (fault adapters in qualification, task-j05).
    ///
    /// The journal's directory, the first log file and every directory
    /// this call created are durable entries before it returns: the
    /// engine creates its first file with no directory sync (#210 review).
    pub fn create_with_file_system(
        dir: &Path,
        identity: JournalIdentity,
        options: &JournalOptions,
        file_system: Arc<F>,
    ) -> Result<Self, OpenError> {
        let cfg = config(dir, options)?;
        if dir.exists() && std::fs::read_dir(dir)?.next().is_some() {
            return Err(OpenError::AlreadyInitialized);
        }
        let existed = existing_ancestor(dir);
        std::fs::create_dir_all(dir)?;
        let guard =
            Arc::new(TailGuard::new(file_system.clone()).zeroing_ahead(options.zero_ahead_bytes));
        let engine =
            Engine::open_with_file_system(cfg, guard.clone()).map_err(engine_open_error)?;
        sync_created_dirs(&*file_system, dir, existed.as_deref())?;
        if !engine.is_empty() {
            return Err(OpenError::Corrupt(
                "fresh directory holds entries".to_owned(),
            ));
        }
        let row = JournalIdentityV1 {
            format: JOURNAL_FORMAT_V1,
            cluster: identity.cluster,
            replica: identity.replica,
        };
        let mut batch = LogBatch::default();
        put_value(
            &mut batch,
            METADATA_REGION,
            IDENTITY_KEY,
            &MetadataValueV1::Identity(row),
        )
        .map_err(|e| OpenError::Corrupt(e.to_string()))?;
        put_value(
            &mut batch,
            METADATA_REGION,
            HIGH_WATER_KEY,
            &MetadataValueV1::HighWater(0),
        )
        .map_err(|e| OpenError::Corrupt(e.to_string()))?;
        engine
            .write(&mut batch, true)
            .map_err(|e| OpenError::Engine(redact(&e)))?;
        Ok(Self::assemble(
            engine,
            guard,
            row,
            StreamHighWater::NONE,
            BTreeMap::new(),
            BTreeMap::new(),
            options,
            dir,
            file_system,
        ))
    }
}

impl<F: FileSystem + DirSync> RaftEngineJournal<F> {
    /// [`RaftEngineJournal::open_existing`] over a caller-provided file
    /// system.
    pub fn open_existing_with_file_system(
        dir: &Path,
        identity: JournalIdentity,
        options: &JournalOptions,
        file_system: Arc<F>,
    ) -> Result<Self, OpenError> {
        let cfg = config(dir, options)?;
        if !dir.is_dir() {
            return Err(OpenError::NotInitialized);
        }
        // The engine's open creates its lock and first log file when the
        // directory has none, which would leave an uninitialized directory
        // looking like a used one and refuse a later create. Refuse first.
        if !has_engine_files(dir)? {
            return Err(OpenError::NotInitialized);
        }
        let guard =
            Arc::new(TailGuard::new(file_system.clone()).zeroing_ahead(options.zero_ahead_bytes));
        let engine =
            Engine::open_with_file_system(cfg, guard.clone()).map_err(engine_open_error)?;
        // The engine's open can write the last file's header with no sync:
        // where that header did not read, recovery truncates the file to
        // nothing and the writer writes a new one (`pipe_builder.rs`,
        // `LogFileWriter::open`). Unsynced, a crash after the next group
        // could keep that group's sectors and lose the header's, which the
        // guard refuses as damage ("the file header is zeros, but data
        // follows it"): two power losses and no damage, and a voter that
        // stays down (#211 review). Synced here, every header a group
        // follows is durable before the group is written, as `create` and
        // a rotation already make it.
        engine.sync().map_err(|e| OpenError::Engine(redact(&e)))?;
        let row = match engine.get(METADATA_REGION, IDENTITY_KEY) {
            None => return Err(OpenError::NotInitialized),
            Some(bytes) => match decode_value(&bytes) {
                Ok(MetadataValueV1::Identity(row)) => row,
                _ => return Err(OpenError::Corrupt("identity row".to_owned())),
            },
        };
        if row.format != JOURNAL_FORMAT_V1 {
            return Err(OpenError::UnsupportedFormat(row.format));
        }
        if row.cluster != identity.cluster {
            return Err(OpenError::IdentityMismatch("cluster"));
        }
        if row.replica != identity.replica {
            return Err(OpenError::IdentityMismatch("replica"));
        }
        let high_water = match engine.get(METADATA_REGION, HIGH_WATER_KEY) {
            Some(bytes) => match decode_value(&bytes) {
                Ok(MetadataValueV1::HighWater(v)) => StreamHighWater::from_durable(v),
                _ => return Err(OpenError::Corrupt("high-water row".to_owned())),
            },
            None => return Err(OpenError::Corrupt("high-water row missing".to_owned())),
        };
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        engine
            .scan_raw_messages(
                METADATA_REGION,
                Some(STREAM_KEY_PREFIX),
                Some(&stream_key_end()),
                false,
                |k, v| {
                    rows.push((k.to_vec(), v.to_vec()));
                    true
                },
            )
            .map_err(|e| OpenError::Engine(redact(&e)))?;
        let mut mappings = BTreeMap::new();
        for (key, value) in rows {
            let mapping = match decode_value(&value) {
                Ok(MetadataValueV1::Mapping(m)) => m,
                _ => return Err(OpenError::Corrupt("stream mapping row".to_owned())),
            };
            if key != stream_key(mapping.stream) {
                return Err(OpenError::Corrupt("stream mapping key".to_owned()));
            }
            if mapping.key.cluster != row.cluster {
                return Err(OpenError::Corrupt("stream mapping cluster".to_owned()));
            }
            mappings.insert(mapping.stream, mapping);
        }
        // The allocator's own restore rejects duplicates and identifiers
        // above the high-water mark.
        StreamAllocator::restore(high_water, mappings.values().copied())
            .map_err(|e| OpenError::Corrupt(format!("stream mappings: {e}")))?;

        let mut streams = BTreeMap::new();
        for region in engine.raft_groups() {
            if region == METADATA_REGION {
                continue;
            }
            let stream = StorageStreamId::from_durable(region)
                .map_err(|e| OpenError::Corrupt(format!("region {region}: {e}")))?;
            let Some(mapping) = mappings.get(&stream) else {
                return Err(OpenError::Corrupt(format!(
                    "entries for unmapped stream {region}"
                )));
            };
            let (Some(first), Some(last)) = (engine.first_index(region), engine.last_index(region))
            else {
                // Key/value rows without entries: nothing durable in the
                // stream; a pointer without entries is inconsistent.
                if engine.get(region, POINTER_KEY).is_some() {
                    return Err(OpenError::Corrupt(format!(
                        "pointer without entries in stream {region}"
                    )));
                }
                continue;
            };
            let origin = RecordOrigin {
                cluster: row.cluster,
                domain: mapping.key.domain,
                replica: row.replica,
                incarnation: mapping.key.incarnation,
                stream,
            };
            let (durable, last_digest) = verify_retained(&engine, region, origin, first, last)?;
            let pointer = match engine.get(region, POINTER_KEY) {
                None => None,
                Some(bytes) => match decode_value(&bytes) {
                    Ok(MetadataValueV1::Pointer(seq)) if seq >= first && seq <= last => {
                        Some(LocalJournalSeq::new(seq).map_err(|_| {
                            OpenError::Corrupt(format!("stream {region} pointer row"))
                        })?)
                    }
                    _ => {
                        return Err(OpenError::Corrupt(format!("stream {region} pointer row")));
                    }
                },
            };
            streams.insert(
                stream,
                StreamState {
                    origin: Some(origin),
                    first: LocalJournalSeq::new(first)
                        .map_err(|_| OpenError::Corrupt("first index".to_owned()))?,
                    durable,
                    last_digest,
                    pointer,
                },
            );
        }
        // Only once the journal has validated: an open that refuses it
        // leaves every file where it was.
        remove_stale_files(&guard, dir, &*file_system)?;
        Ok(Self::assemble(
            engine,
            guard,
            row,
            high_water,
            mappings,
            streams,
            options,
            dir,
            file_system,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble(
        engine: Engine<TailGuard<F>>,
        guard: Arc<TailGuard<F>>,
        identity: JournalIdentityV1,
        high_water: StreamHighWater,
        mappings: BTreeMap<StorageStreamId, StreamMappingV1>,
        streams: BTreeMap<StorageStreamId, StreamState>,
        options: &JournalOptions,
        dir: &Path,
        file_system: Arc<F>,
    ) -> Self {
        RaftEngineJournal {
            inner: Mutex::new(Inner {
                engine,
                guard,
                identity,
                high_water,
                mappings,
                streams,
                stats: WriteStats::default(),
                receipts: VecDeque::new(),
                recent_limit: options.recent_receipts,
                fail_stop: None,
            }),
            dir: dir.to_path_buf(),
            file_system,
        }
    }

    /// Directory.
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Identity recorded in the directory.
    pub fn identity(&self) -> Result<JournalIdentity, JournalError> {
        let inner = self.lock()?;
        Ok(JournalIdentity {
            cluster: inner.identity.cluster,
            replica: inner.identity.replica,
        })
    }

    /// Whether the journal is fail-stopped (a write panicked or failed
    /// after submission). Only a fresh open recovers.
    pub fn is_fail_stopped(&self) -> bool {
        match self.inner.lock() {
            Ok(inner) => inner.fail_stop.is_some(),
            Err(_) => true,
        }
    }

    /// Measured write activity since open.
    pub fn stats(&self) -> Result<WriteStats, JournalError> {
        Ok(self.lock()?.stats)
    }

    /// The most recent receipts (byte count to barrier/stream/sequence
    /// mapping), oldest first.
    pub fn recent_receipts(&self) -> Result<Vec<GroupReceipt>, JournalError> {
        Ok(self.lock()?.receipts.iter().cloned().collect())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Inner<F>>, JournalError> {
        let inner = self
            .inner
            .lock()
            .map_err(|_| fail_stop_error("a write panicked; shared engine state is uncertain"))?;
        if let Some(reason) = &inner.fail_stop {
            return Err(fail_stop_error(reason));
        }
        Ok(inner)
    }
}

impl<F: FileSystem + DirSync> RaftEngineJournal<F> {
    /// Run the engine's physical purge, make its deletions durable, and
    /// report the streams it suggests compacting.
    ///
    /// The purge deletes the log files whose every entry is retired or
    /// rewritten, after rewriting what is still live in them to the
    /// rewrite queue, each write synced ([`crate::guard::GuardedWriter`]).
    /// It unlinks the files with no directory
    /// sync, so this syncs the journal's directory once it returns
    /// (task-d141): a purge that returned has deleted its files for good.
    /// A crash before that sync can leave any of them in place, and a
    /// reopen over them recovers the same retained records: the engine
    /// skips the files before a gap in the sequence, and the entries of
    /// the ones it reads were retired by compactions it reads after them,
    /// or were rewritten to the same values.
    ///
    /// Suggestions are diagnostics only: logical history is retired solely
    /// through [`JournalEngine::retire_prefix`] under a durable checkpoint
    /// pointer, and the purge deletes nothing a stream still holds.
    ///
    /// A failed purge or directory sync fail-stops the journal, as a
    /// failed write does: what the engine holds is then uncertain, and
    /// only a fresh open recovers it.
    pub fn maintain(&self) -> Result<Vec<StorageStreamId>, JournalError> {
        let mut inner = self.lock()?;
        // For the count only: where either listing fails, the directory is
        // synced all the same (#392 review), so a listing that keeps
        // failing costs a sync a purge, never a deletion left undurable.
        let before = log_files(&self.dir).ok();
        inner.guard.set_purging(true);
        let purge = inner.engine.purge_expired_files();
        inner.guard.set_purging(false);
        let regions = match purge {
            Ok(regions) => regions,
            Err(e) => {
                let err = classify_engine(&e);
                inner.fail_stop = Some(format!("purge failed: {err}"));
                return Err(fail_stop_error(&format!("purge failed: {err}")));
            }
        };
        // A file listed before and gone now was deleted by the purge; a
        // rewrite file it created is not one. Where a listing fails, the
        // directory is synced all the same.
        let purged = before
            .zip(log_files(&self.dir).ok())
            .map(|(before, after)| before.difference(&after).count() as u64);
        if purged != Some(0) {
            if let Err(e) = self.file_system.sync_dir(&self.dir) {
                let reason = format!("directory sync after a purge failed: {}", redact(&e));
                inner.fail_stop = Some(reason.clone());
                return Err(fail_stop_error(&reason));
            }
            inner.stats.purged_files += purged.unwrap_or(0);
        }
        Ok(regions
            .into_iter()
            .filter_map(|r| StorageStreamId::from_durable(r).ok())
            .collect())
    }
}

/// Delete the log files the engine skipped at its open, and sync the
/// directory (task-d141).
///
/// The engine reads, of each queue, the files after the last gap in
/// their sequence (`pipe_builder.rs`), and leaves the ones before it on
/// disk, unread and unopened. Only a purge's deletions that a crash undid
/// in part can leave such a gap here: the files before it held entries
/// the purge had already retired or rewritten, and no purge would delete
/// them again, since the engine no longer knows them.
///
/// Which files those are is the engine's answer, not a second reading of
/// the directory: the open reads every file it keeps and none it skips,
/// so each queue's lowest file the engine read
/// ([`TailGuard::first_read`]) is its first live one. Only a regular file
/// of the queue's name below it goes, and a queue the engine read no file
/// of loses nothing. Anything else, a directory named like a log file
/// included, is left alone (#392 review). It runs once the journal has
/// validated, so an open that refuses the directory deletes nothing.
fn remove_stale_files<F: FileSystem + DirSync>(
    guard: &TailGuard<F>,
    dir: &Path,
    fs: &F,
) -> Result<(), OpenError> {
    let mut stale = Vec::new();
    for suffix in ENGINE_FILE_SUFFIXES {
        let Some(first) = guard.first_read(suffix) else {
            continue;
        };
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(seq) = name.strip_suffix(suffix)
                && seq.len() == 16
                && seq.bytes().all(|b| b.is_ascii_digit())
                && let Ok(seq) = seq.parse::<u64>()
                && seq < first
                && entry.path().is_file()
            {
                stale.push(entry.path());
            }
        }
    }
    if stale.is_empty() {
        return Ok(());
    }
    stale.sort();
    for path in &stale {
        fs.delete(path)?;
    }
    fs.sync_dir(dir)?;
    Ok(())
}

/// The engine's log files in `dir`, by name.
fn log_files(dir: &Path) -> std::io::Result<BTreeSet<std::ffi::OsString>> {
    let mut names = BTreeSet::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if ENGINE_FILE_SUFFIXES
            .iter()
            .any(|s| name.to_string_lossy().ends_with(s))
        {
            names.insert(name);
        }
    }
    Ok(names)
}

impl<F: FileSystem> Inner<F> {
    fn expectation(
        &self,
        stream: StorageStreamId,
        first: &JournalRecordV1,
    ) -> Result<RecordExpectation, JournalFailure> {
        let Some(mapping) = self.mappings.get(&stream) else {
            return Err(definite("stream mapping not durable"));
        };
        if mapping.retired {
            return Err(definite("stream retired"));
        }
        let state = self
            .streams
            .get(&stream)
            .copied()
            .unwrap_or(StreamState::EMPTY);
        match state.origin {
            // The mapping, not the stream's first record, says which
            // generation this stream currently serves. They differ only
            // where an authorized replacement carried the stream forward
            // (task-58), and there the appends that follow legitimately
            // carry the new generation while the prefix keeps the one
            // that wrote it. The mapping only ever moves forward, so
            // this is never a way to write under an older generation.
            Some(origin) => Ok(RecordExpectation {
                origin: RecordOrigin {
                    incarnation: mapping.key.incarnation,
                    ..origin
                },
                seq: state
                    .durable
                    .checked_next()
                    .map_err(|_| definite("stream sequence exhausted"))?,
                predecessor: state.last_digest,
            }),
            None => {
                let origin = *first.origin();
                if origin.stream != stream
                    || origin.cluster != self.identity.cluster
                    || origin.replica != self.identity.replica
                    || origin.domain != mapping.key.domain
                    || origin.incarnation != mapping.key.incarnation
                {
                    return Err(definite("record origin does not match the stream mapping"));
                }
                Ok(RecordExpectation::genesis(origin))
            }
        }
    }

    fn synced_write(&mut self, batch: &mut LogBatch, what: &str) -> Result<usize, JournalFailure> {
        // A synchronization failure inside this call panics at the pinned
        // revision; the panic propagates and poisons the journal mutex.
        match self.engine.write(batch, true) {
            Ok(bytes) => {
                self.stats.syncs += 1;
                Ok(bytes)
            }
            Err(e) => {
                let err = classify_engine(&e);
                self.fail_stop = Some(format!("{what} failed after submission: {err}"));
                Err(JournalFailure::after_submission(err))
            }
        }
    }
}

impl<F: FileSystem + DirSync> JournalEngine for RaftEngineJournal<F> {
    fn append_group(&mut self, group: &GroupWrite) -> Result<GroupReceipt, JournalFailure> {
        let mut inner = self.lock().map_err(JournalFailure::Indeterminate)?;
        if group.is_empty() {
            return Err(definite("empty group"));
        }
        // Validate everything before anything is submitted.
        struct Planned {
            stream: StorageStreamId,
            origin: RecordOrigin,
            last: LocalJournalSeq,
            last_digest: Digest32,
            pointer: Option<LocalJournalSeq>,
        }
        let mut planned: Vec<Planned> = Vec::with_capacity(group.entries().len());
        for entry in group.entries() {
            let records = entry.records();
            let mut expect = inner.expectation(entry.stream(), &records[0])?;
            let mut pointer = None;
            for record in records {
                record
                    .verify(&expect)
                    .map_err(|e| definite(format!("record guard rejected: {e}")))?;
                if matches!(record.body(), RecordBody::PublishLocalCheckpoint(_)) {
                    pointer = Some(record.seq());
                }
                expect = expect
                    .after(record)
                    .map_err(|_| definite("stream sequence exhausted"))?;
            }
            planned.push(Planned {
                stream: entry.stream(),
                origin: expect.origin,
                last: entry.last(),
                last_digest: expect.predecessor,
                pointer,
            });
        }
        let mut batch = LogBatch::default();
        for (entry, plan) in group.entries().iter().zip(&planned) {
            batch
                .add_entries_with::<RecordExt, RecordCodec>(entry.stream().get(), entry.records())
                .map_err(|e| JournalFailure::Definite(classify_engine(&e)))?;
            if let Some(seq) = plan.pointer {
                put_value(
                    &mut batch,
                    entry.stream().get(),
                    POINTER_KEY,
                    &MetadataValueV1::Pointer(seq.get()),
                )?;
            }
        }
        let bytes = inner.synced_write(&mut batch, "group write")?;
        for plan in planned {
            let state = inner
                .streams
                .entry(plan.stream)
                .or_insert(StreamState::EMPTY);
            if state.origin.is_none() {
                state.origin = Some(plan.origin);
                state.first = LocalJournalSeq::new(1).expect("one");
            }
            state.durable = plan.last;
            state.last_digest = plan.last_digest;
            if plan.pointer.is_some() {
                state.pointer = plan.pointer;
            }
        }
        inner.stats.groups += 1;
        inner.stats.records += group.record_count() as u64;
        inner.stats.bytes += bytes as u64;
        let receipt = group
            .receipt(WrittenBytes(bytes as u64))
            .map_err(|e| definite(e.to_string()))?;
        if inner.recent_limit > 0 {
            if inner.receipts.len() >= inner.recent_limit {
                inner.receipts.pop_front();
            }
            inner.receipts.push_back(receipt.clone());
        }
        Ok(receipt)
    }

    fn syncs(&self) -> Option<u64> {
        // A poisoned lock is a stopped journal; its count is no longer
        // a reading of anything.
        self.stats().ok().map(|stats| stats.syncs)
    }

    fn durable_head(&self, stream: StorageStreamId) -> Result<LocalJournalSeq, JournalError> {
        let inner = self.lock()?;
        if !inner.mappings.contains_key(&stream) {
            return Err(JournalError::new(
                JournalErrorClass::GuardRejected,
                "unknown stream",
            ));
        }
        Ok(inner
            .streams
            .get(&stream)
            .map_or(LocalJournalSeq::ZERO, |s| s.durable))
    }

    fn retained_from(&self, stream: StorageStreamId) -> Result<LocalJournalSeq, JournalError> {
        let inner = self.lock()?;
        Ok(inner
            .streams
            .get(&stream)
            .map_or(LocalJournalSeq::ZERO, |state| {
                // `first` is the first retained sequence, so what a read
                // must start *after* is the one below it.
                LocalJournalSeq::new(state.first.get().saturating_sub(1))
                    .unwrap_or(LocalJournalSeq::ZERO)
            }))
    }

    fn read_suffix(
        &self,
        stream: StorageStreamId,
        after: LocalJournalSeq,
        budget: ReadBudget,
    ) -> Result<RecordPage, JournalError> {
        let inner = self.lock()?;
        if !inner.mappings.contains_key(&stream) {
            return Err(JournalError::new(
                JournalErrorClass::GuardRejected,
                "unknown stream",
            ));
        }
        let Some(state) = inner.streams.get(&stream).copied() else {
            return Ok(RecordPage {
                records: Vec::new(),
                exhausted: true,
            });
        };
        if after >= state.durable {
            return Ok(RecordPage {
                records: Vec::new(),
                exhausted: true,
            });
        }
        let begin = after.get() + 1;
        if begin < state.first.get() {
            return Err(JournalError::new(
                JournalErrorClass::Corrupt,
                "required suffix starts inside the retired prefix",
            ));
        }
        let end = state.durable.get().min(
            after
                .get()
                .saturating_add(u64::from(budget.max_records.get())),
        ) + 1;
        let mut records: Vec<JournalRecordV1> = Vec::new();
        inner
            .engine
            .fetch_entries_to_with::<RecordExt, RecordCodec>(
                stream.get(),
                begin,
                end,
                Some(budget.max_bytes.get() as usize),
                &mut records,
            )
            .map_err(|e| JournalError::new(JournalErrorClass::Corrupt, redact(&e)))?;
        let Some(first) = records.first() else {
            return Err(JournalError::new(
                JournalErrorClass::Corrupt,
                "engine returned no entries inside the durable range",
            ));
        };
        let Some(origin) = state.origin else {
            return Err(JournalError::new(
                JournalErrorClass::Corrupt,
                "entries without a recovered origin",
            ));
        };
        // The generation is read from the records rather than fixed for
        // the stream (task-58). Where an authorized replacement carried
        // the stream forward, the prefix keeps the generation that wrote
        // it and the records after the adoption carry the new one, so a
        // single value for the whole stream would reject one half or the
        // other. It is still bounded: never below the record before it,
        // and never above the generation the mapping currently serves.
        let ceiling = inner
            .mappings
            .get(&stream)
            .map_or(origin.incarnation, |m| m.key.incarnation);
        let mut expect = RecordExpectation {
            origin: RecordOrigin {
                incarnation: first.origin().incarnation,
                ..origin
            },
            seq: LocalJournalSeq::new(begin)
                .map_err(|_| JournalError::new(JournalErrorClass::Corrupt, "sequence"))?,
            predecessor: first.predecessor(),
        };
        if expect.origin.incarnation > ceiling {
            return Err(JournalError::new(
                JournalErrorClass::Corrupt,
                "suffix record written under a generation past this stream's",
            ));
        }
        for record in &records {
            let written_at = record.origin().incarnation;
            if written_at >= expect.origin.incarnation && written_at <= ceiling {
                expect.origin.incarnation = written_at;
            }
            record.verify(&expect).map_err(|e| {
                JournalError::new(JournalErrorClass::Corrupt, format!("suffix record: {e}"))
            })?;
            expect = expect
                .after(record)
                .map_err(|_| JournalError::new(JournalErrorClass::Corrupt, "sequence"))?;
        }
        let exhausted = records[records.len() - 1].seq() == state.durable;
        Ok(RecordPage { records, exhausted })
    }

    fn retire_prefix(
        &mut self,
        stream: StorageStreamId,
        pointer: &CheckpointPointerV1,
    ) -> Result<(), JournalFailure> {
        let mut inner = self.lock().map_err(JournalFailure::Indeterminate)?;
        let Some(state) = inner.streams.get(&stream).copied() else {
            return Err(definite("unknown stream"));
        };
        let Some(pointer_seq) = state.pointer else {
            return Err(definite("no durable checkpoint publication in the stream"));
        };
        let record = inner
            .engine
            .get_entry_with::<RecordExt, RecordCodec>(stream.get(), pointer_seq.get())
            .map_err(|e| JournalFailure::Definite(classify_engine(&e)))?
            .ok_or_else(|| definite("publication record missing"))?;
        match record.body() {
            RecordBody::PublishLocalCheckpoint(p) if p == pointer => {}
            _ => return Err(definite("pointer is not the stream's durable publication")),
        }
        if pointer.represented >= pointer_seq {
            return Err(definite("pointer does not precede its publication"));
        }
        let target = pointer
            .represented
            .checked_next()
            .map_err(|_| definite("sequence"))?;
        if target <= state.first {
            // Already retired through this pointer: idempotent.
            return Ok(());
        }
        let mut batch = LogBatch::default();
        batch.add_command(
            stream.get(),
            Command::Compact {
                index: target.get(),
            },
        );
        inner.synced_write(&mut batch, "compaction")?;
        inner.stats.compactions += 1;
        if let Some(s) = inner.streams.get_mut(&stream) {
            s.first = target;
        }
        Ok(())
    }

    /// [`RaftEngineJournal::maintain`], whose suggestions are dropped:
    /// nothing acts on them.
    fn purge_retired(&mut self) -> Result<(), JournalError> {
        self.maintain().map(|_| ())
    }

    fn mappings(&self) -> Result<(StreamHighWater, Vec<StreamMappingV1>), JournalError> {
        let inner = self.lock()?;
        Ok((inner.high_water, inner.mappings.values().copied().collect()))
    }

    fn persist_mapping(
        &mut self,
        high_water: StreamHighWater,
        mapping: &StreamMappingV1,
    ) -> Result<(), JournalFailure> {
        let mut inner = self.lock().map_err(JournalFailure::Indeterminate)?;
        if high_water < inner.high_water || mapping.stream.get() > high_water.get() {
            return Err(definite("high-water mark must cover the mapping"));
        }
        if mapping.key.cluster != inner.identity.cluster {
            return Err(definite(
                "mapping cluster differs from the journal identity",
            ));
        }
        if let Some(existing) = inner.mappings.get(&mapping.stream) {
            // An authorized replacement carries the stream forward with
            // the rest of the node's durable state (task-58); nothing
            // else may move a mapping. A mapping that keeps its key
            // keeps its shard too: `adopts` checks the shard for a
            // carried stream, and this checks it for a re-persisted one,
            // so neither path lets a stream's placement be rewritten.
            let moved = if existing.key == mapping.key {
                existing.shard != mapping.shard
            } else {
                !existing.adopts(mapping)
            };
            if moved {
                return Err(definite(
                    "mapping identity of an allocated stream cannot change",
                ));
            }
            // Retirement is permanent. Only the key and the shard were
            // checked, so persisting a stream's own older, active
            // mapping brought a retired stream back: nothing else says a
            // retired stream stays retired, and after a reopen it would
            // take work again.
            if existing.retired && !mapping.retired {
                return Err(definite("a retired stream cannot become active again"));
            }
        }
        // Retirement is permanent: a retired identifier is never reused, so
        // no later row may turn the stream active again.
        if inner
            .mappings
            .get(&mapping.stream)
            .is_some_and(|existing| existing.retired && !mapping.retired)
        {
            return Err(definite("retired stream cannot become active again"));
        }
        if inner
            .mappings
            .values()
            .any(|m| m.key == mapping.key && m.stream != mapping.stream)
        {
            return Err(definite("stream key already mapped"));
        }
        let mut batch = LogBatch::default();
        put_value(
            &mut batch,
            METADATA_REGION,
            HIGH_WATER_KEY,
            &MetadataValueV1::HighWater(high_water.get()),
        )?;
        put_value(
            &mut batch,
            METADATA_REGION,
            &stream_key(mapping.stream),
            &MetadataValueV1::Mapping(*mapping),
        )?;
        inner.synced_write(&mut batch, "mapping write")?;
        inner.high_water = high_water;
        inner.mappings.insert(mapping.stream, *mapping);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The directories a creation syncs, in order.
    #[derive(Default)]
    struct Synced(Mutex<Vec<PathBuf>>);

    impl DirSync for Synced {
        fn sync_dir(&self, dir: &Path) -> std::io::Result<()> {
            self.0.lock().unwrap().push(dir.to_path_buf());
            Ok(())
        }
    }

    #[test]
    fn a_relative_journal_syncs_up_to_the_current_directory() {
        // Neither component exists: the current directory holds the
        // entry this creation would make.
        let dir = Path::new("no-such-parent-of-a-journal/journal");
        assert!(!Path::new("no-such-parent-of-a-journal").exists());
        let existed = existing_ancestor(dir);
        assert_eq!(existed.as_deref(), Some(Path::new(".")));
        let synced = Synced::default();
        sync_created_dirs(&synced, dir, existed.as_deref()).unwrap();
        assert_eq!(
            *synced.0.lock().unwrap(),
            [
                PathBuf::from("no-such-parent-of-a-journal/journal"),
                PathBuf::from("no-such-parent-of-a-journal"),
                PathBuf::from("."),
            ]
        );
    }

    #[test]
    fn a_journal_under_an_existing_directory_syncs_up_to_it() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("a/b/journal");
        let existed = existing_ancestor(&dir);
        assert_eq!(existed.as_deref(), Some(root.path()));
        let synced = Synced::default();
        sync_created_dirs(&synced, &dir, existed.as_deref()).unwrap();
        assert_eq!(
            *synced.0.lock().unwrap(),
            [
                dir.clone(),
                root.path().join("a/b"),
                root.path().join("a"),
                root.path().to_path_buf(),
            ]
        );
    }
}
