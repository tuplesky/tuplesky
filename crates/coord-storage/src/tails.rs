//! Each key's tails in the recovery map (task-d116; design Section 17.18,
//! point 2).
//!
//! A restarted voter's table names, for each key, the command no other
//! command of the key depends on: its `last`, from which the key's path
//! log resumes (`CommandTable::restore`). Read from every decided record,
//! that costs a decode a command ever executed. The lowering keeps the
//! same answer as the records move instead: for each epoch and key, the
//! **tails**, the executed members of the key (the records with a payload
//! that name it) that no executed member depends on. When the record `R`
//! of epoch `e` moves to `decided_v1` at its execution and has a payload,
//! for each key `k` it names:
//!
//! ```text
//! tails(e, k) := tails(e, k) − deps(R) + {R}
//! ```
//!
//! Dependencies are acyclic and a command executes after every dependency
//! it names, so this is the set a fold of every decided record in position
//! order gives ([`Fold`]), which is what the full read hands `restore`.
//!
//! **Where they are kept.** Rows of the recovery map's `protocol_v1` table,
//! in a region no protocol row reaches (the epoch `u64::MAX`, which no
//! configuration reaches, under tags no protocol row has), so the local
//! image carries them as it carries the map, and every reader of protocol
//! rows passes them by:
//! * `REGION ‖ 0xf0 ‖ epoch ‖ key` → the tails, each its position and
//!   command, in position order;
//! * `REGION ‖ 0xf1 ‖ position` → the decided value at a tail's position
//!   ([`crate::codecs::decided_value`]), with how many keys' tails name it:
//!   one copy a record however many keys name it, kept while one does;
//! * `REGION ‖ 0xf2` → the **kept** mark: the last stale record the tails
//!   were rebuilt past (below).
//!
//! **When they can't be kept.** A later change to a decided record moves it
//! into or out of a member set out of execution order: a rewrite into a
//! later epoch or with other dependencies, a delete, an execution undone,
//! a decided row written by position. The lowering then writes the
//! record's sequence to the projection's metadata
//! ([`meta_fields::TAILS_STALE_AT`]), and the next attach rebuilds the
//! tails from `decided_v1` ([`Fold`]) when that sequence is past the kept
//! mark, as it does for an image with no mark (one an alpha build
//! published, or the initial one). The rebuild marks them kept past the
//! projection's sequence (zero if it has none), so the mark is the
//! journal's, not the attach's: every replica that lowered the same
//! records holds the same one. The mark is in the projection, not the
//! map, because the records between the local image and the projection's
//! stamp are lowered into the map alone, over a projection already past
//! them, where a decided row read is not the one the record saw: the mark
//! the projection holds is the one their first lowering wrote.
//!
//! This is the read path, not failure handling: a record that does not
//! decode, or a tail with no record, is a corrupt store, and stops it.

use std::collections::BTreeMap;
use std::ops::Bound;

use coord_consensus::CommandRecord;
use coord_consensus::frames::rows::is_entries;
use coord_consensus::rows::decode_dependency;
use coord_core::effect::StoreUpdate;
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::ExecutionPosition;

use crate::codecs::{decode_execution, position_key, position_of, split_decided};
use crate::recovery_map::{RecoveryDelta, RecoveryMap};

/// The epoch bytes of the region: no configuration reaches it.
pub const REGION: [u8; 8] = u64::MAX.to_be_bytes();
/// The tag of an epoch and key's tails.
const TAILS_TAG: u8 = 0xf0;
/// The tag of a tail's decided record.
const RECORD_TAG: u8 = 0xf1;
/// The tag of the kept mark.
const KEPT_TAG: u8 = 0xf2;
/// One tail in a tails row: its position and its command.
const ENTRY_LEN: usize = 8 + 32;

fn corrupt(what: &'static str) -> EngineError {
    EngineError::new(ErrorClass::Corrupt, what)
}

fn region(tag: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + 8 + 32);
    out.extend_from_slice(&REGION);
    out.push(tag);
    out
}

/// The `protocol_v1` key of `epoch`'s tails of `key`.
pub fn tails_key(epoch: [u8; 8], key: &[u8]) -> Vec<u8> {
    let mut out = tails_prefix(epoch);
    out.extend_from_slice(key);
    out
}

/// The prefix every key's tails of `epoch` share.
pub fn tails_prefix(epoch: [u8; 8]) -> Vec<u8> {
    let mut out = region(TAILS_TAG);
    out.extend_from_slice(&epoch);
    out
}

/// The `protocol_v1` key of the decided record at a tail's position.
pub fn record_key(position: ExecutionPosition) -> Vec<u8> {
    let mut out = region(RECORD_TAG);
    out.extend_from_slice(&position_key(position));
    out
}

/// The `protocol_v1` key of the kept mark.
pub fn kept_key() -> Vec<u8> {
    region(KEPT_TAG)
}

/// Whether `key` is one of the tails' rows (a tails row or a tail's
/// record; not the mark).
pub fn is_tail_row(key: &[u8]) -> bool {
    key.len() > 9 && key[..8] == REGION && matches!(key[8], TAILS_TAG | RECORD_TAG)
}

/// Whether `key` is in the tails' region at all, the mark included.
pub fn in_region(key: &[u8]) -> bool {
    key.len() >= 9 && key[..8] == REGION && matches!(key[8], TAILS_TAG | RECORD_TAG | KEPT_TAG)
}

/// One of a key's tails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Tail {
    /// Where it executed.
    pub position: ExecutionPosition,
    /// The command.
    pub command: CommandId,
}

/// A tails row's value.
pub fn encode_tails(tails: &[Tail]) -> Vec<u8> {
    let mut out = Vec::with_capacity(tails.len() * ENTRY_LEN);
    for tail in tails {
        out.extend_from_slice(&position_key(tail.position));
        out.extend_from_slice(tail.command.as_bytes());
    }
    out
}

/// The tails a tails row holds, in position order.
pub fn decode_tails(bytes: &[u8]) -> Result<Vec<Tail>, EngineError> {
    if bytes.is_empty() || !bytes.len().is_multiple_of(ENTRY_LEN) {
        return Err(corrupt("a tails row of the wrong length"));
    }
    bytes
        .chunks_exact(ENTRY_LEN)
        .map(|entry| {
            let (position, command) = entry.split_at(8);
            let mut id = [0u8; 32];
            id.copy_from_slice(command);
            Ok(Tail {
                position: position_of(position)?,
                command: CommandId(Digest32(id)),
            })
        })
        .collect()
}

/// A tail's record row: how many keys' tails name it, then its decided
/// value.
fn encode_record(names: u32, decided: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + decided.len());
    out.extend_from_slice(&names.to_be_bytes());
    out.extend_from_slice(decided);
    out
}

/// How many keys' tails name a tail's record, and its decided value.
pub fn decode_record(bytes: &[u8]) -> Result<(u32, &[u8]), EngineError> {
    match bytes.split_first_chunk::<4>() {
        Some((names, decided)) if !decided.is_empty() => Ok((u32::from_be_bytes(*names), decided)),
        _ => Err(corrupt("a tail's record row of the wrong length")),
    }
}

/// The kept mark's value: `past`, the last stale record's sequence the
/// tails were rebuilt past (zero if none), and `covered`, the map's stamp
/// through which a build that keeps them lowered it.
///
/// [`RecoveryMap::publish`] moves `covered` to each stamp it publishes, so
/// a map this build kept holds it at its own stamp. An older build carries
/// the region's rows as they are, the mark included, and lowers records
/// past it without keeping them (a rollback and an upgrade again, review
/// on #417): its image's mark is short of the image's stamp, and the
/// attach rebuilds the tails ([`image_covered`]).
pub fn encode_kept(past: u64, covered: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&past.to_be_bytes());
    bytes.extend_from_slice(&covered.to_be_bytes());
    bytes
}

/// The stale record's sequence a kept mark names, and the stamp it covers.
pub fn decode_kept(bytes: &[u8]) -> Result<(u64, u64), EngineError> {
    let bytes =
        <[u8; 16]>::try_from(bytes).map_err(|_| corrupt("a tails mark of the wrong length"))?;
    let (past, covered) = bytes.split_at(8);
    Ok((
        u64::from_be_bytes(past.try_into().expect("eight bytes")),
        u64::from_be_bytes(covered.try_into().expect("eight bytes")),
    ))
}

/// The row recording, beside a commit's applied stamp at `seq`, that this
/// build lowered the projection through it ([`meta_fields::TAILS_THROUGH`]).
pub fn through_row(seq: u64) -> (&'static [u8], [u8; 8]) {
    (meta_fields::TAILS_THROUGH, seq.to_be_bytes())
}

/// Whether `image`'s tails were kept through its stamp: its mark covers
/// it. An image an older build published after them carries the mark
/// short (review on #417), and the attach rebuilds them whatever the
/// stale record says. Nothing durable is owed: the same image fails this
/// again at the next attach.
pub fn image_covered(image: &RecoveryMap) -> Result<bool, EngineError> {
    let Some(mark) = image.row(Collection::ProtocolV1.id(), &kept_key()) else {
        return Ok(false);
    };
    let (_, covered) = decode_kept(mark)?;
    Ok(covered == image.stamp())
}

/// The coverage mark `projection` holds ([`meta_fields::TAILS_THROUGH`]).
pub fn through<V: OrderedRead>(projection: &V) -> Result<Option<u64>, EngineError> {
    projection
        .get(Collection::MetaV1.id(), meta_fields::TAILS_THROUGH)?
        .map(|bytes| {
            <[u8; 8]>::try_from(bytes.as_slice())
                .map(u64::from_be_bytes)
                .map_err(|_| corrupt("a tails coverage mark of the wrong length"))
        })
        .transpose()
}

/// The gap in `projection`'s coverage, if a build that doesn't keep the
/// tails committed after this build's last commit: the projection's stamp
/// `stamp`, the last record that build may have lowered without writing
/// its stale record. `None` when this build's last commit is the stamp,
/// or the projection is empty.
///
/// The first commit of this build over a gap writes it as a stale record
/// (`journaled::project`), in the same transaction that moves the coverage
/// mark past it, so a later attach from an older image still rebuilds
/// (review on #417, round 2).
pub fn projection_gap<V: OrderedRead>(
    projection: &V,
    stamp: u64,
) -> Result<Option<u64>, EngineError> {
    let through = through(projection)?;
    let covered = through == Some(stamp) || (stamp == 0 && through.is_none());
    Ok((!covered).then_some(stamp))
}

/// The update recording that the tails can't be kept from the record at
/// `seq` on: the projection's metadata, so the next attach rebuilds them.
pub fn stale_update(seq: u64) -> StoreUpdate {
    StoreUpdate {
        collection: Collection::MetaV1.id(),
        key: meta_fields::TAILS_STALE_AT.to_vec(),
        value: Some(seq.to_be_bytes().to_vec()),
    }
}

/// The sequence of the last record after which the tails could not be
/// kept, as the projection holds it.
pub fn stale_at<V: OrderedRead>(projection: &V) -> Result<Option<u64>, EngineError> {
    projection
        .get(Collection::MetaV1.id(), meta_fields::TAILS_STALE_AT)?
        .map(|bytes| {
            <[u8; 8]>::try_from(bytes.as_slice())
                .map(u64::from_be_bytes)
                .map_err(|_| corrupt("a tails stale mark of the wrong length"))
        })
        .transpose()
}

/// Whether the map's tails are the fold of the projection's decided
/// records: rebuilt past its last stale record.
pub fn kept<V: OrderedRead>(map: &RecoveryMap, projection: &V) -> Result<bool, EngineError> {
    kept_past(
        map.row(Collection::ProtocolV1.id(), &kept_key()),
        projection,
    )
}

/// [`kept`] through a view that lays the map over the projection (a
/// recovery cut, a snapshot with the map): the mark from its
/// `protocol_v1`, the stale record from its metadata.
pub fn kept_in<V: OrderedRead>(view: &V) -> Result<bool, EngineError> {
    let mark = view.get(Collection::ProtocolV1.id(), &kept_key())?;
    kept_past(mark.as_deref(), view)
}

/// Whether the kept `mark`, if any, is past the stale record `meta`
/// holds: the tails are kept through every move there is.
fn kept_past<V: OrderedRead>(mark: Option<&[u8]>, meta: &V) -> Result<bool, EngineError> {
    let Some(mark) = mark else {
        return Ok(false);
    };
    let (past, _) = decode_kept(mark)?;
    Ok(stale_at(meta)?.is_none_or(|stale| stale <= past))
}

/// The rows the tails are kept in, as the lowering reads and writes them.
pub(crate) trait TailRows {
    /// The row under `key`.
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError>;
    /// Put `value` under `key`, or delete the row under it.
    fn put(&mut self, key: Vec<u8>, value: Option<Vec<u8>>);
}

/// The rule at a move: `record`, decided in `epoch` and executed at
/// `position` as `command`, with `decided` its decided value.
pub(crate) fn moved(
    rows: &mut impl TailRows,
    epoch: [u8; 8],
    position: ExecutionPosition,
    command: CommandId,
    record: &CommandRecord,
    decided: &[u8],
) -> Result<(), EngineError> {
    // Only a record with a payload is a member of its keys, as `restore`
    // reads them (a decided nothing's marker counts).
    if record.payload.is_none() {
        return Ok(());
    }
    let mut keys: Vec<&[u8]> = record.keys.iter().map(Vec::as_slice).collect();
    keys.sort_unstable();
    keys.dedup();
    let mut named = 0u32;
    for key in keys {
        let row = tails_key(epoch, key);
        let mut tails = match rows.get(&row)? {
            Some(bytes) => decode_tails(&bytes)?,
            None => Vec::new(),
        };
        let mut dropped = Vec::new();
        tails.retain(|tail| {
            let depended = record.deps.contains(&tail.command);
            if depended {
                dropped.push(tail.position);
            }
            !depended
        });
        for at in dropped {
            release(rows, at)?;
        }
        let tail = Tail { position, command };
        if let Err(at) = tails.binary_search(&tail) {
            tails.insert(at, tail);
            named += 1;
        }
        rows.put(row, Some(encode_tails(&tails)));
    }
    if named > 0 {
        let key = record_key(position);
        let held = match rows.get(&key)? {
            Some(bytes) => decode_record(&bytes)?.0,
            None => 0,
        };
        rows.put(key, Some(encode_record(held + named, decided)));
    }
    Ok(())
}

/// One key fewer names the tail at `position`: its record goes with the
/// last.
fn release(rows: &mut impl TailRows, position: ExecutionPosition) -> Result<(), EngineError> {
    let key = record_key(position);
    let bytes = rows
        .get(&key)?
        .ok_or_else(|| corrupt("a key's tail with no record"))?;
    let (names, decided) = decode_record(&bytes)?;
    let value = (names > 1).then(|| encode_record(names - 1, decided));
    rows.put(key, value);
    Ok(())
}

/// What a rewrite of an executed command's decided record does to the
/// tails ([`rewritten`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rewrite {
    /// The position is a tail, and its record was replaced in place: the
    /// same epoch, dependencies, keys and payload.
    Refreshed,
    /// The position is a tail, and the rewrite changes what it is a member
    /// of or depends on.
    Stale,
    /// The position is no tail: whether the rewrite changes anything is
    /// read from the decided row it replaces.
    NotTail,
}

/// Whether two decided records are members of the same keys with the same
/// dependencies: a rewrite of one by the other leaves the tails as they
/// are.
pub(crate) fn same_shape(a: &CommandRecord, b: &CommandRecord) -> bool {
    a.deps == b.deps && a.keys == b.keys && a.payload.is_some() == b.payload.is_some()
}

/// The rule at a rewrite of the decided record at `position` by `record`
/// of `epoch` (`decided` its decided value).
pub(crate) fn rewritten(
    rows: &mut impl TailRows,
    epoch: [u8; 8],
    position: ExecutionPosition,
    record: &CommandRecord,
    decided: &[u8],
) -> Result<Rewrite, EngineError> {
    let key = record_key(position);
    let Some(bytes) = rows.get(&key)? else {
        return Ok(Rewrite::NotTail);
    };
    let (names, old) = decode_record(&bytes)?;
    let (old_epoch, old) = split_decided(old)?;
    if old_epoch != epoch || !same_shape(&decode_dependency(old)?, record) {
        return Ok(Rewrite::Stale);
    }
    let value = encode_record(names, decided);
    rows.put(key, Some(value));
    Ok(Rewrite::Refreshed)
}

/// The tails a fold of decided records in position order gives: what the
/// attach rebuilds the map's from, and what tests compare them with.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fold {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl TailRows for Fold {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        Ok(self.rows.get(key).cloned())
    }

    fn put(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        match value {
            Some(value) => self.rows.insert(key, value),
            None => self.rows.remove(&key),
        };
    }
}

impl Fold {
    /// Fold in the decided value `decided` of `command`, executed at
    /// `position`: each later than the last.
    pub fn apply(
        &mut self,
        position: ExecutionPosition,
        command: CommandId,
        decided: &[u8],
    ) -> Result<(), EngineError> {
        let (epoch, record) = split_decided(decided)?;
        let record = decode_dependency(record)?;
        moved(self, epoch, position, command, &record, decided)
    }

    /// The fold of every decided record `view` holds, each named by the
    /// executed row at its position.
    pub fn of_view<V: OrderedRead>(view: &V) -> Result<Self, EngineError> {
        let mut fold = Fold::default();
        let mut resume: Option<Vec<u8>> = None;
        loop {
            let page = view.scan_page(
                Collection::DecidedV1.id(),
                &ScanRequest {
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                    direction: Direction::Forward,
                    resume_after: resume.take(),
                    max_rows: 1024.try_into().expect("non-zero"),
                    max_bytes: (4 << 20).try_into().expect("non-zero"),
                },
            )?;
            for row in &page.rows {
                // A frame log's row (TIP-0003), whose commands are no key's tail.
                if is_entries(split_decided(&row.value)?.1) {
                    continue;
                }
                let position = position_of(&row.key)?;
                let executed = view
                    .get(Collection::ExecutionV1.id(), &row.key)?
                    .ok_or_else(|| {
                        corrupt("a decided record at a position with no executed row")
                    })?;
                let command = decode_execution(&executed)?.command;
                fold.apply(position, command, &row.value)?;
            }
            match page.rows.last() {
                Some(last) if !page.exhausted => resume = Some(last.key.clone()),
                _ => return Ok(fold),
            }
        }
    }

    /// Its rows, by key.
    pub fn rows(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.rows
    }

    /// Its rows as a map's `protocol_v1` rows, to read as the map's are
    /// ([`read_tails`]).
    pub fn into_map(self) -> RecoveryMap {
        let protocol = Collection::ProtocolV1.id();
        RecoveryMap::from_rows(0, self.rows.into_iter().map(|(k, v)| (protocol, k, v)))
            .expect("protocol_v1 is the map's")
    }

    /// The changes that make `map`'s tails these and mark them kept past
    /// the stale record at `past` (zero for none).
    pub fn into_delta(self, map: &RecoveryMap, past: u64) -> RecoveryDelta {
        let protocol = Collection::ProtocolV1.id();
        let mut delta = RecoveryDelta::over(map.stamp());
        for (key, _) in kept_rows(map) {
            if !self.rows.contains_key(key) {
                delta.keep(StoreUpdate {
                    collection: protocol,
                    key: key.to_vec(),
                    value: None,
                });
            }
        }
        for (key, value) in self.rows {
            if map.row(protocol, &key) != Some(value.as_slice()) {
                delta.keep(StoreUpdate {
                    collection: protocol,
                    key,
                    value: Some(value),
                });
            }
        }
        delta.keep(StoreUpdate {
            collection: protocol,
            key: kept_key(),
            value: Some(encode_kept(past, map.stamp())),
        });
        delta
    }
}

/// The map's tails rows (not the mark), by key.
pub fn kept_rows(map: &RecoveryMap) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
    let protocol = Collection::ProtocolV1.id();
    map.rows()
        .filter(move |(collection, key, _)| *collection == protocol && is_tail_row(key))
        .map(|(_, key, value)| (key, value))
}
/// A key and its tails, each with its record's decided value.
pub type KeyTails = (Vec<u8>, Vec<(Tail, Vec<u8>)>);

/// The tails of `epoch`'s keys `view` holds, each key with its tails and
/// their records, in key order: what a bounded restart hands `restore`
/// below the window.
pub fn read_tails<V: OrderedRead>(view: &V, epoch: [u8; 8]) -> Result<Vec<KeyTails>, EngineError> {
    let prefix = tails_prefix(epoch);
    let mut upper = prefix.clone();
    // The prefix ends in the epoch's bytes; the next epoch's prefix bounds
    // it (the region's epochs never reach `u64::MAX`).
    let next = u64::from_be_bytes(epoch)
        .checked_add(1)
        .ok_or_else(|| corrupt("tails of the region's own epoch"))?;
    upper.truncate(9);
    upper.extend_from_slice(&next.to_be_bytes());
    let mut out = Vec::new();
    let mut resume: Option<Vec<u8>> = None;
    loop {
        let page = view.scan_page(
            Collection::ProtocolV1.id(),
            &ScanRequest {
                lower: Bound::Included(prefix.clone()),
                upper: Bound::Excluded(upper.clone()),
                direction: Direction::Forward,
                resume_after: resume.take(),
                max_rows: 1024.try_into().expect("non-zero"),
                max_bytes: (4 << 20).try_into().expect("non-zero"),
            },
        )?;
        for row in &page.rows {
            let key = row.key[prefix.len()..].to_vec();
            let mut tails = Vec::new();
            for tail in decode_tails(&row.value)? {
                let bytes = view
                    .get(Collection::ProtocolV1.id(), &record_key(tail.position))?
                    .ok_or_else(|| corrupt("a key's tail with no record"))?;
                tails.push((tail, decode_record(&bytes)?.1.to_vec()));
            }
            out.push((key, tails));
        }
        match page.rows.last() {
            Some(last) if !page.exhausted => resume = Some(last.key.clone()),
            _ => return Ok(out),
        }
    }
}
