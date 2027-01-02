//! A journal record of facts ([`RecordBody::ApplicationFacts`]): made from a
//! plan, and read back into the rows that the plan made.
//!
//! [`RecordBody::ApplicationFacts`]: coord_journal_api::RecordBody::ApplicationFacts
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_consensus::frames::wire::LogEntry;
use coord_consensus::rows::{PayloadRecordV1, decode_payload};
use coord_core::effect::{ApplyBase, StoreUpdate};
use coord_journal_api::{JournalRecordV1, RecordBody};
use coord_state::{ApplyPlan, KvEntry, Response};
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::identity::{CommandId, Digest32, RetryKey};
use coord_types::ids::{ExecutionPosition, KvRevision, NamespaceId};
use coord_types::logical_v1::LogicalRequest;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::Xxh3;

use super::{Answer, Facts, Put, facts_of, plan_of, puts_of};
use crate::codecs;
use crate::intake::Assigner;
use crate::materialize::rows_of;
use crate::protocol::FrameLogs;
use crate::retry::{Retirement, RetryBinding, executed_update, result_digest};

/// Most writes in a record of facts.
pub const MAX_WRITES: usize = 32;
/// Most bytes of a response in one.
pub const MAX_RESPONSE: usize = 256;

/// What a record says of one execution, in place of its rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalFacts {
    /// The command.
    pub command: CommandId,
    /// The rest: a [`Recorded`], encoded.
    pub facts: Vec<u8>,
}

/// The bytes of [`JournalFacts`].
#[derive(Serialize, Deserialize)]
struct Recorded<F> {
    /// Whether the result is kept under the client's retry key, and what that
    /// retires. What the execution refused before it was planned is kept under
    /// none.
    kept: Option<Option<Retirement>>,
    /// [`Facts`].
    facts: F,
    /// Of the rows.
    checksum: [u8; 8],
}

/// The facts of `plan`, if a record takes them: few writes and a short
/// response.
pub(crate) fn taken<'a>(plan: &'a ApplyPlan, puts: &[Put<'_>]) -> Option<Facts<&'a Response>> {
    let facts = facts_of(plan, puts)?;
    let short = match facts.answer {
        Answer::Given(response) => {
            postcard::experimental::serialized_size(response).ok()? <= MAX_RESPONSE
        }
        _ => true,
    };
    (facts.writes.len() <= MAX_WRITES && short).then_some(facts)
}

/// What a record is to say of `plan`, whose rows are `rows`, in place of them.
/// `puts` are those of `command`, and `binding` is what its result is kept
/// under. `None` if the record has to have the rows.
pub(crate) fn of(
    command: CommandId,
    plan: &ApplyPlan,
    puts: &[Put<'_>],
    binding: Option<&RetryBinding>,
    rows: &[StoreUpdate],
) -> Option<JournalFacts> {
    let recorded = Recorded {
        kept: binding.map(|binding| binding.retires),
        facts: taken(plan, puts)?,
        checksum: checksum(rows),
    };
    let facts = postcard::to_allocvec(&recorded).ok()?;
    Some(JournalFacts { command, facts })
}

/// What a command's facts take from its request and its store.
#[derive(Default)]
pub(crate) struct Source<'a> {
    pub(crate) puts: Vec<Put<'a>>,
    /// The versions that its writes replace ([`replaced`]), if its rows are to
    /// be worked out again on the spot.
    pub(crate) replaced: Option<Replaced>,
}

impl JournalFacts {
    /// Whether a start makes `rows` out of these facts, which are of `plan`:
    /// it does what the start will, with the versions that the store had
    /// before the command.
    pub(crate) fn give_back(
        &self,
        plan: &ApplyPlan,
        digest: Digest32,
        namespace: NamespaceId,
        source: &Source<'_>,
        binding: Option<&RetryBinding>,
        rows: &[StoreUpdate],
    ) -> bool {
        let of = Execution {
            base: plan.base,
            position: plan.position,
            revision: plan.revision,
            digest,
            command: self.command,
        };
        let replaced = source.replaced.as_deref().unwrap_or_default();
        let version = |key: &[u8], at| {
            let found = replaced.iter().find(|(k, r, _)| k == key && *r == at);
            Ok(found.map(|(_, _, entry)| entry.clone()))
        };
        let retry_key = binding.map(|binding| binding.retry_key);
        if cfg!(feature = "negative-control-journal-unchecked-facts") {
            return true;
        }
        let made = Recorded::decode(&self.facts)
            .and_then(|recorded| recorded.rows(&of, namespace, &source.puts, retry_key, version));
        made.is_ok_and(|made| made == rows)
    }
}

/// Versions of keys, each with its revision.
pub(crate) type Replaced = Vec<(Vec<u8>, KvRevision, KvEntry)>;

/// The versions that `plan`'s writes replace, as a start will find them in
/// `view`. One that isn't there is left out.
pub(crate) fn replaced<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    plan: &ApplyPlan,
) -> Result<Replaced, EngineError> {
    let mut versions = Vec::new();
    for event in &plan.events {
        let Some(prev) = &event.prev else {
            continue;
        };
        let at = prev.mod_revision;
        if let Some(entry) = written_at(view, namespace, &event.key, at)? {
            versions.push((event.key.clone(), at, entry));
        }
    }
    Ok(versions)
}

/// A checksum of `rows`, each with its lengths. It finds a mistake of this
/// code and is not against forgery: the record it is in has a digest.
fn checksum(rows: &[StoreUpdate]) -> [u8; 8] {
    let mut sum = Xxh3::new();
    for row in rows {
        let value = row.value.as_deref();
        sum.update(&row.collection.0.to_be_bytes());
        sum.update(&(row.key.len() as u64).to_be_bytes());
        // One more than its length, so that no value is not an empty one.
        sum.update(&value.map_or(0, |v| v.len() as u64 + 1).to_be_bytes());
        sum.update(&row.key);
        sum.update(value.unwrap_or_default());
    }
    sum.digest().to_be_bytes()
}

/// Reads records of facts one after another, as a start does.
#[derive(Default)]
pub(crate) struct Reader {
    /// The commands that the last row of a log it read has from a position on.
    log: Option<(ExecutionPosition, Vec<LogEntry>)>,
}

impl Reader {
    /// The rows of `body`, a record of facts, exactly as the execution made
    /// them. `view` is as the records before it have left it, and so is
    /// `assigner`.
    ///
    /// It fails if the command or a version that it replaced isn't there, and
    /// if the rows are not those that the record was written for.
    pub(crate) fn rows<V: OrderedRead>(
        &mut self,
        body: &RecordBody,
        view: &V,
        assigner: &Assigner<'_>,
    ) -> Result<Vec<StoreUpdate>, EngineError> {
        let RecordBody::ApplicationFacts {
            base,
            position,
            revision,
            result_digest,
            command,
            facts,
            ..
        } = body
        else {
            return Err(EngineError::new(
                ErrorClass::Corrupt,
                "not a record of facts",
            ));
        };
        let of = Execution {
            base: *base,
            position: *position,
            revision: *revision,
            digest: *result_digest,
            command: *command,
        };
        self.rows_of(&of, facts, view, assigner)
            .map_err(|e| EngineError {
                diagnostic: format!(
                    "the record of facts at position {}: {}",
                    position.get(),
                    e.diagnostic
                ),
                ..e
            })
    }

    fn rows_of<V: OrderedRead>(
        &mut self,
        of: &Execution,
        facts: &[u8],
        view: &V,
        assigner: &Assigner<'_>,
    ) -> Result<Vec<StoreUpdate>, EngineError> {
        let recorded = Recorded::decode(facts)?;
        // The command, as far as the record asks for it. What was refused as
        // malformed is not to be decoded here either.
        let wrote = !recorded.facts.writes.is_empty();
        let payload = if wrote || recorded.kept.is_some() {
            let payload = self.payload(of, view, assigner)?;
            Some(payload.ok_or_else(|| corrupt("its command is not there"))?)
        } else {
            None
        };
        let request: Option<LogicalRequest> = match &payload {
            Some(payload) if wrote => {
                let request = postcard::from_bytes(&payload.logical);
                Some(request.map_err(|_| corrupt("its command does not decode"))?)
            }
            _ => None,
        };
        // Without a write there is no row that has a namespace in its key.
        let namespace = request
            .as_ref()
            .map_or(NamespaceId([0; 16]), |r| r.namespace);
        let puts = request
            .as_ref()
            .map_or_else(Vec::new, |r| puts_of(&r.operation));
        let retry_key = payload.map(|payload| payload.retry_key);
        recorded.rows(of, namespace, &puts, retry_key, |key, at| {
            written_at(view, namespace, key, at)
        })
    }

    /// The payload of what executed, if the store has it: among the payloads
    /// of what has not executed, or, if a frame ballot decided it, in a row of
    /// the log. A row has many, so the last one is kept.
    fn payload<V: OrderedRead>(
        &mut self,
        of: &Execution,
        view: &V,
        assigner: &Assigner<'_>,
    ) -> Result<Option<PayloadRecordV1>, EngineError> {
        if let Some(payload) = self.logged(of) {
            return Ok(Some(payload));
        }
        let pending = assigner.pending_payload(&of.command, |c, key| view.get(c, key))?;
        if let Some(bytes) = pending {
            return decode_payload(&bytes).map(Some);
        }
        let before = of.base.execution_position;
        let entries = FrameLogs::read(view)?.entries(view, before)?;
        self.log = Some((before, entries));
        Ok(self.logged(of))
    }

    /// The payload of what executed, from the row of the log that it read
    /// last. A later ballot can have another command at the place.
    fn logged(&self, of: &Execution) -> Option<PayloadRecordV1> {
        let (from, entries) = self.log.as_ref()?;
        let before = of.base.execution_position.get();
        let at = usize::try_from(before.checked_sub(from.get())?).ok()?;
        let other = |entry: &LogEntry| {
            entry.command() != of.command
                && !cfg!(feature = "negative-control-take-a-command-by-its-place")
        };
        match entries.get(at)? {
            entry if other(entry) => None,
            LogEntry::Command(payload) => Some(payload.clone()),
            LogEntry::Nothing(_) => None,
        }
    }
}

impl Recorded<Facts<Response>> {
    fn decode(facts: &[u8]) -> Result<Self, EngineError> {
        let (recorded, rest) =
            postcard::take_from_bytes(facts).map_err(|_| corrupt("it does not decode"))?;
        if !rest.is_empty() {
            return Err(corrupt("bytes follow its facts"));
        }
        Ok(recorded)
    }

    /// The rows of the execution `of`: `puts` and `retry_key` are its
    /// command's, and `replaced` has the version of a key at a revision.
    fn rows(
        self,
        of: &Execution,
        namespace: NamespaceId,
        puts: &[Put<'_>],
        retry_key: Option<RetryKey>,
        replaced: impl Fn(&[u8], KvRevision) -> Result<Option<KvEntry>, EngineError>,
    ) -> Result<Vec<StoreUpdate>, EngineError> {
        let plan = plan_of(
            self.facts,
            of.base,
            of.position,
            of.revision,
            puts,
            replaced,
        )?;
        let plan = plan.ok_or_else(|| {
            corrupt("its command has no such write, or a version that it replaced is not there")
        })?;
        let response = postcard::to_allocvec(&plan.response)
            .map_err(|_| corrupt("its response does not encode"))?;
        if result_digest(&response) != of.digest {
            return Err(corrupt("its result is not the one that it names"));
        }
        let binding = match (self.kept, retry_key) {
            (Some(retires), Some(retry_key)) => Some(RetryBinding {
                retry_key,
                command_id: of.command,
                retires,
            }),
            _ => None,
        };
        let mut rows = rows_of(namespace, &plan, binding.as_ref())?;
        if binding.is_none() {
            rows.push(of.executed()?);
        }
        if checksum(&rows) != self.checksum
            && !cfg!(feature = "negative-control-take-unchecked-rows")
        {
            return Err(corrupt("its rows are not those that the execution wrote"));
        }
        Ok(rows)
    }
}

/// What the record of any execution says of it.
struct Execution {
    base: ApplyBase,
    position: ExecutionPosition,
    revision: Option<KvRevision>,
    digest: Digest32,
    command: CommandId,
}

impl Execution {
    /// The row that says that the command executed.
    fn executed(&self) -> Result<StoreUpdate, EngineError> {
        executed_update(&self.command, self.position, self.revision, self.digest)
    }
}

/// Whether `record` has facts in place of rows.
pub(crate) fn has_facts(record: &JournalRecordV1) -> bool {
    matches!(record.body(), RecordBody::ApplicationFacts { .. })
}

/// Of the rows of `body`, a record of facts, the one that says that its command
/// executed, and that its revision is the newest. They need nothing but the
/// record. `None` if it is another kind of record.
pub(crate) fn executed_alone(body: &RecordBody) -> Option<Result<Vec<StoreUpdate>, EngineError>> {
    let RecordBody::ApplicationFacts {
        position,
        revision,
        result_digest,
        command,
        ..
    } = body
    else {
        return None;
    };
    let row = executed_update(command, *position, *revision, *result_digest);
    Some(row.and_then(|row| {
        let newest = revision.map(codecs::kv_revision_update).transpose()?;
        Ok([Some(row), newest].into_iter().flatten().collect())
    }))
}

/// The version of `key` written at `revision`, from its event row. A revision
/// is one command's, so it has few. Some may be gone: compaction keeps only
/// each key's newest.
fn written_at<V: OrderedRead>(
    view: &V,
    namespace: NamespaceId,
    key: &[u8],
    revision: KvRevision,
) -> Result<Option<KvEntry>, EngineError> {
    let page = view.scan_page(
        Collection::EventsV1.id(),
        &ScanRequest {
            lower: Bound::Included(codecs::event_key(revision, 0)),
            upper: Bound::Included(codecs::event_key(revision, u32::MAX)),
            direction: Direction::Forward,
            resume_after: None,
            max_rows: NonZeroU32::MAX,
            max_bytes: NonZeroU32::MAX,
        },
    )?;
    for row in &page.rows {
        let event = codecs::decode_event(&row.value)?;
        if event.namespace == namespace && event.key == key {
            return Ok(event.entry);
        }
    }
    Ok(None)
}

fn corrupt(what: &str) -> EngineError {
    EngineError::new(ErrorClass::Corrupt, what)
}
