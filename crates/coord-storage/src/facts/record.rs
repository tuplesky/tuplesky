//! A journal record of facts ([`RecordBody::ApplicationFacts`]): made from a
//! plan, and read back into the rows that the plan made.
//!
//! [`RecordBody::ApplicationFacts`]: coord_journal_api::RecordBody::ApplicationFacts
use std::num::NonZeroU32;
use std::ops::Bound;

use coord_consensus::frames::wire::LogEntry;
use coord_consensus::rows::{PayloadRecordV1, decode_payload};
use coord_core::effect::{ApplyBase, StoreUpdate};
use coord_journal_api::RecordBody;
use coord_state::{ApplyPlan, KvEntry, Response};
use coord_store_api::engine::{Direction, EngineError, ErrorClass, OrderedRead, ScanRequest};
use coord_store_api::registry::Collection;
use coord_types::identity::{CommandId, Digest32};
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
    let facts = facts_of(plan, puts)?;
    if facts.writes.len() > MAX_WRITES {
        return None;
    }
    if let Answer::Given(response) = facts.answer
        && postcard::experimental::serialized_size(response).ok()? > MAX_RESPONSE
    {
        return None;
    }
    let recorded = Recorded {
        kept: binding.map(|binding| binding.retires),
        facts,
        checksum: checksum(rows),
    };
    let facts = postcard::to_allocvec(&recorded).ok()?;
    Some(JournalFacts { command, facts })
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
        let (recorded, rest): (Recorded<Facts<Response>>, _) =
            postcard::take_from_bytes(facts).map_err(|_| corrupt("it does not decode"))?;
        if !rest.is_empty() {
            return Err(corrupt("bytes follow its facts"));
        }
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
        let plan = plan_of(
            recorded.facts,
            of.base,
            of.position,
            of.revision,
            &puts,
            |key, at| written_at(view, namespace, key, at),
        )?;
        let plan = plan.ok_or_else(|| {
            corrupt("its command has no such write, or a version that it replaced is not there")
        })?;
        let response = postcard::to_allocvec(&plan.response)
            .map_err(|_| corrupt("its response does not encode"))?;
        if result_digest(&response) != of.digest {
            return Err(corrupt("its result is not the one that it names"));
        }
        let binding = match (recorded.kept, payload) {
            (Some(retires), Some(payload)) => Some(RetryBinding {
                retry_key: payload.retry_key,
                command_id: of.command,
                retires,
            }),
            _ => None,
        };
        let mut rows = rows_of(namespace, &plan, binding.as_ref())?;
        if binding.is_none() {
            rows.push(of.executed()?);
        }
        if checksum(&rows) != recorded.checksum
            && !cfg!(feature = "negative-control-take-unchecked-rows")
        {
            return Err(corrupt("its rows are not those that the execution wrote"));
        }
        Ok(rows)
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
pub(super) fn written_at<V: OrderedRead>(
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
