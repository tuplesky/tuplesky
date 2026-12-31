//! What voters say to each other in frame ballots (TIP-0003 phase F2,
//! `docs/tip-0003-perf2.md`; the format is in `spec/wire-v1.md`). A build
//! decodes these and does nothing with them: phase F3 is what sends them.
//!
//! All of them go in one [`ProtocolMessage`](crate::ProtocolMessage) variant,
//! `FrameLog`, and only from one configured voter to another.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;
use coord_types::ids::{Ballot, ExecutionPosition, ReplicaId, StoreInstanceId};
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest};
use serde::{Deserialize, Serialize};

use super::{END_ADMISSION, Entry, chain};
use crate::commands::NOTHING_ADMISSION;
use crate::handoff::Transition;
use crate::recovery::{CountedStore, MAX_REPORT_ENTRIES};
use crate::rows::PayloadRecordV1;

/// The most a frame's or a part's commands take, encoded. A command larger
/// than it goes alone.
pub const MAX_FRAME_BYTES: usize = 1024 * 1024;

/// The most commands a voter holds ahead of its leader's frames, and so the
/// most digests in a report's tail or in one [`FrameMessage::Ahead`]. A voter
/// at it takes no further command ahead: a report that left part of a tail
/// out could lose a decision.
pub const MAX_TAIL: usize = MAX_REPORT_ENTRIES;

/// A place in a log: a position, and the log's digest through it. Two logs
/// with one digest at a position are the same up to it (rule 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Place {
    /// The position, which is the command's execution position. Zero is
    /// before the domain's first command.
    pub position: ExecutionPosition,
    /// The digest of the log through it.
    pub digest: Digest32,
}

impl Place {
    /// Whether one log can have both places, this one no later than `end`: at
    /// one position it has one digest.
    fn can_precede(&self, end: &Place) -> bool {
        self.position < end.position || self == end
    }

    /// Where the log is after `entries` follow this place, or `None` past the
    /// last position there is.
    pub fn after(&self, entries: &[LogEntry]) -> Option<Place> {
        let count = u64::try_from(entries.len()).ok()?;
        let position = self.position.get().checked_add(count)?;
        Some(Place {
            position: ExecutionPosition::new(position).ok()?,
            digest: entries
                .iter()
                .fold(self.digest, |digest, e| chain(&digest, &e.entry())),
        })
    }
}

/// The admission that a payload's entry has: that of its facts, or [`END_ADMISSION`]
/// if it is the command that ends a configuration (rule 13).
pub fn admission_of(payload: &PayloadRecordV1) -> Digest32 {
    if transition_of(payload).is_some() {
        END_ADMISSION
    } else {
        payload.admission_digest()
    }
}

/// The change of voters that a payload ends its configuration for, if it is that command
/// of the service's own. Those of clients have admission facts, so only the service's few
/// are decoded.
pub fn transition_of(payload: &PayloadRecordV1) -> Option<Transition> {
    if payload.admission.is_some() {
        return None;
    }
    let request: LogicalRequest = postcard::from_bytes(&payload.logical).ok()?;
    match request.operation {
        CanonicalOperation::EndConfiguration { from, to, subject } => {
            Some(Transition { from, to, subject })
        }
        _ => None,
    }
}

/// What stands at one position of a log, with its bytes.
///
/// It doesn't name the command, which is derived from what is here. So a
/// sender can't name one command and send another's bytes.
///
/// Nearly every entry is a command, so it is held in place.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LogEntry {
    /// A command as it was admitted.
    Command(PayloadRecordV1),
    /// A command decided as nothing (task-d121), which has no payload.
    Nothing(CommandId),
}

impl LogEntry {
    /// The command.
    pub fn command(&self) -> CommandId {
        match self {
            LogEntry::Command(payload) => {
                CommandId::from_canonical(&payload.retry_key, &payload.logical)
            }
            LogEntry::Nothing(command) => *command,
        }
    }

    /// The command and its admission: what the log's digest chains.
    pub fn entry(&self) -> Entry {
        let admission = match self {
            LogEntry::Command(payload) => admission_of(payload),
            LogEntry::Nothing(_) => NOTHING_ADMISSION,
        };
        Entry {
            command: self.command(),
            admission,
        }
    }
}

/// What a voter that holds a frame log reports of it (rule 7).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LogReport {
    /// Where the log starts.
    pub start: Place,
    /// The end of the accepted log.
    pub accepted: Place,
    /// The log's digest after each command of the tail, in order.
    pub tail: Vec<Digest32>,
}

/// A message of a frame ballot. Rule numbers are TIP-0003's.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FrameMessage {
    /// The leader's frame: `entries` come right after `after` in the log of
    /// `ballot` (rules 2 and 3). It isn't the leader's vote.
    Frame {
        /// The ballot; its leader is the sender.
        ballot: Ballot,
        /// The place that the frame follows.
        after: Place,
        /// The commands, in log order.
        entries: Vec<LogEntry>,
    },
    /// The sender holds the log of `ballot` through `through`, durably, as
    /// the leader sent it (rule 3). It covers all before it.
    Accepted {
        /// The ballot.
        ballot: Ballot,
        /// The voter.
        replica: ReplicaId,
        /// The end of what it accepted.
        through: Place,
    },
    /// A fast-set member's votes for commands that it took ahead of the
    /// leader's frame, at positions in a row (rule 5).
    Ahead {
        /// The ballot.
        ballot: Ballot,
        /// The voter.
        replica: ReplicaId,
        /// The first command's position.
        first: ExecutionPosition,
        /// The digest of the voter's whole log through each command.
        digests: Vec<Digest32>,
    },
    /// The leader's frontier: the log of `ballot` is decided through
    /// `through` (rule 6).
    Decided {
        /// The ballot; its leader is the sender.
        ballot: Ballot,
        /// The position before the log's first command. The digests of two logs that
        /// start at different positions differ, whatever is in them.
        start: ExecutionPosition,
        /// The end of what is decided.
        through: Place,
    },
    /// What a voter that promised `ballot` holds (rule 7). It goes with the
    /// `Promise`. A voter whose label is a per-command ballot reports its
    /// records in `ReportPage`s as today, and here how far it executed
    /// (Section 7).
    Report {
        /// The ballot promised.
        ballot: Ballot,
        /// The voter.
        replica: ReplicaId,
        /// Its store, as in a `Promise` (task-d121).
        store: StoreInstanceId,
        /// The ballot whose Sync it installed last.
        label: Ballot,
        /// How far it executed.
        executed: ExecutionPosition,
        /// How far it knows of a voter that executed: itself, or one that said so.
        heard: ExecutionPosition,
        /// Its log, if its label is a frame ballot.
        log: Option<LogReport>,
    },
    /// The log that the leader of `ballot` bound (rule 9). It has no bytes: a
    /// follower asks for those it lacks, and installs it whole (rule 10).
    Sync {
        /// The ballot; its leader is the sender.
        ballot: Ballot,
        /// The label that the selection was taken from.
        source: Ballot,
        /// Where the log starts.
        start: Place,
        /// The end of the selected log.
        through: Place,
        /// The store of each voter whose promise and report were counted
        /// (task-d121), as in today's Sync.
        counted: BTreeMap<ReplicaId, CountedStore>,
    },
    /// Asks a voter for the commands after `after` of the log that ends at
    /// `log`. One that doesn't hold that log doesn't answer.
    PartRequest {
        /// The position to start after.
        after: ExecutionPosition,
        /// The log's end.
        log: Place,
    },
    /// Part of the log that ends at `log`: `entries` come right after
    /// `after`. It proves nothing until what the asker holds reaches `log`'s
    /// digest, or the digest that the next part follows.
    Part {
        /// The log's end, as it was asked for.
        log: Place,
        /// The place that the part follows.
        after: Place,
        /// Whether the sender knows that the log is decided through this part (rule 6),
        /// and that the domain uses the log.
        decided: bool,
        /// The commands, in log order: all that is left, or as many as fit.
        entries: Vec<LogEntry>,
    },
}

/// The encoded discriminant of [`FrameMessage::PartRequest`].
const PART_REQUEST_INDEX: u8 = 6;

/// The encoded discriminant of [`FrameMessage::Part`].
const PART_INDEX: u8 = 7;

/// Whether a frame message is payload transfer, read from its first byte
/// (`crate::is_payload_transfer`).
pub(crate) fn is_part(index: Option<&u8>) -> bool {
    matches!(index, Some(&PART_REQUEST_INDEX | &PART_INDEX))
}

/// Whether there are positions for `count` commands after this one.
pub(super) fn ends(after: &ExecutionPosition, count: usize) -> bool {
    u64::try_from(count)
        .ok()
        .and_then(|n| after.get().checked_add(n))
        .is_some_and(|end| end <= ExecutionPosition::MAX.get())
}

impl FrameMessage {
    /// Whether what it says can be so at all, whatever the reader holds. A
    /// message that isn't is dropped.
    ///
    /// It doesn't check who sent it, or any digest.
    pub fn is_well_formed(&self) -> bool {
        match self {
            FrameMessage::Frame { after, entries, .. } => {
                !entries.is_empty() && ends(&after.position, entries.len())
            }
            FrameMessage::Part {
                log,
                after,
                entries,
                ..
            } => {
                !entries.is_empty()
                    && after.position < log.position
                    && u64::try_from(entries.len())
                        .is_ok_and(|n| n <= log.position.get() - after.position.get())
            }
            FrameMessage::Accepted { .. } => true,
            FrameMessage::Decided { start, through, .. } => *start <= through.position,
            FrameMessage::Ahead { first, digests, .. } => {
                *first != ExecutionPosition::ZERO
                    && !digests.is_empty()
                    && digests.len() <= MAX_TAIL
                    && ends(first, digests.len() - 1)
            }
            FrameMessage::Report {
                ballot,
                label,
                executed,
                heard,
                log,
                ..
            } => {
                super::voter::is_above(ballot, label)
                    && executed <= heard
                    && log.as_ref().is_none_or(|log| {
                        // Whoever has a log has executed all before it, and
                        // executes no more of it than it accepted.
                        log.start.can_precede(&log.accepted)
                            && log.start.position <= *executed
                            && *executed <= log.accepted.position
                            && log.tail.len() <= MAX_TAIL
                            && ends(&log.accepted.position, log.tail.len())
                    })
            }
            FrameMessage::Sync {
                ballot,
                source,
                start,
                through,
                ..
            } => super::voter::is_above(ballot, source) && start.can_precede(through),
            FrameMessage::PartRequest { after, log } => *after < log.position,
        }
    }
}
