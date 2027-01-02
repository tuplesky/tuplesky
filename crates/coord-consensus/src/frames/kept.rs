//! The commands of a log with their bytes, but for those at its start that the voter
//! dropped from memory (TIP-0003 phase F5). Positions count from the log's start, as in
//! [`FrameLog`](super::FrameLog), which drops the same ones.
use alloc::vec::Vec;

use coord_types::CommandId;
use coord_types::identity::Digest32;

use super::wire::LogEntry;

/// What is in the place of a dropped command. Nobody reads it.
const GONE: LogEntry = LogEntry::Nothing(CommandId(Digest32([0; 32])));

#[derive(Clone, Debug)]
pub(super) struct Kept {
    /// How many it dropped.
    gone: usize,
    /// The dropped ones come first in `entries`, without their payloads, until there are
    /// as many of them as of the others. So a drop takes no longer than what it drops.
    idle: usize,
    entries: Vec<LogEntry>,
    /// About how many bytes those that it kept take.
    bytes: usize,
}

/// About how many bytes the entry takes in a message.
pub(super) fn size(entry: &LogEntry) -> usize {
    match entry {
        LogEntry::Command(payload) => 512 + payload.logical.len(),
        LogEntry::Nothing(_) => 40,
    }
}

pub(super) fn sizes(entries: &[LogEntry]) -> usize {
    entries.iter().map(size).sum()
}

impl Kept {
    /// What is after the first `gone` commands of a log.
    pub(super) fn after(gone: usize, entries: Vec<LogEntry>) -> Self {
        Kept {
            gone,
            idle: 0,
            bytes: sizes(&entries),
            entries,
        }
    }

    /// Where the log ends.
    pub(super) const fn end(&self) -> usize {
        self.gone + (self.entries.len() - self.idle)
    }

    /// All that is kept.
    pub(super) fn all(&self) -> &[LogEntry] {
        &self.entries[self.idle..]
    }

    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    /// The command that follows the first `at`.
    pub(super) fn get(&self, at: usize) -> Option<&LogEntry> {
        self.all().get(at.checked_sub(self.gone)?)
    }

    /// The commands after the first `from`, through `end`. None of them if it does not
    /// have them all.
    pub(super) fn between(&self, from: usize, end: usize) -> &[LogEntry] {
        let from = from.checked_sub(self.gone);
        let range = from.and_then(|from| self.all().get(from..end.checked_sub(self.gone)?));
        range.unwrap_or_default()
    }

    /// The commands after the first `from`.
    pub(super) fn since(&self, from: usize) -> &[LogEntry] {
        self.between(from, self.end())
    }

    pub(super) fn push(&mut self, entry: LogEntry) {
        self.bytes += size(&entry);
        self.entries.push(entry);
    }

    pub(super) fn extend(&mut self, more: Vec<LogEntry>) {
        self.bytes += sizes(&more);
        self.entries.extend(more);
    }

    /// The log ends after its first `end` commands, which are no fewer than are gone.
    pub(super) fn cut(&mut self, end: usize) {
        let keep = end.saturating_sub(self.gone).min(self.all().len());
        self.bytes -= sizes(&self.all()[keep..]);
        self.entries.truncate(self.idle + keep);
    }

    /// Drops the log's first `n` commands.
    pub(super) fn drop_first(&mut self, n: usize) {
        let more = n.saturating_sub(self.gone).min(self.all().len());
        self.bytes -= sizes(&self.all()[..more]);
        for entry in &mut self.entries[self.idle..self.idle + more] {
            *entry = GONE;
        }
        self.gone += more;
        self.idle += more;
        if self.idle >= self.entries.len() - self.idle {
            self.entries.drain(..self.idle);
            self.idle = 0;
        }
    }

    /// Takes all that it has, and leaves a log with nothing.
    pub(super) fn take(&mut self) -> Vec<LogEntry> {
        self.bytes = 0;
        self.gone = 0;
        self.entries.drain(..self.idle);
        self.idle = 0;
        core::mem::take(&mut self.entries)
    }
}
