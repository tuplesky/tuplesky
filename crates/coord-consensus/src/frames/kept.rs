//! The commands of a log with their bytes, but for those at its start that the voter
//! dropped from memory (TIP-0003 phase F5). Positions count from the log's start, as in
//! [`FrameLog`](super::FrameLog), which drops the same ones.
use alloc::vec::Vec;

use super::wire::LogEntry;

#[derive(Clone, Debug)]
pub(super) struct Kept {
    /// How many it dropped.
    gone: usize,
    entries: Vec<LogEntry>,
    /// About how many bytes `entries` take.
    bytes: usize,
}

/// About how many bytes the entry takes in a message.
pub(super) fn size(entry: &LogEntry) -> usize {
    match entry {
        LogEntry::Command(payload) => 512 + payload.logical.len(),
        LogEntry::Nothing(_) => 40,
    }
}

fn sizes(entries: &[LogEntry]) -> usize {
    entries.iter().map(size).sum()
}

impl Kept {
    /// What is after the first `gone` commands of a log.
    pub(super) fn after(gone: usize, entries: Vec<LogEntry>) -> Self {
        Kept {
            gone,
            bytes: sizes(&entries),
            entries,
        }
    }

    /// Where the log ends.
    pub(super) const fn end(&self) -> usize {
        self.gone + self.entries.len()
    }

    /// All that is kept.
    pub(super) fn all(&self) -> &[LogEntry] {
        &self.entries
    }

    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    /// The command that follows the first `at`.
    pub(super) fn get(&self, at: usize) -> Option<&LogEntry> {
        self.entries.get(at.checked_sub(self.gone)?)
    }

    /// The commands after the first `from`, through `end`. None of them if it does not
    /// have them all.
    pub(super) fn between(&self, from: usize, end: usize) -> &[LogEntry] {
        let from = from.checked_sub(self.gone);
        let range = from.and_then(|from| self.entries.get(from..end.checked_sub(self.gone)?));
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
        let keep = end.saturating_sub(self.gone).min(self.entries.len());
        self.bytes -= sizes(&self.entries[keep..]);
        self.entries.truncate(keep);
    }

    /// Drops the log's first `n` commands.
    pub(super) fn drop_first(&mut self, n: usize) {
        let more = n.saturating_sub(self.gone).min(self.entries.len());
        self.bytes -= sizes(&self.entries[..more]);
        self.entries.drain(..more);
        self.gone += more;
    }

    /// Takes all that it has, and leaves a log with nothing.
    pub(super) fn take(&mut self) -> Vec<LogEntry> {
        self.bytes = 0;
        self.gone = 0;
        core::mem::take(&mut self.entries)
    }
}
