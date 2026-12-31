//! A voter's rows as its store keeps them: by key, and the entries rows of what it
//! executed apart from them, once its log row says that they go
//! (`coord-storage/src/intake.rs`).
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};

use coord_consensus::frames::rows::{
    ENTRIES_TAG, EntriesRowV1, LOG_TAG, LogRowV1, Restored, decode_entries, decode_log,
    entries_key, entries_position, executed_rows, restore, staged_position,
};
use coord_consensus::frames::wire::LogEntry;
use coord_core::effect::StoreUpdate;
use coord_types::ids::ExecutionPosition;

pub type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Default)]
pub struct Disk {
    rows: Rows,
    /// By the position that each follows.
    history: BTreeMap<ExecutionPosition, EntriesRowV1>,
}

impl Deref for Disk {
    type Target = Rows;

    fn deref(&self) -> &Rows {
        &self.rows
    }
}

impl DerefMut for Disk {
    fn deref_mut(&mut self) -> &mut Rows {
        &mut self.rows
    }
}

impl Disk {
    pub fn new() -> Self {
        Disk::default()
    }

    pub fn write(&mut self, update: StoreUpdate) {
        let StoreUpdate { key, value, .. } = update;
        let Some(value) = value else {
            self.rows.remove(&key);
            return;
        };
        if key.len() == 9
            && key[8] == LOG_TAG
            && let Some(before) = self.rows.get(&key)
        {
            let (before, now) = (decode_log(before).unwrap(), decode_log(&value).unwrap());
            let read = |key: &[u8]| Ok(self.rows.get(key).cloned());
            for (after, row) in executed_rows(&before, &now, read).unwrap() {
                self.rows.remove(&entries_key(now.label.epoch, after));
                self.history.insert(after, decode_entries(&row).unwrap());
            }
        }
        self.rows.insert(key, value);
    }

    /// Its entries rows, with the position that each follows.
    pub fn entries_rows(&self) -> impl Iterator<Item = (ExecutionPosition, EntriesRowV1)> + '_ {
        let rows = self.rows.iter().filter(|(key, _)| key[8] == ENTRIES_TAG);
        rows.map(|(key, value)| {
            let after = entries_position(key).unwrap();
            (after, decode_entries(value).unwrap())
        })
    }

    /// The row that has the command after `position`, wherever it is.
    pub fn log_row(
        &self,
        position: ExecutionPosition,
    ) -> Option<(ExecutionPosition, EntriesRowV1)> {
        let old = self.history.range(..=position).next_back();
        let old = old.map(|(after, row)| (*after, row.clone()));
        let covers = |(after, row): &(ExecutionPosition, EntriesRowV1)| {
            *after <= position && position.get() - after.get() < row.entries.len() as u64
        };
        old.filter(covers)
            .or_else(|| self.entries_rows().find(covers))
    }

    /// The first `count` commands of its log, of which it moved some at least.
    pub fn first(&self, count: usize) -> Vec<LogEntry> {
        let mut log: Vec<LogEntry> = Vec::new();
        let old = self.history.values().cloned();
        for row in old.chain(self.entries_rows().map(|(_, row)| row)) {
            if log.len() >= count {
                break;
            }
            log.extend(row.entries);
        }
        log.truncate(count);
        assert_eq!(log.len(), count, "the store has not what the voter dropped");
        log
    }

    /// The log that a voter would have which restarts now.
    pub fn restored(&self, row: &LogRowV1) -> Restored {
        let staged = self.rows.iter().filter_map(|(key, value)| {
            let (ballot, after) = staged_position(key)?;
            (ballot == row.label).then(|| (after, decode_entries(value).unwrap()))
        });
        restore(row, self.entries_rows(), staged).unwrap()
    }
}
