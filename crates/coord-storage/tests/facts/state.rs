//! What a voter has, in a form that another voter's compares with.

use std::collections::BTreeMap;

use coord_journal_api::engine::JournalEngine;
use coord_storage::codecs::{decode_event, decode_event_key};
use coord_storage::compaction::{EVENTS_GC_FIELD, GC_COLLECTED_FIELD, HISTORY_GC_FIELD};
use coord_storage::intake::IntakeIndex;
use coord_storage::journaled::JournaledStore;
use coord_storage::kv_index::KvIndex;
use coord_storage::tails;
use coord_store_api::engine::{LocalEngine, OrderedRead, ScanRequest};
use coord_store_api::registry::{Collection, meta_fields};
use coord_types::ids::KvRevision;

use crate::commands::DOMAIN;

/// An event row: its place, and its bytes.
type Version = ((KvRevision, u32), Vec<u8>);

#[derive(Debug, Default, PartialEq)]
pub struct State {
    rows: Vec<(Collection, Vec<u8>, Vec<u8>)>,
    /// The versions of each key from the newest at the floor on.
    events: BTreeMap<Vec<u8>, Vec<Version>>,
}

impl State {
    /// Everything that `store` has and that no compaction may have touched.
    pub fn of<J: JournalEngine, E: LocalEngine>(store: &JournaledStore<J, E>) -> State {
        let reader = store.reader(DOMAIN).unwrap();
        let gated = reader.recovery_snapshot().unwrap();
        let (floor, _) = reader.kv_floors();
        let view = gated.view();
        // The indexes in memory are those of the rows, whatever compaction did.
        let index = gated.with_kv_index(KvIndex::clone).unwrap();
        assert!(index == KvIndex::build(view).unwrap());
        let at = gated.meta().stamp.journal_seq().get();
        assert!(reader.intake_index() == IntakeIndex::build(view, at).unwrap());
        let mut state = State::default();
        for collection in Collection::ALL {
            for (key, value) in rows(view, collection) {
                match collection {
                    Collection::EventsV1 => {
                        let event = decode_event(&value).unwrap();
                        let versions = state.events.entry(event.key).or_default();
                        versions.push((decode_event_key(&key).unwrap(), value));
                    }
                    Collection::MetaV1 if of_this_voter(&key) => {}
                    // How far the tails are kept: a place in the journal too.
                    Collection::ProtocolV1 if key == tails::kept_key() => {}
                    _ => state.rows.push((collection, key, value)),
                }
            }
        }
        // What compaction takes under the floor, a voter may still have: what a
        // later version at the floor replaced, and a deletion.
        for versions in state.events.values_mut() {
            let at = versions.partition_point(|((revision, _), _)| *revision <= floor);
            versions.drain(..at.saturating_sub(1));
            let deleted = |value: &[u8]| decode_event(value).unwrap().entry.is_none();
            if at > 0 && deleted(&versions[0].1) {
                versions.remove(0);
            }
        }
        state.events.retain(|_, versions| !versions.is_empty());
        state
    }
}

/// The fields that name a place in the voter's own journal, or how far its
/// compaction got.
fn of_this_voter(field: &[u8]) -> bool {
    [
        meta_fields::APPLIED_STAMP,
        meta_fields::TAILS_THROUGH,
        HISTORY_GC_FIELD,
        EVENTS_GC_FIELD,
        GC_COLLECTED_FIELD,
    ]
    .contains(&field)
}

/// Two voters' states are the same, or this says where they first differ.
pub fn assert_same(found: &State, expected: &State, context: &str) {
    let rows = found.rows.iter().zip(&expected.rows).find(|(a, b)| a != b);
    assert_eq!(rows, None, "{context}");
    assert_eq!(found.rows.len(), expected.rows.len(), "{context}");
    for (key, versions) in &expected.events {
        let name = |(at, _): &((KvRevision, u32), Vec<u8>)| *at;
        let names = |v: &Vec<_>| v.iter().map(name).collect::<Vec<_>>();
        let at = found.events.get(key);
        assert_eq!(at.map(names), Some(names(versions)), "{context}: {key:?}");
        assert!(at == Some(versions), "{context}: an event of {key:?}");
    }
    assert!(found == expected, "{context}");
}

fn rows<V: OrderedRead>(view: &V, collection: Collection) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    loop {
        let request = ScanRequest {
            resume_after: out.last().map(|(key, _)| key.clone()),
            ..ScanRequest::all(256, 1 << 20)
        };
        let page = view.scan_page(collection.id(), &request).unwrap();
        out.extend(page.rows.into_iter().map(|row| (row.key, row.value)));
        if page.exhausted {
            return out;
        }
    }
}
