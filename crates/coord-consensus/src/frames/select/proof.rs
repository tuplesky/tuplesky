//! What a selection is, said with the reports.
#![allow(missing_docs)]

use vstd::prelude::*;

use super::super::voter::proof::above;
use super::*;
use coord_types::ids::{Ballot, ReplicaId};
use vstd::laws_cmp::obeys_cmp;
use vstd::std_specs::cmp::OrdSpec;

verus! {

pub open spec fn majority(said: Seq<Said>, voters: nat) -> bool {
    &&& forall|a: int| 0 <= a < said.len() ==> (#[trigger] said[a]).voter < voters
    &&& forall|a: int, b: int|
        0 <= a < b < said.len() ==> (#[trigger] said[a]).voter != (#[trigger] said[b]).voter
    &&& 2 * said.len() > voters
}

pub open spec fn one_epoch(said: Seq<Said>) -> bool {
    forall|a: int|
        0 <= a < said.len() ==> (#[trigger] said[a]).report.label.epoch
            == said[0].report.label.epoch
}

/// Its label is older, or the same and its accepted log no longer.
pub open spec fn not_past(this: Said, that: Said) -> bool {
    ||| above(that.report.label, this.report.label)
    ||| that.report.label == this.report.label && this.report.accepted <= that.report.accepted
}

pub open spec fn newest_longest(said: Seq<Said>, top: int) -> bool {
    &&& 0 <= top < said.len()
    &&& forall|a: int| 0 <= a < said.len() ==> not_past(#[trigger] said[a], said[top])
}

pub open spec fn length(report: Report) -> nat {
    (report.accepted + report.tail@.len()) as nat
}

/// Its digest after `n` entries, which are not fewer than it accepted.
pub open spec fn told(report: Report, n: int) -> Digest32 {
    if n == report.accepted {
        report.digest
    } else {
        report.tail@[n - report.accepted - 1]
    }
}

/// The report goes on from the longest accepted log with a tail, and is of a
/// member of its label's fast set.
pub open spec fn goes_on(said: Seq<Said>, top: int, fast: Seq<bool>, a: int) -> bool {
    let log = said[top].report;
    let report = said[a].report;
    &&& 0 <= a < said.len()
    &&& said[a].voter < fast.len()
    &&& fast[said[a].voter as int]
    &&& report.label == log.label
    &&& report.accepted <= log.accepted < length(report)
    &&& length(report) <= usize::MAX
    &&& told(report, log.accepted as int) == log.digest
}

pub open spec fn holds_whole(report: Report, found: Selection) -> bool {
    found.end == length(report) && found.digest == told(report, found.end as int)
}

/// Rule 8. The longest of those that go on, or the longest accepted log if none
/// does.
pub open spec fn selected(said: Seq<Said>, top: int, fast: Seq<bool>, found: Selection) -> bool {
    let log = said[top].report;
    if exists|a: int| #[trigger] goes_on(said, top, fast, a) {
        &&& goes_on(said, top, fast, found.holder as int)
        &&& holds_whole(said[found.holder as int].report, found)
        &&& forall|a: int| #[trigger]
            goes_on(said, top, fast, a) ==> length(said[a].report) <= found.end
    } else {
        found.holder == top && found.end == log.accepted && found.digest == log.digest
    }
}

/// Two leaders in the order of their ids.
proof fn lemma_leaders(a: ReplicaId, b: ReplicaId)
    ensures
        a.cmp_spec(&b) is Equal <==> a == b,
        a.cmp_spec(&b) is Greater <==> b.cmp_spec(&a) is Less,
        obeys_cmp::<ReplicaId>(),
{
    broadcast use coord_types::ids::proof::replica_id::lemma_ordered;

    reveal(vstd::laws_eq::obeys_eq_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    assert(obeys_cmp::<ReplicaId>());
}

pub proof fn lemma_not_above_itself(a: Ballot)
    ensures
        !above(a, a),
{
    lemma_leaders(a.leader, a.leader);
}

pub proof fn lemma_one_order(a: Ballot, b: Ballot)
    requires
        a.epoch == b.epoch,
    ensures
        above(a, b) || above(b, a) || a == b,
{
    lemma_leaders(a.leader, b.leader);
    lemma_leaders(b.leader, a.leader);
    broadcast use coord_types::ids::proof::replica_id::lemma_ordered;

    reveal(vstd::laws_eq::obeys_eq_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
}

pub proof fn lemma_not_past(a: Said, b: Said, c: Said)
    requires
        not_past(a, b),
        above(c.report.label, b.report.label) || (c.report.label == b.report.label
            && c.report.accepted > b.report.accepted),
    ensures
        not_past(a, c),
{
    lemma_leaders(a.report.label.leader, b.report.label.leader);
    lemma_leaders(b.report.label.leader, c.report.label.leader);
    broadcast use coord_types::ids::proof::replica_id::lemma_ordered;

    reveal(vstd::laws_eq::obeys_eq_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
}

/// As many voters as reports, so no more of these than of those.
pub proof fn lemma_no_more(said: Seq<Said>, voters: nat)
    requires
        forall|a: int| 0 <= a < said.len() ==> (#[trigger] said[a]).voter < voters,
        forall|a: int, b: int|
            0 <= a < b < said.len() ==> (#[trigger] said[a]).voter != (#[trigger] said[b]).voter,
    ensures
        said.len() <= voters,
{
    let who = said.map_values(|s: Said| s.voter as int);
    assert(who.no_duplicates());
    who.unique_seq_to_set();
    vstd::set_lib::lemma_int_range(0, voters as int);
    vstd::set_lib::lemma_len_subset(who.to_set(), vstd::set_lib::set_int_range(0, voters as int));
}

} // verus!
