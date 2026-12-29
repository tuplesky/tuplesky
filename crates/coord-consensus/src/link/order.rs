//! Why the code's order check never drops a command that may have been decided
//! fast: what it reads ([`Board`]) stands for what the model's reads
//! ([`crate::system::check`]), and no pass of that drops the command.
//!
//! A pass of the code's check lets a command pass where one of the model's may,
//! and finds that it fails where one of the model's may. What the code reads
//! of the keys and of a member's records is what the model takes as excused.
use coord_types::{Ballot, CommandId};
use vstd::prelude::*;

use super::*;
use crate::quorum::FastQuorumClass;
use crate::quorum::proof::Policy;
use crate::recovery::fast::*;
use crate::recovery::order::proof::*;
use crate::recovery::proof::*;
use crate::system::check as c;
use crate::system::growth::lemma_chosen_open;
use crate::system::kept::*;

verus! {

broadcast use {crate::recovery::proof::laws, Set::lemma_map_contains};

/// The reports give this for `k`, and nothing is committed on the candidate's
/// word where a report has the command: that comes later
/// (`theorem_what_ran_is_committed_in_a_step`).
pub open spec fn picks(cfg: m::Config, r: m::Reading, k: m::Cmd, e: Option<m::Entry>) -> bool {
    &&& e matches Some(e) && (e.commit ==> r.committed(k) || !r.accepted(k))
    &&& r.entry(cfg, k, e)
}

/// What a selection has of the reports before any vote counts.
pub open spec fn picked(cfg: m::Config, r: m::Reading) -> m::Selection {
    m::Selection {
        entries: |k: m::Cmd|
            if r.carries(k) {
                choose|e: Option<m::Entry>| picks(cfg, r, k, e)
            } else {
                None
            },
        again: |k: m::Cmd| false,
        nothing: |k: m::Cmd| false,
    }
}

/// The selection may take the item from the report of `v`.
pub open spec fn copied(r: m::Reading, v: m::Voter, i: m::Item) -> bool {
    (r.commit_copy(v, i.cmd) || r.accept_copy(v, i.cmd)) && (r.of(v).what)(i.cmd) == i.what
}

/// ... from some report, or it is the candidate's own decision.
pub open spec fn vouched(r: m::Reading, i: m::Item) -> bool {
    ||| exists|v: m::Voter| #[trigger] copied(r, v, i)
    ||| r.who.has(i.cmd) && r.own(i.cmd, i.what)
}

/// The source has it for good.
proof fn lemma_vouched_fixed(cfg: m::Config, t: m::World, x: Choice, i: m::Item)
    requires
        x.asks(cfg, t),
        vouched(x.r, i),
    ensures
        fixed(x.from(t), i),
{
    let k = i.cmd;
    let l = (cfg.leader)(x.b);
    lemma_source(cfg, t, x);
    if exists|v: m::Voter| #[trigger] copied(x.r, v, i) {
        let v = choose|v: m::Voter| #[trigger] copied(x.r, v, i);
        lemma_report(cfg, t, x, v);
        assert(report_entry_ok(cfg, t, v, x.r.of(v), k));
        if x.r.commit_copy(v, k) {
            lemma_grounded_decided(cfg, t, i);
            lemma_decided_fixed(cfg, t, x, i);
        } else {
            assert(ballot_ok(cfg, t, x.r.source));
            assert(entry_ok(cfg, t, x.r.source, k));
        }
    } else {
        lemma_executed_rows(cfg, t, l);
        assert(voter_ok(cfg, t, l));
        assert(record_ok(cfg, t, l, k));
        if m::runs(x.r.who.exec, k) {
            let j = choose|j: int| 0 <= j < x.r.who.exec.len() && x.r.who.exec[j] == i;
            lemma_grounded_in(cfg, t, x.r.who.exec, j);
        }
        lemma_grounded_decided(cfg, t, i);
        lemma_decided_fixed(cfg, t, x, i);
    }
}

/// All that vouch for a command do so for one thing.
pub proof fn lemma_one_vouched(cfg: m::Config, t: m::World, x: Choice, a: m::Item, b: m::Item)
    requires
        x.asks(cfg, t),
        vouched(x.r, a),
        vouched(x.r, b),
        a.cmd == b.cmd,
    ensures
        a == b,
{
    lemma_source(cfg, t, x);
    lemma_vouched_fixed(cfg, t, x, a);
    lemma_vouched_fixed(cfg, t, x, b);
    lemma_pinned(cfg, t, x.r.source, a, b);
}

/// The selection has what is picked, and whatever else.
pub open spec fn has_picked(cfg: m::Config, x: Choice) -> bool {
    forall|k: m::Cmd|
        x.r.carries(k) ==> #[trigger] (x.s.entries)(k) == (picked(cfg, x.r).entries)(k)
}

/// What is picked are entries that the reports give.
pub proof fn lemma_picked(cfg: m::Config, x: Choice, k: m::Cmd)
    requires
        has_picked(cfg, x),
    ensures
        x.r.carries(k) ==> picks(cfg, x.r, k, (x.s.entries)(k)),
        x.r.carries(k) ==> vouched(x.r, m::Item { cmd: k, what: (x.s.entries)(k)->Some_0.what }),
{
    let r = x.r;
    if r.carries(k) {
        let e = if r.committed(k) {
            let v = choose|v: m::Voter| #[trigger] r.commit_copy(v, k);
            m::Entry { commit: true, what: (r.of(v).what)(k) }
        } else if r.accepted(k) {
            let v = choose|v: m::Voter| #[trigger] r.accept_copy(v, k);
            m::Entry { commit: false, what: (r.of(v).what)(k) }
        } else if m::runs(r.who.exec, k) {
            let j = choose|j: int| 0 <= j < r.who.exec.len() && (#[trigger] r.who.exec[j]).cmd == k;
            assert(r.who.exec[j] == m::Item { cmd: k, what: r.who.exec[j].what });
            m::Entry { commit: true, what: r.who.exec[j].what }
        } else {
            m::Entry { commit: true, what: (r.who.rec)(k).what }
        };
        assert(picks(cfg, r, k, Some(e)));
        let some = (x.s.entries)(k);
        assert(picks(cfg, r, k, some));
        let i = m::Item { cmd: k, what: some->Some_0.what };
        if r.committed(k) {
            let v = choose|v: m::Voter| #[trigger]
                r.commit_copy(v, k) && (r.of(v).what)(k) == i.what;
            assert(copied(r, v, i));
        } else if r.accepted(k) {
            let v = choose|v: m::Voter| #[trigger]
                r.accept_copy(v, k) && (r.of(v).what)(k) == i.what;
            assert(copied(r, v, i));
        }
    }
}

/// The reports that the code reads and what it takes of them before any vote
/// counts, and the model's reading of the same.
pub ghost struct Reads {
    pub n: Names,
    pub cfg: m::Config,
    pub t: m::World,
    pub x: Choice,
    pub reports: Seq<RecoveryReport>,
    pub source: Ballot,
    pub entries: Entries,
}

impl Reads {
    #[verifier::prophetic]
    pub open spec fn ok<D: CandidateDecisions>(self, who: &D) -> bool {
        &&& self.n.asks(self.cfg, self.t, self.x, who, self.reports, self.source)
        &&& has_picked(self.cfg, self.x)
        &&& carries_no_votes(who, copies(self.reports), self.source, self.entries)
        &&& carries_all(who, copies(self.reports), self.source, self.entries)
    }

    pub open spec fn cmd(self, c: CommandId) -> m::Cmd {
        (self.n.command)(c)
    }

    /// Report `i` as the model has it.
    pub open spec fn voter(self, i: int) -> m::Voter {
        (self.n.replica)(self.reports[i].replica)
    }

    // ---- What a report says ----
    /// An entry of report `i`.
    pub proof fn lemma_says<D: CandidateDecisions>(self, who: &D, i: int, e: ReportEntry)
        requires
            self.ok(who),
            0 <= i < self.reports.len(),
            self.reports[i].entries@.contains(e),
        ensures
            self.x.r.q.contains(self.voter(i)),
            self.n.entry(
                e,
                self.x.r.of(self.voter(i)),
                (self.t.b(self.x.r.of(self.voter(i)).sync).path)(
                    self.voter(i),
                    self.cmd(e.command),
                ),
            ),
            copies(self.reports).contains((self.reports[i], e)),
            self.x.r.held(self.cmd(e.command)),
    {
        lemma_copies(self.reports);
        assert(self.reports.contains(self.reports[i]));
        assert(reported(self.reports, (self.reports[i], e)));
        assert(!((self.x.r.of(self.voter(i)).ph)((self.n.command)(e.command)) is None));
    }

    /// Whatever a report of the model has, the code's has.
    pub proof fn lemma_lists<D: CandidateDecisions>(self, who: &D, v: m::Voter, k: m::Cmd) -> (of: (
        int,
        ReportEntry,
    ))
        requires
            self.ok(who),
            self.x.r.q.contains(v),
            !((self.x.r.of(v).ph)(k) is None),
        ensures
            0 <= of.0 < self.reports.len(),
            self.voter(of.0) == v,
            self.reports[of.0].entries@.contains(of.1),
            self.cmd(of.1.command) == k,
    {
        let r = choose|r: RecoveryReport| #[trigger]
            self.reports.contains(r) && (self.n.replica)(r.replica) == v;
        let e = choose|e: ReportEntry| #[trigger]
            r.entries@.contains(e) && (self.n.command)(e.command) == k;
        let i = choose|i: int| 0 <= i < self.reports.len() && self.reports[i] == r;
        (i, e)
    }

    // ---- What the selection has ----
    /// The entries before any vote counts are the model's.
    pub proof fn lemma_entries<D: CandidateDecisions>(self, who: &D, c: CommandId)
        requires
            self.ok(who),
        ensures
            self.entries.contains_key(c) == self.x.r.carries(self.cmd(c)),
            self.entries.contains_key(c) ==> self.n.commands(
                self.entries[c].deps@.to_set(),
                (self.x.s.entries)(self.cmd(c))->Some_0.what.deps,
            ),
    {
        let Reads { n, cfg, t, x, reports, source, entries } = self;
        let k = self.cmd(c);
        lemma_copies(reports);
        if x.r.carries(k) {
            let v = if x.r.committed(k) {
                choose|v: m::Voter| #[trigger] x.r.commit_copy(v, k)
            } else if x.r.accepted(k) {
                choose|v: m::Voter| #[trigger] x.r.accept_copy(v, k)
            } else {
                choose|v: m::Voter| #[trigger] x.r.q.contains(v) && !((x.r.of(v).ph)(k) is None)
            };
            let (i, e) = self.lemma_lists(who, v, k);
            self.lemma_says(who, i, e);
            let copy = (reports[i], e);
            assert(copies(reports).contains(copy));
            assert(reports.contains(reports[i]));
            if !entries.contains_key(c) {
                assert(says(who, c, Executed::No));
                assert(x.r.who.has((n.command)(c)) ==> x.r.committed(k));
                assert(at_most(reports[i].committed_ballot, source));
                lemma_ballots(reports[i].committed_ballot, source, reports[i].committed_ballot);
                assert(binds(copy, source));
            }
        }
        if entries.contains_key(c) {
            let entry = entries[c];
            let what = if from_copies(copies(reports), source, c, entry) {
                let copy = choose|copy: Copy| #[trigger]
                    copies(reports).contains(copy) && binds(copy, source) && copy.1.command == c
                        && entry.deps@.to_set() == copy.1.deps@.to_set();
                assert(reported(reports, copy));
                let i = choose|i: int| 0 <= i < reports.len() && reports[i] == copy.0;
                let v = self.voter(i);
                self.lemma_says(who, i, copy.1);
                let what = (x.r.of(v).what)(k);
                assert(copied(x.r, v, m::Item { cmd: k, what }));
                assert(x.r.committed(k) || x.r.accepted(k));
                what
            } else {
                let admission = entry.admission;
                assert(says(who, c, Executed::With { deps: entry.deps@.to_set(), admission }));
                let what = choose|what: m::What| #[trigger]
                    x.r.own((n.command)(c), what) && n.is(entry.deps@.to_set(), admission->0, what);
                assert(x.r.who.has((n.command)(c))) by {
                    if !x.r.who.has((n.command)(c)) {
                        assert(says(who, c, Executed::No));
                    }
                }
                let copy = choose|copy: Copy| #[trigger]
                    copies(reports).contains(copy) && copy.1.command == c;
                assert(reported(reports, copy));
                let i = choose|i: int| 0 <= i < reports.len() && reports[i] == copy.0;
                self.lemma_says(who, i, copy.1);
                assert(x.r.held(k) && x.r.carried(k));
                what
            };
            assert(vouched(x.r, m::Item { cmd: k, what }));
            assert(x.r.carries(k));
            lemma_picked(cfg, x, k);
            lemma_one_vouched(
                cfg,
                t,
                x,
                m::Item { cmd: k, what },
                m::Item { cmd: k, what: (x.s.entries)(k)->Some_0.what },
            );
        }
    }

    /// Whatever the reports have for sure is an entry.
    pub proof fn lemma_carried_named<D: CandidateDecisions>(self, who: &D, k: m::Cmd) -> (c:
        CommandId)
        requires
            self.ok(who),
            self.x.r.carries(k),
        ensures
            self.cmd(c) == k,
            self.entries.contains_key(c),
    {
        let r = self.x.r;
        let v = if r.committed(k) {
            choose|v: m::Voter| #[trigger] r.commit_copy(v, k)
        } else if r.accepted(k) {
            choose|v: m::Voter| #[trigger] r.accept_copy(v, k)
        } else {
            choose|v: m::Voter| #[trigger] r.q.contains(v) && !((r.of(v).ph)(k) is None)
        };
        let (i, e) = self.lemma_lists(who, v, k);
        self.lemma_entries(who, e.command);
        e.command
    }

    /// An entry before any vote counts is at the model's phase and names its
    /// facts.
    pub proof fn lemma_same<D: CandidateDecisions>(self, who: &D, c: CommandId)
        requires
            self.ok(who),
            self.entries.contains_key(c),
        ensures
            ({
                let e = (self.x.s.entries)(self.cmd(c))->Some_0;
                &&& e.commit == (self.entries[c].phase == Phase::Commit)
                &&& self.entries[c].admission matches Some(facts) ==> (self.n.facts)(facts)
                    == e.what.facts
            }),
    {
        let Reads { n, cfg, t, x, reports, source, entries } = self;
        let k = self.cmd(c);
        let entry = entries[c];
        let read = copies(reports);
        let i = m::Item { cmd: k, what: (x.s.entries)(k)->Some_0.what };
        lemma_copies(reports);
        self.lemma_entries(who, c);
        lemma_picked(cfg, x, k);
        if from_copies(read, source, c, entry) {
            let copy = choose|copy: Copy| #[trigger]
                read.contains(copy) && binds(copy, source) && copy.1.command == c
                    && entry.deps@.to_set() == copy.1.deps@.to_set();
            let what = self.lemma_copied(who, copy);
            if entry.admission is Some {
                let copy = choose|copy: Copy| #[trigger]
                    read.contains(copy) && binds(copy, source) && copy.1.command == c
                        && copy.1.admission == entry.admission;
                let what = self.lemma_copied(who, copy);
                lemma_one_vouched(cfg, t, x, m::Item { cmd: k, what }, i);
            }
            if entry.phase == Phase::Commit {
                let copy = choose|copy: Copy| #[trigger]
                    read.contains(copy) && copy.1.command == c && committed(copy.1.phase);
                let what = self.lemma_copied(who, copy);
            }
        } else {
            let admission = entry.admission;
            assert(says(who, c, Executed::With { deps: entry.deps@.to_set(), admission }));
            let what = choose|what: m::What| #[trigger]
                x.r.own((n.command)(c), what) && n.is(entry.deps@.to_set(), admission->0, what);
            assert(x.r.who.has((n.command)(c))) by {
                if !x.r.who.has((n.command)(c)) {
                    assert(says(who, c, Executed::No));
                }
            }
            assert(vouched(x.r, m::Item { cmd: k, what }));
            lemma_one_vouched(cfg, t, x, m::Item { cmd: k, what }, i);
        }
        if x.r.committed(k) || x.r.accepted(k) {
            let v = if x.r.committed(k) {
                choose|v: m::Voter| #[trigger] x.r.commit_copy(v, k)
            } else {
                choose|v: m::Voter| #[trigger] x.r.accept_copy(v, k)
            };
            let (j, e) = self.lemma_lists(who, v, k);
            self.lemma_says(who, j, e);
            self.lemma_at_source(who, j);
            let copy = (reports[j], e);
            assert(read.contains(copy) && binds(copy, source));
            assert(carries(entry, copy.1));
            assert(from_copies(read, source, c, entry));
        }
    }

    /// A copy that the selection takes, as the model has it.
    pub proof fn lemma_copied<D: CandidateDecisions>(self, who: &D, copy: Copy) -> (what: m::What)
        requires
            self.ok(who),
            copies(self.reports).contains(copy),
            binds(copy, self.source),
        ensures
            vouched(self.x.r, m::Item { cmd: self.cmd(copy.1.command), what }),
            copy.1.admission matches Some(facts) ==> (self.n.facts)(facts) == what.facts,
            if committed(copy.1.phase) {
                self.x.r.committed(self.cmd(copy.1.command))
            } else {
                self.x.r.accepted(self.cmd(copy.1.command))
            },
    {
        lemma_copies(self.reports);
        assert(reported(self.reports, copy));
        let j = choose|j: int| 0 <= j < self.reports.len() && self.reports[j] == copy.0;
        let v = self.voter(j);
        let k = self.cmd(copy.1.command);
        self.lemma_says(who, j, copy.1);
        let what = (self.x.r.of(v).what)(k);
        assert(copied(self.x.r, v, m::Item { cmd: k, what }));
        assert(if committed(copy.1.phase) {
            self.x.r.commit_copy(v, k)
        } else {
            self.x.r.accept_copy(v, k)
        });
        what
    }

    /// Which reports are from the source.
    pub proof fn lemma_at_source<D: CandidateDecisions>(self, who: &D, i: int)
        requires
            self.ok(who),
            0 <= i < self.reports.len(),
        ensures
            self.x.r.q.contains(self.voter(i)),
            (self.reports[i].committed_ballot == self.source) == (self.x.r.of(self.voter(i)).sync
                == self.x.r.source),
    {
        let r = self.reports[i];
        assert(self.reports.contains(r));
        lemma_ballots(r.committed_ballot, self.source, r.committed_ballot);
        assert(at_most(r.committed_ballot, self.source));
        assert(at_most(self.source, r.committed_ballot) <==> (self.n.ballot)(self.source) <= (
        self.n.ballot)(r.committed_ballot));
    }
}

/// The key is among them.
pub open spec fn names_key(keys: Seq<Vec<u8>>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < keys.len() && #[trigger] keys[i]@ == key
}

/// The entry names no keys, or this one.
pub open spec fn on_key(entry: SyncEntry, key: Seq<u8>) -> bool {
    entry.paths@.len() > 0 ==> exists|i: int|
        0 <= i < entry.paths@.len() && #[trigger] entry.paths@[i].0@ == key
}

/// An order check of the code, and the model's of the same reports.
pub ghost struct OrderCheck<'a> {
    pub n: Names,
    pub cfg: m::Config,
    pub t: m::World,
    pub x: Choice,
    pub reports: Seq<RecoveryReport>,
    pub source: Ballot,
    /// The configuration of the source ballot.
    pub at: Policy,
    pub board: Board<'a>,
}

impl Names {
    /// The rule reads the source ballot's own fast set, under C2, the class
    /// of every ballot that a voter runs.
    pub open spec fn reads_fast_set(
        self,
        cfg: m::Config,
        rule: FastRule<'_>,
        source: m::Ballot,
    ) -> bool {
        rule.source() matches Some(at) ==> at.class == FastQuorumClass::C2 && forall|r: ReplicaId|
         #[trigger]
            at.fast_set.contains(r) <==> (cfg.fast)(source).contains((self.replica)(r))
    }
}

impl<'a> OrderCheck<'a> {
    #[verifier::prophetic]
    pub open spec fn ok<D: CandidateDecisions>(self, who: &D) -> bool {
        let OrderCheck { n, cfg, t, x, reports, source, at, board } = self;
        &&& self.reads().ok(who)
        &&& at.class == FastQuorumClass::C2
        &&& forall|r: ReplicaId| #[trigger]
            at.fast_set.contains(r) <==> (cfg.fast)(x.r.source).contains((n.replica)(r))
        &&& reads_records(reports, board.records)
        &&& board.told_by(who)
        &&& finds_votes(who, reports, source, at, board.entries, entries_of(board.candidates))
        &&& all_voted(reports, source, at, board.records, board.candidates)
        &&& of_one_report(board.candidates)
        &&& forall|c: CommandId| #[trigger]
            board.candidates.contains_key(c) ==> !board.entries.contains_key(c) && denies(who, c)
    }

    pub open spec fn reads(self) -> Reads {
        let OrderCheck { n, cfg, t, x, reports, source, board, .. } = self;
        Reads { n, cfg, t, x, reports, source, entries: board.entries }
    }

    /// What the model's check reads.
    pub open spec fn twin(self) -> c::Board {
        self.x.read(self.cfg, self.t, self.excused())
    }

    /// The report that the candidates are of.
    pub open spec fn member(self) -> int {
        self.board.candidates[choose|c: CommandId| #[trigger]
            self.board.candidates.contains_key(c)].1
    }

    /// What the reports say of the entry `a` speaks against no candidate: the
    /// member has it without its keys, or doesn't have it and its evidence is
    /// a report's from below the source, or the entry is not on the key.
    pub open spec fn excuses(self, a: CommandId) -> bool {
        let records = self.board.records[self.member()];
        if records.contains_key(a) {
            !names_key(records[a].keys@, self.n.key)
        } else {
            self.board.from_below.contains(a) || !on_key(self.board.entries[a], self.n.key)
        }
    }

    /// ... in the model.
    pub open spec fn excused(self) -> spec_fn(m::Cmd) -> bool {
        |k: m::Cmd|
            exists|a: CommandId| #[trigger]
                self.board.entries.contains_key(a) && self.cmd(a) == k && self.excuses(a)
    }

    pub open spec fn cmd(self, c: CommandId) -> m::Cmd {
        (self.n.command)(c)
    }

    /// What the model's check keeps, where the code's keeps `kept`.
    pub open spec fn image(self, kept: Set<CommandId>) -> Set<m::Cmd> {
        kept.map(self.n.command)
    }

    /// Report `i` as the model has it.
    pub open spec fn voter(self, i: int) -> m::Voter {
        (self.n.replica)(self.reports[i].replica)
    }

    // ---- What a report says ----
    /// An entry of report `i`.
    proof fn lemma_says<D: CandidateDecisions>(self, who: &D, i: int, e: ReportEntry)
        requires
            self.ok(who),
            0 <= i < self.reports.len(),
            self.reports[i].entries@.contains(e),
        ensures
            self.x.r.q.contains(self.voter(i)),
            self.n.entry(
                e,
                self.x.r.of(self.voter(i)),
                (self.t.b(self.x.r.of(self.voter(i)).sync).path)(
                    self.voter(i),
                    self.cmd(e.command),
                ),
            ),
            copies(self.reports).contains((self.reports[i], e)),
            self.board.records[i].contains_key(e.command),
            self.x.r.held(self.cmd(e.command)),
    {
        self.reads().lemma_says(who, i, e);
    }

    /// A member that may have voted, in the code and in the model.
    proof fn lemma_member<D: CandidateDecisions>(self, who: &D, i: int)
        requires
            self.ok(who),
            0 <= i < self.reports.len(),
        ensures
            may_have_voted(self.at, self.source, self.reports[i]) == self.x.r.voter(
                self.cfg,
                self.voter(i),
            ),
    {
        let r = self.reports[i];
        assert(self.reports.contains(r));
        lemma_ballots(r.committed_ballot, self.source, r.committed_ballot);
        assert(at_most(r.committed_ballot, self.source));
        assert(at_most(self.source, r.committed_ballot) <==> (self.n.ballot)(self.source) <= (
        self.n.ballot)(r.committed_ballot));
    }

    // ---- The candidates ----
    /// What the member's record has the candidate as.
    pub open spec fn voted_as(self, c: CommandId) -> m::What {
        (self.x.r.of(self.voter(self.board.candidates[c].1)).what)(self.cmd(c))
    }

    /// Whatever two commands stand for one are one, and so are their facts.
    proof fn lemma_one_what<D: CandidateDecisions>(
        self,
        who: &D,
        a: Seq<CommandId>,
        b: Seq<CommandId>,
        facts: Digest32,
        x: m::What,
        y: m::What,
    )
        requires
            self.ok(who),
            a.to_set() == b.to_set(),
            self.n.commands(a.to_set(), x.deps),
            self.n.commands(b.to_set(), y.deps),
            (self.n.facts)(facts) == x.facts,
            (self.n.facts)(facts) == y.facts,
        ensures
            x == y,
    {
        assert forall|k: m::Cmd| x.deps.contains(k) == y.deps.contains(k) by {
            if x.deps.contains(k) {
                let d = choose|d: CommandId| #[trigger]
                    a.to_set().contains(d) && (self.n.command)(d) == k;
                assert(b.to_set().contains(d));
            }
            if y.deps.contains(k) {
                let d = choose|d: CommandId| #[trigger]
                    b.to_set().contains(d) && (self.n.command)(d) == k;
                assert(a.to_set().contains(d));
            }
        }
        assert(x.deps =~= y.deps);
    }

    /// Each candidate is one of the model's.
    pub proof fn lemma_candidate<D: CandidateDecisions>(self, who: &D, c: CommandId)
        requires
            self.ok(who),
            self.board.candidates.contains_key(c),
        ensures
            self.x.r.candidate(self.cfg, self.cmd(c), self.voted_as(c)),
            self.n.commands(self.board.candidates[c].0.deps@.to_set(), self.voted_as(c).deps),
            forall|what: m::What| #[trigger]
                self.x.r.candidate(self.cfg, self.cmd(c), what) ==> what == self.voted_as(c),
    {
        let OrderCheck { n, cfg, t, x, reports, source, at, board } = self;
        let k = self.cmd(c);
        let (e, i) = board.candidates[c];
        let what = self.voted_as(c);
        self.reads().lemma_entries(who, c);
        self.lemma_says(who, i, *e);
        self.lemma_member(who, i);
        assert(x.r.voter(cfg, self.voter(i)));
        assert(denies(who, c) == !x.r.who.has((n.command)(c)));
        assert forall|v: m::Voter| #[trigger] x.r.voter(cfg, v) implies (x.r.of(v).vote)(k) && (
        x.r.of(v).what)(k) == what by {
            let r = choose|r: RecoveryReport| #[trigger]
                reports.contains(r) && (n.replica)(r.replica) == v;
            let j = choose|j: int| 0 <= j < reports.len() && reports[j] == r;
            self.lemma_member(who, j);
            assert(board.records[j].contains_key(c));
            let other = *board.records[j][c];
            self.lemma_says(who, j, other);
            assert(votes_fast(other));
            self.lemma_one_what(
                who,
                e.deps@,
                other.deps@,
                e.admission->0,
                what,
                (x.r.of(v).what)(k),
            );
        }
    }

    /// ... under the same facts, once it is adopted.
    pub proof fn lemma_facts<D: CandidateDecisions>(self, who: &D, c: CommandId)
        requires
            self.ok(who),
            self.board.candidates.contains_key(c),
        ensures
            self.board.candidates[c].0.admission matches Some(facts) ==> (self.n.facts)(facts)
                == self.voted_as(c).facts,
    {
        let (e, i) = self.board.candidates[c];
        self.lemma_says(who, i, *e);
    }

    /// The selection has the command, in the code as in the model.
    proof fn lemma_selected<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
        ensures
            self.board.selected(kept, c) == self.twin().selected(self.image(kept), self.cmd(c)),
    {
        self.reads().lemma_entries(who, c);
        assert(self.image(kept).contains((self.n.command)(c)) == kept.contains(c)) by {
            if self.image(kept).contains((self.n.command)(c)) {
                let a = choose|a: CommandId|
                    kept.contains(a) && (self.n.command)(c) == #[trigger] (self.n.command)(a);
                assert(a == c);
            }
        }
    }

    /// ... and has it wait on the same commands.
    proof fn lemma_leads<D: CandidateDecisions>(self, who: &D, kept: Set<CommandId>, c: CommandId)
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            self.board.selected(kept, c),
        ensures
            self.board.selection(kept)(c) is Some,
            forall|d: CommandId| #[trigger]
                self.board.selection(kept)(c)->0.contains(d) <==> self.twin().leads(
                    self.image(kept),
                    self.cmd(c),
                    self.cmd(d),
                ),
            forall|k: m::Cmd| #[trigger]
                self.twin().leads(self.image(kept), self.cmd(c), k) ==> exists|d: CommandId|
                 #[trigger]
                    self.board.selection(kept)(c)->0.contains(d) && self.cmd(d) == k,
    {
        let k = self.cmd(c);
        let deps = self.board.selection(kept)(c)->0;
        self.reads().lemma_entries(who, c);
        self.lemma_selected(who, kept, c);
        let what = if self.board.entries.contains_key(c) {
            (self.x.s.entries)(k)->Some_0.what
        } else {
            self.lemma_candidate(who, c);
            assert((self.twin().voted)(k, self.voted_as(c)));
            self.voted_as(c)
        };
        assert(self.n.commands(deps.to_set(), what.deps));
        assert forall|d: m::Cmd| #[trigger]
            self.twin().leads(self.image(kept), k, d) == what.deps.contains(d) by {}
        assert forall|d: CommandId| #[trigger]
            deps.contains(d) <==> self.twin().leads(self.image(kept), k, self.cmd(d)) by {
            assert(deps.contains(d) == deps.to_set().contains(d));
            assert(what.deps.contains((self.n.command)(d)) == deps.to_set().contains(d));
        }
        assert forall|d: m::Cmd| #[trigger]
            self.twin().leads(self.image(kept), k, d) implies exists|id: CommandId| #[trigger]
            deps.contains(id) && self.cmd(id) == d by {
            let id = choose|id: CommandId| #[trigger]
                deps.to_set().contains(id) && (self.n.command)(id) == d;
            assert(deps.contains(id) && self.cmd(id) == d);
        }
    }

    // ---- What goes before what ----
    /// The commands of a walk down the selection are in reach in the model.
    proof fn lemma_walk<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        x: CommandId,
        walk: Seq<CommandId>,
        i: int,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            self.board.selected(kept, x),
            is_walk(self.board.selection(kept), self.board.selection(kept)(x)->0, walk),
            0 <= i < walk.len(),
        ensures
            self.twin().reaches(self.image(kept), self.cmd(x), self.cmd(walk[i]), i as nat),
        decreases i,
    {
        if i == 0 {
            self.lemma_leads(who, kept, x);
        } else {
            self.lemma_walk(who, kept, x, walk, i - 1);
            assert(follows(self.board.selection(kept), walk, i));
            assert(self.board.selected(kept, walk[i - 1]));
            self.lemma_leads(who, kept, walk[i - 1]);
        }
    }

    /// ... and the other way round.
    proof fn lemma_reach<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        x: CommandId,
        k: m::Cmd,
        steps: nat,
    ) -> (c: CommandId)
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            self.board.selected(kept, x),
            self.twin().reaches(self.image(kept), self.cmd(x), k, steps),
        ensures
            self.cmd(c) == k,
            self.board.before(kept, c, x),
        decreases steps,
    {
        let graph = self.board.selection(kept);
        let twin = self.twin();
        let all = self.image(kept);
        if steps == 0 {
            self.lemma_leads(who, kept, x);
            let c = choose|c: CommandId| #[trigger] graph(x)->0.contains(c) && self.cmd(c) == k;
            lemma_reach_first(graph, graph(x)->0, c);
            c
        } else {
            let by = choose|by: m::Cmd|
                twin.reaches(all, self.cmd(x), by, (steps - 1) as nat) && #[trigger] twin.leads(
                    all,
                    by,
                    k,
                );
            let d = self.lemma_reach(who, kept, x, by, (steps - 1) as nat);
            self.lemma_selected(who, kept, d);
            self.lemma_leads(who, kept, d);
            let c = choose|c: CommandId| #[trigger] graph(d)->0.contains(c) && self.cmd(c) == k;
            lemma_reach_on(graph, graph(x)->0, d, c);
            c
        }
    }

    /// So the order is the same.
    proof fn lemma_before<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
        x: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            self.board.selected(kept, x),
        ensures
            self.board.before(kept, c, x) == self.twin().before(
                self.image(kept),
                self.cmd(c),
                self.cmd(x),
            ),
    {
        let graph = self.board.selection(kept);
        if self.board.before(kept, c, x) {
            let walk = choose|walk: Seq<CommandId>| #[trigger]
                is_walk(graph, graph(x)->0, walk) && walk.last() == c;
            self.lemma_walk(who, kept, x, walk, walk.len() - 1);
        }
        if self.twin().before(self.image(kept), self.cmd(c), self.cmd(x)) {
            let steps = choose|steps: nat| #[trigger]
                self.twin().reaches(self.image(kept), self.cmd(x), self.cmd(c), steps);
            let d = self.lemma_reach(who, kept, x, self.cmd(c), steps);
            assert((self.n.command)(d) == (self.n.command)(c));
        }
    }

    // ---- Why a candidate passes ----
    /// What the candidate waits on by the selection, it does by the member's
    /// records with it too, and the member's order has it before.
    proof fn lemma_ways<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        d: CommandId,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.board.before(kept, d, c),
        ensures
            reachable(
                self.board.executed(kept, self.board.candidates[c].1),
                self.board.candidates[c].0.deps@,
                d,
            ),
            reachable(
                self.board.awaited(kept, self.board.candidates[c].1),
                self.board.candidates[c].0.deps@,
                d,
            ),
    {
        let board = self.board;
        let (e, i) = board.candidates[c];
        let graph = board.selection(kept);
        self.lemma_member(who, i);
        assert(graph(c)->0 == e.deps@);
        assert forall|x: CommandId| #[trigger] graph(x) is Some implies board.executed(kept, i)(
            x,
        ) is Some && graph(x)->0.to_set() == board.executed(kept, i)(x)->0.to_set() by {
            if !board.entries.contains_key(x) {
                let (f, j) = board.candidates[x];
                self.lemma_member(who, j);
                assert(may_have_voted(self.at, self.source, self.reports[i]));
                assert(board.records[i].contains_key(x) && votes_alike(*f, *board.records[i][x]));
            }
        }
        lemma_reach_in(graph, board.executed(kept, i), e.deps@, d);
        lemma_reach_in(graph, board.awaited(kept, i), e.deps@, d);
    }

    /// With all that the candidate goes after in the selection or known to
    /// the new leader, it waits on nothing.
    proof fn lemma_no_wait<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
        walk: Seq<CommandId>,
        j: int,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            forall|k: m::Cmd| #[trigger]
                self.twin().before(self.image(kept), k, self.cmd(c)) && !self.twin().selected(
                    self.image(kept),
                    k,
                ) ==> self.x.r.who.has(k),
            is_walk(
                self.board.awaited(kept, self.board.candidates[c].1),
                self.board.candidates[c].0.deps@,
                walk,
            ),
            0 <= j < walk.len(),
        ensures
            self.board.before(kept, walk[j], c),
            self.board.selected(kept, walk[j]) || !self.board.reproposes(
                self.board.candidates[c].1,
                walk[j],
            ),
        decreases j,
    {
        let board = self.board;
        let (e, i) = board.candidates[c];
        let graph = board.selection(kept);
        let d = walk[j];
        assert(graph(c)->0 == e.deps@);
        if j == 0 {
            lemma_reach_first(graph, e.deps@, d);
        } else {
            self.lemma_no_wait(who, kept, c, walk, j - 1);
            assert(follows(board.awaited(kept, i), walk, j));
            assert(board.selected(kept, walk[j - 1]));
            lemma_reach_on(graph, e.deps@, walk[j - 1], d);
        }
        self.lemma_before(who, kept, d, c);
        self.lemma_selected(who, kept, d);
        if board.reproposes(i, d) && !board.selected(kept, d) {
            self.lemma_member(who, i);
            self.lemma_undecided(who, d);
        }
    }

    /// What the code has as undecided, the new leader doesn't know.
    proof fn lemma_undecided<D: CandidateDecisions>(self, who: &D, d: CommandId)
        requires
            self.ok(who),
        ensures
            (exists|i: int|
                0 <= i < self.reports.len() && #[trigger] self.board.records[i].contains_key(d))
                ==> self.board.undecided.contains(d) == !self.x.r.who.has(self.cmd(d)),
            forall|kept: Set<CommandId>, x: CommandId|
                kept.subset_of(self.board.candidates.dom()) && self.board.selected(kept, x)
                    && #[trigger] self.board.waits_on(kept, x, d) ==> self.twin().waits(
                    self.image(kept),
                    self.cmd(x),
                    self.cmd(d),
                ),
    {
        let board = self.board;
        assert(denies(who, d) == !self.x.r.who.has((self.n.command)(d)));
        if exists|i: int|
            0 <= i < self.reports.len() && #[trigger] self.board.records[i].contains_key(d) {
            assert(reported_in(board.records, board.records.len() as int, d));
        }
        assert forall|kept: Set<CommandId>, x: CommandId|
            kept.subset_of(self.board.candidates.dom()) && self.board.selected(kept, x)
                && #[trigger] self.board.waits_on(kept, x, d) implies self.twin().waits(
            self.image(kept),
            self.cmd(x),
            self.cmd(d),
        ) by {
            self.lemma_before(who, kept, d, x);
            self.lemma_selected(who, kept, d);
            let i = choose|i: int|
                0 <= i < board.records.len() && holds_undecided(
                    #[trigger] board.records[i],
                    board.undecided,
                    d,
                );
            assert(board.records[i].contains_key(d));
            self.lemma_says(who, i, *board.records[i][d]);
        }
    }

    /// The candidate is on the one key, so what the code reads of the keys says
    /// of each entry what the model takes it to.
    proof fn lemma_keys<D: CandidateDecisions>(self, who: &D, a: CommandId, c: CommandId)
        requires
            self.ok(who),
            self.board.candidates.contains_key(c),
            self.board.entries.contains_key(a),
        ensures
            (self.twin().excused)(self.cmd(a)) == self.excuses(a),
            self.member() == self.board.candidates[c].1,
            ({
                let (e, i) = self.board.candidates[c];
                self.excuses(a) == if self.board.records[i].contains_key(a) {
                    !shares_key(e.keys@, self.board.records[i][a].keys@)
                } else {
                    self.board.from_below.contains(a) || never_conflicts_with(
                        self.board.entries[a],
                        e.keys@,
                    )
                }
            }),
    {
        let board = self.board;
        let key = self.n.key;
        let (e, i) = board.candidates[c];
        let any = choose|c: CommandId| #[trigger] board.candidates.contains_key(c);
        assert(board.candidates[any].1 == board.candidates[c].1);
        self.lemma_says(who, i, *e);
        assert(only_key(e.keys@, key));
        assert(e.keys@[0]@ == key);
        if board.records[i].contains_key(a) {
            let keys = board.records[i][a].keys@;
            if names_key(keys, key) {
                let j = choose|j: int| 0 <= j < keys.len() && #[trigger] keys[j]@ == key;
                assert(e.keys@[0]@ == keys[j]@);
            }
        } else {
            let paths = board.entries[a].paths@;
            if exists|j: int| 0 <= j < paths.len() && #[trigger] paths[j].0@ == key {
                let j = choose|j: int| 0 <= j < paths.len() && #[trigger] paths[j].0@ == key;
                assert(paths[j].0@ == e.keys@[0]@);
            }
        }
        if (self.twin().excused)(self.cmd(a)) {
            let b = choose|b: CommandId| #[trigger]
                board.entries.contains_key(b) && self.cmd(b) == self.cmd(a) && self.excuses(b);
            assert((self.n.command)(b) == (self.n.command)(a));
        }
    }

    /// Where the model has the entry and the candidate in agreement for sure,
    /// the code has.
    proof fn lemma_agrees<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        a: CommandId,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.board.entries.contains_key(a),
            self.twin().agrees(self.image(kept), self.cmd(a), self.cmd(c), true),
        ensures
            self.board.agrees(who, kept, a, c, true),
    {
        let board = self.board;
        let twin = self.twin();
        let all = self.image(kept);
        let (e, i) = board.candidates[c];
        let (k, b) = (self.cmd(c), self.cmd(a));
        let order = board.executed(kept, i);
        self.lemma_before(who, kept, c, a);
        self.lemma_before(who, kept, a, c);
        self.lemma_member(who, i);
        self.lemma_keys(who, a, c);
        if twin.before(all, k, b) {
        } else if twin.before(all, b, k) {
            self.lemma_ways(who, kept, a, c);
            assert(board.put_before(who, kept, a, c, true));
        } else if !twin.rests(all, k) {
            let w = choose|d: m::Cmd| #[trigger] twin.waits(all, k, d) && (twin.waiting)(d);
            let steps = choose|steps: nat| #[trigger] twin.reaches(all, k, w, steps);
            let d = self.lemma_reach(who, kept, c, w, steps);
            self.lemma_ways(who, kept, d, c);
            self.lemma_selected(who, kept, d);
            let v = self.voter(i);
            assert(self.x.r.voter(self.cfg, v));
            assert((self.x.r.of(v).ph)(w) is Pre);
            let (j, f) = self.reads().lemma_lists(who, v, w);
            assert(self.reports.contains(self.reports[i]) && self.reports.contains(
                self.reports[j],
            ));
            self.lemma_held_at(who, i, w, d);
            self.lemma_undecided(who, d);
            assert(board.records[i].contains_key(d));
            assert(board.awaits(kept, c, d));
            assert(!exists|d: CommandId| #[trigger]
                board.waits_last(kept, a, d) && board.waits_last(kept, c, d)) by {
                if exists|d: CommandId| #[trigger]
                    board.waits_last(kept, a, d) && board.waits_last(kept, c, d) {
                    let d = choose|d: CommandId| #[trigger]
                        board.waits_last(kept, a, d) && board.waits_last(kept, c, d);
                    self.lemma_undecided(who, d);
                    assert(board.waits_on(kept, a, d) && board.waits_on(kept, c, d));
                    assert(twin.waits(all, k, self.cmd(d)) && twin.waits(all, b, self.cmd(d)));
                }
            }
            assert(board.beside(kept, a, c));
        } else {
            self.lemma_awaits_nothing(who, kept, c);
            if twin.long_done(all, b, k) {
                let w = choose|d: m::Cmd| #[trigger]
                    twin.before(all, d, k) && twin.executed_before(b, d);
                let steps = choose|steps: nat| #[trigger] twin.reaches(all, k, w, steps);
                let d = self.lemma_reach(who, kept, c, w, steps);
                self.lemma_ways(who, kept, d, c);
                assert(in_turn(self.x.r.who.rows, (self.n.command)(a), (self.n.command)(d)));
                assert(executes_before(who, a, d, true));
                assert(board.put_before(who, kept, a, c, true));
            }
        }
    }

    /// A candidate that rests on what the selection has or the new leader
    /// decided waits on nothing.
    proof fn lemma_awaits_nothing<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.twin().rests(self.image(kept), self.cmd(c)),
        ensures
            !exists|d: CommandId| self.board.awaits(kept, c, d),
    {
        let board = self.board;
        let (e, i) = board.candidates[c];
        if exists|d: CommandId| board.awaits(kept, c, d) {
            let d = choose|d: CommandId| board.awaits(kept, c, d);
            let walk = choose|walk: Seq<CommandId>| #[trigger]
                is_walk(board.awaited(kept, i), e.deps@, walk) && walk.last() == d;
            self.lemma_no_wait(who, kept, c, walk, walk.len() - 1);
        }
    }

    /// ... and the member's order has nothing before it that the selection
    /// doesn't.
    proof fn lemma_stays<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
        walk: Seq<CommandId>,
        j: int,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.twin().rests(self.image(kept), self.cmd(c)),
            is_walk(
                self.board.executed(kept, self.board.candidates[c].1),
                self.board.candidates[c].0.deps@,
                walk,
            ),
            0 <= j < walk.len(),
        ensures
            self.board.before(kept, walk[j], c),
        decreases j,
    {
        let board = self.board;
        let (e, i) = board.candidates[c];
        let graph = board.selection(kept);
        let d = walk[j];
        assert(graph(c)->0 == e.deps@);
        if j == 0 {
            lemma_reach_first(graph, e.deps@, d);
        } else {
            let by = walk[j - 1];
            self.lemma_stays(who, kept, c, walk, j - 1);
            assert(follows(board.executed(kept, i), walk, j));
            self.lemma_before(who, kept, by, c);
            self.lemma_selected(who, kept, by);
            self.reads().lemma_entries(who, by);
            self.lemma_member(who, i);
            assert(board.selected(kept, by)) by {
                if !board.selected(kept, by) {
                    assert((self.twin().known)(self.cmd(by)));
                    self.lemma_says(who, i, *board.records[i][by]);
                    assert(self.x.r.carried(self.cmd(by)));
                }
            }
            if !board.entries.contains_key(by) {
                let (f, j) = board.candidates[by];
                self.lemma_member(who, j);
                assert(may_have_voted(self.at, self.source, self.reports[i]));
                assert(board.records[i].contains_key(by) && votes_alike(*f, *board.records[i][by]));
                assert(graph(by)->0.to_set().contains(d));
            }
            lemma_reach_on(graph, e.deps@, by, d);
        }
    }

    /// Where the code may have the entry and the candidate in agreement, the
    /// model may.
    proof fn lemma_may_agree<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        a: CommandId,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.board.entries.contains_key(a),
            self.board.agrees(who, kept, a, c, false),
        ensures
            self.twin().agrees(self.image(kept), self.cmd(a), self.cmd(c), false),
    {
        let board = self.board;
        let twin = self.twin();
        let all = self.image(kept);
        let (e, i) = board.candidates[c];
        let (k, b) = (self.cmd(c), self.cmd(a));
        let order = board.executed(kept, i);
        self.lemma_before(who, kept, c, a);
        self.lemma_before(who, kept, a, c);
        self.lemma_keys(who, a, c);
        if twin.rests(all, k) && !board.before(kept, c, a) && !self.excuses(a) {
            self.lemma_awaits_nothing(who, kept, c);
            assert(board.put_before(who, kept, a, c, false));
            if reachable(order, e.deps@, a) {
                self.lemma_stays_at(who, kept, c, a);
            } else if exists|d: CommandId| #[trigger]
                reachable(order, e.deps@, d) && !board.records[i].contains_key(d)
                    && board.entries.contains_key(d) && board.before(kept, a, d) {
                let d = choose|d: CommandId| #[trigger]
                    reachable(order, e.deps@, d) && !board.records[i].contains_key(d)
                        && board.entries.contains_key(d) && board.before(kept, a, d);
                self.lemma_stays_at(who, kept, c, d);
                self.lemma_before(who, kept, d, c);
                self.lemma_before(who, kept, a, d);
                lemma_before_on(twin, all, b, self.cmd(d), k);
            } else {
                let d = choose|d: CommandId| #[trigger]
                    reachable(order, e.deps@, d) && executes_before(who, a, d, false);
                self.lemma_stays_at(who, kept, c, d);
                self.lemma_before(who, kept, d, c);
                assert(executes_before(who, a, d, true));
                assert(in_turn(self.x.r.who.rows, (self.n.command)(a), (self.n.command)(d)));
                let rows = self.x.r.who.rows;
                let (p, q) = choose|p: int, q: int|
                    0 <= p < q < rows.len() && (#[trigger] rows[p]).cmd == b && (
                    #[trigger] rows[q]).cmd == self.cmd(d);
                assert(twin.rows[p].cmd == b && twin.rows[q].cmd == self.cmd(d));
                assert(twin.executed_before(b, self.cmd(d)));
                assert(twin.long_done(all, b, k));
            }
        }
    }

    /// ... for one that the member's order leads to.
    proof fn lemma_stays_at<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        c: CommandId,
        d: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            kept.contains(c),
            self.twin().rests(self.image(kept), self.cmd(c)),
            reachable(
                self.board.executed(kept, self.board.candidates[c].1),
                self.board.candidates[c].0.deps@,
                d,
            ),
        ensures
            self.board.before(kept, d, c),
    {
        let (e, i) = self.board.candidates[c];
        let walk = choose|walk: Seq<CommandId>| #[trigger]
            is_walk(self.board.executed(kept, i), e.deps@, walk) && walk.last() == d;
        self.lemma_stays(who, kept, c, walk, walk.len() - 1);
    }

    /// The report that the model's voter has a pre-acceptance in, has it in
    /// the code.
    proof fn lemma_held_at<D: CandidateDecisions>(self, who: &D, i: int, k: m::Cmd, d: CommandId)
        requires
            self.ok(who),
            0 <= i < self.reports.len(),
            self.cmd(d) == k,
            (self.x.r.of(self.voter(i)).ph)(k) is Pre,
        ensures
            self.board.records[i].contains_key(d),
            !committed(self.board.records[i][d].phase),
    {
        let r = self.reports[i];
        assert(self.reports.contains(r));
        assert(self.n.report(
            r,
            self.x.r.of(self.voter(i)),
            self.t.b(self.x.r.of(self.voter(i)).sync),
        ));
        assert(!((self.x.r.of(self.voter(i)).ph)(k) is None));
        let e = choose|e: ReportEntry| #[trigger]
            r.entries@.contains(e) && (self.n.command)(e.command) == k;
        assert(e.command == d);
        self.lemma_says(who, i, e);
        self.lemma_says(who, i, *self.board.records[i][d]);
    }

    /// The candidates that are among these of the model's.
    pub open spec fn named(self, all: Set<m::Cmd>) -> Set<CommandId> {
        self.board.candidates.dom().filter(|c: CommandId| all.contains(self.cmd(c)))
    }

    /// What all reporters of the fast set voted for on one path, the code has
    /// as a candidate.
    pub proof fn lemma_found<D: CandidateDecisions>(self, who: &D, all: Set<m::Cmd>, k: m::Cmd)
        requires
            self.ok(who),
            all.contains(k),
            (self.twin().alike)(k),
        ensures
            self.image(self.named(all)).contains(k),
    {
        let OrderCheck { n, cfg, t, x, reports, source, at, board } = self;
        let v = choose|v: m::Voter| #[trigger] x.r.voter(cfg, v);
        let path = choose|p: int| #[trigger] c::all_on(cfg, x.from(t), x.r, k, p);
        let what = choose|what: m::What| #[trigger] x.r.candidate(cfg, k, what);
        assert(!((x.r.of(v).ph)(k) is None)) by {
            lemma_report(cfg, t, x, v);
            assert(report_entry_ok(cfg, t, v, x.r.of(v), k));
        }
        let (i, e) = self.reads().lemma_lists(who, v, k);
        self.lemma_says(who, i, e);
        self.reads().lemma_entries(who, e.command);
        let vote = FastVote {
            command: e.command,
            deps: e.deps@.to_set(),
            facts: e.admission->0,
            path: e.path,
        };
        assert forall|r: RecoveryReport| #[trigger]
            reports.contains(r) && may_have_voted(at, source, r) implies vote.cast_in(r) by {
            let j = choose|j: int| 0 <= j < reports.len() && reports[j] == r;
            self.lemma_member(who, j);
            let w = self.voter(j);
            assert(x.r.voter(cfg, w));
            assert(n.report(r, x.r.of(w), t.b(x.r.of(w).sync)));
            assert((x.r.of(w).vote)(k) && (x.r.of(w).what)(k) == what);
            assert(!((x.r.of(w).ph)(k) is None)) by {
                lemma_report(cfg, t, x, w);
                assert(report_entry_ok(cfg, t, w, x.r.of(w), k));
            }
            let f = choose|f: ReportEntry| #[trigger]
                r.entries@.contains(f) && (n.command)(f.command) == k;
            assert(crate::recovery::fast::lists(r, e.command));
            assert forall|f: ReportEntry| #[trigger]
                r.entries@.contains(f) && f.command == e.command implies vote.is(f) by {
                self.lemma_says(who, j, f);
                n.lemma_one_set(vote.deps, f.deps@.to_set(), what.deps);
                assert((x.from(t).path)(w, k) == path);
                assert((x.from(t).path)(v, k) == path);
            }
        }
        assert(vote.cast(reports, source, at));
        assert(denies(who, e.command) == !x.r.who.has((n.command)(e.command)));
        assert(entries_of(board.candidates).contains_key(e.command));
        assert(self.named(all).contains(e.command));
        assert(self.image(self.named(all)).contains((n.command)(e.command)));
    }

    /// What a pass of the code may find, one of the model may.
    proof fn lemma_fails<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            self.board.fails(who, kept, failing),
        ensures
            self.twin().fails(self.image(kept), self.image(failing)),
    {
        let board = self.board;
        let twin = self.twin();
        let all = self.image(kept);
        let out = self.image(failing);
        assert(out.subset_of(all)) by {
            assert forall|k: m::Cmd| out.contains(k) implies all.contains(k) by {
                let c = choose|c: CommandId|
                    failing.contains(c) && k == #[trigger] (self.n.command)(c);
                assert(kept.contains(c));
            }
        }
        assert forall|k: m::Cmd| #[trigger] all.contains(k) implies if out.contains(k) {
            !twin.passes(all, k, true)
        } else {
            twin.passes(all, k, false)
        } by {
            let c = choose|c: CommandId| kept.contains(c) && k == #[trigger] (self.n.command)(c);
            self.lemma_in_image(failing, c);
            self.lemma_before(who, kept, c, c);
            if failing.contains(c) {
                if twin.passes(all, k, true) {
                    assert forall|a: CommandId| #[trigger]
                        board.entries.contains_key(a) implies board.agrees(
                        who,
                        kept,
                        a,
                        c,
                        true,
                    ) by {
                        self.reads().lemma_entries(who, a);
                        assert((twin.carried)(self.cmd(a)));
                        self.lemma_agrees(who, kept, a, c);
                    }
                    assert(board.passes(who, kept, c, true));
                }
            } else {
                assert(board.passes(who, kept, c, false));
                assert forall|b: m::Cmd| #[trigger] (twin.carried)(b) implies twin.agrees(
                    all,
                    b,
                    k,
                    false,
                ) by {
                    let a = self.lemma_carried_named(who, b);
                    self.lemma_may_agree(who, kept, a, c);
                }
            }
        }
    }

    /// Whatever the reports have for sure is an entry.
    proof fn lemma_carried_named<D: CandidateDecisions>(self, who: &D, k: m::Cmd) -> (c: CommandId)
        requires
            self.ok(who),
            self.x.r.carries(k),
        ensures
            self.cmd(c) == k,
            self.board.entries.contains_key(c),
    {
        self.reads().lemma_carried_named(who, k)
    }

    /// One of these stands for it, and that is `c`.
    proof fn lemma_in_image(self, of: Set<CommandId>, c: CommandId)
        requires
            self.n.tell_apart(),
        ensures
            self.image(of).contains(self.cmd(c)) == of.contains(c),
    {
        if self.image(of).contains(self.cmd(c)) {
            let d = choose|d: CommandId|
                of.contains(d) && self.cmd(c) == #[trigger] (self.n.command)(d);
            assert((self.n.command)(d) == (self.n.command)(c));
        }
    }

    /// What such a pass drops of the code's candidates, it drops of the
    /// model's.
    proof fn lemma_drops<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            failing.subset_of(kept),
            self.board.drops(kept, failing, c),
        ensures
            self.twin().drops(self.image(kept), self.image(failing), self.cmd(c)),
    {
        let board = self.board;
        let twin = self.twin();
        let all = self.image(kept);
        let out = self.image(failing);
        self.lemma_in_image(failing, c);
        if exists|k: m::Cmd| twin.settled(all, out, k) {
            let k = choose|k: m::Cmd| twin.settled(all, out, k);
            let x = choose|x: CommandId| failing.contains(x) && k == #[trigger] (self.n.command)(x);
            self.lemma_settled(who, kept, failing, x);
            self.lemma_settled(who, kept, failing, c);
        }
    }

    proof fn lemma_settled<D: CandidateDecisions>(
        self,
        who: &D,
        kept: Set<CommandId>,
        failing: Set<CommandId>,
        c: CommandId,
    )
        requires
            self.ok(who),
            kept.subset_of(self.board.candidates.dom()),
            failing.subset_of(kept),
        ensures
            self.board.settled(kept, failing, c) == self.twin().settled(
                self.image(kept),
                self.image(failing),
                self.cmd(c),
            ),
    {
        let board = self.board;
        let twin = self.twin();
        let all = self.image(kept);
        let out = self.image(failing);
        self.lemma_in_image(failing, c);
        if failing.contains(c) {
            if exists|x: CommandId| #[trigger]
                failing.contains(x) && x != c && board.before(kept, x, c) {
                let x = choose|x: CommandId| #[trigger]
                    failing.contains(x) && x != c && board.before(kept, x, c);
                self.lemma_in_image(failing, x);
                self.lemma_before(who, kept, x, c);
                assert((self.n.command)(x) != (self.n.command)(c));
                assert(out.contains(self.cmd(x)));
            }
            if exists|k: m::Cmd| #[trigger]
                out.contains(k) && k != self.cmd(c) && twin.before(all, k, self.cmd(c)) {
                let k = choose|k: m::Cmd| #[trigger]
                    out.contains(k) && k != self.cmd(c) && twin.before(all, k, self.cmd(c));
                let x = choose|x: CommandId|
                    failing.contains(x) && k == #[trigger] (self.n.command)(x);
                self.lemma_before(who, kept, x, c);
                assert(failing.contains(x) && x != c && board.before(kept, x, c));
            }
        }
    }

    /// The check never drops what the model's never drops.
    pub proof fn theorem_never_drops<D: CandidateDecisions>(self, who: &D, placed: Set<m::Cmd>)
        requires
            self.ok(who),
            self.twin().never_drops(placed),
        ensures
            self.board.never_drops(who, self.named(placed)),
    {
        let board = self.board;
        let twin = self.twin();
        let decided = self.named(placed);
        assert forall|kept: Set<CommandId>, failing: Set<CommandId>, c: CommandId|
            #![trigger board.fails(who, kept, failing), decided.contains(c)]
            decided.subset_of(kept) && kept.subset_of(board.candidates.dom()) && board.fails(
                who,
                kept,
                failing,
            ) && decided.contains(c) implies !board.drops(kept, failing, c) by {
            let all = self.image(kept);
            let k = self.cmd(c);
            assert(placed.subset_of(all)) by {
                assert forall|k: m::Cmd| placed.contains(k) implies all.contains(k) by {
                    assert((twin.alike)(k));
                    self.lemma_found(who, placed, k);
                    let d = choose|d: CommandId|
                        decided.contains(d) && k == #[trigger] (self.n.command)(d);
                    assert(kept.contains(d));
                }
            }
            assert(twin.among(all)) by {
                assert forall|k: m::Cmd| #[trigger] all.contains(k) implies exists|what: m::What|
                 #[trigger]
                    (twin.voted)(k, what) by {
                    let d = choose|d: CommandId|
                        kept.contains(d) && k == #[trigger] (self.n.command)(d);
                    self.lemma_candidate(who, d);
                    assert((twin.voted)(k, self.voted_as(d)));
                }
            }
            self.lemma_fails(who, kept, failing);
            assert(!twin.drops(all, self.image(failing), k));
            if board.drops(kept, failing, c) {
                self.lemma_drops(who, kept, failing, c);
            }
        }
    }
}

/// What the fast set of a ballot voted for alike, the order check keeps, as
/// `theorem_a_fast_decision_survives` asks.
pub proof fn theorem_a_fast_decision_is_in_order<D: CandidateDecisions>(
    n: Names,
    cfg: m::Config,
    t: m::World,
    x: Choice,
    who: &D,
    policy: Policy,
    reports: Seq<RecoveryReport>,
    carried: Entries,
    rule: FastRule<'_>,
    before: Entries,
    decision: SyncDecision,
    fast: FastDecision,
    what: m::What,
)
    requires
        n.asks(cfg, t, x, who, reports, decision.source_ballot),
        selects(who, policy, reports, carried, rule, before, decision),
        n.reads_fast_set(cfg, rule, x.r.source),
        fast.ballot.epoch == decision.source_ballot.epoch,
        t.chosen_fast(cfg, (n.ballot)(fast.ballot), (n.command)(fast.vote.command)),
        (t.b((n.ballot)(fast.ballot)).prop)((n.command)(fast.vote.command)) == Some(what),
    ensures
        fast.in_order(who, rule),
{
    let source = decision.source_ballot;
    let c = fast.vote.command;
    let k = (n.command)(c);
    let i = m::Item { cmd: k, what };
    let low = (n.ballot)(fast.ballot);
    if let FastRule::Checked { at, board, .. } = rule {
        if board.candidates.contains_key(c) {
            let x = Choice { s: picked(cfg, x.r), ..x };
            let checks = OrderCheck { n, cfg, t, x, reports, source, at, board };
            assert(checks.ok(who));
            checks.lemma_candidate(who, c);
            theorem_reports_show(cfg, t, x, low, i);
            let v = choose|v: m::Voter| #[trigger] x.r.voter(cfg, v);
            assert(!x.r.knows(k));
            assert(low == x.r.source) by {
                if low < x.r.source {
                    assert(x.r.at_source(v));
                    assert(x.r.accept_copy(v, k));
                    assert(x.r.accepted(k));
                }
            }
            assert(x.reads(cfg, t)) by {
                assert forall|k: m::Cmd| x.r.entry(cfg, k, #[trigger] (x.s.entries)(k)) by {
                    if x.r.carries(k) {
                        lemma_picked(cfg, x, k);
                    }
                }
            }
            lemma_source(cfg, t, x);
            assert(t.decided_at(cfg, low, i));
            lemma_decided_bound(cfg, t, low, i);
            lemma_chosen_open(cfg, t, low, i);
            assert(t.could_fast(cfg, low, i));
            let (o, at) = lemma_real_placed(cfg, t, x, i);
            lemma_all_placed(cfg, t, x, o, at);
            let placed = x.all_placed(cfg, t, o);
            lemma_never_dropped(cfg, t, x, o, checks.excused());
            checks.theorem_never_drops(who, placed);
            assert(checks.named(placed).contains(c));
        }
    }
}

/// A graph with all of another's dependencies reaches all that it does.
proof fn lemma_reach_in(graph: Graph, more: Graph, deps: Seq<CommandId>, c: CommandId)
    requires
        reachable(graph, deps, c),
        forall|x: CommandId| #[trigger]
            graph(x) is Some ==> more(x) is Some && graph(x)->0.to_set() == more(x)->0.to_set(),
    ensures
        reachable(more, deps, c),
{
    let walk = choose|walk: Seq<CommandId>| #[trigger]
        is_walk(graph, deps, walk) && walk.last() == c;
    assert forall|i: int| 0 < i < walk.len() implies #[trigger] follows(more, walk, i) by {
        assert(follows(graph, walk, i));
        assert(graph(walk[i - 1])->0.to_set().contains(walk[i]));
        assert(more(walk[i - 1])->0.to_set().contains(walk[i]));
    }
    assert(is_walk(more, deps, walk));
}

} // verus!
