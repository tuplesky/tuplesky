//! That there are such names, so that the theorems are of something.
use vstd::arithmetic::power::{lemma_pow_positive, lemma_pow0, pow};
use vstd::laws_cmp::obeys_cmp;
use vstd::prelude::*;
use vstd::set_lib::{lemma_len_subset, set_int_range};
use vstd::std_specs::cmp::OrdSpec;

use coord_types::ids::{Ballot, ReplicaId};

use super::*;

verus! {

/// Bytes as a number, base 256.
spec fn code(bytes: Seq<u8>) -> nat
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        0
    } else {
        256 * code(bytes.drop_last()) + bytes.last() as nat
    }
}

proof fn lemma_code(a: Seq<u8>, b: Seq<u8>)
    requires
        a.len() == b.len(),
        code(a) == code(b),
    ensures
        a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        lemma_code(a.drop_last(), b.drop_last());
        assert(a =~= a.drop_last().push(a.last()));
        assert(b =~= b.drop_last().push(b.last()));
    }
}

proof fn lemma_code_below(bytes: Seq<u8>)
    ensures
        code(bytes) < pow(256, bytes.len()),
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        lemma_pow0(256);
    } else {
        lemma_code_below(bytes.drop_last());
        reveal(pow);
    }
}

spec fn entry_name(entry: Entry) -> int {
    code(entry.command.0.0@ + entry.admission.0@) as int
}

proof fn lemma_entry(a: Entry, b: Entry)
    requires
        entry_name(a) == entry_name(b),
    ensures
        a == b,
{
    let x = a.command.0.0@ + a.admission.0@;
    let y = b.command.0.0@ + b.admission.0@;
    lemma_code(x, y);
    assert(x.take(32) =~= a.command.0.0@ && y.take(32) =~= b.command.0.0@);
    assert(x.skip(32) =~= a.admission.0@ && y.skip(32) =~= b.admission.0@);
    assert(a.command.0.0 =~= b.command.0.0);
    assert(a.admission.0 =~= b.admission.0);
}

spec fn end_name(i: int) -> bool {
    ends(choose|e: Entry| entry_name(e) == i)
}

proof fn lemma_end(a: Entry)
    ensures
        end_name(entry_name(a)) == ends(a),
{
    let e = choose|e: Entry| entry_name(e) == entry_name(a);
    lemma_entry(e, a);
}

spec fn command_name(i: int) -> int {
    code((choose|e: Entry| entry_name(e) == i).command.0.0@) as int
}

proof fn lemma_command(a: Entry)
    ensures
        command_name(entry_name(a)) == code(a.command.0.0@),
{
    let e = choose|e: Entry| entry_name(e) == entry_name(a);
    lemma_entry(e, a);
}

// ---- Ballots ----
spec fn decoded(i: int) -> ReplicaId {
    choose|r: ReplicaId| code(#[trigger] r.0@) == i
}

/// Every replica id there can be.
spec fn replicas() -> Set<ReplicaId> {
    set_int_range(0, pow(256, 16)).map(|i: int| decoded(i))
}

proof fn lemma_replicas(r: ReplicaId)
    ensures
        replicas().contains(r),
{
    let i = code(r.0@) as int;
    lemma_code_below(r.0@);
    let d = decoded(i);
    assert(code(d.0@) == i);
    lemma_code(d.0@, r.0@);
    assert(d.0 =~= r.0);
    assert(set_int_range(0, pow(256, 16)).contains(i));
    assert((|i: int| decoded(i))(i) == r);
}

spec fn below(r: ReplicaId) -> Set<ReplicaId> {
    replicas().filter(|x: ReplicaId| x.cmp_spec(&r) is Less)
}

/// How many replica ids are lower: their order, as numbers.
proof fn lemma_rank(a: ReplicaId, b: ReplicaId)
    ensures
        below(a).len() < replicas().len(),
        a.cmp_spec(&b) is Greater ==> below(a).len() > below(b).len(),
        a.cmp_spec(&b) is Less ==> below(a).len() < below(b).len(),
        a.cmp_spec(&b) is Equal <==> a == b,
        a.cmp_spec(&b) is Greater <==> b.cmp_spec(&a) is Less,
{
    broadcast use coord_types::ids::proof::replica_id::lemma_ordered;

    assert(obeys_cmp::<ReplicaId>());
    reveal(vstd::laws_eq::obeys_eq_spec_properties);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
    lemma_replicas(a);
    lemma_replicas(b);
    assert(a.cmp_spec(&a) is Equal);
    assert(b.cmp_spec(&b) is Equal);
    lemma_len_subset(below(a).insert(a), replicas());
    if a.cmp_spec(&b) is Greater {
        assert(below(b).insert(b).subset_of(below(a)));
        lemma_len_subset(below(b).insert(b), below(a));
    }
    if a.cmp_spec(&b) is Less {
        assert(below(a).insert(a).subset_of(below(b)));
        lemma_len_subset(below(a).insert(a), below(b));
    }
}

spec fn place(b: Ballot) -> int {
    b.number * replicas().len() + below(b.leader).len()
}

proof fn lemma_place(a: Ballot, b: Ballot)
    requires
        a.epoch == b.epoch,
    ensures
        place(a) == place(b) <==> a == b,
        place(a) > place(b) <==> above(a, b),
{
    lemma_rank(a.leader, b.leader);
    lemma_rank(b.leader, a.leader);
    let k = replicas().len() as int;
    let (x, y) = (a.number as int, b.number as int);
    if x > y {
        assert(x * k >= y * k + k) by (nonlinear_arith)
            requires
                x >= y + 1,
                k >= 0,
        ;
    }
    if x < y {
        assert(y * k >= x * k + k) by (nonlinear_arith)
            requires
                y >= x + 1,
                k >= 0,
        ;
    }
}

spec fn some_names(first: Ballot) -> Names {
    Names {
        first,
        entry: |e: Entry| entry_name(e),
        ballot: |b: Ballot|
            if place(b) >= place(first) {
                (place(b) - place(first)) as nat
            } else {
                0
            },
    }
}

/// Any domain's entries and ballots have names, and a model with any voters,
/// leaders and fast sets can use them.
pub proof fn theorem_names(first: Ballot) -> (r: (Names, spec_fn(int) -> int, spec_fn(int) -> bool))
    ensures
        r.0.first == first,
        forall|cfg: m::Config| cfg.id == r.1 && cfg.ends == r.2 ==> #[trigger] r.0.ok(cfg),
{
    let names = some_names(first);
    let id = |i: int| command_name(i);
    let last = |i: int| end_name(i);
    assert forall|cfg: m::Config| cfg.id == id && cfg.ends == last implies #[trigger] names.ok(
        cfg,
    ) by {
        assert forall|e: Entry| (cfg.ends)(#[trigger] (names.entry)(e)) == ends(e) by {
            lemma_end(e);
        }
        assert forall|a: Entry, b: Entry| #[trigger]
            (names.entry)(a) == #[trigger] (names.entry)(b) implies a == b by {
            lemma_entry(a, b);
        }
        assert forall|a: Entry, b: Entry|
            (cfg.id)(#[trigger] (names.entry)(a)) == (cfg.id)(#[trigger] (names.entry)(b))
                <==> a.command == b.command by {
            lemma_command(a);
            lemma_command(b);
            if code(a.command.0.0@) == code(b.command.0.0@) {
                lemma_code(a.command.0.0@, b.command.0.0@);
                assert(a.command.0.0 =~= b.command.0.0);
            }
        }
        assert forall|a: Ballot, b: Ballot| since(names.first, a) && since(names.first, b) implies {
            &&& #[trigger] (names.ballot)(a) == #[trigger] (names.ballot)(b) ==> a == b
            &&& (names.ballot)(a) > (names.ballot)(b) <==> above(a, b)
        } by {
            lemma_place(a, first);
            lemma_place(b, first);
            lemma_place(a, b);
        }
    }
    (names, id, last)
}

} // verus!
