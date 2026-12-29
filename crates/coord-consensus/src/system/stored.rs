//! The same system with a journal: a voter goes on before what it did is
//! durable, and a crash loses the end of it.
//!
//! A voter's steps wait in a queue, in the order in which it wrote them. It
//! takes the next one from the state that all of them lead to, which is what it
//! holds in memory. The others see a step once it is in the journal: a promise,
//! an acknowledgement or a Sync leaves only then (Section 5.1). A crash drops
//! the queue. What of it reached the disk without the voter being told was
//! written just before.
//!
//! [`World`] is here what the journals hold and the others have seen, and
//! [`super::memory`] proves that it goes through the steps of [`super::model`]
//! and no others.
use super::model::*;
use vstd::prelude::*;

verus! {

/// What the journals hold, and what each voter has yet to write.
pub ghost struct Stored {
    pub w: World,
    pub queue: spec_fn(Voter) -> Seq<Step>,
}

/// Whose step it is.
pub open spec fn owner(cfg: Config, k: Step) -> Voter {
    match k {
        Step::Propose { b, .. } => (cfg.leader)(b),
        Step::Select { b, .. } => (cfg.leader)(b),
        Step::PreAccept { v, .. } => v,
        Step::Accept { v, .. } => v,
        Step::Learn { v, .. } => v,
        Step::Execute { v, .. } => v,
        Step::CatchUp { v, .. } => v,
        Step::Restart { v } => v,
        Step::Promise { v, .. } => v,
        Step::Late { v, .. } => v,
        Step::Install { v, .. } => v,
        Step::InstallEntry { v, .. } => v,
    }
}

/// The world after a step.
pub open spec fn after(cfg: Config, t: World, k: Step) -> World {
    match k {
        Step::Propose { b, c, what } => proposed(t, b, c, what),
        Step::PreAccept { v, b, c, what, path, voted } => pre_accepted(
            t,
            v,
            b,
            c,
            what,
            path,
            voted,
        ),
        Step::Accept { v, b, c } => accepted(t, v, b, c),
        Step::Learn { v, c } => learned(t, v, c),
        Step::Execute { v, c } => executed(t, v, c),
        Step::CatchUp { v, from } => caught_up(t, v, t.v(from).exec[t.v(v).rows.len() as int]),
        Step::Restart { v } => back(cfg, t, v),
        Step::Promise { v, b, out } => reported(t, v, b, out),
        Step::Late { v, b } => t.with_voter(v, promised(t.v(v), b)),
        Step::Select { b, q, source, s } => selected(cfg, t, b, q, source, s),
        Step::Install { v, b, anchors, again } => synchronized(cfg, t, v, b, anchors, again),
        Step::InstallEntry { v, c } => taken_over(t, v, c),
    }
}

/// Whether `k` can be taken.
pub open spec fn can(cfg: Config, t: World, k: Step) -> bool {
    step(cfg, t, after(cfg, t, k), k)
}

/// The step as it turns out once it is in the journal: a promise whose ballot
/// has selected meanwhile comes too late.
pub open spec fn redone(t: World, k: Step) -> Step {
    match k {
        Step::Promise { v, b, .. } if t.b(b).bound => Step::Late { v, b },
        _ => k,
    }
}

/// Each step of the queue can be taken after those before it.
pub open spec fn runnable(cfg: Config, t: World, queue: Seq<Step>) -> bool
    decreases queue.len(),
{
    queue.len() > 0 ==> {
        let k = redone(t, queue[0]);
        can(cfg, t, k) && runnable(cfg, after(cfg, t, k), queue.skip(1))
    }
}

/// The world that a queue leads to.
pub open spec fn ahead(cfg: Config, t: World, queue: Seq<Step>) -> World
    decreases queue.len(),
{
    if queue.len() > 0 {
        ahead(cfg, after(cfg, t, redone(t, queue[0])), queue.skip(1))
    } else {
        t
    }
}

impl Stored {
    /// What `v` has in memory, and what it knows of the others.
    pub open spec fn memory(self, cfg: Config, v: Voter) -> World {
        ahead(cfg, self.w, (self.queue)(v))
    }
}

/// Nothing done, nothing waiting.
pub open spec fn start(cfg: Config) -> Stored {
    Stored { w: init(cfg), queue: |v: Voter| Seq::empty() }
}

/// What happens next, in one voter or in its journal.
pub ghost enum Move {
    /// A voter takes a step in memory, and writes it.
    Take { k: Step },
    /// The oldest step of its queue is in its journal, and the others see it.
    Write { v: Voter },
    /// A leader whose leadership is in its journal sends its next proposal
    /// before the journal has it (task-d98).
    Send { v: Voter, i: int },
    /// It crashes, and comes back with what its journal holds.
    Crash { v: Voter },
}

/// The voter of `k` takes it, as its memory allows.
pub open spec fn take(cfg: Config, s: Stored, r: Stored, k: Step) -> bool {
    let v = owner(cfg, k);
    let m = s.memory(cfg, v);
    &&& !(k is Restart)
    &&& can(
        cfg,
        m,
        k,
    )
    // It learns from acceptances that the voters sent, its own among them only
    // once its journal has it.
    &&& k is Learn ==> s.w.chosen(cfg, m.v(v).sync, k->Learn_c)
    &&& r == Stored { queue: upd(s.queue, v, (s.queue)(v).push(k)), ..s }
}

/// The oldest step in the queue of `v` becomes durable.
pub open spec fn write(cfg: Config, s: Stored, r: Stored, v: Voter) -> bool {
    let q = (s.queue)(v);
    &&& q.len() > 0
    &&& r == Stored { w: after(cfg, s.w, redone(s.w, q[0])), queue: upd(s.queue, v, q.skip(1)) }
}

/// Its first proposal in the queue.
pub open spec fn next_proposal(q: Seq<Step>, i: int) -> bool {
    &&& 0 <= i < q.len()
    &&& q[i] is Propose
    &&& forall|j: int| 0 <= j < i ==> !((#[trigger] q[j]) is Propose)
}

/// A leader sends the proposal at `i`, ahead of what it wrote before. No step but
/// a Sync matters to those who read it, and that is in the journal.
pub open spec fn send(cfg: Config, s: Stored, r: Stored, v: Voter, i: int) -> bool {
    let q = (s.queue)(v);
    let b = q[i]->Propose_b;
    &&& next_proposal(q, i)
    &&& s.w.v(v).sync == b && s.w.b(b).led
    &&& r == Stored { w: after(cfg, s.w, q[i]), queue: upd(s.queue, v, q.remove(i)) }
}

/// `v` loses what it had not written.
pub open spec fn crash(cfg: Config, s: Stored, r: Stored, v: Voter) -> bool {
    r == Stored { w: back(cfg, s.w, v), queue: upd(s.queue, v, Seq::empty()) }
}

/// `r` is `s` after `m`.
pub open spec fn moves(cfg: Config, s: Stored, r: Stored, m: Move) -> bool {
    match m {
        Move::Take { k } => take(cfg, s, r, k),
        Move::Write { v } => write(cfg, s, r, v),
        Move::Send { v, i } => send(cfg, s, r, v, i),
        Move::Crash { v } => crash(cfg, s, r, v),
    }
}

} // verus!
