# TLA+ model of recovery (task-d134)

A bounded model of the per-command protocol's slow path, recovery selection,
Sync installation and catch-up, at one conflict key (`CONSERVATIVE_KEY`). It
was written to decide design Section 4.9's residual (TIP-0002 V0a, #381) and
to screen #312's beta candidates. The plan entry is
[task-d134](../../docs/design/tuplesky-prs-plan.md#task-d134).

| File | What it is |
| --- | --- |
| [`Recovery.tla`](Recovery.tla) | The model: state, actions, invariants. |
| [`MC.tla`](MC.tla) | TLC's depth bound over `Recovery`. |
| [`Scripted.tla`](Scripted.tla) | A history given as a script of `Recovery`'s actions, each of which must be enabled where the script takes it. |
| [`witness/`](witness) | The scripts: seeds 19/3/507 and 19/3/2564's shapes, and #312's case for the candidates. |
| [`bounds/`](bounds) | TLC configurations of the bound runs. |
| [`checks.toml`](checks.toml) | Every run CI makes, with the outcome it must have. |

## Running it

The checkers are pinned in [`tools/manifest.toml`](../../tools/manifest.toml)
(Apalache 0.63.0 and TLC from tla2tools 1.7.4, both Java tools; Java 17 or
later on `PATH`):

```sh
python3 scripts/ci/install_tools.py --models   # apalache-mc and tlc into ~/.cargo/bin
cargo xtask check-tools --models
python3 scripts/ci/check_model.py               # the PR set: typecheck, witnesses, short bound
python3 scripts/ci/check_model.py --set weekly  # the deeper bounds
```

`check_model.py` prints one line a run, with its outcome, state count and
time, and fails if an outcome differs from `checks.toml`'s. A witness's
expected outcome is the invariant it must violate: a run that stops finding
its history fails too.

## What the model keeps

- A record per voter and command: phase (none, PRE-ACCEPT, ACCEPT, COMMIT),
  dependencies, and the ballot it was accepted at.
- The leader of a bound ballot proposes new commands after the last command
  it ordered (one key: a chain). A follower synchronized at the ballot
  accepts under `guard_accept` (every dependency at ACCEPT or executed).
  A voter that accepted learns the decision once a majority accepted.
- Execution in dependency order, and forgetting: a command is forgotten
  once the voter executed `Window` commands after it (`CommandTable::
  forgotten`, a table's capacity scaled down to 1).
- A campaign reads the reports of a majority in one step. task-d10's bound:
  a voter promises no candidate more than `Window` executions behind.
- A report: the voter's records, its pending Sync entries laid over records
  below COMMIT (`overlay_selected`), and executed commands at COMMIT until
  forgotten, labelled with its synchronized ballot.
- Selection (`recovery.rs`): the source rule with the commit exception;
  what the candidate executed carried at COMMIT from its row when a report
  holds it (task-d77); two copies under different dependencies fail as
  `IncompatibleAccepted`; the link check from each entry to a dependency it
  does not carry (`Follower::selection_gap`: task-d05, task-d33, task-d125);
  and task-d121's rule, for an unheld dependency of an ACCEPT entry.
- The leader's order after its Sync: the latest command it knows, an entry
  or one it executed, then its re-proposals chained, then new commands.
- A Sync's installation, at the candidate and at followers alike: the
  voter's own copy with the commits it holds merged in (task-d80); the
  marker releases undecided records the voter's report named and the copy
  does not (task-d24), and demotes acceptances the copy does not carry as
  they stand (task-d11); each entry installs once its dependencies are at
  ACCEPT or executed (task-d26), and an ACCEPT entry's installation is the
  voter's acceptance.
- Catch-up (task-d08): a voter executes the next command of a peer's
  executed order under the peer's row.
- A restart (at most `MaxRestarts`): commits not in the Sync row go back to
  the acceptance.

## What it leaves out

The fast path and the possible-fast rule (task-d34, d71, d78, d123), so no
command is decided at PRE-ACCEPT; payloads, admission digests and task-d90's
leave-out rule; the network as a bag of frames (a campaign's reports are
read in one step, and every message arrives or not as a step's choice);
the early send, the frontiers C <= M <= J and D <= E, storage prefixes and
Section 5.4's axiom; task-d27's floor (rows are never trimmed); membership
changes; and more than one conflict key. These are V1a's remaining scope
(#381): a seed whose history needs them is checked by its Rust replay.

A voter learns a decision only for a command it accepted at that ballot; one
it holds below ACCEPT learns it through catch-up. A campaign that does not
bind is a step only where `RefusedCampaigns` is on: it only raises its
majority's promises, which disables steps and enables none, so a bound run
leaves it out and a witness keeps it to count refusals.

## Invariants

- `NoReproposalOfDecided`: no bound selection re-proposes, or decides as a
  nothing, a command decided at a lower ballot. A re-proposal is a second
  decision (Section 4.9).
- `OneDecision`: every decision of a command has the same dependencies.
- `OneOrder`: execution is one order at every voter.
- `Safety` is the three.
- `Progress`: some majority can bind a campaign at a fresh ballot, its
  candidate within task-d10's bound of each member: the domain can lead
  again once every voter is reachable.

## Results

RESULTS-TABLE
