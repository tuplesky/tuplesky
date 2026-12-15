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
| [`witness/`](witness) | The scripts: seeds 19/3/507 and 19/3/2564's shapes, #312's case for the candidates, and review's regressions (`Regressions.tla`: a late report's release, the record case with three commands, a restart between a late report and its install). |
| [`bounds/`](bounds) | TLC configurations of the bound runs. |
| [`checks.toml`](checks.toml) | Every run CI makes, with the outcome it must have. |

## Running it

The checkers are pinned in [`tools/manifest.toml`](../../tools/manifest.toml)
(Apalache 0.63.0 and TLC from tla2tools 1.7.4, both Java tools; Java 21 or
later on `PATH`, since Apalache 0.63.0's classes are built for Java 21):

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
  the acceptance, and a voter that promised past its Sync rebuilds its report
  cut from the rows it restored undecided, as the code does.

## What it leaves out

The fast path and the possible-fast rule (task-d34, d71, d78, d123), so no
command is decided at PRE-ACCEPT; payloads, admission digests and task-d90's
leave-out rule; the network as a bag of frames (a campaign's reports are
read in one step, and every message arrives or not as a step's choice);
the early send, the frontiers C <= M <= J and D <= E, storage prefixes and
Section 5.4's axiom; task-d27's floor (rows are never trimmed); membership
changes; more than one conflict key; and the code's dependency sets. A
command the model proposes names its key's last predecessor only, where the
code's leader can name two, a command committed and not yet executed and the
one executed before it; design Section 4.9's argument needs the single
predecessor, so the residual stays open for the code until the model names
every tail (Astra on #421). These are V1a's remaining scope (#381): a seed
whose history needs them is checked by its Rust replay.

A voter's report for a ballot is taken when it promises: in the campaign's
majority, or later (`LateReport`), as a voter does once a Sync it has not
promised for reaches it. Installing releases what that report named and
the Sync doesn't (task-d24), whether or not the selection read the report,
and a voter installs only the ballot it promised.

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
- `InstallWaitServed` (installer-side rule, task-d147): whenever the rule
  holds a voter back from a Sync, a voter of the quorum that bound it
  executed what it waits on, so catch-up from that voter ends the wait.
- `LeaderNeverWaits` (same): the rule never holds a candidate back from its
  own Sync, which the code exempts.

## Results

Measured on a 4-core x86_64 host (TLC 2.19 from tla2tools 1.7.4, 4 workers
for the bounds; Apalache 0.63.0). CI's runner has 4 cores too.

| Run | Set | Outcome | States | Time |
| --- | --- | --- | --- | --- |
| Apalache type check of `Recovery.tla` | pr | OK | | 3 s |
| Witnesses: seeds 507 and 2564 (rule off and on), #312's case under each candidate (11 TLC runs) | pr | as expected | 13 to 16 each | 1 to 2 s each |
| Regressions: a late report's release, the record case with three commands (rule off and on), a restart between a late report and its install (`restart-cut`) | pr | holds | 8 / 20 / 22 | 1 s each |
| Seed 507's shape, Apalache to length 15 (check off / on) | pr | violates `Safety` / holds | | 97 s / 123 s |
| Seed 2564's shape, Apalache to length 13 (check off / on) | pr | violates `Safety` / holds | | 70 s / 89 s |
| `find507`: task-d125 off, ballots 0-2, 14 steps | pr | violates `Safety` (507's shape, found unaided) | 0.68M when found | 16 s |
| `deep`: task-d125 on, rule off, ballots 0-2, 14 steps | pr | holds (`Safety`, `Progress`) | 4.26M | 261 s |
| `deep-rule`: as `deep`, rule on | pr | holds | 4.26M | 274 s |
| `short`: task-d125 on, ballots 0-3, 12 steps | weekly | holds | 5.21M | 415 s |
| `short-rule`: as `short`, rule on | weekly | not run locally | | |
| `restarts`: a restart and catch-up, ballots 0-2, 14 steps | weekly | holds | 9.70M | 922 s (beside other runs) |
| `three`: 3 commands, a restart and catch-up, ballots 0-2, 13 steps | weekly | holds | 18.34M | 2,583 s (beside other runs) |
| `three-rule`: as `three`, rule on | weekly | holds | 18.34M | 2,609 s (beside other runs) |
| `installer`: the installer-side rule alone (task-d125 off), 14 steps, with `InstallWaitServed` and `LeaderNeverWaits` | weekly | holds | 4.26M | 273 s |
| `installer-catchup`: the rule as built (task-d147), with task-d125's check, a restart and catch-up, 14 steps | weekly | holds | 10.07M | 775 s |
| `w`: W alone (task-d125 off), 14 steps | weekly | holds | 4.24M | 299 s |

The runs with task-d121's rule on reach exactly the states the runs with it
off reach. In this model the rule never fires: an ACCEPT entry's dependency
is always held by a reporter or committed by the candidate (the argument in
design Section 4.9). Its cases come from the fast path and lost payloads,
which the model leaves out.

### The residual (TIP-0002 V0a)

With task-d125's check on, no bounded behaviour re-proposes a decided
command, decides one twice or executes two orders, and in every state some
majority can bind a campaign. With the check off the same search finds seed
507's shape unaided, so the bound reaches the shapes the residual extends.
Design Section 4.9 gives the argument for any history, on this model's
premises: the source holder of an ACCEPT entry holds its dependency as an
entry, or the candidate executed it.

### #312's candidates

They were proposed for the case task-d125's check leaves: every voter that
committed or executed the dependency lost for good, so every campaign of the
others is refused. `lost507-on` shows it (seed 507's history with node 2, the
only executor, gone: neither survivor can bind). Under the installer-side
rule (`lost507-installer`) neither survivor installs node 2's Sync, and under
W (`lost507-w`) node 1's acceptance of x keeps its own ballot: in both the
survivors bind and carry x as it was decided. Each candidate alone, with
task-d125's check off, keeps every bounded behaviour safe and leaves some
majority able to lead (`installer`, `w`). task-d134 picked the installer-side
rule and task-d147 builds it. Its wait always ends by catch-up from a voter
of the ballot's quorum and never holds a candidate back (`installer`, and
`installer-catchup` with task-d125's check, a restart and catch-up); a
search of `installer` for a state where a voter waits finds one in 4 s, so
the invariants are not vacuous.
