# Continuous integration and change routing (task-01)

Implements design Section 12.4.1. The workflows under `.github/workflows/`
and the scripts under `scripts/ci/` are maintained repository CI, not the
local authoring utilities excluded from the design package.

## Workflows

| Workflow | Trigger | Purpose |
|---|---|---|
| `ci.yml` | `pull_request`, `push` to `main`, `merge_group: checks_requested`, `workflow_dispatch`, weekly `schedule` | Entry point: classify, documentation checks, conditional heavy jobs, stable `CI` gate |
| `docs.yml` | `workflow_call` | Markdown links, task identifiers/anchors, plan graph consistency, Mermaid rendering with the pinned mermaid-cli |
| `model.yml` | `workflow_call` with `set`, nightly `schedule`, `workflow_dispatch` | The TLA+ models' runs (below): `build-test.yml` calls it, and the schedule makes the longer runs on `main` |
| `build-test.yml` | `workflow_call` with `full` | Rust (x86_64 and aarch64): format, clippy, dependency policy, tests; MSRV check; Go vet/test with race detector; the TLA+ model of recovery, the Verus proofs and the Kani harnesses (below) |
| `kubernetes-certification.yml` | `workflow_dispatch`, weekly `schedule` | Storage-profile qualification through Kine; not part of `CI` |
| `perf-lab.yml` | `workflow_dispatch` | Builds compared with each other and with TLS etcd under CPU, storage and network limits on Intel, AMD and arm64 runners ([etcd-lab.md](../operations/etcd-lab.md)); a diagnosis, not part of `CI` |
| `release.yml` | `workflow_dispatch` | Makes a release: the programs built with a profile for x86_64 and arm64, the container image, the tag and the GitHub release ([releases.md](../operations/releases.md)). With `dry_run` it publishes nothing |
| `jepsen.yml` | `workflow_dispatch`, weekly `schedule`, `pull_request` touching the Jepsen harness | Jepsen test in a Docker cluster on the runner, through `coord-jepsen`, and an etcd baseline on a second runner ([jepsen.md](../operations/jepsen.md)); not part of `CI` |
| `etcd-parity.yml` | `workflow_dispatch`, `pull_request` touching the comparison | TupleSky against TLS etcd with the clients on their own CPU ([etcd-parity.md](../operations/etcd-parity.md)); not part of `CI` |

All actions are pinned to commit SHAs. Pull requests run with `contents: read`,
no secrets and `persist-credentials: false`; `pull_request_target` is not
used. Scheduled and manual runs pass `full: true`, which additionally builds
release artifacts. No extended qualification campaign is registered yet and
none is advertised as passing.

## Classification

`scripts/ci/classify_changes.py` computes the complete change set with
`git diff --name-status -z --find-renames`:

* pull requests and merge groups compare the merge-base of base and head to
  the head;
* pushes compare `before` to `after`; a push without a `before` revision
  (new branch) selects full CI;
* schedule and manual runs always select full CI.

A change set is documentation-only only when every entry has status A, M, D
or R and every path, including both sides of a rename, matches the reviewed
allowlist in `scripts/ci/docs-only-policy.json`. Type changes, copies,
unmerged entries, unknown paths, spec/fixture/model/lockfile/toolchain/
workflow/filter/policy changes, an empty change set, missing history and
unsupported events all require the heavy jobs. The script attempts to recover
history (`fetch --unshallow`, fetching the exact commits) and otherwise
selects full CI; it never fails toward a documentation-only decision. Event
data reaches the script as arguments and environment data, never as
interpolated shell.

Fixtures: `scripts/ci/fixtures/classify-cases.json` (pure decisions, including
350-file change sets) and `scripts/ci/test_classify_changes.py` (real Git
repositories: merge-base versus a moved base branch, rename of code to
documentation, deletions/additions, symlink type change, more than 300 files,
empty commits, unknown commits, shallow clones).

## Required gate

Branch protection requires the single job named `CI`. It runs with
`if: always()` and `scripts/ci/evaluate_gate.py` decides:

* `classify` and `docs` must have succeeded;
* `build-test` must have succeeded, or have been skipped only when the
  classifier output `docs_only=true`.

Failure, cancellation or a missing result never becomes green. Workflow-level
`paths-ignore` is not used, so a filtered-out required check can never stay
pending.

## Developer entry points

`cargo xtask` wraps everything CI runs:

| Command | Effect |
|---|---|
| `fmt [--check]` | rustfmt and gofmt |
| `lint` | clippy with `-D warnings`, `cargo doc`, `go vet` |
| `test [--extended]` | nextest (or cargo test), doctests, Go tests; the protocol simulator and the capped-`Sync` progress test in the `checked` profile (below); extended adds a release build |
| `check-deps [--offline]` | exact pins, roles, test-only isolation, core boundary, forbidden crates, Git sources, feature audit, `go mod verify`, cargo-deny |
| `check-tools [--install] [--skip-npm] [--models] [--proofs] [--kani]` | verify (and optionally install) the checksummed tool manifest; `--models` the model checkers alone (Apalache, TLC), `--proofs` the proof tools alone (Verus, its Z3, verusfmt), `--kani` Kani alone |
| `check-docs [--render]` | run `scripts/ci/check_docs.py` |
| `check-ci` | unit tests of the classifier, gate and documentation checker |
| `msrv` | `cargo +1.90.0 check --workspace --locked` |
| `loom` | `RUSTFLAGS=--cfg loom` model checks of local concurrency boundaries (watch handoff), run by the Rust CI job |
| `store-differential` | replays the committed fixture and the experiment workload on the model, redb and Fjall engines and compares the logical results; no cost is reported (task-s04) |
| `store-bench` | measures one state engine under the experiment workload, in release, into a fresh run root (task-s04) |
| `store-compare` | paired, order-alternated engine comparison; semantics are checked first and a difference disqualifies the cost figures (task-s04) |
| `ci` | the pull-request sequence |

### The checked profile (task-d132)

Four suites run in the workspace's `checked` profile. Two of them were
nearly all of a pull request's test time in the test profile: task-d30's protocol simulator (`coord-consensus`'s
`protocol_sim`, 76.7% of the x86_64 Test step's test-seconds on the
`04260e0` baseline, run 48982826840) and the capped-`Sync` progress test
(`activation`'s
`a_leader_crash_right_after_a_capped_sync_is_followed_by_a_campaign_that_completes`,
9.5%). The third is task-d184's frame simulator (`frame_sim`), too slow in
the test profile for the arm64 job's 90 minutes, and the fourth task-d192's
simulator of a domain's first frame ballot (`coord-daemon`'s `switch_sim`). `cargo xtask test` runs
every other test in the test profile, so each test runs once:

* **The profile** (`Cargo.toml`) inherits `release` without its thin LTO
  and single codegen unit, and keeps `debug-assertions` and
  `overflow-checks` on for `coord-core` and `coord-consensus` (package
  overrides). `Outbox::walk`'s check against the indexed release, the
  machines' asserts and the simulator's own debug checks all still run.
  A named profile rather than overrides of `dev` or `release`, because
  every other test stays unoptimized and `release` stays the profile a
  release ships.
* **The passes.** With nextest, the first pass runs the workspace with
  the four suites filtered out (`not (<filter>)`), and the second runs the
  same filter with `--cargo-profile checked`, one invocation per suite,
  each with `--no-tests=fail`: a suite renamed out of the filter still
  runs in the first pass, and the second fails for want of it. The
  `cargo test` fallback does the same with target selection: the
  workspace without `coord-consensus` and `coord-daemon`, then the test
  targets of those two from `cargo metadata` without the simulators (and `--skip`
  the progress test), then the four suites under `--profile checked`. Every
  pass runs even if an earlier one fails.
* **Seeds.** No seed, row or `rule × fence` cell changes: the Test step,
  the `protocol sim (rule on)` job (`--profile checked` too) and the
  weekly sweep run the same seeds as before. The weekly sweep keeps its
  own profiles (`--release`, and `--release` with `coord-consensus`'s
  debug assertions for its `checked` jobs); retiring a test is
  task-d143's, not this profile's.
* **What it still catches.** Built in the `checked` profile, the
  simulator fails with `Outbox::release`'s walk check inverted, with
  `commands.rs`'s at-ACCEPT debug assert inverted, and with
  `VoteSet::learned_by`'s dependency check (`same_set`, task-d34)
  removed (task-d132's PR records the runs).

The three `store-*` commands run the test-only `store-experiment` harness of
`crates/coord-store-bench`. They are evidence, not a gate: they are
deliberately outside `ci`, they allocate an absent run root under
`--experiment-dir` (never a store root, never an existing run), and they
leave every manifest and raw measurement, including a failed run's, in
place. The correctness half of that harness does run in `ci`, as the
crate's ordinary tests.

The Python scripts are the CI-owned implementations so the lightweight jobs
never need the Rust toolchain; `xtask` delegates to them rather than
duplicating the checks.

### The model job (task-d134)

`model.yml`'s `model (TLA+)` jobs check the TLA+ models
in [`spec/tla`](../../spec/tla/README.md). Each installs the two pinned
model checkers from `tools/manifest.toml` (`install_tools.py --models`:
Apalache 0.63.0 and TLC from tla2tools 1.7.4, Java tools; the job puts
the runner's Java 21 on `PATH`, since Apalache 0.63.0's classes need it), verifies them with `cargo xtask check-tools --models`, and runs
`scripts/ci/check_model.py`. The Rust jobs install and check the other
tools only, so neither downloads the other's.

`spec/tla/checks.toml` lists every run with the outcome it must have:
`holds`, or `violates:<invariant>` for a witness, whose history must still
be found. Each run is in one set:

| Set | When | What |
|---|---|---|
| `pr` | Every pull request and push to `main` | The witnesses, which TLC replays, and the bounds of up to a minute. The type check runs with every set |
| `nightly` | Every night on `main`, and on a pull request or push that can affect the run | The bounds and Apalache runs of more than a minute (Apalache checks seeds 19/3/507 and 19/3/2564's shapes symbolically) |
| `weekly` | In the weekly full run (`full: true`), which runs all three sets | The deeper bounds |

A run's outcome depends only on what it reads: the model's modules, its
configuration, its entry in `checks.toml`, and the tools. So
`check_model.py --set pr --changed-from BASE` compares those files with the
base's and adds each `nightly` run for which one differs. The base is `main` as
a pull request would merge into it (`HEAD^1` of its merge commit), the revision
before a push, or a merge group's base. If it can't be read, all of them run. A change to `Recovery.tla`
brings in all 14, and a change to `tools/manifest.toml`, `install_tools.py`,
`check_model.py` or `model.yml` does too. A change to the Rust code alone brings in none. What it
could break is the match between code and model, which the `traces (TLA+)` jobs
check on every pull request. The night's run is the backstop for what the
comparison doesn't see, such as a new runner image.

The runs are split over four jobs (`model (TLA+) K/4`, `check_model.py --shard
K/4`), each with 75 minutes, and the weekly full run's over seven, each with
360. Each job takes the runs `split()` gives it, the same ones whichever
`nightly` runs a change brings in,
balanced by `seconds` in `checks.toml`, and the type check runs in the first.
`seconds` is a run's median time on CI's runners. Give it to a new bound or
Apalache run once CI has timed it; until then the split counts a third of the
run's limit. A run whose `seconds` is over 60 can't be in the `pr` set. The same run takes up to about 1.7 times its median on a slow
runner, so `test_check_model.py` keeps each job's sum under two thirds of the
job's limit. One job of 300 minutes no longer held the
set once task-d134's storage bounds joined it. The README records each run's states and time.

To make a set by hand, dispatch `model.yml` with it.

### The proof job (task-d137)

`build-test.yml`'s `proofs (Verus)` job checks the Verus proofs
([`proofs/README.md`](../../proofs/README.md)). It installs the pinned
Verus, which carries its Z3, and `verusfmt` from `tools/manifest.toml`
(`install_tools.py --proofs`), and the Rust toolchain that Verus is built
for, which the manifest names too. It verifies them with `cargo xtask
check-tools --proofs` and runs `scripts/ci/check_proofs.py`, which fails if:

* the sources assume anything that `proofs/trust.toml` does not list, the
  list names something the sources no longer have, or a listed precondition
  or trusted body has changed;
* `proofs/retired.toml`, the table of the tests that a proof replaced
  (task-d143), names a test that is still there, a proof or a remaining test
  that is not, a remaining test that is ignored or runs only under some
  condition, or a control that is no mutant of `proofs.toml`;
* `verusfmt` would change a file with a `verus!` region;
* Verus does not prove a crate `proofs/proofs.toml` names, under
  `--no-cheating`;
* a mutant listed there, a guard taken out of a copy of the crate, still
  verifies.

The weekly full run also proves each crate under ten Z3 seeds. The job
prints the lines of proof against the lines of code they cover, and the
solver's time. It is one of
`build-test.yml`'s jobs, so the required `CI` check covers it. The Rust
jobs neither install Verus nor compile proof code.

### The Kani jobs (task-d136)

`build-test.yml`'s `harnesses (Kani)` and `mutants (Kani)` jobs check the
harnesses of Ring 1 ([`proofs/kani.md`](../../proofs/kani.md)). Each installs
the pinned Kani, which carries its CBMC, from `tools/manifest.toml`
(`install_tools.py --kani`), and the Rust toolchain that Kani is built for,
which the manifest names too, verifies it with `cargo xtask check-tools
--kani`, and runs one step of `scripts/ci/check_kani.py`:

* `harnesses` runs every harness of the crates `proofs/kani.toml` names, and
  fails if one does not hold, or if no mutant names it;
* `mutants` makes each change listed there to a copy of the workspace, and
  fails if a harness the entry names still holds, or gives no answer.

On four cores and 16 GB, the harnesses take about 7 minutes and the mutants
about 11. A job stops after 45.
Both are among `build-test.yml`'s jobs, so the required `CI` check
covers them. The Rust jobs neither install Kani nor compile the harnesses.
