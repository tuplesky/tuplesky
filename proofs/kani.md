# The Kani harnesses (task-d136)

[Kani](https://github.com/model-checking/kani) runs a function on every
input of a bounded shape at once, and reports any that panics, overflows or
breaks an assertion. The harnesses here cover Ring 1: the outbox's
operations, and every panic site that is left in `coord-core`,
`coord-journal-api` and Ring 1's `coord-consensus`. The plan entry is
[task-d136](../docs/design/tuplesky-prs-plan.md#task-d136). The Verus proofs
([README.md](README.md)) cover the outbox without a bound; the two share no
specification and no tool.

| File | What it is |
| --- | --- |
| [`kani.toml`](kani.toml) | The crates whose harnesses run, and the mutants that must make each fail. |
| [`outbox/harnesses.rs`](../crates/coord-core/src/outbox/harnesses.rs) | The outbox and the barrier allocator. |
| [`bounded.rs`](../crates/coord-core/src/bounded.rs) | The maps and sets the outbox has under Kani. |
| [`coord-journal-api/src/harnesses.rs`](../crates/coord-journal-api/src/harnesses.rs) | The journal contract's two panic sites. |
| [`coord-consensus/src/harnesses.rs`](../crates/coord-consensus/src/harnesses.rs) | The digest hasher, the message encoder and a report's digests. |

## The outbox

- **`is_durable`.** Any four completions, each `JournalDurable` or `Failed`,
  for any of three barriers. After each, `is_durable` answers for any barrier
  as the set of barriers that received `JournalDurable` does. The sequences
  include a barrier that only failed, one with neither event, and one that
  failed and then completed.
- **The release.** `sound` says what the outbox keeps between calls: each held
  send is in the one index its filing names, one that a release has seen is
  refused by nothing that release saw, and any other is among those the next
  release checks. A new outbox is sound, and
  `publish`, `observe` and `release` each take any sound outbox to a sound
  one. From any sound outbox, `release` finds what `walk` finds, both what it
  releases and what it refuses, in the walk's order. That is one step from an
  arbitrary state, so it holds after any number of calls.
- **Bounds.** At most two held sends, or one that requires two barriers; three
  barriers; journal sequences to 3; two ballots of one epoch; one destination.

The operations' harnesses use the set of completed barriers in place of
`Durable`, which the `is_durable` harness shows it answers as. Under
`cfg(kani)` the outbox's `BTreeMap` and `BTreeSet` are `bounded.rs`'s, whose
tests hold them to the standard ones over the same operations.

## The panic sites

Ring 1 had 17 when this was written, one more than the plan counted at
04260e0 (task-d128's slab added it). Seven now return an error or are gone:

| Site | What it does now |
| --- | --- |
| `recovery.rs`, `entry_order` | returns the command it could not order |
| `recovery.rs`, the source ballot (two) | `EpochMismatch`, for ballots with no order |
| `recovery.rs`, the source report | `InsufficientReports` |
| `replay.rs`, the last refusal | `NothingToReplay` |
| `summary.rs`, the slab's index | counts in `usize`, so nothing is converted |
| `head.rs`, `settled` (a negative control's) | `NotOutstanding` |

No caller can reach the first five errors today. The other ten are shown
unreachable:

| Site | Harness |
| --- | --- |
| `outbox.rs`, `take` | the three `a_release_…` ones |
| `outbox.rs`, `allocate` | `a_sequence_below_the_end_has_a_next` |
| `engine.rs`, `ReadBudget::new` (two) | `a_read_budget_is_never_zero` |
| `record.rs`, `genesis` | `a_stream_has_a_first_sequence` |
| `digest.rs`, `write` (two) | `a_digest_write_takes_any_length` |
| `messages.rs`, `encode` | `a_message_encodes_1` to `_4`, and one for each type of a message |
| `summary.rs`, a report's and a page's digest | `a_report_has_a_digest`, `a_page_has_a_digest` |

`allocate`'s `assert!` stays: it stops a node that has used up a range of
barrier sequences, and is reachable by design.

The encoders are checked a type at a time. A type's harness shows that no
value of it is refused if none of its parts is, and passes over the parts
that have a harness of their own. Sequences and maps have no element or one.
The harnesses' serializer refuses what postcard's does: a sequence or a map
that does not say its length, a value written through `Display`, and what a
type's own `Serialize` refuses. It leaves out that a vector may run out of
memory, which aborts.

## What is left out

Kani's memory-safety checks are off, since the crates forbid unsafe code. Its
check that each assertion is reached is off too, and the mutants take its
place: `check_kani.py` fails if a harness is named by no mutant, and a harness
that runs out of time or past a loop's bound has not caught one.

## Running it

```sh
python3 scripts/ci/install_tools.py --kani     # cargo-kani into ~/.cargo/bin
rustup toolchain install nightly-2026-08-21 --profile minimal
cargo xtask check-tools --kani
python3 scripts/ci/check_kani.py harnesses     # about 6 minutes on four cores
python3 scripts/ci/check_kani.py mutants       # about 6 minutes on four cores
python3 scripts/ci/check_kani.py mutants --only cut-reached-late
```

One harness, with its trace: `cargo kani -p coord-core -Z stubbing --harness
a_published_send_is_filed`. A run needs about 8 GB with four harnesses at a
time; `--jobs` takes fewer.

To move to another Kani: change its version, URLs, checksums and `toolchain`
in `tools/manifest.toml`, in one reviewed change with whatever the harnesses
then need.
