# The Verus proofs (task-d137, task-d138)

[Verus](https://github.com/verus-lang/verus) proves, for every input and
every order of calls, that a function keeps the contract written on it. This
directory says what is proved, what the proofs take on trust, and which
changes they must reject. The plan entry is
[task-d137](../docs/design/tuplesky-prs-plan.md#task-d137) and
[task-d138](../docs/design/tuplesky-prs-plan.md#task-d138); TIP-0002 has the
rest of the programme
([docs/tip-0002-verification.md](../docs/tip-0002-verification.md)). The
bounded checks beside them, with Kani, are in [kani.md](kani.md).

| File | What it is |
| --- | --- |
| [`proofs.toml`](proofs.toml) | The crates proved, and the mutants the proofs must reject. |
| [`trust.toml`](trust.toml) | Every assumption, and every precondition left to code Verus does not check. CI compares it with the sources, their text included. |
| [`laws.rs`](../crates/coord-types/src/laws.rs) | The laws of a derived `==` and a derived order, as macros for any crate; [`laws/trusted.rs`](../crates/coord-types/src/laws/trusted.rs) is all they assume. |
| [`ids/proof.rs`](../crates/coord-types/src/ids/proof.rs) | Those laws for each identifier, counter and digest. |
| [`capability/proof.rs`](../crates/coord-core/src/capability/proof.rs) | What a sealed result says. |
| [`outbox/proof.rs`](../crates/coord-core/src/outbox/proof.rs) | What the outbox's contracts mean, and the lemmas behind them. |

## What is proved of the identifiers

- **Derives.** For the identifiers, counters, `Digest32`, `CommandId`,
  `BootId` and `BarrierId`, the derived `==` is equality, and the derived
  order is total and is that of the bytes, the number or the fields inside.
  For `Ballot` and `PeerId`, `==` is equality. Verus checks the code a derive
  wrote; the one assumption is how the standard library orders an array of
  bytes.
- **Counters.** `new`, `checked_next` and `advance` never pass the maximum,
  never wrap, and leave a counter alone when they refuse.
- **Ballots.** `compare_same_epoch` orders by number, then leader, and never
  across epochs; `successor` is the next number or an error.

Not covered: the encodings (`from_slice`, `to_be_bytes`, `from_be_slice`,
serde), `Debug` and `Display`, and how an identity is hashed.

## What is proved of sealed results

- **Every `EstablishedResult` was sealed.** Its ballot is of its epoch and its
  position is not zero. This is a type invariant: Verus checks it wherever a
  value is made, which is in `establish`, `restore` and `clone`, and the
  fields are private to the module.
- **`establish` refuses exactly what cannot be established**: another epoch's
  ballot, position zero, or a closure that lists the command itself or a
  predecessor twice. What it seals is what the evidence said. `restore` does
  the same for a record, which carries no closure.
- **`ReleasedResult`** holds the result, the response, whether it is
  speculative and the admission it was given, unchanged.

Not covered: that the evidence is true, which is the learner's to prove
(task-d138, V2b), and the admission receipts.

## What is proved of the outbox

- **Durability.** `Durable::seen` is a ghost set: every barrier of the boot
  that received `JournalDurable`, and nothing else (`seen_after`). The lanes'
  floors, the barriers above them and the failed ones they passed answer
  `is_durable` exactly as that set does. A barrier that failed and then
  completed is durable, and its failure still refuses every send that
  requires it (`failed_then_durable`).
- **Release.** `release` and `walk` have one specification, `walked`: check
  every held send in publication order, refuse it if its ballot is obsolete
  or a barrier it requires failed, and release it if every barrier is in the
  ghost set and the journal is durable through the sequence it names.
  `walked` has one answer (`walk_is_one`), so the index releases and refuses
  what the walk does, in the same order.
- **The rest of the interface.** `publish` holds a send of this boot and
  drops one of another; a completion of another boot changes nothing;
  `held_to` counts the sends to a destination. No function panics or
  overflows when called as its contract asks.

Not covered: `BarrierAllocator`, `TimerTable`, `pending`, the counts
`durable_kept` and `stale_completions` (proved not to panic, with no
contract), and every caller of the outbox. The callers are task-d138's and
task-d139's.

## How the source is written

The contracts are attributes that only Verus reads
(`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`), and proof steps are
`proof!` blocks under `#[cfg(verus_keep_ghost)]`. No build sets
`verus_keep_ghost`, so rustc compiles the plain Rust that is left, no crate
depends on `vstd` or on Verus's macros, and `cargo xtask check-deps` refuses
them if one ever does.

`proof.rs` and `trusted.rs` are Verus syntax, inside `verus! { }`. rustfmt
leaves those regions alone, and `verusfmt` formats them.

A crate is proved after those it depends on, and reads their contracts, so
nothing proved in one is assumed in another. For a type whose `==` or order a
proof uses, `verus_eq!` or `verus_ord!` states the law and Verus proves the
derive. Verus would try to prove serde's derived code too, so under Verus such a
type has `verus_serde!`'s stand-in instead.

Verus proves what it reads, so it must read what ships. `trust` lists as
`differs` any code that only one of Verus and a build reads, other than ghost
code and the derives of `Debug` and serde.

An assumption goes in a `trusted.rs`: Verus runs with `--no-cheating`, which
refuses `assume`, `external_body` and the like outside an item marked
`verus::trusted`. It also needs an entry in `trust.toml`, with its reason.
Changing the trusted code, or a public function's `requires`, fails the
check until `trust.toml` says the same; the failure prints what to put
there.

## Running it

```sh
python3 scripts/ci/install_tools.py --proofs   # verus, verus-z3 and verusfmt into ~/.cargo/bin
rustup toolchain install 1.100.1 --profile minimal
cargo xtask check-tools --proofs
python3 scripts/ci/check_proofs.py              # trust, format, verify, mutants
python3 scripts/ci/check_proofs.py verify       # about 20 seconds
python3 scripts/ci/check_proofs.py measure      # proof lines to the code lines they cover, the slowest functions
```

1.100.1 is the Rust toolchain this Verus is built for
([`tools/manifest.toml`](../tools/manifest.toml)). It checks the proofs and
builds nothing that ships. verusfmt has no Linux aarch64 release; there,
install Verus alone with `--only verus --only z3`.

To move to another Verus: change its version, URLs, checksums and
`toolchain`, and Z3's version and checksums, in one reviewed change with
whatever the proofs then need.
