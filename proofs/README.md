# The Verus proofs (task-d137)

[Verus](https://github.com/verus-lang/verus) proves, for every input and
every order of calls, that a function keeps the contract written on it. This
directory says what is proved, what the proofs take on trust, and which
changes they must reject. The plan entry is
[task-d137](../docs/design/tuplesky-prs-plan.md#task-d137); TIP-0002 has the
rest of the programme
([docs/tip-0002-verification.md](../docs/tip-0002-verification.md)). The
bounded checks beside them, with Kani, are in [kani.md](kani.md).

| File | What it is |
| --- | --- |
| [`proofs.toml`](proofs.toml) | The crates proved, and the mutants the proofs must reject. |
| [`trust.toml`](trust.toml) | Every assumption, and every precondition left to code Verus does not check. CI compares it with the sources, their text included. |
| [`outbox.rs`](../crates/coord-core/src/outbox.rs) | The outbox, with its contracts. |
| [`outbox/proof.rs`](../crates/coord-core/src/outbox/proof.rs) | What the contracts mean, and the lemmas behind them. |
| [`outbox/trusted.rs`](../crates/coord-core/src/outbox/trusted.rs) | What the outbox's proofs assume. |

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

An assumption goes in `trusted.rs`: Verus runs with `--no-cheating`, which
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
python3 scripts/ci/check_proofs.py verify       # about 10 seconds
python3 scripts/ci/check_proofs.py measure      # proof lines to the code lines they cover, the slowest functions
```

1.100.1 is the Rust toolchain this Verus is built for
([`tools/manifest.toml`](../tools/manifest.toml)). It checks the proofs and
builds nothing that ships. verusfmt has no Linux aarch64 release; there,
install Verus alone with `--only verus --only z3`.

To move to another Verus: change its version, URLs, checksums and
`toolchain`, and Z3's version and checksums, in one reviewed change with
whatever the proofs then need.
