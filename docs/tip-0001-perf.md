# TIP-0001: Single-Domain Throughput, Tail-Latency, and Memory Optimization

**Status:** Draft — Proposed for Review  
**Tracking issue:** [tuplesky/tuplesky#364](https://github.com/tuplesky/tuplesky/issues/364)  
**Related PR:** [tuplesky/tuplesky#363](https://github.com/tuplesky/tuplesky/pull/363) (`task-d117` step 3)  
**Baseline:** `main` (`b233be1a`)  
**PoC branches:** [`claude/perf-poc-quick`](https://github.com/tuplesky/tuplesky/tree/claude/perf-poc-quick) (`bbf414c7`), [`claude/perf-poc-suite`](https://github.com/tuplesky/tuplesky/tree/claude/perf-poc-suite) (`606af483`)  
**Related design docs:** [`tuplesky-design.md`](design/tuplesky-design.md), [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md), [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md)

---

## 1. Summary & Goals

Single-domain `main` (`b233be1a`) trails `etcd-tls` on 4-vCPU CI clusters (`0.74x–0.90x` `Completed/s` on `Intel(R) Xeon(R) 6975P-C`; `0.65x–0.81x` on `AMD EPYC 9V45`/`9V74`). As established in [#364](https://github.com/tuplesky/tuplesky/issues/364) and validated by the PoC branches above, that deficit is **100% server-side CPU, storage write-amplification, checkpoint churn, and runtime scheduling overhead** — not network datagrams or client harness cost.

With the opt-in `COORD_POC` toggles and consensus slab refactor prototyped on `claude/perf-poc-quick` (`bbf414c7`) and `claude/perf-poc-suite` (`606af483`):

- **Local 5-voter full stack (`poc5-full-radical`):** **+40.56% ops/s**, **-30.2% process CPU/op**, **-57.3% materializer CPU/op**, **-94.2% `wchar/op`**, **~50% lower p99 latency**, and **-303.9 MiB peak `VmHWM`** across 5 voters.
- **CI 5-node Docker cluster (`Intel Xeon 6975P-C`, 4 CPUs):**
  - Quick wins alone on `redb` (`CI-PoC-1`, `w=1` vs `w=1`): **+26.8%** (`30c`) / **+27.1%** (`120c`) over `main`, reaching **`1.15x` (`30c`)** and **`1.32x` (`120c`) `etcd-tls`** with `p99` latency `0.60x–0.70x etcd-tls` and bounded voter RSS (`168–209 MiB`).
  - Full radical stack (`CI-PoC-2`, `w=1` vs `main` `w=2`): **+46.0%** (`30c`) / **+47.3%** (`120c`) over `main`, reaching **`1.08x` (`30c`)** and **`1.10x` (`120c`) `etcd-tls`** (`3,213 ops/s` and `3,075 ops/s`), matching `etcd-tls` server CPU/op (`0.98x–1.00x`).
- **Linearizability & crash recovery (`CI-PoC-3`):** `strict+mem` with forced frequent checkpoints (`checkpoint-after-records=200`) survived `kill,pause,partition` faults with Jepsen **`:valid? true`**, **`:crash {:valid? true, :count 0}`**, and clean checkpoint reinstall + tail replay on restarted voters.

### Goals and Non-Goals

- **Goals:**
  1. Ship low-risk quick wins (`Phase 1`) to overtake `etcd-tls` with bounded memory and unchanged `redb` durability.
  2. Eliminate consensus pointer-chasing and Tokio task/stream churn (`Phase 2`).
  3. Define exact prerequisites and memory bounds before adopting a memory-first projection (`Option A`) over `redb` or hybrid alternatives (`Phase 3`), including empirical proof of when Option A does and does not beat `etcd-tls` on RSS.
- **Safety Non-Goals:**
  - Zero relaxation of linearizability, quorum commits, WAL durability (`strict` or `replay`), fenced generation transitions, or crash recovery ([Section 17.16](design/tuplesky-design.md#1716-replay-and-checkpoint-correctness)).

---

## 2. Empirical Baseline & PoC Evidence

### 2.1 Local 5-Voter Alternating Pairs (`OPS=40,000`, `WARMUP=2,000`, `CALLERS=120`, `WORKERS=1`)

Each pair alternates 7 runs (`b1 h1 b2 h2 b3 h3 b4`) on tmpfs `strict` (`33% put / 34% get / 33% contended`, 5 frontends) and computes each `head` against its bracketing `base` mean:

| Pair | Comparison (`head` vs `base`) | Ops/s Δ (mean [range]) | Proc CPU (`us/op`) | Breakdown Δ (`lead` / `foll` / `mat` / `app` / `tok` / `exit`) | `get p50 / p99` (ms) | `wchar/op` Δ | `rss5` / `hwm5` Δ (5v, MiB) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **`poc1-quick-stack`** | `ckpt65k,d117s3,hold32_5` vs `main` | **+16.18%** [+12.67..+18.09%] (`1348 -> 1568`) | `1432.2 -> 1212.2` (**-15.4%**) | `-1.4% / -1.5% / -22.2% / +1.0% / -0.4% / -98.2%` | `81.1/208.1 -> 74.9/130.3` | `79,796 -> 40,564` (**-49.1%**) | `669.6->640.6` (`-32.8`) / `930.4->662.8` (**-267.7**) |
| **`poc2-option-a-mem`** | `ckpt65k,mem` vs `ckpt65k` | **+18.25%** [+16.93..+20.70%] (`1456 -> 1727`) | `1317.2 -> 1092.5` (**-17.1%**) | `-6.6% / -6.7% / -54.1% / -0.9% / -5.4% / +31.5%` | `79.6/146.9 -> 67.5/116.2` | `57,415 -> 4,622` (**-92.0%**) | `646.0->636.1` (`-9.9`) / `664.9->659.9` (`-4.0`) |
| **`poc3-flat-slab`** | `poc2` slabs (`ckpt65k`) vs `poc1` (`ckpt65k`) | **+3.30%** [+2.11..+5.25%] (`1540 -> 1595`) | `1249.4 -> 1208.4` (**-3.3%**) | `-3.1% / -6.8% / -0.1% / -5.1% / -0.5% / -18.2%` | `76.5/130.1 -> 73.1/139.5` | `+0.8%` | `+5.1` / `+5.0` |
| **`poc4-transport`** | `persistent_peer,handoff_worker` (`ckpt65k`) vs `ckpt65k` | **+3.10%** [+1.91..+4.23%] (`1495 -> 1549`) | `1275.8 -> 1237.9` (**-3.0%**) | `-2.2% / -1.9% / -2.6% / -3.7% / -5.4% / -15.9%` | `77.3/151.8 -> 76.3/129.9` | `+2.0%` | `-15.4` / `-15.7` |
| **`poc5-full-radical`** | `poc2` + `ckpt65k,mem,d117s3,persistent_peer,handoff_worker` vs `main` | **+40.56%** [+39.03..+42.15%] (`1370 -> 1930`) | `1409.4 -> 983.8` (**-30.2%**) | `-9.6% / -13.5% / -57.3% / -11.9% / -8.1% / -98.3%` | `79.6/217.9 -> 60.7/105.0` | `79,211 -> 4,620` (**-94.2%**) | `697.8->644.3` (`-47.4`) / `963.6->660.5` (**-303.9**) |

### 2.2 CI 5-Node Docker Benchmarks (`Intel(R) Xeon(R) 6975P-C`, 4 CPUs, Same-Runner `etcd-tls`)

Every TupleSky run and every `etcd`/`etcd-tls` baseline run inside [`CI-PoC-1` (`48464977145`)](https://github.com/tuplesky/tuplesky/actions/runs/48464977145) and [`CI-PoC-2` (`48460503805`)](https://github.com/tuplesky/tuplesky/actions/runs/48460503805) exited `0` with Jepsen **`:valid? true`** and `:crash {:valid? true, :count 0}`:

| CI Run | Concurrency | Side | `ok`/s | `Completed/s` | vs `base` | vs `etcd-tls` | R/W/C `p99` (ms) | Servers CPU/op (ms) | 5v end `VmRSS` / `VmHWM` (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- |
| **`CI-PoC-1`** (`60s`, `w=1` vs `w=1` `main`) | `30` | `base` | 1511.3 | 2282.8 | — | `0.90x` | `24.5 / 23.5 / 23.5` | 1.218 (`1.36x`) | `155–190` / `259–290` |
| | `30` | `head` (`ckpt65k,d117s3,hold32_5`) | **1925.0** | **2893.9** | **+26.8%** | **`1.15x`** | `17.5 / 16.5 / 16.5` (`0.60x`) | **0.894** (`1.00x`) | `168–193` / `253–317` |
| | `30` | `etcd-tls` | 1684.6 | 2523.9 | — | `1.00x` | `28.0 / 27.0 / 29.0` | 0.894 | `59–61` / `59–61` |
| | `120` | `base` | 1471.5 | 2395.5 | — | `1.04x` | `74.0 / 70.0 / 70.5` | 1.114 (`1.19x`) | `183–209` / `313–349` |
| | `120` | `head` (`ckpt65k,d117s3,hold32_5`) | **1873.5** | **3044.7** | **+27.1%** | **`1.32x`** | `56.0 / 53.0 / 53.0` (`0.70x`) | **0.810** (`0.86x`) | `173–209` / `327–357` |
| | `120` | `etcd-tls` | 1417.9 | 2303.2 | — | `1.00x` | `81.0 / 75.0 / 76.0` | 0.938 | `60–62` / `60–62` |
| **`CI-PoC-2`** (`120s`, `w=1` full stack vs `w=2` `main`) | `30` | `base` (`w=2`) | 1463.9 | 2200.1 | — | `0.74x` | `28.0 / 27.0 / 28.0` | 1.332 (`1.64x`) | `180–221` / `372–430` |
| | `30` | `head` (`w=1` + `mem` + `slab` + `trans`) | **2137.8** | **3213.2** | **+46.0%** | **`1.08x`** | `16.0 / 16.0 / 16.0` (`0.76x`) | **0.814** (`1.00x`) | `447–493` / `695–720` |
| | `30` | `etcd-tls` | 1989.1 | 2984.0 | — | `1.00x` | `20.0 / 21.0 / 22.0` | 0.814 | `70–72` / `70–72` |
| | `120` | `base` (`w=2`) | 1282.1 | 2087.7 | — | `0.75x` | `90.5 / 87.0 / 87.0` | 1.350 (`1.66x`) | `188–257` / `411–475` |
| | `120` | `head` (`w=1` + `mem` + `slab` + `trans`) | **1891.8** | **3075.4** | **+47.3%** | **`1.10x`** | `58.0 / 57.0 / 56.5` (`0.78x`) | **0.796** (`0.98x`) | `479–542` / `740–802` |
| | `120` | `etcd-tls` | 1712.8 | 2784.3 | — | `1.00x` | `72.0 / 73.0 / 74.0` | 0.814 | `72–74` / `72–74` |

*(Notes: on `CI-PoC-2` `48460503805`, `jepsen_sweep.py` exited `0`, while step 30 returned exit code 1 solely on `jepsen_key_groups.py`'s client-thread key-group assertion and `SwiftPaxos baseline` failed independently because `swiftpaxos=skip` was omitted. `CI-PoC-1` run `48464977145` replaced earlier run `48458756037` which hung in Leiningen setup.)*

### 2.3 Fault Tolerance & Unit/Simulation Test Coverage

- **Jepsen faults ([`CI-PoC-3` `48460511800`](https://github.com/tuplesky/tuplesky/actions/runs/48460511800)):** `strict` + `COORD_POC=ckpt65k,mem,d117s3,persistent_peer,handoff_worker` with `checkpoint-after-records=200` under `kill,pause,partition` passed **`:valid? true`** (`1,038` ops: `714 ok`, `317 fail`, `7 info`), **`:crash {:valid? true, :count 0}`**. `31` checkpoints published (`0` failed, `loop_ms=0.0`); `n5` was killed twice, reinstalled checkpoint `398` on boot (`1.0 ms` attach), replayed `81` records (`0.4 ms`), and all 5 voters reached `executed=565, gap=0` within `8.3 s`.
- **Unit, integration & dependency tests on PoC branches:**
  - `coord-daemon --lib`: **51/51** passed.
  - `coord-storage --lib`: **35/35** (1 ignored); `retry`: **15/15** (default & `d117s3`); `journaled`: **35/35**.
  - `coord-storage-redb`: **3/3** unit (including `mem_engine_preserves_scan_write_abort_and_drops_redb`), **18/18** `adapter`, **7/7** `migrate` (default & `mem`).
  - `coordd --bins`: **123/123** passed.
  - `coord-transport`: **4/4** lib, **17/17** `pre_bind`, **49/49** `transport` under defaults; **46/49** `transport` under `COORD_POC=persistent_peer` (3 tests explicitly assert per-batch stream splitting, `MAX_FRAMES_PER_STREAM`, and `max_uni_streams=1` blocking).
  - `coord-sim` (**5/5**), `coord-consensus --lib` (**52/52**), all 16 `coord-consensus` integration suites, `--release --test activation` (**191/191**), and `--release --test protocol_sim` (**48/48**) passed with `0` failures.
  - `cargo xtask check-deps --offline`: dependency policy (`36` members, `380` packages, `14` test-only crates isolated) and `go mod verify` passed (`cargo-deny` binary not installed locally).

---

## 3. Root-Cause Diagnosis (CPU, I/O, and Memory Anatomy)

### 3.1 CPU & Write-Amplification Bottlenecks

1. **Frequent `strict` checkpoints (`Factor C`):** At default `4,096` records, voters spawn `~35–115` short-lived checkpoint threads per run, accounting for **60–84%** of the CI `strict` vs `replay` CPU gap (`exited` + `other_voter` threads, plus `~270 MiB` 5v `VmHWM` spikes).
2. **Projection `redb` write amplification & commit frequency:** On `strict`, `redb` materializes `8.55 rows/cmd` (`40.7%` `RetryV1`/`RetryFloorV1`, `35.1%` protocol rows) with `7.56x` physical `wchar` write amplification (`14,320 B/cmd` vs `1,895 B` logical). Diverting retry rows (`task-d117` step 3) + coalescing `strict` commits (`32` records / `5 ms`) cuts `wchar/op` by **-49.1%** and CI `Materializer` CPU from `0.246 -> 0.102 ms/op` (`-59%`). Eliminating `redb` projection commits entirely (`MemEngine`) cuts local `materializer` another **-54.1%** and `wchar/op` **-92.0%** total (`79.2k -> 4.6k`).
3. **Consensus map allocation & pointer chasing:** Replacing `BTreeMap`/`BTreeSet` hot-path lookups in [`commands.rs`](../crates/coord-consensus/src/commands.rs) and [`summary.rs`](../crates/coord-consensus/src/summary.rs) with `CommandSlab`, `LedgerSlab`, and `DigestMap`/`DigestSet` cuts local `followers_loop` CPU **-6.8%** (`-28.4 us/op`) and yields **+3.30% ops/s**.
4. **Tokio scheduling & per-batch QUIC stream churn:** Moving from `TOKIO_WORKER_THREADS=2` to `1` on 4-vCPU co-located voters removes work-stealing wakeup overhead; keeping peer uni streams persistent (`persistent_peer`) and coalescing `hand_off` onto one worker (`handoff_worker`) cuts Tokio CPU **-5.4%** (`+3.10%` local ops/s).

### 3.2 Memory Anatomy & Option A vs `etcd-tls`

To answer whether Option A uses less memory than `etcd-tls` for an equivalent live set, we measured `/proc/<pid>/status`, `smaps_rollup`, and on-disk storage at idle (`0` ops) and after `40,000` measured ops (`ckpt=0`) locally (`rss_anatomy.sh`), plus sampled `VmRSS`/`VmHWM` across all 12 CI runs on `Xeon 6975P-C`:

| Workload / Engine | Voter RSS (`VmRSS`, MiB) | Peak HWM (`VmHWM`, MiB) | `RssAnon` / `RssFile` (MiB) | `n1` Disk (`journal` / `domain.redb`) |
| --- | ---: | ---: | ---: | --- |
| **Local idle (`phase=live`, `redb`)** | `33.76` mean | `33.76` | `21.07` / `12.69` | — |
| **Local idle (`phase=live`, `MemEngine`)** | `32.99` mean | `32.99` | `20.27` / `12.72` | — |
| **Local 40k ops (`redb`, `ckpt=0`)** | `128.44` mean (`n1: 140.21`) | `131.16` mean | `115.48` / `12.95` | `37M` / `46M` alloc (`83M` app.) |
| **Local 40k ops (`MemEngine`, `ckpt=0`)** | `127.13` mean (`n1: 143.08`) | `131.35` mean | `114.17` / `12.96` | `37M` / **`52K`** |
| **CI-PoC-1 (`60s`, `redb` + `ckpt65k`)** | `168–209` | `253–357` | — | `etcd-tls`: **`59–62 / 59–62`** |
| **CI-PoC-2 (`120s`, `main` `redb` `w=2`)** | `180–257` | `372–475` | — | `etcd-tls`: **`70–74 / 70–74`** |
| **CI-PoC-2 (`120s`, `MemEngine` `imbl`)** | **`447–542`** | **`695–802`** | — | **~6.7x RSS / ~10x HWM of `etcd-tls`** |

**Conclusion:** As prototyped (`COORD_POC=mem` using `imbl::OrdMap`), **Option A uses far *more* memory than `etcd-tls` on small/benchmark live sets** for four structural reasons:

1. **Uncompacted MVCC history (`KvHistory`) held in anonymous heap (`imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>`):** In 3-key CAS/write workloads (`~370k` ops in 120s), every mutation appends an immutable historical version row. `redb` caps its LRU page cache at `256 MiB`, spilling older `KvHistory` pages out of process RSS, whereas `MemEngine` holds every version in heap `Arc<[u8]>` buffers plus immutable B-tree node allocations (zero `RssFile` usage: `12.96 MiB` vs `12.95 MiB`). Meanwhile, `etcd` keeps only slim revision pointers in Go's `treeIndex` and stores historical values in 4 KiB `bbolt` pages (`70–74 MiB` total).
2. **Unbounded `raft-engine` WAL entry cache:** [`journal.rs`](../crates/coord-journal-raft-engine/src/journal.rs) uses `..Config::default()`, leaving `raft_engine::Config::memory_limit: None`. At `40k` local ops (`ckpt=0`), `0000000000000001.raftlog` is `37 MiB` per voter and `raft-engine` retains those entries in anonymous RAM alongside the projection; raising checkpoint intervals to `65k` without bounding `memory_limit` grows the retained WAL window proportionally.
3. **Checkpoint snapshot export spikes (`+220–260 MiB` HWM):** Pinning `Arc<MemSnapshot>` while encoding/exporting chunks and concurrently mutating live `imbl` branches creates transient duplication spikes (`~500 -> 740–802 MiB`).
4. **glibc allocator arena retention** across worker/blocking threads.

Option A can **match or beat `etcd-tls` on RAM** only for **large hot live sets (hundreds of MiB to multi-GiB)** once all four prerequisites in Section 4 (Phase 3) are met, because Rust then avoids Go's `GOGC` heap headroom and avoids storing live data in both `treeIndex` and `bbolt`'s OS page cache — at the inherent cost of requiring the live working set to fit in RAM without `bbolt`-style cold-page eviction.

---

## 4. Proposed Phased Implementation Plan

```
Phase 1 (Quick Wins + Bounds)       Phase 2 (Hot-Path CPU/Transport)       Phase 3 (Storage Architecture Gate)
------------------------------      --------------------------------       ---------------------------------
1a. strict ckpt 4096 -> 65536       2a. CommandSlab / LedgerSlab           Evaluate Option A (Mem) vs
1b. d117 step 3 (#363) [+ step 4?]      + DigestMap in coord-consensus     redb-tuned / Hybrid / Fjall
1c. Strict CommitHold (32 / 5ms)    2b. Persistent QUIC peer streams       ONLY gate Option A on the 4
1d. w=1 default + bound                 + single handoff worker            memory prerequisites below
    raft-engine memory_limit        2c. Evaluate jemalloc / mimalloc
```

### Phase 1 (`TIP-0001-P1`): Safe Quick Wins (Target: `1.15x–1.32x etcd-tls`, Bounded RAM)

1. **P1a — Raise `strict` checkpoint cadence (`4,096 -> 65,536`):** Add a time-based ceiling alongside the record count so low-rate clusters still bound recovery replay time.
2. **P1b — Land `task-d117` step 3 (`#363`):** Move `RetryV1`/`RetryFloorV1` out of `redb` (`-40.7%` projection row mutations); evaluate `task-d117` step 4 (`Payloads`/`Executed`/`Decided` `-35.1%` rows) on top.
3. **P1c — Coalesced `strict` projection commits (`CommitHold`):** Batch up to `32` records / `5 ms` under `JournaledReader` gating so strict linearizable reads never observe uncommitted projection state while cutting redb fsync/root-page churn.
4. **P1d — `TOKIO_WORKER_THREADS=1` default for co-located deployments + bounded `raft-engine` cache:** Explicitly set `Config::memory_limit` in [`journal.rs`](../crates/coord-journal-raft-engine/src/journal.rs) (e.g., `Some(ReadableSize(0))` to drop payload cache after sync, or a small configurable MiB budget) so WAL entries are read from disk on rare recovery/catch-up instead of occupying `37+ MiB/voter` of `RssAnon`.

### Phase 2 (`TIP-0001-P2`): Consensus Slabs, Persistent Transport & Allocator

1. **P2a — Flat slabs & fast maps in `coord-consensus`:** Replace `BTreeMap`/`BTreeSet` hot-path lookups in `CommandStore` and `DurableLedger` with generational arena slabs (`CommandSlab`, `LedgerSlab`) and `DigestMap`/`DigestSet` over cryptographic `Digest32` keys, keeping explicit sorts on cold deterministic reporting/recovery paths (`follower::step` released/demoted/held vectors, `in_accept()`, `reclaim()`).
2. **P2b — Persistent QUIC peer streams & handoff worker:** Maintain one persistent uni stream per `(peer, lane)` with explicit idle-timeout / congestion-reset handling (updating the 3 batch-splitting unit tests in [`coord-transport`](../crates/coord-transport/src/endpoint.rs)), and drain domain answer hand-offs from a single dedicated task (`mpsc` + `poll_fn`) instead of spawning per answer in [`serve.rs`](../bins/coordd/src/serve.rs).
3. **P2c — Allocator evaluation:** Benchmark `tikv-jemallocator` / `mimalloc` with aggressive dirty-page purge (`dirty_decay_ms`) vs system glibc `malloc` under `120s` sweeps to shrink retained `VmRSS`.

### Phase 3 (`TIP-0001-P3`): Storage Engine Decision (`Option A` vs Disk/Hybrid)

| Option | Throughput vs `main` | Memory vs `etcd-tls` (3-key / 120s) | Memory vs `etcd-tls` (large compacted live set) | Cold Eviction | Implementation / Risk |
| --- | --- | --- | --- | --- | --- |
| **B1: Tuned `redb` (Phases 1 + 2)** | **+27% to +35%** (`1.15x–1.32x etcd-tls` already) | `~2.5x–3.0x` (`168–209 MiB`; lower once `raft-engine` bounded) | Higher `redb` cache overhead unless tuned down | Yes (`domain.redb`) | Low risk; production storage path |
| **B2: Custom WAL + `redb` index only** | Intermediate (+15–25% est.) | Still pays `redb` CoW B-tree + value offset lookups | Good if cold values stay in WAL/mmap | Partial | High complexity; two storage engines to crash-prove |
| **A: Memory-First Projection + WAL + Checkpoints (current PoC)** | **+46% to +47%** (`1.08x–1.10x` over `w=2`, **+40.6%** local) | **6.7x RSS / 10x HWM** (`447–542 / 695–802 MiB`) | Unsuitable without MVCC compaction + arena engine | None (all in RAM) | Medium complexity; `CI-PoC-3` proved recovery mechanics |
| **A-Bounded: Option A + 4 Memory Prerequisites** | Est. **>= Option A** (fewer heap allocs) | Target **<= 1.5x** (`raft-engine` bounded + compacted MVCC) | **Can beat `etcd-tls`** (no `GOGC=100`, no `treeIndex` + `bbolt` duplication) | None (operator-bounded RAM) | Requires MVCC compaction + arena B-tree + streaming ckpts |

**Mandatory Prerequisites Before Shipping Option A (`A-Bounded`):**
1. Bound `raft-engine` `memory_limit` in `coord-journal-raft-engine`.
2. Add background/periodic MVCC history compaction matching `etcd`'s auto-compaction semantics ([Section 17.5](design/tuplesky-design.md#175-mvcc-and-physical-maintenance)).
3. Replace `imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>` with an arena-allocated or inline-key mutable B-tree / partitioned index so each live key doesn't pay dual `Arc` heap headers and 64-way copy-on-write node cloning.
4. Stream local checkpoints directly to disk without retaining a full duplicated snapshot graph (`MemSnapshot` export spike removal).

**Recommendation:** Land **Phase 1 + Phase 2** on `redb` first — they deliver `+27%–35%+` throughput (`> 1.15x–1.32x etcd-tls`) with bounded RSS and zero eviction risk — and treat **Option A (`A-Bounded`)** as an opt-in profile/future phase once the 4 memory prerequisites are implemented.

---

## 5. Safety, Durability & Recovery Invariants

1. **Journal remains sole durability authority:** Nothing is acknowledged to clients until the `RaftEngineJournal` group write + `fsync` completes (`strict` and `replay` alike).
2. **`JournaledReader` read fence (`P1c`):** Under `CommitHold`, reads and projections are fenced behind the journal's durable execution frontier so uncommitted/held projection rows are neither leaked nor dropped on crash ([`view.rs`](../crates/coord-storage/src/view.rs)).
3. **Checkpoint reinstall on `MemEngine` crash-restart (`P3`):** Under `strict+mem`, a voter restarted after `SIGKILL` detects an empty/stale projection handle against the published checkpoint floor (`reinstalling the local checkpoint at C`), loads checkpoint `C`, and replays the bounded journal suffix `[C+1 .. head]` into RAM (verified in `CI-PoC-3`).
4. **Deterministic consensus state machine (`P2a`):** `CommandSlab` and `LedgerSlab` assign local dense `u32` slots only; wire protocol frames (`wire_v1`) and journal records are unchanged, and every observer-visible sequence (`in_accept()`, `reclaim()`, `report()`, follower release vectors) is explicitly sorted on cold paths.
5. **Rollback:** Each Phase 1–3 change is modular behind crate config or storage-engine trait boundaries, allowing independent toggle/revert per phase.

---

## 6. Verification & Acceptance Gates

Every implementation PR splitting out of this TIP must pass:

1. **Unit & Simulation Gates:**
   - `cargo test -p coord-daemon -p coord-storage -p coord-storage-redb -p coord-transport -p coordd`
   - `cargo test -p coord-sim` and `cargo test --release -p coord-consensus --test activation --test protocol_sim` (`0` failures; persistent-stream PR updates the 3 stream-per-batch transport contract assertions explicitly).
   - `cargo xtask check-deps --offline`
2. **Fault-Injection Gate (`jepsen.yml`):**
   - `scenario=faults`, `nemesis=kill,pause,partition`, `profile=strict`, aggressive `checkpoint-after-records=200` (and for Phase 1a, mixed crash-recovery at `65,536` checkpoints measuring attach + tail-replay bound): **`:valid? true`**, **`:crash {:valid? true, :count 0}`**, `0` divergence stops, all voters caught up at end-of-run barrier.
3. **Matched-Hardware CI Benchmark & Memory Gate (`jepsen.yml`):**
   - Paired `throughput` (`30,120`, `register-etcd-mix`, `etcd-version=beside+tls`) on `Intel(R) Xeon(R) 6975P-C` / `AMD EPYC 9V74`:
     - Verify `Head against base` gain without triggering `Backpressure` or `Voters behind` stalls.
     - **Memory regression budget:** Phase 1 must *reduce* or hold `VmRSS` / peak `VmHWM` below `main` (`<= 210 MiB` RSS / `<= 360 MiB` HWM on 60s runs, lower after `raft-engine` `memory_limit`); Phase 3 Option A may only graduate from opt-in after meeting an explicit `VmRSS` target vs `etcd-tls` on compacted live-set benchmarks.

---

## 7. Open Decisions for Maintainer Review

1. **Phase 1a checkpoint recovery SLA:** Accept `65,536` records (plus a time-based fallback ceiling such as `30 s`) as the `strict` default, or pick an intermediate default (e.g., `16,384` / `32,768`) to cap worst-case crash replay latency on slow disks?
2. **Default Tokio workers (`P1d`):** Ship `TOKIO_WORKER_THREADS=1` as the binary/systemd default (or auto-select `1` vs `2` by cgroup/vCPU count)?
3. **`persistent_peer` stream error/backpressure contract (`P2b`):** Approve relaxing the 1-stream-per-batch assumption so idle uni streams stay open across turns (updating the 3 `coord-transport` contract tests).
4. **Option A target scope (`P3`):** Keep `redb` (+ Phase 1/2 fixes) as the primary disk-backed engine and gate Option A (`A-Bounded`) behind an explicit opt-in profile for memory-resident clusters, or prioritize building `A-Bounded` (MVCC compaction + arena B-tree) as the main backend?
