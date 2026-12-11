# TIP-0001: Single-Domain Throughput, Tail-Latency, and Memory Optimization

**Status:** Accepted (merged in #365); tasks in [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md#gate-checklist-and-deferred-work) (TIP-0001 amendment)  
**Tracking issue:** [tuplesky/tuplesky#364](https://github.com/tuplesky/tuplesky/issues/364)  
**Related PR:** [tuplesky/tuplesky#363](https://github.com/tuplesky/tuplesky/pull/363) (`task-d117` step 3, merged at `7d13b1b3`)  
**Benchmark baseline:** `main` (`b233be1a`)  
**PoC branches:** [`claude/perf-poc-quick`](https://github.com/tuplesky/tuplesky/tree/claude/perf-poc-quick) (`bbf414c7`), [`claude/perf-poc-suite`](https://github.com/tuplesky/tuplesky/tree/claude/perf-poc-suite) (`606af483`)  
**Related design docs:** [`tuplesky-design.md`](design/tuplesky-design.md), [`tuplesky-batching-rule.md`](design/tuplesky-batching-rule.md), [`tuplesky-prs-plan.md`](design/tuplesky-prs-plan.md)

---

## 1. Summary & Goals

On 4-vCPU single-domain Jepsen throughput sweeps (`register-etcd-mix`, `tmpfs`, `strict`), `main` (`b233be1a`) trails `etcd-tls` on every unflagged `w=2` configuration and on `Intel(R) Xeon(R) Platinum 8573C` (`w=2`: `0.65x` at `4k` / `0.81x` at `65k` `ok/s` on `AMD EPYC 9V45`; `0.71x–0.74x` on `AMD EPYC 9V74`; `0.74x–0.75x` `Completed/s` on `Intel(R) Xeon(R) 6975P-C`; and with `w=1`, `0.77x` at `30c` / `0.82x` at `120c` on `Xeon Platinum 8573C`, `0.90x` at `30c` / `1.04x` at `120c` on `Xeon 6975P-C` where the `120c` `etcd-tls` baseline suffered severe client key-group under-clienting). As established in [#364](https://github.com/tuplesky/tuplesky/issues/364) and isolated in the steelmanned CI runs below, **most of the deficit is attributable to server-side CPU, `redb` projection write-amplification, frequent `strict` checkpointing, and Tokio task/stream scheduling overhead** — not network datagram count or client harness cost.

With the opt-in `COORD_POC` toggles (`ckpt65k,d117s3,hold32_5,persistent_peer,handoff_worker`) and `coord-consensus` slab/digest refactors prototyped on `claude/perf-poc-quick` (`bbf414c7`) and `claude/perf-poc-suite` (`606af483`):

- **Phase 1 + Phase 2 on `redb` beats `etcd-tls@fork` cleanly at `30c` in unconfounded CI pairs (`w=1` vs `w=1` `main`, `120s`, `beside+tls@fork`):**
  - On `Intel(R) Xeon(R) Platinum 8573C` ([`CI-Steelman-1` `48494187570`](https://github.com/tuplesky/tuplesky/actions/runs/48494187570)): at clean `30c`, **`+41.2%`** `Completed/s` over `w=1` `main` (`b233be1a`), reaching **`1.09x` `etcd-tls@fork`** (`2,993 Completed/s`, `0.98x` server CPU/op, `0.76x–0.81x` p99 latency, `203–242 MiB` end `VmRSS` / `423–504 MiB` `VmHWM`, and **`0.94x` unencrypted `etcd@fork`**) — (at `120c`: `+45.4%` vs `main`, `1.19x` `etcd-tls@fork`, `3,147 Completed/s`, `0.92x` CPU/op, `0.88x–1.01x` p99, `200–259 MiB` / `484–579 MiB` `VmHWM`, inflated in part by `etcd-tls@120` under-clienting at `Busy 26.6/120`).
  - On `Intel(R) Xeon(R) 6975P-C` ([`CI-Steelman-2` `48494192634` `base`](https://github.com/tuplesky/tuplesky/actions/runs/48494192634)): at clean `30c`, Phase 1 + Phase 2 on `redb` already reaches **`1.08x` `etcd-tls@fork`** (`3,092 Completed/s`, `1.00x` server CPU/op, `0.73x–0.81x` p99 latency, `198–243 MiB` end `VmRSS` / `463–503 MiB` `VmHWM`, **`0.96x` unencrypted `etcd@fork`**) — (at `120c`: `1.15x` `etcd-tls@fork`, `3,258 Completed/s`, `0.95x` CPU/op, `0.77x–0.85x` p99, `206–264 MiB` / `500–584 MiB` `VmHWM` with `etcd-tls@120` at `Busy 31.3/120`).
- **Isolated Option A (`MemEngine`, `imbl::OrdMap`) adds only `~6%` CI throughput on top of tuned `redb` while multiplying memory (`CI-Steelman-2` `606af483`, `w=1` vs `w=1`, same flags except `,mem`):** **`+6.3%`** `Completed/s` at clean `30c` (`1.15x` `etcd-tls@fork`, **`1.02x` unencrypted `etcd@fork`**; `+6.1%` / `1.22x` at caveated `120c`), while raising end `VmRSS` from `198–264 MiB` to **`454–594 MiB`** (`6.7x–7.5x` `etcd-tls` mean) and peak `VmHWM` to **`690–924 MiB`**.
- **Fault injection & checkpoint boundary status:** [`CI-PoC-3` (`48460511800`)](https://github.com/tuplesky/tuplesky/actions/runs/48460511800) (`strict+mem`, `checkpoint-after-records=200`, `1,038` ops) and [`CI-Steelman-3` (`48491420962`)](https://github.com/tuplesky/tuplesky/actions/runs/48491420962) (Phase 1+2 on `redb`, `append`, `1,838` txns, 43 faults) both passed Jepsen **`:valid? true`** and **`:crash {:valid? true, :count 0}`**. However, `CI-Steelman-3` accumulated only `~2,264` journal records (`< 65,536`, `0` checkpoints triggered), so crash recovery across a `65,536`-record checkpoint boundary on `redb` remains an explicit pre-merge gate (§6).

### Goals and Non-Goals

- **Goals:**
  1. Land **Phase 1 + Phase 2 on `redb`**, plus a streaming checkpoint `Chunker` and `state.cache_bytes` / heap-profile verification, to overtake `etcd-tls` on two CPU generations with bounded steady-state RSS and cold-page eviction.
  2. Attribute non-cache anonymous RSS via a heap profile and fix the actual checkpoint `VmHWM` spike source ([`crates/coord-checkpoint/src/local.rs`](../crates/coord-checkpoint/src/local.rs)) affecting both `redb` and `MemEngine`.
  3. Define exact prerequisites and memory gates before considering a memory-first projection (`Option A`) over tuned `redb` or `coord-storage-fjall` (`Phase 3`).
- **Safety Non-Goals:**
  - Zero relaxation of linearizability, quorum commits, WAL durability (`strict` or `replay`), fenced generation transitions, or crash recovery ([Section 17.16](design/tuplesky-design.md#s17-16)).

---

## 2. Empirical Baseline & PoC Evidence

### 2.1 Local 5-Voter Alternating Pairs (`OPS=40,000`, `WARMUP=2,000`, `CALLERS=120`, `WORKERS=1`)

Each pair alternates 7 runs (`b1 h1 b2 h2 b3 h3 b4`) on tmpfs `strict` (`33% put / 34% get / 33% contended`, 5 frontends) and computes each `head` (`h_i`) against its bracketing `base` mean (`0.5 * (b_i + b_{i+1})`):

| Pair | Comparison (`head` vs `base`) | Ops/s Δ (mean [range]) | Proc CPU (`us/op`) | Breakdown Δ (`lead` / `foll` / `mat` / `app` / `tok` / `exit`) | `get p50 / p99` (ms) | `wchar/op` Δ | `rss5` / `hwm5` Δ (5v, MiB) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **`poc1-quick-stack`** | `ckpt65k,d117s3,hold32_5` vs `main` | **+16.18%** [+12.67..+18.09%] (`1348 -> 1568`) | `1432.2 -> 1212.2` (**-15.4%**) | `-1.4% / -1.5% / -22.2% / +1.0% / -0.4% / -98.2%` | `81.1/208.1 -> 74.9/130.3` | `79,796 -> 40,564` (**-49.1%**) | `669.6->640.6` (`-32.8`) / `930.4->662.8` (**-267.7**) |
| **`poc2-option-a-mem`** | `ckpt65k,mem` vs `ckpt65k` | **+18.25%** [+16.93..+20.70%] (`1456 -> 1727`) | `1317.2 -> 1092.5` (**-17.1%**) | `-6.6% / -6.7% / -54.1% / -0.9% / -5.4% / +31.5%` | `79.6/146.9 -> 67.5/116.2` | `57,415 -> 4,622` (**-92.0%**) | `646.0->636.1` (`-9.9`) / `664.9->659.9` (`-4.0`) |
| **`poc3-flat-slab`** | `perf-poc-suite` (`606af483`, `ckpt65k`) vs `perf-poc-quick` (`bbf414c7`, `ckpt65k`) | **+3.30%** [+2.11..+5.25%] (`1540 -> 1595`) | `1249.4 -> 1208.4` (**-3.3%**) | `-3.1% / -6.8% / -0.1% / -5.1% / -0.5% / -18.2%` | `76.5/130.1 -> 73.1/139.5` | `+0.8%` | `+5.1` / `+5.0` |
| **`poc4-transport`** | `persistent_peer,handoff_worker` (`ckpt65k`) vs `ckpt65k` | **+3.10%** [+1.91..+4.23%] (`1495 -> 1549`) | `1275.8 -> 1237.9` (**-3.0%**) | `-2.2% / -1.9% / -2.6% / -3.7% / -5.4% / -15.9%` | `77.3/151.8 -> 76.3/129.9` | `+2.0%` | `-15.4` / `-15.7` |
| **`poc5-full-radical`** | `perf-poc-suite` (`606af483`) + `ckpt65k,mem,d117s3,persistent_peer,handoff_worker` vs `main` | **+40.56%** [+39.03..+42.15%] (`1370 -> 1930`) | `1409.4 -> 983.8` (**-30.2%**) | `-9.6% / -13.5% / -57.3% / -11.9% / -8.1% / -98.3%` | `79.6/217.9 -> 60.7/105.0` | `79,211 -> 4,620` (**-94.2%**) | `697.8->644.3` (`-47.4`) / `963.6->660.5` (**-303.9**) |

*Notes on Table 2.1:*
- **Arithmetic of `rss5`/`hwm5` deltas:** Parenthesized deltas (`-32.8`, `-47.4`, etc.) are the **mean of the 3 bracketing-pair differences** (`mean_{i=1..3}(h_i - (b_i + b_{i+1})/2)`), whereas the `base->head` pair shows unweighted `mean(b_1..4)->mean(h_1..3)`. Because inner baselines (`b2`, `b3`) carry `2x` weight in bracketed pairing, the two numbers differ when `b1..b4` drift (`b3=644.2 MiB` in `poc5` vs `b1=723.4`, `b2=715.1`, `b4=708.5`).
- **Why local `poc2` (`+18.25%`) > CI isolated `mem` (`+6.1%–6.3%`):** Local `poc2` toggled `,mem` on top of plain `redb ckpt65k` *without* `d117s3` or `hold32_5` (`308.2 us/op` materializer), whereas `CI-Steelman-2` toggled `,mem` on top of tuned `redb` *with* `d117s3 + hold32_5` (`0.098–0.105 ms/op` materializer).

### 2.2 CI 5-Node Docker Benchmarks (`120s`/`60s`, Same-Runner `etcd-tls`, `tmpfs`)

Every TupleSky run and every `etcd`/`etcd-tls` baseline run across the steelmanned pairs ([`CI-Steelman-1` `48494187570`](https://github.com/tuplesky/tuplesky/actions/runs/48494187570), [`CI-Steelman-2` `48494192634`](https://github.com/tuplesky/tuplesky/actions/runs/48494192634)) and earlier exploratory pairs ([`CI-PoC-1` `48464977145`](https://github.com/tuplesky/tuplesky/actions/runs/48464977145), [`CI-PoC-2` `48460503805`](https://github.com/tuplesky/tuplesky/actions/runs/48460503805)) exited `0` with Jepsen **`:valid? true`**, **`:crash {:valid? true, :count 0}`**, `0` timed-out client ops (`shim-stats.txt`), and `0` voters behind (`0 / 0 / 0` commands short / backpressure / catch-up pages on all 4 steelman/exploratory runs except 1 catch-up page each on 3 `CI-PoC-1` `base` voters) — though CI jobs `48494187570`, `48494192634`, and `48460503805` themselves concluded `failure` on the gated `120c` `jepsen_key_groups.py` check (`1–8` short keys; all `30c` TupleSky and `etcd-tls` runs passed `ok`; in `48460503805`, the separate `SwiftPaxos baseline` job also failed because `swiftpaxos: skip` was omitted; see [Key-Group Validity](#key-group-validity-scriptscijepsen_key_groupspy---group-size-10) below).

#### Unconfounded Steelman CI Pairs (`120s`, `w=1` vs `w=1`, `606af483`, `beside+tls@fork`)

Notice the two steelman sweeps landed on two distinct Xeon runner models (`Intel(R) Xeon(R) Platinum 8573C` vs `Intel(R) Xeon(R) 6975P-C`), so `etcd-tls` ratios are strictly **within-run** and should not be compared across runs or CPU models:

| CI Run (Runner CPU) | Concurrency | Side | `ok`/s | `Completed/s` | vs `base` | vs `etcd-tls` | R/W/C `p99` (ms) | Servers CPU/op (ms) | 5v end `VmRSS` / `VmHWM` (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- |
| **`CI-Steelman-1`** (`48494187570`, `120s`) | `30` | `base` (`main` `w=1`, `redb`) | 1410.5 | 2120.1 | — | `0.77x` | `29.5 / 27.5 / 27.5` | 1.372 (`1.56x`) | `175–219` / `367–425` |
| `Xeon(R) Platinum 8573C` (`4 CPUs`) | `30` | `head` (`Phase 1+2` on `redb`, `w=1`) | **1992.0** | **2993.3** | **+41.2%** | **`1.09x`** | `17.0 / 16.0 / 17.0` (`0.76x–0.81x`) | **0.862** (`0.98x`) | `203–242` / `423–504` |
| Isolated: **Phase 1+2 (`redb`) vs `main`** | `30` | `etcd-tls@fork` | 1827.6 | 2744.4 | — | `1.00x` | `21.0 / 21.0 / 22.0` | 0.880 | `68–70` / `68–70` |
| | `120` | `base` (`main` `w=1`, `redb`) | 1329.6 | 2164.2 | — | `0.82x` | `88.0 / 84.0 / 83.5` | 1.316 (`1.53x`) | `186–244` / `410–479` |
| | `120` | `head` (`Phase 1+2` on `redb`, `w=1`) | **1934.7** | **3147.0** | **+45.4%** | **`1.19x`** | `53.5 / 51.0 / 51.0` (`0.88x–1.01x`) | **0.793** (`0.92x`) | `200–259` / `484–579` |
| | `120` | `etcd-tls@fork` | 1633.5 | 2655.1 | — | `1.00x` | `53.0 / 55.0 / 58.0` | 0.862 | `72–73` / `72–73` |
| **`CI-Steelman-2`** (`48494192634`, `120s`) | `30` | `base` (`Phase 1+2` on `redb`, `w=1`) | 2054.1 | 3092.4 | — | `1.08x` | `17.0 / 16.0 / 16.0` (`0.73x–0.81x`) | 0.846 (`1.00x`) | `198–243` / `463–503` |
| `Xeon(R) 6975P-C` (`4 CPUs`) | `30` | `head` (`base` + `mem`, `w=1`) | **2187.6** | **3288.6** | **+6.3%** | **`1.15x`** | `16.0 / 15.0 / 15.0` (`0.70x–0.76x`) | **0.785** (`0.92x`) | **`454–499` / `690–784`** |
| Isolated: **Option A (`mem`) vs `redb`** | `30` | `etcd-tls@fork` | 1897.1 | 2854.0 | — | `1.00x` | `21.0 / 21.0 / 22.0` | 0.849 | `69–70` / `69–70` |
| | `120` | `base` (`Phase 1+2` on `redb`, `w=1`) | 2002.3 | 3258.1 | — | `1.15x` | `52.0 / 49.5 / 49.0` (`0.77x–0.85x`) | 0.771 (`0.95x`) | `206–264` / `500–584` |
| | `120` | `head` (`base` + `mem`, `w=1`) | **2123.1** | **3458.2** | **+6.1%** | **`1.22x`** | `49.5 / 47.0 / 46.5` (`0.73x–0.81x`) | **0.711** (`0.88x`) | **`531–594` / `752–924`** |
| | `120` | `etcd-tls@fork` | 1738.9 | 2826.4 | — | `1.00x` | `61.0 / 61.0 / 64.0` | 0.811 | `73–75` / `73–75` |

*(Unencrypted `etcd@fork` control in `CI-Steelman-1`: `3,168.1 Completed/s` [`1.15x`] at `30c`, `2,930.9` [`1.10x`] at `120c`; in `CI-Steelman-2`: `3,235.0` [`1.13x`] at `30c`, `3,137.2` [`1.11x`] at `120c`. At `30c`, tuned `redb` sits at `0.94x` [`CI-Steelman-1`: `2,993.3 / 3,168.1`] and `0.96x` [`CI-Steelman-2`: `3,092.4 / 3,235.0`] unencrypted `etcd@fork`, while `MemEngine` [`3,288.6 / 3,235.0`] reaches `1.02x`.)*

#### Earlier Exploratory CI Pairs (`CI-PoC-1` & Confounded `CI-PoC-2`)

Kept for provenance; note `CI-PoC-2` bundled `w=2->1`, Phase 1, Phase 2 (`606af483`), and `,mem` against a `w=2` `main` base, and `etcd-tls` drifted `~18%` at `30c` between `CI-PoC-1` and `CI-PoC-2` on the same CPU model:

| CI Run (Runner CPU) | Concurrency | Side | `ok`/s | `Completed/s` | vs `base` | vs `etcd-tls` | R/W/C `p99` (ms) | Servers CPU/op (ms) | 5v end `VmRSS` / `VmHWM` (MiB) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- |
| **`CI-PoC-1`** (`48464977145`, `60s`) | `30` | `base` (`main` `w=1`) | 1511.3 | 2282.8 | — | `0.90x` | `24.5 / 23.5 / 23.5` | 1.218 (`1.36x`) | `155–190` / `259–290` |
| `Xeon(R) 6975P-C` (`w=1` vs `w=1`) | `30` | `head` (`Phase 1` on `redb`) | **1925.0** | **2893.9** | **+26.8%** | **`1.15x`** | `17.5 / 16.5 / 16.5` (`0.60x`) | **0.894** (`1.00x`) | `168–193` / `253–317` |
| | `30` | `etcd-tls` | 1684.6 | 2523.9 | — | `1.00x` | `28.0 / 27.0 / 29.0` | 0.894 | `59–61` / `59–61` |
| | `120` | `base` (`main` `w=1`) | 1471.5 | 2395.5 | — | `1.04x` | `74.0 / 70.0 / 70.5` | 1.114 (`1.19x`) | `183–209` / `313–349` |
| | `120` | `head` (`Phase 1` on `redb`) | **1873.5** | **3044.7** | **+27.1%** | **`1.32x`** | `56.0 / 53.0 / 53.0` (`0.70x`) | **0.810** (`0.86x`) | `173–209` / `327–357` |
| | `120` | `etcd-tls` | 1417.9 | 2303.2 | — | `1.00x` | `81.0 / 75.0 / 76.0` | 0.938 | `60–62` / `60–62` |
| **`CI-PoC-2`** (`48460503805`, `120s`) | `30` | `base` (`main` `w=2`, confounded) | 1463.9 | 2200.1 | — | `0.74x` | `28.0 / 27.0 / 28.0` | 1.332 (`1.64x`) | `180–221` / `372–430` |
| `Xeon(R) 6975P-C` (`w=1` vs `w=2`) | `30` | `head` (`w=1` + `Phase 1+2` + `mem`) | **2137.8** | **3213.2** | **+46.0%** | **`1.08x`** | `16.0 / 16.0 / 16.0` (`0.76x`) | **0.814** (`1.00x`) | `447–493` / `695–720` |
| | `30` | `etcd-tls` | 1989.1 | 2984.0 | — | `1.00x` | `20.0 / 21.0 / 22.0` | 0.814 | `70–72` / `70–72` |
| | `120` | `base` (`main` `w=2`, confounded) | 1282.1 | 2087.7 | — | `0.75x` | `90.5 / 87.0 / 87.0` | 1.350 (`1.66x`) | `188–257` / `411–475` |
| | `120` | `head` (`w=1` + `Phase 1+2` + `mem`) | **1891.8** | **3075.4** | **+47.3%** | **`1.10x`** | `58.0 / 57.0 / 56.5` (`0.78x`) | **0.796** (`0.98x`) | `479–542` / `740–802` |
| | `120` | `etcd-tls` | 1712.8 | 2784.3 | — | `1.00x` | `72.0 / 73.0 / 74.0` | 0.814 | `72–74` / `72–74` |

#### Key-Group Validity (`scripts/ci/jepsen_key_groups.py --group-size 10`)

The workflow gates on `jepsen_key_groups.py` for TupleSky runs and emits a non-gating warning for `etcd`/`etcd-tls` runs:

| CI Run | `30c` Runs (`TupleSky` + `etcd-tls` / `etcd`) | `120c` TupleSky Runs | `120c` `etcd` / `etcd-tls` Runs (Non-Gating Warning) |
| --- | --- | --- | --- |
| **`CI-Steelman-1`** (`48494187570`) | **All 6/6 `ok`** (`none` short, `0` stopped) | `head#1` **`ok`**, `base#1` **`ok`**; `base#2` `4/2598` short (`0.15%`), `head#2` `3/3757` short (`0.08%`) | `etcd-tls` **`651/3180`** short (`Busy 26.6/120`); `etcd` **`1163/3513`** short (`Busy 21.6`) |
| **`CI-Steelman-2`** (`48494192634`) | **All 6/6 `ok`** (`none` short, `0` stopped) | `head#1` `1/4168`, `base#1` `8/3933`, `base#2` `3/3874`, `head#2` `7/4119` (`Busy 71.6–74.5/120`) | `etcd-tls` **`407/3385`** short (`Busy 31.3/120`); `etcd` **`806/3758`** short (`Busy 27.4`) |
| **`CI-PoC-1`** (`48464977145`) | TupleSky **4/4 `ok`**, `etcd-tls@30` **`ok`**; `etcd@30` fails (`1/1809`) | **All 4/4 TupleSky `ok`** (`none` short, `0` stopped) | `etcd-tls` **`250/1375`** short (`Busy 26.7/120`); `etcd` **`220/1791`** short |
| **`CI-PoC-2`** (`48460503805`) | TupleSky **4/4 `ok`**, `etcd-tls@30` **`ok`**; `etcd@30` fails (`1/3967`) | `head#2` **`ok`**; `head#1` `1/3635` (`key 1740`), `base#1` `2/2478`, `base#2` `1/2521` | `etcd-tls` **`233/3334`** short (`Busy 34.6/120`); `etcd` **`539/3751`** short (`Busy 30.2`) |

*Takeaways:* Across all four CI sweeps, **`0` client threads stopped early** on any run, **all `30c` TupleSky and `etcd-tls` runs passed `jepsen_key_groups.py` (`ok`)** — making **`30c` the cleanest unflagged reference step**. At `120c`, `etcd-tls` and `etcd` under-clienting is structural on 4-vCPU runners (`220–1,163` keys short, `Busy clients 21.6–34.6/120`, JVM consuming `0.45–0.70 ms/op` vs `0.17–0.24 ms/op` for TupleSky), whereas failing `120c` TupleSky runs missed only `1–8` out of `2,478–4,168` keys (`< 0.25%`) at `Busy clients ~65–75/120`. Consequently, `120c` TupleSky-vs-`etcd-tls` ratios are higher than `30c` ratios in part because `etcd-tls@120` ran below full `120`-client pressure.

### 2.3 Fault Tolerance & Unit/Simulation Test Coverage

- **Jepsen faults on `redb` Phase 1+2 at `ckpt65k` ([`CI-Steelman-3` `48491420962`](https://github.com/tuplesky/tuplesky/actions/runs/48491420962)):** `606af483` with `COORD_POC=ckpt65k,d117s3,hold32_5,persistent_peer,handoff_worker` (`redb`, `w=1`), `workload=append`, `nemesis=kill,pause,partition` (`43` faults, `1,838` txns: `1,584 ok`, `254 fail`, `0 info`) passed **`:valid? true`**, **`:crash {:valid? true, :count 0}`**, barrier `executed=1329, gap=0` across all 5 voters in `10.3 s`, and `peak_mean_rss=82.1 MiB` (`peak_hwm=92.5 MiB`). Because total journal sequence reached only `~2,264 < 65,536`, **`0` checkpoints fired** in this fault run; `append` + faults exercised journal/recovery tail replay (`recovery_replay_ms=0.9–24.6 ms`, `replayed=0`).
- **Jepsen faults on `strict+mem` at forced `ckpt=200` ([`CI-PoC-3` `48460511800`](https://github.com/tuplesky/tuplesky/actions/runs/48460511800)):** `strict` + `COORD_POC=ckpt65k,mem,d117s3,persistent_peer,handoff_worker` with `checkpoint-after-records=200` under `kill,pause,partition` (`1,038` ops: `714 ok`, `317 fail`, `7 info`) passed **`:valid? true`**, **`:crash {:valid? true, :count 0}`**. `31` checkpoints published (`0` failed, `loop_ms=0.0`); `n5` was killed twice, reinstalled checkpoint `398` on boot (`1.0 ms` attach), replayed `81` records (`0.4 ms`), and all 5 voters reached `executed=565, gap=0` within `8.3 s`.
- **Gap acknowledged:** Crash recovery *after* a `65,536`-record checkpoint publication + long tail replay has not yet been exercised in CI faults (§6 Gate 2).
- **Unit, integration & dependency tests on PoC branches (`bbf414c7` / `606af483`):**
  - `coord-daemon --lib`: **51/51**; `coord-storage --lib`: **35/35** (`1` ignored); `retry`: **15/15** (default & `d117s3`); `journaled`: **35/35**.
  - `coord-storage-redb`: **3/3** unit (including `mem_engine_preserves_scan_write_abort_and_drops_redb`), **18/18** `adapter`, **7/7** `migrate` (default & `mem`).
  - `coordd --bins`: **123/123**.
  - `coord-transport`: **4/4** lib, **17/17** `pre_bind`, **49/49** `transport` under defaults; **46/49** `transport` under `COORD_POC=persistent_peer` (3 tests explicitly assert per-batch stream splitting, `MAX_FRAMES_PER_STREAM`, and `max_uni_streams=1` blocking).
  - `coord-sim` (**5/5**), `coord-consensus --lib` (**52/52**), all 16 `coord-consensus` integration suites, `--release --test activation` (**191/191**), and `--release --test protocol_sim` (**48/48**) passed with `0` failures.
  - `cargo xtask check-deps --offline`: passed exact-pin, boundary-constructor, dependency-graph (`36` members, `380` packages, `14` test-only crates isolated), and `go mod verify` checks, then exited non-zero at the final `cargo-deny` invocation ([`xtask/src/deps.rs:192`](../xtask/src/deps.rs)) because `cargo-deny` is not installed locally (CI runs the full check with `cargo-deny`).

---

## 3. Root-Cause Diagnosis (CPU, I/O, and Memory Anatomy)

### 3.1 CPU & Write-Amplification Bottlenecks

1. **Frequent `strict` checkpoints (`Factor C`):** At default `4,096` records, voters spawn `~35–116` short-lived checkpoint threads per sweep, accounting for **60–84%** of the CI `strict` vs `replay` CPU gap (`exited` + `Voters' other threads` = `0.21–0.32 ms/op`).
2. **Projection `redb` write amplification & commit frequency:** On `strict`, `redb` materializes `8.55 rows/cmd` (`40.7%` `RetryV1`/`RetryFloorV1`, `35.1%` protocol rows) with `7.56x` physical `wchar` write amplification (`14,320 B/cmd` vs `1,895 B` logical). Diverting retry rows (`task-d117` step 3) + coalescing `strict` commits (`CommitHold` `32` records / `5 ms`) cuts local `wchar/op` by **-49.1%** and CI `Materializer` CPU from `0.246 -> 0.101–0.110 ms/op` (`-57%`, `CI-Steelman-1`). Eliminating `redb` projection commits entirely (`MemEngine`) cuts `Materializer` another `-52%` in `CI-Steelman-2` (`0.098–0.105 -> 0.046–0.055 ms/op`), yielding `+6.1%–6.3%` overall CI throughput on `w=1`.
3. **Consensus map allocation & pointer chasing:** Replacing `BTreeMap`/`BTreeSet` hot-path lookups in [`commands.rs`](../crates/coord-consensus/src/commands.rs) and [`summary.rs`](../crates/coord-consensus/src/summary.rs) with `CommandSlab`, `LedgerSlab`, and keyed `DigestMap`/`DigestSet` cuts local `followers_loop` CPU **-6.8%** (`-28.4 us/op`) and yields **+3.30% ops/s**.
4. **Tokio scheduling & per-batch QUIC stream churn:** Moving co-located 4-vCPU voters from `TOKIO_WORKER_THREADS=2` to `1` (`task-d91`) removes work-stealing wakeup overhead; keeping peer uni streams persistent (`persistent_peer`) and coalescing `hand_off` onto one worker (`handoff_worker`) cuts local Tokio CPU **-5.4%** (`+3.10%` ops/s).

### 3.2 Memory Anatomy & Option A vs `etcd-tls`

At `40,000` local ops (`domain.redb` `46 MiB` allocated), `redb` (`128.44 MiB` mean `VmRSS`, `115.48` `RssAnon` / `12.95` `RssFile`) and `MemEngine` (`127.13 MiB`, `114.17` `RssAnon` / `12.96` `RssFile`) initially looked identical because `domain.redb` still fit inside `coordd`'s `64 MiB` cache. To isolate where the `454–594 MiB` `VmRSS` / `690–924 MiB` `VmHWM` comes from under longer runs, we ran a controlled **5-cell 160k-op `tmpfs` probe** (`5` voters, `/proc/<pid>/status` + `smaps_rollup`, `1s` sampler):

| Workload / Cell | 5v Mean End `VmRSS` (MiB) | 5v Mean `VmHWM` / Max Voter `VmHWM` | 5v Mean `RssAnon` / `RssFile` | `n1` Disk (`journal` / `domain.redb` / `ckpt`) | Notes |
| --- | ---: | ---: | ---: | --- | --- |
| **Idle (`phase=live`, 5 cells)** | `32.98–33.87` | `32.98–33.87` / `34.00` | `20.27–21.09` / `12.67–12.78` | — | Binary/shared libs = `~12.7 MiB` `RssFile` |
| **Local 160k `redb-64m-ckpt0`** (`cache=64 MiB`, `ckpt=0`) | **`172.99`** (`n1: 208.01`) | `178.73` / `208.01` | `160.07` / `12.92` | `148.02M` / `171.73M` alloc (`336M` app.) | **Plateaus** once `64 MiB` LRU fills (~70k–80k ops) |
| **Local 160k `redb-64m-ckpt65k`** (`cache=64 MiB`, `3` ckpts) | **`173.62`** (`n1: 193.25`) | `314.54` / **`383.57`** | `160.65` / `12.97` | `148.02M` / `217.22M` alloc (`332M` app.) / `142` chunks (`~140M`) | Identical end RSS (`+0.63`), **`+175.56 MiB` `n1` `VmHWM` spike** (`+190.32` over `n1` end) |
| **Local 160k `redb-8m-ckpt0`** (`cache=8 MiB`, `ckpt=0`) | **`98.21`** (`n1: 130.42`) | `103.38` / `132.81` | `85.25` / `12.96` | `148.02M` / `171.56M` alloc (`252M` app.) | `-74.78 MiB` `VmRSS` vs `64 MiB` (`-74.82` `RssAnon`) |
| **Local 160k `mem-ckpt0`** (`MemEngine`, `ckpt=0`) | **`310.78`** (`n1: 337.09`) | `312.93` / `337.09` | `297.85` / `12.93` | `148.03M` / `0.05M` | **+137.79 MiB** vs `redb-64m`, linear growth (`33->309`) |
| **Local 160k `mem-ckpt65k`** (`MemEngine`, `3` ckpts) | `307.60` (`n1: 336.21`) | `374.26` / **`524.46`** | `294.62` / `12.97` | `148.02M` / `0.05M` / `142` chunks (`~140M`) | Identical end RSS (`-3.18`), **`+188.25 MiB` `n1` `VmHWM` spike** |
| **`CI-Steelman-1` (`120s`, `redb` `Phase 1+2`)** | `203–259` (voters) | `423–579` (voters) | — | `etcd-tls@fork`: `68–73` / `68–73` | Plateauing RSS + checkpoint export `VmHWM` spikes |
| **`CI-Steelman-2` (`120s`, `MemEngine` `imbl`)** | **`454–594`** (voters) | **`690–924`** (voters) | — | `etcd-tls@fork`: `69–75` / `69–75` | **`~6.7x–7.5x` mean `VmRSS`, up to `12.3x` `VmHWM`** |

**Conclusion & Empirical Attribution:** As prototyped (`COORD_POC=mem` using `imbl::OrdMap`), **Option A uses far *more* memory than both `redb` and `etcd-tls`** for four verified reasons:

1. **Uncompacted `KvHistory` in anonymous heap (`imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>`) vs `redb` `64 MiB` LRU / `etcd` mmapped `bbolt`:** `coordd` sets `redb`'s cache to **`64 MiB`** (`StateConfig::default_cache_bytes()` in [`config.rs:415`](../crates/coord-daemon/src/config.rs) -> [`store.rs:457`](../bins/coordd/src/store.rs), overriding `coord-storage-redb`'s standalone default of `256 MiB`). `redb`'s page cache is **in-process anonymous memory**, not file-backed `mmap`: across all cells, `RssFile` stays constant at `12.7–13.0 MiB` (process binaries/libs). Below `64 MiB` (`40k` ops, `46 MiB` `domain.redb`), `redb` and `MemEngine` match (`128.4` vs `127.1 MiB`); past `64 MiB` (`160k` ops, `171.7 MiB` `domain.redb`), `redb` evicts older `KvHistory` B-tree pages and plateaus (`172.99 MiB` at `64 MiB` cache; `98.21 MiB` at `8 MiB` cache), while `mem-ckpt0` climbs linearly to `310.78 MiB` even with zero checkpoints (`454–594 MiB` in 120s CI runs). Note that **`etcd`'s auto-compaction is also off by default (`--auto-compaction-retention=0`)** in [`jepsen_etcd.sh`](../scripts/ci/jepsen_etcd.sh); `etcd-tls` stays at `69–75 MiB` RSS uncompacted because `bbolt` keeps historical values in file-backed/mmapped OS pages (`RssFile`/page-cache reclaimable) while Go's `treeIndex` holds slim revision pointers, whereas `MemEngine` holds every historical value in `Arc<[u8]>` + copy-on-write `imbl` nodes inside `RssAnon`.
2. **Checkpoint export RAM buffering (`VmHWM` spikes directly measured on *both* `redb` and `MemEngine`):** In [`local.rs:319,363`](../crates/coord-checkpoint/src/local.rs), `Chunker` accumulates all compressed chunks (`chunks: Vec<ChunkV1>`) in RAM during `export_local` before writing any file. Both checkpoint-enabled probe cells export `142` ~1 MiB chunks (`~140 MiB`) and spike `n1` `VmHWM` almost equally above end `VmRSS` before dropping back down: **`193.25 -> 383.57 MiB` (`+190.32 MiB`) in `redb-64m-ckpt65k`** (`1s` sampler `5v` mean spikes to `272.27 MiB` then returns to `165 MiB`) and **`336.21 -> 524.46 MiB` (`+188.25 MiB`) in `mem-ckpt65k`** — consistent with `CI-Steelman-1`'s `redb` (`423–579 MiB` `VmHWM`) and `CI-Steelman-2`'s `MemEngine` (`690–924 MiB` `VmHWM`) spikes, where CI concurrency and `MemEngine` snapshot retention across concurrent `imbl` mutations widen the absolute range.
3. **Why `raft-engine` is *not* caching `.raftlog` payloads in `RssAnon`:** At pinned rev `097c499` ([`Cargo.toml:140`](../Cargo.toml), `default-features = false`), `MemTable` holds only `entry_indexes: VecDeque<ThinEntryIndex>` (tens of bytes per entry), reading payloads from disk; `Config::memory_limit` bounds the index only under the nightly `swap` feature and is ignored otherwise (`Config::sanitize` logs `"memory-limit will be ignored because swap feature is disabled"`). Our `redb-8m-ckpt0` cell (`148.02 MiB` `.raftlog` on disk alongside just `85.25 MiB` total `RssAnon`) empirically rules out a payload WAL cache; exact breakdown of the remaining `~85 MiB` (after `8 MiB` `redb` cache) across `ThinEntryIndex`, `imbl` `RecoveryMap`, consensus tables, and Tokio/Quinn buffers requires a heap profile.
4. **Allocator behavior:** `coordd` already uses `mimalloc::MiMalloc` ([`main.rs:45`](../bins/coordd/src/main.rs), [`task-d60`](design/tuplesky-prs-plan.md#task-d60) step 1), not glibc `malloc`; residual `~20 MiB` idle `RssAnon` + post-spike retention warrants heap profiling and purge tuning rather than a blind allocator swap.

Option A can **match or beat `etcd-tls` on RAM** only for **large compacted/hot live sets** after all prerequisites in §4 (Phase 3) are met, because Rust then avoids storing live values in both `treeIndex` and `bbolt`'s OS page cache — at the inherent cost of requiring the hot working set to fit in RAM without `bbolt`-style cold-page eviction.

---

## 4. Proposed Phased Implementation Plan

```
Phase 1 (Quick Wins + Bounds)          Phase 2 (Hot-Path CPU/Transport)       Phase 3 (Storage Architecture Gate)
---------------------------------      --------------------------------       ---------------------------------
1a. strict ckpt 4096 -> 65536          2a. CommandSlab / LedgerSlab           Compare Tuned redb (B1) vs
1b. d117 s3 (landed #363) [+ s4?]          + summary.rs DigestMap             Hybrid (B2) / Fjall (B3) / Option A
1c. Strict CommitHold (§17.3.4)        2b. Persistent QUIC peer streams       Gate Option A on streaming ckpts,
1d. Co-located w=1 guidance +              + single handoff worker            MVCC compaction, arena B-tree &
    streaming Chunker + cache tuning   2c. Heap profile + mimalloc/jemalloc   heap-profiled RSS budget
```

### Phase 1: Safe Quick Wins & Checkpoint Memory Fix (Measured `1.08x–1.09x etcd-tls@fork` at clean `30c`; `1.15x–1.19x` at caveated `120c` on `redb`)

1. **P1a — Raise `strict` `checkpoint_after_records` (`4,096 -> 65,536`):** Updates `DEFAULT_CHECKPOINT_AFTER_RECORDS` in [`crates/coord-daemon/src/config.rs`](../crates/coord-daemon/src/config.rs) to match the `replay` default justified in [`task-d51`](design/tuplesky-prs-plan.md#task-d51). Note that existing `LimitsConfig::checkpoint_after_seconds` ([`config.rs:51-63,1028-1042`](../crates/coord-daemon/src/config.rs)) enforces a **minimum** interval between checkpoints (`AND`-semantics: both record count and elapsed time must pass; `0` under `strict`, `30 s` under `replay`). Crash replay length is already bounded by **record count** (`<= 65,536`), not wall time; if maintainers want to bound **journal disk retention** on low-rate domains, add a separate `OR`-semantics ceiling knob (e.g., `checkpoint_max_seconds`) rather than conflating it with `checkpoint_after_seconds`.
2. **P1b — `task-d117` step 3 (Landed: [`#363`](https://github.com/tuplesky/tuplesky/pull/363) merged to `main` at `7d13b1b3`, `STORE_FORMAT_VERSION` `5 -> 6`) + remaining step 4:** Step 3 is already on `main`, diverting `RetryV1`/`RetryFloorV1` out of `redb` (`-40.7%` projection row mutations; [`task-d117`](design/tuplesky-prs-plan.md#task-d117), [Section 17.17](design/tuplesky-design.md#s17-17)). Two consequences apply: (i) `CI-Steelman-1`/`2` measured the PoC `COORD_POC=d117s3` toggle against `b233be1a` (`format 5`), which is functionally equivalent in diverting `retry_v1`/`retry_floor_v1` to `RecoveryMap` (`#363`'s own local pair vs `b233be1a` measured a steady materializer saving of `-6 to -11 us/op` [`140 -> 129 us/op` in 5/5 pairs at `120c strict`], with overall servers' CPU and completions staying within machine noise), while `#363` also bumps `STORE_FORMAT_VERSION` `5 -> 6` and pins the map cleanly in `GatedReader::snapshot`; and (ii) future Phase 1/2 PRs benchmarked against `>= 7d13b1b3` already include step 3's share, so §6 head-vs-base CI deltas will be smaller than the `+41.2%`/`+45.4%` gain measured against `b233be1a`. Remaining `P1b` work is evaluating `task-d117` step 4 (`Payloads`/`Executed`/`Decided` `-35.1%` rows) on top.
3. **P1c — Coalesced `strict` projection commits (`CommitHold`, amending [Section 17.3.4](design/tuplesky-design.md#s17-3-4)):** `CommitHold` (`32` records / `5 ms`, [`task-d86`](design/tuplesky-prs-plan.md#task-d86)) already exists in [`config.rs:491-510`](../crates/coord-daemon/src/config.rs) and [`journaled.rs:214-238`](../crates/coord-storage/src/journaled.rs), and is intentionally refused under `strict` ([`journaled.rs:3901-3907,3981-3985,4140-4143`](../crates/coord-storage/src/journaled.rs)) per [`task-d86`](design/tuplesky-prs-plan.md#task-d86) ("the design is amended by this task only if a commit cadence reaches `strict`"). P1c requires that **§17.3.4 amendment** and is safe under `strict` because:
   - `RaftEngineJournal` syncs every record durably (`sync=true`) before ack/lowering, so held records are already durable.
   - `GatedReader` (`view.rs`) fences readers behind the projection's durable execution frontier; barrier reads, settle (`ask_cause`), watches, and checkpoints call `request_projection_commit` / `request_projection_commit_for` so a waited record flushes immediately (`0 ms` starvation at low load).
   - Every projection commit under `strict` still issues a durable `redb` `sync=true` transaction (no `DurableCadence` volatile commits from [`task-j06`](design/tuplesky-prs-plan.md#task-j06)), so a crash replays at most the `<= 32` held records from the journal.
4. **P1d — Co-located `worker_threads` guidance, streaming `Chunker`, & `state.cache_bytes` tuning:**
   - **Tokio workers:** `[runtime] worker_threads` already exists from [`task-d91`](design/tuplesky-prs-plan.md#task-d91) ([`config.rs:235-249`](../crates/coord-daemon/src/config.rs)), which intentionally kept Tokio's default `"until a node with cores of its own is read"`. Since all current benchmarks are 5-voters-on-4-vCPU co-located clusters — where isolated `voter-workers=1` vs `2` in [`CI-3` `48415443851`](https://github.com/tuplesky/tuplesky/actions/runs/48415443851) (`AMD EPYC 9V74`, `strict`, `b233be1a`; all `4/4` `30c` TupleSky runs passed `jepsen_key_groups.py` `ok`, while the job concluded `failure` on `1–2` short keys in `120c`) cut Tokio CPU **`-16.8%`** (`30c`: `0.385 -> 0.321 ms/op`) and **`-17.1%`** (`120c`: `0.331 -> 0.275 ms/op`), with indicative `Completed/s` changes of `+2.1%` / `+1.9%` — keep `None` (Tokio default) until dedicated-core hardware is measured, and configure `worker_threads = 1` explicitly in co-located CI/deployment configs.
   - **Memory levers (replacing no-op `raft-engine` `memory_limit`):** Stream chunks directly to disk inside `Chunker` ([`crates/coord-checkpoint/src/local.rs:319,363`](../crates/coord-checkpoint/src/local.rs)) to remove the checkpoint export `VmHWM` spike directly measured on both `redb-64m-ckpt65k` (`+190.32 MiB`) and `mem-ckpt65k` (`+188.25 MiB`, up to `+180–330 MiB` in CI), and benchmark lowering `state.cache_bytes` (`16–32 MiB` vs `64 MiB` default) on `redb`.

### Phase 2: Consensus Slabs, Persistent Transport, & Heap Profile

1. **P2a — Flat slabs & fast maps in `coord-consensus` (`606af483` delta over `task-d60` step 3):** Keyed `DigestMap`/`DigestSet` ([`digest.rs`](../crates/coord-consensus/src/digest.rs), [`task-d60`](design/tuplesky-prs-plan.md#task-d60) step 3) are already on `main` in `commands.rs`, `follower.rs`, and `leader.rs`. P2a's exact delta is introducing generational arena slabs (`CommandSlab` in `commands.rs`, `LedgerSlab` in `summary.rs`) and extending `DigestMap`/`DigestSet` to `summary.rs` (`entries.sort_by_key(...)`), while preserving `digest.rs`'s strict lookup-only rule and sorting `follower.rs`'s `released`, `demoted`, and `held` vectors explicitly on cold paths.
2. **P2b — Persistent QUIC peer streams & handoff worker (`bbf414c7` delta over `task-d61`):** Batching per-turn peer frames onto a stream is already merged (`task-d61`). P2b's delta is retaining one persistent unidirectional stream per `(peer, lane)` across turns (re-opening on write/timeout error and updating the 3 batch-splitting unit tests in [`endpoint.rs`](../crates/coord-transport/src/endpoint.rs)), plus draining client answer hand-offs in a single dedicated task (`drive_answers` + `UnboundedSender` in [`serve.rs`](../bins/coordd/src/serve.rs)) instead of double-spawning per answer.
3. **P2c — Heap profile & `mimalloc` tuning:** Run a heap profiler (`dhat` or `jemalloc` prof build) across `160k` ops on `redb-8m` to decompose the non-cache `~85 MiB` `RssAnon`, then benchmark `mimalloc` (`bins/coordd/src/main.rs:45`) purge tuning (`MIMALLOC_PURGE_DELAY`) vs `tikv-jemallocator`.

### Phase 3: Storage Engine Decision (`Option A` vs Disk/Hybrid/Fjall)

| Option | Throughput vs `main` (`w=1` vs `w=1`) | Memory vs `etcd-tls` (3-key / 120s) | Memory vs `etcd-tls` (large compacted live set) | Cold Eviction | Qualification / Risk |
| --- | --- | --- | --- | --- | --- |
| **B1: Tuned `redb` (Phases 1 + 2)** | **`+41.2%`** (`30c`; `+45.4%` at `120c`) on `8573C`: **`1.09x` `etcd-tls@fork` at `30c`** (`0.94x` `etcd@fork`; `1.19x` caveated `120c`), **`1.08x` at `30c`** on `6975P-C` (`0.96x` `etcd@fork`; `1.15x` caveated `120c`) | `~2.9x–3.6x` end RSS (`198–264 MiB`; lower with `state.cache_bytes` tuning & streaming `Chunker`) | Plateau-bounded (`redb` cache cap) | Yes (`domain.redb`) | Low risk; production storage & faultkit path |
| **B2: Custom WAL + `redb` index only** | Unmeasured (est. intermediate between `redb` and `Mem`) | Still pays `redb` CoW B-tree + offset lookups | Good if cold values stay out of RAM | Partial | High complexity; two storage engines to crash-prove |
| **B3: `coord-storage-fjall` (LSM projection)** | Unmeasured on CI | Likely `etcd`-like or tunable block-cache RSS | Good with bounded block cache + compaction | Yes (SSTs) | Currently **`CRATE_ROLE = "test-only"`** ([`lib.rs:39`](../crates/coord-storage-fjall/src/lib.rs)), never linked in production; needs production wiring, `task-j05` faultkit parity, & read/compaction benchmarking |
| **A: `MemEngine` (`imbl`, current PoC)** | **Only `+6.3%` (`30c`)** (`+6.1%` at `120c`) over `redb` `B1` (**`1.15x` `etcd-tls@fork` / `1.02x` `etcd@fork` at `30c`**; `1.22x` caveated `120c`, `CI-Steelman-2`; `CI-PoC-2`'s `+46–47%` bundled `w=2->1` + P1 + P2) | **`~6.7x–7.5x` RSS / up to `12.3x` HWM** (`454–594` / `690–924 MiB`) | Unsuitable without MVCC compaction + arena engine | None (all in RAM) | Medium risk; `CI-PoC-3` proved `ckpt=200` faults; throughput upside over `B1` is narrow (`~6%`) |
| **A-Bounded: Option A + 3 Memory Prerequisites** | Est. `>=` Option A (fewer heap allocs) | Target bounded (compacted MVCC + streaming `Chunker`) | **Can beat `etcd-tls`** (avoids `treeIndex` + `bbolt` OS cache duplication on hot working set) | None (RAM-bound) | Requires streaming `Chunker`, MVCC compaction, and arena/inline B-tree |

**Mandatory Prerequisites Before Shipping Option A (`A-Bounded`):**
1. **Streaming local checkpoint export (`Chunker`):** Stream serialized chunks incrementally to disk ([`local.rs:319,363`](../crates/coord-checkpoint/src/local.rs)) instead of retaining `Vec<ChunkV1>` (also removes `B1` `redb` `VmHWM` spikes, directly confirmed in `redb-64m-ckpt65k`).
2. **Background/periodic MVCC history compaction ([Section 17.5](design/tuplesky-design.md#s17-5)):** Reclaim dead `KvHistory` versions in RAM (whereas `etcd` keeps uncompacted values in file-backed/mmapped `bbolt` pages).
3. **Arena/inline-key mutable B-tree + heap-profiled RAM budget:** Replace `imbl::OrdMap<Arc<[u8]>, Arc<[u8]>>` with an arena-allocated or inline-key mutable structure to avoid per-key dual `Arc` headers and 64-way CoW node cloning, verified against a heap profile. *(Note: `raft-engine` `memory_limit` is removed as a prerequisite because §3.2 proved `MemTable` does not hold `.raftlog` payloads and `memory_limit` is a no-op without nightly `swap`.)*

**Recommendation:** Land **Phase 1 + Phase 2 on `redb` (`B1`) + streaming `Chunker` + `state.cache_bytes` tuning** first — `CI-Steelman-1` and `CI-Steelman-2` prove `B1` delivers **`+41.2%`** (`30c`, `+45.4%` at `120c`) over `b233be1a` `main` and **`1.08x–1.09x etcd-tls@fork` at clean `30c`** (`0.94x–0.96x` unencrypted `etcd@fork`; `1.15x–1.19x` at caveated `120c`) across both Xeon generations with plateauing RSS and disk-backed cold eviction. Keep Option A deferred behind its `A-Bounded` prerequisites given its modest `+6.3%` (`30c`) incremental CI gain over tuned `redb`, and optionally benchmark `coord-storage-fjall` (`B3`) if lower tail write-amplification is needed later.

---

## 5. Safety, Durability & Recovery Invariants

1. **Journal remains sole durability authority:** Nothing is acknowledged to clients until the `RaftEngineJournal` group write + `fsync` completes (`strict` and `replay` alike).
2. **`JournaledReader` read fence, §17.3.4 invariant amendment, & `CommitHold` rustdoc (`P1c`):** Under `strict` `CommitHold`, readers (`GatedReader`) are fenced behind the journal's durable execution frontier; barrier reads, settle, watches, and checkpoints call `request_projection_commit` / `request_projection_commit_for` so no caller blocks waiting on an unrequested hold; projection commits still flush with `sync=true` before advancing the durable projection frontier, and crash recovery replays the `<= 32` held journal records cleanly ([`view.rs`](../crates/coord-storage/src/view.rs), [`journaled.rs:214-238`](../crates/coord-storage/src/journaled.rs)). The `P1c` implementation PR must amend [Section 17.3.4](design/tuplesky-design.md#s17-3-4) explicitly against both its invariant list (*"the projection must have replayed the journal before the node answers"*) and the rationale *"under `strict` every commit is the record's durability as well"*, **and update the matching `CommitHold` rustdoc in [`crates/coord-storage/src/journaled.rs:214-238`](../crates/coord-storage/src/journaled.rs) in the same PR**.
3. **Crash recovery across checkpoints (`P1a`, `P3`):** `CI-PoC-3` verified `strict+mem` checkpoint reinstall (`C=398`, `81`-record tail replay) at `ckpt=200` under `kill,pause,partition`, and `CI-Steelman-3` verified `redb` Phase 1+2 (`append`, 43 faults) with `gap=0` across all 5 voters; multi-epoch crash-recovery *after* a `65,536`-record checkpoint on `redb` must be verified in §6 Gate 2 before flipping `DEFAULT_CHECKPOINT_AFTER_RECORDS`.
4. **Deterministic consensus state machine (`P2a`):** `CommandSlab` and `LedgerSlab` assign local dense `u32` slots only; wire protocol frames (`wire_v1`) and journal records are unchanged. Every collection using `DigestMap`/`DigestSet` ([`digest.rs:9-23`](../crates/coord-consensus/src/digest.rs)) obeys the strict module invariant (**no iteration of `DigestMap`/`DigestSet` may produce an effect**), and every observer/protocol-visible sequence (`follower.rs` `released`, `demoted`, `held`; `summary.rs` `entries`; `in_accept()`; `reclaim()`) is explicitly sorted on cold paths.
5. **Per-lever reversibility & deployment class:**
   - **Config-gated (runtime TOML / env, zero code revert):** `P1a` `limits.checkpoint_after_records`, `P1d` `[runtime] worker_threads` and `state.cache_bytes`, `P2c` `mimalloc` env tuning.
   - **Config-gated + design amendment:** `P1c` `CommitHold` under `strict` (amends [Section 17.3.4](design/tuplesky-design.md#s17-3-4); reversible via config once gated or code revert).
   - **Code-only / git-revert:** `P1d` streaming `Chunker`, `P2a` `CommandSlab`/`LedgerSlab`/`summary.rs` slabs, `P2b` persistent QUIC stream contract (`endpoint.rs`) & `drive_answers` (`serve.rs`).
   - **Code revert + store format boundary (detect/refuse + re-provision):** `P1b` (`task-d117`) increments `STORE_FORMAT_VERSION` ([`registry.rs:161-185`](../crates/coord-store-api/src/registry.rs): `4 -> 5` in step 2; `5 -> 6` in now-merged [`#363`](https://github.com/tuplesky/tuplesky/pull/363), and a further bump for step 4) and stops writing diverted tables to the projection. Rolling back to an older binary does **not** convert on-disk stores: `coord-storage-redb` (`OpenError::Format` in [`lifecycle.rs:810-845`](../crates/coord-storage-redb/src/lifecycle.rs)) and `IntakeIndex::build_through` (`ErrorClass::Unsupported` in [`intake.rs:455-470`](../crates/coord-storage/src/intake.rs)) detect and refuse any mismatched `meta_v1.format_version` at open. For alpha (no deployed live stores), fail-stop detection on downgrade plus fresh store re-provisioning (or restoring from a pre-upgrade logical backup, per `#363` / [Section 17.17](design/tuplesky-design.md#s17-17) point 1) is the accepted rollback contract; an offline format converter is deferred as a release condition only if a deployment requires it.
   - **Profile / compile-gated (`Phase 3`):** Option A (`A-Bounded`) or `coord-storage-fjall` (`B3`).

---

## 6. Verification & Acceptance Gates

Every implementation PR splitting out of this TIP must pass:

1. **Unit & Simulation Gates:**
   - `cargo test -p coord-daemon -p coord-storage -p coord-storage-redb -p coord-transport -p coordd`
   - `cargo test -p coord-sim` and `cargo test --release -p coord-consensus --test activation --test protocol_sim` (`0` failures; the `P2b` persistent-stream PR updates the 3 stream-per-batch `coord-transport` contract assertions explicitly).
   - `cargo xtask check-deps --offline` (with `cargo-deny` installed, as in CI).
2. **Fault-Injection Gate (`jepsen.yml`):**
   - `scenario=faults`, `nemesis=kill,pause,partition`, `profile=strict`: both aggressive `checkpoint-after-records=200` **and** a high-volume Phase 1a run that triggers **`>= 1` `65,536`-record checkpoint publication followed by voter kills and multi-thousand-record tail replay** — requiring **`:valid? true`**, **`:crash {:valid? true, :count 0}`**, `0` divergence stops, and all voters caught up (`gap=0`) at the end-of-run barrier.
3. **Matched-Hardware CI Benchmark & Memory Gate (`jepsen.yml`):**
   - Paired `throughput` (`concurrency=30,120`, `time-limit=120`, `register-etcd-mix`, `etcd-version=beside+tls@fork`, `voter-workers=1/1`) on same-runner hardware:
     - Verify incremental `Head against base` gain without `Backpressure` or `Voters behind` stalls, and require **`30c` `jepsen_key_groups.py` = `ok`** (`0` short keys) on both TupleSky and `etcd-tls` while reporting `120c` key-group diagnostics transparently. *(Because [`#363`](https://github.com/tuplesky/tuplesky/pull/363) already landed `P1b` step 3 on `main` at `7d13b1b3`, PRs benchmarked against `>= 7d13b1b3` will show a smaller head-vs-base delta than the `+41.2%`/`+45.4%` measured over `b233be1a`; gate on the slice's own net gain + `30c` ratio vs `etcd-tls@fork`.)*
     - **Memory gate (PoC-calibrated regression guardrail):** Metric = **mean of the 5 voters' end `VmRSS` per concurrency step, averaged across complete runs in the pair**. Because raising `ckpt` from `4,096 -> 65,536` intentionally trades a slightly fuller `redb` cache working set and fewer resets for higher throughput (`CI-Steelman-1` `5v` mean end `VmRSS`: `+13.3%` [`191.6 -> 217.1 MiB`] at `30c`, `+7.7%` [`201.4 -> 216.8 MiB`] at `120c`; `CI-PoC-1`: `+2.0%` at `30c`, `-2.7%` at `120c`), pre-tuning Phase 1+2 PRs must: (a) keep that `5v` mean end `VmRSS` within **`<= 15%` above `main`** at equal `state.cache_bytes` — note this `<= 15%` budget was calibrated on `CI-Steelman-1`'s own PoC result as a regression guardrail rather than a standalone RSS reduction claim prior to `state.cache_bytes` tuning + heap profiling — and (b) once streaming `Chunker` (`P1d`) lands, eliminate the checkpoint export `VmHWM` spikes measured on both `redb-64m-ckpt65k` and `mem-ckpt65k` (`+176–190 MiB` locally; up to `+180–330 MiB` in CI, targeting `VmHWM <= steady_VmRSS + 64 MiB`). Option A may only graduate from opt-in after meeting an explicit `VmRSS`/`VmHWM` target against `etcd-tls@fork` on compacted large-live-set benchmarks.

---

## 7. Open Decisions for Maintainer Review

**Disposition (Dec 10).** The plan's TIP-0001 amendment records each answer:
1. Strict goes to `65,536` records (`task-d51`, #367), gated on its replay time measured on the runner. No `checkpoint_max_seconds` knob is added now.
2. Strict `CommitHold` is taken as `task-d86`'s next step, because its code is replay's hold with the profile checks lifted. §17.3.4 is amended first.
3. `worker_threads` stays at Tokio's default in the binary, and co-located deployments set `1` (`task-d91`).
4. Persistent peer streams are `task-d129`, kept only on their own runner pair.
5. Tuned `redb` (B1) is the storage path. Option A and `coord-storage-fjall` are deferred.

The questions as they were put:


1. **Phase 1a checkpoint recovery SLA & low-rate disk bound:** Accept `65,536` records as the `strict` default ([`task-d51`](design/tuplesky-prs-plan.md#task-d51) scale), or pick an intermediate default (`16,384` / `32,768`), and decide whether to add a separate `OR`-semantics `checkpoint_max_seconds` knob to cap journal disk growth on low-rate domains without conflating it with `checkpoint_after_seconds`'s `AND`-semantics minimum interval.
2. **Design amendment for `strict` `CommitHold` (`P1c`):** Approve amending [Section 17.3.4](design/tuplesky-design.md#s17-3-4) so `strict` enables `CommitHold` (`32` records / `5 ms`) while preserving `sync=true` durability on every projection commit and `request_projection_commit` bypass on reads/barriers.
3. **Co-located `worker_threads = 1` vs Tokio default (`P1d`):** Confirm keeping `RuntimeConfig.worker_threads = None` as the safe binary default per [`task-d91`](design/tuplesky-prs-plan.md#task-d91) until dedicated multi-core nodes are tested, while defaulting `worker_threads = 1` in co-located 4-vCPU CI/deployment configs.
4. **`persistent_peer` stream contract (`P2b`):** Approve relaxing the 1-stream-per-batch assumption so idle uni streams stay open across turns (updating the 3 `coord-transport` contract tests).
5. **Phase 3 backend direction:** Ship **Phase 1 + Phase 2 + streaming `Chunker` on `redb` (`B1`)** as the primary storage path, and decide whether to fund `A-Bounded` (only `~6%` incremental CI throughput upside over `B1` on 3-key workloads) or qualify `coord-storage-fjall` (`B3`) for lower write amplification.
