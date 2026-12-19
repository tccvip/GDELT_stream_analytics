# Chapters 6 and 7 — Windowed Analytics, Burst Detection, and Performance & Scalability Experiments

> **Status:** Draft 3 (English, 2026-12-14: E01 paced and max rate, E02 manifest analysis, E03 1 vs. 2 workers, E04 2-day vs. 9-day, §7.10; all GKE runs h-run2/h3/h4/h6 included), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** Chapter 6 directly serves *Analytics* (10%) and supports *Streaming processing correctness* through oracle agreement. Chapter 7 directly serves *Throughput and scalability experiments* (15%) and supports *Storage and data model* through supplementary volume scaling (E04).
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured · **[TBD]** pending experiment. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path). All timestamps are UTC; windows are half-open `[T − W, T)`.

---

# Chapter 6. Windowed Analytics & Burst Detection

## 6.1 Mandatory Analytical Metric Catalogue

All seven mandatory analytical functions (`A01`–`A07`, `problem.md` §5; `docs/project/business_problem.md`) evaluate over a declared canonical Silver population, a half-open UTC interval `[T − W, T)`, and a pinned policy version. Records are filtered to `[T − W, T)` **before** taking distinct identities or unioning labels. `DISPUTED` and required-field-invalid rows are excluded with explicit exclusion counts; optional missing dimensions are retained in an `unknown` bucket rather than dropped; partial windows disclose coverage and never masquerade as complete zeros.

| Metric ID | Definition, Grain & Formula | Denominator & Edge-Case Handling |
|---|---|---|
| **A01** Event activity by country & time | $n_c = \lvert\{\text{event\_id} \text{ with ActionGeo\_CountryCode} = c\}\rvert$ in `events_feed_union_v1` using `DATEADDED`; total $E = \sum_c n_c + n_{\text{unknown}}$ | Counts sum exactly to $E$; `unknown` country retained explicitly. Actor affiliation and occurrence-date views are separate optional dimensions |
| **A02** Event-category distribution | Same eligible $E$, grouped separately by `EventRootCode`, `EventBaseCode`, or `EventCode`: $\text{share}_k = \frac{n_k}{E}$ | Denominator is $E$. Hierarchy levels are never mixed in one denominator. When $E = 0$, counts are `0` and shares are `unavailable` |
| **A03** Emerging themes & entities | For each theme, person, or organization label $d$ in `web_documents_v1` (base GKG lists, exact-label grammar): $x_d = \lvert\{\text{doc\_key} : d \in \text{labels}(\text{doc\_key})\}\rvert$, share $p_d = \frac{x_d}{N}$ | $N = \lvert\{\text{eligible WEB doc\_key}\}\rvert$, including documents with **zero** labels. Because one document carries multiple labels, $\sum_d x_d$ may exceed $N$. Reports label kind, source diversity (distinct `SourceCommonName`), and evidence identifiers |
| **A04** Media-attention trends | From WEB Mentions within `mention_observed_at`: per-event $m_e = \lvert\{(\text{event\_id}=e, \text{doc\_key})\}\rvert$, total pairs $M = \sum_e m_e$, distinct WEB documents $A = \lvert\{\text{doc\_key}\}\rvert$ | One article mentioning two events adds `2` to $M$ and `1` to $A$. Raw occurrence counts are diagnostics, not attention. Topic shares use A03's independent $N$, never $M$ or $A$ |
| **A05** Geographic concentration | From A01, known-country total $K = \sum_{c \neq \text{unknown}} n_c$, country share $s_c = \frac{n_c}{K}$, Herfindahl–Hirschman Index $\text{HHI} = \sum_{c \neq \text{unknown}} \left(\frac{n_c}{K}\right)^2$, coverage $\frac{K}{E}$ | When $K = 0$, shares and HHI are `unavailable`; when $E = 0$, coverage is `unavailable`. Valid action coordinates are mapped directly with coordinate coverage disclosed |
| **A06** Rolling views | Re-evaluate A01–A05 and A07 for $W \in \{15\text{ min}, 1\text{ h}, 24\text{ h}\}$ at every aligned 15-min UTC end $T$ | Exposes width, `[T − W, T)`, time basis, input cutoff, quality status, and revision. Tumbling 1 h or 24 h buckets do not satisfy A06 |
| **A07** Relative-attention burst ranking | Apply the 28-day baseline and burst score (§6.3) to A03's $(x_d, N)$ per label kind and width | Excludes incomplete/degraded current and historical windows. Answers *"Which topics increased most strongly?"* using eligible **theme** scores; person/org rankings are separate |

*Table 6.1. Authoritative specification of mandatory metrics A01–A07. Source: `docs/project/business_problem.md`; `problem.md` §5.*

To guard against shared-code bugs that an oracle sharing transformation code cannot catch (ADR-004 D3 V4), `docs/project/business_problem.md` defines a symbolic **hand-computed acceptance fixture** at `T = 01:00 UTC` (assuming complete intervals and empty prior 24 h history):
- *Events:* ID `1` at `00:00` (`US`, root `01`); ID `2` at `00:15` (`US`, root `14`); ID `3` at `00:45` (`unknown`, root `14`); an event at exactly `01:00` is excluded by the half-open `[T − W, T)` bound.
- *Mentions:* `(1, A)` at `00:00` and `00:15`; `(2, A)` at `00:15`; `(2, B)` at `00:45`.
- *GKG:* doc `A` at `00:00` and `00:15` (`theme X`, `person P`); doc `B` at `00:45` (`themes X, Y`, `person P`, `org O`); doc `C` at `00:45` (no labels).

| Metric Group | Expected `15m` (`[00:45, 01:00)`) | Expected `1h` (`[00:00, 01:00)`) | Expected `24h` (empty prior history) |
|---|---|---|---|
| **A01 / A02** Events | $E = 1$ (`unknown = 1`); root `14 = 1.0` | $E = 3$ (`US = 2`, `unknown = 1`); roots `01 = 1/3`, `14 = 2/3` | Same as `1h` |
| **A05** Concentration | $K = 0$; shares & HHI `unavailable`; coverage `0` | $K = 2$; coverage `2/3`; $\text{HHI} = (2/2)^2 = 1.0$ | Same as `1h` |
| **A04** Mentions | $M = 1$, $A = 1$ | $M = 3$, $A = 2$; $m_1 = 1$, $m_2 = 2$ (repeat `(1, A)` collapsed) | Same as `1h` |
| **A03** GKG Attention | $N = 2$ (docs `B, C`); `X = 1, Y = 1, P = 1, O = 1` | $N = 3$ (docs `A, B, C`); `X = 2, Y = 1, P = 2, O = 1` (doc `A` counted once) | Same as `1h` |

*Table 6.2. Hand-computed acceptance fixture verifying half-open boundaries, unknown/zero handling, and non-additive distinct counting (symbolic fixture, not sampled news). Source: `docs/project/business_problem.md`.*

## 6.2 Exact Distinct Counting via Quarter-Hour Cells and the Gap Algorithm

As Table 6.2 illustrates, doc `A` appears in both `[00:00, 00:15)` and `[00:15, 00:30)`. Summing per-quarter distinct counts would yield `X = 3` instead of `2`: **distinct counts are non-additive across time cells** (ADR-006 §3). Approximate sketches such as HyperLogLog were explicitly rejected under ADR-006 §4D and ADR-009 §Decision 1 because they introduce estimation error that alters published rankings and breaks exact oracle parity.

Instead, the Gold core computes **exact distinct counts** via **quarter-hour cells** and the **gap algorithm** (ADR-008 A9; `storage/gold_cells.py`):
1. For each quarter-hour bucket $q$, canonical Silver rows populate five intermediate tables: additive event counts (`cells_event_counts`, `cells_event_coords`), document evidence (`evidence`), and distinct-item occurrences (`occ`) across five distinct families (`gkg_label`, `gkg_total`, `mention_pair`, `mention_doc`, `mention_event`).
2. For every item $u$ occurring in quarter $q$, the gap algorithm records `prev_q(u)`, the immediately preceding quarter in which $u$ appeared. An occurrence of $u$ in quarter $q \in [T - W, T)$ is the **first occurrence of $u$ inside `[T − W, T)`** if and only if $\text{prev\_q}(u) < T - W$ (or $\text{prev\_q}(u)$ is null).
3. Summing the count of occurrences per quarter whose gap satisfies `prev_q < T − W` (`cells_distinct`) yields the **exact** distinct count over any window `[T − W, T)` in a single scan over the quarter cells—no per-window `COUNT(DISTINCT)` over raw Silver is required.

```mermaid
flowchart LR
    SIL["Canonical Silver<br/>(VALID rows only)"]
    OCC["Quarter-Hour Tables (96/day)<br/>occ · evidence · cells_event_counts<br/>cells_event_coords"]
    GAP["Gap Algorithm (cells_distinct)<br/>Count item u in q ∈ [T−W, T)<br/>iff prev_q(u) < T−W"]
    ASM["Endpoint Assembler<br/>15m · 1h · 24h windows<br/>(m05-v2 quality applied)"]
    BASE["28-Day Baseline<br/>T − k·24h (k = 1…28)<br/>support ≥ 7, N > 0"]
    BRST["Burst Score & Ranking<br/>score · excess · lift<br/>sparse m05-v3 outputs"]

    SIL --> OCC --> GAP --> ASM --> BASE --> BRST
    OCC --> ASM
```

*Fig. 6.1. Gold analytical pipeline from canonical Silver through quarter-hour cells and the gap algorithm to 28-day baselines and sparse burst rankings. Source: `docs/architecture/window_computation.md`; `docs/report/project_report.md` §6.*

## 6.3 Historical Baseline and Burst-Score Ranking

For a dimension $d$ in a complete, quality-passing window ending at $T$ with distinct-document count $x$, eligible document total $N > 0$, and coverage share $p = \frac{x}{N}$, the historical baseline gathers all valid same-width comparison windows ending at $T - k \cdot 24\text{h}$ for integer $k \in \{1, \dots, 28\}$ (`docs/project/business_problem.md`). Incomplete/degraded prior windows and windows with $N = 0$ are excluded; valid prior windows with $N > 0$ where $d$ did not appear are included with $p_k = 0$ (missing source files are never treated as zero observations).

From the $n$ eligible prior shares $\{p_k\}$, the pipeline computes sample mean $\mu$ and sample standard deviation $s$, and outputs:

$$\text{Expected count} = N \cdot \mu, \qquad \text{Excess} = x - N \cdot \mu$$

$$\text{Relative lift} = \frac{p + \varepsilon}{\mu + \varepsilon} - 1, \qquad \text{Burst score} = \frac{p - \mu}{\max(s, \sigma_{\text{floor}})}$$

Eligible themes (`RANKED`) are ordered by **descending burst score**, then **descending excess**, then **stable dimension identifier**, directly answering *"Which topics increased most strongly in the latest window relative to historical behavior?"* Topics lacking baseline support (`n < 7`) are labeled `INSUFFICIENT_HISTORY` (new-topic list); degraded or $N = 0$ windows are labeled `INCOMPLETE_OR_DEGRADED` / `unavailable`, never zero surprise.

| Parameter | Value | Role & Status |
|---|---:|---|
| Baseline lookback $k$ | `1…28` days (`T − k·24h`) | Same time-of-day comparison; no overlap with current window; no future leakage |
| Minimum support $n$ | `≥ 7` | Eligible prior windows with $N > 0$ (includes genuine zero-count windows for $d$) |
| Smoothing constant $\varepsilon$ | `1e-4` (`0.0001`) | Stabilizes relative lift when $\mu = 0$ |
| Standard-deviation floor $\sigma_{\text{floor}}$ | `1e-4` (`0.0001`) | Prevents division by zero or extreme scores when historical variance is near zero |
| Minimum current volume $x$ | `≥ 10` | Filters low-count noise |
| Minimum absolute excess | `≥ 5` | Ensures burst represents substantive article volume above expectation |

*Table 6.3. Baseline and burst-ranking parameters. All thresholds are explicitly documented as **tunable experimental hypotheses**, not calibrated statistical significance guarantees. Source: `docs/project/business_problem.md`.*

## 6.4 Window-Scoped Quality Policy

Under the legacy global quality policy (`m05-v1`), a single rejected or disputed row anywhere in the cumulative epoch marked *every* window incomplete, making `RANKED` bursts impossible in continuous operation. ADR-007 §7 replaced it with **window-scoped quality (`m05-v2`)**, where a window `(T, W)` is degraded (`INCOMPLETE_OR_DEGRADED`) only if a defect overlaps its own `[T − W, T)` interval:

```mermaid
flowchart TB
    W["Window (T, W) = [T−W, T)"]
    R1{"Rule (a): Any required source slot<br/>in [T−W, T) MISSING or<br/>not CONSUMED?"}
    R2{"Rule (b): Any PARSER_REJECT or<br/>TYPED_REJECT attributed to<br/>a slot in [T−W, T)?"}
    R3{"Rule (c): Any DISPUTED canonical row<br/>overlapping [T−W, T)<br/>(incl. disputed event's mentions)?"}
    DEG["Window Quality = INCOMPLETE_OR_DEGRADED<br/>Excluded from RANKED & future baselines"]
    OK{"Support n ≥ 7<br/>x ≥ 10, excess ≥ 5?"}
    RNK["Burst Status = RANKED"]
    INS["Burst Status = INSUFFICIENT_HISTORY<br/>(or below volume threshold)"]

    W --> R1
    R1 -- "Yes" --> DEG
    R1 -- "No" --> R2
    R2 -- "Yes" --> DEG
    R2 -- "No" --> R3
    R3 -- "Yes" --> DEG
    R3 -- "No" --> OK
    OK -- "Yes" --> RNK
    OK -- "No" --> INS
```

*Fig. 6.2. Window-scoped quality decision flow under policy `m05-v2` (rules a, b, and c). Source: ADR-007 §7.2–7.4.*

Once a defective slot rolls out of `[T − W, T)`, subsequent windows become `RANKED` again automatically. **Disclosed assumption (ADR-007 §7):** because a `PARSER_REJECT` row has no parsed `observed_at` timestamp, `m05-v2` attributes it to its source file's 15-minute slot boundary; this slot-proxy attribution is an explicit assumption, not a proven invariant.

## 6.5 Sparse Output Contract and Natural Bootstrap Cadence

Under the legacy dense contract, emitting zero-count rows for every historical label across every endpoint produced massive output tables (Chapter 1, Table 1.3). Two contracts eliminate redundant output rows without changing any analytical value:
- **Sparse output contract (`m05-v3`, ADR-008 A10/A13):** `baselines` and `bursts` omit rows with `count = 0` (which can never be `RANKED`). A deterministic **densifier** (`Gold.densify`) reconstructs the dense form for oracle equivalence checks.
- **Natural output cadence for historical bootstrap (ADR-012):** During bootstrap, `windows`, `baselines`, and `bursts` are emitted only when $T$ is a multiple of $W$ (`15m` every quarter, `1h` at `:00`, `24h` at `00:00` UTC—reducing bootstrap endpoints from `288` to `121/day`, `≈ 42%` `[D]`). Because every 28-day training end `T − k·24h` shares the exact time-of-day alignment of `T`, every on-cadence value is **mathematically identical** to full cadence. Crucially, all five quarter-hour tables are still persisted for all **96 quarters/day**, so the live incremental path—which remains on **full cadence**—can assemble any off-cadence endpoint and its 28-day baseline directly from `cells`.

```mermaid
flowchart LR
    Q["All 5 Quarter Tables<br/>ALWAYS 96 quarters/day<br/>(bootstrap & live)"]
    Q --> NAT["Bootstrap: Natural Cadence (ADR-012)<br/>15m @ :00,:15,:30,:45 (96/d)<br/>1h @ :00 (24/d) · 24h @ 00:00 (1/d)<br/>= 121 endpoints/day"]
    Q --> FULL["Live Streaming: Full Cadence<br/>15m + 1h + 24h @ every 15 min<br/>= 288 endpoints/day<br/>(off-cadence 28d baselines from cells)"]
```

*Fig. 6.3. Natural bootstrap cadence (121 endpoints/day) vs. full live streaming cadence (288 endpoints/day), both backed by complete 96/day quarter-hour cell tables. Source: ADR-012 §Decision.*

## 6.6 Real-Data Agreement and Verification Evidence

| Relation (`m05-v1` vs. Served Publication, Real P11 Data) | Rows on Each Side [M] (local) | Differences |
|---|---:|---:|
| `windows` | `211,116` | `0 / 0` |
| `baselines` | `251,160` | `0 / 0` |
| `bursts` | `251,160` | `0 / 0` |

*Table 6.4. Exact agreement of local `Gold.compute` (`m05-v1`) against the served publication (2026-12-12). Source: `docs/report/project_report.md` §6 (M1 R1).*

| `m05-v2` Quality Check (Real P11 Data, M1 R1) | Predicted (ADR-007 §4 SQL) | Measured [M] (local) | Agreement |
|---|---:|---:|---|
| Quality-complete window rows | `145,257` of `211,116` | **`145,257` of `211,116`** | Exact (`18 / 18` `(end, width, population)` groups equal, including GKG `60m`/`1440m` at `03:45 = 0`) |

*Table 6.5. Verification of window-scoped quality policy `m05-v2` on real P11 data (2026-12-12). Source: `docs/report/project_report.md` §6; `docs/verification/m1_qualification.md` §2.*

| Replay Gold vs. `Gold.compute` Oracle (Real 32 Slots, Local) | Endpoints Covered | Result [M] (local) |
|---|---|---|
| Compared endpoints (`1–16`, `24`, `32`) | `18` of `32` (`1,006,161` window rows for `1–16`) | Exact multiset match on every column (`0 / 0` differences); red check (perturbed denominator) detected |
| Uncompared endpoints (`17–23`, `25–31`) | `14` of `32` | Not compared (partial coverage) |

*Table 6.6. Gap-cell replay Gold vs. reference oracle on 32 real slots (2026-12-12). Source: `docs/report/project_report.md` §6.*

| R5 Per-Endpoint Sweep | Environment | Scope Executed | Measured Result [M] |
|---|---|---|---|
| M1 R5 (32-endpoint `m05-v2` sweep) | Local | Incomplete (stopped intentionally) | Partial; superseded by cloud bootstrap verification |
| Cloud bootstrap attempt f: Watermark oracle | GKE (2026-12-13) | `2026-12-12 00:00 UTC` (all 3 widths `15m`/`60m`/`1440m`) | `779,541` windows, `408,259` baselines/bursts each, **`0 / 0` differences** |
| Cloud bootstrap attempt f: R5 per-end sweep | GKE (2026-12-13) | `1` of `32` ends (`2026-12-10 01:30`, `15m`); `31` skipped by owner | `14,872` windows, `9,915` baselines/bursts, **`0 / 0` differences** (`1,983 s`/end; 32 ends ≈ `17.6 h` > `8 h` deadline) |

*Table 6.7. Status of the 32-endpoint R5 verification sweep and cloud watermark oracle. Source: `docs/verification/m1_qualification.md`; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

| Rank | Theme Code | Window `(T, W)` | Count $x$ | Share $p$ | Expected $N\mu$ | Excess | Lift | Support $n$ | Burst Score |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| `1…k` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` (`≥ 7`) | `[TBD]` |

*Table 6.8. Top-$k$ `RANKED` bursting themes on real GDELT data. The 9-day bootstrap (attempt g, 2026-12-13) supplies the `≥ 7` days of history that a minimum support of 7 requires, and it wrote `18,537,290` burst rows [M] (`.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log`). The top-$k$ `RANKED` rows have **not** yet been queried from that namespace (`m6g_9d_20261213g`), so the table stays empty and no theme is reported. Source: `docs/report/project_report.md` §6.*

## 6.7 Interpretive Limits

1. **Attention is not severity:** Elevated theme scores reflect reporting volume, not real-world casualty or geopolitical severity. Machine translation, syndication, outlet coverage changes, and geocoding/extraction noise can produce false bursts (`docs/project/business_problem.md`).
2. **No ground-truth detection accuracy:** The project has no labeled event-burst ground truth; verification establishes *numerical equivalence* against the reference oracle, not precision or recall.
3. **No real-data `RANKED` bursts yet:** Because evaluated windows so far span at most 2 days, no real window has yet satisfied `support ≥ 7`.

---

# Chapter 7. Performance, Scalability & Bottleneck Experiments

## 7.1 Fair-Benchmark Methodology and Protocol

To prevent misleading performance claims, every formal experiment in `docs/planning/experiment_plan.md` and `docs/planning/phase6/E01–E04` follows a strict **fair-benchmark protocol**:
- **Fixed, checksum-pinned real corpus:** Identical registered Bronze manifests across runs; no repeated single-file inflation and no synthetic timestamp shifting.
- **Warm-up and repetitions:** `≥ 5 min` warm-up followed by `≥ 30 min` measured load and **3 repetitions** per configuration (single-run `n = 1` local profiles are explicitly labeled as pre-experiment diagnostics).
- **Percentile reporting:** Latencies are reported as **P50, P95, P99, and maximum**—never arithmetic means alone, which mask tail spikes caused by GC pauses, compaction, or 24 h assembly.
- **Resource cost and keep-up criterion:** Every run records **worker-seconds** ($N \cdot T_N$), CPU/RSS/cgroup memory, shuffle/spill bytes, Kafka lag slope, and drain time, and must pass an **oracle correctness gate** (an optimization that breaks exact parity is disqualified).

| Experiment | Independent Variable | Primary Metrics | Workload | Repetitions |
|---|---|---|---|---:|
| **E01** Input throughput (`problem.md` §6.1) | Offered Kafka replay rate (`1×`, `2×`, `5×`, `10×` $r_{\text{ref}}$) | Offered/accepted/committed rate, Kafka lag slope, P95 latency, CPU/RSS/spill, drain time | Fixed B′ stream replay | `3` |
| **E02** Window size (`problem.md` §6.2) | Width (`15m`, `1h`, `24h`) × mode × cache | Processing latency, scan/shuffle/spill bytes, CPU/RSS, output rows | Same pinned corpus | `3` |
| **E03** Scale-out (`problem.md` §6.3) | Independent worker nodes (`1` vs. `2`; `4`/`8` `NOT_RUN`) | Throughput, P95 latency, Speedup $S(N)$, Efficiency $E(N)$, worker-seconds | Same stream workload | `3` |
| **E04** Data volume (supplementary, OD-7) | Genuine corpus span (`1×`/`2×`/`5×`/`10×`) | Wall time, memory/scratch peak, storage amplification | Progressive real spans | `3` |
| **FR** Failure & recovery (`problem.md` §6.4) | Killed component (worker, driver, publisher) | Lost/duplicate rows, checkpoint/offset behavior, recovery time | Active B′ stream (Ch 5 §5.14) | `3` |

*Table 7.1. Experimental design matrix across E01–E04 and FR. Source: `docs/planning/phase6/E01–E04`; `docs/planning/experiment_plan.md`.*

| Metric | Operational Definition |
|---|---|
| Offered / Accepted / Committed rate | Records/s and MB/s pushed by publisher / acknowledged by Kafka (`acks=all`) / committed to Iceberg Gold |
| Kafka lag & lag slope | Unconsumed offset delta per partition; positive sustained slope defines saturation above the knee |
| Keep-up criterion | Accepted and committed rates balance with zero persistent upward lag trend and P95 acknowledgement age `≤ 120 s` |
| Speedup $S(N)$ & Efficiency $E(N)$ | $S(N) = T_1 / T_N$ (or $\text{Throughput}_N / \text{Throughput}_1$); $E(N) = S(N) / N$; total compute cost = worker-seconds $N \cdot T_N$ |

*Table 7.2. Operational metric definitions for performance and scalability evaluation. Source: `docs/planning/experiment_plan.md`.*

| Hypothesis | Provisional Numerical Target *(hypothesis `[H]`, not measured result)* |
|---|---|
| **H1** Correctness | Zero unexplained canonical loss/excess; exact integer/string oracle agreement |
| **H2** Publication latency | P95 ready-to-Gold `≤ 90 s` and ready-to-query `≤ 120 s` at $r_{\text{ref}}$ (matches ADR-008 A19 SLO) |
| **H3** Replay capacity | Sustain `10×` $r_{\text{ref}}$ for `≥ 30 min` after `≥ 5 min` warm-up; P95 ack age `≤ 120 s` |
| **H4** End-to-end freshness | P95 live source-observation freshness `≤ 20 min` (includes GDELT 15-min cadence) |
| **H5** Recovery | Correct catch-up `≤ 300 s` after compute-worker termination at $r_{\text{ref}}$ |
| **H6** Serving latency | P95 standard Grafana dashboard query `≤ 3 s` |
| **H7** Late repair | P95 dirty-window repair `≤ 15 min` at $r_{\text{ref}}$ under injected late-data schedule |

*Table 7.3. Provisional numerical target hypotheses `H1`–`H7` (`[H]`). Source: `docs/planning/experiment_plan.md`.*

## 7.2 Experimental Environment and Workload

All distributed experiments target the GKE cluster `gdelt-trial` (`us-central1-a`, namespace `gdelt-a9`): `2 × e2-standard-4` nodes (`3.92 vCPU`, `13.0 GiB` allocatable each), Spark Standalone with **2 anti-affine workers** (`2 cores`, `4 GiB` Spark memory, `8 GiB` container limit, `20 GiB` scratch `emptyDir` each), GCS Bronze and Lake buckets, and PostgreSQL JDBC catalog (Chapter 2, §2.6, Table 2.7). Trial quota caps the cluster at **2 worker nodes**, bounding E03 to `1` vs. `2` independent workers.

**Incremental-path campaign of 2026-12-14 ("experiment h", §7.10).** Every live-path run uses the same real workload and code:

| Item | Value |
|---|---|
| Image / code | `bprime-m6-20261214e`, `application@sha256:d803a24f…5f26`, commit `79c988c`, processing artifact `fe7528e8…` [M] |
| Bootstrap | 4 real slots, 2026-12-11 12:00–13:00 UTC (24 versions), selection `m6_4s_20261211h`; natural cadence; `lean`; oracle **off** (`reconcile_oracle = false`); ledger with 24 `HISTORICAL_COMMITTED` sources |
| Handoff | `W = 2026-12-11 13:00 UTC`; per-partition end offsets of `gdelt-a9-01.{events,mentions,gkg}` (3 partitions each) |
| Replay | 8 real slots, 13:00–15:00 UTC: `48` versions, `94,775` records, `148,610,081 B` compressed [M], already registered in Bronze and replayed by `processing/streaming/replay_feeder.py` (no download) |
| Live applications | Stream (trigger 5 s, `maxOffsetsPerTrigger = 200,000`) and Gold driver (`lean` incremental flag, full cadence from `W`; §2.1.1), each a separate Spark application with 1-core / `1536m` executors |
| Stop rule | A watcher sends `SIGTERM` to both live pods once the feeder is done and the Gold driver has published clock `15:00` with nothing pending |

*Table 7.2a. Common configuration of the 2026-12-14 GKE incremental-path runs. Source: `.local-data/m6-cloud-h/README.md`; `.local-data/m6-image-20261214e/provenance.json`; `run/run2/47-chain.out`; `run/h3-chain.out`.*

The reference rate $r_{\text{ref}}$ is GDELT's own cadence: **one slot per 15 minutes**. The replay rate is expressed as a multiple of it.

## 7.3 End-to-End Latency Protocol and Freshness Objective

Under ADR-008 A19 and `experiment_plan.md` §B′, the project freshness SLO is **source-ready-to-dashboard latency `t8 − t0` P95 `≤ 120 s`**, measured separately for `15m`, `1h`, and `24h` over `≥ 96` consecutive live slots (`≥ 300` samples for P99). **This SLO is currently not demonstrated `[NM]`** (the earlier 102 s engineering budget was withdrawn).

```mermaid
sequenceDiagram
    participant GDELT as "GDELT Portal"
    participant ING as "Ingest Service"
    participant GCS as "GCS Bronze"
    participant K as "Kafka + Ledger"
    participant SP as "Spark Streaming"
    participant ICE as "Iceberg GCS"
    participant CH as "ClickHouse"
    participant GR as "Grafana"

    GDELT->>ING: t0: last required file in lastupdate*.txt → t1: detected
    ING->>GCS: t2: Bronze object committed (create-only)
    ING->>K: t3: Kafka ack + PUBLISHED marker
    K->>SP: t4: Spark foreachBatch start (batchId)
    SP->>ICE: t5: Silver commit → t6: Gold commit
    SP->>CH: t7: ClickHouse release row inserted
    CH->>GR: t8: First Grafana query returns complete endpoint
```

*Fig. 7.1. End-to-end latency timestamps `t0`–`t8` across the live streaming pipeline (`t8 − t0` defines the A19 freshness SLO). Source: `docs/planning/experiment_plan.md` §B′.*

| Window Width | `t1 − t0` (Detect) | `t3 − t2` (Kafka) | `t6 − t4` (Spark S+G) | `t8 − t0` P50 | `t8 − t0` P95 (SLO `≤ 120 s`) | `t8 − t0` P99 |
|---|---|---|---|---|---|---|
| `15 min` | [NM] | [NM] | [NM] | [NM] | [NM] | [NM] |
| `1 h` | [NM] | [NM] | [NM] | [NM] | [NM] | [NM] |
| `24 h` | [NM] | [NM] | [NM] | [NM] | [NM] | [NM] |

*Table 7.4. End-to-end latency breakdown `t0`–`t8` per window width on GKE. Not measurable with the current build: there is no live `lastupdate` detector (`t0`/`t1`) and no `m05-v3` ClickHouse release (`t7`/`t8`), and the Gold driver publishes all three widths in one commit, so per-width `t6` does not exist. Source: `docs/planning/experiment_plan.md` §B′.*

The 2026-12-14 runs measure the segment that does exist, from **Kafka publication (≈ `t3`)** to **Silver commit (≈ `t5`)** and to **Gold publication (`t6`)**, for the first and last replayed slots (slot 13:00 and slot 14:45):

| Run | Topology | Feeder Rate | Publish → Silver: first / last slot | Publish → Gold: first / last slot |
|---|---|---|---|---|
| h-run2 | 2 workers | max (8 slot starts in `1 min 24 s`, ≈ `75×` $r_{\text{ref}}$ [D]) | `5 min 58 s` / `7 min 47 s` | `13 min 14 s` / `15 min 12 s` |
| h3 | 1 worker | max (`1 min 10 s`, ≈ `90×` $r_{\text{ref}}$ [D]) | `2 min 54 s` / `8 min 15 s` | `19 min 22 s` / `18 min 12 s` |
| h4-fault | 2 workers, worker killed | max (`1 min 31 s`) | `6 min 50 s` / `8 min 38 s` | `14 min 08 s` / `16 min 03 s` |
| **h6-paced** | 2 workers | **1 slot/min** (`7 min 00 s`, `15×` $r_{\text{ref}}$) | **`5 min 14 s` / `5 min 34 s`** | **`11 min 05 s` / `11 min 37 s`** |

*Table 7.4a. Measured publish-to-Silver and publish-to-Gold latency on GKE [M] (n = 1 per configuration). "First" = first slot published → first non-empty batch commit / first Gold publication; "last" = last slot published → final batch commit / final Gold publication (clock `15:00`). Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md` (side-by-side comparison).*

Even the lowest of these latencies (h6, `≈ 11–12 min` to Gold) is about `5.5–5.8×` the A19 objective of `120 s` for the
whole `t0 → t8` path [D]. **The freshness SLO is therefore not met by the current build**, and the shortfall is
structural, not a matter of load (§7.4, §7.9 item 6).

## 7.4 Input Throughput Experiment (E01)

Each E01 rate tier follows a five-phase execution clock to separate steady-state throughput from startup JIT/cache warm-up and tail drain:

```mermaid
flowchart LR
    P1["1. Warm-up<br/>(≥ 5 min, excluded)"]
    P2["2. Measured Load<br/>(≥ 30 min at target rate)"]
    P3["3. Stop Producer<br/>(pin final offset)"]
    P4["4. Drain<br/>(measure catch-up time)"]
    P5["5. Verification<br/>(oracle parity & accounting)"]
    P1 --> P2 --> P3 --> P4 --> P5
```

*Fig. 7.2. Five-phase experiment clock for input throughput (E01). Source: `docs/planning/phase6/E01-input-throughput.md`.*

| Offered Rate Tier | Offered (feeder) | Silver Processing | Gold Publication | Kafka Lag at End | Peak Resources (live phase) | Bottleneck |
|---|---|---|---|---|---|---|
| `1×` $r_{\text{ref}}$ (1 slot / 15 min) | `NOT_RUN` (8 slots would take 2 h) | — | — | — | — | — |
| **`15×`** $r_{\text{ref}}$ (**h6-paced**, 2 workers) | 1 slot/min: 8 slot starts `05:13:15` → `05:20:15` (`7 min 00 s`); `94,775` records, `148.6 MB` [M] | 4 batches: b0 `0` rows `95 s`; b1 `22,906` rows `216 s`; b2 `47,112` rows `240 s`; b3 `24,753` rows `197 s`; `94,771` accepted [M]. First publish → last Silver commit `754 s` ⇒ `126` rows/s [D] | 3 publications: `341.8 s` (2 quarters, clock 13:30), `267.7 s` (4 quarters, 14:30), `184.4 s` (2 quarters, 15:00), each `0` pending [M]. First publish → final Gold `1,117 s` [D] | `0`; ledger `48/48 CONSUMED` [M] | Workers `4.8 GiB` RAM, scratch `4.3 GiB`; stream `1.6`, Gold driver `2.3`, Kafka `1.9 GiB`; no OOM or restart [M] | Fixed per-batch and per-tick cost (§7.9 item 6) [H] |
| **Max** ≈ `75×` $r_{\text{ref}}$ (**h-run2**, 2 workers) | 8 slot starts in `1 min 24 s` (spacing `12.0 s`) [M]; same records and bytes | 3 batches: b0 `0` rows `87 s` (empty first trigger); b1 `79,534` rows `276 s`; b2 `15,237` rows `192 s`; `94,771` accepted [M]. First publish → last Silver commit `551.3 s` ⇒ `172` rows/s, **`13.1×`** real time [D] | 2 publications: `434.8 s` (6 quarters, 14:30, 1 pending), `202.1 s` (2 quarters, 15:00) [M]. First publish → final Gold `995.8 s` ⇒ **`7.2×`** real time [D] | `0`; ledger `48/48 CONSUMED` [M] | Workers `4.5 GiB` RAM, scratch `2.6 GiB`; stream `1.4`, Gold driver `2.2`, Kafka `1.5 GiB`; no OOM, restart, or executor loss [M] | Same [H] |

*Table 7.5. Input throughput (E01) on GKE, 2026-12-14 (n = 1 per tier). "Real time" = GDELT time covered (8 slots = 2 h = 7,200 s) ÷ processing time [D]. Peak values are maxima over 30 s kubelet samples during the live phase. Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `run/run2/`, `run/h6/` (`gdelt-m6h-{feeder,stream,driver}.log`); `run/samples.jsonl` (h-run2), `run/samples-h3-h6.jsonl` (h6).*

**Interpretation.**
- **Keep-up at `15×` $r_{\text{ref}}$.** In h6 the per-slot latency barely grew from the first slot to the last: `+20 s` to
  Silver and `+32 s` to Gold over 7 minutes of load [D]. The micro-batches grew to absorb the input: 2, 4 and 2 slots
  per batch, each processed in `197–240 s`. Kafka lag ended at `0`. Within this short window, the system **kept up
  with 15× the real GDELT rate** [D]. The protocol asks for `≥ 30 min` of measured load after a `≥ 5 min` warm-up
  (Table 7.1); h6 had `7 min`. The keep-up verdict therefore holds only for this window, and no lag slope can be fitted.
- **Saturation at maximum rate.** In h-run2, all 8 slots reached Kafka in `84 s`, much faster than the system can
  consume them. The run is a drain measurement: the backlog went through in two non-empty batches, and 2 hours of GDELT
  time became a published Gold head in `16.6 min` (`7.2×` real time). The batches were larger, so per-slot latency
  rose to `13–15 min`.
- **Latency, not throughput, is the binding constraint.** Pacing cut per-slot Gold latency from `13–15 min` to
  `11–12 min`, but even the empty first batch costs `87–96 s`, and the cheapest Gold tick costs `184 s` [M]. At
  $r_{\text{ref}}$ (1 slot/15 min), each slot would still pay at least one batch and one tick, roughly
  `≥ 95 s + ≥ 184 s ≈ 4.7 min` [E] from Kafka to Gold, against the 120 s SLO for the entire `t0 → t8` path.
- **Knee.** Both measured tiers drained to zero lag, so the knee lies **above `75×`** $r_{\text{ref}}$ in throughput
  terms for this 8-slot workload [D]. Throughput headroom is large; freshness is the weakness.

```mermaid
xychart-beta
    title "Publish-to-Gold latency per run (seconds; bars = last slot, line = first slot)"
    x-axis ["h-run2 max 2w", "h3 max 1w", "h4 max 2w kill", "h6 paced 2w"]
    y-axis "Seconds" 0 --> 1300
    bar [912, 1092, 963, 697]
    line [794, 1162, 848, 665]
```

*Fig. 7.3. Kafka-publication-to-Gold-publication latency for the first and last replayed slot in each GKE run (n = 1 each). The A19 SLO of 120 s for the whole path is far below every value. Source: Table 7.4a.*

## 7.5 Window Size Experiment (E02)

E02 isolates the compute, memory, shuffle, and materialization cost of `15m`, `1h`, and `24h` windows on the same pinned input. **The planned run `h5-15m` was skipped.** The widths are a module constant, `WIDTHS = (15, 60, 1440)` in `storage/gold.py:18`, used by every Gold-core path. No CLI or configuration option selects a single width, and adding one would change application code outside this campaign's scope. The isolated-width cells therefore stay **`NOT_RUN`** rather than being estimated.

| Width × Mode | Wall Time | Peak CPU / RSS | Shuffle / Spill | Output Rows | Status |
|---|---|---|---|---|---|
| `15m` isolated | — | — | — | — | `NOT_RUN` (`h5-15m` skipped: widths hard-coded) |
| `1h` isolated | — | — | — | — | `NOT_RUN` (same reason) |
| `24h` isolated | — | — | — | — | `NOT_RUN` (same reason) |
| Combined, full cadence (Gold driver, h3: 8 ends 13:15–15:00, one publication) | `591.0 s` tick [M] | Gold-driver pod RAM peak `2.8 GiB`, worker `4.4 GiB` [M] (`samples-h3-h6.jsonl` via `99-all-runs-summary.md`); CPU [NM] | [NM] | windows `1,555,755`, baselines `955,867`, bursts `955,867` written [M] | Measured (n = 1) |
| Combined, natural cadence (bootstrap, 4 ends 12:15–13:00) | Gold stage `169.2–197.6 s` (three runs) [M] | [NM] | [NM] | windows `134,315`, baselines `87,383`, bursts `87,383` [M] | Measured (n = 3) |

*Table 7.6. Window-size cost attribution (E02). Source: `storage/gold.py:18`; `.local-data/m6-cloud-h/run/h3/70-gold-manifest-1500.json` (`written_rows`); bootstrap `M6_POST` receipts in `run1/`, `run2/`, `h3/`.*

**What the manifests do show.** The 8 full-cadence ends wrote `1,555,755` window rows, `194,469` per end on average
[D]. The 4 natural-cadence ends of the bootstrap wrote `134,315`, `33,579` per end [D]. Natural cadence over this range
emits `15m` at every end and `1h` only at `13:00`; `24h` lands only at `00:00` and so never occurs in it. Full cadence
emits all three widths at every end. The bootstrap count plus the written count equals the head's total exactly:
`134,315 + 1,555,755 = 1,690,070` [D]. This confirms that the driver added rows only for the new ends. The `≈ 5.8×`
per-end ratio is **not** a per-width cost: Gold manifests record row counts per table, not per width, so the
per-width split is [NM]. Because the Silver range starts at `12:00`, a `24h` window ending at, say, `14:00` holds only
two hours of data, which understates the `24h` cost that a full 28-day history would show. Attributing the ratio to the
`24h` and `1h` widths is a hypothesis [H] until widths can be isolated.

## 7.6 Distributed Scale-Out Experiment (E03)

To satisfy `problem.md` §6.3, E03 scales across **genuinely independent GKE worker nodes** (anti-affine pods on separate `e2-standard-4` VMs). Scaling is evaluated using Speedup $S(N) = \frac{T_1}{T_N}$, Parallel Efficiency $E(N) = \frac{S(N)}{N}$, and total **worker-seconds** $N \cdot T_N$. Under **Amdahl's Law**, $S(N) \le \frac{1}{f_s + (1 - f_s)/N}$, where the serial fraction $f_s$ in this pipeline includes single-driver Iceberg CAS catalog commits (`p95 = 1.03 s` `[M]`), PostgreSQL ledger transactions, and Spark driver coordination, while inter-node shuffle over the network adds distributed overhead that further pulls $E(N)$ below `1.0`. Because GKE trial quota limits the cluster to 2 nodes, `4` and `8` workers are recorded as **`NOT_RUN`** rather than extrapolated.

| Phase (same 4 + 8 real slots) | $N = 1$ (h3) [M] | $N = 2$ (h-run2) [M] | $S(2) = T_1/T_2$ [D] | $E(2)$ [D] |
|---|---:|---:|---:|---:|
| Executor cores (stream + Gold driver) | `1 + 1` | `2 + 2` | — | — |
| Bootstrap Silver (`bronze_to_silver`) | `250.8 s` | `215.6 s` (h4 `203.7`, h6 `212.8`; mean of 3 = `210.7`) | `1.16` (vs. mean: `1.19`; range `1.16–1.23`) | `58%` (`60%`) |
| Bootstrap Gold (`silver_to_gold`) | `197.6 s` | `169.2 s` (h4 `166.0`, h6 `175.8`; mean of 3 = `170.3`) | `1.17` (vs. mean: `1.16`; range `1.12–1.19`) | `58%` (`58%`) |
| Live stream batches (rows, processing time) | b0 `1,817` rows `168 s`; b1 `92,954` rows `389 s` | b0 `0` rows `87 s`; b1 `79,534` rows `276 s`; b2 `15,237` rows `192 s` | — | — |
| Live Silver: first publish → last stream commit | `565.1 s` | `551.3 s` | `1.03` | `51%` |
| Live Gold: sum of driver ticks | `591.0 s` (1 tick, 8 quarters) | `636.8 s` (2 ticks, 6 + 2 quarters) | `0.93` | — |
| **End to end: first publish → final Gold publication** | **`1,161.8 s`** | **`995.8 s`** | **`1.17`** | **`58%`** |
| Worker-seconds $N \cdot T_N$ (end to end) | `1,161.8` | `1,991.5` | — | — |
| Peak RAM (live): worker / Gold driver pod | `4.4 GiB` / `2.8 GiB` | `4.5 GiB` / `2.2 GiB` | — | — |
| Final Gold head (8 tables) | identical row counts; identical hashes for the 5 generation-free tables (Table 5.7) | | — | — |
| `4` / `8` workers | `NOT_RUN` (GKE 2-node trial quota) | | | |

*Table 7.7. Distributed scale-out (E03) across independent GKE nodes, 2026-12-14. Live-phase values: n = 1 per configuration. The 2-worker bootstrap was repeated three times (h-run2, h4, h6; the h4 fault came only after the bootstrap), which gives the only variance estimate: `±3%` around the mean [D]. The 1-worker topology was confirmed by the Spark master before the live phase: `10.116.1.103` `DEAD`, only `10.116.0.75` `ALIVE` (`h3/55-gate.json`). The bootstrap's executor placement is not logged [H]. Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `run/h3-chain.out`, `run/h3/`; `run/run2/`; `M6_POST` records in `run/h4/`, `run/h6/`.*

```mermaid
xychart-beta
    title "Measured speedup S(2) = T1/T2 by phase (ideal = 2.0)"
    x-axis ["Boot Silver", "Boot Gold", "Live Silver", "Live Gold ticks", "End to end"]
    y-axis "Speedup" 0 --> 2.2
    bar [1.19, 1.16, 1.03, 0.93, 1.17]
    line [2.0, 2.0, 2.0, 2.0, 2.0]
```

*Fig. 7.4. Measured speedup per phase from 1 to 2 independent workers (bars; bootstrap bars use the 3-run 2-worker mean) against ideal linear scaling (line). Source: Table 7.7.*

**Analysis.** Doubling the workers reduced end-to-end time by 14% (`S = 1.17`, `E = 58%`), at the cost of 71% more
worker-seconds. Under Amdahl's law, $S = 1/(f_s + (1-f_s)/2)$ gives an **apparent serial fraction**
$f_s = 2/S - 1 \approx 0.71$ end to end and $\approx 0.95$ for the live Silver phase [D]. This is an upper-bound
reading: it lumps true serial work together with run-to-run variance and with differences in batch decomposition. In
this workload the parallelizable share is small, for three reasons:

1. **Live Silver is dominated by per-batch fixed cost.** The sum of batch processing times is almost the same on 1 and
   2 workers (`557 s` vs. `554 s`). An empty batch costs `87–96 s` on 2 workers (h-run2, h4, h6) [M]. Each batch runs a
   fixed sequence of per-table Iceberg commits, receipt checks and ledger transactions on the driver, and that
   sequence does not shrink with more executors [H].
2. **Gold time depends more on the number of ticks than on cores.** Across all 2-worker ticks, a 2-quarter tick cost
   `184.4–205.7 s`, except the first h6 tick at `341.8 s`; a 4-quarter tick cost `267.7 s`, and a 6-quarter tick
   `434.8–437.8 s` [M]. Tick cost therefore rises with quarters but carries a large fixed part, and it is not
   determined by the quarter count alone. The single 8-quarter tick on 1 worker (`591.0 s`) was cheaper than the total
   Gold time of every 2-worker run: `636.8 s` (2 ticks, h-run2), `643.5 s` (2 ticks, h4) and `793.8 s` (3 ticks, h6)
   [M]. Fewer, larger ticks save more than a second worker does at this input size.
3. **Bootstrap phases scale best** (`1.16–1.19` against the 3-run mean), consistent with larger, more parallel Spark
   stages over 24 files.

The result is **sub-linear scaling, explained by the per-batch and per-tick fixed costs of a small incremental
workload**. It is not evidence that the engine cannot scale. The bootstrap repetitions show `±3%` variance, but the
live phase ran once per configuration. A `14%` end-to-end gain is larger than the bootstrap variance, though this does
not establish that it exceeds live-phase variance [H].

## 7.7 Data Volume Experiment (E04, Supplementary)

E04 compares the same bootstrap code (image `sha256:b2730b4e…8965`, commit `da5315e`, natural cadence, `lean`) on two genuine spans on GKE (the 9-day span contains the 2-day span). No files were duplicated and no timestamps were shifted:

| Item | 1× — attempt f (2 days, 2026-12-10/11) | ≈ 4× — attempt g (9 days, 2026-12-03 → 12-12) | Ratio g / f [D] |
|---|---:|---:|---:|
| Slots / source versions | `192` / `1,152` | `864` / `5,184` | `4.5×` / `4.5×` |
| Compressed input | `2,728,659,131 B` | `11,068,041,725 B` | **`4.06×`** |
| GKG share of input bytes | `≈ 97.8–97.9%` (OD-3) | `97.79%` [D] | — |
| Silver accepted rows | `1,855,263` | `7,639,644` | `4.12×` |
| Prepare | `104 s` | `744.4 s` | `7.16×` |
| Bronze → Silver | `1,206 s` | `4,731.3 s` | **`3.92×`** |
| Silver throughput (4 executor cores) | `2.26 MB/s` [D] | `2.34 MB/s` [D] | `1.03×` |
| Silver → Gold | `1,351 s` | `3,829.2 s` | **`2.83×`** |
| Gold window rows (natural cadence) | `7.2 M` | `29,659,834` | `4.12×` |
| Other Gold tables (g) | — | occ `83,997,332`; evidence `77,119,877`; baselines / bursts `18,537,290`; cells_distinct `11,659,689` | — |
| Validation | `3,615 s` (**with** watermark oracle) | `398.9 s` (**no** oracle) | not comparable |
| Total wall time | `6,305 s` | `9,703.8 s` | `1.54×` |
| Worker memory peak | anon `≤ 4.3 GiB`, cgroup `≤ 7.8 GiB` | `7,781 MiB` / `6,056 MiB` (`kubectl top`, workers 0 / 1) | different tools |
| Worker scratch peak (`20 GiB` limit) | `5.5 GiB` | `11G` / `14G` (`du -h`, workers 0 / 1) | `≈ 2.5×` |
| Worker CPU peak | — | `1,999m` / `2,000m` (both cores saturated) | — |
| Evictions / OOMs | `0` / `0` | none recorded by the observer | — |
| Integrity checks | all pass; oracle `0/0` | all pass (Chapter 5, §5.9); **oracle not run** | — |

*Table 7.8. Data-volume scaling (E04) of the historical bootstrap on GKE. Source: attempt f — `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13); attempt g — `.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log` (`M6_POST` stage timings and receipts), `.local-data/m6-cloud-g/jobs/freeze.result.json` (sizes of 5,184 sources), `.local-data/m6-cloud-g/run/observer.log` (samples during the bootstrap window 18:18–21:00 UTC). Stage timers are as recorded and overlap slightly (their sum exceeds wall time by 25 s for g).*

**Findings.**
- **Silver scales linearly with bytes.** 4.06× the input took 3.92× the time, and throughput per 4 cores stayed at
  `2.3 MB/s` [D]. The ADR-010 thin index and bounded reader groups behaved at 9 days as they did at 2.
- **Gold scales sub-linearly** (`2.83×` time for `4.12×` window rows) [D]. Fixed per-day and per-table costs are
  amortized over more output [H].
- **Prepare scales super-linearly** (`7.16×` for `4.5×` versions). This is the one stage whose growth outpaces the
  input. It is a candidate bottleneck at the 20–100 GB scale [H], and the cause was not profiled.
- **Headroom.** Scratch peaked at `14G` of `20 GiB` on one worker, and a worker's working set reached `7.6 GiB` near
  its `8 Gi` limit. Both CPUs were saturated. A 2× larger span on the same 2 workers would likely exceed scratch [H].
- **Scale target.** 11.07 GB is `55%` of the 20 GB lower bound of the coursework target [D]. It is the largest
  genuine corpus processed. A 20 GB run (`≈ 16` days by the same bytes/day, `≈ 1.23 GB/day` [D]) was not attempted
  and is not extrapolated.
- **Limitation.** n = 1 per tier and no oracle at 9 days. The 2×/5×/10× tiers of the E04 plan were not run; the
  two available tiers are reported instead of interpolating between them.

## 7.8 Pre-Experiment Measurements

The measurements below are real profiling and bootstrap runs dated `2026-12-12` and `2026-12-13`. **They do not substitute for E01–E04**, because they evaluate batch/replay paths rather than the live Kafka streaming path on GKE, but they quantify the system's concrete bottlenecks.

| Run (2026-12-12) | Environment | Workload | Measured Result / Estimate | Type |
|---|---|---|---|---|
| 96-slot GKE Silver build (`X3`) | GKE, `4` executor cores (legacy per-batch canonical rebuild) | `96` slots | `1,970.5 s`; shuffle **`82.87 GB`**; disk spill **`39.29 GB`**; **`5` worker evictions** (`8 Gi` scratch); bench executor OOM | `[M]` (GKE) |
| Silver bulk prototype | Laptop `local[4]` | `8` slots (`119.8 MB` comp.) | `16.8 s` median (`2.75 MB/s/core` comp.); shuffle **`7.4 MB` vs. `2,231 MB`** old (`4.6×` faster, identical output) | `[M]` (local) |
| Replay Silver | Laptop `local[4]` | `32` real slots (`407 MB`) | `89.0 s`, `296,609` rows | `[M]` (local) |
| Replay Gold (`r4`, gap cells, `full`) | Laptop `local[4]` | `32` endpoints | `171.6 s` / `168.8 s` (`−25.7%` vs. `230.9 s` baseline); RSS peak `≈ 4.6 GiB` | `[M]` (local) |
| 20 GB through bulk Silver on `4` cores | Extrapolated | `20 GB` compressed | `≈ 46 min` | `[E]` |
| Silver throughput for `20 / 50 / 100 GB` in `120 s` | Extrapolated | `20 / 50 / 100 GB` | `≈ 140 / 350 / 700 vCPU` | `[E]` |

*Table 7.9. Pre-experiment profiling dated 2026-12-12. Source: `docs/report/project_report.md` §8.2; `docs/verification/bulk_silver_assessment.md` §6 (2026-12-12).*

| Gold Persistence Mode (ADR-009 O1, Local `r4`, 32 Endpoints) | Run 1 [M] | Run 2 [M] | Speedup [D] | Oracle Parity |
|---|---:|---:|---:|---|
| `full` persistence (baseline) | `171.6 s` | `168.8 s` | — | Reference |
| `lean` persistence (ADR-009 O1) | `128.9 s` | `128.0 s` | **`−24.3%` to `−24.9%`** | Exact (`0 / 0` differences) |

*Table 7.10. Local before/after measurement of ADR-009 O1 (`lean` Gold persistence, experimental replay path). Source: ADR-009; `docs/report/project_report.md` §8.2 (2026-12-12).*

| Cloud Bootstrap Run (2-Day, 192 Slots, GKE) | Date | Stage Timings [M] (GKE) | Peak Resources [M] (GKE) | Outcome |
|---|---|---|---|---|
| **Attempt 1** (`8 Gi` scratch) | 2026-12-12 | Stopped in Silver (`~38 min`) | `6` evictions; `/work` peak `13.49 GB` | Failed (eviction); `0` commits |
| **Attempt 2** (`20 Gi` scratch) | 2026-12-12 | Stopped in Silver | `1` eviction (`worker-1` `/work` peak `20.53 GB`; `worker-0` `14.83 GB`) | Failed (eviction); `0` commits |
| **Attempt e** (full cadence, `lean`) | 2026-12-13 | Silver `1,172 s` · Gold **`4,600 s`** (`123.8 M` windows) · Validation **OOM ×2** | `0` evictions; scratch peak `8.5 / 20 GiB` | Failed in oracle validation |
| **Attempt f** (natural cadence, `lean`) | 2026-12-13 | Prepare `104 s` · Silver `1,206 s` · Gold **`1,351 s`** (`7.2 M` windows) · Validation **`3,615 s`** · Total **`6,305 s`** | `0` evictions, `0` OOMs; scratch peak **`5.5 / 20 GiB`**; worker anon `≤ 4.3 GiB`, cgroup `≤ 7.8 GiB` | **COMPLETE**; watermark oracle `0 / 0` |

*Table 7.11. Cloud bootstrap resource and timing progression across attempts 1–2 and e–f on GKE. Source: `docs/report/project_report.md` §8.3, §10 (2026-12-12); `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13).*

| Optimization Scope | Metric | Before [M] | After [M] | Change [D] |
|---|---|---:|---:|---:|
| **ADR-010 Thin Silver** (local, 8 real slots, `n = 1`) | Bulk `Silver.apply` wall time / Task CPU | `79.5 s` / `96.0 s` | `44.5 s` / `32.2 s` | `−44.0%` / `−66.5%` |
| — same | Bulk shuffle written / Peak JVM heap | `3,031.6 MB` / `2,831.7 MB` | `303.0 MB` / `1,638.4 MB` | **`−90.0%`** / `−42.1%` |
| — same | Incremental 1-slot batch wall / shuffle | `42.95 s` / `959.4 MB` | `19.59 s` / `67.5 MB` | `−54.4%` / **`−93.0%`** |
| **ADR-010 Local M6 Bootstrap** (real 8-slot P11, `n = 1`) | End-to-end runtime (all 6 Gold digests identical) | `231.1 s` | `208.0 s` | `−10.0%` |
| **Cloud Attempt e → f** (2-day GKE, **confounded**) | Gold core runtime / Window rows / Scratch peak | `4,600 s` / `123.8 M` / `8.5 GiB` | `1,351 s` / `7.2 M` / `5.5 GiB` | `−70.6%` / `−94.2%` / `−35.3%` *(multi-change)* |

*Table 7.12. Measured local effects of ADR-010 (`n = 1`, 2026-12-13) and the confounded cloud attempt e → f comparison. Source: `docs/verification/silver_thin_index.md` §5, §5b (2026-12-13); `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13).*

## 7.9 Evidence-Based Bottleneck Analysis

Applying the **Observe → Hypothesize → Intervene → Verify** discipline to the pre-experiment measurements exposes four distinct bottlenecks—every one rooted in redundant work rather than intrinsic Spark limitations:

1. **Silver Shuffle & Scratch Evictions:**
   - *Observe:* The 96-slot GKE Silver build shuffled `82.87 GB` and spilled `39.29 GB` (`5` evictions); cloud bootstrap attempts 1–2 hit `8 Gi` (`6` evictions) and `20 Gi` (`20.53 GB` `/work` peak) scratch evictions `[M]`.
   - *Hypothesize:* Shuffling full 35-column GKG rows during `groupBy(row_id)`, `dropDuplicates`, and full-table canonical recomputation created `≈ 60×` shuffle amplification `[H]`.
   - *Intervene:* Prototype narrow-key bulk canonicalization (`bulk_silver_assessment.md`) and adopt the 10-column thin observation index (ADR-010) plus selective GKG field retention (ADR-011).
   - *Verify:* Locally, bulk shuffle fell from `2,231 MB → 7.4 MB` (`−99.7%` `[D]`, prototype) and from `3,031.6 MB → 303.0 MB` (`−90.0%` `[D]`, production thin-Silver path) with `0` row differences `[M]`. Cloud verification of ADR-010/011 remains pending.
2. **Executor Heap OOM from Oversized Reader Partitions:**
   - *Observe:* Cloud attempt d threw `OutOfMemoryError: Java heap space` in `Silver._verify_repeats` while scratch stayed low (`2.9 / 20 GiB`) `[M]`.
   - *Hypothesize:* `Silver.ingest(partitions=16)` packed `1,152` archives into 16 unshuffled `~170 MB` partitions; evicting `MEMORY_AND_DISK` cache unrolled `0.4–1.7 GB` partitions back onto a `3 GiB` heap `[H]`.
   - *Intervene:* Bin-pack reader tasks to `≤ 16 MiB` compressed (`reader_groups`) and switch Silver caches to `DISK_ONLY` (`m6_bootstrap_qualification.md` §12).
   - *Verify:* Local reproduction cut unroll events from `55–60 → 0` and heap peak by `570–600 MiB` with identical Silver digests `[M]`; cloud attempts e and f completed Silver with `0` OOMs `[M]`.
3. **Redundant Gold Persistence Overhead:**
   - *Observe:* Local replay Gold (`full` protocol) took `168.8–171.6 s` for 32 endpoints `[M]`.
   - *Hypothesize:* Persisting intermediate/redundant columns dominated write time `[H]`.
   - *Intervene:* Adopt `lean` Gold persistence (ADR-009 O1).
   - *Verify:* Runtime dropped to `128.0–128.9 s` (`≈ −24.5%` `[D]`) with exact oracle parity `[M]` (local).
4. **Full-Cadence 24 h Output Explosion & Oracle OOM:**
   - *Observe:* Attempt e produced `123.8 M` window rows in `4,600 s` and hit executor heap OOM twice during oracle reconciliation (`evidence` Parquet row group, then memory-first `localCheckpoint`) `[M]`.
   - *Hypothesize:* Emitting 24 h windows at every 15-minute endpoint during bootstrap and caching oracle intermediates in JVM heap overwhelmed the `3 GiB` executor `[H]`.
   - *Intervene:* Deploy **multiple changes together** in attempt f: natural bootstrap cadence (ADR-012), `16 MiB` `evidence` Parquet row groups, `DISK_ONLY` oracle checkpoints, and exploded-row drill-down comparison.
   - *Verify:* Window rows dropped `123.8 M → 7.2 M`, Gold fell `4,600 s → 1,351 s`, scratch peak fell `8.5 → 5.5 GiB`, and validation completed cleanly (`0 / 0` oracle differences) `[M]`. **Attribution caveat:** because attempt e → f combined ADR-012, oracle memory safeguards, row-group sizing, and a new image in one step, attributing the runtime or memory gain to any single ADR remains a hypothesis `[H]`.

5. **Shared Spark driver Service (correctness defect found on GKE, 2026-12-14):**
   - *Observe:* In run1, the stream and the Gold driver ran as concurrent Spark applications. Executors failed with `INTERNAL_ERROR_BROADCAST`, the Gold driver Job failed, and the stream stalled `[M]` (Chapter 5, §5.12.1).
   - *Hypothesize:* Both driver pods carried the label selected by the single `spark-driver` Service, so executors of one application reached the other application's driver `[H]`.
   - *Intervene:* Only the stream keeps the Service label; every other driver sets `spark.driver.host` to its pod IP.
   - *Verify:* h-run2 and h3 ran both applications concurrently to completion with no broadcast failures, no executor loss and no restarts `[M]`.
6. **Per-batch and per-tick fixed costs in the live path (2026-12-14):**
   - *Observe:* Empty stream batches took `87–96 s` (h-run2, h4, h6) `[M]`. Gold ticks took `184.4–437.8 s` on 2 workers, at least `184 s` even for 2 quarters `[M]`. Publish-to-Gold latency was `11–12 min` at 1 slot/min and `13–15 min` at maximum rate `[M]` (Table 7.4a).
   - *Hypothesize:* Each batch and each tick pays a fixed cost (planning, presence object, per-table commits with receipts, ledger updates) that does not shrink with more executors. This fixed cost, not executor capacity, limits both latency and the scale-out gain `[H]`.
   - *Intervene:* The three Step-3 scan bounds (Chapter 2, Table 2.1a) removed the history-proportional part of that cost. After them, `committed_step` costs `1.6–2.7 s` per tick and ledger status `< 0.01 s` per call `[M]`. Before/after figures on identical input are not available [NM].
   - *Verify:* The paced run kept up with `15×` $r_{\text{ref}}$ (bounded lag, §7.4), so throughput is not the constraint. The fixed costs still put per-slot freshness at `≥ ≈ 4.7 min` even at $r_{\text{ref}}$ [E], far above the A19 SLO. Reducing them is the next optimization target, and it remains bound by the ADR-009 oracle-equivalence rule. The remaining fixed cost has not yet been profiled step by step [NM].
7. **Scratch accumulation across consecutive runs (operational):** Worker scratch peaks grew `2.6 → 3.7 → 3.7 → 4.3 GiB` over h-run2, h3, h4 and h6, against an ephemeral-storage request of `10 GiB` `[M]` (`99-all-runs-summary.md`). Checkpoints and event logs stay on `/work` between runs [H]. Long campaigns need cleanup between runs to avoid the eviction mode seen in cloud attempts 1–2.

Finally, the 4-executor-core GKE cluster cannot meet the `20–100 GB` in `120 s` replay objective on any measured basis (`≈ 140 / 350 / 700 vCPU` required for Silver alone `[E]`, Table 7.9); meeting that objective would require horizontal cluster expansion beyond the trial quota.

## 7.10 Incremental-Path Experiment Campaign on GKE (2026-12-14): Provenance and Run Log

### 7.10.1 Image and Rollout Provenance

The image `bprime-m6-20261214e` was built from commit `79c988c` on `main` (158 source files, processing artifact
`fe7528e8…`) and pushed as `application@sha256:d803a24f40ab…5f26`. All four gates passed: build, F5 classpath probe
(`CLASSPATH_PROBE_OK`), runtime verify (Python `3.14.4`, Java `17.0.21.0.3`, Scala `2.13.17`, PySpark `4.1.3`), and the
Step-2/3 module check [M] (`.local-data/m6-image-20261214e/provenance.json`, `runtime-verify.json`). The cluster
rollout did not go cleanly. The first `update-image --execute` (`02:14:59Z` → `02:25:19Z`) failed with "Pods did not
become Ready on the new image", leaving a guarded `FAILED` record (`11-worker0-crash.log`: "Inspect guarded
prerequisites; no automatic retry or owner release"). A second attempt failed at a `kubectl delete`. A third reported
`NO_CHANGE` (configuration digest `73a92479…`) [M] (`.local-data/m6-cloud-h/run/11-*`, `14-*`, `15-*`). The
cause of the first failure is not analyzed in this draft. Every live Job of h-run2 and h3 ran image
`sha256:d803a24f…` [M] (`run2/`, `h3/gdelt-m6h-stream.job.json`). The precheck found the canonical owner `STOPPED` with
`0` unfinished operations (`00-precheck.txt`). The additive control schema (`m04.slot_ledger`, `m04.stream_batches`)
was applied (`20-schema-apply.txt`), and acquisition for both selections succeeded with no download, because Bronze
already held 2026-12-11 (`21-acquire.out`, `.local-data/m6-cloud-h/acquisition/`).

### 7.10.2 Run Inventory

| Run | Purpose | Topology | Outcome | Evidence |
|---|---|---|---|---|
| run1 | First live run | 2 workers, 2 + 2 cores | Bootstrap `COMPLETE` (`425 s`). The live phase failed on the shared-Service defect. Gold driver crash **recovered** (`resumed: true`); stream stalled, run abandoned (Chapter 5, §5.12.1) | `run/run1/` |
| h-run2 | Reference max-rate run (E01, E03 N = 2) | 2 workers, 2 + 2 cores | `COMPLETE`, after the guarded owner/operation recovery of the bootstrap (§5.12.2); `48/48 CONSUMED`; Gold clock `15:00` | `run/run2/` |
| h3 | E03 N = 1 | 1 worker, 1 + 1 cores | `COMPLETE`; `48/48 CONSUMED`; Gold clock `15:00`; final Gold head equal to h-run2's (Table 5.7) | `run/h3/`, `run/h3-chain.out` |
| h4-fault | FR: worker-pod kill (Chapter 5, §5.14) | 2 workers; `spark-workers-1` deleted at `04:46:29.567Z` | `COMPLETE`; worker re-registered in `18.9 s`; `94,771` rows, `48/48 CONSUMED`; final Gold head equal to h-run2's; no Job failure | `run/h4/`, `65-fault.log` |
| h5-15m | E02 single width | — | **Skipped**: widths hard-coded (`storage/gold.py:18`) | — |
| h6-paced | E01 at 1 slot/min (`15×` $r_{\text{ref}}$) | 2 workers | `COMPLETE`; 4 stream batches, 3 Gold publications; bounded lag; publish → Gold `11 min 05 s` – `11 min 37 s` | `run/h6/` |
| (all) | Unified cross-run summary | — | — | `run/99-all-runs-summary.md` |

*Table 7.13. GKE incremental-path runs of 2026-12-14. Source: `.local-data/m6-cloud-h/` (README, `*.env`, run directories).*

### 7.10.3 Reproduction

Each run is a fresh, isolated set of identifiers (bootstrap, ledger, stream, epoch, Silver and Gold namespaces)
selected by an env file (`.local-data/m6-cloud-h/h2.env`, `h3.env`, …). It is driven by
`.local-data/m6-cloud-h/run.sh` through the steps `freeze → bootstrap → handoff → live → feed → collect`, with the
gate (`gate.sh`) checking that both applications hold their executors before the feeder starts. Checkpoints and Spark
event logs live on the pods' `/work` `emptyDir`; the runs are experiments, not a service.

### 7.10.4 The Shared Driver Service Fix

The concurrent-driver defect and its fix are recorded in item 5 of §7.9 and in Chapter 5, §5.12.1. Its configuration
consequence (Table 2.7) is that **at most one Spark driver per namespace may carry the `spark-driver` Service label**.
Every other concurrent driver must advertise its pod IP, which the NetworkPolicy admits by the `component=driver` label.
