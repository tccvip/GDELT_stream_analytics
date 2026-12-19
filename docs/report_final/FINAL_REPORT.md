# Global News Event Stream Analytics with GDELT

**IT4931 — Big Data Storage and Processing · Final Project Report**

| | |
|---|---|
| **Project** | Global News Event Stream Analytics with GDELT |
| **Course** | IT4931 |
| **Report date** | 2026-12-14 (evidence cut-off: GKE runs completed 2026-12-14 05:03 UTC) |
| **Code revision** | Commit `79c988c` (live incremental experiments); see Appendix C for every revision and image digest |
| **Team** | See the contribution table below |

### Team Contributions

| Member | Student ID | Primary Responsibilities | Report Chapters Owned | Share of Work |
|---|---|---|---|---:|
| _(name, member 1)_ | _(ID)_ | _(e.g., architecture, ingestion, storage)_ | _(e.g., Ch. 1–4)_ | _(%)_ |
| _(name, member 2)_ | _(ID)_ | _(e.g., streaming correctness, recovery)_ | _(e.g., Ch. 5–6)_ | _(%)_ |
| _(name, member 3)_ | _(ID)_ | _(e.g., experiments, serving, dashboard)_ | _(e.g., Ch. 7–8)_ | _(%)_ |

*The team fills this table in before export. It is the only intentionally blank table in the report.*

---

## Table of Contents

- [Executive Summary](#executive-summary)
- [How to Read This Report](#how-to-read-this-report)
- [Chapter 1. Problem, Requirements, and GDELT Dataset Characteristics](#chapter-1-problem-requirements-and-gdelt-dataset-characteristics)
- [Chapter 2. System Architecture and Design Rationale](#chapter-2-system-architecture-and-design-rationale)
- [Chapter 3. Ingestion Pipeline and Provenance](#chapter-3-ingestion-pipeline-and-provenance)
- [Chapter 4. Layered Storage and Data Model](#chapter-4-layered-storage-and-data-model)
- [Chapter 5. Streaming Semantics, Correctness, and Recovery](#chapter-5-streaming-semantics-correctness-and-recovery)
- [Chapter 6. Windowed Analytics and Burst Detection](#chapter-6-windowed-analytics-and-burst-detection)
- [Chapter 7. Performance, Scalability, and Bottleneck Experiments](#chapter-7-performance-scalability-and-bottleneck-experiments)
- [Chapter 8. Serving, Dashboard, Discussion, and Conclusion](#chapter-8-serving-dashboard-discussion-and-conclusion)
- [Appendix A. Rubric Evidence Matrix](#appendix-a-rubric-evidence-matrix)
- [Appendix B. Architecture Decision Record Catalogue](#appendix-b-architecture-decision-record-catalogue)
- [Appendix C. Reproduction Guide, Run Identifiers, and Evidence Locations](#appendix-c-reproduction-guide-run-identifiers-and-evidence-locations)
- [Appendix D. Glossary of Internal Identifiers](#appendix-d-glossary-of-internal-identifiers)
- [Appendix E. Known Documentation Conflicts](#appendix-e-known-documentation-conflicts)

---

## Executive Summary

**Central engineering story.** This project built a distributed platform that answers one question about global news: *which topics increased most strongly in the latest window relative to historical behavior?* We made one decision first and applied it everywhere: **correctness is a hard constraint, and latency is optimized only inside it**. Every layer has an explicit contract:
- immutable, create-only raw storage;
- exact source-row accounting;
- deterministic record identities;
- receipted table commits;
- a single serialized writer.

Every control fails closed: an uncertain state halts the pipeline rather than publishing partial results. Performance was then recovered by **removing redundant work**, never by approximating. Each such optimization was accepted only after it showed exact (0/0) parity against an independent reference oracle or a full recompute.

**What was built.** The system runs on Google Kubernetes Engine (GKE) with two independent worker nodes. The data path is GDELT 2.0 (Events, Mentions, GKG) → create-only Bronze on Google Cloud Storage (GCS) → Kafka → Spark batch and Spark Structured Streaming → Apache Iceberg Silver and Gold tables, with a PostgreSQL control plane. One transformation codebase serves both a historical bootstrap and a live incremental path. Exact distinct counts over 15-minute, 1-hour and 24-hour sliding windows use a gap algorithm over quarter-hour cells rather than approximate sketches.

**What the evidence shows (GKE unless stated).**
- **Correct at cloud scale.** A 2-day historical bootstrap (2.73 GB compressed, 1,855,263 Silver rows) matched the reference oracle exactly across all three window widths: 779,541 window rows with 0/0 differences [M]. A 9-day bootstrap (11.07 GB) passed every integrity check, but no oracle was run on it [M].
- **Correct and repeatable in live streaming.** Four complete live runs used 1 or 2 workers, paced or maximum input rate, and one included an injected worker failure. Each ingested exactly 94,771 records, consumed 48 of 48 source files, ended with zero Kafka lag, and produced identical final Gold row counts (for example, 1,690,070 window rows) [M]. The 4-record difference between published (94,775) and accepted rows is fully explained: 4 GKG rows were rejected by the parser as invalid UTF-8 and recorded in the ledger (§5.9).
- **Fault tolerant.** Killing a Spark worker pod mid-batch lost 0 records and produced 0 duplicate outputs. The worker re-registered within 18.9 s, and the end-to-end result arrived 51 s later than in the fault-free baseline [M]/[D].
- **Throughput headroom, latency shortfall.** The live path kept up with 15× the real GDELT publication rate. At maximum rate it processed 2 hours of news in 16.6 minutes (7.2× real time) [D]. Publish-to-Gold latency, however, remains 11–12 minutes, far above the 120 s freshness objective. The cause is fixed per-batch (87–96 s) and per-publication (≥ 184 s) costs, not compute capacity [M].
- **Scale-out is sub-linear at this input size.** Going from 1 to 2 independent workers gave an end-to-end speedup S(2) = 1.17 and an efficiency E(2) = 58% [D]. The same fixed costs explain this.
- **Optimization without approximation.** The following changes were all accepted at exact parity:
  - natural output cadence for the bootstrap: window rows fell 123.8 M → 7.2 M [M];
  - a thin Silver index: −73.8% Silver bytes and −90.0% shuffle [M] (local);
  - selective GKG field retention: −77.9% canonical GKG bytes [M] (local);
  - lean Gold persistence: −24.5% runtime, a speedup of 1.33 [D] (local).

**What is not yet demonstrated:**
- the 120 s freshness SLO;
- an oracle comparison on the live GKE stream output;
- a stream-driver kill and a publisher kill on GKE;
- isolated window-width experiments on GKE (a local Gold-only E02 was run, §7.5);
- scale-out beyond 2 workers (trial quota);
- a ≥ 20 GB corpus;
- release-gated ClickHouse serving and the emerging-event dashboard demonstration.

Each gap is reported as `NOT_RUN` or `NOT_READY`, with its cause, rather than estimated.

---

## How to Read This Report

**Value-type labels (every number carries one).**

| Label | Meaning |
|---|---|
| **[M]** | Directly measured; the evidence path is cited |
| **[D]** | Derived from measurements by a stated calculation |
| **[E]** | Estimate; assumptions stated |
| **[H]** | Hypothesis, not yet tested |
| **[NM]** | Not measured |
| `NOT_RUN` / `NOT_READY` | An experiment tier that was not executed (`NOT_RUN`) or cannot be executed with the current build (`NOT_READY`), always with its concrete reason |

A scope qualifier in parentheses records where a number comes from: **(local)** is a laptop or local cluster; **(GKE)** is the cloud cluster; **(n = 1)** is a single run. **Local results are never presented as cloud results.**

**Qualification ladder (for components).** The ladder runs:

1. Designed
2. Implemented
3. Tested
4. Locally qualified
5. Cloud qualified
6. Representative scale (20–100 GB)

A component that has none of these is marked "Not verified". A component is never promoted on the strength of a happy-path run (`problem.md` §11.5).

**Evidence cut-off.**
- Main results use only evidence dated **2026-12-12 or later**. The latest is the GKE live runs of 2026-12-14.
- Verification records dated 2026-12-13 and 2026-12-14 are cited with their date and path.
- Older measurements appear only as motivation and are labeled *(context, pre-2026-12-12)*.

**Notation.**
- All timestamps are UTC.
- Windows are half-open, `[T − W, T)`: endpoint *T*, width *W* ∈ {15 min, 1 h, 24 h}, sliding every 15 min.
- A baseline reference end is written `T − k·24h`.
- The reference input rate $r_{\text{ref}}$ is GDELT's own cadence: one 15-minute slot per 15 minutes.

**Naming of runs.** The main text uses descriptive names: *2-day oracle-verified bootstrap*, *9-day cloud bootstrap*, *2-worker max-rate baseline*, *1-worker scale-out run*, *worker-pod termination test*, *paced-rate throughput run*, and *driver crash-recovery incident*. Raw run identifiers appear only in table footnotes and in Appendix C (Table C.2).

**Units.**
- Data volumes use SI decimal units (MB, GB), as recorded by the sources.
- Memory (RAM, JVM heap) uses binary GiB/MiB.
- Kubernetes resource limits and requests use the Kubernetes suffix **Gi** (for example, an `8 Gi` or `20 Gi` scratch limit).

---

# Chapter 1. Problem, Requirements, and GDELT Dataset Characteristics

*Rubric mapping: Architecture and streaming design (requirement and SLO framing, 5% of 15%).*

## 1.1 Context and Business Question

Global news is a high-velocity, heterogeneous stream in which events, organizations, locations, and themes change continuously. Media analysts, research groups, and monitoring organizations need to tell **a genuine surge in attention apart from routine fluctuation in publication volume**.

The coursework research question (`problem.md` §1) is:

> How can a distributed streaming platform identify emerging events and significant changes in global news attention with low processing latency and correct recovery behavior?

The central analytical question the platform must answer is: **"Which topics increased most strongly in the latest window relative to historical behavior?"** (`problem.md` §5; `docs/project/business_problem.md`).

Two interpretive boundaries apply throughout (`business_problem.md`, *Interpretation and evaluation*):
- **Attention is not severity.** Higher media attention does not mean a more severe real-world event. Machine translation, syndication, shifts in source coverage, and extraction artifacts can all produce spurious bursts.
- **No ground truth.** The project has no labeled ground-truth events. This report evaluates the **numerical correctness** of computed metrics against an independent reference oracle, not detection precision or recall.

## 1.2 Requirements Framework Before Technology Selection

The assignment suggests a reference stack (`GDELT → Kafka → Spark/Flink → Iceberg → ClickHouse/Druid → Grafana/Superset`, `problem.md` §4), but explicitly does not mandate it. We therefore defined a **four-axis requirements framework** before choosing any technology. Every choice in Chapter 2 is justified against these axes.

```mermaid
flowchart LR
    subgraph REQ["Requirements Framework (Four Axes)"]
        F["Axis 1 — Freshness<br/>Source-ready to dashboard SLO<br/>p95 ≤ 120 s"]
        H["Axis 2 — Historical Baseline<br/>28-day same-time baseline<br/>support ≥ 7"]
        Q["Axis 3 — Query Pattern<br/>Sliding 15m / 1h / 24h, 15m step<br/>burst ranking"]
        R["Axis 4 — Recovery & Reprocessing<br/>Immutable Bronze, replay,<br/>no observable loss or duplication"]
    end
    F --> C1["Per-update work proportional<br/>to new slots, not<br/>accumulated history"]
    H --> C2["History read from durable<br/>object storage, not<br/>Kafka retention"]
    Q --> C3["Exact distinct counting,<br/>per-endpoint outputs"]
    R --> C4["Deterministic identities, commit receipts,<br/>durable checkpoints, periodic oracle"]
```

*Fig. 1.1. The four requirement axes and their architectural consequences. Source: ADR-008 (Consequences); `docs/project/business_problem.md`; `docs/planning/experiment_plan.md` §B′.*

### 1.2.1 Axis 1 — Freshness

| Property | Specification | Source |
|---|---|---|
| Target | **Source-ready-to-dashboard latency, p95 ≤ 120 s**, reported separately per window width | ADR-008 A19; `experiment_plan.md` |
| Nature | Project-level SLO; the coursework sets no numerical latency SLA | `experiment_plan.md` |
| Status | **Not met** by the current build. Measured publish-to-Gold latency is 11–12 min at best (§7.3) [M]. An earlier 102 s engineering budget was withdrawn and is not evidence | ADR-008; Chapter 7 |
| Measurement boundaries | `t0` (last required source file appears in `lastupdate*.txt`) → `t8` (first dashboard query returning the fully released endpoint) | `experiment_plan.md` |
| Acceptance thresholds | ≥ 96 consecutive live slots for p95; ≥ 300 samples before claiming p99 | `experiment_plan.md` |

*Table 1.1. Freshness requirements (Axis 1). Source: ADR-008 A19; `docs/planning/experiment_plan.md`.*

**Design consequence.** GDELT publishes every 15 minutes, so a 120 s budget is 7.5× smaller than the interval between slots [D]. Each incremental update must finish well before the next slot arrives. This rules out any design whose per-update work grows with accumulated history (§2.4). Because `t0` starts when GDELT publishes the file, not when the platform notices it, polling intervals consume the same budget. A 15-minute polling cycle would violate the SLO by itself [D].

### 1.2.2 Axis 2 — Historical Baseline

| Property | Specification | Source |
|---|---|---|
| Baseline definition | For each endpoint `T`, compare against same-width windows ending at `T − k·24h`, `k = 1…28` (same time of day) | `business_problem.md` |
| Ranking eligibility | At least **7** valid historical windows (source-complete, quality-passing, `N > 0`); `x ≥ 10`, `excess ≥ 5` | `business_problem.md`; ADR-007 §7 |
| Minimum data span | `min(T) − 28 days − 24 h`, i.e., **29 days** of data for a full 24 h baseline | `phase6/E02-window-size.md` |
| No future leakage | A baseline for `T` may use only data available before the window starts; replay must reconstruct only the baseline available at the simulated time | `business_problem.md` |

*Table 1.2. Historical baseline requirements (Axis 2). Source: `docs/project/business_problem.md`; ADR-007 §7.*

**Design consequences.**
- A ranked burst can appear only after at least 7 days of valid history. A 9-day cloud bootstrap now provides that history (§7.7). A post-cut-off query found 9,466 `RANKED` rows, all at 15m (Table 6.8).
- A full 29-day history needs about `29 × 96 slots × 14.21 MB ≈ 39.6 GB` compressed [E], at the measured two-day density. That history must stay readable on demand without depending on broker retention.

### 1.2.3 Axis 3 — Query and Computation Pattern

| Property | Specification | Source |
|---|---|---|
| Windows | Half-open `[T − W, T)`, `W ∈ {15 min, 1 h, 24 h}`, **sliding every 15 minutes**; tumbling buckets alone do not satisfy the requirement | `business_problem.md`; `problem.md` §5 |
| Core aggregation | **Exact distinct counts** of events, documents carrying a label, and event–document pairs; non-additive across time cells | `business_problem.md`; ADR-006 §3 |
| Central query | Themes ranked by burst score, then excess, then stable label identifier | `business_problem.md` (A07) |
| Output volume | Each endpoint needs `29 days × 3 widths = 87` window cells for baselines [D]. Under the legacy dense contract one endpoint produced ≈ 179k window rows, 214k baseline rows and 214k burst rows *(context, pre-2026-12-12)* | ADR-006 §1; ADR-008 Context |

*Table 1.3. Query and computation pattern (Axis 3). Source: `docs/project/business_problem.md`; ADR-006; ADR-008.*

**Design consequence.** Exact distinct counts cannot be updated by simple addition (§6.2). The system must therefore persist per-quarter *membership* and recompute the affected windows. Approximate counting (HyperLogLog) was rejected because it would change published metrics (ADR-006 §4D; ADR-009). Output size is a separate bottleneck, which motivates the sparse output contract (ADR-008 A10).

### 1.2.4 Axis 4 — Recovery and Reprocessing

| Property | Specification | Source |
|---|---|---|
| Raw data | Bronze preserves ingested source data verbatim; rule changes reprocess from Bronze | `problem.md` §10; ADR-002; ADR-005 |
| Failure experiment | Terminate a stream worker or consumer; quantify lost records, duplicates, checkpoint restoration, offset behavior, and recovery time | `problem.md` §6.4 |
| Semantics claim | **No exactly-once claim from checkpointing alone.** The goal is *exactly-once observable analytical results* | `problem.md` §6.4; ADR-008 |
| Late data | No silent drops by watermark; late arrivals enter as corrections | Interim report §5.1 |

*Table 1.4. Recovery and reprocessing requirements (Axis 4). Source: `problem.md` §6.4, §10; ADR-002; ADR-005; ADR-008.*

### 1.2.5 Overarching Constraint: Accuracy First, Performance Second

The project adopted one governing principle across all four axes (ADR-009, 2026-12-12): **correctness guarantees are never traded for speed**. Performance gains must come from removing redundant work. An optimization is accepted only with all three of the following:
1. proof of equivalence against the reference oracle;
2. a map showing where any displaced guarantee now lives;
3. before/after measurements on identical real data.

The project also set an objective of replaying 20–100 GB in roughly 120 s. This is a project objective, not an SLA, and it is separate from the freshness SLO. It has not been met (§7.9).

## 1.3 GDELT 2.0 Dataset Characteristics

### 1.3.1 Source Structure

The coursework requires **GDELT 2.0 Events**; Mentions and the Global Knowledge Graph (GKG) are optional (`problem.md` §2). We adopt all three, because the mandatory metrics for emerging themes and entities (A03), burst ranking (A07) and media attention (A04) need GKG and Mentions. This choice is the main driver of processing cost (§1.3.3).

| Dataset | Content | Columns | Canonical Business Key | Event Time Used for Windows |
|---|---|---:|---|---|
| Events | Machine-extracted events (actors, actions, locations) | 61 | `GLOBALEVENTID` | `DATEADDED` |
| Mentions | Event-to-article links | 16 | Fingerprint of all typed fields | Mention observation timestamp |
| GKG 2.1 | Document-level themes, persons, organizations, locations | 27 | `(GKGRECORDID, collection, DocumentIdentifier)` | `V2.1DATE` |

*Table 1.5. The three GDELT 2.0 datasets. Source: interim report (`docs/report/project_report.md`) §3.1, §5.1; ADR-004 D2.*

Each dataset has two feeds: **main** (English) and **translingual** (machine-translated). The six feeds each publish one headerless, ZIP-compressed TSV file every 15 minutes, which together form one **slot**.

Three properties of the data shaped the identity and validation contracts *(context, pre-2026-12-12 audit of 32 slots, ADR-004 §Evidence)*:
- **Parser rejections occur only in GKG translingual:** 44 `INVALID_UTF8` rows and 90 `INVALID_COLUMN_COUNT` rows in 8 of 32 files. This motivated exact source-row accounting (§3.5).
- **Translingual `GKGRECORDID` serial numbers reset** after about 2,870 records, so distinct documents receive the same ID (4,341 reused IDs in the sample). Using `GKGRECORDID` alone as a key would silently drop 8.3% of sampled GKG documents. This motivated a composite key (§4.3.1).
- **Other datasets are clean on keys.** Events showed 0 key collisions in 61,274 records; Mentions showed only exact duplicates (6 of 130,621).

### 1.3.2 Measured Volume of the Two-Day Cloud Set

Coverage: `2026-12-10 00:00` → `2026-12-12 00:00 UTC` (192 slots). Compressed sizes come from GCS object sizes in the frozen batch manifest [M].

| Feed | Files | Compressed Size (MB) | Share [D] |
|---|---:|---:|---:|
| Events / main | 192 | 14.5 | 0.53% |
| Events / translingual | 192 | 11.4 | 0.42% |
| Mentions / main | 192 | 19.4 | 0.71% |
| Mentions / translingual | 192 | 15.1 | 0.55% |
| GKG / main | 192 | 903.8 | 33.12% |
| GKG / translingual | 192 | 1,764.4 | 64.66% |
| **Total** | **1,152** | **2,728.66 (2,728,659,131 B)** | **100%** |

*Table 1.6. Files and compressed bytes per feed, two-day cloud window. Files and bytes [M]: interim report §3.1 (evidence `.local-data/m6-cloud-20261212/report-snapshot/bronze-bytes.txt`). Shares [D] from the MB column.*

| Derived Metric | Value | Calculation |
|---|---:|---|
| Mean compressed volume per slot (6 files) | **14.21 MB** [D] | `2,728,659,131 B / 192` |
| GKG share of compressed bytes | **≈ 97.8–97.9%** [D] | `2,668.2 / 2,728.66 MB = 97.78%` from rounded per-feed sizes; the interim report states 97.9% |
| Events + Mentions share | ≈ 2.2% [D] | `60.4 / 2,728.66 MB` |
| GKG translingual-to-main ratio | 1.95× [D] | `1,764.4 / 903.8` |

*Table 1.7. Derived volume characteristics of the two-day cloud window. Source: interim report §3.1.*

**Rows and uncompressed size.** On the 32-slot audit sample, GKG accounted for about 35% of rows but nearly all bytes *(context, pre-2026-12-12)*. Each GKG row carries long lists of themes, persons, organizations, locations, tone scores and quotations. The uncompressed size of the full two-day set was not measured [NM]. On two local 8-slot sets the expansion ratio was 3.21× [D] (§4.7).

**Acquisition rate.** Two cloud acquisition Jobs downloaded at 39.1 MB/s and 21.8 MB/s [D] (§3.2). At 14.21 MB per slot, downloading one slot takes under 1 s [D], so download bandwidth is unlikely to limit freshness [H].

### 1.3.3 Why GKG Dominates Cost

1. **Byte share.** GKG is about 97.8–97.9% of compressed bytes [D] (Table 1.7).
2. **Analytical fan-out.** One GKG document emits many theme, person and organization labels. Metric A03 counts distinct documents per label, so (label, document) pairs far outnumber documents (§6.1).
3. **Silver write amplification before the thin-index redesign.** On 8 real slots (119.8 MB compressed), the legacy layout wrote two tables that together came to **3.6× the compressed input**: 222.6 MB for the observation index and 211.4 MB for canonical GKG (434.0 MB / 119.8 MB = 3.62×) [M] (local). Counting all four Silver tables gives **3.72×** (445.1 MB, Table 4.6). Thin-index redesigns ADR-010 and ADR-011 address this (§4.3.2–4.3.3).
4. **Shuffle and spill.** A 96-slot cloud Silver build on the legacy path shuffled 82.87 GB, which is about 60× its estimated compressed input [E], and suffered 5 worker evictions [M] (Table 7.11). Most of that shuffle proved to be redundant work rather than an intrinsic cost (§7.9 item 1).

## 1.4 Workload Sizing and Justification

### 1.4.1 Conversion Against the Coursework Target

`GOALS.md` §2 targets a representative workload of **20–100 GB** where feasible. A smaller workload must be justified by data characteristics, not by inflating metrics.

| Compressed Volume | Equivalent Slots | Equivalent GDELT Days | Label |
|---|---:|---:|---|
| 2.73 GB (oracle-verified cloud set) | 192 | 2 | [M] |
| ≈ 10.9 GB (7-day minimum baseline + current day) | 768 | 8 | [E] |
| 11.07 GB (largest corpus processed, 9-day cloud bootstrap) | 864 | 9 | [M] |
| 20 GB | ≈ 1,407 | ≈ 14.7 | [E] |
| ≈ 39.6 GB (full 28-day baseline for 24 h windows) | 2,784 | 29 | [E] |
| 100 GB | ≈ 7,037 | ≈ 73.3 | [E] |

*Table 1.8. Compressed volume targets mapped to GDELT slots and days. Estimates [E] assume the two-day density of 14.21 MB/slot. The 9-day set measured about 1.23 GB/day [D] (§7.7).*

### 1.4.2 Why the Largest Processed Corpus Is Below 20 GB

The largest processed corpus is 11.07 GB, or 55% of the 20 GB lower bound [D]. The boundary is justified by measured constraints, not projections:

| Factor | Measured / Derived Evidence | Label |
|---|---|---|
| GKG payload complexity | ≈ 97.8–97.9% of compressed bytes; multi-label fan-out; two GKG feeds (§1.3) | [M]/[D] |
| Shuffle and scratch envelope | The first 2-day bootstrap attempts exceeded the `8 Gi` scratch limit (6 evictions) and then the `20 Gi` limit (sampled peak 20,531,502,095 B) (Table 5.11) | [M] (GKE) |
| Scratch headroom at 9 days | Scratch peaked at ≈ 14 GiB of the `20 Gi` limit on one worker; both worker CPUs were saturated (§7.7) | [M] (GKE) |
| GKE trial quota | 2 × `e2-standard-4` (3.92 vCPU, 13.0 GiB allocatable each); no scaling past 2 nodes without owner approval | [M] (GKE) |
| Compute capacity | 4 executor cores in total; processing 20 / 50 / 100 GB in 120 s would need ≈ 140 / 350 / 700 vCPU (Table 7.11) | [E] |
| 24 h output volume | Full-cadence output on 2 days produced 123.8 M window rows and two oracle out-of-memory failures; natural cadence reduced it to 7.2 M (§7.9 item 4) | [M] (GKE) |

*Table 1.9. Empirical constraints that bound the processed corpus. Source: interim report §7, §8.2–8.3, §10, §12; `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13); `.local-data/m6-cloud-g/` (2026-12-13).*

**Reporting discipline** (`GOALS.md` §2; `phase6/E04-data-volume.md`):
- Identical files are never duplicated to claim a larger corpus.
- Timestamps are never shifted and IDs are never synthesized to inflate volume.
- An unreachable volume tier is reported as `NOT_RUN` with its cause, never extrapolated.

**Bridge to Chapter 2.** The four axes above turn into concrete constraints: per-update work must track new data, history must live in durable storage, counts must be exact, and recovery must leave no observable trace. Chapter 2 shows how one architecture meets all four, and why the obvious alternatives were rejected.

---

# Chapter 2. System Architecture and Design Rationale

*Rubric mapping: Architecture and streaming design (design and alternatives, 10% of 15%).*

## 2.1 Target Architecture: Continuous Slot-Incremental Spark

The accepted target architecture is **continuous slot-incremental Spark** (ADR-008, 2026-12-11). It refines the hybrid Spark batch + Structured Streaming baseline of ADR-001 and runs two processing paths:

- **Historical bootstrap path.** Bronze on GCS → a Spark batch application → Iceberg Silver and Gold. It reads Bronze directly and **bypasses Kafka** (ADR-008 A4).
- **Incremental streaming (replay) path.** Bronze → publisher → Kafka → **one** long-running Spark Structured Streaming application (`foreachBatch`) → Iceberg Silver, followed by a separate Gold driver → Iceberg Gold → ClickHouse → Grafana (ADR-008 A5).

Both paths **share one transformation codebase**: normalization, key-scoped canonicalization, quarter-hour cells, the gap algorithm, and the endpoint assembler. Both **write the same Silver and Gold tables**. Canonical writes are **serialized**: one writer per domain, and the bootstrap must finish before live streaming starts (ADR-008 A17).

```mermaid
flowchart TB
    SRC["GDELT 2.0<br/>lastupdate*.txt (poll) · masterfilelist* (gap recovery)<br/>6 feeds × 15-min slots"]
    ING["Ingestion Service<br/>download · SHA-256 verify · manifest registration"]
    BR[("Bronze — GCS<br/>create-only (if_generation_match=0)<br/>Workload Identity · raw ZIPs + manifests")]
    LED[("PostgreSQL<br/>Iceberg JDBC catalog<br/>slot ledger · operations · write ownership")]

    SRC --> ING --> BR
    ING -. "slot state" .-> LED

    subgraph P1["(1) Historical Bootstrap Path — bypasses Kafka"]
        B1["Frozen Bronze inventory [start, W)"]
        B2["Spark batch"]
        B1 --> B2
    end

    subgraph P2["(2) Incremental Streaming / Replay Path"]
        K[["Kafka<br/>events · mentions · gkg<br/>idempotent producer, acks=all<br/>PUBLISHED marker"]]
        SS["Spark Structured Streaming (Silver)<br/>foreachBatch · durable checkpoint"]
        GD["Gold driver<br/>frozen, resumable plans"]
        K --> SS --> GD
    end

    BR --> B1
    BR -- "replay / new slots" --> K

    subgraph CORE["Shared Transformation Codebase"]
        N["Normalization + source-row accounting"]
        C["Key-scoped canonicalization"]
        G["Quarter-hour cells · gap distinct counting<br/>endpoint assembly · baseline · burst"]
        N --> C --> G
    end

    B2 --> CORE
    GD --> CORE
    SS --> CORE

    W{{"Serialized Canonical Writer<br/>single writer per domain<br/>bootstrap completes before live stream"}}
    CORE --> W

    ICE[("Iceberg on GCS<br/>Silver: thin observation index + canonical tables<br/>Gold: quarter cells, windows, sparse baselines/bursts<br/>commit receipts")]
    W --> ICE
    W -. "receipts, CONSUMED" .-> LED

    ORA["Periodic Reference Oracle<br/>outside the freshness path<br/>re-derives from Bronze"]
    BR -.-> ORA
    ICE -.-> ORA

    CH[("ClickHouse<br/>per-endpoint revisions · releases")]
    GR["Grafana<br/>reads released views only"]
    ICE --> CH --> GR
```

*Fig. 2.1. End-to-end target architecture. Solid lines are data flow; dashed lines are control and verification flow. Source: ADR-008 §Decision; interim report §2.1; ADR-010.*

| Component | Role | Notes |
|---|---|---|
| GCS | Object store for Bronze, Silver, and Gold | Iceberg on GCS cloud-qualified (§4.5) |
| Kafka | Incremental transport and replay buffer | **Not** the historical archive |
| Spark Structured Streaming + Spark batch | One processing engine for live and historical paths | No Flink |
| Apache Iceberg | Table format for Silver and Gold: snapshots, atomic per-table commits, merge-on-read | JDBC catalog in PostgreSQL |
| PostgreSQL | Control plane: catalog, slot ledger, operation state machine, write ownership | |
| ClickHouse | Serving projection (per-endpoint revisions, release gating) | Contains no Gold logic |
| Grafana | Analytical and operational dashboards; reads released views only | Never redefines metrics |
| GKE | Distributed execution environment | 2 nodes, Spark Standalone, worker anti-affinity |

*Table 2.1. Component roles. Source: ADR-008 (Technology decisions); interim report §2.1, §4.*

### 2.1.1 The Incremental Path as Deployed on GKE

The incremental path first ran end to end on GKE on 2026-12-14 (Chapter 7). It is three separate Kubernetes Jobs. Each is a separate Spark application, and they run in order:

1. **Historical bootstrap** (Spark batch) over `[start, W)`. It uses natural output cadence (ADR-012) and lean Gold persistence (ADR-009 O1), and marks every source before `W` as `HISTORICAL_COMMITTED` in the slot ledger.
2. **Handoff record.** A create-only control record fixes the watermark `W` and the per-partition Kafka end offsets of the three topics. The stream starts from these offsets, never from `earliest` (ADR-008 A17).
3. **Silver stream and Gold driver.** The Silver stream is a Spark Structured Streaming application. The Gold driver runs as a separate process, so a Gold failure never stops Silver ingestion. It continues the bootstrap's Gold namespace at **full cadence from `W`**. Each driver tick either **resumes** an unfinished frozen plan or freezes a new one. A plan pins the Silver snapshot vector, the event-time clock and a content-addressed presence object, so a retried tick recomputes exactly the same coverage (`processing/streaming/gold_driver.py`).

**Lean incremental persistence (experiment setting).** ADR-009 O1 allows lean Gold persistence only for a namespace's first publication. For the 2026-12-14 experiments the Gold driver set `BPRIME_EXPERIMENT_LEAN_INCREMENTAL=1`, so that incremental publications also use lean persistence. This is **an experiment setting, not the production default**; full persistence remains the audit mode. Every manifest of these runs records `persistence_mode: lean`.

**Scan-bounding fixes.** The local incremental qualification found three per-tick costs that grew with history instead of with the new batch. All three were fixed in commit `79c988c`:

| Fix | Before | After | Code |
|---|---|---|---|
| Bounded ledger reads | Every stream status tick read every slot-ledger row | Reads only slots from one day before the oldest unfinished slot; older terminal rows never change | `storage/ledger.py:77`; `processing/streaming/incremental.py:201` |
| Bounded receipt lookup | `committed_step` scanned the table's whole snapshot lineage through Spark SQL | Walks parent links from the current snapshot to the operation's base snapshot only (Iceberg API, no Spark job) | `storage/spark.py` (`committed_step`, `_ancestors_after`) |
| Bounded `sources` read | The Gold driver read the whole Bronze `sources` table each tick | Reads only the registrations of the versions it maps | `processing/streaming/gold_driver.py:231, 343` |

*Table 2.2. Scan-bounding fixes in the incremental path (commit `79c988c`). Source: code comments cited; `docs/verification/m3_local_incremental_qualification.md` §Open items.*

No before/after timing of these fixes on identical input exists [NM], so their effect is not quantified. After the fixes, the 2-worker max-rate baseline's 51 ledger-status calls took 2.772 s in total, and every Gold publication spent 1.6–2.7 s in 31 receipt lookups [M] (`.local-data/m6-cloud-h/run/run2/47-chain.out`).

## 2.2 Trade-off Analysis on the Latency–Cost–Correctness Triangle

Every candidate architecture was judged on three vertices:
- **Latency:** the ability to meet the 120 s freshness SLO.
- **Cost:** compute, storage, operational footprint, and the number of codebases maintained.
- **Correctness:** a single source of truth, exact distinct counts, late-data handling, and reproducibility.

Under ADR-009, correctness is a **hard constraint**: any alternative that violates it is rejected, whatever it gains in latency or cost.

```mermaid
flowchart TB
    L["Latency<br/>(SLO p95 ≤ 120 s)"]
    CO["Cost<br/>(compute · storage · ops · codebases)"]
    CR["Correctness<br/>(hard constraint — ADR-009)"]
    L --- CO
    CO --- CR
    CR --- L
    X["Chosen architecture:<br/>per-update work ∝ new slots<br/>one engine · one source of truth<br/>exact distincts · off-path periodic oracle"]
    L -.-> X
    CO -.-> X
    CR -.-> X
```

*Fig. 2.2. The latency–cost–correctness triangle and the position of the chosen architecture. Source: ADR-008; ADR-009.*

| Candidate | Latency | Cost | Correctness | Decision |
|---|---|---|---|---|
| Cumulative frozen epochs (legacy, ADR-003) | ✗ Work grows with history; freeze → activation 906 s *(context, pre-2026-12-12)* | ✗ Rebuilds Silver and all Gold every epoch | ✓ | Superseded (ADR-008) |
| Pure Lambda | ✓ Fast speed layer possible | ✗ Two analytical codebases | ✗ Both must match exactly; double counting at the cutoff | Rejected (ADR-009) |
| Pure Kappa through Kafka | ✓ | ✗ ≈ 40 GB of Kafka retention just for baselines | ⚠ History tied to broker retention | Rejected for history (ADR-008 A4/A5) |
| Flink replacing Spark | ≈ No demonstrated benefit at a 15-min cadence | ✗ Full rewrite | ≈ | Rejected (ADR-008 A20) |
| Dual-sink / ClickHouse hot path | ✓ Saves about one Iceberg commit | ✗ Duplicated logic | ✗ Second source of truth for corrections | Rejected (ADR-008 A20) |
| Window computation in ClickHouse | ≈ | ✗ Gold logic split across engines | ✗ Outside oracle coverage | Rejected (ADR-008 A20; `problem.md` §5) |
| **Continuous slot-incremental Spark (chosen)** | Work ∝ new slots; SLO **not met** (§7.3) | One engine, one codebase | ✓ Deterministic identities, recomputation, periodic oracle | **Accepted** (ADR-008) |

*Table 2.3. Architectural alternatives. Legend: ✓ satisfies · ✗ violates · ≈ neutral · ⚠ risk. Source: ADR-008 (Alternatives, Context); ADR-009.*

### 2.2.1 Why Not Pure Lambda

A Lambda architecture runs a **batch layer**, which recomputes over all history, beside a **speed layer**, which maintains a low-latency incremental view, and merges the two at query time.
- **Cost.** It needs two analytical implementations of every metric, which doubles the work of every policy change.
- **Correctness: the cutoff problem.** Merging needs a clean cutoff `T` between the layers. For **distinct counts**, a document seen on both sides of `T` (late arrivals, republished files, translingual lag) is **double-counted** if the layer counts are summed, or **dropped** if it is excluded from both. Because distinct counts are non-additive, the merge would have to happen at membership level, which is effectively a third layer.
- **Latency.** Sub-second speed is unnecessary at a 15-minute source cadence.

The chosen design keeps Lambda's core virtue, reproducible recomputation from immutable raw data, without a second codebase. Full recomputation is isolated in the periodic oracle (ADR-008 A18). `problem.md` §10 confirms that immutable Bronze does not require Lambda.

### 2.2.2 Why Not Pure Kappa Through Kafka

Pure Kappa treats the broker log as the only source of truth and replays Kafka from the beginning for every reprocess.
- **Historical volume.** About 39.6 GB of history [E], multiplied by the replication factor, would duplicate data already held in Bronze.
- **Evidence.** Bronze objects are create-only and SHA-256-verified. Kafka retention is an operational setting that can truncate data: *Kafka retention is not the archive*.
- **Bootstrap overhead.** Pushing history through Kafka adds serialization and acknowledgment work. The bootstrap therefore reads Bronze directly (ADR-008 A4).
- **Accepted trade-off.** The bootstrap cannot demonstrate Kafka throughput or offset recovery (§2.3); those proofs must come from the incremental path.

### 2.2.3 Why Spark Structured Streaming Rather Than Flink

| Criterion | Rationale | Source |
|---|---|---|
| Source cadence | GDELT publishes every 15 min; the SLO is 120 s, not milliseconds. Slot-aligned micro-batches fit naturally | ADR-008 A19 |
| Observed bottlenecks | Legacy trigger overhead was 1–3 s *(context, pre-2026-12-12)*; the bottlenecks were full recomputation and serving, which Flink does not remove. The live path's fixed costs (§7.9 item 6) are in per-batch commit work, not in the engine's scheduling | ADR-008 Context; §7.9 |
| Engine unification | Bootstrap, oracle and streaming share DataFrame/SQL logic | ADR-001 |
| Storage integration | Iceberg on GCS is cloud-qualified with Spark on GKE (§4.5) | Interim report §4 |
| Coursework scope | Both engines are accepted; comparing them is a stretch goal | `problem.md` §3, §7 |

*Table 2.4. Rationale for Spark Structured Streaming over Flink. Source: ADR-001; ADR-008 A19, A20; `problem.md` §3, §7.*

**Scope of the claim.** We do **not** claim that Spark is faster than Flink. We argue that switching engines would not address the measured limiting factors, while one engine lowers cost and correctness risk.

### 2.2.4 Why Gold Logic Is Not Placed in ClickHouse or Grafana

1. **Single source of truth.** Late data rewrites quarter cells, endpoints and baselines up to 28 days ahead. Computing windows in ClickHouse would require mirroring every correction in two engines.
2. **Oracle coverage.** The oracle checks Gold against a full recomputation. Logic inside ClickHouse would sit outside that check.
3. **Coursework rule.** Dashboards must *present* computed results and must not redefine analytical logic (`problem.md` §5).

ClickHouse is therefore a disposable query projection of per-endpoint revisions with release gating (§8.1). That serving layer is **Designed**, not implemented.

## 2.3 What Each Processing Path Can and Cannot Demonstrate

| Dimension | (1) Historical Bootstrap | (2) Incremental Streaming via Kafka |
|---|---|---|
| Input | Frozen Bronze inventory for `[start, W)` | Kafka records published from Bronze, with completion markers |
| Engine | Spark batch | Structured Streaming (Silver) + Gold driver |
| Gold output cadence | **Natural:** 15m every quarter, 1h at `:00`, 24h at `00:00`; quarter tables still persisted 96/day (ADR-012) | **Full:** all three widths at every 15-min endpoint |
| **Can demonstrate** | Batch correctness against the oracle; bulk throughput; staged batch recovery | Streaming correctness; offset and checkpoint behavior; latency; Kafka lag; worker and driver failure recovery |
| **Cannot demonstrate** | ✗ Kafka throughput · ✗ stream offset recovery · ✗ streaming latency · ✗ the `problem.md` §6.4 stream kill | ✗ Bulk bootstrap throughput |
| Evidence on GKE (≥ 2026-12-12) | 2-day oracle-verified bootstrap: COMPLETE in 6,305 s, watermark oracle 0/0 across 15m/1h/24h [M] (§5.9). 9-day bootstrap: COMPLETE, integrity checks pass, no oracle [M] (§7.7) | Four complete live runs (2026-12-14): identical results across 1/2 workers, two rates, and a worker-pod kill; no oracle on the stream output [M] (§5.9, §5.14) |
| Primary rubric criteria | Storage, Analytics, part of Correctness | Streaming correctness (20%), Throughput/scalability (15%), Fault tolerance (10%) |

*Table 2.5. Evidentiary scope of the two paths. Source: interim report §2.2; `docs/verification/m6_bootstrap_qualification.md` §14; `.local-data/m6-cloud-h/run/99-all-runs-summary.md`.*

**Reporting consequence.** The bootstrap's success is never presented as evidence of Kafka throughput, streaming latency or offset recovery. Those criteria, worth 45% of the grade, rest on the incremental-path runs of Chapters 5 and 7.

## 2.4 Architectural Evolution: From Frozen Epochs to Slot-Incremental Processing

All measurements in this section are **context from the legacy frozen-epoch path** *(pre-2026-12-12)*. They explain why the architecture changed and are not used as results.

| Legacy Measurement (attempt 9) | Value *(context)* | Implication |
|---|---|---|
| Newest slot → Grafana | 4,240 s (n = 1; dominated by a 30-min ingest delay and 15-min polling) | Far above 120 s |
| Freeze → activation | 906 s | Fixed per-epoch overhead alone exceeded the SLO |
| Silver, 1-record micro-batch | 110 s | Work did not scale with new data |
| Full-generation serving export | 112–487 s | Dense output was its own bottleneck |
| Spark trigger overhead | 1–3 s | Spark scheduling was not the bottleneck |

*Table 2.6. Legacy frozen-epoch measurements motivating the change. Source: ADR-008 §Context (context, pre-2026-12-12).*

The legacy design had two structural barriers (ADR-008; ADR-007):
1. **History-proportional work.** Every epoch reloaded all data and recomputed a full Gold generation. Per-batch Gold runtime grew from 45 s to 149 s as data accumulated *(context)*.
2. **Global quality invalidation.** One rejected row anywhere in the epoch marked every window incomplete, so bursts could **never** be ranked. ADR-007 fixed this with window-scoped quality (§6.4).

```mermaid
timeline
    title Architecture Decision Evolution (2026)
    11-09 : ADR-001 — Hybrid Spark batch + Structured Streaming baseline
    11-21 : ADR-002 — Application-level append-only Bronze (SeaweedFS)
    12-09 : ADR-003 — GKE deployment with frozen epochs
          : ADR-004 — Source-row accounting, GKG composite key, verification V1-V7
    12-10 : ADR-005 (proposed) — Bronze on GCS
          : ADR-006 (proposed) — True incremental Gold
    12-11 : ADR-008 — Continuous slot-incremental Spark (A1-A20)
          : ADR-005 and ADR-007 accepted via ADR-008
    12-12 : ADR-009 — Accuracy first, remove redundant work
    12-13 : ADR-010 — Thin Silver observation index
          : ADR-011 — Selective canonical GKG field retention
          : ADR-012 — Natural output cadence for historical bootstrap
```

*Fig. 2.3. Timeline of architecture decisions ADR-001 to ADR-012. Source: `docs/architecture/adr/README.md`.*

## 2.5 Architecture Decision Matrix

| ADR | Decision | Status | Primary Axis | Current Evidence Level |
|---|---|---|---|---|
| **001** | Hybrid Spark batch + Structured Streaming; shared logic | Accepted; refined by 008 | Correctness, Cost | Engine operational on GKE |
| **002** | Application-level append-only Bronze (SeaweedFS) | Superseded for new deployments by 005 | Recovery | Legacy data only |
| **003** | GKE + Spark Standalone, digest-pinned images; frozen epochs | Superseded as processing model by 008; deployment facts in force | Recovery | Cluster operational |
| **004** | Source-row identity; ACCEPTED / TYPED_REJECT / PARSER_REJECT; composite GKG key; verification V1–V7 | Accepted; amended by 008, 010 | Correctness | Implemented; 4-record publish gap on GKE explained by it (§5.9) [M] |
| **005** | Create-only Bronze on GCS; separate writer/reader IAM; Workload Identity | Accepted (via 008) | Recovery, History | Operational on GKE [M] |
| **006** | Incremental Gold (legacy option A) | Largely superseded by 008 | Freshness, Cost | Historical |
| **007** | Window-scoped quality (`m05-v2`) | Accepted (via 008 A11) | Correctness | Matched prediction 145,257 / 211,116 on real data [M] (local) |
| **008** | **Continuous slot-incremental Spark (A1–A20)** | Accepted target | All four axes | Bootstrap cloud-qualified (2 days); incremental path executed on GKE, not oracle-verified; SLO not met |
| **009** | Accuracy first; performance only by removing redundant work. O1: lean Gold persistence | Principle accepted; O1 for experimental replay | Correctness, Cost | O1: −24.5% Gold runtime, exact parity [D] (local, §7.8) |
| **010** | Silver observations as a thin identity/provenance index; Bronze is payload evidence; hash never proves equality | Accepted; implemented, not qualified | Cost, Correctness | −73.8% Silver bytes, digests identical [M] (local, n = 1) |
| **011** | Canonical GKG retains 14 of 27 positions | Accepted; implemented, not qualified | Cost | −77.9% canonical GKG bytes [M] (local, n = 1) |
| **012** | Natural output cadence for the bootstrap; quarter tables still 96/day | Accepted; implemented, not qualified | Cost, Query | Window rows 123.8 M → 7.2 M with watermark oracle 0/0 [M] (GKE; confounded with other changes) |

*Table 2.7. Architecture decision matrix. Source: `docs/architecture/adr/README.md`; ADR-001…ADR-012; evidence as cited in the chapters referenced.*

## 2.6 Deployment Environment

The runtime is GKE in `us-central1-a`, namespace `gdelt-a9`. Two independent `e2-standard-4` nodes host the Spark Standalone workers. Pod anti-affinity places each worker on its own node, which satisfies the independent-node condition for scale-out (`problem.md` §6.3).

```mermaid
flowchart TB
    subgraph GKE["GKE Cluster (us-central1-a) · Namespace gdelt-a9"]
        subgraph N1["Node 1 (e2-standard-4: 3.92 vCPU, 13.0 GiB allocatable)"]
            SM["Spark Master"]
            W0["Spark Worker 0<br/>2 cores · 4 GiB Spark memory<br/>8 GiB container limit<br/>scratch emptyDir limit 20 Gi"]
            PG[("PostgreSQL<br/>Iceberg JDBC catalog<br/>slot ledger · operations")]
        end
        subgraph N2["Node 2 (e2-standard-4: 3.92 vCPU, 13.0 GiB allocatable)"]
            W1["Spark Worker 1<br/>2 cores · 4 GiB Spark memory<br/>8 GiB container limit<br/>scratch emptyDir limit 20 Gi"]
            DRV["Driver Jobs<br/>bootstrap · stream · Gold driver"]
            SVC["Kafka · ClickHouse · Grafana"]
        end
        W0 <-. "pod anti-affinity" .-> W1
    end

    subgraph GCP["GCS & IAM (Workload Identity)"]
        BR[("Bronze bucket<br/>writer: gdelt-bronze-writer<br/>reader: gdelt-bronze-reader")]
        LK[("Lake warehouse<br/>Iceberg Silver & Gold")]
    end

    ING["Ingestion Job"] --> BR
    W0 --> BR
    W1 --> BR
    W0 --> LK
    W1 --> LK
    DRV --> PG
    DRV --> SM
```

*Fig. 2.4. GKE deployment topology. Source: interim report §7; `docs/verification/m6_bootstrap_qualification.md` §14.*

| Item | Configuration |
|---|---|
| Cluster | 2 × `e2-standard-4` (3.92 vCPU, 13.0 GiB allocatable per node) [M] |
| Spark Standalone | 1 master, 2 anti-affine workers, each with 2 cores and 4 GiB of Spark memory (3 GiB executor heap for bootstrap Jobs) in an 8 GiB container. Worker scratch `emptyDir` limit: `20 Gi`, restored from `8 Gi` on 2026-12-12. Ephemeral-storage request: `10 Gi` (2026-12-14) [M] |
| Images | All digest-pinned (Appendix C, Table C.1). Live experiments of 2026-12-14: `sha256:d803a24f…5f26`, commit `79c988c`. Its build, classpath probe, runtime verification (Python 3.14.4, Java 17.0.21, PySpark 4.1.3) and module check all passed [M] |
| Live Spark applications | Stream and Gold driver are independent Spark applications: 1-core executors with `1536m` (1.5 GiB) memory, `spark.cores.max` = 2 (2 workers) or 1 (1 worker) [M] |
| Concurrent drivers | At most one driver per namespace carries the label of the shared `spark-driver` Service; every other driver advertises its pod IP (§7.9 item 5) |
| Storage | Bronze bucket and lake warehouse on GCS; Iceberg JDBC catalog in PostgreSQL [M] |
| Identities | Workload Identity; no static keys. Drivers and workers read Bronze and administer the lake; only the ingestion identity can create Bronze objects [M] |

*Table 2.8. GKE deployment configuration. Source: interim report §7; `.local-data/m6-image-20261214e/provenance.json`; `.local-data/m6-cloud-h/run/99-all-runs-summary.md`.*

## 2.7 Requirement Traceability and Component Qualification Status

| Minimum Requirement (`problem.md` §3) | Implementing Components | Qualification Level (2026-12-14) | Key Remaining Gaps |
|---|---|---|---|
| 1. Automated ingestion into Kafka | Acquisition CLI, create-only GCS Bronze, Kafka publisher with completion markers | Acquisition **Cloud qualified** (1,152 files) [M]. Kafka replay publication **executed on GKE**: 48/48 versions published with markers in each of 4 live runs [M] | Live `lastupdate` polling; `masterfilelist` gap recovery |
| 2. Raw, normalized and aggregate layers | GCS Bronze; Iceberg Silver and Gold on GCS | Iceberg on GCS **Cloud qualified**; 2-day bootstrap **Cloud qualified** (oracle 0/0); thin Silver **Tested** (local) | Representative 20–100 GB scale; thin Silver cloud qualification |
| 3. Streaming with multiple windows | Structured Streaming Silver + Gold driver; 15m/1h/24h | **Locally qualified** (incremental-vs-rebuild 42/42; handoff 27/27). **Executed on GKE** with cross-run equality; no GKE oracle | Oracle on GKE stream output; late-slot correction on GKE |
| 4. Analytical storage and serving | Iceberg Gold; ClickHouse release-gated serving | Gold **Cloud qualified** (2 days); serving **Designed** | Serving publisher and released views not implemented |
| 5. Dashboard, latency, failure testing | Grafana; latency telemetry; fault tests | Worker-pod kill **tested on GKE** (n = 1); recovery protocol **Locally qualified**; dashboard and end-to-end SLO **Not verified** | Dashboard over released views; `t0`/`t8` instrumentation; stream-driver kill on GKE |

*Table 2.9. Traceability of `problem.md` §3 requirements. Source: `problem.md` §3; Chapters 3–8.*

## 2.8 Chapter Summary

- Four requirement axes drive the design (§1.2), with correctness as a hard constraint (ADR-009).
- One engine and one transformation codebase serve both paths. There is one source of truth for Gold, and create-only Bronze makes every result reproducible.
- Lambda, Kappa, Flink, dual-sink and ClickHouse-side windowing were rejected. Each either breaks a correctness constraint or adds complexity without a demonstrated latency benefit.
- Both paths have now run on GKE. The bootstrap is cloud-qualified on 2 days; the incremental path has run on GKE but has not been oracle-verified there.

**Bridge to Chapter 3.** Everything this architecture guarantees starts with where the data comes from. Chapter 3 follows a GDELT file from the public portal into create-only Bronze and onto Kafka, and shows how every source row is accounted for along the way.

---

# Chapter 3. Ingestion Pipeline and Provenance

*Rubric mapping: Ingestion pipeline (15%).*

## 3.1 Ingestion Requirements and Scope

The coursework requires automated retrieval of GDELT files and publication of their records into Kafka or an equivalent system (`problem.md` §3.1). The dataset structure and volume are covered in Chapter 1 (§1.3) and not repeated here. Ingestion has two responsibilities:
1. **Acquisition and Bronze registration.** Discover source files, verify their integrity (MD5, ZIP structure, SHA-256), write the raw archives to create-only Bronze on GCS, and record source manifests and slot state in PostgreSQL.
2. **Broker publication.** Publish Bronze archives into the Kafka topics `events`, `mentions` and `gkg` with idempotent delivery and a durable completion marker. The historical bootstrap bypasses Kafka and reads Bronze directly (ADR-008 A4).

## 3.2 Source Acquisition and Provenance Verification

In plain terms, provenance answers one question: can every number in the report be traced back to the exact bytes GDELT published? The acquisition pipeline makes the answer "yes" by construction.

The two-day cloud window (192 slots, 1,152 expected source files) was acquired on GKE on 2026-12-12. Two numbers in this section are easy to confuse:
- **576** is the number of files *downloaded in this run* (42 + 534; Table 3.1).
- **582** is the number of sources the interim report lists as *already registered in Bronze* before the run; these were verified, not rewritten (Table 3.2).

The two counts sum to 1,158, six more than the 1,152-file selection. The interim report does not itemize those six. They are most likely registrations outside this selection [H]. The selection itself was promoted at exactly **1,152 / 1,152** registered sources [M].

```mermaid
sequenceDiagram
    autonumber
    participant GDELT as "GDELT 2.0 Portal"
    participant ING as "Ingestion Job"
    participant GCS as "GCS Bronze (create-only)"
    participant PG as "PostgreSQL (control & slot ledger)"
    participant K as "Kafka (events · mentions · gkg)"

    ING->>GDELT: Discover files (coverage plan / lastupdate*.txt)
    GDELT-->>ING: File URLs, sizes, upstream MD5
    ING->>GDELT: Download ZIP archive
    ING->>ING: Verify MD5 and ZIP structure, compute SHA-256
    ING->>GCS: Upload ZIP (if_generation_match=0, SHA-256 metadata)
    alt Object already exists
        GCS-->>ING: 412 Precondition Failed
        ING->>GCS: Read existing SHA-256 (reuse if identical, fail if different)
    else Created
        GCS-->>ING: 200 OK (generation pinned)
    end
    ING->>GCS: Write source manifest
    ING->>PG: Register file version; slot ledger = ACQUIRED
    opt Incremental / replay path
        ING->>K: Produce rows (idempotent producer, acks=all)
        ING->>K: flush() — fail closed on any unresolved delivery
        ING->>PG: Write completion marker (offset ranges, digest, rejects); PUBLISHED
    end
```

*Fig. 3.1. Acquisition, create-only Bronze registration, and Kafka publication. Source: ADR-005; `docs/architecture/data_flow.md` §2–3.*

| Step | Job | Measured Result [M] | Evidence |
|---|---|---|---|
| Coverage selection | `prepare coverage-plan` | Frozen; 1,152 expected sources | `acquisition/01-*` |
| Historical download, range 1 | `ingestion historical` (12-10 00:00–01:45) | 42 archived; 351,086,436 B in 8.97 s (39.1 MB/s [D]) | `acquisition/02-*` |
| Historical download, range 2 | `ingestion historical` (12-11 01:45 → 12-12 00:00) | 534 archived; 1,521,402,637 B in 69.86 s (21.8 MB/s [D]) | `acquisition/03-*` |
| Bronze promotion and registration | `prepare promote` | 1,152 / 1,152 `REGISTERED` (14:44:40–15:00:08Z) | `acquisition/04-*` |

*Table 3.1. Cloud acquisition Jobs, 2026-12-12. Byte counts include GDELT master file lists. Paths relative to `.local-data/m6-cloud-20261212/`. Source: interim report §3.2.*

| Provenance Check | Outcome [M] | Significance |
|---|---|---|
| Previously registered sources (582) | Zero updates; original creation timestamps preserved | Re-acquisition is non-destructive and idempotent |
| Newly acquired objects (576) | Created on 2026-12-12 | Clean separation between earlier and new runs |
| Uniqueness per (dataset, feed, slot) | Exactly 1 bound version per slot; 0 duplicates across 1,152 sources | Deterministic batch freeze |
| Manifest linkage | Every source carries a SHA-256-addressed manifest linking it to its ingestion run and code revision | Reproducible rebuilds and audit |

*Table 3.2. Provenance verification, two-day cloud window (2026-12-12). Source: interim report §3.2.*

## 3.3 Create-Only Bronze on Google Cloud Storage

`problem.md` §10 defines "immutable raw storage" as a **data-management lifecycle**. Original bytes are preserved, raw files are never edited to fix parsing bugs, and changes are reprocessed into versioned derived layers. It does not require WORM hardware or per-worker ACLs.

The project moved from application-level append-only Bronze on SeaweedFS (ADR-002) to storage-enforced create-only Bronze on GCS (ADR-005):
- **Storage precondition.** Uploads use `if_generation_match=0`, so GCS itself refuses an overwrite. On a race, identical bytes are reused; different bytes fail closed.
- **Least-privilege IAM.** Workload Identity removes static keys. The ingestion identity may create and read Bronze objects but not delete them; Spark identities only read Bronze.
- **Network scoping.** A NetworkPolicy limits pod egress to the metadata endpoint and Google APIs.

| Dimension | Legacy SeaweedFS Bronze (ADR-002) | GCS Bronze (ADR-005) |
|---|---|---|
| Immutability enforcement | Application-level only | Storage-level create-only + IAM without delete |
| Integrity | Application SHA-256 | Verify-before-write; SHA-256 stored in object metadata |
| Credentials | Static keys in cluster Secrets | Workload Identity; separate writer and reader identities |
| Durability | Single-zone PVC shared with Iceberg | Provider-managed bucket, decoupled from cluster storage |
| Retention lock | — | Deliberately unlocked, so lifecycle cleanup stays an explicit administrative act |

*Table 3.3. Bronze immutability mechanisms compared against `problem.md` §10. Source: ADR-002; ADR-005.*

## 3.4 Kafka Publication and Producer Idempotence

On the incremental path, a publisher reads registered Bronze archives and emits typed records into three Kafka topics, with three safeguards:
1. **Idempotent producer with `acks=all`.** Every batch waits for full in-sync-replica acknowledgment.
2. **Flush before marker.** The publisher calls `flush()` and fails closed on any unresolved delivery. Only after all rows of a file version are acknowledged does it record the per-partition offset ranges, a publisher digest and the `PUBLISHED` marker.
3. **Deterministic source-row identity.** Every message carries a `row_id` derived from `(file_version_id, row_number)` (ADR-004 D1).

**What producer idempotence does and does not prevent.** Kafka's idempotent producer removes *network-retry* duplicates within one producer session. It does **not** remove duplicates caused by:
- a publisher restart, which brings a new producer ID;
- an explicit replay that publishes the same version again;
- GDELT republishing the same record in a new file version.

These duplicates are removed downstream, in this order:
1. The publisher refuses versions already committed.
2. A repeated marker must match byte for byte.
3. Transport duplicates collapse on `row_id`.
4. Business duplicates collapse on the canonical key (§4.3.1).

```mermaid
stateDiagram-v2
    [*] --> MISSING : Upstream slot absent
    [*] --> ACQUIRED : Bronze object + manifest registered
    ACQUIRED --> HISTORICAL_COMMITTED : Bootstrap batch commit (slot < W)
    ACQUIRED --> PUBLISHED : Kafka flush + completion marker (slot ≥ W or replay)
    PUBLISHED --> CONSUMED : Landed row_ids = expected records<br/>AND committed offsets ≥ last offset<br/>AND Bronze digest verified
    MISSING --> ACQUIRED : Late slot recovered
```

*Fig. 3.2. Slot-ledger state machine. Source: `docs/architecture/data_flow.md` §3, §6; ADR-010 §Decision 5.*

## 3.5 Source-Row Accounting Contract

In plain terms, the problem is this: if a malformed line is skipped quietly, nobody can later tell whether a row was rejected or lost. An early reference run *(context, pre-2026-12-12)* found exactly this. The archive path quarantined 14 `INVALID_UTF8` rows, while the Kafka path skipped them and kept only counts. ADR-004 D1 replaced this with an exact accounting contract.

```mermaid
flowchart LR
    RAW["Bronze ZIP archive<br/>T total lines<br/>identity = (file_version_id, row_number)"]
    RAW --> PARSE["Line decode & TSV parse"]
    PARSE -- "UTF-8 / column-count error" --> PR["PARSER_REJECT (R)<br/>[row_number, reason] in publication metadata<br/>raw bytes stay in Bronze"]
    PARSE -- "valid TSV" --> TYPE["Typed normalization"]
    TYPE -- "schema / type error" --> TR["TYPED_REJECT<br/>Silver quarantine"]
    TYPE -- "valid typed row" --> ACC["ACCEPTED<br/>Silver observations"]
    TR --> S["Landed Silver set (S)"]
    ACC --> S
    S --> INV{"Exact partition<br/>S ∩ R = ∅<br/>row_number ∈ [1..T]<br/>|S| + |R| = T"}
    PR --> INV
```

*Fig. 3.3. Source-row disposition: `T = ACCEPTED + TYPED_REJECT + PARSER_REJECT`. Source: ADR-004 D1.*

Every source row has **exactly one** disposition: accepted, type-rejected (quarantined), or parser-rejected (recorded in the publication metadata, with the original bytes kept only in Bronze). Nothing is filtered silently. The live GKE runs exercise this rule directly. Four GKG rows were published as parser rejects, so 94,775 parsed rows became 94,771 accepted rows (§5.9).

| Verification Stage | Checks | Evidence |
|---|---|---|
| Completion-time accounting (per source) | No duplicate identity in Silver; `S ∩ R = ∅`; every row number in range; `|S| + |R| = T`; R equals the persisted reject set; fail closed otherwise | Passed for 1,152 / 1,152 versions in the 2-day cloud bootstrap [M] (GKE) and 5,184 / 5,184 in the 9-day bootstrap [M] (GKE) |
| Audit-time accounting (oracle) | All of the above, plus an independent recount of T from Bronze and a re-parse of every reject | 192 / 192 archives, 296,609 rows; 134 parser rejects, all in translingual GKG *(context, pre-2026-12-12)* |
| Negative mutation tests m1–m6 | Lost row disguised as reject; duplicated row; overlap; total mismatch; hidden reject; altered reason | m1–m4 caught in 192 / 192 sources; m5 in 8 / 8 reject-bearing files *(context, pre-2026-12-12)* |

*Table 3.4. Source-row accounting checks. Source: ADR-004 §Evidence; `docs/verification/m6_bootstrap_qualification.md` §14; `.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log`.*

## 3.6 Slot Ledger as Completeness Evidence

The PostgreSQL **slot ledger** keeps one row per source version. Each row holds the version's Bronze URI, SHA-256, state (Fig. 3.2), expected record count, Kafka offset ranges and consumption counts. Two invariants govern it:
1. **No reliance on cross-topic ordering.** A `PUBLISHED` marker may arrive before all its records do. The version simply stays `PUBLISHED` until the remaining rows land.
2. **Content-verified consumption** (ADR-010 §5). A version becomes `CONSUMED` only when all three of the following hold:
   1. the distinct landed `row_id`s equal the expected records;
   2. the committed offsets cover every partition range in the marker;
   3. one read of the Bronze archive reproduces the publisher digest.

The ledger is **completeness evidence, not analytical truth**. It decides whether a window is source-complete; the values themselves come only from committed Silver tables.

## 3.7 Ingestion Status and Remaining Gaps

Acquisition and Bronze registration are operational on GKE. The Kafka replay publisher has run on GKE in four live runs: 48 / 48 versions were published with completion markers each time, and every one was later consumed [M] (§5.9). Three components needed for unattended live operation are still unimplemented:
- short-interval `lastupdate*.txt` polling (target 10 s);
- automated `masterfilelist*` gap recovery for missed or late slots;
- a long-running live publisher; the GKE runs used a replay feeder over already-registered Bronze.

| Metric | Scope | Status on GKE |
|---|---|---|
| Replay publication of 8 slots (48 versions, 94,775 parsed records, 148.6 MB) | 4 live runs, 2026-12-14 | **Measured as slot-start spacing:** 8 slot starts in 70–91 s at maximum rate, and 7 min at 1 slot/min [M] (Table 7.5) |
| Sustained publish rate in records/s and MB/s per tier (1×, 2×, 5×, 10×) | E01 protocol | `NOT_RUN`: the feeder logs slot starts, not per-version flush durations, and no ≥ 30 min tier was run |
| Publisher flush and marker latency (p50/p95) | Per file version | `NOT_READY`: not instrumented |
| Discovery-to-Bronze latency (`t0` → `t2`) | Live slots | `NOT_READY`: requires `lastupdate` polling |
| Kafka storage and compression ratio | 72 h retention | `NOT_RUN` |

*Table 3.5. Ingestion and publication measurements on GKE. Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `docs/architecture/data_flow.md` §6.4.*

**Bridge to Chapter 4.** Once a record is in Bronze and on Kafka, the question becomes where and how it is stored, so that it can be deduplicated, counted exactly, and recovered after a crash. Chapter 4 describes the layered storage model that makes those guarantees cheap enough to run.

---

# Chapter 4. Layered Storage and Data Model

*Rubric mapping: Storage and data model (10%).*

## 4.1 Layered Storage Overview: File Format vs. Table Format

In plain terms, a pile of data files is not a table. If a writer crashes halfway through adding ten files, a reader must never see five of them. A file format organizes bytes inside one file; a table format decides which files make up the table at any moment and switches that set atomically.

- **File format: Apache Parquet.** Parquet stores columns contiguously and compressed. A query reads only the columns it needs, and row-group statistics let it skip data. Row-group size also controls executor memory. In one cloud bootstrap attempt, reading wide drill-down arrays exhausted executor heap; capping Parquet row groups at **16 MiB** resolved it (§5.13). Parquet alone offers no atomic multi-file commit, no snapshot isolation, and no row-level update.
- **Table format: Apache Iceberg.** Iceberg organizes a table as a versioned metadata tree: metadata file → snapshot → manifest list → manifests → Parquet data and delete files. A commit is an **atomic compare-and-swap** of the current metadata pointer in the PostgreSQL catalog. Readers therefore see either the whole previous snapshot or the whole new one, never a partial write. Merge-on-read updates write small delete files rather than rewriting data. This keeps the hot path cheap, at the price of extra read work until off-path compaction.

```mermaid
flowchart LR
    BR[("Bronze<br/>GCS: create-only ZIPs + manifests<br/>immutable raw evidence")]
    SI[("Silver<br/>Iceberg (Parquet, merge-on-read)<br/>thin observations · quarantine<br/>canonical events · mentions · gkg")]
    GO[("Gold<br/>Iceberg (Parquet)<br/>quarter cells · occ · evidence<br/>sparse windows · baselines · bursts")]
    SV[("Serving (Designed)<br/>ClickHouse per-endpoint revisions<br/>releases · released views")]
    CT[("Control plane<br/>PostgreSQL: catalog · slot ledger<br/>operations · single canonical owner")]

    BR -- "normalize & account" --> SI
    SI -- "quarter cells & gap assembly" --> GO
    GO -- "revision export & release row" --> SV
    CT -. "atomic snapshots · ledger · receipts" .-> SI
    CT -. "generations · logical digests" .-> GO
    CT -. "source manifests · slot states" .-> BR
```

*Fig. 4.1. Medallion layers, serving projection, and control plane. Source: interim report §4; `docs/architecture/data_flow.md` §5.*

| Layer | Location | Content & Identity | Lifecycle & Commit Semantics |
|---|---|---|---|
| **Bronze** | GCS bucket, `bronze/<dataset>/<feed>/<slot>/…`; manifests | Original ZIPs; `file_version_id = identity(file_id, sha256)` | Create-only; a correction is a new version |
| **Silver** | Iceberg on GCS: `observations`, `quarantine`, `events`, `mentions`, `gkg` | Occurrence `row_id`; unique canonical key; quarantine for invalid rows | Merge-on-read, partitioned by `days(observed_at)`; receipted commits |
| **Gold** | Iceberg: `occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`, `windows`, `baselines`, `bursts` | Per-quarter memberships and counts; sparse endpoint outputs | Versioned generations with logical-digest receipts and pinned snapshots |
| **Serving** | ClickHouse revision tables, `releases`, `released_*` views | One complete revision per (scope, end, width) | Release-gated visibility (*Designed*) |
| **Control** | PostgreSQL | Write-operation state machine; persistent canonical owner | One canonical writer per domain; atomic catalog pointers |

*Table 4.1. Storage layers. Source: interim report §4; ADR-010; ADR-012.*

## 4.2 Bronze: Immutable Raw Archives and Manifests

Bronze is the permanent ground truth for reprocessing, audit, and targeted payload recovery. Objects follow a deterministic key layout and come with two manifest families:
- **Source manifests** bind (dataset, feed, slot, file name, SHA-256, size, URI, ingestion run).
- **Batch manifests** freeze an immutable set of file versions for a bootstrap or experiment, so any rerun reads exactly the same input. Every run in Chapter 7 uses a frozen selection (Appendix C).

## 4.3 Silver: Canonicalization, Thin Index, and Quarantine

### 4.3.1 Identity Contracts and Canonical Keys

Silver uses two identities (ADR-004 D1–D2):
- **Occurrence identity (`row_id`)**, a deterministic hash of `(file_version_id, row_number, policy)`. Replaying the same file version collapses to the same rows.
- **Canonical business key**: `GLOBALEVENTID` for Events; a full typed-field fingerprint for Mentions; and `(GKGRECORDID, collection, DocumentIdentifier)` for GKG.

Translingual GKG serial numbers reset (§1.3.1). The composite GKG key therefore keeps distinct documents apart and flags each reuse as `RECORD_ID_REUSED`:

| Scenario | Legacy key (`GKGRECORDID` only) | Accepted composite key |
|---|---|---|
| Serial restart: one ID assigned to articles A and B | 1 `DISPUTED` row; both excluded from Gold | 2 `VALID` rows, both flagged `RECORD_ID_REUSED`; both counted |
| Identical row in a republished file | `VALID`, 2 occurrences | `VALID`, 2 occurrences |
| Same ID and document, different content | `DISPUTED`, excluded | `DISPUTED`, excluded; deterministic display variant |
| Same ID, corrected URL | `DISPUTED`, excluded | 2 `VALID` rows, flagged (disclosed, bounded double-count risk) |

*Table 4.2. GKG identity resolution. Source: ADR-004 D2.*

### 4.3.2 Thin Observation Index with Bronze as Payload Evidence

In plain terms, the legacy Silver layer stored every full raw row twice, once as an observation and once as the canonical record. For GKG, the largest dataset, that meant paying twice for data nobody reads. ADR-010 (accepted 2026-12-13; implemented, not yet cloud-qualified) reduces the observation table to a **10-column identity and provenance index**. It also drops the full-payload columns from the canonical tables, so **Bronze becomes the only full payload store**.

| Column | Purpose |
|---|---|
| `row_id` | Occurrence identity; replay idempotency |
| `dataset`, `feed` | Canonical scope; tie-breaking |
| `file_version_id`, `row_number` | Exact Bronze locator for re-derivation; completion accounting |
| `observed_at` | Event time; partitioning |
| `business_key` | Canonical grouping key |
| `payload_hash` | Fingerprint for the hot path (index only) |
| `gkg_record_id` | One-hop record-ID reuse closure |
| `ingested_at` | First-ingestion clock |

*Table 4.3. Columns of the thin Silver observation index. Source: ADR-010 §Decision 1.*

**Hash discipline** (ADR-010 §3). `payload_hash` is used to *find* candidate equal rows, but it **never proves equality**. When two occurrences share a key, their complete typed values are compared, re-derived from Bronze if necessary. Any hash collision or contradiction fails closed.

```mermaid
erDiagram
    OBSERVATIONS_THIN {
        string row_id PK
        string dataset
        string feed
        string file_version_id
        int row_number
        timestamp observed_at
        string business_key FK
        string payload_hash
        string gkg_record_id
        timestamp ingested_at
    }
    QUARANTINE {
        string row_id PK
        string dataset
        string file_version_id
        int row_number
        string rejection_reason
        string source_fields
    }
    CANONICAL_TABLES {
        string business_key PK
        string row_id FK
        timestamp observed_at
        string status "VALID or DISPUTED"
        int source_occurrences
        array quality_flags
        array source_fields "GKG: 14 of 27 kept"
    }
    GOLD_CELLS {
        timestamp quarter_start PK
        string metric_id PK
        string dimension_key PK
        long count_or_membership
    }
    GOLD_ENDPOINTS {
        timestamp window_end PK
        int width_minutes PK
        string metric_id PK
        string dimension_key PK
        double value_or_burst_score
        string quality_status
    }
    OBSERVATIONS_THIN }o--|| CANONICAL_TABLES : "collapses by business_key"
    CANONICAL_TABLES ||--o{ GOLD_CELLS : "aggregates into 15m cells"
    GOLD_CELLS ||--o{ GOLD_ENDPOINTS : "assembled via gap algorithm"
```

*Fig. 4.2. Entity-relationship model of Silver and Gold. Source: ADR-010 §Decision 1; interim report §4.*

### 4.3.3 Selective GKG Field Retention

Even after the index was thinned, the canonical GKG `source_fields` column held **94.6%** of canonical GKG bytes [M] (local, n = 1). ADR-011 (accepted 2026-12-13; implemented, not yet cloud-qualified) keeps all 27 array positions so that indexes stay stable. It retains the **14 positions** that analytics or documented policy need, and sets the **13 unused positions to null**. The fingerprint and key are still computed over all 27 fields, and Bronze keeps the complete record.

| Kept (14) | Pruned to `null` (13) |
|---|---|
| `GKGRECORDID`, `V2.1DATE`, `V2SOURCECOLLECTIONIDENTIFIER`, `V2SOURCECOMMONNAME`, `V2DOCUMENTIDENTIFIER` (identity, time, source) · `V1THEMES`, `V2ENHANCEDTHEMES`, `V1PERSONS`, `V2ENHANCEDPERSONS`, `V1ORGANIZATIONS`, `V2ENHANCEDORGANIZATIONS` (A03/A07 labels) · `V1LOCATIONS`, `V2ENHANCEDLOCATIONS` (countries) · `V2.1ALLNAMES` (entity aliases) | `V1COUNTS`, `V2.1COUNTS`, `V1.5TONE`, `V2.1ENHANCEDDATES`, `V2GCAM`, `V2.1SHARINGIMAGE`, `V2.1RELATEDIMAGES`, `V2.1SOCIALIMAGEEMBEDS`, `V2.1SOCIALVIDEOEMBEDS`, `V2.1QUOTATIONS`, `V2.1AMOUNTS`, `V2.1TRANSLATIONINFO` (translingual provenance kept in `feed`), `V2EXTRASXML` |

*Table 4.4. Retention of the 27 GKG 2.1 positions in canonical Silver. No analytical or validation requirement uses a pruned field. Source: ADR-011 §Decision.*

### 4.3.4 Quarantine, Merge-on-Read, and Key-Scoped Canonicalization

- **Quarantine.** Rows that fail typed validation go to the `quarantine` table with their reason and source fields. Quarantine never feeds analytics. It provides accountability and drives window-scoped quality (§6.4).
- **Merge-on-read.** Silver uses merge-on-read, partitioned by `days(observed_at)`. Locator partitioning by key, which would prune historical merge scans, is specified but **not implemented**.
- **Key-scoped canonicalization**, shared by the bootstrap and streaming paths. For a batch's new observations Δ, only the touched keys are recomputed. Single-occurrence keys pass straight through. Multi-occurrence keys join the thin index. Bronze is read only for a newly disputed key or a repeated-hash check.

```mermaid
flowchart TB
    DELTA["New batch observations (Δ)<br/>anti-joined on row_id"]
    K["Touched keys K_Δ<br/>keys(Δ) ∪ GKG reuse closure"]
    IDX["Scan thin observation index"]
    SPLIT{"Multi-occurrence<br/>or dispute / reuse?"}
    FAST["Single-occurrence key:<br/>pass through from Δ"]
    JOIN["Multi-occurrence key:<br/>broadcast join"]
    BR{"Newly DISPUTED or<br/>repeated hash?"}
    FETCH["Targeted Bronze re-derivation<br/>(fail closed on mismatch)"]
    MERGE["Iceberg MERGE on business_key<br/>emit changed quarters Q*"]

    DELTA --> K --> IDX --> SPLIT
    SPLIT -- "No (majority)" --> FAST --> MERGE
    SPLIT -- "Yes (rare)" --> JOIN --> BR
    BR -- "No" --> MERGE
    BR -- "Yes" --> FETCH --> MERGE
```

*Fig. 4.3. Key-scoped canonicalization with targeted Bronze re-derivation. Source: ADR-010 §3–4; `docs/architecture/data_flow.md` §4.1.*

## 4.4 Gold: Quarter-Hour Cells, Sparse Outputs, and Commit Receipts

Gold separates intermediate quarter-hour state from endpoint outputs:
- **Five quarter-hour tables** (`occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`) are always persisted for all **96 quarters per day**. They support exact distinct counting (§6.2) and baseline assembly at any endpoint.
- **Three endpoint tables** (`windows`, `baselines`, `bursts`) follow the **sparse output contract**, which omits zero-count rows while preserving exact ranks. They use **natural cadence** in the bootstrap and **full cadence** live (§6.5).
- **Receipted commits.** Every Iceberg write embeds (operation, step, logical digest) in the snapshot properties and records a receipt in PostgreSQL. Recovery can then tell exactly which steps committed.

```mermaid
sequenceDiagram
    autonumber
    participant WR as "Serialized writer (bootstrap or stream)"
    participant PG as "PostgreSQL (operations & catalog)"
    participant ICE as "Iceberg table on GCS"

    WR->>PG: Look up receipt for (operation, step)
    alt Receipt exists
        PG-->>WR: Committed snapshot + logical digest (skip step)
    else Not committed
        WR->>ICE: Write Parquet data/delete files + manifest
        WR->>PG: Atomic compare-and-swap of metadata pointer<br/>(snapshot properties: operation, step, digest)
        alt Swap succeeds
            PG-->>WR: New snapshot pinned
            WR->>PG: Persist commit receipt
        else Outcome uncertain (network / crash)
            PG-->>WR: Operation stays UNRESOLVED until reconciled
        end
    end
```

*Fig. 4.4. Receipted Iceberg commit protocol. Source: ADR-009 O1; `docs/architecture/data_flow.md` §7.2.*

## 4.5 Cloud Qualification of Iceberg on Google Cloud Storage

Storage-level qualification ran on GKE with Workload Identity on 2026-12-12. All **8 of 8** checks passed:

| # | Check (GKE, 2026-12-12) | Result [M] | Significance |
|---|---|---|---|
| 1 | Workload Identity on driver and executors | PASS | No static keys in pods |
| 2 | Merge-on-read `MERGE` with delete files | PASS | Silver update path works on GCS |
| 3 | Compaction and snapshot expiry | PASS | Off-path maintenance works |
| 4 | 200 sequential commits | PASS: p50 0.82 s, **p95 1.03 s**, p99 6.60 s | Meets the p95 ≤ 2.0 s gate |
| 5 | Interrupted-commit resume | PASS (resumed exactly once) | Receipts are idempotent on GCS |
| 6 | Concurrent appenders and `MERGE` conflict | PASS | Catalog conflict detection works |
| 7 | Checkpoint recovery after pod termination | PASS | Driver checkpoint persists |
| 8 | Orphan-file detection | PASS | Safe cleanup |

*Table 4.5. Iceberg-on-GCS storage qualification (GKE, 2026-12-12). Source: interim report §4; `docs/verification/x1_gcs_qualification.md`.*

## 4.6 Control Plane and Serving Boundaries

- **PostgreSQL control plane.** It hosts the Iceberg catalog, source and batch registrations, coverage selections, the slot ledger, the write-operation state machine, and the persistent canonical owner (§5.6).
- **ClickHouse serving (*Designed*).** ClickHouse is a disposable projection of per-endpoint revisions, made visible only through release rows (§8.1).

## 4.7 Storage Amplification Analysis

Storage amplification (physical layer bytes ÷ compressed source bytes) was the main driver of ADR-010 and ADR-011. The figures below are **local** measurements on real Bronze archives.

| Silver Table (Legacy Layout, 8 Real Slots) | Parquet Size [M] (local) | Ratio to Compressed Input (119.8 MB) [D] |
|---|---:|---:|
| `observations` (full payload) | 222.6 MB | 1.86× |
| Canonical `gkg` (all 27 fields) | 211.4 MB | 1.76× |
| Canonical `mentions` | 7.2 MB | 0.06× |
| Canonical `events` | 3.9 MB | 0.03× |
| **Observations + canonical GKG** | **434.0 MB** [D] | **3.62× (the "≈ 3.6×" quoted in §1.3.3 and §8.4)** |
| **All four Silver tables** | **445.1 MB** [D] | **3.72×** |

*Table 4.6. Legacy Silver amplification on 8 real slots (119.8 MB compressed, 384.5 MB expanded, 86,427 rows) [M] (local). The two ratios differ only in scope: 3.6× counts the two large tables, and 3.72× counts all four. Source: `docs/verification/bulk_silver_assessment.md` §6 (2026-12-12).*

| Optimization and Workload (local, n = 1) | Before [M] | After [M] | Change [D] |
|---|---:|---:|---:|
| **Thin Silver index (ADR-010)**: 8 real slots, 88.1 MB compressed, 68,319 rows | | | |
| — `observations` bytes | 181.0 MB | 6.7 MB | −96.3% |
| — canonical events / mentions / gkg | 3.9 / 6.6 / 162.1 MB | 2.2 / 4.5 / 79.2 MB | −43.6% / −31.8% / −51.1% |
| — **Total Silver bytes** | **353.6 MB** (4.01× input) | **92.6 MB** (1.05× input) | **−73.8%** |
| — Bytes written by a 1-slot incremental batch | 20.9 MB | 0.8 MB | −96.2% |
| Diagnostic: `source_fields` share of canonical GKG | 79.16 MB with | 4.25 MB without | 94.6% of bytes |
| **GKG field retention (ADR-011)**: 2 real slots, 4 GKG archives | | | |
| — canonical `gkg` bytes | 21.16 MB | 4.68 MB | **−77.9%** (on top of ADR-010) |

*Table 4.7. Local storage effect of ADR-010 and ADR-011 on identical real inputs, with zero row differences against a full-recompute reference. Note that the two "before" totals (4.01× here, 3.72× in Table 4.6) come from different 8-slot inputs. Source: `docs/verification/silver_thin_index.md` §5, §6, §9 (2026-12-13).*

The physical size of each layer was measured afterwards for the two cloud bootstraps (§7.7). The measurement was read-only, taken on 2026-12-14 after the evidence cut-off:
- **Bronze:** from the frozen batch manifests and the 5,184 per-version source manifests (`expanded_size_bytes`).
- **Silver and Gold:** `gcloud storage du -s` per Iceberg table on GCS.
- **Serving:** ClickHouse `system.parts`.

| Layer | 2-Day (attempt f) | 9-Day (`m6g_9d_20261213g`) | ÷ Bronze Compressed (2-day / 9-day) [D] |
|---|---:|---:|---:|
| Bronze, compressed (ZIP) | 2.729 GB | 11.068 GB | 1× / 1× |
| Bronze, uncompressed | 8.749 GB | 35.545 GB | 3.21× / 3.21× |
| Silver (5 Iceberg tables) | 0.915 GB | 3.727 GB | 0.34× / 0.34× |
| Gold (8 Iceberg tables) | 0.754 GB | 3.057 GB | 0.28× / 0.28× |
| — of which analytical outputs (`windows`, `baselines`, `bursts`) | 0.128 GB | 0.589 GB | 0.05× / 0.05× |
| Serving: ClickHouse `gdelt_serving.{windows, baselines, bursts}`, all scopes | — | 5.09 M rows; 1.43 GB on disk (3.37 GB uncompressed) | not comparable |

*Table 4.8. Physical storage per layer on GKE for the 2-day and 9-day bootstraps [M]. GB = 10⁹ B. Run IDs: Table C.2. Source: `.local-data/m6-cloud-h/run/layer-sizes-summary.md` and `run/layer-sizes/`.*

**Findings and caveats:**
- **Linear growth.** From 2 to 9 days, Bronze grew 4.06×, Silver 4.07× and Gold 4.05× [D].
- **Silver is smaller than its input.** It is 0.34× of the compressed and 0.10× of the uncompressed Bronze.
- **Gold is mostly maintenance state.** The quarter-cell occurrence table `occ` and the `evidence` table hold 78–80% of Gold bytes. The three analytical outputs are 17–19%.
- **GCS figures are an upper bound.** They count every object stored under a table path, including files of superseded snapshots and any orphans.
- **ClickHouse figures are not per-scope.** The serving tables are the unpartitioned legacy tables shared by several scopes, so their bytes cannot be split per scope. The 97,423 rows of the 9-day demo scope occupy about 37 MB in memory [E].
- **Still `NOT_RUN`:** the planned E04 amplification sweep (1×/2×/5×/10× tiers), Kafka log size, and the size of the PostgreSQL control plane.

**Bridge to Chapter 5.** These storage contracts (identities, receipts, atomic snapshots, the ledger) are only worth something if they hold while the pipeline is running and failing. Chapter 5 tests exactly that, first for correctness in normal operation and then under real and injected failures.

---

# Chapter 5. Streaming Semantics, Correctness, and Recovery

*Rubric mapping: Part A, Streaming processing correctness (20%, §5.1–5.9); Part B, Fault tolerance and recovery analysis (10%, §5.10–5.15).*

## Part A — Streaming Processing Correctness

## 5.1 Event-Time Semantics

News arrives late, out of order, and sometimes twice. If windows were assigned by arrival time, a network outage would shift a news burst into the wrong hour, and a replay would never reproduce the original result. The platform therefore assigns every record to windows **by its dataset-defined event time, never by arrival or processing time**.

| Concern | Contract Rule |
|---|---|
| Event time | Dataset-specific observation timestamp (`observed_at`); acquisition or processing time never replaces it |
| Windows | Half-open `[T − W, T)`, `W ∈ {15, 60, 1440}` min, every 15 min; widths computed independently |
| Duplicates | Transport duplicates collapse on `row_id`; canonical facts deduplicate on the business key; conflicting payloads become `DISPUTED`, never silently merged |
| Late data | No silent watermark drops; late slots arrive through Kafka as corrections |
| Offsets & checkpoints | Durable checkpoint + slot ledger; a version is `CONSUMED` only when committed Silver matches its digest and offsets cover its marker |
| Commit protocol | Atomic per-table Iceberg commits with receipts; uncertain outcomes become `UNRESOLVED` and block canonical writes; stale ownership released only after proof the old process stopped |
| Semantics claim | **No end-to-end exactly-once claim.** Publication and `foreachBatch` execution are at-least-once; identities, receipts and recomputation target *effectively-once observable results*, bounded by evidence (§5.15) |

*Table 5.1. End-to-end streaming semantic contract. Source: ADR-008; `docs/architecture/data_flow.md` §7; interim report §5.1.*

| Dataset | Event-Time Field | Rationale | Invalid Timestamp |
|---|---|---|---|
| Events | `DATEADDED` | First observation of the event; finer than the day-only `SQLDATE` | Row quarantined (`TYPED_REJECT`) |
| Mentions | `MentionTimeDate` | When GDELT observed the mentioning article; matches attention timing (A04) | Row quarantined |
| GKG 2.1 | `V2.1DATE` | Document timestamp, used as an observation-time proxy (A03, A07) | Row quarantined |

*Table 5.2. Event time per dataset. Source: interim report §5.1; ADR-004 D1.*

## 5.2 Sliding Windows and Width Independence

Every view covers a half-open interval `[T − W, T)` for `W ∈ {15 min, 1 h, 24 h}`, advancing every 15 minutes. To avoid rescanning raw rows for overlapping windows, rows are first aggregated into **quarter-hour cells**. An endpoint `(T, W)` is assembled from the 1, 4 or 96 cells inside its interval. The three widths are **computed and published independently** (ADR-008 A12), so a heavy 24 h endpoint never blocks a 15-minute one.

```mermaid
flowchart TB
    subgraph CELLS["Quarter-hour cells (UTC)"]
        direction LR
        Q0["[T−24h, T−23h45m)"] --- DOTS["… 92 cells …"] --- Q93["[T−1h, T−45m)"] --- Q94["[T−45m, T−30m)"] --- Q95["[T−30m, T−15m)"] --- Q96["[T−15m, T)"]
    end
    W15["15m window [T−15m, T)<br/>1 cell"]
    W60["1h window [T−1h, T)<br/>4 cells"]
    W24["24h window [T−24h, T)<br/>96 cells"]
    Q96 --> W15
    Q93 --> W60
    Q94 --> W60
    Q95 --> W60
    Q96 --> W60
    Q0 --> W24
    Q96 --> W24
```

*Fig. 5.1. Half-open 15-minute, 1-hour and 24-hour sliding windows assembled from quarter-hour cells. Source: `docs/project/business_problem.md`; ADR-008 A12.*

## 5.3 Duplicate Handling and Conflict Resolution

Duplicates are resolved deterministically at two layers (ADR-004; ADR-010 §2–3):
1. **Transport and replay duplicates** share the same occurrence identity `row_id`. Anti-joining against committed observations collapses them to zero added rows.
2. **Business duplicates** are distinct source rows with the same canonical key, for example an event republished in a later file. When their complete typed values match (verified on full values, never by hash alone), they collapse into one `VALID` row with an occurrence count.
3. **Payload conflicts** arise when two occurrences of one key carry different values, as confirmed by Bronze re-derivation. The key is marked **`DISPUTED`** and excluded from strict analytics. All occurrences stay indexed and verifiable.

## 5.4 Late Data and Corrections

In plain terms, a watermark tells a stream engine when to stop waiting for an old window. Anything arriving after that is thrown away, which saves memory but silently changes the answer. GDELT's translingual feed routinely lags the main feed, and gap recovery can deliver a valid slot hours late. Dropping such data would also corrupt the 28-day baselines of every later day. **This platform therefore rejects silent watermark drops.** All analytical state lives in durable Iceberg tables, not in Spark's in-memory state store, so keeping old quarter cells costs storage, not executor memory.

A late slot or republished file travels through Kafka as a **correction**:
1. Silver updates the canonical tables and emits **`Q*`**, the set of affected quarter-hour buckets.
2. Gold recomputes the cells of those quarters and marks every overlapping endpoint dirty.
3. Every dependent baseline endpoint at `T + k·24h`, `k = 1…28`, is marked dirty too.
4. New per-endpoint revisions are published.

```mermaid
flowchart LR
    LATE["Late slot / correction<br/>(via Kafka)"]
    SIL["Silver canonical MERGE<br/>emit changed quarters Q*"]
    CELL["Gold quarter overwrite<br/>occ · evidence · cells_*"]
    DIRTY["Dirty endpoints (T, W)<br/>overlapping Q*"]
    BASE["Dependent baseline endpoints<br/>(T + k·24h, W), k = 1…28"]
    REV["New Gold / serving revisions<br/>(old ones superseded atomically)"]
    LATE --> SIL --> CELL --> DIRTY --> BASE --> REV
    DIRTY --> REV
```

*Fig. 5.2. Late-data and correction propagation. Source: ADR-006 §3, §5; `docs/architecture/data_flow.md` §4.3, §7.3.*

Correction propagation is verified **locally**. In the out-of-order and delayed-source scenario, the changed-quarter set `Q*` matched an independent full-snapshot diff in all 18 batches, with 0 mismatches (Table 5.6). It has **not** been exercised on GKE [NM].

## 5.5 Offsets, Checkpoints, Sink Commits, and the Slot Ledger

In plain terms: after a crash, the system must know three things that live in three different places. It must know what Kafka has delivered, what Spark believes it has finished, and what the tables actually contain. No single transaction spans all three, so a crash can always leave them disagreeing. The design ensures that any disagreement is resolved by **repeating work safely**, never by skipping or doubling it.

The three independent state stores are:
1. **Kafka offsets.** Immutable per-partition positions. Kafka does not know whether Iceberg committed anything.
2. **Spark checkpoint.** Spark writes batch *n*'s offset range to `offsets/n` *before* calling `foreachBatch(n)`, and writes `commits/n` only *after* it returns. A crash inside `foreachBatch(n)` therefore re-runs batch *n* with the same offsets and batch ID. This is **at-least-once execution**.
3. **Iceberg commits.** Each table write is an atomic catalog pointer swap. A crash after Silver commits but before `commits/n` is written will cause batch *n* to be replayed.

**How double counting is prevented.** Every write step inside `foreachBatch` first checks its own durable **stage receipt** (stream, batch, step) in the snapshot properties and PostgreSQL:
- committed steps are skipped;
- uncommitted derived steps are recomputed from committed upstream snapshots, never applied as increments;
- duplicate Kafka records collapse on `row_id`, and canonical rows are recomputed idempotently by key;
- a version becomes `CONSUMED` only under the three conditions of §3.6.

```mermaid
sequenceDiagram
    autonumber
    participant K as "Kafka (offsets)"
    participant CK as "Spark checkpoint (offsets/, commits/)"
    participant FB as "foreachBatch(batchId)"
    participant ICE as "Iceberg on GCS (atomic snapshots)"
    participant PG as "PostgreSQL (ledger & receipts)"

    K->>CK: Record batch offset range in offsets/n
    CK->>FB: Invoke foreachBatch(batchId)
    FB->>ICE: Step 1: dedup-append observations & quarantine (check receipt)
    FB->>ICE: Step 2: key-scoped canonical MERGE (check receipt)
    FB->>PG: Step 3: one transaction — ledger CONSUMED, changed quarters Q*
    FB->>CK: Return → write commits/n (a crash before here replays batchId)
    Note over ICE,PG: Gold driver (separate process): freeze plan → recompute quarters & endpoints → swap Gold head
```

*Fig. 5.3. Micro-batch lifecycle across the three state stores. In the deployed build, Gold runs in a separate driver process (§2.1.1) rather than inside `foreachBatch`. Source: `docs/architecture/data_flow.md` §7.1–7.2; `processing/streaming/gold_driver.py`.*

## 5.6 Commit Protocol and Write-Operation State Machine

All canonical Silver and Gold mutations are wrapped in a persistent **write-operation state machine** in PostgreSQL and guarded by a single **canonical write owner** per domain:

```mermaid
stateDiagram-v2
    [*] --> PENDING : Operation created, canonical owner acquired
    PENDING --> RUNNING : First step begins
    RUNNING --> COMPLETE : All steps committed with verified receipts
    RUNNING --> FAILED : Clean error before any uncertain commit
    RUNNING --> UNRESOLVED : Crash or timeout during a catalog commit<br/>(blocks all later canonical work)
    UNRESOLVED --> COMPLETE : Reconciliation proves the commit happened, then resumes
    UNRESOLVED --> FAILED : Reconciliation proves it did not
    FAILED --> [*]
    COMPLETE --> [*]
```

*Fig. 5.4. Write-operation state machine. Source: interim report §4, §5.1, §9.2.*

- **Uncertain commits.** An operation that crashes mid-commit becomes `UNRESOLVED` and **blocks all unrelated canonical work**. Reconciliation then reads the snapshot receipts and classifies each table as committed, not committed, or ambiguous.
- **Stale ownership.** A crashed writer leaves the canonical owner marked running. Ownership may be released **only after positive proof that the old process has stopped**: the driver pod is gone, the Spark application has finished, and no executors are live.

## 5.7 Bootstrap-to-Stream Handoff and Output Cadence

To rule out concurrent writes to Silver, the bootstrap and the live stream run **strictly in sequence** across a fixed quarter-hour watermark **`W`** (ADR-008 A17):

```mermaid
sequenceDiagram
    autonumber
    participant ING as "Ingestion"
    participant BR as "GCS Bronze"
    participant BS as "Historical bootstrap (Spark batch)"
    participant PG as "PostgreSQL slot ledger"
    participant K as "Kafka"
    participant SS as "Structured Streaming + Gold driver"

    Note over BS,PG: Fix watermark W; streaming is stopped
    par Bootstrap over [start, W)
        BS->>BR: Read frozen Bronze inventory (< W)
        BS->>PG: Commit Silver & Gold (natural cadence)<br/>mark slots < W HISTORICAL_COMMITTED
    and Ingestion continues for slots ≥ W
        ING->>BR: Acquire slots ≥ W into Bronze only
    end
    BS->>PG: Release canonical owner after validation
    PG->>PG: Create handoff record: W + per-partition Kafka end offsets
    ING->>K: Publish slots ≥ W in slot order + markers
    SS->>K: Start from the handoff offsets (never earliest); full cadence from W
```

*Fig. 5.5. Serialized bootstrap-to-stream handoff. Source: ADR-008 A17; ADR-012; `docs/architecture/data_flow.md` §6.*

During the bootstrap, Gold writes `windows`, `baselines` and `bursts` at **natural cadence**, and all five quarter-hour tables for all 96 quarters per day (ADR-012). After the handoff the live path writes at **full cadence** (`full_cadence_from = W`), and any off-cadence baseline is assembled from the persisted quarter cells.

## 5.8 Verification Architecture

Re-ingesting every micro-batch from Bronze inline would destroy freshness. ADR-008 A3/A18 therefore moves the full single-pass **reference oracle** off the freshness path, into a periodic reconciliation job. Seven verification capabilities keep end-to-end coverage:

| Capability | Purpose | Status |
|---|---|---|
| **V1** Bounded batch Gold reference | Recompute Gold over a pinned Silver snapshot and compare with incremental Gold | Periodic, off the freshness path |
| **V2** Canonical self-consistency | Re-derive full rows from Bronze and compare with canonical tables on all columns | Amended by ADR-010 (Bronze re-derivation) |
| **V3** Audit-time source-row accounting | Recount T from Bronze; re-parse every reject | Unchanged |
| **V4** Hand-computed fixtures | Scalar fixtures catching shared-code bugs | Unchanged (Table 6.2) |
| **V5** Archive/transport Silver parity | Archive and Kafka paths give identical Silver | Local gate |
| **V6** Full comparison reporting | Report all differences before failing | Unchanged |
| **V7** Serving publication checks | Served revisions equal accepted Gold | Awaits serving implementation |

*Table 5.3. Verification capabilities V1–V7. Source: ADR-004 D3; ADR-008 A3, A18; ADR-010 §6.*

## 5.9 Correctness Evidence and Remaining Gaps

### 5.9.1 Local Qualification (2026-12-12 and 2026-12-14)

| Suite (2026-12-12) | Scope | Result [M] (local) | Level |
|---|---|---|---|
| Incremental Kafka path | Synthetic fixtures, Kafka + streaming | **28/28 PASS**: out-of-order slots and late markers; duplicate delivery added 0 rows; 4 hard kills converged | Tested |
| Unit and database triggers | Pure + disposable PostgreSQL | **23/23 PASS** | Tested |
| Historical bootstrap, synthetic | 104 slots, 624 sources | **16/16 PASS**: 4 kill points resumed without duplication; oracle at all 104 ends 0/0; rerun gave identical logical digests | Locally qualified |
| Historical bootstrap, real data | 8 real slots, 48 files | 55,817 accepted + 3 quarantined; oracle at one end: 118,051 window rows, **0/0** | Locally qualified (1 endpoint) |
| `UNRESOLVED` reconciliation | Real object-store kill, lost receipt | **25/25 PASS**; Silver equals a clean build | Locally qualified (not on GCS) |
| Default unit test suite | Pinned JDK | **629 run, OK** (98 skipped) | Tested |

*Table 5.4. Correctness evidence dated 2026-12-12. Source: interim report §5.2.*

### 5.9.2 Cloud Bootstrap Correctness (2026-12-13)

The **2-day oracle-verified cloud bootstrap** ran end to end on GKE over the two-day window. It covered 1,152 versions and produced 1,855,263 accepted Silver rows, with accounting passing for all 1,152 versions and 0 duplicate canonical keys. It then passed oracle reconciliation at the watermark endpoint, which is the only endpoint carrying all three widths:

| Oracle Check (endpoint 2026-12-12 00:00, 15m/1h/24h) | Rows Each Side [M] (GKE) | Only in Bootstrap | Only in Oracle |
|---|---:|---:|---:|
| `windows` | 779,541 | 0 | 0 |
| `baselines` | 408,259 | 0 | 0 |
| `bursts` | 408,259 | 0 | 0 |
| Drill-down distinct keys | 599,458 | 0 | 0 |
| Drill-down (key, source) pairs | 3,739,489 | 0 | 0 |
| Drill-down (key, document) pairs | 9,576,083 | 0 | 0 |

*Table 5.5. Oracle reconciliation of the 2-day cloud bootstrap (GKE, 2026-12-13). One more endpoint (2026-12-10 01:30, 15m: 14,872 windows, 9,915 baselines/bursts) also showed 0/0 before the 32-endpoint sweep was stopped for runtime (1,983 s per endpoint). Run ID: Table C.2. Source: `docs/verification/m6_bootstrap_qualification.md` §14.*

The **9-day cloud bootstrap** (2026-12-03 → 2026-12-12; 864 slots, 5,184 versions, 11,068,041,725 B) completed in 9,704 s, using the same image as the 2-day run. It passed every integrity check:
- Silver accounting for 5,184 / 5,184 versions (7,640,918 rows = 7,639,644 accepted + 1,274 rejects);
- 0 duplicate canonical keys;
- all 8 Gold receipts verified [M].

**Its oracle was not run**, so analytical parity at 9 days is **not verified** [NM].

### 5.9.3 Incremental-Path Equivalence (local, 2026-12-14)

| Check | Scope | Result [M] (local) |
|---|---|---|
| Incremental Silver vs. full rebuild | 10-slot synthetic fixture, Kafka + streaming | observations 443/443, events 114/114, mentions 230/230, gkg 96/96, quarantine 1/1: **0/0** on either side |
| Incremental Gold vs. reference recompute | Same fixture, two quality policies | windows / baselines / bursts 833 / 90 / 90: **0 mismatches** |
| Changed quarters `Q*` vs. independent diff | 18 batches | **0 mismatches** |
| Full incremental suite (scenarios A–F) | Including out-of-order and delayed sources | **42/42**, repeated **42/42** on the handoff code |
| Bootstrap-to-stream handoff harness | Bootstrap to `W` + stream after `W` vs. one reference bootstrap | **27/27**: Silver and all 8 Gold tables 0 rows only on either side (with `generation_id` excluded); stream never reads pre-`W` offsets; publishing before the handoff record is refused |

*Table 5.6. Incremental-versus-rebuild equivalence and handoff parity (local, 2026-12-14). Source: `docs/verification/m3_local_incremental_qualification.md`; `docs/verification/m6_local_handoff_qualification.md`.*

### 5.9.4 Incremental-Path Correctness on GKE (2026-12-14)

The incremental path first ran on GKE on 2026-12-14. Each run bootstrapped 4 real slots (2026-12-11 12:00–13:00) with handoff watermark `W = 13:00`. It then replayed **8 real slots** (13:00–15:00: 48 source versions, 94,775 parsed records, 148.6 MB compressed) through Kafka. Four runs completed with the same code, input and procedure, each in fresh namespaces.

| Check | 2-Worker Max-Rate Baseline | 1-Worker Scale-Out Run | Worker-Pod Termination Test | Paced-Rate Throughput Run | Assessment |
|---|---|---|---|---|---|
| Stream starting offsets = handoff record offsets (9 partitions) | equal | equal | equal | equal | Pass |
| Final Kafka lag | 0 | 0 | 0 | 0 | Pass |
| Slot ledger | 48 CONSUMED + 24 HISTORICAL_COMMITTED | same | same | same | Pass |
| Stream micro-batches (rows) | 3: 0 / 79,534 / 15,237 | 2: 1,817 / 92,954 | 3: 0 / 82,534 / 12,237 | 4: 0 / 22,906 / 47,112 / 24,753 | Different decompositions |
| **Accepted Silver rows** | **94,771** | **94,771** | **94,771** | **94,771** | Identical; 0 quarantined |
| Spark input rows, summed over batches | 284,313 | 284,313 | **295,873** | 284,313 | Fault-free runs read exactly 3 × 94,771 [D]; the fault run read 11,560 more (§5.14) |
| Final Gold state (clock 15:00, 0 pending): row counts | occ 1,634,469 · evidence 1,509,450 · cells_distinct 209,360 · cells_event_coords 26,193 · cells_event_counts 4,038 · windows 1,690,070 · baselines 1,043,250 · bursts 1,043,250 | identical | identical | identical | Pass (all 8 tables) |
| Gold content hashes | — | windows / baselines / bursts differ | differ | differ | Expected: the hash covers every column, including each run's own `generation_id` |
| Bootstrap (same 4 slots) | 44,052 accepted + 28 `INVALID_UTF8` | same | same | same | Identical |

*Table 5.7. Streaming correctness of the incremental path on GKE (2026-12-14, n = 1 per configuration) [M]. Run IDs: 2-worker max-rate baseline = `h-run2`; 1-worker = `h3`; termination test = `h4-fault`; paced = `h6-paced` (Table C.2). Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `70-gold-manifest-1500.json` in each run folder.*

**The publish/accept gap is explained, and no record was lost.** The feeder reports the markers' expected-record count, which includes every parsed row: 94,775. Exactly four GKG rows were rejected by the parser as `INVALID_UTF8`:
- slot 2026-12-11 13:30, row 2699;
- slot 2026-12-11 14:15, rows 2881, 2919 and 3049 (marker: total 3,403, accepted 3,400, rejected 3).

The rejections are recorded in the ledger's publication markers and were never written to Kafka. Per dataset:
- events: 18,316 published = 18,316 accepted;
- mentions: 39,712 = 39,712;
- GKG: 36,747 parsed → 36,743 accepted.

The Kafka offset deltas confirm this independently: the topics carried exactly 18,316 + 36,743 + 39,712 = 94,771 messages after the handoff [D]. This is the ADR-004 rule at work, and it is the same rejection class as the bootstrap's 28 `INVALID_UTF8` rows.

**What cross-run equality shows.** The four runs reached the same final Gold state by four different routes: 2–4 stream batches and 1–3 Gold publications, on 1 or 2 workers, at two input rates, with and without a worker failure. Identical Silver totals and identical row counts in all eight Gold tables are evidence that the result is **independent of batch boundaries, topology, input rate and the injected fault** [M]. The Gold manifests also show equal content hashes for the five quarter-level tables, whose hash has no `generation_id` column. The three endpoint tables' hashes differ, by construction.

**The limits of this evidence.** Each run covers 8 slots and one handoff; each configuration ran once; and **no oracle was run on the GKE stream output**. Equality is between incremental runs, not against an independent reference. A digest that excludes `generation_id` was not computed for the endpoint tables [NM].

### 5.9.5 Thin-Silver Layout Qualification

| Gate (ADR-010 / ADR-011) | Status | Evidence |
|---|---|---|
| Local bootstrap on the thin layout (8 real slots) | **PASS** [M] (local, n = 1): 208.0 s vs. 231.1 s; all 6 Gold digests and all 5 Silver row counts identical to the old code | `docs/verification/silver_thin_index.md` §5b |
| Local unit and Spark suites | **PASS** [M] (local): 669 default tests OK; 16/16 thin-index; 3/3 bulk-local; 7/7 local-Bronze | `silver_thin_index.md` §9 |
| Local Kafka harness on the thin layout | `NOT_RUN` | `silver_thin_index.md` §8 |
| Reference oracle and cloud qualification on the thin layout | `NOT_RUN` | `silver_thin_index.md` §8–9 |

*Table 5.8. Qualification status of the thin Silver layout. Source: `docs/verification/silver_thin_index.md` (2026-12-13).*

## Part B — Fault Tolerance and Recovery Analysis

## 5.10 Failure Model and Fault-Injection Points

A distributed stream pipeline can fail at the compute, coordination and storage boundaries. The experiment plan defines six injection points:

```mermaid
sequenceDiagram
    participant PUB as "Kafka publisher"
    participant K as "Kafka broker"
    participant DRV as "Spark driver (checkpoint)"
    participant EX as "Spark executors (2 anti-affine nodes)"
    participant PG as "PostgreSQL (catalog & ledger)"
    participant GCS as "Iceberg on GCS"
    participant CH as "ClickHouse serving"

    Note over PUB: F1: publisher crash mid-file (no marker until flush)
    PUB->>K: Produce rows
    Note over K,PG: F5: broker / PostgreSQL interruption (batch fails closed)
    K->>DRV: Read offset range
    DRV->>EX: Dispatch micro-batch tasks
    Note over EX: F2: executor kill / worker loss (Spark retries tasks)
    Note over DRV: F3: driver kill mid-batch (checkpoint replays batch; receipts skip committed steps)
    EX->>GCS: Write Parquet files
    DRV->>PG: Atomic commit + receipt
    Note over DRV,PG: F4: crash during commit (operation → UNRESOLVED)
    DRV->>CH: Insert revision + release row
    Note over CH: F6: partial serving insert (unreleased revision invisible)
```

*Fig. 5.6. Fault model and injection points F1–F6. Source: `docs/planning/experiment_plan.md`; `docs/architecture/data_flow.md` §7.3.*

## 5.11 Recovery Mechanisms by Design

After a failed writer or an `UNRESOLVED` operation, recovery follows a strict five-step, fail-closed procedure:

```mermaid
flowchart LR
    DET["1. Detect failure<br/>Job failed / pod evicted /<br/>UNRESOLVED operation"]
    STOP["2. Prove termination<br/>old driver gone · app finished<br/>0 live executors"]
    REL["3. Release canonical owner<br/>guarded release command"]
    REC["4. Reconcile UNRESOLVED<br/>read snapshot receipts"]
    RES["5. Resume<br/>committed steps skip;<br/>uncommitted recompute"]
    DET --> STOP --> REL --> REC --> RES
```

*Fig. 5.7. Fail-closed recovery procedure. Source: interim report §10; `docs/architecture/data_flow.md` §7.2–7.3.*

## 5.12 Existing Recovery Evidence

| Failure Case (2026-12-12) | Environment | Observed Recovery [M] | Level |
|---|---|---|---|
| Incremental path: hard kills at 4 points + ingest crashes | Local | All converged after restart; duplicate Kafka messages added 0 rows | Tested end to end |
| Bootstrap: kills at 4 points | Local | All resumed from durable stages without duplicate commits | Locally qualified |
| Object-store kill during a Silver commit | Local (S3) | Became `UNRESOLVED`; guard blocked other work; classified not-committed; resumed to `COMPLETE`; Silver equaled a clean build (25/25) | Locally qualified |
| Interrupted commit and checkpoint recovery | GKE (GCS) | Commit resumed exactly once; streaming batches stayed contiguous, each committed once | Cloud qualified (storage layer) |
| First 2-day bootstrap attempt: 6 worker evictions | GKE | Spark retried lost tasks; 0 Silver commits; no partial state | Observed incident (not an experiment) |

*Table 5.9. Recovery evidence dated 2026-12-12. Source: interim report §9.2.*

### 5.12.1 Driver Crash-Recovery Incident on GKE (2026-12-14)

The first live run on GKE produced a real, unplanned crash of the Gold driver. It is reported as an **observed incident**, not a controlled experiment, and its cause was a deployment defect rather than an injected kill. Two concurrent Spark drivers, the stream and the Gold driver, both carried the label selected by one shared `spark-driver` Service. Executors of one application could therefore reach the other application's driver.

| Time (UTC) | Event [M] |
|---|---|
| 02:52:51 | Stream Job and Gold driver Job start; both pods carry the shared Service's label |
| 02:53:46 | Replay feeder starts (8 slots) |
| 02:57:56 | Stream batch 1 committed (19,746 rows) |
| 02:58:43–02:58:48 | Executor tasks fail with `INTERNAL_ERROR_BROADCAST`, because broadcast blocks were fetched from the wrong driver; the Gold driver Job reaches its retry limit |
| — | Fix: only the stream keeps the Service label; every other driver advertises its own pod IP |
| 03:01:16 | Restarted Gold driver pod starts |
| 03:06:16 | First tick: published, **`resumed: true`**, clock 13:15, 1 pending, tick 270.2 s |
| 03:19:00 | Driver stopped gracefully |

*Table 5.10. Gold driver crash and recovery on GKE. Run ID `run1` (Table C.2). Source: `.local-data/m6-cloud-h/run/run1/`.*

`resumed: true` has a precise meaning in the code. A plan in state `PLANNED` existed, and the Gold head still pointed at the publication that plan was based on. The crashed process had frozen its plan but had **not** swapped the Gold head. The restarted driver re-executed **the same frozen plan**, with the same pinned snapshots, clock and presence object, and published it. No partial Gold publication was ever visible. From failure to restarted pod took 148 s, including manual diagnosis and the fix; from restarted pod to first publication took 300 s [D]. Locally, the same resume path is qualified with kills injected both before and after the head swap (handoff harness, 27/27; Table 5.6).

**What this incident does *not* show.** The stream did not recover inside this run. Its batch-2 Silver operation stayed running with receipts for two of its tables. The system kept that state **fail-closed**: the next bootstrap was refused until an operator acted (§5.12.2). The operator **retired** the operation by a manual control-database update. That is not the qualified reconciliation path, which is qualified only for a different operation type. Retirement was safe here because the operation belonged to an abandoned namespace that no later run reads. It is not a general recovery procedure.

### 5.12.2 Owner and Operation Guards Under Operator Recovery

The bootstrap of the 2-worker max-rate baseline exercised the canonical-writer guards on GKE. Three attempts were refused before any Silver commit, each with the error the design prescribes (Fig. 5.7, steps 2–4):
- The stale canonical owner left by the incident was refused twice, as "not confirmed stopped", and released twice by the guarded procedure.
- The incident's unfinished operation was refused once, as "reconcile it first", and then retired.

The fourth attempt **resumed from its durable `PREPARED` stage**, so the prepare stage was not repeated. It completed in 392.9 s between the attempt's start and finish records [M]. The bootstrap wall time in the cross-run comparison is 414.7 s [M] (Table 7.5); the two figures measure different intervals, and that difference was not analyzed. Its receipts and row counts are identical to those of the four other bootstraps of the same 4 slots. Each refused attempt spent 58.6–61.3 s in Silver processing before the guard refused the commit: **the guards fire at commit time, not at process start**. This cost is measured [M], and it is the price of the current placement of the check.

## 5.13 Observed Cloud Incidents and Fail-Closed Behavior

Several real resource failures occurred while the cloud bootstrap was being hardened. **They are reported as observed incidents, not controlled experiments.** Their value is showing **fail-closed behavior**: no partial Silver or Gold state was ever committed or exposed.

| Run | Date | Incident [M] (GKE) | Fail-Closed State and Recovery |
|---|---|---|---|
| First 2-day attempt | 2026-12-12 | 6 worker evictions: scratch exceeded `8 Gi` after an image update reverted the limit from `20 Gi` | Operation stayed `PENDING`, with 0 receipts and 0 snapshots in all 5 Silver tables; scratch limit restored; owner released by the guarded procedure |
| Second 2-day attempt | 2026-12-12 | One worker evicted at the `20 Gi` limit (sampled peak 20,531,502,095 B) | Operation stayed `PENDING`, with 0 receipts; all Silver tables unchanged |
| Silver heap-OOM attempt | 2026-12-13 | Executor `OutOfMemoryError` in Silver verification: 16 oversized reader partitions unrolled 0.4–1.7 GB each onto a 3 GiB heap; scratch only 2.9 GiB | Fail-closed stop. Fixed with 16 MiB reader groups and disk-only caching: 0 unrolls, heap peak lowered by 570–600 MiB, identical Silver digests |
| Full-cadence attempt | 2026-12-13 | Silver complete (1,172 s) and Gold accepted (4,600 s, 123.8 M window rows), then two executor heap OOMs in oracle validation | 0 evictions. Resolved by natural cadence (ADR-012), 16 MiB Parquet row groups, disk-only oracle checkpoints |
| 2-day oracle-verified bootstrap | 2026-12-13 | **Clean completion** in 6,305 s: 0 OOMs, 0 evictions; scratch peak 5.5 GiB of `20 Gi` | All integrity checks and the watermark oracle passed (Table 5.5) |
| Driver crash-recovery incident | 2026-12-14 | Shared driver Service: executors failed with `INTERNAL_ERROR_BROADCAST`; the Gold driver Job failed; the stream stalled after batch 1 | Gold driver resumed its frozen plan (§5.12.1). Stream operation stayed running with partial receipts and blocked later work until the operator retired it |
| 2-worker max-rate baseline, bootstrap | 2026-12-14 | Bootstrap attempts 1–3 refused by the guards | Two guarded owner releases and one manual retirement; attempt 4 resumed from `PREPARED` and completed |

*Table 5.11. Cloud incident and fail-closed recovery log (2026-12-12 to 2026-12-14). Run IDs in Table C.2. Source: interim report §10; `docs/verification/m6_bootstrap_qualification.md` §12–14; `.local-data/m6-cloud-h/run/run1/`, `run/run2/`.*

## 5.14 Coursework Failure-and-Recovery Experiment: Worker-Pod Termination

`problem.md` §6.4 requires terminating a running stream worker or consumer under active load and quantifying five recovery dimensions. The **worker-pod termination test** reused the 2-worker max-rate configuration in fresh namespaces. Its fault script waited until stream batch 0 had committed, so that batch 1 was in flight while the feeder was still publishing. It then deleted the Kubernetes pod of Spark worker 1, which hosted one executor of each Spark application.

| Time (UTC) | Since Kill | Event [M] | Source |
|---|---:|---|---|
| 04:44:52 | −1 min 38 s | Feeder publishes the first slot | feeder log |
| 04:46:22.5 | −7 s | Stream batch 0 committed (0 rows) | stream batch table |
| **04:46:29.567** | **0** | **Worker pod deleted** (2 workers alive, 4 cores granted before) | fault log |
| 04:46:31 | +1.4 s | Both applications report the lost executor (exit 143) while 2 stream tasks were running | stream and driver logs |
| 04:46:33 / 04:46:34 | +3.4 s / +4.4 s | Replacement pod created / container started | pod metadata |
| 04:46:45.841 | +16.3 s | Replacement pod Ready | fault log |
| 04:46:48.474 | **+18.9 s** | New worker registered and alive in the Spark master; old worker marked dead | master status |
| 04:46:53.939 | +24.4 s | Master reports 4 cores granted across both applications | master status |
| 04:51:42.9 | +5 min 13 s | First output after recovery: batch 1 committed (82,534 rows; 318 s vs. 276 s in the baseline) | stream batch table |
| 04:55:01.9 | +8 min 32 s | Batch 2 committed (12,237 rows); Silver complete | stream batch table |
| 04:59:00.9 | +12 min 31 s | First Gold publication after recovery: clock 14:30 (1 pending; tick 437.8 s) | driver ticks |
| **05:02:26.5** | **+15 min 57 s** | **Convergence:** Gold clock 15:00, 0 pending (tick 205.7 s) | driver ticks |

*Table 5.12. Recovery timeline of the worker-pod termination test (GKE, 2026-12-14). No Job failed, no other pod restarted, and no manual action was taken. Run ID `h4-fault` (Table C.2). Source: `.local-data/m6-cloud-h/run/h4/65-fault.log`; `run/99-all-runs-summary.md`.*

| Injected Failure (`problem.md` §6.4) | Lost Records | Duplicate Records | Checkpoint Restoration | Offset Behavior | Recovery Time |
|---|---|---|---|---|---|
| **Delete a Spark worker pod while stream batch 1 is in flight** | **0**: 94,771 accepted Silver rows and 48/48 consumed, as in the baseline; all 8 Gold tables have the baseline's row counts [M] | **0 in the output** [M]. The **input** was read more than once: 295,873 vs. 284,313 Spark input rows (+11,560) [M], consistent with Spark re-running the lost tasks [H] | **Not needed**: the stream driver survived, so the query never restarted from its checkpoint. Batch IDs stayed contiguous (0, 1, 2) and batch 1 committed **once** [M] | Final lag 0 on all 9 partitions; no batch skipped or committed twice [M] | Worker re-registered at **+18.9 s** [M]. Batch 1 was 42 s slower than the baseline; last slot → final Gold took 16 min 03 s vs. 15 min 12 s (**+51 s**) [D] |
| Gold driver process failure (incident, **not injected**; §5.12.1) | 0 visible: frozen plan re-executed [D] | None: one publication for clock 13:15 [M] | Not applicable (state is the Gold head and the plan row) | Not applicable (does not read Kafka) | 148 s failure → restart (manual fix included); 300 s restart → publication [D] |
| Kill the Structured Streaming driver pod | `NOT_RUN` on GKE; local: 4 hard-kill points converged (Table 5.9) | `NOT_RUN` on GKE | `NOT_RUN` on GKE | `NOT_RUN` on GKE; local: a restart with different starting offsets is refused | `NOT_RUN` on GKE |
| Interrupt the Kafka publisher mid-version | `NOT_RUN` on GKE | `NOT_RUN` on GKE | — | — | `NOT_RUN` on GKE |

*Table 5.13. `problem.md` §6.4 failure-and-recovery results on GKE (2026-12-14). The stream-driver and publisher kills were `NOT_RUN`: the approved 2026-12-14 campaign injected only a worker-pod kill (Table C.2). They are the first items of future work (§8.6). Source: Table 5.12; Table 5.7; `docs/verification/m6_local_handoff_qualification.md`.*

**Analysis.** The worker kill was absorbed **inside Spark**, below the application's own recovery protocol. Kubernetes replaced the pod in 16.3 s, and the worker re-registered in 18.9 s. Spark then rescheduled the lost tasks of batch 1. The extra 11,560 input rows are the observable trace of that re-execution: Kafka data was read again, but `foreachBatch` committed batch 1 only once, so no duplicate reached Silver or Gold.

The data-level cost was small: +42 s for batch 1 and +51 s end to end. That figure is **confounded**, because this run's feeder spread its 8 slots over 91 s instead of 84 s, and batch 1 received 3,000 more rows than in the baseline. Part of the delay is therefore workload, not fault [H].

The test did **not** exercise the application-level protocol (`UNRESOLVED` operations, owner release, checkpoint restart), because neither driver died. On GKE that path is covered only by the incident in §5.12.1; otherwise it is covered locally (Table 5.9). The test ran once, so the variance of recovery time is unknown. Target hypothesis H5, correct catch-up within 300 s of a worker termination (Table 7.3), is **consistent with** this run, but it is not formally tested, because the run used maximum-rate load rather than $r_{\text{ref}}$.

**Observed processing semantics.** Execution was **at-least-once**: Spark re-ran the lost tasks and re-read 11,560 Kafka input rows [M]. The resulting state was nevertheless **effectively-once from Kafka to Gold**: 0 lost records, 0 duplicate outputs, and Gold row counts equal to the baseline. Five mechanisms make re-execution harmless:
- **Deterministic Silver `row_id`s:** a re-read row collapses onto the same identity.
- **Atomic Iceberg snapshot commits:** a table never holds a partial batch.
- **The PostgreSQL slot ledger:** each version becomes `CONSUMED` once, and only after its proof.
- **Stage receipts:** a committed step is skipped on retry.
- **The frozen Gold plan:** a resumed tick recomputes the same publication, as the §5.12.1 crash showed.

The statement is bounded by the evidence:
- it was observed for one worker kill and one Gold-driver crash (n = 1 each);
- it is not established for a stream-driver or publisher kill;
- it does not extend through serving, because Gold → serving is `NOT_READY` (Table 5.14).

## 5.15 Processing-Semantics Statement

In line with `problem.md` §6.4, **this report does not claim end-to-end exactly-once processing because Spark checkpointing is enabled.**

- **Execution is at-least-once.** Across publisher restarts, uncertain acknowledgments and driver crashes, records and whole micro-batches can be delivered and executed more than once. The worker-kill test observed exactly this: Kafka input was re-read (+11,560 rows).
- **The target outcome is effectively-once observable results.** Deterministic identities, stage receipts, recomputation from committed snapshots, `UNRESOLVED` blocking and release-gated serving are designed so that every released endpoint equals the result of processing each source record once.
- **Evidence boundary.** Locally, the property is supported by the incremental suite (28/28, 42/42), the bootstrap suite (16/16) and reconciliation (25/25) [M]. On GKE it is shown for Iceberg storage operations, the 2-day bootstrap, the Gold driver's plan resume, and four incremental runs with identical results, one under a worker kill [M]. A **stream-driver kill** and a **publisher interruption** have not been run on GKE, so the claim is not established for those failure modes.

| Pipeline Boundary | Designed Guarantee | Observed on GKE (2026-12-14) |
|---|---|---|
| Source → Kafka | At-least-once across restarts; idempotent within a session; marker after flush | No publisher failure injected. 48/48 versions published and later consumed; 4 parser rejects kept in markers, so Kafka carried exactly the 94,771 accepted rows |
| Kafka → Silver | At-least-once execution; effectively-once Silver via `row_id`, receipts and the consumed proof | Lag 0 and identical totals in all runs. Worker kill: input re-read, output identical, batch committed once. Driver incident: operation left running with partial receipts, later writes blocked (fail-closed) |
| Silver → Gold | Effectively-once per endpoint via recomputation and logical-digest receipts | Gold driver crash: frozen plan resumed, one publication, no partial head. Identical final Gold row counts across 4 runs with 1–3 publications each |
| Gold → serving | Atomic per-endpoint release gating | `NOT_READY`: serving of driver publications is not implemented |

*Table 5.14. Designed versus observed processing semantics per boundary. Source: `problem.md` §6.4; ADR-008; Tables 5.7, 5.13.*

**Bridge to Chapter 6.** Chapter 5 established that the numbers survive replay, reordering and failure. Chapter 6 defines what those numbers mean: the seven metrics, the exact distinct-counting algorithm, and the burst score that answers the central question.

---

# Chapter 6. Windowed Analytics and Burst Detection

*Rubric mapping: Analytics (10%).*

## 6.1 Mandatory Analytical Metric Catalogue

All seven mandatory metrics (A01–A07; `problem.md` §5; `docs/project/business_problem.md`) are evaluated over a declared canonical Silver population, a half-open interval `[T − W, T)`, and a pinned policy version. Records are filtered to the interval **before** distinct identities are taken. Disputed and invalid rows are excluded, with explicit exclusion counts. Missing optional dimensions go to an `unknown` bucket rather than being dropped. Partial windows disclose their coverage and never pass as complete zeros.

| Metric | Definition, Grain & Formula | Denominator & Edge Cases |
|---|---|---|
| **A01** Event activity by country and time | $n_c = \lvert\{\text{event\_id with ActionGeo\_CountryCode} = c\}\rvert$ by `DATEADDED`; total $E = \sum_c n_c + n_{\text{unknown}}$ | Counts sum exactly to $E$; `unknown` kept explicitly |
| **A02** Event-category distribution | $\text{share}_k = n_k / E$ by root, base or full CAMEO code | Hierarchy levels never mixed; at $E = 0$ shares are `unavailable` |
| **A03** Emerging themes and entities | For label $d$: $x_d = \lvert\{\text{doc} : d \in \text{labels(doc)}\}\rvert$, share $p_d = x_d / N$ | $N$ = eligible documents, **including** those with no labels; $\sum_d x_d$ may exceed $N$ |
| **A04** Media-attention trends | Per event $m_e$ = distinct (event, document) pairs; $M = \sum_e m_e$; $A$ = distinct documents | One article mentioning two events adds 2 to $M$ and 1 to $A$ |
| **A05** Geographic concentration | Known-country total $K$; share $s_c = n_c / K$; $\text{HHI} = \sum_c s_c^2$; coverage $K/E$ | At $K = 0$ shares and HHI are `unavailable` |
| **A06** Rolling views | A01–A05 and A07 for $W \in \{15\text{ min}, 1\text{ h}, 24\text{ h}\}$ at every aligned 15-min end $T$ | Tumbling buckets do not satisfy A06 |
| **A07** Relative-attention burst ranking | 28-day baseline and burst score (§6.3) on A03's $(x_d, N)$ | Answers *"Which topics increased most strongly?"* with eligible **theme** scores |

*Table 6.1. Mandatory metrics A01–A07. Source: `docs/project/business_problem.md`; `problem.md` §5.*

An oracle that shares transformation code with the pipeline cannot catch a shared-code bug. A **hand-computed fixture** at `T = 01:00` therefore guards against such bugs (ADR-004 D3 V4):
- *Events:* ID 1 at 00:00 (US, root 01); ID 2 at 00:15 (US, root 14); ID 3 at 00:45 (unknown, root 14). An event at exactly 01:00 is excluded by the half-open bound.
- *Mentions:* (1, A) at 00:00 and 00:15; (2, A) at 00:15; (2, B) at 00:45.
- *GKG:* doc A at 00:00 and 00:15 (theme X, person P); doc B at 00:45 (themes X, Y; person P; org O); doc C at 00:45 (no labels).

| Metric Group | Expected 15m `[00:45, 01:00)` | Expected 1h `[00:00, 01:00)` | Expected 24h |
|---|---|---|---|
| A01 / A02 | $E = 1$ (unknown 1); root 14 = 1.0 | $E = 3$ (US 2, unknown 1); roots 01 = 1/3, 14 = 2/3 | Same as 1h |
| A05 | $K = 0$; shares and HHI `unavailable`; coverage 0 | $K = 2$; coverage 2/3; HHI = 1.0 | Same as 1h |
| A04 | $M = 1$, $A = 1$ | $M = 3$, $A = 2$ (repeat (1, A) collapsed) | Same as 1h |
| A03 | $N = 2$ (B, C); X = 1, Y = 1, P = 1, O = 1 | $N = 3$; X = 2, Y = 1, P = 2, O = 1 (doc A counted once) | Same as 1h |

*Table 6.2. Hand-computed acceptance fixture (symbolic, not sampled news). Source: `docs/project/business_problem.md`.*

## 6.2 Exact Distinct Counting via Quarter-Hour Cells and the Gap Algorithm

In plain terms, "how many different documents mentioned theme X in the last hour?" cannot be answered by adding up four 15-minute answers. A document that appears in two of those quarters would be counted twice. In Table 6.2, doc A appears in both `[00:00, 00:15)` and `[00:15, 00:30)`: summing per-quarter counts would give X = 3 instead of the correct 2. **Distinct counts are non-additive across time.** Sketches such as HyperLogLog would avoid storing membership, but they add estimation error that changes published rankings and breaks exact oracle parity. They were rejected (ADR-006 §4D; ADR-009).

The Gold core instead computes **exact** distinct counts with the **gap algorithm** over quarter-hour cells (ADR-008 A9):
1. For each quarter *q*, canonical rows populate five quarter tables: additive event counts and coordinates, document evidence, and distinct-item occurrences (`occ`).
2. For every item *u* occurring in quarter *q*, the algorithm records the previous quarter in which *u* appeared, `prev_q(u)`. The occurrence is the **first occurrence of *u* inside `[T − W, T)`** if and only if `prev_q(u) < T − W` (or there is no previous quarter).
3. Counting, per quarter, only the occurrences whose gap satisfies that condition gives the **exact** distinct count for any window in one pass over the cells. No per-window `COUNT(DISTINCT)` over raw rows is needed.

```mermaid
flowchart LR
    SIL["Canonical Silver<br/>(VALID rows only)"]
    OCC["Quarter-hour tables (96/day)<br/>occ · evidence · event counts · coords"]
    GAP["Gap algorithm (cells_distinct)<br/>count u in q ∈ [T−W, T)<br/>iff prev_q(u) < T−W"]
    ASM["Endpoint assembler<br/>15m · 1h · 24h<br/>(window-scoped quality applied)"]
    BASE["28-day baseline<br/>T − k·24h, k = 1…28<br/>support ≥ 7, N > 0"]
    BRST["Burst score & ranking<br/>sparse outputs"]
    SIL --> OCC --> GAP --> ASM --> BASE --> BRST
    OCC --> ASM
```

*Fig. 6.1. Gold pipeline from canonical Silver to sparse burst rankings. Source: `docs/architecture/window_computation.md`; interim report §6.*

## 6.3 Historical Baseline and Burst-Score Ranking

For a label $d$ in a complete, quality-passing window ending at $T$, let $x$ be its distinct-document count, $N > 0$ the eligible document total, and $p = x / N$ its share. The baseline gathers every valid same-width window ending at $T - k \cdot 24\text{h}$, $k \in \{1, \dots, 28\}$. Incomplete windows and windows with $N = 0$ are excluded. A valid prior window in which $d$ did not appear counts as $p_k = 0$; missing source files are never treated as zero observations. With sample mean $\mu$ and standard deviation $s$ of the $n$ eligible $p_k$:

$$\text{Expected} = N \mu, \qquad \text{Excess} = x - N \mu, \qquad \text{Lift} = \frac{p + \varepsilon}{\mu + \varepsilon} - 1, \qquad \text{Burst score} = \frac{p - \mu}{\max(s, \sigma_{\text{floor}})}$$

Eligible themes are ranked by **descending burst score**, then descending excess, then a stable identifier. That ranking directly answers *"Which topics increased most strongly in the latest window relative to historical behavior?"* Topics with fewer than 7 supporting windows are labeled `INSUFFICIENT_HISTORY`, which forms a new-topic list. Degraded windows are labeled `INCOMPLETE_OR_DEGRADED`, never "zero surprise".

| Parameter | Value | Role |
|---|---:|---|
| Lookback $k$ | 1…28 days | Same time of day; no overlap; no future leakage |
| Minimum support $n$ | ≥ 7 | Eligible prior windows with $N > 0$ |
| Smoothing $\varepsilon$ | 1e-4 | Stabilizes lift when $\mu = 0$ |
| Standard-deviation floor $\sigma_{\text{floor}}$ | 1e-4 | Prevents extreme scores at near-zero variance |
| Minimum current count $x$ | ≥ 10 | Filters low-count noise |
| Minimum excess | ≥ 5 | Requires substantive volume above expectation |

*Table 6.3. Baseline and burst parameters. They are documented as **tunable hypotheses**, not calibrated significance tests. Source: `docs/project/business_problem.md`.*

## 6.4 Window-Scoped Quality Policy

Under the legacy global quality policy, one rejected or disputed row anywhere in the epoch marked *every* window incomplete, so bursts could never be ranked. ADR-007 replaced it with **window-scoped quality** (`m05-v2`). A window is degraded only if a defect overlaps its own interval:

```mermaid
flowchart TB
    W["Window (T, W) = [T−W, T)"]
    R1{"(a) Any required slot in the window<br/>missing or not consumed?"}
    R2{"(b) Any parser or type reject<br/>attributed to a slot in the window?"}
    R3{"(c) Any DISPUTED row overlapping<br/>the window (incl. a disputed event's mentions)?"}
    DEG["INCOMPLETE_OR_DEGRADED<br/>excluded from ranking and future baselines"]
    OK{"Support n ≥ 7,<br/>x ≥ 10, excess ≥ 5?"}
    RNK["RANKED"]
    INS["INSUFFICIENT_HISTORY<br/>(or below volume threshold)"]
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

*Fig. 6.2. Window-scoped quality decision under rules (a), (b) and (c). Source: ADR-007 §7.2–7.4.*

Once a defective slot leaves the window, later windows become eligible again automatically. **Disclosed assumption:** a parser-rejected row has no parsed timestamp, so it is attributed to its file's 15-minute slot. This attribution is an assumption, not a proven invariant.

## 6.5 Sparse Output Contract and Natural Bootstrap Cadence

Two contracts remove redundant output rows without changing any analytical value:
- **Sparse output** (`m05-v3`, ADR-008 A10/A13). `baselines` and `bursts` omit zero-count rows, which can never be ranked. A deterministic densifier rebuilds the dense form for oracle checks.
- **Natural cadence for the bootstrap** (ADR-012). Window outputs are emitted only when $T$ is a multiple of $W$: 15m every quarter, 1h at `:00`, 24h at `00:00`. This cuts bootstrap endpoints from 288 to **121 per day** (≈ 42%) [D]. Every baseline end `T − k·24h` has the same time-of-day alignment as `T`, so every emitted value is **identical** to the full-cadence one. All five quarter tables are still persisted for all 96 quarters, so the live path, which stays on full cadence, can assemble any endpoint and its baseline.

```mermaid
flowchart LR
    Q["All 5 quarter tables<br/>always 96 quarters/day"]
    Q --> NAT["Bootstrap: natural cadence<br/>15m ×96 · 1h ×24 · 24h ×1<br/>= 121 endpoints/day"]
    Q --> FULL["Live: full cadence<br/>15m + 1h + 24h every 15 min<br/>= 288 endpoints/day"]
```

*Fig. 6.3. Natural bootstrap cadence versus full live cadence. Source: ADR-012 §Decision.*

## 6.6 Real-Data Agreement and Verification Evidence

| Relation (local recompute vs. served legacy publication, real data) | Rows Each Side [M] (local) | Differences |
|---|---:|---:|
| `windows` | 211,116 | 0 / 0 |
| `baselines` | 251,160 | 0 / 0 |
| `bursts` | 251,160 | 0 / 0 |

*Table 6.4. Agreement of the analytical core with the served legacy publication (2026-12-12). Source: interim report §6.*

| Window-Scoped Quality Check (real data) | Predicted (ADR-007 §4) | Measured [M] (local) | Agreement |
|---|---:|---:|---|
| Quality-complete window rows | 145,257 of 211,116 | **145,257 of 211,116** | Exact: 18 / 18 (end, width, population) groups equal |

*Table 6.5. Verification of the window-scoped quality policy on real data (2026-12-12). Source: interim report §6; `docs/verification/m1_qualification.md` §2.*

| Replay Gold vs. Reference Recompute (32 real slots, local) | Endpoints | Result [M] (local) |
|---|---|---|
| Compared endpoints (1–16, 24, 32) | 18 of 32 (1,006,161 window rows for 1–16) | Exact multiset match on every column (0 / 0); a deliberately perturbed denominator was detected |
| Not compared (17–23, 25–31) | 14 of 32 | Not compared |

*Table 6.6. Gap-cell replay Gold versus the reference (2026-12-12). Source: interim report §6.*

| Per-Endpoint Sweep | Environment | Scope Executed | Result [M] |
|---|---|---|---|
| 32-endpoint local sweep | Local | Stopped intentionally | Partial; superseded by the cloud checks below |
| 2-day cloud bootstrap: watermark oracle | GKE (2026-12-13) | 2026-12-12 00:00, all 3 widths | 779,541 windows, 408,259 baselines/bursts, **0 / 0** (Table 5.5) |
| 2-day cloud bootstrap: per-endpoint sweep | GKE (2026-12-13) | 1 of 32 endpoints (2026-12-10 01:30, 15m) | 14,872 windows, 9,915 baselines/bursts, **0 / 0**. 1,983 s per endpoint, so all 32 would take ≈ 17.6 h [D], over the 8 h deadline |

*Table 6.7. Per-endpoint verification status. Source: `docs/verification/m1_qualification.md`; `docs/verification/m6_bootstrap_qualification.md` §14.*

| Rank | Label (Kind) | Window `(T, W)` | Count $x$ | Share $p$ | Expected $N\mu$ | Excess | Lift | Support $n$ | Burst Score | Source Diversity |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | schibsted (organization) | 2026-12-11 06:30, 15m | 87 | 0.02974 | 0.0 | 87.0 | 297.44 | 7 | 297.44 | 1 |
| 2 | don mclean (person) | 2026-12-11 02:30, 15m | 50 | 0.02206 | 0.0 | 50.0 | 220.56 | 7 | 220.56 | 43 |
| 3 | don mclean (person) | 2026-12-11 02:15, 15m | 47 | 0.02156 | 0.0 | 47.0 | 215.60 | 7 | 215.60 | 41 |
| 4 | buddy holly (person) | 2026-12-11 02:15, 15m | 39 | 0.01789 | 0.0 | 39.0 | 178.90 | 7 | 178.90 | 34 |
| 5 | kirt webster (person) | 2026-12-11 02:15, 15m | 36 | 0.01651 | 0.0 | 36.0 | 165.14 | 7 | 165.14 | 30 |
| 6 | buddy holly (person) | 2026-12-11 02:30, 15m | 37 | 0.01632 | 0.0 | 37.0 | 163.21 | 7 | 163.21 | 33 |
| 7 | ritchie valens (person) | 2026-12-11 02:15, 15m | 35 | 0.01606 | 0.0 | 35.0 | 160.55 | 7 | 160.55 | 30 |
| 8 | ritchie valens (person) | 2026-12-11 02:30, 15m | 34 | 0.01500 | 0.0 | 34.0 | 149.98 | 7 | 149.98 | 30 |
| 9 | board of health (organization) | 2026-12-11 02:15, 15m | 32 | 0.01468 | 0.0 | 32.0 | 146.79 | 7 | 146.79 | 1 |
| 10 | shahidul mannan (person) | 2026-12-11 02:15, 15m | 32 | 0.01468 | 0.0 | 32.0 | 146.79 | 7 | 146.79 | 1 |

*Table 6.8. Top-10 `RANKED` bursts in the 9-day cloud bootstrap Gold (`m6g_9d_20261213g`) [M]. The table was queried read-only on GKE on 2026-12-14, after the evidence cut-off (Job `gdelt-demo-top10`); the 9-day bootstrap wrote 18,537,290 burst rows in total. Order: score, then excess. Source: `.local-data/m6-cloud-h/run/table-6-8-top10-bursts.md` and `.raw.json`.*

How to read Table 6.8:
- **Only 15-minute bursts rank.** All 9,466 `RANKED` rows are at width 15m. At 1h and 24h every row is `INSUFFICIENT_HISTORY` or `INCOMPLETE_OR_DEGRADED`.
- **Scores here are driven by the floor.** In all 10 rows the expected count is 0: the label was absent from all 7 training windows. The score is therefore share ÷ the 10⁻⁴ stddev floor, and it equals the lift.
- **Evidence matches counts.** For every row, the distinct evidence documents equal the count $x$ (the drill-down invariant).
- **Single sources inflate some ranks.** Ranks 1, 9 and 10 come from a single source (source diversity 1).
- **What it shows.** Ranks 2–8 are one real news story covered by many outlets, the death of Don McLean. The table demonstrates ranking on real data; it is not a measure of detection accuracy.

## 6.7 Interpretive Limits

1. **Attention is not severity.** High theme scores reflect reporting volume, not real-world severity. Translation, syndication and extraction noise can create false bursts.
2. **No ground-truth detection accuracy.** There are no labeled bursts. Verification establishes *numerical equivalence* with the oracle, not precision or recall.
3. **Ranked bursts are not oracle-verified.** Every oracle-verified window spans at most 2 days. The ranked bursts in Table 6.8 come from the 9-day namespace, which has passed integrity checks but has no oracle comparison. All of them have expected count 0, so their scores are floor-driven.

**Bridge to Chapter 7.** The analytics are exact, and Chapter 5 showed that they survive replay and failure. Chapter 7 asks what that exactness costs in time and resources, and where the remaining bottlenecks are.

---

# Chapter 7. Performance, Scalability, and Bottleneck Experiments

*Rubric mapping: Throughput and scalability experiments (15%).*

## 7.1 Fair-Benchmark Methodology and Protocol

The experiment plan (`docs/planning/experiment_plan.md`; `phase6/E01–E04`) follows a fair-benchmark protocol, so that every performance claim can be checked:
- **Fixed, checksum-pinned real corpus.** Identical frozen selections across runs; no duplicated files; no shifted timestamps.
- **Warm-up and repetitions.** The plan asks for ≥ 5 min of warm-up, ≥ 30 min of measured load, and 3 repetitions. Every deviation is stated next to the result.
- **Percentiles.** Latency is reported as P50/P95/P99/max where enough samples exist, never as means alone.
- **Cost and correctness.** Every run records worker-seconds ($N \cdot T_N$), resources and Kafka lag, and must pass a correctness gate.

| Experiment | Independent Variable | Primary Metrics | Planned Repetitions |
|---|---|---|---:|
| **E01** Input throughput (`problem.md` §6.1) | Offered replay rate (1×, 2×, 5×, 10× $r_{\text{ref}}$) | Offered/processed rate, Kafka lag, latency, resources | 3 |
| **E02** Window size (§6.2) | Width (15m, 1h, 24h) | Latency, scan/shuffle/spill, resources, output rows | 3 |
| **E03** Scale-out (§6.3) | Independent worker nodes (1 vs. 2; 4/8 `NOT_RUN`) | Throughput, latency, $S(N)$, $E(N)$, worker-seconds | 3 |
| **E04** Data volume (supplementary) | Genuine corpus span | Wall time, memory and scratch peaks, amplification | 3 |
| **FR** Failure and recovery (§6.4) | Killed component | Lost and duplicate rows, checkpoint/offset behavior, recovery time (§5.14) | 3 |

*Table 7.1. Experiment design. Source: `docs/planning/phase6/E01–E04`; `docs/planning/experiment_plan.md`.*

| Metric | Definition |
|---|---|
| Offered / processed rate | Records/s offered by the feeder / committed to Silver |
| Kafka lag | Unconsumed offsets per partition; a sustained positive slope means saturation |
| Keep-up criterion | Processing balances input, with no persistent upward lag trend |
| Speedup, efficiency, cost | $S(N) = T_1 / T_N$; $E(N) = S(N)/N$; worker-seconds $N \cdot T_N$ |
| Runtime reduction | $1 - T_{\text{new}} / T_{\text{old}}$, reported separately from speedup $S = T_{\text{old}} / T_{\text{new}}$ |

*Table 7.2. Metric definitions. Source: `docs/planning/experiment_plan.md`.*

| Hypothesis | Provisional Target *([H], not a result)* |
|---|---|
| H1 Correctness | Zero unexplained loss or excess; exact oracle agreement |
| H2 Publication latency | P95 ready-to-Gold ≤ 90 s, ready-to-query ≤ 120 s at $r_{\text{ref}}$ |
| H3 Replay capacity | Sustain 10× $r_{\text{ref}}$ for ≥ 30 min |
| H4 End-to-end freshness | P95 source-observation freshness ≤ 20 min |
| H5 Recovery | Correct catch-up ≤ 300 s after a worker termination at $r_{\text{ref}}$ |
| H6 Serving latency | P95 dashboard query ≤ 3 s |
| H7 Late repair | P95 dirty-window repair ≤ 15 min |

*Table 7.3. Target hypotheses H1–H7. Source: `docs/planning/experiment_plan.md`.*

## 7.2 Environment, Workload, and Cross-Run Comparison

All distributed experiments ran on the GKE cluster of §2.6: 2 × `e2-standard-4` nodes and 2 anti-affine Spark workers, each with 2 cores, 4 GiB of Spark memory, an 8 GiB container and a `20 Gi` scratch limit. The trial quota caps the cluster at **2 worker nodes**, so E03 is bounded to 1 versus 2 independent workers.

| Item | Value |
|---|---|
| Image / code | Digest `sha256:d803a24f…5f26`, commit `79c988c` [M] |
| Bootstrap | 4 real slots, 2026-12-11 12:00–13:00 (24 versions); natural cadence; lean; oracle off; Spark defaults (one 2-core, 3 GiB executor per worker) |
| Handoff | `W = 2026-12-11 13:00`; per-partition end offsets of the 3 topics (3 partitions each) |
| Replay | 8 real slots, 13:00–15:00: 48 versions, 94,775 records, 148,610,081 B compressed [M]; already in Bronze; replayed by a feeder (no download) |
| Live applications | Stream (trigger 5 s, at most 200,000 offsets per trigger) and Gold driver (lean, full cadence from `W`), each with 1-core, 1.5 GiB executors |
| Stop rule | A watcher stops both live pods once the feeder is done and the Gold driver has published clock 15:00 with nothing pending |

*Table 7.4. Common configuration of the incremental-path runs (GKE, 2026-12-14). Source: `.local-data/m6-cloud-h/`; `.local-data/m6-image-20261214e/provenance.json`.*

The reference rate $r_{\text{ref}}$ is one slot per 15 minutes. The 8 replayed slots span 7 slot intervals (105 min of GDELT time between the first and last slot start). Table 7.5 is the **primary record** of the four live runs; later sections cite it rather than repeating it.

| Measure | 2-Worker Max-Rate Baseline | 1-Worker Scale-Out Run | Worker-Pod Termination Test | Paced-Rate Throughput Run |
|---|---|---|---|---|
| Topology | 2 workers × 2 cores per app | 1 worker × 1 core per app | 2 workers × 2 cores per app; worker pod killed | 2 workers × 2 cores per app |
| Feeder: 8 slot starts in | 1 min 24 s (≈ 75× $r_{\text{ref}}$ [D]) | 1 min 10 s (≈ 90× [D]) | 1 min 31 s | 7 min 00 s (15× [D]) |
| Bootstrap wall time | 414.7 s | 483.3 s | 406.2 s | 426.5 s |
| Bootstrap Silver / Gold stage | 215.6 s / 169.2 s | 250.8 s / 197.6 s | 203.7 s / 166.0 s | 212.8 s / 175.8 s |
| Stream batches: rows (processing s) | 0 (87) · 79,534 (276) · 15,237 (192) | 1,817 (168) · 92,954 (389) | 0 (96) · 82,534 (318) · 12,237 (198) | 0 (95) · 22,906 (216) · 47,112 (240) · 24,753 (197) |
| Sum of batch processing time | 554 s | 557 s | 612 s | 749 s |
| Silver throughput (94,771 rows ÷ first publish → last commit) | 172 rows/s | 168 rows/s | 156 rows/s | 126 rows/s |
| Gold publications: clock (tick s, pending after) | 14:30 (435, 1) · 15:00 (202, 0) | 15:00 (591, 0) | 14:30 (438, 1) · 15:00 (206, 0) | 13:30 (342, 0) · 14:30 (268, 0) · 15:00 (184, 0) |
| Kafka→Silver lag: first / last slot | 5 min 58 s / 7 min 47 s | 2 min 54 s / 8 min 15 s | 6 min 50 s / 8 min 38 s | 5 min 14 s / 5 min 34 s |
| Kafka→Gold lag: first / last slot | 13 min 14 s / 15 min 12 s | 19 min 22 s / 18 min 12 s | 14 min 08 s / 16 min 03 s | **11 min 05 s / 11 min 37 s** |
| Peak worker RAM / scratch | 4.5 / 2.6 GiB | 4.4 / 3.7 GiB | 4.6 / 3.7 GiB | 4.8 / 4.3 GiB |
| Peak RAM: stream / Gold driver / Kafka | 1.4 / 2.2 / 1.5 GiB | 1.3 / 2.8 / 1.6 GiB | 1.5 / 2.4 / 1.8 GiB | 1.6 / 2.3 / 1.9 GiB |
| Silver rows; ledger; final lag | 94,771; 48/48; 0 | same | same | same |

*Table 7.5. Side-by-side comparison of the four GKE live runs (2026-12-14, n = 1 each) [M], with rates and throughputs [D].*

*Definitions:*
- **Kafka→Silver, first:** first slot published → first non-empty batch commit. **Last:** last slot published → final batch commit.
- **Kafka→Gold, first:** first slot published → first Gold publication. **Last:** last slot published → final Gold publication (clock 15:00).
- **Peak values:** maxima over 30 s kubelet samples during the live phase.

*Other facts:* no OOM, pod restart or Job failure occurred in any of these runs, and the smallest free node disk was 25.9 GB. Run IDs (Table C.2): baseline `h-run2`, 1-worker `h3`, termination `h4-fault`, paced `h6-paced`. *Source:* `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `run/samples.jsonl`; `run/samples-h3-h6.jsonl`.

## 7.3 End-to-End Latency and the Freshness Objective

The project freshness SLO is **source-ready-to-dashboard latency `t8 − t0`, P95 ≤ 120 s**, measured per width over ≥ 96 consecutive live slots (ADR-008 A19).

```mermaid
sequenceDiagram
    participant GDELT as "GDELT portal"
    participant ING as "Ingest service"
    participant GCS as "GCS Bronze"
    participant K as "Kafka + ledger"
    participant SP as "Spark (stream + Gold driver)"
    participant ICE as "Iceberg on GCS"
    participant CH as "ClickHouse"
    participant GR as "Grafana"

    GDELT->>ING: t0: file listed in lastupdate*.txt → t1: detected
    ING->>GCS: t2: Bronze object committed
    ING->>K: t3: Kafka ack + PUBLISHED marker
    K->>SP: t4: micro-batch starts
    SP->>ICE: t5: Silver commit → t6: Gold publication
    SP->>CH: t7: release row inserted
    CH->>GR: t8: first query returns the complete endpoint
```

*Fig. 7.1. Latency timestamps t0–t8 (`t8 − t0` defines the SLO). Source: `docs/planning/experiment_plan.md`.*

| Segment | 15 min | 1 h | 24 h |
|---|---|---|---|
| `t1 − t0`, `t8 − t0` (P50/P95/P99) | `NOT_READY` | `NOT_READY` | `NOT_READY` |
| `t3 → t5` and `t3 → t6` | Measured as one value for all widths (Table 7.5) | same | same |

*Table 7.6. End-to-end latency per width. The full segment is `NOT_READY` for three reasons: there is no live `lastupdate` detector (`t0`, `t1`); there is no release-gated serving (`t7`, `t8`); and the Gold driver publishes all three widths in one commit, so per-width `t6` does not exist. Source: `docs/planning/experiment_plan.md`.*

The runs do measure the segment that exists, from Kafka publication (≈ `t3`) to Silver commit (≈ `t5`) and Gold publication (`t6`), as given in Table 7.5. The best case is the paced-rate run, at 11–12 min to Gold. That is about **5.5–5.8× the 120 s budget for the whole `t0 → t8` path** [D], before detection and serving are even added. **The freshness SLO is not met by the current build.** The shortfall is structural rather than a matter of load (§7.4, §7.9 item 6).

## 7.4 Input Throughput Experiment (E01)

```mermaid
flowchart LR
    P1["1. Warm-up<br/>(≥ 5 min, excluded)"]
    P2["2. Measured load<br/>(≥ 30 min at target rate)"]
    P3["3. Stop producer<br/>(pin final offset)"]
    P4["4. Drain<br/>(catch-up time)"]
    P5["5. Verify<br/>(parity & accounting)"]
    P1 --> P2 --> P3 --> P4 --> P5
```

*Fig. 7.2. Planned five-phase clock for each E01 rate tier. Source: `docs/planning/phase6/E01-input-throughput.md`.*

| Rate Tier | Run | Silver Processing | Gold Publication | End State | Status |
|---|---|---|---|---|---|
| 1× $r_{\text{ref}}$ (1 slot / 15 min) | — | — | — | — | `NOT_RUN`: 8 slots would take 2 h of wall time per repetition |
| **15×** $r_{\text{ref}}$ (1 slot/min) | Paced-rate throughput run | 4 batches, 197–240 s each for non-empty batches; first publish → last Silver commit **754 s** ⇒ **126 rows/s** [D] | 3 publications, each 0 pending; first publish → final Gold **1,117 s** [D] | Lag 0; 48/48 consumed | Measured (n = 1; 7 min of load, not the planned 30) |
| **≈ 75×** $r_{\text{ref}}$ (maximum) | 2-worker max-rate baseline | 3 batches; first publish → last Silver commit **551.3 s** ⇒ **172 rows/s**, **13.1× real time** [D] | 2 publications; first publish → final Gold **995.8 s** ⇒ **7.2× real time** [D] | Lag 0; 48/48 consumed | Measured (n = 1) |

*Table 7.7. Input throughput (E01) on GKE, 2026-12-14. "Real time" = 2 h of GDELT time (7,200 s) ÷ processing time [D]. Per-batch details and resource peaks: Table 7.5.*

**Interpretation.**
- **Keep-up at 15× $r_{\text{ref}}$.** In the paced run, per-slot latency barely grew from the first slot to the last: +20 s to Silver and +32 s to Gold over 7 minutes of load [D]. The micro-batches grew to absorb the input (2, 4 and 2 slots per batch), and lag ended at 0. Within this window the system **kept up with 15× the real GDELT rate** [D]. The window was 7 min rather than the planned 30, so no lag slope can be fitted and the verdict holds only for this window.
- **Saturation at maximum rate.** In the baseline, all 8 slots reached Kafka in 84 s, faster than they can be consumed, so the run is a drain measurement. Two hours of GDELT time became a published Gold head in 16.6 min (7.2× real time). Larger batches pushed per-slot latency up to 13–15 min.
- **Latency, not throughput, is the binding constraint.** Pacing cut per-slot Gold latency from 13–15 min to 11–12 min. Even so, an empty batch costs 87–96 s and the cheapest Gold tick 184 s [M]. At $r_{\text{ref}}$, each slot would still pay at least one batch and one tick: roughly **≥ 95 s + ≥ 184 s ≈ 4.7 min** from Kafka to Gold [E], against a 120 s budget for the entire path.
- **Knee.** Both measured tiers drained to zero lag, so in throughput terms the knee lies **above 75×** $r_{\text{ref}}$ for this 8-slot workload [D].

```mermaid
xychart-beta
    title "Kafka-publish-to-Gold latency (seconds; bars = last slot, line = first slot)"
    x-axis ["2 workers, max", "1 worker, max", "2 workers, max + kill", "2 workers, paced"]
    y-axis "Seconds" 0 --> 1300
    bar [912, 1092, 963, 697]
    line [794, 1162, 848, 665]
```

*Fig. 7.3. Kafka-publication-to-Gold-publication latency for the first and last replayed slot of each run (n = 1). The 120 s SLO for the whole path lies far below every value. Source: Table 7.5.*

## 7.5 Window Size Experiment (E02)

E02 isolates the cost of 15m, 1h and 24h windows. In the GKE campaign the single-width run `h5-15m` was skipped, because the widths were then a module constant (`storage/gold.py:18`) in the deployed image. Afterwards, an opt-in variable `BPRIME_GOLD_WIDTHS` was added:
- When unset, the widths stay `15,60,1440`.
- Any other value must be a non-empty subset of {15, 60, 1440}; invalid input is refused (fail-closed).
- It is not in the deployed image, so `h5-15m` on GKE remains `NOT_RUN`.

With it, E02 was run **locally, on the Gold stage only**.

**Local Gold-only E02 setup (2026-12-14):**
- Input: one frozen real Silver snapshot, 2026-12-11 12:00–13:30 UTC (7 quarters, about 67k canonical rows), read by every run.
- Configurations: 4 width sets × 3 repetitions. Each run was a fresh `local[2]` process with an isolated Iceberg Hadoop warehouse.
- Gold settings: bulk `GoldCore.run`, full persistence and full cadence.
- Outcome: all 12 runs `ACCEPTED`. Every width's windows, baselines and bursts are digest-identical to the same width's rows in the all-widths run.
- The table reports the median, with the range in brackets.

| `BPRIME_GOLD_WIDTHS` | Gold Wall Time | Windows | Baselines / Bursts | Peak RSS (process tree) | On Disk: Outputs / All Gold |
|---|---:|---:|---:|---:|---:|
| `15` | 80.7 s [79.6–80.8] | 115,827 | 77,617 | 3.03 GiB | 2.28 / 18.29 MB |
| `60` | 90.1 s [89.4–92.1] | 324,953 | 204,337 | 3.05 GiB | 3.44 / 19.46 MB |
| `1440` | 93.3 s [92.8–93.9] | 395,089 | 244,859 | 2.98 GiB | 3.87 / 19.88 MB |
| `15,60,1440` (all three) | 115.6 s [110.0–155.5] | 835,869 | 526,813 | 3.16 GiB | 9.47 / 25.49 MB |

*Table 7.8a. Local Gold-only window-size experiment (E02) [M] (local, n = 3). MB = 10⁶ B. Source: `.local-data/m6-cloud-h/run/e02-window-size-local.md`; `run/e02/runs/*/result.json`.*

**Shared work dominates.** A linear fit to the medians gives about 74 s of shared, width-independent work. On top of it, each width adds about 6.5 s (15m), 15.9 s (1h) or 19.1 s (24h) [E]. These are derived from the medians, not profiled.

The shared part covers occurrence and evidence extraction, quarter cells, and the Iceberg commits with receipts. As a result:
- one width costs 70–81% of all three;
- the three single-width runs together take 2.3× the all-widths run.

The marginal cost follows output rows: longer windows hold more distinct labels. Memory hardly changes, with peak RSS of 2.98–3.16 GiB.

**Caveats:**
- The input is small: 7 quarters with no prior history. Baselines therefore have no training support, and a 24h window covers the whole 1.75 h span.
- The local Hadoop catalog has none of the GCS metadata round trips that the GKE runs pay (§7.9).
- The all-widths range includes one 155.5 s outlier.

| Width × Mode (GKE) | Wall Time | Peak Memory | Shuffle / Spill | Output Rows | Status |
|---|---|---|---|---|---|
| 15m, 1h, 24h isolated on GKE (`h5-15m`) | — | — | — | — | `NOT_RUN`: the deployed image predates `BPRIME_GOLD_WIDTHS`; the local result is Table 7.8a |
| Combined, full cadence (1-worker run: 8 ends 13:15–15:00, one publication) | 591.0 s tick [M] | Gold driver pod 2.8 GiB; worker 4.4 GiB [M] | [NM] | windows 1,555,755; baselines 955,867; bursts 955,867 written [M] | Measured (n = 1) |
| Combined, natural cadence (bootstrap, 4 ends 12:15–13:00) | Gold stage 166.0–197.6 s (four runs) [M] | [NM] | [NM] | windows 134,315; baselines 87,383; bursts 87,383 [M] | Measured |

*Table 7.8. Window-size cost attribution on GKE (E02), combined widths only. Source: `.local-data/m6-cloud-h/run/h3/70-gold-manifest-1500.json`; bootstrap records in each run folder.*

**What the manifests do show.** The 8 full-cadence endpoints wrote 194,469 window rows per endpoint on average; the 4 natural-cadence endpoints wrote 33,579 [D]. The bootstrap count plus the driver's written count equals the final head exactly: 134,315 + 1,555,755 = 1,690,070 [D]. The driver therefore added rows only for new endpoints. The ≈ 5.8× per-endpoint ratio is **not** a per-width cost, because manifests record counts per table, not per width [NM]. Because the Silver range starts at 12:00, a "24h" window here holds at most 3 hours of data, which understates the true 24h cost. Attributing the ratio to particular widths is a hypothesis [H].

## 7.6 Distributed Scale-Out Experiment (E03)

In plain terms, adding a second worker only helps with the part of the job that can be split. Some steps run on one machine no matter what: committing to the catalog, updating the ledger, coordinating the driver. **Amdahl's law** puts a number on this. If a fraction $f_s$ of the work is serial, the speedup on $N$ workers is at most $S(N) \le 1 / (f_s + (1 - f_s)/N)$. Here $f_s$ includes driver-side Iceberg catalog commits (p95 1.03 s each, §4.5), PostgreSQL ledger transactions and Spark coordination. Network shuffle between nodes pulls efficiency down further.

E03 compares **genuinely independent GKE nodes**. In the 1-worker run, the Spark master showed exactly one worker alive before the live phase [M]. The 2-node quota makes 4 and 8 workers `NOT_RUN`; they are not extrapolated.

| Phase (same 4 + 8 real slots) | $N = 1$ [M] | $N = 2$ [M] | $S(2) = T_1/T_2$ [D] | $E(2) = S/2$ [D] |
|---|---:|---:|---:|---:|
| Executor cores (stream + Gold driver) | 1 + 1 | 2 + 2 | — | — |
| Bootstrap Silver | 250.8 s | 215.6 s (mean of 3 two-worker bootstraps 210.7 s) | 1.16 (vs. mean 1.19) | 58% (60%) |
| Bootstrap Gold | 197.6 s | 169.2 s (mean of 3: 170.3 s) | 1.17 (vs. mean 1.16) | 58% (58%) |
| Live Silver: first publish → last commit | 565.1 s | 551.3 s | 1.03 | 51% |
| Live Gold: sum of driver ticks | 591.0 s (1 tick, 8 quarters) | 636.8 s (2 ticks) | 0.93 | — |
| **End to end: first publish → final Gold** | **1,161.8 s** | **995.8 s** | **1.17** | **58%** |
| Worker-seconds $N \cdot T_N$ (end to end) | 1,161.8 | 1,991.5 | — | — |
| `4` / `8` workers | `NOT_RUN` (2-node trial quota) | | | |

*Table 7.9. Scale-out (E03) across independent GKE nodes (2026-12-14). The live phase ran once per configuration. The 2-worker bootstrap was repeated three times (baseline, termination test, paced run; the termination test's fault came after its bootstrap), giving the only variance estimate: ±3% around the mean [D]. Bootstrap executor placement is not logged [H]. Run IDs: Table C.2. Source: `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; run folders.*

```mermaid
xychart-beta
    title "Measured speedup S(2) = T1/T2 by phase (ideal = 2.0)"
    x-axis ["Boot Silver", "Boot Gold", "Live Silver", "Live Gold ticks", "End to end"]
    y-axis "Speedup" 0 --> 2.2
    bar [1.19, 1.16, 1.03, 0.93, 1.17]
    line [2.0, 2.0, 2.0, 2.0, 2.0]
```

*Fig. 7.4. Measured speedup per phase from 1 to 2 independent workers (bars; bootstrap bars use the 3-run mean) against ideal linear scaling (line). Source: Table 7.9.*

**Analysis.** Doubling the workers cut end-to-end time by 14% ($S = 1.17$, $E = 58\%$) and cost 71% more worker-seconds [D]. Solving Amdahl's law for the **apparent serial fraction**, $f_s = 2/S - 1$, gives ≈ 0.71 end to end and ≈ 0.95 for live Silver [D]. This is an upper bound: it mixes true serial work with run-to-run variance and differences in batch decomposition. Three reasons explain why the parallel share is small:

1. **Live Silver is dominated by per-batch fixed cost.** Total batch time is almost the same on 1 and 2 workers (557 s vs. 554 s). An empty batch alone costs 87–96 s [M]. Each batch runs a fixed driver-side sequence of per-table commits, receipt checks and ledger transactions that does not shrink with more executors [H].
2. **Gold time depends more on the number of ticks than on cores.** On 2 workers, a 2-quarter tick cost 184.4–205.7 s (except the paced run's first tick, 341.8 s); a 4-quarter tick 267.7 s; and a 6-quarter tick 434.8–437.8 s [M]. The single 8-quarter tick on 1 worker (591.0 s) was cheaper than the total Gold time of every 2-worker run (636.8 s, 643.5 s and 793.8 s) [M]. Fewer, larger ticks save more than a second worker does at this input size.
3. **The bootstrap scales best** (S = 1.16–1.19), because its Spark stages over 24 files are larger and more parallel.

The result is **sub-linear scaling, explained by the fixed per-batch and per-tick costs of a small incremental workload**. It is not evidence that the engine cannot scale. The 14% end-to-end gain exceeds the ±3% bootstrap variance, but live-phase variance is unknown [H].

## 7.7 Data Volume Experiment (E04, Supplementary)

E04 compares the same bootstrap code on two genuine spans on GKE; the 9-day span contains the 2-day one. No files were duplicated and no timestamps were shifted.

| Item | 2-Day Oracle-Verified Bootstrap | 9-Day Cloud Bootstrap | Ratio 9-day / 2-day [D] |
|---|---:|---:|---:|
| Slots / source versions | 192 / 1,152 | 864 / 5,184 | 4.5× / 4.5× |
| Compressed input | 2,728,659,131 B | 11,068,041,725 B | **4.06×** |
| Silver accepted rows | 1,855,263 | 7,639,644 | 4.12× |
| Prepare | 104 s | 744.4 s | 7.16× |
| Bronze → Silver | 1,206 s | 4,731.3 s | **3.92×** |
| Silver throughput (4 executor cores) | 2.26 MB/s [D] | 2.34 MB/s [D] | 1.03× |
| Silver → Gold | 1,351 s | 3,829.2 s | **2.83×** |
| Gold window rows (natural cadence) | 7.2 M | 29,659,834 | 4.12× |
| Validation | 3,615 s (**with** oracle) | 398.9 s (**no** oracle) | not comparable |
| Total wall time | 6,305 s | 9,703.8 s | 1.54× |
| Worker memory peak | anonymous ≤ 4.3 GiB; cgroup ≤ 7.8 GiB | 7,781 / 6,056 MiB (`kubectl top`, workers 0 / 1) | different tools |
| Worker scratch peak (`20 Gi` limit) | 5.5 GiB | ≈ 11 / 14 GiB (`du -h`, workers 0 / 1) | ≈ 2.5× |
| Evictions / OOMs | 0 / 0 | none recorded | — |
| Integrity checks | all pass; oracle 0/0 | all pass; **oracle not run** | — |

*Table 7.10. Data-volume scaling (E04) of the historical bootstrap on GKE. Both runs used image `sha256:b2730b4e…8965`, commit `da5315e`. Stage timers overlap slightly (their sum exceeds wall time by 25 s for the 9-day run). Run IDs: Table C.2. Source: `docs/verification/m6_bootstrap_qualification.md` §14; `.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log`, `jobs/freeze.result.json`, `run/observer.log`.*

**Findings.**
- **Silver scales linearly with bytes.** 4.06× the input took 3.92× the time, and per-core throughput held at about 2.3 MB/s [D].
- **Gold scales sub-linearly.** It took 2.83× the time for 4.12× the window rows [D]; fixed per-day costs are amortized [H].
- **Prepare scales super-linearly.** It took 7.16× the time for 4.5× the versions. This is a candidate bottleneck at 20–100 GB [H]; it was not profiled.
- **Headroom is thin.** Scratch reached about 14 GiB of the `20 Gi` limit, a worker's working set approached its 8 GiB container limit, and both CPUs were saturated. A 2× larger span on the same 2 workers would likely exceed scratch [H].
- **Physical size scales linearly too.** Silver grew 4.07× and Gold 4.05× on GCS (Table 4.8) [M].
- **Scale target.** 11.07 GB is 55% of the 20 GB lower bound [D]. A 20 GB run (≈ 16 days at ≈ 1.23 GB/day [D]) is `NOT_RUN` and not extrapolated, as are the planned 2×/5×/10× tiers.

## 7.8 Pre-Experiment Measurements

These are real profiling and bootstrap runs dated 2026-12-12 and 2026-12-13. **They do not substitute for E01–E04**, because they cover batch and replay paths rather than the live Kafka path. They do locate the bottlenecks.

| Run (2026-12-12) | Environment | Workload | Result | Type |
|---|---|---|---|---|
| 96-slot Silver build (legacy per-batch rebuild) | GKE, 4 executor cores | 96 slots | 1,970.5 s; shuffle **82.87 GB**; spill **39.29 GB**; **5 worker evictions** (`8 Gi` scratch) | [M] (GKE) |
| Silver bulk prototype | Laptop, 4 cores | 8 slots (119.8 MB compressed) | 16.8 s median (2.75 MB/s/core); shuffle **7.4 MB vs. 2,231 MB** for the old path; 4.6× faster; identical output | [M] (local) |
| Replay Silver | Laptop, 4 cores | 32 real slots (407 MB) | 89.0 s; 296,609 rows | [M] (local) |
| Replay Gold (gap cells, full persistence) | Laptop, 4 cores | 32 endpoints | 171.6 s / 168.8 s; RSS peak ≈ 4.6 GiB | [M] (local) |
| 20 GB through bulk Silver on 4 cores | Extrapolated | 20 GB compressed | ≈ 46 min | [E] |
| Silver capacity for 20 / 50 / 100 GB in 120 s | Extrapolated | — | ≈ 140 / 350 / 700 vCPU | [E] |

*Table 7.11. Pre-experiment profiling (2026-12-12). Source: interim report §8.2; `docs/verification/bulk_silver_assessment.md` §6.*

| Gold Persistence Mode (local, 32 endpoints) | Run 1 [M] | Run 2 [M] | Mean [D] | Runtime Reduction $1 - T_{\text{new}}/T_{\text{old}}$ [D] | Speedup $S = T_{\text{old}}/T_{\text{new}}$ [D] | Oracle Parity |
|---|---:|---:|---:|---:|---:|---|
| Full persistence (reference) | 171.6 s | 168.8 s | 170.2 s | — | — | Reference |
| Lean persistence (ADR-009 O1) | 128.9 s | 128.0 s | 128.45 s | **−24.5%** (per run pair: −24.9% and −24.2%) | **1.33** (per run pair: 1.33 and 1.32) | Exact (0 / 0) |

*Table 7.12. Before/after measurement of lean Gold persistence (ADR-009 O1), local. The runtime reduction and the speedup describe the same change in two forms: a 24.5% shorter runtime is a 1.33× speedup. Run pairs match run 1 with run 1 and run 2 with run 2. Source: ADR-009; interim report §8.2.*

| Cloud Bootstrap (2 days, 192 slots, GKE) | Date | Stage Timings [M] | Peak Resources [M] | Outcome |
|---|---|---|---|---|
| First 2-day attempt (`8 Gi` scratch) | 2026-12-12 | Stopped in Silver (~38 min) | 6 evictions; scratch peak 13.49 GB | Failed (eviction); 0 commits |
| Second 2-day attempt (`20 Gi` scratch) | 2026-12-12 | Stopped in Silver | 1 eviction (scratch peaks 20.53 GB / 14.83 GB) | Failed (eviction); 0 commits |
| Full-cadence attempt (lean) | 2026-12-13 | Silver 1,172 s · Gold **4,600 s** (123.8 M windows) · validation **OOM ×2** | 0 evictions; scratch 8.5 GiB of `20 Gi` | Failed in oracle validation |
| 2-day oracle-verified bootstrap (natural cadence, lean) | 2026-12-13 | Prepare 104 s · Silver 1,206 s · Gold **1,351 s** (7.2 M windows) · validation **3,615 s** · total **6,305 s** | 0 evictions, 0 OOMs; scratch 5.5 GiB of `20 Gi`; worker anonymous memory ≤ 4.3 GiB | **COMPLETE**; oracle 0 / 0 |

*Table 7.13. Cloud bootstrap timing and resource progression. Byte figures from disk sampling are decimal GB, as recorded. Run IDs: Table C.2. Source: interim report §8.3, §10; `docs/verification/m6_bootstrap_qualification.md` §13–14.*

| Optimization | Metric | Before [M] | After [M] | Change [D] |
|---|---|---:|---:|---:|
| Thin Silver index (local, 8 real slots, n = 1) | Bulk Silver wall time / task CPU | 79.5 s / 96.0 s | 44.5 s / 32.2 s | −44.0% / −66.5% |
| — same | Bulk shuffle written / peak JVM heap | 3,031.6 MB / 2,831.7 MB | 303.0 MB / 1,638.4 MB | **−90.0%** / −42.1% |
| — same | 1-slot incremental batch wall time / shuffle | 42.95 s / 959.4 MB | 19.59 s / 67.5 MB | −54.4% / **−93.0%** |
| Thin Silver: local bootstrap (8 real slots, n = 1) | End-to-end runtime (all 6 Gold digests identical) | 231.1 s | 208.0 s | −10.0% |
| Full-cadence → 2-day oracle-verified bootstrap (GKE, **confounded**) | Gold runtime / window rows / scratch peak | 4,600 s / 123.8 M / 8.5 GiB | 1,351 s / 7.2 M / 5.5 GiB | −70.6% / −94.2% / −35.3% *(several changes at once)* |

*Table 7.14. Measured effects of the thin Silver index (local) and the confounded cloud comparison. Source: `docs/verification/silver_thin_index.md` §5, §5b; `docs/verification/m6_bootstrap_qualification.md` §13–14.*

## 7.9 Evidence-Based Bottleneck Analysis

Each bottleneck is reported as **Observe → Hypothesize → Intervene → Verify**.

1. **Silver shuffle and scratch evictions.**
   - *Observe:* the 96-slot build shuffled 82.87 GB with 5 evictions; the first two 2-day attempts were evicted at `8 Gi` and at `20 Gi` [M].
   - *Hypothesize:* shuffling full-width GKG rows through deduplication and canonical recomputation amplified shuffle about 60× [H].
   - *Intervene:* narrow-key bulk canonicalization, the thin Silver index (ADR-010) and GKG field retention (ADR-011).
   - *Verify:* bulk shuffle fell 2,231 MB → 7.4 MB in the prototype, and 3,031.6 MB → 303.0 MB (−90.0%) on the production path, with 0 row differences [M] (local). Cloud verification of ADR-010/011 is `NOT_RUN`.
2. **Executor heap OOM from oversized reader partitions.**
   - *Observe:* the Silver heap-OOM attempt failed with low scratch use [M].
   - *Hypothesize:* 16 partitions of about 170 MB unrolled 0.4–1.7 GB each onto a 3 GiB heap [H].
   - *Intervene:* reader groups of at most 16 MiB and disk-only caching.
   - *Verify:* unrolls fell from 55–60 to 0, and the heap peak dropped 570–600 MiB, with identical digests [M]. All later cloud runs completed Silver with 0 OOMs [M].
3. **Redundant Gold persistence.**
   - *Observe:* local replay Gold took 168.8–171.6 s [M].
   - *Intervene:* lean persistence (ADR-009 O1).
   - *Verify:* −24.5% runtime, S = 1.33, exact parity (Table 7.12) [D].
4. **Full-cadence output explosion and oracle OOM.**
   - *Observe:* 123.8 M window rows in 4,600 s, then two oracle OOMs [M].
   - *Intervene:* natural cadence, 16 MiB row groups, disk-only checkpoints and an exploded drill-down comparison, **all together**.
   - *Verify:* window rows fell 94.2%, Gold time 70.6%, and the oracle passed 0/0 [M]. **Attribution caveat:** several changes shipped at once, so crediting any single ADR is [H].
5. **Shared Spark driver Service (a correctness defect found on GKE).**
   - *Observe:* in the driver crash-recovery incident, executors failed with `INTERNAL_ERROR_BROADCAST`, the Gold driver failed, and the stream stalled [M].
   - *Hypothesize:* both driver pods matched one Service, so executors reached the wrong driver [H].
   - *Intervene:* only the stream keeps the Service label; other drivers advertise their pod IP.
   - *Verify:* all four later runs ran both applications concurrently with no broadcast failure [M].
6. **Per-batch and per-tick fixed costs in the live path.**
   - *Observe:* empty batches cost 87–96 s; Gold ticks cost 184.4–437.8 s on 2 workers; publish-to-Gold latency was 11–15 min (Table 7.5) [M].
   - *Hypothesize:* each batch and tick pays a fixed cost (planning, the presence object, per-table commits with receipts, ledger updates) that more executors do not shrink. This limits both latency and scale-out [H].
   - *Intervene:* the scan-bounding fixes (Table 2.2) removed the history-proportional part. Afterwards, receipt lookups take 1.6–2.7 s per tick and ledger status under 0.01 s per call [M]. Before/after figures are [NM].
   - *Verify:* throughput is not the constraint (15× $r_{\text{ref}}$ kept up). The remaining fixed cost still implies ≥ ≈ 4.7 min per slot even at $r_{\text{ref}}$ [E]. It has not been profiled step by step [NM]. It is the next optimization target, and any change remains bound by the ADR-009 parity rule.
7. **Scratch accumulation across consecutive runs (operational).** Worker scratch peaks grew 2.6 → 3.7 → 3.7 → 4.3 GiB over the four live runs, against an ephemeral-storage request of `10 Gi` [M]. Checkpoints and event logs stay on the scratch volume between runs [H]. Long campaigns need cleanup between runs to avoid the eviction mode seen in the first 2-day attempts.

Finally, the 4-core cluster cannot meet the objective of replaying 20–100 GB in 120 s on any measured basis. Silver alone would need ≈ 140–700 vCPU [E] (Table 7.11), which would require scaling beyond the trial quota.

**Bridge to Chapter 8.** The experiments show a system that is correct and has throughput headroom, but whose freshness is bound by fixed costs and whose serving layer is still on paper. Chapter 8 covers that serving design, weighs the evidence as a whole, and sets out what remains.

---

# Chapter 8. Serving, Dashboard, Discussion, and Conclusion

*Rubric mapping: Dashboard, report, and presentation (5%); synthesis across all criteria (Appendix A).*

## 8.1 Release-Gated Analytical Serving in ClickHouse

In plain terms, a dashboard must never show half of an update. If an export crashes after writing 60% of an endpoint's rows, a viewer could see a "trend" that is really just missing data. Release gating makes new results invisible until they are complete and verified, and then switches them on in one step.

In the target design (ADR-008 A12–A14; `docs/modules/phase4.md` §B), ClickHouse is a **disposable query projection**, never a compute engine for windows or burst scores:
1. **Per-endpoint revisions.** For each ready or corrected endpoint (scope, window end, width), the publisher writes one complete revision tagged with a deterministic revision ID and its pinned Gold snapshot.
2. **Count verification and release.** The publisher checks that the inserted row count equals the Gold revision exactly, and only then inserts one pointer row into the `releases` table.
3. **Atomic visibility.** Grafana reads only `released_*` views, which join each endpoint to its latest valid release. Partial inserts stay invisible and are cleaned up off-path.

This replaces the legacy whole-generation export (112–487 s per export *(context, pre-2026-12-12)*) with work proportional to the endpoints that changed.

```mermaid
flowchart LR
    GOLD[("Iceberg Gold on GCS<br/>pinned snapshot")]
    PUB["Serving publisher<br/>insert per-endpoint revision"]
    REV[("ClickHouse revision tables<br/>unpublished until verified")]
    CHK{"Row count equals<br/>Gold snapshot?"}
    REL[("releases table<br/>atomic visibility pointer")]
    VIEW["released_* views<br/>latest valid release per (scope, T, W)"]
    GR["Grafana dashboards<br/>read-only, no Gold logic"]
    GC["Off-path cleanup<br/>orphaned / superseded revisions"]
    GOLD --> PUB --> REV --> CHK
    CHK -- "Yes" --> REL --> VIEW --> GR
    CHK -- "No (crash / mismatch)" --> GC
    REV -. "orphans" .-> GC
```

*Fig. 8.1. Release-gated serving (revisions → releases → released views → Grafana). Source: `docs/modules/phase4.md` §B; ADR-008 A12–A14.*

**Status:** the serving layer for the current output contract is **Designed, not implemented**.

## 8.2 Analytical and Operational Dashboards in Grafana

Grafana dashboards **present precomputed Gold metrics and never redefine analytical logic**. Dashboard SQL contains no windowing, deduplication or burst formulas (`problem.md` §5).

| Component | Status (2026-12-14) | Level |
|---|---|---|
| Legacy analytical dashboard (A01–A07 panels over the legacy output contract) | Implemented for the legacy path; its live verification predates 2026-12-12 *(context only)* | Legacy only |
| Legacy operational dashboards (pipeline telemetry) | Implemented for the legacy path; no `t0`–`t8` timestamps for the incremental path | Legacy only |
| Release-gated ClickHouse serving | Specified (ADR-008 A13–A14; `phase4.md` §B) | **Designed** |
| Grafana dashboard over released views, with drill-down | Specified | **Designed** |
| Emerging-event replay demonstration (`problem.md` §8) | Needs ≥ 7 days of history (now available, §7.7) plus the serving layer | **Not verified** |

*Table 8.1. Serving and dashboard status. Source: interim report §4, §11.*

| Dashboard Query Suite (released views) | Concurrency | P50 | P95 (H6: ≤ 3 s) | P99 |
|---|---:|---|---|---|
| Top-*k* bursting themes (A07; 15m/1h/24h) | 2 sessions | `NOT_READY` | `NOT_READY` | `NOT_READY` |
| Country activity and HHI (A01, A05) | 2 sessions | `NOT_READY` | `NOT_READY` | `NOT_READY` |
| Event categories and media attention (A02, A04) | 2 sessions | `NOT_READY` | `NOT_READY` | `NOT_READY` |
| Document evidence drill-down | 2 sessions | `NOT_READY` | `NOT_READY` | `NOT_READY` |

*Table 8.2. Dashboard query latency against target hypothesis H6: `NOT_READY`, because the release-gated serving layer and its views are not implemented, so there is nothing to query. Source: `docs/planning/experiment_plan.md` (H6).*

## 8.3 Emerging-Event Replay Demonstration

The coursework asks for a demonstration in which an emerging event becomes visible on the dashboard during replay (`problem.md` §8). Ranking requires ≥ 7 valid prior same-time windows (§6.3). The 9-day cloud bootstrap now provides that history. Its ranked rows were queried after the evidence cut-off (Table 6.8). For the defense they were copied once into the legacy ClickHouse tables (scope `demo_m6g_9d_20261213g`: 41,173 windows; 28,125 baselines; 28,125 bursts) and shown in Grafana. This is a one-off projection: the release-gated serving layer, and a burst appearing *during* replay, are still not implemented.

> **Fig. 8.2 — screenshot placeholder (`NOT_READY`).** *A Grafana dashboard showing a real-data `RANKED` emerging theme during stream replay, with current count $x$, expected count $N\mu$, excess, burst score, source diversity and source-complete status. The legacy-table projection described above can provide a screenshot of a ranked 9-day burst. A screenshot taken during replay needs release-gated serving.*

## 8.4 Discussion

The evidence from 2026-12-12 to 2026-12-14 explains four central behaviors of the platform.

1. **Where cost actually lives.** Parsing and catalog commits are not the dominant cost (commit p95 1.03 s, §4.5). Cost is driven by four things:
   - GKG's byte concentration (≈ 97.8–97.9%, §1.3.2);
   - Silver payload duplication (3.6× for the two large tables, 3.72× for all four, Table 4.6);
   - full-width shuffles (82.87 GB for 96 slots, Table 7.11);
   - full-cadence output explosion (123.8 M window rows, Table 7.13).
2. **Accuracy-first optimization works when it removes redundant work.** The bulk canonicalization prototype, the thin Silver index, GKG field retention, lean persistence and natural cadence all kept **exact parity** (Tables 4.7, 7.12, 7.14). None of them used sketches or silent drops.
3. **Fail-closed controls hold under real cloud stress.** Across the following failures, the operation state machine, snapshot receipts, canonical ownership and pinned images halted work rather than commit partial state (Table 5.11):
   - evictions at `8 Gi` and `20 Gi`;
   - three heap out-of-memory failures;
   - a shared-Service defect;
   - three refused bootstrap attempts.
4. **The incremental path is correct and fault-tolerant, but bound by fixed costs.** Four live runs on GKE reached the same final state across topology, rate and a worker kill (Table 5.7). The kill cost 0 records and +51 s (Table 5.13), and the Gold driver resumed a frozen plan after a real crash (§5.12.1). Throughput is ample: the system kept up at 15× real rate. Freshness is not: fixed costs of 87–96 s per batch and ≥ 184 s per tick hold publish-to-Gold latency at 11–12 min, and they also explain the weak scale-out (S = 1.17) (§7.4, §7.6, §7.9). On the batch side, Silver scaled linearly from 2.73 GB to 11.07 GB (§7.7).

### 8.4.1 Correctness-over-Latency Trade-off Summary

Every shortcut below would have made the system faster or simpler. Each was rejected for the contract shown, and the table records what that cost and how performance was recovered without giving the contract up.

| Rejected Speed Shortcut | Correctness Contract Chosen Instead | Latency / Resource Cost Paid | Accuracy-Preserving Optimization That Recovered Performance |
|---|---|---|---|
| **Approximate distinct counts (HyperLogLog)** | Exact distinct counts via quarter-hour membership and the gap algorithm (§6.2) | Persist per-quarter membership: on 12 slots the quarter tables alone held 1,634,469 `occ` and 1,509,450 `evidence` rows [M] (Table 5.7). Full-cadence output reached 123.8 M window rows on 2 days [M] | Natural bootstrap cadence and sparse outputs: window rows 123.8 M → 7.2 M (−94.2%) with the watermark oracle 0/0 [M] (GKE, confounded with other changes; Table 7.14) |
| **Silent watermark drops of late data** | Late slots enter as corrections; changed quarters re-propagate to dependent endpoints and 28-day baselines (§5.4) | All analytical state persisted in Iceberg rather than in bounded stream state; one correction can dirty endpoints up to 28 days ahead. GKE cost [NM] | Recompute only the changed quarters `Q*`: matched an independent diff in 18/18 batches [M] (local, Table 5.6) |
| **Hash-only equality** (treat a payload fingerprint as proof) | The fingerprint only *indexes*; equality is proven on full typed values, re-derived from Bronze if needed (§4.3.2) | Extra Bronze reads for disputed or repeated keys; fail-closed on any collision | Thin Silver index with Bronze as payload evidence: −73.8% Silver bytes, −90.0% bulk shuffle, 0 row differences [M] (local, Tables 4.7, 7.14) |
| **Dual-sink / ClickHouse hot path** | One source of truth in Iceberg Gold; ClickHouse as a disposable, release-gated projection (§2.2.4, §8.1) | About one more catalog commit per publication (p95 1.03 s) [M]; serving still to be built | Per-endpoint revisions instead of whole-generation exports (legacy 112–487 s per export *(context)*): designed, not measured |
| **Pure Lambda (separate batch and speed code)** | One transformation codebase for both paths; full recomputation isolated in a periodic oracle (§2.2.1) | Oracle runtime moved off the freshness path, but still paid: 3,615 s of validation on the 2-day bootstrap; 1,983 s per endpoint for the sweep [M] | Natural cadence for the bootstrap; lean persistence (−24.5% runtime, S = 1.33 [D], local, Table 7.12) |
| **Exactly-once by assertion** (trust the checkpoint; skip receipts and owner checks) | Stage receipts, `UNRESOLVED` blocking, guarded owner release, frozen Gold plans (§5.5–5.6) | Fixed per-batch cost of 87–96 s and per-tick cost of ≥ 184 s [M], attributed to this commit work [H]. Each guard-refused attempt cost 58.6–61.3 s [M] | Scan-bounding fixes: receipt lookups 1.6–2.7 s per tick and ledger status under 0.01 s per call after the fix [M] (before/after [NM]; Table 2.2) |
| **Concurrent bootstrap and stream writers** | Serialized single writer and a create-only handoff record (§5.7) | The stream cannot start until the bootstrap finishes (406–483 s for 4 slots [M], Table 7.5) | Natural cadence shortens the bootstrap's Gold stage. The handoff harness proves parity (27/27 [M], local) |

*Table 8.3. Correctness-over-latency trade-offs: shortcuts rejected, contracts kept, costs paid, and performance recovered by removing redundant work. Every "recovered" entry passed an exact-parity check. Source: as cited per cell.*

## 8.5 Limitations and Unresolved Gaps

- **Incremental path on GKE.** Four runs on 8 real replayed slots (Tables 5.7, 7.5) leave these gaps:
  - no oracle on the GKE stream output (equality is shown only between runs);
  - n = 1 per live configuration;
  - 7 min of paced load instead of 30;
  - no stream-driver or publisher kill on GKE;
  - late-slot corrections not exercised on GKE.
- **Freshness.** The `p95 ≤ 120 s` SLO is **not met**: publish-to-Gold latency is 11–12 min at best. Detection (`t0`, `t1`) and serving (`t7`, `t8`) are not instrumented.
- **Window-size isolation.** E02 was isolated only locally, on the Gold stage (Table 7.8a; n = 3; 7 quarters). The GKE single-width run `h5-15m` is `NOT_RUN`.
- **Two-node quota.** The cluster has 4 executor cores, so scale-out to 4 or 8 workers is `NOT_RUN`. The 20–100 GB-in-120-s objective is infeasible on this cluster (≈ 140–700 vCPU [E]).
- **Workload scale.** The oracle-verified corpus is 2.73 GB. The largest processed corpus is 11.07 GB, with integrity checks but no oracle: 55% of the 20 GB lower bound.
- **Serving, dashboard and bursts.** Release-gated serving and the dashboard over released views are *Designed* only. Ranked bursts on the 9-day data were queried after the cut-off (Table 6.8) and shown through a one-off load into the legacy ClickHouse tables, not through release-gated serving.
- **Recovery protocol.** `UNRESOLVED` reconciliation is qualified locally on S3, not against GCS failure modes. The streaming Silver operation type has no qualified reconciliation path, and the driver incident needed a manual retirement (§5.12.1).
- **Storage.** The thin Silver layout is locally tested (n = 1) but not cloud-qualified with Kafka and the oracle. Locator partitioning is not implemented.
- **Documentation drift.** Stale repository statements are listed in Appendix E.

## 8.6 Conclusion and Future Work

This project designed, built and hardened a reproducible platform for global news analytics on GKE, GCS, Kafka, Spark, Apache Iceberg and PostgreSQL. ClickHouse and Grafana serving is designed but not yet built. The following are verified and fail closed:
- the storage foundation (8/8 checks; commit p95 1.03 s);
- create-only Bronze provenance (1,152 / 1,152 files);
- the exact analytical core;
- the 2-day historical bootstrap (oracle 0/0 across 15m/1h/24h).

The live incremental path now runs on GKE. It gives identical results across topology, rate and a worker failure, and recovers from a worker kill with no loss and no duplicates. The central trade-off held throughout: **correctness was never traded for speed, and every speedup came from removing redundant work at exact parity**. What remains is freshness, which is limited by fixed per-batch and per-tick costs, together with the serving layer that would make results visible.

**Priority path to full coursework completion:**
1. Run the oracle on the GKE stream output, and on the 9-day bootstrap.
2. Kill the stream driver and the publisher on GKE; repeat the worker kill (n ≥ 3).
3. Profile and reduce the per-batch (87–96 s) and per-tick (≥ 184 s) fixed costs, then rerun E01 at $r_{\text{ref}}$ for ≥ 30 min with `t0`–`t8` instrumentation. Every change remains bound by ADR-009 parity.
4. Rebuild the image with `BPRIME_GOLD_WIDTHS` and run the single-width E02 tiers on GKE (`h5-15m`), on a span of at least 24 h.
5. Implement release-gated serving and the dashboard, and capture Fig. 8.2.

**Future work (`problem.md` §7 stretch goals):**
- benchmark Flink against Spark Structured Streaming on identical slots;
- contrast transactional exactly-once sinks with the effectively-once design;
- evaluate bounded watermarks against full correction propagation under controlled lateness;
- add automated burst alerts, evaluated against curated real-world events.

---

# Appendices

## Appendix A. Rubric Evidence Matrix

| Criterion (Weight) | Coursework Requirement | Implementation | Strongest Evidence (≥ 2026-12-12) | Qualification Level | Remaining Gaps |
|---|---|---|---|---|---|
| **Architecture & streaming design (15%)**: Ch. 1 (5%), Ch. 2 (10%) | Distributed design combining history and live/replayed updates | Continuous slot-incremental Spark (ADR-008); create-only GCS Bronze; Kafka; Spark batch + Structured Streaming; Iceberg on GCS; ADR-009–012 | Iceberg-on-GCS 8/8 [M]; 2-day bootstrap oracle 0/0 [M]; bootstrap → handoff → stream → Gold driver executed on GKE in 4 runs [M] | **Cloud qualified** (storage, 2-day bootstrap); incremental path **executed on GKE** | Release-gated serving; freshness SLO |
| **Ingestion pipeline (15%)**: Ch. 3 | Automated retrieval and publication to Kafka | Acquisition, create-only Bronze, slot ledger, idempotent publisher with markers, replay feeder | 1,152 / 1,152 files registered with provenance [M]; 48/48 versions published and consumed in each of 4 GKE runs [M]; 4 parser rejects accounted for exactly [M] | Acquisition **Cloud qualified**; replay publication **executed on GKE** | `lastupdate` polling; gap recovery; per-tier publish rates (Table 3.5) |
| **Storage & data model (10%)**: Ch. 4 | Immutable raw, normalized Silver, aggregate Gold | Create-only Bronze; Iceberg merge-on-read Silver (thin index, GKG retention) and Gold (gap cells, sparse outputs) on GCS; PostgreSQL control plane | Iceberg-on-GCS 8/8, p95 1.03 s [M]; 2-day warehouse populated and oracle-checked [M]; thin layout −73.8% bytes [M] (local) | **Cloud qualified** (2-day); thin layout **Tested** (local) | E04 amplification sweep 1×/2×/5×/10× (`NOT_RUN`; measured 2-day/9-day layer sizes in Table 4.8); thin layout on cloud |
| **Streaming processing correctness (20%)**: Ch. 5A | Event time, windows, duplicates, late data, honest semantics | Semantic contract, receipts, consumed proof, periodic oracle V1–V7, handoff | Local: incremental vs. rebuild 42/42, handoff 27/27 [M]. GKE: 4 runs with 94,771 rows each, 48/48 consumed, lag 0, identical Gold row counts; 4-record gap explained [M] | Bootstrap **Cloud qualified**; streaming **Locally qualified** + **executed on GKE** with cross-run equality | Oracle on the GKE stream; late-slot correction on GKE; no exactly-once claim |
| **Analytics (10%)**: Ch. 6 | A01–A07; 15m/1h/24h; baseline; burst ranking | Gold core, gap cells, endpoint assembler, window-scoped quality, sparse outputs, natural cadence | Quality policy exact (145,257 / 211,116) [M] (local); replay 0/0 on 18 endpoints [M] (local); 2-day oracle 779,541 windows 0/0 [M] (GKE) | **Cloud qualified** (numerical parity, 2 days) | Ranked bursts queried post-cut-off (Table 6.8: 9,466 `RANKED`, all 15m, floor-driven scores); no oracle on the 9-day output |
| **Throughput & scalability (15%)**: Ch. 7 | E01 throughput, E02 window size, E03 scale-out, latency | Protocols E01–E04; replay feeder; 4 GKE live runs; 2 bootstrap spans | E01: keeps up at 15× real rate; 7.2× real time at maximum rate [D]. E03: S(2) = 1.17, E(2) = 58%, worker-seconds 1,161.8 vs. 1,991.5 [D]. E04: 3.92× Silver time for 4.06× bytes [D]; layer sizes 0.34× (Silver) and 0.28× (Gold) of compressed Bronze [M]. E02 (local, Gold-only): 80.7 / 90.1 / 93.3 s for 15m / 1h / 24h vs. 115.6 s for all three [M] | **Measured on GKE** (n = 1 live; 3 bootstrap repetitions) | SLO not met (11–12 min); 30-min tier; E02 on GKE (`h5-15m`) `NOT_RUN`; 4/8 workers `NOT_RUN` |
| **Fault tolerance & recovery (10%)**: Ch. 5B | Kill a worker/consumer; loss, duplicates, checkpoints, offsets, recovery time | Operation state machine, receipts, guarded ownership, checkpoints, frozen Gold plans | Worker-pod kill on GKE: 0 lost, 0 duplicate outputs, input re-read +11,560, batch committed once, re-registration 18.9 s, +51 s end to end [M]/[D]. Gold driver resume after a real crash [M]. Guards refused 3 unsafe bootstraps [M] | Worker failure **tested on GKE** (n = 1); application recovery **Locally qualified** | Stream-driver and publisher kills on GKE (`NOT_RUN`); qualified reconciliation for streaming operations |
| **Dashboard, report & presentation (5%)**: Ch. 8 | Dashboard, emerging-event demo, report | Legacy dashboards; release-gated serving and dashboard designed; this report | This report | **Partial** | Serving and dashboard implementation; Fig. 8.2; Table 8.2 (`NOT_READY`) |

*Table A.1. Rubric evidence matrix for `problem.md` §9 (through 2026-12-14). All eight criteria are covered. Source: `problem.md` §9; Chapters 1–8.*

## Appendix B. Architecture Decision Record Catalogue

| ADR | Title | Date | Status (2026-12-14) | Relationships |
|---|---|---|---|---|
| ADR-001 | Spark hybrid working architecture baseline | 2026-11-09 | Accepted | Refined by ADR-008 |
| ADR-002 | Application append-only Bronze (SeaweedFS) | 2026-11-21 | Accepted; superseded for new deployments by ADR-005 | Legacy Bronze only |
| ADR-003 | Kubernetes deployment with frozen epochs | 2026-12-09 | Superseded as processing model by ADR-008 | Deployment facts still in force |
| ADR-004 | Source-row accounting, GKG identity, verification V1–V7 | 2026-12-09 | Accepted; amended by ADR-008 and ADR-010 (V2) | Identities unchanged |
| ADR-005 | Bronze archives and manifests on GCS | 2026-12-10 | Accepted (2026-12-11, via ADR-008) | Supersedes ADR-002 for new deployments |
| ADR-006 | True incremental Gold computation | 2026-12-10 | Option A accepted (legacy); B–D superseded by ADR-008 | Replaced by gap cells and endpoint revisions |
| ADR-007 | Window-scoped Gold quality | 2026-12-11 | Accepted (via ADR-008 A11) | Slot attribution of rejects disclosed as an assumption |
| ADR-008 | Continuous slot-incremental Spark (A1–A20) | 2026-12-11 | Accepted target | Refines 001; supersedes 003, 006 B–D; amends 004, 005, 007 |
| ADR-009 | Accuracy first; performance from removing redundant work | 2026-12-12 | Principle accepted; O1 for experimental replay; O2–O3 proposed; O4 resolved by ADR-010 | Governs every optimization gate |
| ADR-010 | Thin Silver observation index; Bronze is payload evidence | 2026-12-13 | Accepted; implemented, not qualified | Resolves ADR-009 O4; amends ADR-004 V2 |
| ADR-011 | Canonical GKG field retention (14 of 27) | 2026-12-13 | Accepted; implemented, not qualified | Builds on ADR-010 |
| ADR-012 | Natural output cadence for the historical bootstrap | 2026-12-13 | Accepted; implemented, not qualified (exercised by the 2-day and 9-day cloud bootstraps) | Quarter tables stay 96/day; live path stays full cadence |

*Table B.1. ADR catalogue. Source: `docs/architecture/adr/README.md`.*

## Appendix C. Reproduction Guide, Run Identifiers, and Evidence Locations

| Evidence Package | Date | Primary Record / Artifact Path | Code Revision / Image |
|---|---|---|---|
| Cloud acquisition, freeze, first 2-day attempts | 2026-12-12 | `docs/report/project_report.md` §3.2, §7, §10; `.local-data/m6-cloud-20261212/` | Commit `6265935`; `sha256:1574a0d4…60e4` |
| Iceberg-on-GCS storage qualification (gate X1) | 2026-12-12 | `docs/verification/x1_gcs_qualification.md` | Commit `1c60b65` |
| Analytical core real-data checks, gap-cell oracle tests, replay profiling | 2026-12-12 | `docs/verification/m1_qualification.md`, `x3_local_qualification.md`, `e2e_performance_assessment.md` | Commit `16b4ae4` |
| Bulk Silver prototype and amplification | 2026-12-12 | `docs/verification/bulk_silver_assessment.md` §6 | Local prototype |
| Local incremental Kafka path (28/28; later 42/42) | 2026-12-12 / 14 | `docs/verification/m3_local_incremental_qualification.md` | Commit `6265935` (28/28); later revisions per the verification record |
| Local handoff harness (27/27) | 2026-12-14 | `docs/verification/m6_local_handoff_qualification.md` | Commit `42566af` |
| Thin Silver index and GKG retention | 2026-12-13 | `docs/verification/silver_thin_index.md`; `.local-data/silver-thin-20261213/` | Branch `silver-thin-index` |
| Cloud bootstrap attempts d, e, f | 2026-12-13 | `docs/verification/m6_bootstrap_qualification.md` §12–14; `.local-data/m6-cloud-{d,e,f}/run/` | Commit `da5315e`; `sha256:b2730b4e…8965` |
| 9-day cloud bootstrap (attempt g) | 2026-12-13 | `.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log`, `jobs/freeze.result.json`, `run/observer.log` (no separate verification record) | Commit `da5315e`; `sha256:b2730b4e…8965` |
| GKE incremental-path campaign | 2026-12-14 | `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `run/run1/`, `run/run2/`, `run/h3/`, `run/h4/`, `run/h6/`; `run/samples.jsonl`, `run/samples-h3-h6.jsonl` | Commit `79c988c`; `sha256:d803a24f…5f26`; artifact `fe7528e8…` |

*Table C.1. Evidence packages.*

| Descriptive Name in This Report | Raw Run ID | Key Identifiers | Evidence Folder |
|---|---|---|---|
| First / second 2-day attempts | attempts 1, 2 | bootstrap `m6_2d_20261212a` | `.local-data/m6-cloud-20261212/` |
| Silver heap-OOM attempt | attempt d | image tag `bprime-m6-20261213b` | `.local-data/m6-cloud-d/` |
| Full-cadence attempt | attempt e | image tag `bprime-m6-20261213c` | `.local-data/m6-cloud-e/` |
| 2-day oracle-verified bootstrap | attempt f | bootstrap `m6_2d_20261213f`; image tag `bprime-m6-20261213d` | `.local-data/m6-cloud-f/` |
| 9-day cloud bootstrap | attempt g (`m6-cloud-g`) | bootstrap `m6_9d_20261213g`; Gold namespace `m6g_9d_20261213g` | `.local-data/m6-cloud-g/` |
| Driver crash-recovery incident (first live run) | `run1` | stream `m6h-stream-20261214`; retired operation `61389794…` | `.local-data/m6-cloud-h/run/run1/` |
| 2-worker max-rate baseline | `h-run2` (h2) | bootstrap `m6_4s_20261214h2`; ledger `m6h2-ledger-20261214` | `run/run2/` |
| 1-worker scale-out run | `h3-1w` (h3) | bootstrap `m6_4s_20261214h3` | `run/h3/` |
| Worker-pod termination test | `h4-fault` (h4) | bootstrap `m6_4s_20261214h4`; fault log `65-fault.log` | `run/h4/` |
| Single-width (15-minute) run | `h5-15m` | — | **Skipped on GKE** (`NOT_RUN`: deployed image has no width selector). Local Gold-only substitute: `BPRIME_GOLD_WIDTHS` runs, `.local-data/m6-cloud-h/run/e02/` (Table 7.8a) |
| Paced-rate throughput run | `h6-paced` (h6) | bootstrap `m6_4s_20261214h6` | `run/h6/` |
| Scan-bounding fixes | "Step-3" | commit `79c988c` | — |

*Table C.2. Mapping from descriptive run names to raw identifiers. The bootstrap selection for all 2026-12-14 runs is `m6_4s_20261211h` and the replay selection is `m6_8r_20261211h`; per-run ledger and stream IDs follow the pattern `m6hN-ledger-20261214` / `m6hN-stream-20261214`.*

**Reproducing a GKE live run (2026-12-14).**
1. Each run is a fresh, isolated set of identifiers (bootstrap, ledger, stream, Silver and Gold namespaces), selected by an env file (`.local-data/m6-cloud-h/h2.env`, `h3.env`, `h4.env`, `h6.env`).
2. `.local-data/m6-cloud-h/run.sh` drives the steps `freeze → bootstrap → handoff → live → feed → collect`.
3. `gate.sh` checks on the Spark master that both applications hold their executors before the feeder starts.
4. `stop-when-done.sh` stops both live pods once the Gold clock reaches 15:00 with 0 pending.
5. In the termination test, `fault.sh` deletes the worker pod once stream batch 0 has committed.

Checkpoints and Spark event logs live on the pods' scratch volume: these runs are experiments, not a service.

## Appendix D. Glossary of Internal Identifiers

| Internal Identifier | Term Used in This Report |
|---|---|
| `B′` | Continuous slot-incremental Spark architecture (ADR-008) |
| `M1` … `M7` (one digit) | Migration milestones: analytical core · storage qualification · ingest and markers · continuous Silver · serving · historical bootstrap and handoff · qualification and cutover |
| `M01` … `M10` (two digits) | Module responsibilities (`docs/architecture/component_responsibilities.md`) |
| `M3/M4` | Incremental streaming path |
| `M6` | Historical bootstrap (and handoff) |
| `X1` | Iceberg-on-GCS storage qualification gate |
| `X3` | Either the gap-algorithm oracle tests (local) or the 96-slot GKE Silver build; always named explicitly |
| `A01`–`A07` | Mandatory metric IDs |
| `A1`–`A20` | ADR-008 decision register (always prefixed "ADR-008") |
| `m04-v1` / `m04-v2`, `gkg-v2` | Silver identity policies; composite GKG key |
| `m05-v1` / `m05-v2` / `m05-v3` | Global quality / window-scoped quality / sparse output contract |
| `SRI`, `row_id`, `business_key`, `payload_hash` | Source-row identity; occurrence identity; canonical key; payload fingerprint (index only) |
| `Q*` | Set of quarter-hour buckets changed by a Silver batch |
| `E01`–`E04`, `FR` | Experiments: throughput, window size, scale-out, data volume; failure and recovery |
| `H1`–`H7` | Target hypotheses (distinct from the `[H]` value label) |
| `t0`–`t8` | Latency timestamps |
| `O1` (ADR-009) | Lean Gold persistence |
| Run IDs (`run1`, `h-run2`, `h3`, `h4-fault`, `h5-15m`, `h6-paced`, attempts 1–2, d–g) | See Table C.2 |

*Table D.1. Identifier glossary. Source: `docs/report_final/00_outline_and_conventions.md` §2.*

| Collision | Resolution |
|---|---|
| `M06` (module) vs. `M6` (milestone) | Neither is written bare; role names are used |
| `M09` (telemetry) vs. `M09` (experiment programme) | Written as "telemetry" or "experiment programme" |
| `X3` (two meanings) | Always named explicitly |
| `A01`–`A07` vs. ADR-008 `A1`–`A20` | Metrics keep two digits; decisions carry the ADR prefix |
| Legacy "Experiment 4" (failure) vs. `E04` (data volume) | "FR experiment" vs. "data-volume experiment (E04)" |
| `O1` (ADR-009) vs. `O1` (experiment plan) | Always prefixed with the source |
| `H1`–`H7` vs. `[H]` | `[H]` is reserved for the value label |

*Table D.2. Identifier collisions and their resolution.*

## Appendix E. Known Documentation Conflicts

These stale or conflicting statements exist in repository documents. They are recorded for transparency and were **not** modified.

| Document | Stale or Conflicting Statement | Why It Is Stale | Proposed Minimal Correction |
|---|---|---|---|
| `GOALS.md` §3 | ADR-008 "not yet implemented" | Milestones through the incremental path are committed and executed on GKE | "Partially implemented; executed on GKE; not end-to-end qualified" |
| `GOALS.md` §5 | "Current boundary: local qualification" | GKE foundation, 2-day bootstrap and live incremental runs exist | Update the boundary |
| `docs/architecture/adr/ADR-008-*.md` | "Implementation has not started" (2026-12-11) | Superseded by later commits and verification records | Add a dated historical note (without editing accepted decision text) |
| `docs/README.md` status table | Legacy image and "M3–M6 not implemented" | Contradicts later deployments | Refresh the deployment row |
| `docs/verification/m6_bootstrap_qualification.md` §6, §8 | `20 Gi` scratch stated as sufficient; single-process cloud freeze | The renderer reverted scratch to `8 Gi` on image update; the freeze needed a two-Job identity split | Sync the rendered default; note the deviation |
| `docs/operations/telemetry.md` vs. roadmap | Two meanings of `M09` | Naming conflict | Assign distinct module IDs |
| `docs/report/project_report.md` §3.2 | 576 new + 582 previously registered = 1,158, not the 1,152-file selection | Six registrations not itemized | Itemize the six extra registrations (§3.2) |

*Table E.1. Documentation conflicts (proposed corrections, not applied). Source: interim report Appendix C; this report.*

*End of report.*
