# Global News Event Stream Analytics with GDELT

**IT4931 — Big Data Storage and Processing · Final Project Report**

| | |
|---|---|
| **Project** | Global News Event Stream Analytics with GDELT |
| **Course** | IT4931 |
| **Report date** | 2026-12-14 |
| **Code revision** | commit `79c988c` (GKE live experiments) |
| **Repository** | https://github.com/tccvip/GDELT_stream_analytics |
| **Code and evidence** | All revisions, image digests, run identifiers and evidence locations: Appendix B |

### Team Contributions

| Member | Student ID | Primary Responsibilities | Report Chapters Owned | Share of Work |
|---|---|---|---|---:|
| Tang Tran Manh Hung | 20230037 | architecture, ingestion, storage | Ch. 1–3 | 33.3% |
| Mai Le Phu Quang | 20230058 | analytics, streaming correctness, recovery | Ch. 4–5 | 33.3% |
| Truong Cong Canh | 20230017 | experiments, serving, dashboard | Ch. 6–7 | 33.3% |

---

## Table of Contents

- [AI Tool Usage Disclosure](#ai-tool-usage-disclosure)
- [Executive Summary](#executive-summary)
- [Chapter 1. Problem Framing, Requirements, and GDELT Empirical Profile](#chapter-1-problem-framing-requirements-and-gdelt-empirical-profile)
- [Chapter 2. System Architecture and Design Trade-offs](#chapter-2-system-architecture-and-design-trade-offs)
- [Chapter 3. End-to-End Data Contracts and Layered Storage](#chapter-3-end-to-end-data-contracts-and-layered-storage)
- [Chapter 4. Windowed Analytics and Exact Burst Detection](#chapter-4-windowed-analytics-and-exact-burst-detection)
- [Chapter 5. Streaming Semantics, Correctness, and Fault Tolerance](#chapter-5-streaming-semantics-correctness-and-fault-tolerance)
- [Chapter 6. Experimental Evaluation and Bottleneck Analysis](#chapter-6-experimental-evaluation-and-bottleneck-analysis)
- [Chapter 7. Serving, Trade-off Synthesis, and Conclusion](#chapter-7-serving-trade-off-synthesis-and-conclusion)
- [Appendix A. Rubric Evidence Matrix](#appendix-a-rubric-evidence-matrix)
- [Appendix B. Reproducibility, Run Identifiers, and Local Verification](#appendix-b-reproducibility-run-identifiers-and-local-verification)

---

## AI Tool Usage Disclosure

The team used the AI tools below. Each row states where the tool contributed and how the team verified that contribution.

| AI Tool | Location / Artifacts | Purpose | Team Verification |
|---|---|---|---|
| Claude Code (Anthropic, Claude Opus model) | This report and its LaTeX version; defense slides; operations runbook and demo guide; the opt-in window-width selector and its unit tests; the GKE live experiments and the 9-day demo data load; read-only layer-size and burst queries; the local window-size benchmark | Writing and editing assistance, code implementation, experiment execution and evidence collection, all under the team's direction and explicit approval | Reviewed all diffs, unit tests, and GKE job logs; cross-checked every reported metric against raw run artifacts in Appendix B; verified text and numerical parity during Markdown-to-LaTeX conversion |
| Gemini (Google) | Report structure, outline review, and editorial refactoring of this report | Mock rubric grading against `problem.md` §9; identifying redundant sections and missing structural pillars (the four-tier data-contract framing, compressed vs. uncompressed volume clarity, and plain-English intuitions); drafting refactoring and LaTeX formatting prompts | Reviewed all structural recommendations, explicitly approved the 7-chapter outline and scope decisions, and verified that condensation introduced no fabricated or altered numbers |
| OpenAI Codex | Earlier repository modules, architecture decision records (ADRs), and local verification scripts | Boilerplate generation, refactoring, and test scaffolding during earlier implementation milestones | Inspected code and ADR semantics against coursework requirements, executed local test suites, and validated cloud behavior on GKE |

All GKE cloud runs were authorized by the team and executed on the team's own GKE project, some of them by Claude Code under the team's explicit approval, and every reported number traces to the raw run artifacts listed in Appendix B. The team has reviewed the final code and report and takes full responsibility for them.

---

## Executive Summary

**Thesis: data contracts first; latency optimization strictly through redundant-work elimination.**

The platform answers one question about global news: *which topics increased most strongly in the latest window relative to historical behavior?* Before optimizing anything, we fixed explicit contracts at every layer:
- every source row accounted for;
- deterministic identities;
- create-only raw storage;
- receipted, atomic table commits;
- a single serialized writer.

Every control fails closed. Performance was then recovered only by removing work that the contracts proved redundant, and each such change had to match an independent reference at exact (0/0) parity. No change was accepted on an approximation.

**System.** GDELT 2.0 (Events, Mentions, GKG) flows into create-only Bronze on Google Cloud Storage (GCS), then through Kafka and Spark (batch and Structured Streaming) into Apache Iceberg Silver and Gold, with PostgreSQL as the control plane. One transformation codebase serves two paths:
- a **historical bootstrap** that reads Bronze directly;
- a **live path** that takes over at a fixed watermark through a serialized handoff.

Distinct counts over 15-minute, 1-hour and 24-hour sliding windows are exact, computed with a gap algorithm over quarter-hour cells. Everything runs on Google Kubernetes Engine (GKE) with two independent worker nodes.

**Headline findings (measured on GKE unless stated).**
1. **Exact at cloud scale.** A 2-day bootstrap (2.73 GB compressed; 8.75 GB uncompressed) matched the reference oracle with 0/0 differences across 779,541 window rows and all three widths. A 9-day bootstrap (11.07 GB compressed; 35.55 GB of uncompressed TSV) passed every integrity check, without an oracle run, and produced the first ranked bursts on real data.
2. **Repeatable live streaming.** Four live runs varied workers, input rate and an injected fault. All four converged to the same 94,771 Silver rows and identical row counts in all eight Gold tables, with zero final Kafka lag.
3. **Fault tolerant.** Killing a Spark worker mid-batch lost no records and produced no duplicate outputs, even though Spark re-read 11,560 input rows. *Execution* was at-least-once; the *resulting state* was effectively-once.
4. **Throughput headroom, freshness shortfall.** The live path kept up with 15× the real GDELT rate, yet publish-to-Gold latency is 11–12 minutes against a 120 s objective, and scale-out is sub-linear (S(2) = 1.17). Both have one cause: fixed per-batch and per-publication coordination cost.
5. **Optimization without approximation.** Every change below passed exact parity:
   - natural output cadence: window rows 123.8 M → 7.2 M (GKE);
   - thin Silver index: −73.8% Silver bytes and −90.0% bulk shuffle (local);
   - selective GKG retention: −77.9% canonical GKG bytes (local);
   - lean Gold persistence: −24.5% runtime (local).

**Key limitations.**
- The 120 s freshness objective is not met, and end-to-end latency percentiles are not yet instrumented.
- No oracle has been run on the GKE stream output or on the 9-day bootstrap. Only a worker kill was injected on GKE (n = 1).
- Release-gated serving is designed but not built. Scale is bounded by a 2-node quota. The largest corpus is 11.07 GB of compressed archives, 55% of the 20 GB lower bound on that basis; its 35.55 GB of uncompressed TSV, decompressed and parsed by Spark, lies within the 20–100 GB range, but it has no oracle comparison.

---

# Chapter 1. Problem Framing, Requirements, and GDELT Empirical Profile

## 1.1 Business Question and Interpretive Boundaries

Media analysts need to tell a **genuine surge in attention** apart from routine fluctuation in publication volume. The coursework asks how a distributed streaming platform can find emerging events and shifts in news attention with low latency and correct recovery. Our operational question is: **"Which topics increased most strongly in the latest window relative to historical behavior?"**

Two boundaries frame every result:
- **Attention is not severity.** Syndication, machine translation and extraction artifacts can all create spurious bursts.
- **There are no ground-truth event labels.** We therefore evaluate the *numerical correctness* of each metric against an independent reference oracle, not detection precision or recall.

## 1.2 Four-Axis Requirements Framework

The assignment suggests a reference stack but does not mandate it. We fixed four requirement axes first and judged every technology choice against them.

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

*Fig. 1.1. The four requirement axes and their architectural consequences.*

| Axis | Requirement | Design Consequence |
|---|---|---|
| **1. Freshness** | Source-ready-to-dashboard latency, p95 ≤ 120 s, per window width. This is a project objective; the coursework sets no numeric SLA | 120 s is 7.5× shorter than GDELT's 15-minute slot interval, so per-update work must scale with new slots, not accumulated history |
| **2. 28-day baseline** | Compare endpoint `T` with same-width windows at `T − k·24h`, `k = 1…28`. Ranking needs ≥ 7 valid prior windows, `x ≥ 10` and excess ≥ 5. No future leakage | A full 24 h baseline needs 29 days of data, about 39.6 GB compressed (estimated). History must live in durable object storage, not in broker retention |
| **3. Exact sliding queries** | Half-open windows `[T − W, T)`, `W ∈ {15 min, 1 h, 24 h}`, sliding every 15 minutes; **exact** distinct counts | Distinct counts are not additive over time (§4.2). Per-quarter membership must be stored and affected windows recomputed; approximate sketches were rejected |
| **4. Reproducible recovery** | Bronze keeps source bytes verbatim. Killing a worker or consumer must be quantified for loss, duplicates, checkpoints, offsets and recovery time. No exactly-once claim from checkpointing alone. Late data enters as corrections | Deterministic identities, commit receipts, durable checkpoints and a periodic reference oracle |

*Table 1.1. Requirement axes and their design consequences.*

**Governing principle.** Correctness is never traded for speed. An optimization is accepted only with all three of:
1. oracle equivalence;
2. a map of where any displaced guarantee now lives;
3. before/after measurements on identical real data.

## 1.3 GDELT 2.0 Profile and Empirical Anomalies

The coursework requires Events; Mentions and the Global Knowledge Graph (GKG) are optional. We use all three, because the theme, burst and media-attention metrics depend on GKG and Mentions.

| Dataset | Content | Columns | Canonical Key | Event Time |
|---|---|---:|---|---|
| Events | Machine-extracted events (actors, actions, locations) | 61 | `GLOBALEVENTID` | `DATEADDED` |
| Mentions | Event-to-article links | 16 | Fingerprint of all typed fields | Mention timestamp |
| GKG 2.1 | Document themes, persons, organizations, locations | 27 | `(GKGRECORDID, collection, DocumentIdentifier)` | `V2.1DATE` |

*Table 1.2. GDELT 2.0 datasets. Each has an English (main) and a machine-translated (translingual) feed. The six feeds each publish one ZIP-compressed TSV every 15 minutes, which together form one **slot**.*

| Feed | Files | Compressed MB | Share |
|---|---:|---:|---:|
| Events main / translingual | 192 / 192 | 14.5 / 11.4 | 0.53% / 0.42% |
| Mentions main / translingual | 192 / 192 | 19.4 / 15.1 | 0.71% / 0.55% |
| GKG main / translingual | 192 / 192 | 903.8 / 1,764.4 | 33.12% / 64.66% |
| **Total (2 days, 192 slots)** | **1,152** | **2,728.66 (2,728,659,131 B)** | **100%** |

*Table 1.3. Measured compressed volume of the two-day cloud window (2026-12-10 → 12-12 UTC): 14.21 MB per slot.*

**GKG dominates.** GKG holds about 97.8% of compressed bytes, and its translingual feed alone is 1.95× the main feed. Uncompressed, the two days measure 8.749 GB (3.21×). Each GKG document also emits many labels, so (label, document) pairs far outnumber documents.

**Three empirical anomalies shaped our data contracts.** They come from a 32-slot audit:
- **Silent ID collisions.** Translingual `GKGRECORDID` serial numbers reset after about 2,870 records, producing **4,341 reused IDs**. Keyed on that ID alone, 8.3% of GKG documents would silently vanish. This motivated the composite GKG key (§3.4).
- **Malformed rows.** Translingual GKG contained 44 `INVALID_UTF8` and 90 `INVALID_COLUMN_COUNT` rows in 8 of 32 files. A pipeline that skips such lines cannot tell a rejected row from a lost one. This motivated exact source-row accounting (§3.2).
- **Clean keys elsewhere.** Events had 0 key collisions in 61,274 records; Mentions had only exact duplicates (6 of 130,621). The identity problem is specific to GKG.

## 1.4 Workload Sizing and Scope

| Compressed Volume | Slots | GDELT Days | Status |
|---|---:|---:|---|
| 2.73 GB (oracle-verified cloud set) | 192 | 2 | Measured |
| 11.07 GB (largest processed corpus, 9-day bootstrap) | 864 | 9 | Measured |
| 20 GB | ≈ 1,407 | ≈ 14.7 | Estimated |
| ≈ 39.6 GB (full 28-day baseline for 24 h windows) | 2,784 | 29 | Estimated |
| 100 GB | ≈ 7,037 | ≈ 73.3 | Estimated |

*Table 1.4. Compressed volume targets mapped to slots and days, at the measured two-day density of 14.21 MB per slot. Measured uncompressed sizes: 8.749 GB (2 days) and 35.545 GB (9 days), a 3.21× expansion (Table 3.6).*

The coursework asks for about 20–100 GB processed where feasible, and our requirements ask for compressed and expanded input to be reported separately. Our largest processed corpus, the 9-day bootstrap, measures differently on the two bases:
- **Compressed ZIP archives:** 11.07 GB, which is 55% of the 20 GB lower bound.
- **Uncompressed TSV:** 35.55 GB (3.21× expansion), all of which Spark decompressed and parsed row by row. On this expanded basis the processed workload lies within the 20–100 GB range.

We do not claim to have reached 20 GB compressed. The 9-day run passed every integrity check but has no oracle comparison. Measured constraints, not preference, kept the compressed corpus at this size:
- **Scratch.** Early 2-day attempts were evicted at `8 Gi` and again at `20 Gi`, and the 9-day run reached about 14 GiB of `20 Gi` scratch with both CPUs saturated.
- **Quota.** The GKE trial quota allows two `e2-standard-4` nodes, or 4 executor cores in total.
- **Compute.** Processing 20–100 GB in 120 s would need an estimated 140–700 vCPU.

Volume was never inflated by duplicating files or shifting timestamps.

---

# Chapter 2. System Architecture and Design Trade-offs

## 2.1 Continuous Slot-Incremental Spark

Two processing paths share **one transformation codebase**, which covers normalization, key-scoped canonicalization, quarter-hour cells, the gap algorithm and endpoint assembly. Both paths write the same Silver and Gold tables:
- **Historical bootstrap:** Bronze on GCS → a Spark batch application → Iceberg Silver and Gold. It **bypasses Kafka**.
- **Live path:** Bronze → publisher → Kafka → one long-running Spark Structured Streaming application (Silver) → a separate Gold driver (Gold) → ClickHouse → Grafana.

Canonical writes are **serialized**: one writer per domain, and the bootstrap must finish before streaming starts.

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

*Fig. 2.1. End-to-end architecture. Solid lines are data flow; dashed lines are control and verification flow.*

| Component | Role | Boundary |
|---|---|---|
| GCS | Object store for Bronze, Silver and Gold | Iceberg on GCS cloud-qualified (§3.5) |
| Kafka | Incremental transport and replay buffer | **Not** the historical archive |
| Spark batch + Structured Streaming | One engine for historical and live paths | No second engine |
| Apache Iceberg | Table format: snapshots, atomic per-table commits, merge-on-read | Catalog in PostgreSQL |
| PostgreSQL | Control plane: catalog, slot ledger, operation state machine, write ownership | Completeness evidence, not analytical truth |
| ClickHouse | Serving projection: per-endpoint revisions, release gating | Contains no Gold logic |
| Grafana | Analytical and operational dashboards | Reads released views; never redefines metrics |

*Table 2.1. Component roles.*

**As deployed on GKE**, the live path is three Kubernetes Jobs run in sequence:
1. **The bootstrap** over `[start, W)`.
2. **A create-only handoff record** that pins `W` and the per-partition Kafka end offsets.
3. **The stream and the Gold driver**, as two independent Spark applications, so a Gold failure never stops Silver ingestion. Each Gold tick either resumes an unfinished **frozen plan** or freezes a new one. A plan pins the Silver snapshots, the event-time clock and a presence object, so a retried tick recomputes exactly the same result.

For the experiments, incremental Gold publications also used lean persistence. This is an experiment setting, recorded in every manifest, not the production default.

## 2.2 Latency–Cost–Correctness Trade-offs

Correctness is a hard constraint: an alternative that violates it is rejected, whatever it gains in latency or cost.

| Candidate | Latency | Cost | Correctness | Decision |
|---|---|---|---|---|
| Cumulative frozen epochs (legacy) | ✗ Work grows with history; freeze → activation 906 s | ✗ Rebuilds Silver and all Gold every epoch | ✓ | Superseded |
| Pure Lambda | ✓ Fast speed layer possible | ✗ Two analytical codebases | ✗ Double counting or loss at the cutoff | Rejected |
| Pure Kappa through Kafka | ✓ | ✗ ≈ 40 GB of retention just for baselines | ⚠ History tied to broker retention | Rejected for history |
| Flink replacing Spark | ≈ No demonstrated benefit at a 15-min cadence | ✗ Full rewrite | ≈ | Rejected |
| Dual-sink / ClickHouse hot path | ✓ Saves about one Iceberg commit | ✗ Duplicated logic | ✗ Second source of truth for corrections | Rejected |
| Window computation in ClickHouse | ≈ | ✗ Gold logic split across engines | ✗ Outside oracle coverage | Rejected |
| **Continuous slot-incremental Spark (chosen)** | Work ∝ new slots; objective **not met** (§6.2) | One engine, one codebase | ✓ Deterministic identities, recomputation, periodic oracle | **Accepted** |

*Table 2.2. Architectural alternatives. ✓ satisfies · ✗ violates · ≈ neutral · ⚠ risk.*

- **Pure Lambda fails on distinct counts.** Merging a batch layer and a speed layer needs a clean cutoff `T`. A document seen on both sides of `T` (late arrival, republished file, translingual lag) is counted twice if the layers are summed, or lost if excluded from both. A correct merge would have to work on raw membership, which is effectively a third layer. We keep Lambda's real virtue, reproducible recomputation from immutable raw data, by isolating full recomputation in a periodic oracle.
- **Pure Kappa confuses a buffer with an archive.** About 39.6 GB of baseline history, times the replication factor, would duplicate data already held in create-only, checksummed Bronze. Kafka retention is a setting that can truncate history. The bootstrap therefore reads Bronze directly, and Kafka throughput and offset recovery must be proven on the live path.
- **Flink would not touch the bottleneck.** The measured limit is per-batch commit and coordination work (§6.4), not trigger latency; legacy Spark trigger overhead was 1–3 s. One engine for bootstrap, oracle and streaming lowers cost and correctness risk. We do not claim Spark is faster than Flink.
- **No Gold logic in ClickHouse.** A late slot rewrites cells, endpoints and baselines up to 28 days ahead. Mirroring that in a second engine would create a second source of truth outside oracle coverage, and dashboards must present results rather than define them.

**Legacy motivation.** The earlier frozen-epoch design rebuilt Silver and all Gold every epoch, so its per-batch Gold time grew from 45 s to 149 s as data accumulated. Its global quality rule meant one bad row anywhere invalidated every window, so bursts could never rank.

## 2.3 Evidentiary Scope and GKE Topology

| Dimension | (1) Historical Bootstrap | (2) Live Streaming via Kafka |
|---|---|---|
| Engine and input | Spark batch over a frozen Bronze inventory for `[start, W)` | Structured Streaming (Silver) + Gold driver over Kafka |
| Gold output cadence | **Natural:** 15m every quarter, 1h at `:00`, 24h at `00:00` | **Full:** all three widths at every 15-min endpoint |
| Can demonstrate | Batch correctness against the oracle; bulk throughput; staged recovery | Streaming correctness; offsets and checkpoints; latency; Kafka lag; worker and driver failures |
| Cannot demonstrate | Kafka throughput, offset recovery, streaming latency, the stream-kill experiment | Bulk bootstrap throughput |

*Table 2.3. What each path can prove. A bootstrap success is never used as evidence of streaming behavior.*

GKE runs in `us-central1-a` with two independent `e2-standard-4` nodes. Pod anti-affinity pins one Spark worker to each node, which satisfies the independent-node condition for scale-out.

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

*Fig. 2.2. GKE deployment topology.*

| Item | Configuration |
|---|---|
| Spark Standalone | 1 master and 2 anti-affine workers. Each worker has 2 cores and 4 GiB Spark memory in an 8 GiB container, with a `20 Gi` scratch limit |
| Live applications | The stream and the Gold driver are independent applications with 1-core, 1.5 GiB executors, using 2 cores each on 2 workers or 1 core each on 1 worker |
| Concurrent drivers | Only the stream driver is selected by the shared driver Service; every other driver advertises its pod IP (§5.4) |
| Images and identity | Digest-pinned images (Python 3.14.4, Java 17.0.21, PySpark 4.1.3); Workload Identity with no static keys |

*Table 2.4. GKE deployment configuration.*

---

# Chapter 3. End-to-End Data Contracts and Layered Storage

## 3.1 Four-Tier Data Contract Framework

Correctness in this system rests on four layers of contracts. Each tier assumes the one below it holds:
- you cannot deduplicate rows (Tier 2) unless every row is accounted for (Tier 1);
- you cannot compute an exact window (Tier 3) unless identities are stable;
- no result may become visible (Tier 4) until all of it is committed.

| Tier | Contract | Enforced By | Evidence on GKE | Where |
|---|---|---|---|---|
| **1. Accounting** | Every source row has exactly one disposition: `T = ACCEPTED + TYPED_REJECT + PARSER_REJECT`. A version is `CONSUMED` only after a content proof | Publisher markers, completion-time checks, slot ledger | 1,152 / 1,152 and 5,184 / 5,184 versions pass; the 94,775 → 94,771 live gap is fully explained | §3.2–3.3, §5.3 |
| **2. Identity** | Deterministic occurrence identity (`row_id`) and canonical keys, including the composite GKG key. A hash may locate candidates but never proves equality | Silver deduplication, key-scoped canonicalization, Bronze re-derivation | 0 duplicate canonical keys in both bootstraps; 11,560 re-read rows produced 0 duplicates | §3.4, §5.4 |
| **3. Temporal and quality** | Event time only; half-open windows; late data as corrections, never drops; quality judged per window | Quarter-hour cells, gap algorithm, window-scoped quality policy | 2-day oracle 0/0 across all three widths | Ch. 4, §5.1 |
| **4. Commit and serving** | Atomic receipted commits; uncertain commits block all writers; frozen Gold plans; nothing visible before release | Iceberg pointer swap, PostgreSQL receipts and state machine, Gold driver, release rows | Iceberg on GCS 8/8; a crashed Gold driver resumed its exact plan; serving designed only | §3.5, §5.2, §7.1 |

*Table 3.1. The four-tier data contract framework.*

## 3.2 Immutable Bronze and the Source-Row Accounting Contract

**In plain terms:** suppose a pipeline quietly skips a malformed line. Later, nobody can say whether that row was rejected or lost. An early reference run showed exactly this: the archive path quarantined 14 invalid rows, while the Kafka path skipped them and kept only counts. Bronze and the accounting contract exist so that every number can be traced back to the exact bytes GDELT published, row by row.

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

*Fig. 3.1. Acquisition, create-only Bronze registration and Kafka publication.*

**Immutability is enforced by storage, not convention.**
- **Create-only uploads.** Uploads use `if_generation_match=0`, so GCS itself refuses an overwrite. On a race, identical bytes are reused and different bytes fail closed.
- **No delete rights.** The ingestion identity may create and read Bronze objects but not delete them; Spark identities may only read.
- **Pinned inputs.** *Source manifests* bind each file's dataset, feed, slot, SHA-256 and size. *Batch manifests* freeze an exact set of file versions, so every experiment reruns on identical input.

| Check (GKE, 2026-12-12; two-day window) | Result |
|---|---|
| Historical download | 351,086,436 B in 8.97 s (39.1 MB/s) and 1,521,402,637 B in 69.86 s (21.8 MB/s); one slot downloads in under 1 s |
| Bronze promotion | **1,152 / 1,152** sources registered; exactly 1 bound version per (dataset, feed, slot); 0 duplicates |
| Re-acquisition | Previously registered sources: zero updates, original creation timestamps preserved |
| Manifest linkage | Every source carries a SHA-256-addressed manifest linking it to its ingestion run and code revision |

*Table 3.2. Cloud acquisition and provenance.*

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

*Fig. 3.2. Source-row disposition: every row is accepted, type-rejected (quarantined) or parser-rejected (recorded, bytes kept in Bronze).*

At completion time, every source must satisfy the partition invariant of Fig. 3.2, or the run fails closed:
- no duplicate identity;
- `S ∩ R = ∅`;
- every row number in range;
- `|S| + |R| = T`.

**Where the invariant held.**
- **Both cloud bootstraps:** it held for every version.
- **Independent audit:** a recount of 192 archives re-parsed all 134 parser rejects.
- **Mutation tests:** a lost row disguised as a reject, a duplicated row, an overlap and a total mismatch were each caught in 192 / 192 sources, and a hidden reject in 8 / 8 reject-bearing files.

## 3.3 Kafka Idempotent Publication and the Slot Ledger

On the live path, a publisher reads Bronze and emits typed records to three topics (`events`, `mentions`, `gkg`):
- **Idempotent producer** with `acks=all`.
- **Marker after flush.** A completion marker (offset ranges, digest, rejects) is written only after `flush()` succeeds; any unresolved delivery fails closed.
- **Deterministic identity.** Every record carries a `row_id` derived from `(file_version_id, row_number)`.

**What idempotence does not cover.** Kafka's idempotence removes network-retry duplicates within one producer session only. A publisher restart, a deliberate replay or a GDELT republication can still duplicate records. These are removed downstream:
1. already-committed versions are refused;
2. repeated markers must match byte for byte;
3. transport duplicates collapse on `row_id`;
4. business duplicates collapse on the canonical key.

```mermaid
stateDiagram-v2
    [*] --> MISSING : Upstream slot absent
    [*] --> ACQUIRED : Bronze object + manifest registered
    ACQUIRED --> HISTORICAL_COMMITTED : Bootstrap batch commit (slot < W)
    ACQUIRED --> PUBLISHED : Kafka flush + completion marker (slot ≥ W or replay)
    PUBLISHED --> CONSUMED : Landed row_ids = expected records<br/>AND committed offsets ≥ last offset<br/>AND Bronze digest verified
    MISSING --> ACQUIRED : Late slot recovered
```

*Fig. 3.3. Slot-ledger state machine.*

The PostgreSQL **slot ledger** holds one row per source version. It never assumes ordering across topics: a marker may arrive before its records, and the version simply stays `PUBLISHED`. A version becomes `CONSUMED` only on a **content proof**, when all three of the following hold:
1. the distinct landed `row_id`s equal the expected count;
2. the committed offsets cover every range in the marker;
3. one read of the Bronze archive reproduces the publisher digest.

The ledger is completeness evidence, not analytical truth: values come only from committed Silver tables.

## 3.4 Silver Identity Contract and Storage Optimization

Silver uses two identities:
- **`row_id`**, a deterministic hash of the file version and row number. Replaying a file collapses onto the same rows.
- **The canonical business key**: `GLOBALEVENTID` for Events, a full typed-field fingerprint for Mentions, and the **composite GKG key** `(GKGRECORDID, collection, DocumentIdentifier)`. The composite key fixes the ID collisions of §1.3.

| Scenario | Record-ID-Only Key | Composite GKG Key |
|---|---|---|
| Serial restart: one ID for articles A and B | 1 `DISPUTED` row; both excluded from Gold | 2 `VALID` rows, both flagged `RECORD_ID_REUSED`; both counted |
| Identical row in a republished file | `VALID`, 2 occurrences | `VALID`, 2 occurrences |
| Same ID and document, different content | `DISPUTED`, excluded | `DISPUTED`, excluded |
| Same ID, corrected URL | `DISPUTED`, excluded | 2 `VALID` rows, flagged (disclosed, bounded double-count risk) |

*Table 3.3. GKG identity resolution.*

**In plain terms (hash versus proof):** a fingerprint is far shorter than the row it summarizes, so two different rows can, in principle, share one. Treating "same hash" as "same row" would let a rare collision silently merge two documents. We therefore use the hash only as an *index* to find candidate matches. Equality is *proven* by comparing the complete typed values, re-derived from Bronze when necessary, and any contradiction fails closed.

**Thin observation index.** The legacy Silver layer stored every full raw row twice, as an observation and again as the canonical record. The observation table is now a 10-column identity and provenance index (Fig. 3.4), and Bronze is the only full-payload store.

**Selective GKG retention.** After thinning, one GKG source-fields column still held 94.6% of canonical GKG bytes. Canonical GKG keeps all 27 positions, so indexes stay stable, but retains only the 14 that analytics or policy use:
- identity, time and source;
- theme, person and organization labels;
- locations;
- all-names.

It nulls the other 13. Keys and fingerprints are still computed over all 27 fields.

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

*Fig. 3.4. Entity-relationship model of Silver and Gold.*

**Key-scoped canonicalization**, shared by both paths, recomputes only the keys a batch touches. Most keys have a single occurrence and pass straight through. Bronze is read only for a newly disputed key or a repeated hash.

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

*Fig. 3.5. Key-scoped canonicalization with targeted Bronze re-derivation.*

The GKE runs never isolated these Silver changes, so their effect is measured locally, on identical real inputs, each with zero row differences against a full recompute:

| Change (measured locally, n = 1) | Before | After | Change |
|---|---:|---:|---:|
| **Thin index**, 8 real slots (88.1 MB compressed): total Silver bytes | 353.6 MB (4.01× input) | 92.6 MB (1.05× input) | **−73.8%** |
| — `observations` bytes | 181.0 MB | 6.7 MB | −96.3% |
| — bulk shuffle written / peak JVM heap | 3,031.6 MB / 2,831.7 MB | 303.0 MB / 1,638.4 MB | **−90.0%** / −42.1% |
| — 1-slot incremental batch: wall time / shuffle | 42.95 s / 959.4 MB | 19.59 s / 67.5 MB | −54.4% / −93.0% |
| **Selective GKG retention**, 2 real slots: canonical GKG bytes | 21.16 MB | 4.68 MB | **−77.9%** (on top of the thin index) |

*Table 3.4. Local storage and shuffle effect of the Silver optimizations, all at exact parity.*

## 3.5 Gold Layers, Atomic Receipts, and Cloud Storage Scaling

**In plain terms (file versus table format):** a writer adds ten Parquet files to a table and crashes after five. With files alone, a reader sees half a batch and reports a false trend. A *file format* (Parquet) organizes bytes inside one file: columnar, compressed, with statistics that let readers skip data. A *table format* (Apache Iceberg) decides which files make up the table. A commit is one atomic compare-and-swap of a metadata pointer in the PostgreSQL catalog, so readers see the whole old snapshot or the whole new one, never the five files in between.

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

*Fig. 3.6. Medallion layers, serving projection and control plane.*

**Gold separates state from outputs.**
- **Quarter tables.** Five quarter-hour tables (`occ`, `evidence` and three cell tables) are always persisted for all 96 quarters per day. They make exact counting (§4.2) and baseline assembly possible at any endpoint.
- **Endpoint tables.** The three endpoint tables (`windows`, `baselines`, `bursts`) follow the sparse output contract (§4.4).
- **Receipts.** Every Iceberg write embeds (operation, step, logical digest) in its snapshot and records a receipt in PostgreSQL, so recovery knows exactly which steps committed.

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

*Fig. 3.7. Receipted Iceberg commit protocol.*

| Check (GKE, 2026-12-12) | Result |
|---|---|
| Workload Identity on driver and executors; merge-on-read `MERGE` with delete files; compaction and snapshot expiry; orphan-file detection | PASS |
| 200 sequential commits | PASS: p50 0.82 s, **p95 1.03 s**, p99 6.60 s (gate: p95 ≤ 2.0 s) |
| Interrupted-commit resume | PASS: resumed exactly once |
| Concurrent appenders and `MERGE` conflict | PASS: conflict detected |
| Checkpoint recovery after pod termination | PASS |

*Table 3.5. Iceberg-on-GCS storage qualification: 8 of 8 checks pass.*

Physical layer sizes were measured read-only for both cloud bootstraps:

| Layer | 2-Day | 9-Day | ÷ Compressed Bronze |
|---|---:|---:|---:|
| Bronze, compressed (ZIP) | 2.729 GB | 11.068 GB | 1× |
| Bronze, uncompressed | 8.749 GB | 35.545 GB | 3.21× |
| Silver (5 tables) | 0.915 GB | 3.727 GB | 0.34× |
| Gold (8 tables) | 0.754 GB | 3.057 GB | 0.28× |
| — of which analytical outputs (`windows`, `baselines`, `bursts`) | 0.128 GB | 0.589 GB | 0.05× |
| Serving: ClickHouse tables, all scopes | — | 5.09 M rows; 1.43 GB on disk (3.37 GB uncompressed) | not comparable |

*Table 3.6. Physical storage per layer on GKE (GB = 10⁹ B).*

**Every layer grows linearly with input**: 4.06× (Bronze), 4.07× (Silver) and 4.05× (Gold) from 2 to 9 days.
- **Silver is smaller than its input.** It is about a third of compressed Bronze, consistent with the thin-index design that leaves the full payload in Bronze.
- **Gold is mostly maintenance state.** `occ` and `evidence` take 78–80% of Gold bytes, while the analytical outputs take 17–19%: the price of exact, incrementally maintainable counts.

How to read the numbers:
- **GCS figures are an upper bound.** They count every stored object under a table path, including files of superseded snapshots.
- **ClickHouse figures cover all scopes.** The tables are unpartitioned, so the demo scope cannot be isolated on disk; its 97,423 rows take about 37 MB in memory (estimated).

---

# Chapter 4. Windowed Analytics and Exact Burst Detection

Chapter 3 defined what is stored; this chapter defines what is computed from it. The streaming and recovery machinery in Chapter 5 exists to keep these exact values correct under replay and failure.

## 4.1 Mandatory Metrics and a Worked Example

Every metric is evaluated over a declared canonical Silver population, a half-open interval `[T − W, T)` and a pinned policy version. Four rules apply:
- records are filtered to the interval **before** distinct identities are taken;
- disputed and invalid rows are excluded, with explicit counts;
- missing optional dimensions go to an `unknown` bucket;
- partial windows disclose their coverage and never pass as complete zeros.

| Metric | Definition, Grain and Formula | Denominator and Edge Cases |
|---|---|---|
| **A01** Event activity by country and time | $n_c = \lvert\{\text{event\_id with ActionGeo\_CountryCode} = c\}\rvert$ by `DATEADDED`; total $E = \sum_c n_c + n_{\text{unknown}}$ | Counts sum exactly to $E$; `unknown` kept explicitly |
| **A02** Event-category distribution | $\text{share}_k = n_k / E$ by root, base or full CAMEO code | Hierarchy levels never mixed; at $E = 0$ shares are `unavailable` |
| **A03** Emerging themes and entities | For label $d$: $x_d = \lvert\{\text{doc} : d \in \text{labels(doc)}\}\rvert$, share $p_d = x_d / N$ | $N$ = eligible documents, **including** those with no labels; $\sum_d x_d$ may exceed $N$ |
| **A04** Media-attention trends | Per event $m_e$ = distinct (event, document) pairs; $M = \sum_e m_e$; $A$ = distinct documents | One article mentioning two events adds 2 to $M$ and 1 to $A$ |
| **A05** Geographic concentration | Known-country total $K$; share $s_c = n_c / K$; $\text{HHI} = \sum_c s_c^2$; coverage $K/E$ | At $K = 0$ shares and HHI are `unavailable` |
| **A06** Rolling views | A01–A05 and A07 for $W \in \{15\text{ min}, 1\text{ h}, 24\text{ h}\}$ at every aligned 15-min end $T$ | Tumbling buckets do not satisfy A06 |
| **A07** Relative-attention burst ranking | 28-day baseline and burst score (§4.3) on A03's $(x_d, N)$ | Answers *"Which topics increased most strongly?"* |

*Table 4.1. Mandatory metrics A01–A07.*

An oracle that shares code with the pipeline cannot catch a shared-code bug, so a **hand-computed fixture** at `T = 01:00` is checked independently:
- *Events:* ID 1 at 00:00 (US, root 01); ID 2 at 00:15 (US, root 14); ID 3 at 00:45 (unknown, root 14). An event at exactly 01:00 is excluded by the half-open bound.
- *Mentions:* (1, A) at 00:00 and 00:15; (2, A) at 00:15; (2, B) at 00:45.
- *GKG:* doc A at 00:00 and 00:15 (theme X, person P); doc B at 00:45 (themes X, Y; person P; org O); doc C at 00:45 (no labels).

| Metric Group | Expected 15m `[00:45, 01:00)` | Expected 1h `[00:00, 01:00)` | Expected 24h |
|---|---|---|---|
| A01 / A02 | $E = 1$ (unknown 1); root 14 = 1.0 | $E = 3$ (US 2, unknown 1); roots 01 = 1/3, 14 = 2/3 | Same as 1h |
| A05 | $K = 0$; shares and HHI `unavailable`; coverage 0 | $K = 2$; coverage 2/3; HHI = 1.0 | Same as 1h |
| A04 | $M = 1$, $A = 1$ | $M = 3$, $A = 2$ (repeat (1, A) collapsed) | Same as 1h |
| A03 | $N = 2$ (B, C); X = 1, Y = 1, P = 1, O = 1 | $N = 3$; X = 2, Y = 1, P = 2, O = 1 (doc A counted once) | Same as 1h |

*Table 4.2. Hand-computed acceptance fixture (symbolic, not sampled news).*

## 4.2 Exact Distinct Counting: Quarter Cells and the Gap Algorithm

**In plain terms:** "how many different documents mentioned theme X in the last hour?" cannot be answered by adding four 15-minute answers. In the fixture, doc A mentions X in both `[00:00, 00:15)` and `[00:15, 00:30)`. Summing per-quarter counts gives X = 3, but only two documents (A and B) mention X: the true answer is 2. **Distinct counts are not additive over time**, so one document must be counted once per window, however many quarters it appears in.

Sketches such as HyperLogLog avoid storing membership, but their estimation error changes published rankings and breaks exact oracle parity, so they were rejected. Instead, rows are aggregated once into quarter-hour cells, and every window is assembled from the 1, 4 or 96 cells it covers. The three widths are computed and published independently.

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

*Fig. 4.1. 15-minute, 1-hour and 24-hour sliding windows assembled from quarter-hour cells.*

**The gap algorithm** turns "count each item once per window" into a single pass:
1. For each occurrence of item *u* in quarter *q*, record the previous quarter in which *u* appeared, `prev_q(u)`.
2. That occurrence is the **first appearance of *u* inside `[T − W, T)`** exactly when `prev_q(u) < T − W` (or *u* never appeared before). An earlier appearance outside the window does not count, and an earlier one inside the window means this one is a repeat.
3. Counting only first appearances gives the exact distinct count for any window, from cells alone, with no `COUNT(DISTINCT)` over raw rows.

In the fixture's 1-hour window, doc A's 00:15 occurrence has `prev_q = 00:00`, which is inside the window. That occurrence is skipped, so X = 2.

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

*Fig. 4.2. Gold pipeline from canonical Silver to sparse burst rankings.*

## 4.3 Baseline, Burst Score, and Window-Scoped Quality

For a label $d$ in a complete, quality-passing window ending at $T$, let $x$ be its distinct-document count, $N > 0$ the eligible document total and $p = x/N$ its share. The baseline collects every valid same-width window ending at $T - k \cdot 24\text{h}$, $k = 1 \dots 28$, under three rules:
- incomplete windows and windows with $N = 0$ are excluded;
- a valid prior window without $d$ counts as $p_k = 0$;
- missing source files are never treated as zero observations.

With sample mean $\mu$ and standard deviation $s$ of the $n$ eligible $p_k$:

$$\text{Expected} = N \mu, \qquad \text{Excess} = x - N \mu, \qquad \text{Lift} = \frac{p + \varepsilon}{\mu + \varepsilon} - 1, \qquad \text{Burst score} = \frac{p - \mu}{\max(s, \sigma_{\text{floor}})}$$

Eligible labels rank by descending burst score, then excess, then a stable identifier. Labels with fewer than 7 supporting windows are marked `INSUFFICIENT_HISTORY`, which effectively forms a new-topic list.

| Parameter | Value | Role |
|---|---:|---|
| Lookback $k$ | 1…28 days | Same time of day; no future leakage |
| Minimum support $n$ | ≥ 7 | Eligible prior windows with $N > 0$ |
| Smoothing $\varepsilon$ / standard-deviation floor $\sigma_{\text{floor}}$ | 1e-4 / 1e-4 | Stabilize lift and score near zero |
| Minimum count $x$ / minimum excess | ≥ 10 / ≥ 5 | Filter low-volume noise |

*Table 4.3. Baseline and burst parameters. They are tunable hypotheses, not calibrated significance tests.*

**Quality is judged per window.** The legacy policy marked *every* window incomplete when one rejected row appeared anywhere, so nothing could ever rank. The **window-scoped quality policy** degrades a window only when a defect overlaps its own interval. Once the defect slides out of the window, later windows become eligible again.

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

*Fig. 4.3. Window-scoped quality decision.*

On real data, measured locally, the policy marked exactly the predicted 145,257 of 211,116 window rows as quality-complete. A parser-rejected row has no parsed timestamp, so it is attributed to its file's slot; this is a disclosed assumption, not a proven invariant.

## 4.4 Sparse Outputs and Real-Data Burst Analysis

Two output contracts remove redundant rows without changing a single value:
- **Sparse output contract.** `baselines` and `bursts` omit zero-count rows, which can never rank. A deterministic densifier rebuilds the dense form for oracle checks.
- **Natural bootstrap cadence.** A window is emitted only when $T$ is a multiple of its width. This cuts bootstrap endpoints from 288 to 121 per day.
  - Every baseline end `T − k·24h` shares the same time-of-day alignment, so every emitted value is identical to its full-cadence counterpart.
  - Quarter tables stay at 96 per day, so the live path, which runs at full cadence, can assemble any endpoint.

```mermaid
flowchart LR
    Q["All 5 quarter tables<br/>always 96 quarters/day"]
    Q --> NAT["Bootstrap: natural cadence<br/>15m ×96 · 1h ×24 · 24h ×1<br/>= 121 endpoints/day"]
    Q --> FULL["Live: full cadence<br/>15m + 1h + 24h every 15 min<br/>= 288 endpoints/day"]
```

*Fig. 4.4. Natural bootstrap cadence versus full live cadence.*

The 9-day cloud bootstrap supplies the ≥ 7 days of history that ranking needs; it wrote 18,537,290 burst rows. A read-only query of its Gold tables returned the top 10:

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

*Table 4.4. Top-10 `RANKED` bursts in the 9-day cloud bootstrap (GKE, queried 2026-12-14), ordered by score, then excess.*

**Reading the table critically.**
- **A real event surfaces.** Ranks 2–8 are one news story carried by many outlets, the death of Don McLean.
- **Scores are floor-driven.** Every expected count is 0: these labels were absent from all 7 training windows. The score is therefore share ÷ the 10⁻⁴ floor, which equals the lift. The top 10 are labels that were new to this time of day and suddenly appeared in ≥ 10 documents.
- **Single-source inflation.** Ranks 1, 9 and 10 come from a single source; all 87 documents behind rank 1 come from one site. A minimum source-diversity rule is an obvious refinement.
- **Only 15-minute windows rank yet.** At 1h and 24h, every row is still `INSUFFICIENT_HISTORY` or `INCOMPLETE_OR_DEGRADED`.
- **The drill-down is consistent.** For every row, the distinct evidence documents equal $x$.

---

# Chapter 5. Streaming Semantics, Correctness, and Fault Tolerance

## 5.1 Event Time and Late-Data Corrections

| Concern | Contract |
|---|---|
| Event time | The dataset-defined timestamp, never arrival or processing time: Events `DATEADDED`, Mentions `MentionTimeDate`, GKG `V2.1DATE`. An invalid timestamp sends the row to quarantine |
| Windows | Half-open `[T − W, T)`, `W ∈ {15, 60, 1440}` min, every 15 minutes, with widths computed independently |
| Duplicates | Transport duplicates collapse on `row_id`. Business duplicates with identical full values become one `VALID` row. Conflicting payloads become `DISPUTED` and are excluded, never silently merged |
| Late data | No watermark drops; late slots arrive through Kafka as corrections |
| Offsets and checkpoints | Durable checkpoint plus slot ledger; a version is `CONSUMED` only after its content proof (§3.3) |
| Commits | Atomic per-table Iceberg commits with receipts. Uncertain outcomes become `UNRESOLVED` and block all canonical writes |

*Table 5.1. Streaming semantic contract.*

**Why we never drop late data.** A watermark lets an engine discard old window state, but anything arriving after it is silently lost. GDELT's translingual feed routinely lags the main feed, and a recovered slot may arrive hours late. Dropping it would corrupt not only its own windows but the 28-day baselines of every later day. All analytical state therefore lives in durable Iceberg tables rather than in Spark's in-memory state, so keeping old cells costs storage, not executor memory.

A late slot becomes a correction:
1. Silver emits the set of changed quarter-hours `Q*`.
2. Gold recomputes those cells and every overlapping endpoint.
3. Every dependent baseline up to 28 days ahead is recomputed as well.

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

*Fig. 5.1. Late-data correction propagation.*

## 5.2 State Coordination and the Serialized Handoff

**In plain terms (three state stores):** after a crash, the system must reconcile three records that no single transaction spans:
- what Kafka delivered;
- what Spark believes it finished;
- what the tables actually contain.

Suppose a batch commits its Silver rows, then the driver dies before Spark records "batch done". On restart, Spark replays the batch, and the rows are already there. The design rule is that any such disagreement must be resolved by **repeating work safely**, never by skipping it or applying it twice.

Concretely:
- **Kafka offsets** know nothing about Iceberg.
- **Spark's checkpoint** records batch *n*'s offsets *before* calling `foreachBatch(n)` and its commit *after*, so a crash inside the batch re-runs it with the same offsets: **at-least-once execution**.
- **Iceberg commits** are atomic pointer swaps.

Every write step first checks its own durable **stage receipt**:
- committed steps are skipped;
- uncommitted derived steps are recomputed from committed snapshots, never applied as increments;
- re-read records collapse on `row_id`.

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

*Fig. 5.2. Micro-batch lifecycle across the three state stores.*

All canonical mutations run inside a persistent **write-operation state machine**, guarded by one canonical write owner per domain:
- **Uncertain commits.** A crash during a catalog commit leaves the operation `UNRESOLVED`. That blocks every later canonical write until reconciliation reads the snapshot receipts.
- **Stale owners.** A crashed writer's ownership is released only after positive proof that the old process has stopped: its pod is gone, its application has finished, and no executors are live.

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

*Fig. 5.3. Write-operation state machine.*

To rule out two concurrent writers, the bootstrap and the stream run **strictly in sequence** across a fixed watermark `W`. A create-only handoff record pins the Kafka end offsets at `W`, and the stream starts there, never from `earliest`.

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

*Fig. 5.4. Serialized bootstrap-to-stream handoff.*

## 5.3 Correctness Verification on GKE

The full **reference oracle** recomputes Gold from a pinned Silver snapshot and Silver from Bronze. It runs periodically, off the freshness path, because re-ingesting every batch inline would destroy freshness.

**Local verification before GKE** (details in Appendix B, Table B.4):
- the default unit suite (669 tests);
- the incremental Kafka path (28/28, including duplicate delivery and 4 hard kills);
- incremental versus full rebuild (42/42);
- bootstrap-to-stream handoff parity (27/27);
- bootstrap kill-and-resume (16/16);
- `UNRESOLVED` commit reconciliation (25/25).

The GKE results below build on that base.

**2-day bootstrap: exact match.** The bootstrap processed 1,152 versions into 1,855,263 accepted Silver rows, with accounting passing for every version and no duplicate canonical keys. It then matched the oracle exactly at the watermark endpoint, the only endpoint that carries all three widths:

| Oracle Check (2026-12-12 00:00, 15m/1h/24h) | Rows Each Side | Only in Bootstrap | Only in Oracle |
|---|---:|---:|---:|
| `windows` | 779,541 | 0 | 0 |
| `baselines` / `bursts` | 408,259 / 408,259 | 0 | 0 |
| Drill-down distinct keys | 599,458 | 0 | 0 |
| Drill-down (key, source) / (key, document) pairs | 3,739,489 / 9,576,083 | 0 | 0 |

*Table 5.2. Oracle reconciliation of the 2-day cloud bootstrap (GKE, 2026-12-13). One further endpoint also matched 0/0 before the full sweep was stopped for runtime (1,983 s per endpoint).*

**9-day bootstrap: integrity checks pass.** The run covered 5,184 versions and 11,068,041,725 B. Accounting held for every version (7,640,918 rows = 7,639,644 accepted + 1,274 rejects), with no duplicate canonical keys, and all 8 Gold receipts were verified. No oracle was run, so analytical parity at 9 days is not verified.

**Four live runs: one answer, four routes.** Each run bootstrapped 4 real slots (2026-12-11 12:00–13:00) with `W = 13:00`, then replayed 8 real slots (48 versions, 94,775 parsed records) through Kafka in fresh namespaces.

| Check | 2 Workers, Max Rate | 1 Worker, Max Rate | 2 Workers, Max Rate + Worker Kill | 2 Workers, Paced |
|---|---|---|---|---|
| Stream start offsets = handoff record (9 partitions) | equal | equal | equal | equal |
| Final Kafka lag; slot ledger | 0; 48 consumed + 24 historical | same | same | same |
| Stream micro-batches (rows) | 0 / 79,534 / 15,237 | 1,817 / 92,954 | 0 / 82,534 / 12,237 | 0 / 22,906 / 47,112 / 24,753 |
| **Accepted Silver rows** | **94,771** | **94,771** | **94,771** | **94,771** |
| Spark input rows (summed) | 284,313 | 284,313 | **295,873** | 284,313 |
| Final Gold row counts (clock 15:00, 0 pending) | occ 1,634,469 · evidence 1,509,450 · cells_distinct 209,360 · cells_event_coords 26,193 · cells_event_counts 4,038 · windows 1,690,070 · baselines 1,043,250 · bursts 1,043,250 | identical | identical | identical |

*Table 5.3. Streaming correctness of the incremental path on GKE (2026-12-14, n = 1 per configuration).*

The runs took different routes to the same state: 2–4 stream batches, 1–3 Gold publications, 1 or 2 workers, two rates, with and without a fault. Their identical results show that the output **does not depend on batch boundaries, topology, input rate or the injected fault**. Two limits apply:
- **Content hashes.** The five quarter tables have equal content hashes. The endpoint tables' hashes differ by construction, because they include each run's publication ID, and a digest excluding that ID was not computed.
- **Equality is between runs**, not against an independent oracle.

**The publish/accept gap is exact.** Of 94,775 parsed rows, exactly four GKG rows were invalid UTF-8 (one in slot 13:30, three in slot 14:15). They were recorded in the publication markers and never written to Kafka. The Kafka offset deltas confirm the total independently:

18,316 events + 36,743 GKG + 39,712 mentions = **94,771 messages**.

This is the Tier 1 accounting contract (§3.2) working live.

## 5.4 Fault Tolerance and Recovery Experiments

The coursework requires killing a stream worker or consumer under load and quantifying loss, duplicates, checkpoint and offset behavior, and recovery time. Our test reused the 2-worker, maximum-rate configuration. Once stream batch 0 had committed, it deleted the pod of Spark worker 1, which hosted one executor of each application, while batch 1 was in flight and the feeder was still publishing.

| Since Kill | Event (GKE, 2026-12-14) |
|---:|---|
| −7 s | Stream batch 0 committed; batch 1 in flight |
| **0** | **Worker pod deleted** |
| +1.4 s | Both applications report the lost executor |
| +16.3 s | Replacement pod Ready |
| **+18.9 s** | New worker registered in the Spark master |
| +5 min 13 s | Batch 1 committed **once** (82,534 rows; 318 s vs. 276 s in the baseline) |
| +12 min 31 s | First Gold publication after recovery (clock 14:30) |
| **+15 min 57 s** | **Converged:** Gold clock 15:00, 0 pending |

*Table 5.4. Recovery timeline. No Job failed, no other pod restarted, and no manual action was taken.*

| Dimension | Worker-Pod Kill (injected) | Gold-Driver Crash (real incident, not injected) |
|---|---|---|
| Lost records | **0**: 94,771 Silver rows, 48/48 consumed; all 8 Gold tables at the baseline's row counts | 0 visible: the frozen plan was re-executed |
| Duplicate records | **0 in the output.** Input was re-read: 295,873 vs. 284,313 Spark input rows (**+11,560**) | None: one publication for its clock |
| Checkpoint restoration | Not needed: the driver survived; batch IDs stayed contiguous and batch 1 committed once | Not applicable: state is the Gold head and the plan row |
| Offset behavior | Final lag 0 on all 9 partitions; no batch skipped or committed twice | Not applicable: does not read Kafka |
| Recovery time | Worker back at **+18.9 s**; last slot → final Gold 16 min 03 s vs. 15 min 12 s (**+51 s**) | 148 s from failure to restart, including a manual fix; 300 s from restart to publication |

*Table 5.5. Failure-and-recovery results on GKE. The stream-driver (consumer) kill and the publisher interruption were exercised only locally, where 4 hard-kill points of the stream converged and a restart with different starting offsets is refused.*

**Interpretation.** Spark absorbed the kill below the application's own recovery protocol: Kubernetes replaced the pod, the worker re-registered, and Spark re-ran the lost tasks. The 11,560 extra input rows are the visible trace of that re-execution, and the contracts of Chapter 3 kept it out of the output.

The +51 s is partly workload rather than fault: this run's feeder spread its slots over 91 s instead of 84 s, and batch 1 received 3,000 more rows than in the baseline.

**Hardening lessons from the cloud runs.**
1. **Memory is bounded by data layout, not heap size.** A cloud Silver run failed with an executor `OutOfMemoryError` while scratch use was low. Sixteen oversized reader partitions each unrolled 0.4–1.7 GB onto a 3 GiB heap.
   - *Fix:* reader groups of at most 16 MiB and disk-only caching cut unrolls from 55–60 to 0 and the heap peak by 570–600 MiB, with identical Silver digests. Later, 16 MiB Parquet row groups and disk-only checkpoints did the same for oracle validation.
   - *Result:* every later cloud run completed its Silver stage with 0 OOMs.
2. **Fail closed, then resume the exact plan.** In the first live run, both concurrent drivers matched one shared Kubernetes Service, so executors fetched broadcast blocks from the wrong driver and the Gold driver crashed.
   - *Fix:* only the stream keeps the Service label; every other driver advertises its pod IP.
   - *Recovery:* the restarted driver found its plan frozen but the Gold head not yet swapped. It re-executed **the same frozen plan**, with the same pinned snapshots, clock and presence object, and published with `resumed: true`. No partial Gold publication was ever visible.
   - *Fail-closed state:* the stream's unfinished Silver operation stayed fail-closed and blocked later writes until an operator intervened. All four later runs ran both drivers concurrently without a broadcast failure.

## 5.5 Processing-Semantics Statement

We **do not claim end-to-end exactly-once processing merely because checkpointing is enabled.**
- **Execution is at-least-once.** Records and whole micro-batches can run more than once, as the +11,560 re-read rows show.
- **The observable state was effectively-once from Kafka to Gold.** Five mechanisms make re-execution harmless:
  - deterministic `row_id`s;
  - atomic Iceberg commits;
  - the content-verified slot ledger;
  - stage receipts;
  - frozen Gold plans.

| Boundary | Designed Guarantee | Observed on GKE |
|---|---|---|
| Source → Kafka | At-least-once across restarts; idempotent within a session; marker after flush | No publisher failure injected. 48/48 versions published and consumed; 4 parser rejects kept in markers, so Kafka carried exactly the 94,771 accepted rows |
| Kafka → Silver | At-least-once execution; effectively-once Silver via `row_id`, receipts and the consumed proof | Lag 0 and identical totals in all runs. Worker kill: input re-read, output identical, batch committed once |
| Silver → Gold | Effectively-once per endpoint via recomputation and logical-digest receipts | Gold-driver crash: frozen plan resumed, one publication, no partial head. Identical Gold row counts across 4 runs with 1–3 publications each |
| Gold → serving | Atomic per-endpoint release gating | Not observed: release-gated serving is not built (§7.1) |

*Table 5.6. Designed versus observed processing semantics. The effectively-once observation rests on one worker kill and one driver crash (n = 1 each).*

---

# Chapter 6. Experimental Evaluation and Bottleneck Analysis

## 6.1 Research Questions, Protocol, and the GKE Live Campaign

The evaluation asks three questions:
- **RQ1 (throughput vs. freshness):** can the live path keep up with GDELT, and how fresh are its results?
- **RQ2 (window cost):** what does each window width cost?
- **RQ3 (scaling):** how does the system scale with more workers and with more data?

The protocol pins a checksum-verified real corpus, with no duplicated files and no shifted timestamps. It records worker-seconds, resources and Kafka lag for every run, and applies a correctness gate to each. The plan asked for ≥ 5 min warm-up, ≥ 30 min load and 3 repetitions; deviations are stated with each result.

Definitions used throughout:
- speedup $S(N) = T_1/T_N$;
- efficiency $E(N) = S(N)/N$;
- cost $N \cdot T_N$ worker-seconds;
- "keeping up" means no persistent upward trend in Kafka lag.

| RQ | Experiment | Independent Variable | Executed |
|---|---|---|---|
| RQ1 | **E01** Throughput | Offered replay rate | GKE: 15× and ≈ 75× the real rate (n = 1 each) |
| RQ2 | **E02** Window size | Width set | Local, Gold stage only: 4 configurations × 3 repetitions |
| RQ3 | **E03** Scale-out | Independent worker nodes | GKE: 1 vs. 2 workers |
| RQ3 | **E04** Data volume | Genuine corpus span | GKE: 2-day vs. 9-day bootstrap |
| — | **FR** Failure | Killed component | GKE: worker-pod kill, n = 1 (§5.4) |

*Table 6.1. Research questions and experiments.*

**Common setup (GKE, 2026-12-14).**
- **Code:** one image for every run.
- **Bootstrap and handoff:** a bootstrap of 4 real slots, then a handoff at `W = 13:00`.
- **Replay:** a feeder publishes 8 real slots from Bronze (13:00–15:00: 48 versions, 94,775 records, 148,610,081 B compressed) at a set pace.
- **Stream:** a 5 s trigger with at most 200,000 offsets per trigger.
- **Gold driver:** full cadence from `W`.
- **Stop rule:** both live applications stop once Gold reaches clock 15:00 with nothing pending.

Table 6.2 is the primary record; later sections cite it rather than repeat it.

| Measure | 2 Workers, Max Rate (baseline) | 1 Worker, Max Rate | 2 Workers, Max Rate + Worker Kill | 2 Workers, Paced |
|---|---|---|---|---|
| Topology | 2 workers × 2 cores per app | 1 worker × 1 core per app | 2 workers × 2 cores per app; worker pod killed | 2 workers × 2 cores per app |
| Feeder: 8 slot starts in | 1 min 24 s (≈ 75× real rate) | 1 min 10 s (≈ 90×) | 1 min 31 s | 7 min 00 s (15×) |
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

*Table 6.2. The four GKE live runs (2026-12-14, n = 1 each), measured on GKE; rates and throughputs derived.*

How to read the table:
- **Kafka→Silver lag:** first slot published → first non-empty batch commit; last slot → final commit.
- **Kafka→Gold lag:** first slot published → first Gold publication; last slot → final Gold publication.
- **Peaks:** maxima over 30 s kubelet samples.
- **Stability:** no run had an OOM, a pod restart or a Job failure.

## 6.2 RQ1: Input Throughput versus Freshness (E01)

| Rate Tier | Silver Processing | Gold Publication | End State |
|---|---|---|---|
| **15×** real rate (1 slot/min, paced) | 4 batches; first publish → last Silver commit 754 s ⇒ 126 rows/s | 3 publications, each with 0 pending; first publish → final Gold 1,117 s | Lag 0; 48/48 consumed |
| **≈ 75×** real rate (maximum) | 3 batches; first publish → last Silver commit 551.3 s ⇒ 172 rows/s, 13.1× real time | 2 publications; first publish → final Gold 995.8 s ⇒ **7.2× real time** | Lag 0; 48/48 consumed |

*Table 6.3. Input throughput on GKE (n = 1 each). "Real time" means 2 h of GDELT time (7,200 s) ÷ processing time.*

**Throughput: ample.**
- **At 15×,** per-slot latency barely grew over the load, batches grew to absorb the input, and lag ended at 0: the system **kept up with 15× the real GDELT rate**. The load lasted 7 minutes rather than the planned 30, so no lag slope could be fitted.
- **At maximum rate** the run is a drain test: two hours of news became a published Gold head in 16.6 minutes.
- **Knee.** Both tiers drained to zero lag, so the throughput knee lies above 75× for this workload.

**Freshness: not met.** The objective is source-ready-to-dashboard latency, p95 ≤ 120 s, from file publication (`t0`) to the first dashboard query that returns the released endpoint (`t8`). The runs measure the part of that path that exists today, Kafka → Silver → Gold. Even the best case, the paced run, takes 11–12 minutes to Gold, about 5.5–5.8× the budget for the *whole* path.

```mermaid
xychart-beta
    title "Kafka-publish-to-Gold latency (seconds; bars = last slot, line = first slot)"
    x-axis ["2 workers, max", "1 worker, max", "2 workers, max + kill", "2 workers, paced"]
    y-axis "Seconds" 0 --> 1300
    bar [912, 1092, 963, 697]
    line [794, 1162, 848, 665]
```

*Fig. 6.1. Kafka-publication-to-Gold latency for the first and last replayed slot of each run (n = 1). The 120 s objective for the whole path lies far below every bar.*

**Why freshness misses when throughput does not.** Pacing the input helped (13–15 minutes down to 11–12), but each slot still pays at least one micro-batch and one Gold tick:
- an empty batch costs 87–96 s;
- the cheapest tick costs 184 s.

Even at the real rate, that is roughly 95 s + 184 s ≈ 4.7 minutes from Kafka to Gold (estimated). The limit is a fixed per-step cost, not capacity (§6.4).

## 6.3 RQ2 and RQ3: Window Width, Scale-Out, and Data Volume

### Window width (E02, local Gold stage)

The deployed image could not select widths, so the GKE single-width run was not performed. An opt-in width selector (default unchanged; invalid values refused) was then added, and E02 was run **locally on the Gold stage**:
- **Input:** one frozen real Silver snapshot (2026-12-11 12:00–13:30 UTC; 7 quarters, about 67k canonical rows), read by every run.
- **Runs:** 4 width sets × 3 repetitions, each a fresh process with an isolated warehouse.
- **Outcome:** all 12 runs were accepted. Each width's output is digest-identical to the same width inside the all-widths run.

| Width Set | Gold Wall Time, Median [Range] | Windows | Baselines / Bursts | Peak RSS | On Disk: Outputs / All Gold |
|---|---:|---:|---:|---:|---:|
| 15m only | 80.7 s [79.6–80.8] | 115,827 | 77,617 | 3.03 GiB | 2.28 / 18.29 MB |
| 1h only | 90.1 s [89.4–92.1] | 324,953 | 204,337 | 3.05 GiB | 3.44 / 19.46 MB |
| 24h only | 93.3 s [92.8–93.9] | 395,089 | 244,859 | 2.98 GiB | 3.87 / 19.88 MB |
| All three | 115.6 s [110.0–155.5] | 835,869 | 526,813 | 3.16 GiB | 9.47 / 25.49 MB |

*Table 6.4. Window-size experiment, measured locally on the Gold stage only (n = 3). MB = 10⁶ B.*

**Takeaway: windows are cheap; the shared machinery is not.** A linear fit to the medians attributes about **74 s to width-independent work**, which covers extraction, quarter cells and receipted commits. Each width adds only 6.5–19.1 s (estimated from medians, not profiled). Its marginal cost follows its output rows, since longer windows hold more distinct labels, and memory hardly moves.

The same pattern appears on GKE: one 8-quarter full-cadence tick took 591.0 s and averaged 194,469 window rows per endpoint, against 33,579 at natural cadence.

Caveats:
- the local input has no prior history;
- the local catalog avoids GCS round trips;
- the all-widths range includes one 155.5 s outlier.

### Scale-out (E03, GKE)

**In plain terms (Amdahl's law):** two cooks do not halve dinner time if both must wait for the same single oven. Here, the "oven" is work that runs once per batch no matter how many executors exist: catalog commits, ledger transactions and driver coordination. If a fraction $f_s$ of the work is serial, $N$ workers give at most $S(N) \le 1/(f_s + (1 - f_s)/N)$.

E03 compares genuinely independent nodes; in the 1-worker run the Spark master showed exactly one live worker.

| Phase (same 4 + 8 real slots) | N = 1 | N = 2 | S(2) = T₁/T₂ | E(2) = S/2 |
|---|---:|---:|---:|---:|
| Executor cores (stream + Gold driver) | 1 + 1 | 2 + 2 | — | — |
| Bootstrap Silver | 250.8 s | 215.6 s (mean of 3 two-worker bootstraps: 210.7 s) | 1.16 (vs. mean 1.19) | 58% (60%) |
| Bootstrap Gold | 197.6 s | 169.2 s (mean of 3: 170.3 s) | 1.17 (vs. mean 1.16) | 58% (58%) |
| Live Silver: first publish → last commit | 565.1 s | 551.3 s | 1.03 | 51% |
| Live Gold: sum of driver ticks | 591.0 s (1 tick, 8 quarters) | 636.8 s (2 ticks) | 0.93 | — |
| **End to end: first publish → final Gold** | **1,161.8 s** | **995.8 s** | **1.17** | **58%** |
| Worker-seconds (end to end) | 1,161.8 | 1,991.5 | — | — |

*Table 6.5. Scale-out across independent GKE nodes (live phase n = 1; the 2-worker bootstrap ran three times, within ±3% of its mean).*

```mermaid
xychart-beta
    title "Measured speedup S(2) = T1/T2 by phase (ideal = 2.0)"
    x-axis ["Boot Silver", "Boot Gold", "Live Silver", "Live Gold ticks", "End to end"]
    y-axis "Speedup" 0 --> 2.2
    bar [1.19, 1.16, 1.03, 0.93, 1.17]
    line [2.0, 2.0, 2.0, 2.0, 2.0]
```

*Fig. 6.2. Speedup per phase from 1 to 2 workers (bootstrap bars use the 3-run mean) against ideal linear scaling.*

Doubling the workers cut end-to-end time by 14% while costing 71% more worker-seconds. Solving Amdahl's law for the apparent serial fraction gives $f_s = 2/S - 1 \approx$ **0.71** end to end, and ≈ 0.95 for live Silver. This is an upper bound, since it also absorbs run-to-run variance. Three observations explain it:
1. **Live Silver is dominated by per-batch fixed cost.** Total batch time is almost unchanged between 1 and 2 workers. We hypothesize that each batch's driver-side sequence of per-table commits, receipt checks and ledger updates does not shrink with more executors.
2. **Gold time tracks the number of ticks more than the number of cores.** The single 8-quarter tick on 1 worker (591.0 s) beat the total Gold time of every 2-worker run (636.8–793.8 s). Fewer, larger ticks save more than a second worker does.
3. **The bootstrap scales best** (S = 1.16–1.19), because its stages over 24 files are larger and more parallel.

Sub-linear scaling here reflects the fixed costs of a small incremental workload, not an engine that cannot scale. Live-phase variance is unknown.

### Data volume (E04, GKE)

The same bootstrap code ran on two genuine spans; the 9-day span contains the 2-day one.

| Item | 2-Day Bootstrap | 9-Day Bootstrap | Ratio 9-Day / 2-Day |
|---|---:|---:|---:|
| Slots / source versions | 192 / 1,152 | 864 / 5,184 | 4.5× / 4.5× |
| Compressed input (ZIP) | 2,728,659,131 B | 11,068,041,725 B | **4.06×** |
| Uncompressed input (TSV, Table 3.6) | 8.749 GB | 35.545 GB | 4.06× |
| Silver accepted rows | 1,855,263 | 7,639,644 | 4.12× |
| Prepare | 104 s | 744.4 s | 7.16× |
| Bronze → Silver | 1,206 s | 4,731.3 s | **3.92×** |
| Silver throughput (4 executor cores) | 2.26 MB/s | 2.34 MB/s | 1.03× |
| Silver → Gold | 1,351 s | 3,829.2 s | **2.83×** |
| Gold window rows (natural cadence) | 7.2 M | 29,659,834 | 4.12× |
| Validation | 3,615 s (**with** oracle) | 398.9 s (**no** oracle) | not comparable |
| Total wall time | 6,305 s | 9,703.8 s | 1.54× |
| Worker scratch peak (`20 Gi` limit) | 5.5 GiB | ≈ 11 / 14 GiB (workers 0 / 1) | ≈ 2.5× |
| Silver / Gold bytes on GCS (Table 3.6) | 0.915 / 0.754 GB | 3.727 / 3.057 GB | 4.07× / 4.05× |

*Table 6.6. Data-volume scaling of the historical bootstrap on GKE (same image for both runs).*

**What scales how.**
- **Input on both bases.** The 9-day run processed 11.07 GB of compressed archives, which expand to 35.55 GB of TSV. The expanded volume lies within the coursework's 20–100 GB range; the compressed volume does not.
- **Silver scales linearly**, in both time and bytes, at a steady per-core throughput.
- **Gold scales sub-linearly**, which we hypothesize comes from amortized per-day fixed costs.
- **Prepare scales super-linearly** (7.16× time for 4.5× versions). It is a candidate bottleneck at 20–100 GB and was not profiled.
- **Headroom is thin.** Scratch reached about 14 GiB of `20 Gi` with both CPUs saturated, so a 2× larger span on two workers would likely exceed it.

## 6.4 Root-Cause Bottleneck Synthesis

**Four data bottlenecks were found and removed, each at exact parity:**
1. **Silver shuffle and scratch evictions.**
   - *Observe:* a 96-slot legacy Silver build shuffled 82.87 GB and spilled 39.29 GB, with 5 evictions.
   - *Intervene:* narrow-key canonicalization, the thin index and selective GKG retention.
   - *Verify:* bulk shuffle fell 90.0% with 0 row differences (local; Table 3.4).
2. **Executor heap OOM.**
   - *Observe:* executors ran out of heap while scratch use stayed low.
   - *Intervene:* 16 MiB reader groups, row groups and disk-only caching.
   - *Verify:* every later cloud run completed its Silver stage with 0 OOMs (§5.4, lesson 1).
3. **Full-cadence output explosion.**
   - *Observe:* emitting every width at every quarter on 2 days produced 123.8 M window rows in 4,600 s and two oracle OOMs.
   - *Intervene:* natural bootstrap cadence, together with the memory fixes.
   - *Verify:* window rows fell 94.2% (to 7.2 M), Gold time fell 70.6% (to 1,351 s), and the oracle passed 0/0. The changes shipped together, so no single one can claim the credit.
4. **Redundant Gold persistence.**
   - *Observe:* local replay Gold with full persistence took 168.8–171.6 s.
   - *Intervene:* lean persistence for a first publication.
   - *Verify:* −24.5% runtime (speedup 1.33) at exact oracle parity, measured locally.

**The remaining bottleneck is coordination, not data.**
- *Observe:* empty micro-batches cost 87–96 s and Gold ticks 184.4–437.8 s.
- *Intervene:* three per-tick scans that grew with history were bounded to the new work: ledger reads, receipt lookups and Bronze source reads. A publication now spends 1.6–2.7 s on receipt lookups; no before/after timing on identical input exists.
- *Diagnose:* what is left is hypothesized to be planning, per-table receipted commits and ledger transactions, which more executors do not shrink. That cost alone explains both the freshness gap (RQ1) and the weak scale-out (RQ3). It has not yet been profiled step by step, and it is the next optimization target, under the same parity rule.

**Large replays are out of reach on this cluster.** Replaying 20–100 GB in 120 s would need an estimated 140–700 vCPU for Silver alone.

---

# Chapter 7. Serving, Trade-off Synthesis, and Conclusion

## 7.1 Release-Gated Serving and Dashboards

A dashboard must never show half an update. If an export crashes after writing 60% of an endpoint's rows, viewers see a "trend" that is really missing data. In the target design, ClickHouse is a **disposable query projection**, never a compute engine:
1. **Revision.** The publisher writes one complete revision per changed endpoint (scope, window end, width), tagged with its pinned Gold snapshot.
2. **Release.** Only when the inserted row count equals the Gold revision does it add one pointer row to `releases`.
3. **Visibility.** Grafana reads only `released_*` views, so partial inserts stay invisible and are cleaned up off-path.

Dashboard SQL contains no windowing, deduplication or burst formulas. This replaces the legacy whole-generation export, which took 112–487 s, with work proportional to the endpoints that actually changed.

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

*Fig. 7.1. Release-gated serving: revisions → releases → released views → Grafana.*

| Component | Status (2026-12-14) |
|---|---|
| Legacy analytical and operational dashboards | Implemented for the legacy path only |
| Release-gated ClickHouse serving for the current output contract | **Designed**, not implemented |
| Grafana dashboard over released views, with drill-down | **Designed** |
| 9-day demonstration | One-off static projection of the 9-day Gold into the legacy ClickHouse tables: 41,173 windows, 28,125 baselines, 28,125 bursts |
| Emerging event appearing *during* replay | Not demonstrated (needs release-gated serving) |

*Table 7.1. Serving and dashboard status.*

![Fig. 7.2. Grafana dashboard over the 9-day static projection](figures/fig-7-2-grafana-9day-demo.png)

*Fig. 7.2. Grafana dashboard over a **static projection** of the 9-day cloud bootstrap's Gold tables into ClickHouse (loaded once for the defense, not through release-gated serving). It shows the entity rankings for the 15-minute window ending 2026-12-11 06:30 UTC, led by the rank-1 `RANKED` burst of Table 4.4 (schibsted) with its count $x$, share, support, expected count, excess, lift and burst score.*

## 7.2 Correctness-over-Latency Trade-off Synthesis

Every shortcut below would have made the system faster or simpler. Each was rejected for the contract shown. The table records what that cost and how performance was recovered without giving the contract up.

| Rejected Speed Shortcut | Contract Chosen Instead | Latency / Resource Cost Paid | Accuracy-Preserving Optimization That Recovered Performance |
|---|---|---|---|
| **Approximate distinct counts (HyperLogLog)** | Exact counts via quarter-hour membership and the gap algorithm (§4.2) | Membership persisted: on 12 slots the quarter tables held 1,634,469 `occ` and 1,509,450 `evidence` rows; full-cadence output reached 123.8 M window rows on 2 days | Natural cadence and sparse outputs: 123.8 M → 7.2 M window rows (−94.2%), oracle 0/0 (GKE; confounded with other changes) |
| **Silent watermark drops of late data** | Late slots enter as corrections and re-propagate to dependent endpoints and 28-day baselines (§5.1) | All state persisted in Iceberg; one correction can dirty endpoints up to 28 days ahead (GKE cost not measured) | Recompute only the changed quarters: matched an independent diff in 18/18 batches (local) |
| **Hash-only equality** | The fingerprint only indexes; equality is proven on full typed values, re-derived from Bronze if needed (§3.4) | Extra Bronze reads for disputed or repeated keys; fail-closed on any collision | Thin Silver index with Bronze as payload evidence: −73.8% Silver bytes, −90.0% bulk shuffle, 0 row differences (local) |
| **Dual-sink / ClickHouse hot path** | One source of truth in Iceberg Gold; ClickHouse as a release-gated projection (§7.1) | About one more catalog commit per publication (p95 1.03 s); serving still to be built | Per-endpoint revisions instead of whole-generation exports (legacy 112–487 s each): designed, not measured |
| **Pure Lambda (separate batch and speed code)** | One codebase for both paths; full recomputation in a periodic oracle (§2.2) | Oracle runtime moved off the freshness path but still paid: 3,615 s on the 2-day bootstrap; 1,983 s per endpoint for a sweep | Natural cadence; lean persistence (−24.5% runtime, local) |
| **Exactly-once by assertion** (trust the checkpoint, skip receipts and owner checks) | Stage receipts, `UNRESOLVED` blocking, guarded owner release, frozen Gold plans (§5.2) | Fixed costs of 87–96 s per batch and ≥ 184 s per tick, hypothesized to be this commit work. Three unsafe bootstrap attempts on GKE were refused at commit time, each after 58.6–61.3 s | Bounded scans: receipt lookups 1.6–2.7 s per tick; 51 ledger-status calls 2.772 s in total (before/after not measured) |
| **Concurrent bootstrap and stream writers** | Serialized single writer and a create-only handoff record (§5.2) | The stream waits for the bootstrap (406–483 s for 4 slots) | Natural cadence shortens the bootstrap Gold stage; handoff parity 27/27 (local) |

*Table 7.2. Correctness-over-latency trade-offs. Every "recovered" entry passed an exact-parity check.*

**Synthesis.**
1. **Cost lived in data shape, not in parsing or commits.** It came from GKG's byte concentration, duplicated Silver payloads, full-width shuffles and full-cadence output; catalog commits had p95 1.03 s.
2. **Removing redundant work recovered performance every time**, at exact parity, without sketches or silent drops.
3. **Fail-closed controls held under real cloud stress.** Evictions, heap OOMs, a shared-Service defect and refused bootstraps never produced a partial commit.
4. **What remains is coordination.** The fixed per-batch and per-tick cost bounds both freshness and scale-out, and it is the next target.

## 7.3 Limitations, Conclusion, and Roadmap

### Limitations

- **Freshness.** The p95 ≤ 120 s objective is **not met**: publish-to-Gold latency is 11–12 minutes at best. Several parts of the path are not instrumented:
  - file detection (`t0`, `t1`), discovery-to-Bronze latency (`t0` → `t2`) and serving (`t7`, `t8`);
  - so end-to-end percentiles and dashboard query latency cannot be reported;
  - publisher flush and marker latency (p50/p95) is not instrumented either.
- **Evidence depth on the live path.**
  - **Scope:** 8 replayed slots per run, n = 1 per configuration, and 7 minutes of paced load instead of 30.
  - **No independent reference:** no oracle on the GKE stream output or on the 9-day bootstrap.
  - **Corrections untested:** late-slot corrections were not exercised on GKE.
  - **Endpoint digests:** a digest of the endpoint tables that excludes the publication ID was not computed.
- **Failure coverage.**
  - **On GKE:** only a worker-pod kill was injected (n = 1). The stream-driver (consumer) kill and the publisher interruption were run only locally.
  - **Reconciliation:** `UNRESOLVED` reconciliation is qualified locally, not against GCS failure modes. The streaming Silver operation has no qualified reconciliation path; the driver incident needed operator action.
- **Experiment tiers not run.**
  - E02 isolation on GKE (local Gold-only results only).
  - Scale-out to 4 or 8 workers (2-node trial quota).
  - The 1× real-rate tier (2 h of wall time per repetition) and the ≥ 30-minute E01 tiers.
  - The 1×/2×/5×/10× storage-amplification sweep.
  - Per-tier publish rates (records/s and MB/s), Kafka storage and compression ratio, the size of the PostgreSQL control plane, and per-width shuffle and spill on GKE.
- **Scale.**
  - **Oracle-verified corpus:** 2.73 GB compressed (8.75 GB uncompressed).
  - **Largest processed corpus:** 11.07 GB compressed, which is 55% of the 20 GB lower bound on that basis. It expands to 35.55 GB of uncompressed TSV, within the 20–100 GB range on the expanded basis. It passed integrity checks but has no oracle comparison.
  - **Fast replay:** replaying 20–100 GB in 120 s is infeasible on this cluster.
- **Unbuilt or unqualified components.**
  - **Ingestion and serving:** live `lastupdate` polling, automated gap recovery, a long-running live publisher (the runs used a replay feeder), and release-gated serving with its dashboard are not built.
  - **Storage:** the thin Silver layout and selective GKG retention are tested locally only (n = 1); neither the Kafka harness nor the oracle and cloud qualification has been run on them. Locator partitioning by key is specified but not implemented.
- **Interpretation.** Attention is not severity. The ranked bursts in Table 4.4 are floor-driven, include single-source labels and are not oracle-verified, so they demonstrate ranking rather than detection accuracy.

### Conclusion

We designed, built and hardened a reproducible platform for global news analytics on GKE, GCS, Kafka, Spark, Apache Iceberg and PostgreSQL. The following are verified and fail closed:
- the storage foundation;
- create-only Bronze provenance;
- the exact analytical core;
- the 2-day historical bootstrap, with an exact oracle match across all three widths.

The live incremental path runs on GKE. It produces identical results across topology, rate and a worker failure, and it absorbs a worker kill with no loss and no duplicate output. The thesis held throughout: **data contracts came first, and every speedup came from removing redundant work at exact parity.** What remains is freshness, limited by fixed coordination cost, and the serving layer that would make results visible as they happen.

### Priority Roadmap

1. Run the oracle on the GKE stream output and on the 9-day bootstrap.
2. Kill the stream driver and the publisher on GKE, and repeat the worker kill (n ≥ 3).
3. Profile and reduce the per-batch (87–96 s) and per-tick (≥ 184 s) fixed costs, then rerun E01 at the real rate for ≥ 30 minutes with `t0`–`t8` instrumentation, under the parity rule.
4. Rebuild the image with the width selector and run the single-width E02 tiers on GKE over a span of at least 24 h.
5. Implement release-gated serving and capture a burst appearing during live replay.

**Stretch goals:**
- benchmark Flink against Spark on identical slots;
- contrast transactional exactly-once sinks with the effectively-once design;
- evaluate bounded watermarks against full correction propagation;
- add burst alerts evaluated against curated real-world events.

---

# Appendices

## Appendix A. Rubric Evidence Matrix

| Criterion (`problem.md` §9 Weight) | Strongest Evidence | Status | Remaining Gaps |
|---|---|---|---|
| **Architecture & streaming design (15%)**: Ch. 1–2 | Iceberg on GCS 8/8; 2-day bootstrap oracle 0/0; bootstrap → handoff → stream → Gold driver executed on GKE in 4 runs | Cloud qualified (storage, 2-day bootstrap); live path executed on GKE | Release-gated serving; freshness objective |
| **Ingestion pipeline (15%)**: Ch. 3 | 1,152 / 1,152 files registered with provenance; 48/48 versions published and consumed in each of 4 GKE runs; 4 parser rejects accounted for exactly | Acquisition cloud qualified; replay publication executed on GKE | Live polling; gap recovery; per-tier publish rates |
| **Storage & data model (10%)**: Ch. 3 | Four-tier contracts; Iceberg on GCS 8/8 (commit p95 1.03 s); layer sizes for 2 and 9 days (Silver 0.34×, Gold 0.28× of compressed Bronze); thin index −73.8% bytes (local) | Cloud qualified (2-day); thin layout tested locally | Amplification sweep; thin layout on the cloud |
| **Analytics (10%)**: Ch. 4 | Exact gap-algorithm counting; window-scoped quality matched its prediction exactly (local); 2-day oracle 779,541 windows 0/0 (GKE); first ranked bursts on 9 days (Table 4.4) | Cloud qualified (numerical parity, 2 days) | No oracle on 9 days; floor-driven scores |
| **Streaming processing correctness (20%)**: Ch. 5 | Local: incremental vs. rebuild 42/42, handoff 27/27. GKE: 4 runs, 94,771 rows each, 48/48 consumed, lag 0, identical Gold row counts; 4-record gap explained | Bootstrap cloud qualified; streaming locally qualified and executed on GKE with cross-run equality | Oracle on the GKE stream; late-slot correction on GKE |
| **Fault tolerance & recovery (10%)**: Ch. 5 | Worker-pod kill: 0 lost, 0 duplicate outputs, +11,560 re-read rows, batch committed once, re-registration 18.9 s, +51 s end to end; Gold-driver plan resumed after a real crash | Worker failure tested on GKE (n = 1); application recovery locally qualified | Stream-driver and publisher kills on GKE |
| **Throughput & scalability (15%)**: Ch. 6 | RQ1: keeps up at 15×, 7.2× real time at maximum. RQ2 (local, Gold only): ≈ 74 s shared cost. RQ3: S(2) = 1.17, E(2) = 58%, f_s ≈ 0.71; Silver 3.92× time for 4.06× input | Measured on GKE (n = 1 live; 3 bootstrap repetitions); E02 local | Freshness not met; 30-min tier; E02 on GKE; 4/8 workers |
| **Dashboard, report & presentation (5%)**: Ch. 7 | One-off 9-day projection in Grafana (Fig. 7.2); this report | Partial | Release-gated serving and dashboard; burst during live replay |

*Table A.1. Rubric evidence matrix.*

## Appendix B. Reproducibility, Run Identifiers, and Local Verification

**Repository:** https://github.com/tccvip/GDELT_stream_analytics

| Evidence Package | Date | Primary Record | Code Revision / Image |
|---|---|---|---|
| Cloud acquisition, freeze, first 2-day attempts | 2026-12-12 | `docs/report/project_report.md` §3.2, §7, §10; `.local-data/m6-cloud-20261212/` | Commit `6265935`; `sha256:1574a0d4…60e4` |
| Iceberg-on-GCS qualification | 2026-12-12 | `docs/verification/x1_gcs_qualification.md` | Commit `1c60b65` |
| Analytical core checks, gap-cell oracle, replay profiling | 2026-12-12 | `docs/verification/m1_qualification.md`, `x3_local_qualification.md`, `e2e_performance_assessment.md` | Commit `16b4ae4` |
| Bulk Silver prototype and legacy amplification | 2026-12-12 | `docs/verification/bulk_silver_assessment.md` §6 | Local prototype |
| Local incremental path (28/28; later 42/42) | 2026-12-12 / 14 | `docs/verification/m3_local_incremental_qualification.md` | Commit `6265935` (28/28) |
| Local handoff harness (27/27) | 2026-12-14 | `docs/verification/m6_local_handoff_qualification.md` | Commit `42566af` |
| Thin Silver index and GKG retention | 2026-12-13 | `docs/verification/silver_thin_index.md` | Branch `silver-thin-index` |
| Cloud bootstrap attempts d, e, f (2-day oracle-verified = f) | 2026-12-13 | `docs/verification/m6_bootstrap_qualification.md` §12–14; `.local-data/m6-cloud-{d,e,f}/run/` | Commit `da5315e`; `sha256:b2730b4e…8965` |
| 9-day cloud bootstrap (attempt g) | 2026-12-13 | `.local-data/m6-cloud-g/run/gdelt-m6g-bootstrap.log`, `jobs/freeze.result.json`, `run/observer.log` | Commit `da5315e`; `sha256:b2730b4e…8965` |
| GKE live campaign | 2026-12-14 | `.local-data/m6-cloud-h/run/99-all-runs-summary.md`; `run/run1/`, `run2/`, `h3/`, `h4/`, `h6/`; `run/samples*.jsonl` | Commit `79c988c`; `sha256:d803a24f…5f26`; artifact `fe7528e8…` |
| Physical layer sizes; Top-10 bursts; local E02 | 2026-12-14 | `.local-data/m6-cloud-h/run/layer-sizes-summary.md`; `table-6-8-top10-bursts.md`; `e02-window-size-local.md` | Read-only queries; E02 on commit `79c988c` plus the width selector (`BPRIME_GOLD_WIDTHS`) |

*Table B.1. Evidence packages.*

| Name in This Report | Raw Run ID | Key Identifiers |
|---|---|---|
| First / second 2-day attempts | attempts 1, 2 | bootstrap `m6_2d_20261212a` |
| 2-day oracle-verified bootstrap | attempt f | bootstrap `m6_2d_20261213f`; namespaces `m6s_2d_20261213f` / `m6g_2d_20261213f`; batch `bpb_fd3cf08b0596dddbefa250d7` |
| 9-day cloud bootstrap | attempt g | bootstrap `m6_9d_20261213g`; namespaces `m6s_9d_20261213g` / `m6g_9d_20261213g`; batch `bpb_f8511ef2a1d7420166186506` |
| Gold-driver crash incident (first live run) | `run1` | stream `m6h-stream-20261214` |
| 2 workers, max rate (baseline) | `h-run2` | bootstrap `m6_4s_20261214h2`; ledger `m6h2-ledger-20261214` |
| 1 worker, max rate | `h3` | bootstrap `m6_4s_20261214h3` |
| 2 workers, max rate + worker kill | `h4-fault` | bootstrap `m6_4s_20261214h4`; fault log `65-fault.log` |
| Single-width run on GKE | `h5-15m` | Not run; local substitute in `.local-data/m6-cloud-h/run/e02/` |
| 2 workers, paced | `h6-paced` | bootstrap `m6_4s_20261214h6` |
| 9-day demo projection | — | ClickHouse scope `demo_m6g_9d_20261213g` |

*Table B.2. Run identifiers. Bootstrap selection for the 2026-12-14 runs: `m6_4s_20261211h`; replay selection: `m6_8r_20261211h`.*

| Plain-English Term in This Report | Internal Identifier |
|---|---|
| Continuous slot-incremental Spark architecture | `B′` (ADR-008) |
| Incremental streaming path; historical bootstrap and handoff | `M3/M4`; `M6` |
| Silver identity policy; composite GKG key | `m04-v2`; `gkg-v2` |
| Global quality / window-scoped quality policy / sparse output contract | `m05-v1` / `m05-v2` / `m05-v3` |
| Lean Gold persistence | ADR-009 `O1` |
| Changed quarter-hour set | `Q*` |

*Table B.3. Internal identifiers.*

| Local Suite | Scope | Result |
|---|---|---|
| Default unit suite | Pinned JDK | 669 tests OK |
| Incremental Kafka path | Synthetic fixtures, Kafka + streaming | 28/28: out-of-order slots, late markers, duplicate delivery added 0 rows, 4 hard kills converged |
| Incremental vs. full rebuild | 10-slot fixture, scenarios A–F | 42/42 (repeated on the handoff code). Silver 0/0 on every table; Gold windows / baselines / bursts 833 / 90 / 90 with 0 mismatches; changed quarters 18/18 |
| Bootstrap-to-stream handoff | Bootstrap to `W` + stream vs. one reference bootstrap | 27/27: Silver and all 8 Gold tables equal; stream never reads pre-`W` offsets; publishing before the handoff record is refused |
| Historical bootstrap, synthetic | 104 slots, 4 kill points | 16/16; oracle 0/0 at all 104 endpoints |
| Historical bootstrap, real | 8 real slots | Oracle at one endpoint: 118,051 window rows, 0/0 |
| `UNRESOLVED` reconciliation | Real object-store kill, lost receipt | 25/25; Silver equals a clean build |
| Analytical core vs. served legacy publication | Real data | windows 211,116 · baselines 251,160 · bursts 251,160, all 0/0 |
| Gap-cell replay vs. reference | 32 real slots | 18 of 32 endpoints compared (1,006,161 window rows for 1–16), exact; a perturbed denominator was detected |
| Thin-layout bootstrap | 8 real slots | 208.0 s vs. 231.1 s; all Gold digests and Silver row counts identical |
| Lean Gold persistence | 32 endpoints | 170.2 s → 128.45 s mean (−24.5%; speedup 1.33); oracle 0/0 |

*Table B.4. Local verification summary.*

**Reproducing a GKE live run.**
1. Each run uses fresh identifiers from an env file (`.local-data/m6-cloud-h/h2.env`, `h3.env`, `h4.env`, `h6.env`).
2. `.local-data/m6-cloud-h/run.sh` drives `freeze → bootstrap → handoff → live → feed → collect`.
3. `gate.sh` confirms that both applications hold executors before the feeder starts.
4. `stop-when-done.sh` stops both live pods once Gold reaches clock 15:00 with 0 pending.
5. In the termination test, `fault.sh` deletes the worker pod once stream batch 0 has committed.

Operational commands are in `docs/operations/runbook_experiments_and_demo.md`.

| Decision Record | Decision | Status (2026-12-14) |
|---|---|---|
| ADR-001 | Hybrid Spark batch + Structured Streaming; shared logic | Accepted; refined by ADR-008 |
| ADR-002 / ADR-005 | Append-only Bronze on SeaweedFS → create-only Bronze on GCS with Workload Identity | ADR-005 accepted; supersedes ADR-002 for new deployments |
| ADR-003 | GKE + Spark Standalone with frozen epochs | Superseded as processing model by ADR-008 |
| ADR-004 | Source-row accounting; composite GKG key; verification V1–V7 | Accepted |
| ADR-006 / ADR-007 | Incremental Gold (legacy) / window-scoped quality | ADR-006 largely superseded; ADR-007 accepted |
| ADR-008 | Continuous slot-incremental Spark | Accepted target |
| ADR-009 | Accuracy first; performance only by removing redundant work; lean Gold persistence | Accepted |
| ADR-010 / ADR-011 | Thin Silver index / canonical GKG keeps 14 of 27 positions | Accepted; implemented, not qualified (local tests only) |
| ADR-012 | Natural output cadence for the bootstrap | Accepted; implemented, not qualified; exercised by the 2-day and 9-day bootstraps (effect confounded with other changes) |

*Table B.5. Architecture decision records.*
