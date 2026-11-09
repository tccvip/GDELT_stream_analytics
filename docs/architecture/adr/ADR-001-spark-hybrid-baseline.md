# ADR-001: Candidate A as the preferred Spark hybrid baseline

- Status: **Proposed — pending explicit architecture approval**.
- Date: 2026-11-09.
- Decision owner: project owner/user.
- Review evidence: the user selected Candidate A as the preferred baseline and requested refinements **before approving it**. This is preference evidence, not acceptance or implementation authorization.

## Context

The platform must satisfy distributed batch/stream processing, immutable raw evidence, reproducible historical baselines, exact analytical grains, multiple observation-time windows, recovery experiments and eventual multi-node deployment. GDELT updates arrive in quarter-hour files; local development has approximately 6.6 GiB RAM reported by the user. Distributed infrastructure and funding remain unconfirmed.

## Proposed decision

Use Kafka as transport and controlled replay, with Bronze as the durable checksum-addressed source archive. Use Spark Structured Streaming micro-batches and bounded Spark jobs with shared parsing/metric definitions. Retain Iceberg over Parquet for canonical Silver and versioned Gold, with PostgreSQL JDBC catalog/control, subject to a [compatibility prototype](../../planning/storage_compatibility_prototype.md). The S3-compatible store is still to be selected; serving remains a rebuildable projection.

Initially compute 15m/1h/24h windows by exact bounded recomputation as specified in [window computation](../window_computation.md). Use one canonical commit owner, staged workers, versioned window ownership and conditional complete-generation publication under the [coordination protocol](../data_flow.md#writer-ownership-and-fencing). Preserve source-time distinctions and cross-feed identity policies in the [data model](../../data/preliminary_data_model.md).

Intermediate 15m cells/membership relations are an optimization path subject to measurement, not part of the initial implementation. [Numerical targets](../../planning/experiment_plan.md#provisional-numerical-targets) are hypotheses. No exactly-once processing claim is accepted without boundary-specific evidence.

## Alternatives

Candidate B retains Flink stateful streaming plus Spark history as a conditional alternative. Reopen it only under the [Flink reconsideration criteria](../architecture_comparison.md#flink-reconsideration-criteria). Pure Kappa and plain immutable Parquet generations remain documented alternatives; adding an engine or changing table format requires review rather than an automatic fallback.

## Consequences

Shared bounded functions and pinned snapshots simplify reference comparison and replayable correction. Repeated 24h scans, exact distinct shuffles and serial canonical commits may limit latency or replay capacity. Commit-owner failover intentionally pauses when the previous owner cannot be proven stopped. PostgreSQL/control availability and tested serving publication become correctness dependencies. Staged local development does not establish final distributed performance.

## Validation and open decisions

Before implementation, obtain architecture approval and separate authorization for the first prototype/module. Confirm canonical identity/conflict rules, selected feeds, lateness and repair budgets, window/serving contracts, object-store/version combination and infrastructure access. The prototype and subsequent experiments establish compatibility/performance after they are authorized; this ADR does not claim those gates have passed.

Acceptance of this ADR may retain explicit validation gates. Later acceptance of the tested storage combination, optimization or a Flink migration must record its evidence and any significant follow-on ADR. Until then, this record remains proposed. No application code, deployment, benchmark or recovery experiment was performed as part of this refinement.
