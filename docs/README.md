# Documentation index

Start here. Requirements and architecture decisions are listed in the root [README](../README.md#authoritative-documentation).

**Target architecture (accepted 2026-12-11; partially implemented locally, not deployed): B′, continuous slot-incremental Spark.**
- Decision: [ADR-008](architecture/adr/ADR-008-continuous-slot-incremental-spark.md). Overview: [architecture baseline](architecture/recommended_architecture.md). All ADRs: [ADR index](architecture/adr/README.md).
- Design: [data flow](architecture/data_flow.md), [window computation](architecture/window_computation.md), [serving contract](modules/phase4.md#b-target-serving-contract-m05-v3).
- Plan: [migration plan](planning/development_roadmap.md#b-migration-plan) and [qualification protocol](planning/experiment_plan.md#b-latency-and-qualification-protocol).
- The running deployment uses the **legacy frozen-epoch** path, which stays in use until B′ passes qualification.

## Current status

| Area | State |
|---|---|
| B′ M1 analytics (2026-12-12) | **PARTIALLY QUALIFIED**, local only, not deployed. R1 passed on real P11 data. The assembler is promoted to `storage/gold_assembly.py`. R5 was stopped on purpose; open: `m05-v1` endpoints 26–31 and all `m05-v2` endpoints. See the [M1 qualification](verification/m1_qualification.md) |
| B′ M2 storage: X1 Iceberg on GCS (2026-12-12) | **PASS** on GKE in a scratch bucket and catalog: Workload Identity, merge-on-read, compaction, expiry, restart and concurrency checks; commit p95 1.03 s against the 2 s gate. Four configuration findings for B′ production; F5 is fixed in `storage.spark`. A permanent B′ warehouse passed a smoke test. No production workload uses it. See the [X1 record](verification/x1_gcs_qualification.md) |
| B′ M6 bootstrap (2026-12-12) | **Implemented, locally qualified** on synthetic data (16/16), plus a real-data run on the 8-slot P11 sample (oracle equal at 03:45). Not cloud-qualified, not deployed. Includes the two-day dataset inventory, the cloud replay plan and UNRESOLVED-operation reconciliation (25/25 real-failure checks). See the [M6 record](verification/m6_bootstrap_qualification.md) |
| B′ M3/M4 incremental slice (2026-12-12) | **Implemented, not qualified**, local only, not deployed. End-to-end-tested locally (28/28 for scenarios A–D and F, run4) before later changes that have passed unit and isolated PostgreSQL trigger tests but no end-to-end run. Incremental-versus-rebuild comparison (E) not run; recovery of the paused test operation is unverified. Paused. See the [interim record](verification/m3_local_incremental_qualification.md) |
