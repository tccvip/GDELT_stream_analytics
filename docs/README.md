# Documentation index

Start here. Requirements and architecture decisions are listed in the root [README](../README.md#authoritative-documentation).

**Target architecture (accepted 2026-12-11, not implemented): B′, continuous slot-incremental Spark.**
- Decision: [ADR-008](architecture/adr/ADR-008-continuous-slot-incremental-spark.md). Overview: [architecture baseline](architecture/recommended_architecture.md). All ADRs: [ADR index](architecture/adr/README.md).
- Design: [data flow](architecture/data_flow.md), [window computation](architecture/window_computation.md), [serving contract](modules/phase4.md#b-target-serving-contract-m05-v3).
- Plan: [migration plan](planning/development_roadmap.md#b-migration-plan) and [qualification protocol](planning/experiment_plan.md#b-latency-and-qualification-protocol).
- The running deployment uses the **legacy frozen-epoch** path, which stays in use until B′ passes qualification.
