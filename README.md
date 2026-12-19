# Global News Event Stream Analytics with GDELT

A distributed platform that answers one question about global news: *which topics increased most strongly in the latest window relative to historical behavior?* It ingests GDELT 2.0 (Events, Mentions, GKG), computes exact 15-minute, 1-hour and 24-hour sliding-window analytics, and ranks bursts against a 28-day same-time baseline.

Course project for **IT4931 — Big Data Storage and Processing**.

| Member | Student ID |
| --- | --- |
| Tang Tran Manh Hung | 20230037 |
| Mai Le Phu Quang | 20230058 |
| Truong Cong Canh | 20230017 |

## Final report and slides

| Deliverable | PDF | Source |
| --- | --- | --- |
| Final report | [main.pdf](docs/report_final/latex/main.pdf) | [Markdown](docs/report_final/FINAL_REPORT_CONCISE.md), [LaTeX](docs/report_final/latex/) |
| Defense slides | [main.pdf](docs/report_final/slides_latex/main.pdf) | [LaTeX](docs/report_final/slides_latex/) |

To rebuild either PDF, run `./build.sh` in its LaTeX folder (needs TeX Live with `latexmk`). The report's chapters are generated from the Markdown. After editing it, run `python3 tools/md2tex.py ../FINAL_REPORT_CONCISE.md .` in `docs/report_final/latex/` first.

## Architecture

The accepted architecture is **continuous slot-incremental Spark**, called B′ in the design documents ([ADR-008](docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md)):
- **Historical bootstrap:** create-only Bronze on GCS → Spark batch → Iceberg Silver and Gold. It bypasses Kafka.
- **Live path:** Bronze → Kafka → Spark Structured Streaming (Silver) → a separate Gold driver → Iceberg Gold on GCS.
- **Shared by both:** one transformation codebase, one serialized writer, and PostgreSQL as the control plane (Iceberg catalog, slot ledger, write operations).
- **Serving (designed, not built):** release-gated ClickHouse → Grafana.

## Status (2026-12-14)

Measured on GKE with two worker nodes, unless stated otherwise:
- **2-day bootstrap (2.73 GB compressed):** exact match with the reference oracle, 0/0 differences across 779,541 window rows.
- **9-day bootstrap (11.07 GB compressed, 35.55 GB uncompressed):** every integrity check passed; no oracle was run.
- **Four live runs:** identical results of 94,771 Silver rows and equal row counts in all eight Gold tables, across 1 or 2 workers, two input rates and one injected worker kill.
- **Worker-pod kill (n = 1):** 0 lost records and 0 duplicate outputs.

Known gaps:
- **Freshness:** the 120 s p95 objective is **not met**. Publish-to-Gold latency is 11–12 minutes at best.
- **Verification:** no oracle has been run on the GKE stream output, and the stream-driver and publisher kills were tested only locally.
- **Serving:** the Grafana view in the report is a one-off static copy of the 9-day results.

The report's Chapter 7 lists every limitation. For design, operations and verification records, start at the [documentation index](docs/README.md).

## Development history

The project began as a local Spark prototype ([ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md)) and moved to the current architecture on 2026-12-11. The earlier phases remain documented with their own evidence:
- **Phase 1:** local ingestion, Kafka publication and historical replay (below).
- **Phase 2:** Bronze, Silver and bounded Gold: [overview](docs/modules/phase2.md), [final verification](storage/docs/phase2-final-verification.md).
- **Phase 3:** Structured Streaming and checkpoint recovery: [guide](docs/modules/phase3.md), [verification](docs/modules/phase3-verification.md).
- **Phase 4:** legacy ClickHouse publication and Grafana dashboard: [guide](docs/modules/phase4.md), [runbook](docs/operations/phase4.md), [verification](docs/modules/phase4-verification.md).

SeaweedFS Bronze ([ADR-002](docs/architecture/adr/ADR-002-prototype-bronze-append-only.md)) is superseded for new deployments by GCS Bronze ([ADR-005](docs/architecture/adr/ADR-005-bronze-on-gcs.md)).

## Phase 1 ingestion

The canonical component documentation lives alongside its implementation:

- [Ingestion overview](ingestion/README.md): scope, workflows and code organization.
- [Technical design](ingestion/DESIGN.md): interfaces, data contracts and delivery semantics.
- [Operations](ingestion/OPERATIONS.md): prerequisites, local Kafka, commands, tests and troubleshooting.

Run from the repository root using `python3 -m ingestion`; prepare the environment using the operational guide. Historical download, incremental publication and historical replay are separate operations. Local fixture/Kafka tests do not establish distributed readiness or scalability.

## Authoritative documentation

| Topic | Document |
| --- | --- |
| Project context and current state | [Project context](docs/project/project_context.md) |
| Mandatory coursework scope | [Requirements](docs/project/requirements.md) |
| Accepted architecture decisions | [ADR index](docs/architecture/adr/README.md). Target: [ADR-008 (B′)](docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md); engine baseline: [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) |
| Target architecture (B′) | [Architecture baseline](docs/architecture/recommended_architecture.md) |
| Data flow, slot ledger, handoff, recovery | [Data flow](docs/architecture/data_flow.md) |
| Module boundaries | [Component responsibilities](docs/architecture/component_responsibilities.md) |
| Record/file identities, timestamps and validation | [Working data contracts](docs/data/preliminary_data_model.md) |
| Metric definitions and baseline formula | [Analytics specification](docs/project/business_problem.md) |
| Exact slot-incremental Gold, `m05-v3` | [Window computation](docs/architecture/window_computation.md) |
| Window-scoped quality `m05-v2` | [ADR-007 §7](docs/architecture/adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative) |
| B′ migration plan | [Roadmap](docs/planning/development_roadmap.md#b-migration-plan) |
| Existing source evidence | [Dataset analysis](docs/data/gdelt_dataset_analysis.md) |
| Current work sequence and first module | [Development roadmap](docs/planning/development_roadmap.md) |
| Later workload investigation | [Profiling procedure](docs/planning/gdelt_workload_profiling.md) |
| Storage integration validation | [Compatibility prototype](docs/planning/storage_compatibility_prototype.md) |
| Phase 2 scope, module relationships and documentation map | [Phase 2 overview](docs/modules/phase2.md) |
| Storage implementation and detailed runbooks | [Storage module](storage/README.md) |
| Phase 2 executed evidence and outstanding acceptance | [Final verification and addendum](storage/docs/phase2-final-verification.md) |
| Phase 3 implementation and execution | [Processing guide](docs/modules/phase3.md), [runbook](docs/operations/phase3.md), [verification](docs/modules/phase3-verification.md) |
| Quantitative experiments and recovery evaluation | [Experiment plan](docs/planning/experiment_plan.md) |

[Candidates](docs/architecture/architecture_candidates.md) and [comparison](docs/architecture/architecture_comparison.md) preserve Phase 0 decision history and diagrams. The old [Phase 0 completion plan](docs/planning/phase0_completion_plan.md) is superseded and imposes no entry requirements. Significant architecture changes use ADRs; routine implementation choices and contract clarifications belong with the relevant module, tests and existing specifications.
