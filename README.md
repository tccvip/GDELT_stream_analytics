# Global News Event Stream Analytics with GDELT

Candidate A is the accepted Spark hybrid architecture under [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md). Phase 0 is complete. Phase 1 implements local ingestion, immutable Bronze, Kafka publication and historical replay. Spark, Silver/Gold, analytics and distributed deployment remain later work; storage compatibility and performance optimizations remain conditional.

M04 now has [application workflows and manual setup](storage/docs/operations.md) for durable Bronze and canonical Silver. [Service acceptance is blocked](storage/docs/validation.md) until the user-operated object store/PostgreSQL and pinned Spark profile are validated. This is not a distributed-readiness claim; Gold/M05 and continuous M06 processing remain unimplemented.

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
| Accepted architecture decision | [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) |
| Current architecture and conditional choices | [Architecture baseline](docs/architecture/recommended_architecture.md) |
| Data flow, writer coordination and publication | [Data flow](docs/architecture/data_flow.md) |
| Module boundaries | [Component responsibilities](docs/architecture/component_responsibilities.md) |
| Record/file identities, timestamps and validation | [Working data contracts](docs/data/preliminary_data_model.md) |
| Metric definitions and baseline formula | [Analytics specification](docs/project/business_problem.md) |
| Window algorithm and optimization path | [Window computation](docs/architecture/window_computation.md) |
| Existing source evidence | [Dataset analysis](docs/data/gdelt_dataset_analysis.md) |
| Current work sequence and first module | [Development roadmap](docs/planning/development_roadmap.md) |
| Later workload investigation | [Profiling procedure](docs/planning/gdelt_workload_profiling.md) |
| Storage integration validation | [Compatibility prototype](docs/planning/storage_compatibility_prototype.md) |
| M04 code and Phase 2 design; service acceptance pending | [Storage module](storage/README.md) |
| Quantitative experiments and recovery evaluation | [Experiment plan](docs/planning/experiment_plan.md) |

[Candidates](docs/architecture/architecture_candidates.md) and [comparison](docs/architecture/architecture_comparison.md) preserve Phase 0 decision history and diagrams. The old [Phase 0 completion plan](docs/planning/phase0_completion_plan.md) is superseded and imposes no entry requirements. Significant architecture changes use ADRs; routine implementation choices and contract clarifications belong with the relevant module, tests and existing specifications.
