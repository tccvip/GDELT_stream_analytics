# Global News Event Stream Analytics with GDELT

A distributed platform for historical and streaming analysis of global news events, media attention, themes and entities.

**Phase 0 is complete. Phase 1 is ready to begin with the offline Events parser.** The project owner approved Candidate A as the working architecture baseline in [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md).

The baseline uses immutable Bronze archives, Kafka transport/replay, shared Spark batch and Structured Streaming processing, canonical Silver and versioned Gold, analytical serving and monitoring. Initial rolling analytics use bounded recomputation. Iceberg/PostgreSQL JDBC catalog/object-storage compatibility remains to be validated during storage implementation; intermediate 15-minute aggregates remain an optional measured optimization. Candidate B is retained as historical alternative documentation, not an active implementation path.

Development starts locally on Ubuntu with small, independently tested modules. Final distributed storage/processing and Kubernetes or cloud deployment remain coursework requirements. Profiling, benchmarks, recovery behavior and storage compatibility have not been demonstrated by the architecture documents.

## Start here

The [development roadmap](docs/planning/development_roadmap.md#first-task--m02-offline-events-row-parser) defines the first task's interface, inputs, outputs, tests and acceptance criteria. It requires no deployed services, seven-day profile or complete positional field mapping. This transition performs documentation cleanup; it does not claim a parser already exists.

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
| Quantitative experiments and recovery evaluation | [Experiment plan](docs/planning/experiment_plan.md) |

[Candidates](docs/architecture/architecture_candidates.md) and [comparison](docs/architecture/architecture_comparison.md) preserve Phase 0 decision history and diagrams. The old [Phase 0 completion plan](docs/planning/phase0_completion_plan.md) is superseded and imposes no entry requirements. Significant architecture changes use ADRs; routine implementation choices and contract clarifications belong with the relevant module, tests and existing specifications.
