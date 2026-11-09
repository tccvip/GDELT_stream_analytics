# Phase 1 ingestion

The ingestion component implements historical source download, archive validation, incremental Kafka publication and rate-controlled historical replay for six GDELT dataset/feed streams. It preserves immutable raw Bronze and rebuildable parsing artifacts; downstream distributed processing remains separate.

Detailed module-local documentation is canonical:

- [Module overview and code organization](../../ingestion/README.md)
- [Technical design, contracts and recovery semantics](../../ingestion/DESIGN.md)
- [Setup and operations](../../ingestion/OPERATIONS.md)

Project-wide context remains in [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) and the [data contracts](../data/preliminary_data_model.md).
