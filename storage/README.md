# Phase 2 storage foundation

**Status: unvalidated M04 implementation draft; offline tests pass, infrastructure acceptance BLOCKED.** The owner's “M04 — Storage Foundation: Full Implementation” instruction authorizes M04a/b/c. Services are not running and remain user-operated; see [validation evidence and limitations](docs/validation.md). M04 is not declared complete until required service acceptance passes. M05/M06 implementation is excluded.

This module extends the existing local Bronze archive into a reproducible storage foundation. The accepted [Spark hybrid ADR](../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) remains unchanged. Project requirements, metric definitions and Phase 1 behavior remain authoritative in their existing documents; this module owns the detailed Phase 2 storage contracts.

| Responsibility | Phase 2 design |
| --- | --- |
| Bronze | Immutable original GDELT ZIPs, source-version manifests and parsing-batch manifests |
| Silver | Validated canonical facts, global deduplication, provenance, disputes and quarantine in Parquet-backed Iceberg |
| Gold | Exact bounded analytical windows, versioned baselines and coherent accepted generations in Iceberg |
| Catalog | Preferred PostgreSQL JDBC catalog, subject to runtime compatibility validation |
| Application control | Separate PostgreSQL state for acquisition/publication progress, operation receipts, invalidation and accepted-generation pointers |

SeaweedFS is the **preferred candidate pending M04a validation**, not an adopted production dependency. Only ordinary portable S3 storage is in scope; its catalog/table-management features are excluded.

## Start here

- [Retest and evidence report](docs/validation.md): verified local results, reproduced defect, missing dependencies and blocked acceptance. Read this first.
- [Architecture](docs/architecture.md): components, paths, module boundaries and deployment assumptions.
- [Data contracts](docs/data-contracts.md): identities, manifests, canonical data, layouts and retention.
- [Recovery and consistency](docs/recovery-and-consistency.md): state machines, barriers, ownership, reconciliation and generation visibility.
- [Implementation plan](docs/implementation-plan.md): M04a → M04b → M04c → M05, prototype matrix and acceptance evidence.
- [Operations](docs/operations.md): manual setup, role configuration, promotion, publication, ingestion/rebuild and acceptance commands.

## Current implementation boundary

[Phase 1 ingestion](../ingestion/README.md) already discovers/downloads sources, validates original ZIPs, stores local registrations, parses deterministic JSONL and publishes acknowledged Kafka batches with local resume files. Existing helpers are in [bronze/local.py](bronze/local.py) and [local.py](local.py). These are local filesystem helpers, not durable distributed storage.

Draft M04 code includes the S3 adapter, PostgreSQL application state, Bronze promotion/manifests, durable publication entry point, Spark/Iceberg Silver ingestion/rebuild, SQL metadata bridge and inspection/recovery commands. These paths have offline boundary coverage but have not been validated against the candidate services. [Phase 1 technical design](../ingestion/DESIGN.md) still describes standalone local behavior; `M04_REQUIRE_DURABLE=1` refuses its local publication boundary so durable work uses `python -m storage publish`.

## Status vocabulary and boundaries

- **Approved design baseline:** approved required behavior; implementation and validation status must be established separately.
- **Candidate pending validation:** a dependency/runtime choice without compatibility evidence.
- **Initial hypothesis:** a measurable starting layout or tuning choice, not an optimization result.
- **Deferred/future work:** outside M04a/M04b/M04c/M05, including M06 continuous consumption/checkpoint recovery and later multi-node deployment.

The user manually operates Docker. [Operations](docs/operations.md) supplies manual commands and a separate candidate Compose profile; the coding agent does not run them or change Docker daemon permissions. Small local tests do not establish distributed durability, scale or end-to-end exactly-once behavior.
