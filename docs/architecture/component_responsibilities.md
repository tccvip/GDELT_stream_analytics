# Component responsibilities and interfaces

Status: proposed module boundaries. Implement one authorized module at a time after architecture review. These are responsibilities, not necessarily separate deployed services.

| Module | Owns | Inputs → outputs | Independent validation |
| --- | --- | --- | --- |
| M01: source discovery/download | Interval selection, manifest snapshots, retries, checksum validation and source gaps | GDELT manifests/URLs → immutable Bronze + ingestion ledger | Fixed-file rerun, HTTP failures, corrupt ZIP/checksum, delayed file and changed content |
| M02: contracts/normalization | Positional parsers, type/quality rules, canonical identities and country/label mappings | Raw row bytes + provenance → typed facts or quarantine | Codebook fixtures, trailing empty fields, leading zeros, invalid encoding, nulls and conflicting IDs |
| M03: broker publication/replay | Kafka row envelopes, stable routing, acknowledgements, rate control and replay isolation | Verified Bronze → dataset topics + offset barriers | Partial publish/restart, duplicates, backpressure and rate measurement |
| M04: canonical historical storage | Silver deduplication, snapshot/manifest versions and historical rebuild | Fixed Bronze manifests or normalized batches → canonical Silver | Same input twice, snapshot selection, cross-feed conflict and metadata restore |
| M05: analytical definitions/baselines | Country/category/attention/geography, rolling windows, denominators and burst formulas | Pinned Silver + historical cutoff → complete Gold/reference/baselines | Hand-calculated fixtures, zero/missing distinction, boundary times, distinct-document counts and leakage checks |
| M06: incremental analytics/recovery | Micro-batch plans or Flink state, progress, hot corrections and repair requests | Kafka + baseline versions + Silver → Gold revisions/repair queue | Late data, duplicate replay, executor/driver failure and recovery parity |
| M07: serving publication | Gold projection, retry deduplication, full-window authority and visibility | Complete Gold generations → ClickHouse serving views | Crash before marker, replay export, disappearing dimensions and historical/live handoff |
| M08: dashboard | Analyst views, consistent time/population labels, drill-down and freshness | Serving views + monitoring → versioned dashboard definitions | Required analytics panels and reproducible example queries |
| M09: observability/experiments | Metrics/log schema, run manifests, correctness audit and experimental reports | Component telemetry + controlled workload → evidence/artifacts | Counter consistency, timestamp definitions and repeatable experiment command |
| M10: deployment/integration | Local profiles, images, distributed manifests, secrets interfaces and runbooks | Versioned module artifacts/config → reproducible environments | Independent-node placement, distributed smoke test, teardown/restart and persistent storage |

Monitoring hooks and configuration contracts begin with each module; M09 does not defer all observability until the end. M10 defines portability interfaces early and implements infrastructure only in an authorized later phase.

## Control-plane boundaries

The ingestion ledger owns expected files and publication progress, not analytical truth. The catalog or committed file manifests own table visibility. Kafka owns log offsets within retention. Canonical Silver owns deduplicated input facts. Gold owns analytical generations and baseline provenance. Serving is a disposable projection. The dashboard has read-only query access and must not contain hidden correction logic.

One PostgreSQL process may host separate control and catalog schemas in Candidate A. That simplifies local operations but creates a shared availability dependency; document backups/restore and separate logical permissions. Do not add a REST catalog, schema registry, workflow platform or custom API merely to create service boundaries.

## Contract review checklist

Every module design specifies schema/envelope version, identity and grain, timestamp meaning, producer/consumer ownership, validation/error outcomes, retry/idempotency behavior, compatibility, configuration, telemetry, and representative fixtures. Changes that alter these contracts require explicit architectural review before consumers are modified.

Avoid long-lived unbounded stream joins across Events, Mentions and GKG initially. Required native trends can be computed independently; historical/event-article drill-down uses bounded joins. If live joined topic-by-category enrichment becomes a requirement, separately design join keys, unmatched-record retention, time bounds and correction behavior.

## Minimal observability contract

Per module expose processed/valid/invalid/duplicate counts, bytes, failures/retries and run IDs. Ingestion adds expected/verified/missing files and availability delay; broker/consumers add offsets and lag; compute adds processed rates, batch duration, shuffle/state/checkpoint metrics as applicable; serving adds publication backlog, query latency and visible source cutoff. Capture CPU, RSS, disk I/O and network use for experiments.

Use low-cardinality metric labels such as dataset/feed/module/status. File checksums, URLs, record IDs, detailed parse errors and snapshot IDs belong in structured logs or manifests, not Prometheus labels. Dashboard completeness derives from the ledger and consumed offset barriers, not a successful HTTP health check.
