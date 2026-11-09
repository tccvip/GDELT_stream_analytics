# Data flow, consistency and recovery

Status: proposed operational contract, primarily for [Candidate A](architecture_candidates.md). Candidate B differences appear below. No recovery behavior has yet been tested.

## Historical and incremental paths

```mermaid
sequenceDiagram
    participant I as Discovery/downloader
    participant B as Bronze store
    participant L as Control ledger
    participant K as Kafka
    participant S as Spark live query
    participant V as Silver tables
    participant G as Gold publications
    participant C as Serving publisher/ClickHouse
    I->>L: Register expected file and source metadata
    I->>B: Write verified checksum-addressed original
    I->>L: Mark verified and record checksum
    B->>K: Publish raw row envelopes with stable IDs
    K-->>L: Record acknowledged publication progress and offset barriers
    K->>S: Read a checkpointed micro-batch range
    S->>V: Validate and idempotently upsert canonical facts
    S->>L: Persist batch plan and pinned Silver snapshot IDs
    S->>G: Commit complete affected-window generations
    S->>L: Mark analytical batch committed
    Note over S,K: Query can advance checkpoint after durable analytical commit
    G->>C: Retryable complete-generation export
    C->>C: Verify rows, then publish visibility marker
```

The diagram is logical; a Kafka acknowledgement is observed by the publisher, which updates the ledger. The ledger and Kafka are not one atomic transaction. Ledger progress therefore supports safe retries, not a claim of exactly-once file publication.

Historical jobs follow Bronze → bounded Spark → Silver → Gold with the same normalization/window definitions; Kafka is used for controlled replay rather than being compulsory for bulk backfill. A historical job locks its partition/window ownership or stages a separate generation so it cannot race the live writer. Every job records its exact file manifest and input snapshots.

## Ingestion state and completeness

File states: discovered → downloading → checksum-verified → publishing → published, with retryable failure, quarantine and unresolved-gap outcomes. Write Bronze under content-addressed names. Verify provider size/MD5 when available, calculate SHA-256, validate ZIP integrity, and register the object only after upload succeeds. Retry download errors with bounded concurrency/backoff; do not mark 404 as an empty file.

A latest-file cursor cannot recover skipped updates after downtime. Reconcile the selected date range using archived manifests and a durable expected-slot ledger. Maintain status for each dataset/feed/quarter-hour. Preserve missing status instead of inventing a zero count. An unchanged file rerun reuses identity; changed content under one URL is retained as a new raw version and flagged.

Publish rows only after Bronze durability. A crash after Kafka acknowledges rows but before ledger progress persists may republish them. Transport/business keys and canonical upserts must absorb this. A file-complete entry contains the producer's acknowledged per-partition offset barriers; analytics can claim that file is consumed only when its processed offsets cover those barriers. A single completion message alone cannot order all Kafka partitions globally.

Process counts distinguish valid rows, quarantine rows, duplicates/conflicts and unconsumed rows. Publish source completeness by metric: topic rankings need the selected GKG feeds; category metrics need Events; event-attention needs Mentions, plus Events only if enriched. Do not let a missing unrelated dataset falsely label every metric complete or incomplete.

## Event-time windows and baseline flow

Candidate A reads canonical Silver snapshots in bounded mode after each nonempty micro-batch. For a fact at time `t`, affected window ends satisfy `T-W <= t < T`, aligned every 15 minutes. Recompute all groups for each affected metric/window within the hot correction horizon and at or before the current source-observation frontier. Full-window replacement also handles disappearing dimensions; copying only changed positive rows is insufficient.

A scheduler advances eligible window ends every 15 minutes, including valid empty-source windows. Lack of Kafka rows alone does not prove an empty news window. It may indicate a missing file or failed publisher. Skip data scans on empty micro-batches unless a scheduled window/publication transition is due. Mark partial coverage visibly and withhold complete-window burst eligibility when required slots are absent.

The proposed hot correction horizon is two hours of window-end age, to be calibrated from observed delays. It is separate from the 24-hour window width. Late facts inside it trigger recomputation; older facts enter canonical Silver and a durable repair queue. Scheduled bounded repair processes affected windows of all widths, not just the fact's day. Reopening an old window also identifies dependent baseline/score generations for versioned recomputation; never mutate their provenance silently.

Apply that cutoff to affected window ends, not blindly to fact age: a fact arriving three hours late can still change a current 24-hour window while its old 15-minute window needs repair. Completeness gates and correction queues must account for both outcomes.

Baselines read pinned canonical inputs strictly earlier than the scored interval. Write and validate a full baseline version before activation. Live scoring references a fixed compatible version; historical evaluation reconstructs an as-of baseline schedule. Current counts and denominator must have the same source population and completeness policy.

## Commit and publication protocol

1. Identify a micro-batch by persistent query epoch and batch ID, alongside Kafka start/end offsets and schema/metric versions. A new checkpoint must get a new epoch.
2. Deduplicate within the batch and apply deterministic Silver MERGEs using canonical keys; same-key conflicting payloads are surfaced. Quarantine invalid rows with byte references. No record vanishes solely because it is too old for the hot path.
3. Under one writer lease for affected ranges, persist a retry plan containing Silver snapshot IDs, affected windows, baseline versions, observation frontier, and stable publication IDs. A retry uses the persisted plan rather than a changing current-time baseline.
4. Compute complete metric/window generations and commit durable Gold data. Register a complete publication only after all required outputs and validation totals exist. Cross-table commits are not assumed atomic; an unfinished publication is invisible and retryable.
5. Return successful analytical completion only after Gold and the control state are durable. If the ledger update fails after Gold commits, retry must discover/reuse the same publication. Duplicate execution is allowed; canonical visible values must not multiply.
6. Export Gold independently to ClickHouse. Stage all rows, deduplicate retries by publication and dimension identity, verify expected key count/hash, and only then add a complete visibility marker. A zero-result window also needs a marker.
7. Serving views select the latest authorized complete publication for a whole metric/window, then deduplicate its rows. A repaired window takes authority from the stream writer via a monotonic authority epoch/lease. Stale stream attempts cannot replace a batch-authoritative generation. A later repair receives a new authority epoch.

ClickHouse background replacement alone is not a correctness boundary. Use an explicitly tested `FINAL` or equivalent version-selection view. Multi-table data/marker insertion is not assumed transactional. Initially route verification and reads to one consistent serving node; adding replicas requires a tested publication/read-consistency policy so markers cannot become visible before their data on a lagging replica. Gold remains the source of truth throughout.

This protocol is a design that still requires implementation/fault testing. Kafka's [external-sink semantics](https://kafka.apache.org/41/design/design/), Spark's [`foreachBatch` guarantees](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html), and ClickHouse's [replacement behavior](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree) explain why component-level guarantees alone are insufficient.

## Failure matrix

| Failure | Expected recovery design | Evidence needed |
| --- | --- | --- |
| Downloader before/after object upload | Retry; orphan unregistered uploads remain invisible; reconcile by checksum | Same verified objects, visible gaps and attempt history |
| Publisher after partial acknowledgements | Resume/replay stable row envelopes; canonical deduplication absorbs duplicates | Producer counts, source IDs, Kafka offsets and unchanged canonical totals |
| Spark executor loss | Retry distributed task; shared checkpoints/facts persist | Task retry timeline, identical final window reference |
| Spark driver after Silver but before Gold | Relaunch same query/checkpoint; reuse recorded plan or safely finish interrupted batch | Snapshot IDs, batch IDs, offset ranges and no visible half-publication |
| Gold committed but serving unavailable | Keep Gold; export backlog catches up using stable publication IDs | Backlog age, query freshness and no additive duplicate totals |
| Crash during serving staging | Incomplete publication stays hidden; repeat rows then verify before marker | Correct old publication visible until complete new one |
| Kafka offsets expire or checkpoint is lost | Alert; restore retained checkpoint when valid, otherwise replay Bronze into isolated epoch and reconcile | Explicit replay manifest and generation switch; no silent skip-to-latest |
| Catalog/ledger unavailable | Stop authoritative commits; buffer within broker retention; restore metadata backup | Outage behavior and recovery point; object files alone do not restore catalog pointers |
| Object-store node loss | Storage replication/repair maintains access within configured fault tolerance | Placement, replica health and read/write/recovery evidence |
| Schema/encoding anomaly | Preserve bytes, quarantine and count; repair only with versioned parsing policy | Accounted input totals and reproducible corrected outputs |

## Candidate B differences

Flink checkpoints source offsets and keyed state, emitting result revisions through its transactional Kafka sink; an external ClickHouse materializer still follows the retry-safe publication rules. Spark writes Parquet generations and registers complete manifests instead of Iceberg snapshots. Baseline distribution and activation are explicit additional interfaces. Batch authority covers whole sealed windows; provisional/history views never overlap additively. See [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/) and [Kafka connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/).

## Retention and operational boundaries

Kafka retention must exceed expected outages plus catch-up time and experiment needs; proposed local short retention and final multi-day retention require measured disk sizing. Keep checkpoint namespaces per job/epoch, durable storage and a documented restart command. Back up catalog/control metadata and record restore steps. Retain baseline/input versions through the reproducibility horizon. Compaction and snapshot expiry must respect active readers, repair plans and experiment snapshots.

All endpoints, bucket names, paths, secrets and worker settings are supplied by environment configuration. A local file checkpoint is sufficient only for local tests; driver/node recovery tests require storage surviving that failure. Pod restarts without durable state do not establish correct recovery.
