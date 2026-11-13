# Data flow, consistency and recovery

Status: working operational design for Candidate A under [accepted ADR-001](adr/ADR-001-spark-hybrid-baseline.md). Refine implementation details through module/integration tests. Candidate B notes are historical reference only. Phase 1 local archive/publication resume is tested as described in the [ingestion module](../modules/ingestion.md); Spark, table and serving recovery remain untested. This design is not a Phase 1 entry requirement.

The approved Phase 2 [storage contracts](../../storage/docs/data-contracts.md) and [recovery specification](../../storage/docs/recovery-and-consistency.md) refine the storage portions below; M04 application code is present but service acceptance is pending. Their explicit acquisition states, completed-publication barrier conditions and multi-table generation reader contract govern Phase 2. Local Phase 1 registrations/progress are not yet remote Bronze or PostgreSQL application state. M04b establishes producer publication completion; M06 will separately validate consumer processing/checkpoints.

## Historical and incremental paths

```mermaid
sequenceDiagram
    participant I as Discovery/downloader
    participant B as Bronze store
    participant L as Control ledger
    participant K as Kafka
    participant S as Spark canonical commit owner
    participant V as Silver tables
    participant G as Gold publications
    participant C as Serving publisher/ClickHouse
    I->>L: Register expected file and source metadata
    I->>B: Write verified checksum-addressed original
    I->>L: Mark verified and record checksum
    B->>K: Publish raw row envelopes with stable IDs
    K-->>L: Record acknowledged publication progress and offset barriers
    K->>S: Read a checkpointed micro-batch range
    S->>L: Persist operation intent before canonical mutation
    S->>V: Validate and idempotently upsert canonical facts
    S->>L: Persist batch plan and pinned Silver snapshot IDs
    S->>G: Commit complete affected-window generations
    S->>L: Conditionally accept complete Gold generation
    Note over S,K: Query can advance checkpoint after durable analytical commit
    G->>C: Retryable complete-generation export
    C->>C: Stage and verify complete payload
    C->>L: Recheck head and authorize activation
    L-->>C: Monotonic activation sequence
    C->>C: Publish authorized visibility marker
```

The diagram is logical; a Kafka acknowledgement is observed by the publisher, which updates the ledger. The ledger and Kafka are not one atomic transaction. Ledger progress therefore supports safe retries, not a claim of exactly-once file publication.

Historical jobs follow Bronze → bounded Spark staging → canonical commit owner → Silver/Gold with the same normalization/window definitions; Kafka is used for controlled replay rather than being compulsory for bulk backfill. Every job records its exact file manifest and input snapshots. Workers may compute in parallel; canonical commits are initially serialized as described below. Bronze, not Kafka retention, is the long-term rebuild source.

## Ingestion state and completeness

File states: discovered → downloading → checksum-verified → publishing → published, with retryable failure, quarantine and unresolved-gap outcomes. Write Bronze under content-addressed names. Verify provider size/MD5 when available, calculate SHA-256, validate ZIP integrity, and register the object only after upload succeeds. Retry download errors with bounded concurrency/backoff; do not mark 404 as an empty file.

A latest-file cursor cannot recover skipped updates after downtime. Reconcile the selected date range using archived manifests and a durable expected-slot ledger. Maintain status for each dataset/feed/quarter-hour. Preserve missing status instead of inventing a zero count. An unchanged file rerun reuses identity; changed content under one URL is retained as a new raw version and flagged.

Publish rows only after Bronze durability. A crash after Kafka acknowledges rows but before ledger progress persists may republish them. Transport/business keys and canonical upserts must absorb this. A file-complete entry contains the producer's acknowledged per-partition offset barriers; analytics can claim that file is consumed only when its processed offsets cover those barriers. A single completion message alone cannot order all Kafka partitions globally.

Process counts distinguish valid rows, quarantine rows, duplicates/conflicts and unconsumed rows. Publish source completeness by metric: topic rankings need the selected GKG feeds; category metrics need Events; event-attention needs Mentions, plus Events only if enriched. Do not let a missing unrelated dataset falsely label every metric complete or incomplete. `source_complete` and `quality_complete` are distinct: a downloaded file with quarantined required rows is source-available but analytically degraded. Strict complete-window burst rankings withhold degraded windows until resolution; exploratory partial results disclose exclusions.

## Writer ownership and fencing

**One canonical commit owner initially.** This is a logical role of one managed Spark driver/control loop, not a new orchestration product. It alone has canonical catalog/control write permissions and serializes Silver mutations, Gold commits and acceptance. Workers have read access plus write access to isolated staging namespaces. Historical and repair jobs cannot bypass this role with direct canonical MERGE, compaction or publication-marker writes. Physical tasks/executors still run distributed; serialization concerns authoritative commits and their dependencies.

Initially stage immutable Parquet payloads/manifests outside canonical table prefixes. Worker database roles can read canonical catalog metadata but cannot update its tables or authoritative control heads; object credentials permit canonical reads and staging-prefix writes only. An Iceberg namespace name by itself is not an access-control/fencing boundary. A future staging catalog would need separate permissions, not shared canonical writer credentials. The storage prototype verifies these negative permission cases.

Here “workers” means independent staging jobs. Owner-managed Spark write executors require scoped canonical data-file write access for the owner's Iceberg write; they have no independent canonical commit/acceptance authority. The [Phase 2 permission matrix](../../storage/docs/recovery-and-consistency.md#canonical-ownership-and-permissions) makes that distinction explicit.

| Actor | Allowed work | Coordination rule |
| --- | --- | --- |
| Live query | Read Kafka, normalize and submit fact changes; compute assigned hot windows | Commit owner applies one micro-batch plan at a time; checkpoint success waits for its hot publications or an accepted covering replacement |
| Historical batch | Read frozen Bronze manifests, stage facts and closed-window/baseline candidates | Commit owner deduplicates/merges facts, then assigns snapshot-pinned windows; overlap with live/repair is queued, never overwritten blindly |
| Late-data repair | Read durable dirty-window queue; stage recomputation from current approved inputs | Claim each affected window explicitly; live work for that key waits or is superseded; unrelated staging may continue |
| Maintenance | Stage compaction/retention proposals | Canonical commits use the same owner; respect protected snapshot/plan references |
| Serving publisher | Read accepted Gold, stage rows, verify and publish authorized activations | Cannot accept a candidate or change canonical facts; uses an ordered activation protocol below |

Use a whole-window ownership key `K=(metric_id,metric_version,identity_policy_version,population,time_basis,width,window_end)`. Dimensions belong to the generation payload, not separate ownership keys; otherwise a partial dimension replacement could leak stale rows. Historical bootstrap assigns a closed range, live computation owns eligible unsealed ends, and repair takes a specifically registered key/range. Old windows normally remain batch-authoritative; release to live is explicit and only permitted while the window is hot. There is no automatic "stream wins" or "batch wins" rule based on finishing time.

PostgreSQL control rows record owner job, `authority_epoch`, lease expiry, `input_revision`, baseline/completeness revisions and accepted publication head. Claim/renew/transfer uses short row-lock transactions with database time; acquiring multiple keys uses deterministic order. A takeover increments the epoch. A candidate carries its key, epoch, job and exact expected revisions. Acceptance is a compare-and-set transaction: owner/epoch/lease, revisions, validation status and expected previous head must still match. A stale token or changed input is rejected and the key is requeued from a new plan; a valid unchanged retry retains its publication ID. These are proposed application rules using [PostgreSQL row locks](https://www.postgresql.org/docs/current/explicit-locking.html).

Every canonical change records dirty keys for old and new contributions. A source-coverage correction can invalidate a window even without new fact rows. A live batch initially keeps canonical mutation and hot-window acceptance serialized before the next Silver mutation; long historical/repair calculations can stage outside this critical sequence and must pass revision validation when they return. Chunk repairs and prioritize live work with a bounded repair budget; both queue age and starvation require measurement.

**A lease alone is insufficient fencing for Iceberg.** [Iceberg optimistic concurrency](https://iceberg.apache.org/docs/latest/reliability/) protects table commits, not this application's window epochs. It does not automatically consult PostgreSQL ownership tokens. Expiring a worker lease fences its candidate at acceptance, but must not authorize a second canonical writer while an old driver might still commit. Commit-owner replacement requires confirming the old process is stopped and resolving in-flight/unknown catalog commits before activating the new owner. If termination cannot be confirmed, pause canonical writes and publication; prefer a visible outage over split-brain mutation. Automated takeover with stronger catalog-enforced fencing is future work, not a claimed property of JDBC catalog.

## Event-time windows and baseline flow

Candidate A reads canonical Silver snapshots in bounded mode after each micro-batch that changes eligible inputs or scheduled boundaries. The exact 15m/1h/24h algorithm, endpoint enumeration, scan-cost model and intermediate-cell optimization are specified in [window computation](window_computation.md). Full-window replacement also handles disappearing dimensions; copying only changed positive rows is insufficient.

A scheduler advances eligible window ends every 15 minutes, including valid empty-source windows. Lack of Kafka rows alone does not prove an empty news window. It may indicate a missing file or failed publisher. Skip data scans on empty micro-batches unless a scheduled window/publication transition is due. Mark partial coverage visibly and withhold complete-window burst eligibility when required slots are absent.

The proposed hot correction horizon is two hours of window-end age, to be calibrated from observed delays. It is separate from the 24-hour window width. Late facts inside it trigger recomputation; older facts enter canonical Silver and a durable repair queue. Scheduled bounded repair processes affected windows of all widths, not just the fact's day. Reopening an old window also identifies dependent baseline/score generations for versioned recomputation; never mutate their provenance silently.

Apply that cutoff to affected window ends, not blindly to fact age: a fact arriving three hours late can still change a current 24-hour window while its old 15-minute window needs repair. Completeness gates and correction queues must account for both outcomes.

Baselines read pinned canonical inputs strictly earlier than the scored interval. Write and validate a full baseline version before activation. Live scoring references a fixed compatible version; historical evaluation reconstructs an as-of baseline schedule. Current counts and denominator must have the same source population and completeness policy.

## Commit and publication protocol

Generation states are `PLANNED → STAGED → VALIDATED → ACCEPTED → EXPORTED → SERVING_ACTIVE`, with `REJECTED/SUPERSEDED` outcomes. The accepted Gold head and serving-active head are separate pointers: serving may lag accepted analytical output, but must expose its actual cutoff. Iceberg table files/snapshots alone do not confer acceptance. Consumers use registered heads/manifests, not all rows under a Gold prefix.

1. Persist an operation intent **before** canonical mutation. For live input its ID includes query epoch/batch ID and Kafka offset ranges; historical/repair input uses run/manifest identity. Include parser/identity policy, candidate old/new dirty keys and source evidence. A fresh checkpoint creates a new query epoch.
2. The canonical owner deduplicates and applies deterministic Silver changes, preserving conflict/quarantine outcomes. Record per-table operation receipts/snapshot IDs and a full input vector; mark dependent keys dirty and advance their revisions. A pending or uncertain mutation blocks acceptance of dependent windows until reconciled. No cross-table/ledger transaction is presumed. On a crash after an Iceberg commit but before its receipt, inspect operation metadata/current canonical content and resolve the outcome; never blindly repeat an append after a timeout. The [compatibility prototype](../planning/storage_compatibility_prototype.md) must prove this recovery path.
3. Claim affected keys and persist plans with authority epoch, input/completeness revisions, baseline version, clock F and stable publication IDs. Compute from the pinned input vector in staging. Do not silently recalculate a retry using a newer baseline/current clock. If a plan is invalidated, explicitly supersede it and create a new revision.
4. Validate complete payloads, exact dimensional-key uniqueness, expected counts/hash, denominator and source/quality status. The owner commits Gold candidate data and registers the manifest/snapshot references. Then atomically validate the expected control state and advance the accepted head in PostgreSQL. Lost-lease/changed-revision candidates remain invisible even if their Gold objects exist. Per-table commits need not all succeed simultaneously; acceptance requires all referenced outputs to exist.
5. A lost acknowledgement after acceptance is resolved by querying the same publication/operation ID. Return live micro-batch success only when its planned hot outputs are accepted or covered by an accepted replacement with the required input revision; beyond-hot work must have a durable dirty/repair entry. Source re-execution is allowed, but must not increase canonical counts. Serving export is asynchronous and does not hold the Kafka checkpoint open.
6. Export accepted full-window payloads to ClickHouse under immutable publication identity; deduplicate repeated staging rows by publication/dimension. Verify exact unique-key count/hash and an explicit empty-window marker before activation. For cross-metric panels requiring one coherent release, use a release manifest listing all required window publications; individual table writes do not provide that coherence automatically.
7. An activation request rechecks that its publication is the currently authorized accepted head. PostgreSQL allocates a monotonic per-key activation sequence only after verification; rejected/superseded candidates cannot allocate one. The ordered serving publisher mirrors the authorized marker. Serving views choose the greatest valid activation sequence, then exactly its publication rows, including the empty-result case. A delayed retry with an older sequence cannot displace a newer visible generation. A publication authorized before a correction may remain the last good as-of result until the replacement is exported; display backlog/pending correction rather than implying it is current.

The serving publisher has sole marker-write permissions and initially operates as one ordered writer. On restart it resumes authorized activations and reconciles existing markers; it does not invent visibility from staged payloads. Activations authorized just before a control-head change can arrive later in ClickHouse: this is bounded serving lag, not permission for an unaccepted candidate to appear. Ordering and read routing must be tested under the fault schedule. Exactly-once end-to-end processing is **not** claimed by this proposed protocol.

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
