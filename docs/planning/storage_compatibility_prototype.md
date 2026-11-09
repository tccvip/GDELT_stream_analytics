# Planned Spark–Iceberg storage compatibility prototype

Status: design specification only; not authorized for execution by the current documentation task. Iceberg remains the preferred format under [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md), subject to this gate. No compatible version set or storage implementation has yet been proven.

## Scope and version manifest

Validate one pinned combination of Spark, Scala binary version, JDK, Python/PySpark, Iceberg runtime/extensions, PostgreSQL server/JDBC driver, Iceberg JDBC catalog and the selected S3-compatible store. SeaweedFS is the provisional first storage candidate, not an approved selection. Record storage topology/release, images/digests, endpoint/region/path-style/TLS settings, credential mechanism and all runtime/JAR checksums. Do not choose unrelated `latest` images or put secrets into manifests.

Use Iceberg `S3FileIO` for table objects if supported by the selected version set. Spark checkpoint I/O may use a separate Hadoop/S3A connector: explicitly pin its Hadoop/AWS dependencies and test that filesystem independently. Sharing an S3 URI does not establish identical connector behavior. Do not add conflicting AWS SDK/JAR versions without resolving classpath ownership.

The [Iceberg JDBC catalog](https://iceberg.apache.org/docs/latest/jdbc/) requires suitable database atomic transactions and isolation. [Iceberg concurrency](https://iceberg.apache.org/docs/latest/reliability/) manages table-level commits; it is not the project's cross-table publication or writer-fencing protocol. [S3FileIO configuration](https://iceberg.apache.org/docs/latest/aws/) documents the object I/O surface; compatibility with the selected endpoint remains to be tested.

## Local execution plan after separate authorization

First use tiny immutable fixtures: all three dataset schemas, nested values/nulls, leading-zero codes, invalid UTF-8 quarantine, same-key duplicate/conflict, repeated documents across cells/feeds, and time/dimension corrections. Run Spark + PostgreSQL + one object-store endpoint as a separate session without Kafka, ClickHouse or Grafana, within measured local memory limits. Then run a small Kafka/checkpoint test separately. The [local resource estimates](../architecture/recommended_architecture.md#minimum-local-development) remain provisional. A one-node endpoint validates interfaces, not distributed durability.

| Test | Procedure and evidence | Required pass condition |
| --- | --- | --- |
| P01: configuration/classpath | Start a fresh Spark process; record exact versions and JDBC/FileIO classes; create isolated catalog/control schemas and warehouse | No missing/conflicting classes; secret-free reproducible command/config manifest |
| P02: object operations | PUT/GET/HEAD small and multipart objects, verify hashes; interrupt an upload and retry; restart endpoint | Completed bytes match; incomplete object never registered as Bronze or publication; endpoint settings documented |
| P03: table lifecycle | Create partitioned Silver/Gold; append, MERGE duplicates/updates, delete/retract a fixture, and restart Spark/PostgreSQL | Correct typed facts and counts; catalog can reopen tables without hand-editing metadata |
| P04: snapshots/evolution | Read an old snapshot after updates; add an optional column; inspect date pruning/physical reads; compact under commit-owner scheduling | Repeatable old/new results; changed rows invalidate old/new windows; file maintenance preserves logical results |
| P05: interrupted/uncertain commits | Kill Spark before catalog commit, after table commit but before ledger receipt, and between different table commits | Recover operation ID/snapshot receipts, reconcile partial steps, reject incomplete multi-table publication; no blind reappend after timeout |
| P06: coordination/fencing | Two staged jobs target one window; expire a worker lease; reject old token; attempt canonical writes with worker credentials; simulate unavailable old commit owner | Worker cannot mutate canonical tables; stale generation cannot be accepted; no second commit owner until old one is stopped and uncertain commits resolved |
| P07: persistence/restore | Restart endpoint/PostgreSQL; back up and restore catalog/control metadata with retained object/snapshot inventory | Reopen committed references and recover ledger state; no assumption that data files alone reconstruct catalog/history |
| P08: Spark checkpoint path | Small controlled micro-batch source, durable checkpoint, driver stop/restart and retained source offsets; repeat interrupted batch | Restored source ranges and retry-safe canonical results; checkpoints survive the intended failure; replay epoch change on deliberate checkpoint loss |
| P09: cleanup safety | Stage an incomplete generation; compact/expire test snapshots with protected active plans/readers | Referenced snapshots/objects/checkpoints remain readable; only unreferenced expired staging data is eligible for deletion |

Do not test P06 by allowing arbitrary canonical writers in normal operation. In a disposable prototype namespace, a negative test may demonstrate that ordinary Iceberg optimistic concurrency does not reject a stale PostgreSQL token by itself. That outcome validates the need for commit-owner credential/permission separation, not compatibility failure of Iceberg.

P08 must include the actual selected checkpoint connector; a rate-source/local-filesystem smoke test alone cannot prove Kafka offset or remote checkpoint recovery. Serving marker races remain in the [publication experiments](experiment_plan.md#experiment-4--fault-tolerance-and-recovery), outside this minimal storage prototype.

## Distributed follow-up and acceptance

Repeat persistence, snapshot reads, controlled concurrent staging and worker/driver recovery with multiple Spark executors and object storage on separate hosts. Test a storage-node interruption against the declared replica/metadata policy. Record which guarantees local and distributed runs establish separately; they are not interchangeable. No cloud resources or full stack are assumed available.

Deliver a compatibility report with exact commands, pinned manifests, raw logs, hashes/count comparisons, snapshot IDs, ledger operation/publication IDs, failure timeline, peak RSS and disk/I/O measurements. Every required case must pass or have an explicitly reviewed limitation before this combination is accepted. If a failure is storage/connector-specific, change that component/version and rerun affected cases before reconsidering Iceberg. A catalog or object-store problem alone is not evidence that Flink is needed.
