# Recommended architecture for review

**Status: Candidate A is the user-selected preferred baseline; architecture approval is pending.** The proposed baseline is Kafka + Spark Structured Streaming and bounded Spark jobs + versioned lakehouse storage + a rebuildable analytical serving layer. [ADR-001](adr/ADR-001-spark-hybrid-baseline.md) records the preference and approval boundary. [Candidate B](architecture_candidates.md#candidate-b--flink-speed-path-and-separate-spark-historical-path) remains a conditional alternative under the [explicit reconsideration criteria](architecture_comparison.md#flink-reconsideration-criteria).

The recommendation rests on workload characteristics: quarter-hour upstream publication, historical baseline scans, exact document/event grains, reproducible corrections, and limited local development resources. A single engine can reuse bounded functions inside streaming micro-batches. This trades repeated window scans for simpler correctness and shared logic. Neither its processing latency nor its replay capacity has been measured.

## Refined baseline and review commitments

- Keep **bounded recomputation initially**: exact `[T-W,T)` windows for 15m/1h/24h, advancing every 15m, with per-window input snapshot vectors and complete-result generations. [Window computation](window_computation.md) defines dirty endpoints, clock/late-data handling, the estimated `96D` daily 24h-read cost, and the future 15m-cell/membership optimization. No incremental-cell implementation is implied.
- Use **one canonical commit owner** with staging-only historical/repair workers, explicit whole-window epochs/revisions, conditional acceptance and ordered serving activation. [Ownership/fencing](data_flow.md#writer-ownership-and-fencing) deliberately pauses owner failover until the previous writer is stopped and uncertain commits are resolved. An ordinary PostgreSQL lease is not catalog-enforced fencing.
- Retain **Iceberg as preferred, subject to prototype validation** of the exact Spark/runtime, PostgreSQL JDBC catalog, selected S3 endpoint and checkpoint connector. [Prototype cases P01–P09](../planning/storage_compatibility_prototype.md) are planned evidence, not completed tests.
- Keep **Bronze as durable archive and Kafka as transport/replay**. Rebuilding after retention/checkpoint loss must use original Bronze identities in an isolated epoch; Kafka is not the only historical store.
- Use the [refined identity/time/completeness contracts](../data/preliminary_data_model.md), including exact document counting across selected feeds and explicit disputed-record exclusions. "Event time" for monitoring is the declared observation clock, not an invented occurrence timestamp.
- Test [H1–H7](../planning/experiment_plan.md#provisional-numerical-targets): proposed p95 ready-to-query <=120s, sustained 10× profiled replay with all widths, live freshness <=20m under stated source conditions, and compute-worker catch-up <=300s. The [bounded-scan experiment](../planning/experiment_plan.md#experiment-2a--bounded-recomputation-cost-and-15m-optimization) compares future cells against exact initial recomputation. All are hypotheses within a declared distributed resource envelope.

## Preliminary technology evaluation

Choices below are recommendations or alternatives, not an approved bill of materials. Links support documented capabilities; project fit is our assessment.

| Responsibility | Proposed starting choice | Alternatives and workload trade-off |
| --- | --- | --- |
| Broker | Apache Kafka in KRaft mode; single broker only for local tests, replicated partitions finally | [Kafka](https://kafka.apache.org/41/design/design/) supports partitioned replay and transactional Kafka boundaries. [Redpanda](https://docs.redpanda.com/streaming/current/get-started/architecture/) offers Kafka-compatible integration, subject to version/license checks. [Pulsar](https://pulsar.apache.org/docs/next/concepts-architecture-overview/) separates brokers and storage, adding components whose benefits are not yet needed here. |
| Stream compute | Spark Structured Streaming with micro-batch `foreachBatch` and exact bounded window calculations | [Spark](https://spark.apache.org/docs/latest/streaming/index.html) shares its SQL engine with batch. [Flink](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/) offers richer native state/timers and recovery; choose it if those capabilities justify a second runtime or a revised single-engine design. |
| Batch compute | Spark SQL/DataFrame jobs, sharing parser/metric functions | [Flink bounded execution](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/) can support batch; keeping Spark separate is not a coursework requirement. DuckDB is useful for small independent reference queries, but cannot stand in for required distributed batch. |
| Object storage | Configurable S3-compatible API; provisionally evaluate SeaweedFS locally and on university multi-host resources | [SeaweedFS](https://github.com/seaweedfs/seaweedfs) provides distributed storage and an S3 interface; validate multipart, restart, consistency and Iceberg I/O with pinned versions. Existing [Ceph RGW](https://docs.ceph.com/en/latest/radosgw/) is attractive if university infrastructure already runs it; operating a new Ceph cluster may be excessive. [S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html) is conditional on confirmed funding, not assumed. |
| MinIO candidate | Do not use unmaintained community binaries as the default | The [current official notice](https://www.min.io/legal) says open-source products reached end of life in September 2025. Evaluate supported licensing/distribution before reconsidering AIStor; do not assume a free standalone product satisfies distributed storage. |
| Table format | Apache Iceberg over Parquet for Silver/Gold | [Iceberg evolution](https://iceberg.apache.org/docs/latest/evolution/) supports schema/partition evolution. [Delta Lake](https://docs.delta.io/delta-streaming/) is a strong Spark-focused alternative; [Hudi](https://hudi.apache.org/learn/tech-specs-0-point-x/) provides keyed upserts and copy-on-write/merge-on-read choices, with associated tuning. Plain immutable Parquet + committed manifests is simpler but requires explicit version/correction management. |
| Catalog/control | Iceberg JDBC catalog on PostgreSQL, plus separate ingestion/publication schemas | [JDBC catalog](https://iceberg.apache.org/docs/latest/jdbc/) needs suitable database atomic transactions and isolation. One local PostgreSQL process avoids an additional REST service; isolate database/schema permissions and backup both roles. REST catalog or managed catalog remains optional if multiple engines/governance justify it. Do not assume filesystem rename semantics on object storage. |
| OLAP serving | ClickHouse serving selected Gold generations and limited drill-down facts | Columnar serving separates dashboard reads from Spark jobs. [ReplacingMergeTree](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree) needs query-time deduplication for immediately correct results; background merges are insufficient. PostgreSQL could serve tiny Gold outputs with fewer services, but should be benchmarked before replacing analytical serving. Druid/Pinot merit a later comparison if serving itself becomes a primary stream-ingestion system. |
| Dashboard | Grafana for analytics and operational panels | The [official ClickHouse data source](https://grafana.com/grafana/plugins/grafana-clickhouse-datasource/) avoids a custom dashboard backend initially. Superset is an alternative for richer exploratory BI, at additional service cost. Panel requirements must validate geography and topic drill-down. |
| Monitoring | Prometheus + Grafana, structured application logs and control-ledger checks | [Prometheus](https://prometheus.io/docs/introduction/overview/) collects time-series metrics. Keep record IDs/URLs out of metric labels; use logs for high-cardinality evidence. Loki/OpenTelemetry are optional when log correlation actually requires them. |
| Scheduling | Explicit local commands initially; Kubernetes Jobs/CronJobs finally | [CronJobs](https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/) schedule bounded ingestion/repair/maintenance; jobs must still be retry-safe. Airflow/Dagster is optional if dependency management, backfills and operator workflow outgrow explicit jobs. |
| Deployment | Versioned containers/configurations on multi-node Kubernetes | [Spark Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html) schedules drivers/executors. [StatefulSets](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/) support stable identities/storage but do not implement application replication or restore backups. Compose is a local convenience only. |

## Mandatory roles, optional components and stretch goals

**Mandatory system roles:** historical/incremental downloader and progress ledger; raw immutable storage; distributed broker; distributed batch/stream compute; canonical Silver and analytical Gold; baseline/burst functions; query serving; dashboard/monitoring; checkpoints/recovery; reproducible deployment and experiments. The specific products fulfilling these roles require approval.

**Candidate A's necessary supporting components:** catalog with durable metadata, retry-safe publication/correction control, one logical canonical commit owner, plus a scheduled repair/baseline/maintenance runner. These are roles in the Spark/control modules, not a request for another orchestration product. PostgreSQL can host both catalog and control schemas initially. ClickHouse is recommended for serving isolation; a smaller Gold-only PostgreSQL alternative remains reviewable.

**Optional:** dedicated REST catalog, schema-registry service (versioned schemas/fixtures are required regardless), workflow platform, Kafka Connect, ClickHouse replication/Keeper, custom API, richer BI, centralized log store. Promote any to mandatory only when its requirement is explicit. Final Kafka replication and distributed object storage are not optional.

**Stretch:** semantic topic discovery, entity resolution, story/syndication clustering, complex event processing, ML anomaly models, multi-region deployment, automated cluster autoscaling and full control-plane HA. Do not let these displace coursework experiments.

## Correctness and compatibility review gates

Spark documents that [`foreachBatch` is at least once by default](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html); application-level idempotency is required. Kafka exactly-once boundaries do not automatically extend to an external database. Candidate A therefore promises a design for retry-safe canonical results and explicit eventual serving consistency, not unqualified end-to-end exactly once.

[Iceberg streaming reads](https://iceberg.apache.org/docs/latest/spark-structured-streaming/) consume append snapshots and do not automatically process overwrite/delete corrections. Candidate A uses bounded snapshot reads after Silver upserts; it does not stream-read a corrected Silver table while skipping changes. Iceberg maintenance includes file compaction and snapshot retention; never expire snapshots/checkpoints still needed by a live reader or experiment.

Before implementation, pin a compatible Spark/Scala/JDK/Python/Iceberg runtime/FileIO/JDBC/client set, Kafka broker/client versions, storage release, ClickHouse and Grafana/plugin versions. Documentation under `latest` can move; this investigation is not an installation compatibility test. Record chosen versions and immutable image digests in the module design. Confirm checkpoint filesystem behavior against the selected engine/storage connector rather than assuming all S3-compatible systems are equivalent.

The [storage compatibility prototype](../planning/storage_compatibility_prototype.md) defines lifecycle/MERGE/snapshot/evolution cases, multipart/restart checks, interrupted/unknown commit recovery, staging permissions, stale-window rejection, catalog restore and the actual checkpoint path. Run it only after separate authorization. A local endpoint pass proves interface compatibility; multi-host executor/storage recovery requires its distributed follow-up. Unsupported combinations must be changed and retested before being accepted.

## Provisional resource estimates

All figures below are planning estimates, not observed memory consumption, hardware benchmarks, or vendor minima. The user's RAM/swap figures are reported, not independently verified. CPU, disk, cluster availability and budget remain unknown.

### Minimum local development

Assume approximately 6–8 GiB physical RAM and at least two usable CPU execution threads for small staged work; the reported 6.6 GiB machine is plausible for this mode. Reserve roughly 2–2.5 GiB for Ubuntu, editor and headroom; aim for at most 3.5–4 GiB active application RSS. JVM heap settings are smaller than total process memory.

| Session, run separately | Estimated active application RAM | Scope |
| --- | --- | --- |
| Byte/parser/contract investigation | 0.2–0.6 GiB | Bounded files; no full-day corpus in memory |
| Local Spark batch + local filesystem | 1.5–2.5 GiB | Small fixtures/sample partitions; modest concurrency |
| Kafka + small producer/consumer | 0.8–1.4 GiB | One broker, bounded retention, small messages |
| Kafka + local Spark boundary | 2.5–3.8 GiB | Tiny replay, one query; use local filesystem first |
| Spark + object endpoint + PostgreSQL/catalog | 2.2–3.8 GiB | Persistence/catalog tests without Kafka/serving |
| ClickHouse + Grafana, or monitoring-only | 1–2 GiB | Small precomputed Gold fixtures, short metrics retention |

Candidate B needs separate small Flink sessions, provisionally 2–3.5 GiB application RAM for a JobManager/TaskManager and tiny fixtures; do not overlap Spark. Container builds and IDE/browser load may require stopping services. Swap may prevent immediate OOM but is unsuitable as a performance baseline. If even staged sessions exceed measured headroom, shrink fixtures/concurrency and move distributed checks to additional hosts.

Provisionally allow 10–20 GiB for development runtimes/images and 5–10 GiB for disposable samples/outputs, plus host free-space headroom. These are requested free-space budgets, not a claim that this disk has space. Do not download 20–100 GB onto the laptop until free disk and retention are checked. A local multi-node kind/k3d cluster should wait for more RAM or external nodes.

### Recommended distributed deployment and final experiments

| Environment | Provisional compute | Provisional storage and limits |
| --- | --- | --- |
| A: small distributed pilot | Three separate hosts/VMs, each about 4 vCPU / 8 GiB; small corpus, limited concurrent jobs | About 100 GiB SSD per host; prove placement, replication and restart, not upper-target capacity |
| A: final experiments | Three worker hosts, each about 4 vCPU / 16 GiB (12 vCPU / 48 GiB total), plus roughly 2 vCPU / 4 GiB control-plane capacity | Initially budget 0.8–1.5 TiB aggregate usable local SSD space before data-layer replication consumes it; refine using measured sizes |
| B: final experiments | Three to four workers of about 4 vCPU / 16 GiB, plus control-plane capacity; reserve resident Flink state while Spark runs | Similar data disks plus checkpoint/state headroom; higher peak RAM and I/O expected, not measured |

These totals permit an initial Spark driver, multiple 2–4 GiB executor allocations, Kafka on three hosts, distributed storage, catalog, serving and modest monitoring, with batch schedules limiting contention. They do not guarantee a target throughput. Use at least 1 Gb/s inter-host networking as a planning assumption; record real bandwidth and disk behavior. Four equal executors can span three hosts for scale-out comparisons, if resource limits permit.

Calculate disk rather than equating dataset size with disk need: `physical ≈ r_object*(Bronze+Silver+Gold) + r_kafka*retained_log + r_serving*serving_copy + shuffle + checkpoints + headroom`. For an illustrative 150 GB combined unique lake, 20 GB broker retention, 10 GB serving, replication factors 3/3/2, 80 GB shuffle and 20 GB checkpoints, subtotal is 630 GB; 30% headroom gives 819 GB. All those sizes are assumptions. If actual Bronze/history is larger, increase disks, shorten nonessential retention, or schedule bounded experiments; do not delete mandatory recovery evidence or count replicas as processed data.

For reproducible scale-out, start with fixed executor sizes/counts and disabled dynamic allocation. Test 1/2/4 workers under equal per-worker limits, plus a fixed-total-resource control if capacity allows. Storage/broker replication must cross physical hosts or independently scheduled VMs, not just pods on the laptop.

## Feasible infrastructure paths without assuming paid access

1. **Preferred exploration:** university lab machines or an existing university cluster/storage service. Confirm permissions, resource quotas, network access, disk/PVC durability and experiment time slots. Borrowed multi-host local hardware running Kubernetes is also feasible.
2. **Local multi-node simulation:** useful later for manifests, service discovery and pod restart mechanics if resources allow. Multiple containers/VMs sharing one physical machine cannot establish independent storage failure domains or credible horizontal-scaling evidence.
3. **Conditional cloud trials/education credits:** investigate eligibility and allowed services before designing around them. [Google's free program](https://docs.cloud.google.com/free/docs/free-cloud-features) and [AWS's free plan](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/free-tier.html) have account, duration, usage and service restrictions; credits are unconfirmed. [GKE's free-tier credit](https://cloud.google.com/kubernetes-engine/pricing) does not cover worker compute. No always-free multi-node cluster with sufficient resources has been established for this project.

Do not create billing accounts, accept paid services or provision cloud infrastructure in discovery. Recheck quotas/pricing when an actual deployment option is reviewed.

## Risks and unresolved decisions

- **Blocking final experiments:** access to separate hosts, storage capacity, network and a deployment budget/credit policy. Local development can proceed after architecture approval while access is arranged.
- **Design approval:** accept/refine the selected Candidate A baseline and ADR-001; approve its bounded-recomputation, single-commit-owner and serving contracts. Candidate B is conditional, not a co-equal pending selection.
- **Data scope:** feeds, interval, retained Silver fields, cross-feed ID overlap, encoding policy and processed-volume accounting.
- **Semantics:** review the proposed exact-identifier/cross-feed conflict policy, two-hour hot window-end horizon, repair budget and source/quality completeness gates; baseline seasonality and thresholds remain uncalibrated.
- **Technical risk:** repeated 24h scans, exact membership-union cost, serial commit-owner contention/failover availability, ZIP file parallelism, skew/theme fan-out, unknown commit outcomes, object-store/checkpoint compatibility, catalog restore and ClickHouse activation/read consistency.
- **Evaluation:** approve or adjust H1–H7 and the declared infrastructure/late-arrival schedule before measuring; determine the available distributed corpus and resource envelope. No target has passed yet.

Review these in the [roadmap](../planning/development_roadmap.md). [ADR-001](adr/ADR-001-spark-hybrid-baseline.md) is proposed and pending approval; selection of a preferred baseline does not accept the architecture, authorize prototype execution, or establish runtime guarantees.
