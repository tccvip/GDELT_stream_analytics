# Architecture comparison

Status: qualitative engineering assessment, not benchmark results. [Candidate A and B](architecture_candidates.md) remain proposals. Resource ranges are in the [recommendation](recommended_architecture.md#provisional-resource-estimates).

| Criterion | A: Spark hybrid + lakehouse | B: Flink speed + Spark history | Assessment for this workload |
| --- | --- | --- | --- |
| Functional coverage | All R01–R22 covered by design, subject to tests | All R01–R22 covered by design, subject to tests | Tie on required functions |
| Streaming capabilities | Micro-batch arrival processing; exact bounded recomputation; more scan work | Native keyed state, timers/watermarks and incremental windows | B stronger for fine latency/state control |
| Historical analytics | Snapshot-addressed Silver/Gold and shared Spark functions | Efficient Spark scans of immutable committed generations | A simplifies correction/input-version management; B avoids table-format service |
| Processing correctness | One engine/shared metrics; repeatable snapshots; explicit retry/publication protocol still needed | Two implementations and historical/live authority handoff; exact distinct state needs care | A has fewer opportunities for semantic drift |
| Scalability | Executors scale scans/shuffles, but repeated long-window reads may dominate | Streaming state scales independently from batch; skew and checkpoint I/O remain limits | B likely better at high sustained rates; unmeasured |
| Fault tolerance | Checkpoints + canonical facts + durable Gold; idempotent custom sink required | Checkpointed state + Kafka transactional boundary; external serving still requires idempotency | Neither automatically guarantees end-to-end exactly once |
| Operational complexity | Kafka, Spark, object storage, catalog/ledger, serving, monitoring | Kafka, Flink, Spark, object storage, ledger/manifests, serving, monitoring | A one compute runtime; B one fewer catalog interface but extra engine |
| Development complexity | Shared batch functions inside micro-batches; publication and late repair | Cross-engine parity, state handling, baseline activation and handoff | A lower initial cost |
| Resource requirements | Repeated I/O and transient shuffle, persistent metadata/services | Resident Flink state plus Spark batch capacity | A easier to stage locally; both need larger final environment |
| Local feasibility | Small Spark batches and boundary tests in sequential sessions | Small Flink and Spark sessions separately; full parity tests more demanding | A better on 6.6 GiB RAM; neither full stack is assumed to fit |
| Kubernetes/cloud feasibility | Native Spark driver/executor deployment, stateful services and external storage | Flink lifecycle/state deployment plus Spark jobs and stateful services | Both feasible; availability and budget unconfirmed |
| Extensibility | New bounded metrics/history/backfills straightforward; native state optimization later | Complex event patterns and richer streaming joins/timers | Favor A for current analytics; B for stronger stream-specific requirements |

## Why not pure Kappa initially?

Replaying every historical rebuild through Kafka would exercise the same stream code but add broker traffic and state-bootstrap cost to a source already available as immutable files. Historical baseline calculation benefits from bounded scans. The coursework also explicitly requires distributed batch processing. A Kappa-oriented Flink design with bounded execution could satisfy that, but it would still need a credible historical analytical store, versioned baselines and replay-isolation design; it is not inherently simpler for this workload.

## Why retain a lakehouse option?

Versioned tables help identify exactly which cleaned input produced a baseline or corrected window. Plain Parquet with committed manifests is a credible simpler storage alternative, represented in B. The choice is not “Parquet versus Iceberg”: Iceberg typically organizes Parquet files and metadata. A table format does not replace an object store, a catalog, or a serving database.

## Conditional recommendation and reversal criteria

Prefer A for review because GDELT publishes in quarter-hour batches, the mandatory analytics require exact historical comparisons, and local resources favor shared transformations and one compute engine. This is a workload argument, not measured proof of superior performance.

Reconsider B if an agreed prototype shows A cannot meet processing-latency or sustained-replay requirements within the available distributed resources, or if true continuous-state features become mandatory. Reconsider Iceberg if its catalog/version compatibility and maintenance cost outweigh the reproducibility/correction benefit. Revisit storage/deployment if no multi-host infrastructure becomes available; that blocks final distributed evidence, not permission to redefine the project as a laptop demo.

Do not assign numerical weighted scores until the team agrees weights and gathers evidence. No measured throughput, cost advantage or recovery-time comparison exists yet.
