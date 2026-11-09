# System experiment plan

Status: proposed protocols and hypotheses, **no performance or recovery experiments executed**. Small download/schema diagnostics are recorded separately in [dataset analysis](../data/gdelt_dataset_analysis.md). Final topology and targets require review.

## Goals, workloads and evidence

Answer four engineering questions: what sustainable input rate is achievable; what window width costs; how workers affect capacity/latency; and whether failures preserve correct output after recovery. Separately inspect whether burst rankings are useful and stable.

Choose a fixed real-source manifest across main/translingual feeds, record checksums/row counts and split baseline training from evaluation in time. Prefer 28 days of training and a later evaluation interval if available; the initial seven-day profile determines capacity and missingness. A smaller local fixture is only for correctness/smoke work. Do not call replaying one file repeatedly a 20–100 GB unique processed dataset.

Workload modes:

- Faithful replay preserves inter-slot timing and publishes each file's rows as a burst, approximating the upstream delivery shape.
- Accelerated replay preserves event-time values and relative arrival/disorder while compressing wall-clock intervals; use an isolated namespace and a virtual observation frontier. Do not let today's wall clock reject historical rows as beyond the hot horizon.
- Adversarial replay injects known duplicate IDs, delayed files, out-of-order slots, invalid rows and a hot theme/source partition. Tag injections in the manifest so the expected result is known.

Record both source rows/s and bytes/s, plus normalized contribution count/fan-out. Equal row rates can represent very different GKG loads. Never multiply timestamps or IDs merely to avoid duplicates without documenting a separate synthetic workload and its expected semantics.

## Measurement definitions

| Measure | Definition / collection |
| --- | --- |
| Offered input | Producer attempted rows/bytes per second |
| Accepted input | Kafka-acknowledged rows/bytes per second; report retries separately |
| Processing rate | Unique canonical facts and source rows completed per second; include expanded dimension contributions separately |
| Kafka lag | Per-partition log-end offset minus engine-processed offset; do not sum opaque “consumer lag” without defining offsets |
| Transport-to-Gold latency | Time from Kafka acknowledgement/ingestion timestamp to durable analytical publication, p50/p95/p99 |
| Transport-to-query latency | Time from ingestion timestamp to first correct query-visible publication, p50/p95/p99 |
| Source freshness | Query time minus latest complete source observation cutoff; distinct from processor latency |
| Batch/trigger work | Duration, scheduling delay, input size, Silver writes, window scans, shuffle, publication/export duration |
| Resource use | CPU, peak/steady RSS, swap, disk bytes/IOPS, network, executor/task use, GC; record sampling interval |
| Analytical state | A: canonical tables, affected ranges, checkpoint metadata, read/shuffle bytes; B: keyed-state size, checkpoint duration/bytes/alignment and recovery |
| Query performance | Fixed serving queries' latency and concurrency with output/publication identity |
| Recovery | Failure time → first restored output and → correct caught-up output, with lag and reference comparison |

Spark Structured Streaming progress/checkpoint offsets, rather than an assumed Kafka consumer-group commit position, define processed offsets for A. Query-visible latency includes export backlog; a healthy processor with a stalled publisher is not a healthy serving pipeline. Use monotonic timing inside a process and synchronized UTC clocks across hosts; document synchronization uncertainty. Replay event times may be months old, so event-time-to-now is not a valid processor-latency measure.

For every run preserve run ID, Git revision and dirty diff/hash, source manifests and checksums, parser/metric/baseline versions, image digests, all commands/configuration, host/CPU/RAM/disk/network details, node/pod/worker placement, Kafka partitions/replication/retention, checkpoint identity, start/end offsets, replay seed/rate/disorder, input cutoff and publication IDs. Export raw telemetry before resetting services. Store large evidence outside Git with versioned manifests and checksums.

## Correctness reference and accounting

Build a bounded batch reference from the exact selected Bronze inputs using canonical deduplication, agreed validation and the same as-of baseline schedule. In addition, verify a small hand-calculated fixture so shared-code agreement does not conceal a shared bug. Compare every mandatory metric for selected windows, not only row totals; integer counts should match exactly. Agree floating-score tolerance explicitly, provisionally `1e-6` absolute for deterministic fixture calculations, with deterministic tie ordering.

Maintain sets/counts at each boundary: selected raw row identities = valid accepted + quarantined + explicitly rejected/conflicting records, with duplicate transport occurrences tracked separately. Reconcile each transport identity to a canonical fact or a documented duplicate/conflict outcome. For fault runs, “lost” means an expected validated canonical identity is missing after catch-up/correction; “duplicate” means an extra visible canonical fact or excess aggregate, not simply an intentional broker redelivery.

Verify distinct event counts, distinct event-document attention, distinct-document theme/entity membership and denominators separately. Include time-boundary facts, missing countries, zero-document windows, zero-baseline topics, unseen topics, incomplete source files and corrected dimensions disappearing from a window. A result matching the reference after scheduled repair differs from immediate exactly-once visibility; report both.

## Experiment 1 — input rate and throughput

Fix dataset, topology, partition count, windows, per-worker resources and serving query mix. First establish measured natural/replay baseline `r0`; then test candidate multipliers 1×, 10×, 50× and 100× until saturation, adjusting after a small pilot. These are planned levels, not supported capacity claims. Preserve dataset mix and file-burst shape. Include one rate-limited smooth input run to separate burst sensitivity from average rate.

Provisional protocol: five-minute warm-up followed by at least fifteen minutes measured operation per level, three independent repetitions, then drain to verify correctness. Extend runs if they do not cover enough source slots, GC cycles or backlog behavior; record actual durations. Randomize level order where practical and report cache conditions. Define sustainable rate as accepted input matched by processing with no persistent upward lag slope over the measured interval, stable resource use and correct final results. Report all failed/OOM/backpressure runs, not only successful maxima.

## Experiment 2 — window processing

Hold input and worker limits constant; run W=15m, 1h and 24h separately with slide=15m, then all three simultaneously. Keep equivalent populated historical context available before measurement. Compare processing/query-visible latency, CPU/RSS, scan/shuffle bytes, checkpoint/state size, export volume and query latency.

A's initial design reads/recomputes bounded canonical ranges, so measure scan amplification and distinct-count shuffle rather than claiming native window-state size. In B, larger sliding windows retain more contribution state; direct 24h/15m windows can assign a fact to up to 96 windows, so compare an aggregate-cell design only as a separate reviewed optimization. For distinct documents, summing per-cell distinct counts is incorrect when a document appears in multiple cells; exact union/membership semantics must be preserved.

Sweep late arrival at 0, 15m, 1h and beyond the proposed two-hour hot horizon; test duplicates after state/cutoff expiry. Compare immediate provisional output, repaired output and time to convergence. Also test missing files and idle partitions; a watermark or clock tick must not label missing coverage as zero news.

## Experiment 3 — scale-out

Compare 1, 2 and 4 equal-sized compute workers/executors, subject to verified cluster capacity. Record actual processes, cores, slots and physical host distribution; two workers sharing one host do not equal two independent hosts. For Flink report TaskManagers/slots/operator parallelism separately. Keep Kafka partitions at least sufficient for the tested source parallelism, with stable partition keys and broker/storage topology.

Use both a fixed moderate rate (latency comparison) and a saturation sweep (maximum sustainable throughput). Freeze per-worker resources; this measures adding resources. Where feasible add a fixed-total-CPU/RAM comparison to distinguish parallelism efficiency from added hardware. Disable adaptive worker allocation for the controlled comparison.

Report throughput scaling `S(n)=throughput(n)/throughput(1)` and efficiency `S(n)/n`, plus p95 latency, lag, CPU/RSS, shuffle/state I/O and costs if known. Investigate serialization, source partitioning, ZIP granularity, skew, storage bandwidth and sink limits before attributing a plateau to the compute engine. Multiple executor pods on one laptop cannot substantiate a final horizontal-scaling conclusion.

## Experiment 4 — fault tolerance and recovery

Run a stable paced replay below measured saturation with complete expected IDs and a no-fault control. Capture checkpoint/offset/publication identities immediately before failure. Inject one failure at a time and repeat at least three times at recorded points:

1. Terminate a Spark executor (A) or Flink TaskManager (B) while input continues.
2. Terminate the Spark driver or Flink JobManager; test the configured restart procedure and durable checkpoint.
3. Terminate the row publisher after a known partial file acknowledgement to exercise transport duplicates.
4. Stop the serving publisher/ClickHouse during output, including after staging rows but before the visibility marker; verify export retry and hidden partial publications.
5. Optional distributed-storage/broker node loss after compute-worker semantics are understood. This expands the failure model and needs planned node placement/replication; it does not replace the mandatory streaming-worker test.

At each boundary record failure, detection, restart, checkpoint restoration, first output, lag drain and correct convergence timestamps. Compare recovered source offsets and state with the last completed checkpoint; record which records re-executed, duplicate transport writes, canonical loss/duplication and visible intermediate errors. Measure time to first output separately from time to full recovery. Validate before and after late-data repair.

Add a controlled checkpoint-loss/expired-offset test only after recoverable failures pass: restore a valid backup or rebuild a new epoch from Bronze. The expected behavior is explicit recovery/reconciliation, never silently setting offsets to latest. Classify observed semantics per boundary (source publication, analytical state, Gold visibility, serving), explaining checkpoint atomicity, external sinks and deduplication limits. Do not infer exactly once from a successful restart alone.

## Experiment 5 — analytical usefulness and baseline sensitivity

For selected documented news periods, inspect top-k topics/entities, support, source diversity, evidence documents and country distributions. Compare raw-count growth with coverage-share scores; vary baseline length, minimum support, smoothing and variance floors. Check weekday/hour seasonality and publisher outages. Use held-out periods and as-of baselines. Qualitative plausibility is not a measured detection-accuracy claim; record analyst judgments and label availability honestly.

## Acceptance hypotheses and reporting

Propose for review: correctness after recovery must match the agreed reference with zero unexplained canonical losses/excess counts; on complete source slots, initial processing-to-serving p95 below two minutes after ingestion; standard dashboard p95 below three seconds at a declared query load; a worker failure converges within five minutes at the chosen sub-saturation rate. These are provisional goals, not requirements supplied by the user or achieved results. Upstream quarter-hour publication remains outside processor control.

Each report includes the question/hypothesis, fixed and varied variables, exact commands/configuration, data and topology identity, repetitions, plots/tables from raw results, correctness comparison, failures, uncertainty and limitations. Separate local smoke results from distributed experiments. If runs are too short or too small to establish sustainability/scaling, state that explicitly and extend the evidence rather than extrapolating performance claims.
