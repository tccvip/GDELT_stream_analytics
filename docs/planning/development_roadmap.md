# Incremental development roadmap

Status: proposed sequence with Candidate A selected as the preferred baseline, pending [ADR-001 approval](../architecture/adr/ADR-001-spark-hybrid-baseline.md). The current review authorizes documentation refinement and a proposed ADR only, not prototype execution, application code or infrastructure. No dates or delivery-duration estimates are committed.

## Phase 0 — discovery and architecture review

**0.1 Dataset discovery:** completed a sourced schema/semantics review and small actual-file investigation. See [dataset evidence](../data/gdelt_dataset_analysis.md). A full-week profile, cross-feed identity audit and normalized storage measurement remain future validation work, not completed results.

**0.2 Architecture exploration:** produced pattern/technology alternatives, two candidates, requirement coverage, a comparison, an unapproved recommendation, logical contracts and experiment plans. See [review recommendation](../architecture/recommended_architecture.md).

**0.3 Review gate:** review the refined preferred Candidate A and explicitly approve or revise [proposed ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) before application implementation. Record accepted scope and outstanding validation gates; baseline preference is not final architecture approval. Candidate B stays conditional under its documented reconsideration criteria.

**0.4 Compatibility gate, planned:** after separate authorization, execute [P01–P09](storage_compatibility_prototype.md) in small staged local sessions, followed by distributed cases when hosts exist. Validate the pinned Spark/Iceberg/PostgreSQL JDBC catalog/S3 store and actual checkpoint connector, including interrupted commits and worker permissions. Retain Iceberg as preferred while testing. A proposed ADR and prototype specification do not establish compatibility or authorize deployment.

Suggested review agenda:

1. Agree on the product's metric grains, observation-time interpretation, exact article identity, feed population and country semantics.
2. Review A's exact 15m/1h/24h recomputation, serial commit-owner bottleneck and future exact 15m-cell path against H1–H7. Keep B conditional rather than reopening the preference without evidence.
3. Retain Iceberg subject to the storage compatibility gate; choose the S3-compatible endpoint/version and confirm catalog/checkpoint connectors without assuming paid S3.
4. Confirm local staged-development budgets and a path to multi-host compute/storage: university resources first, borrowed hardware next, credits only if verified.
5. Review staged worker permissions, whole-window ownership, epoch/revision rejection, fail-closed commit-owner replacement, Gold acceptance/serving activation, late repair and baseline dependencies.
6. Approve or revise processed-volume accounting, pilot interval, H1–H7 and the prototype/first-module test scope. The current documentation task does not authorize those executions.

No approval question is needed merely to deliver these review documents. Implementation authorization is a later decision, not implied by the recommendation.

## Phase 1 — data contracts and reproducible ingestion

Design M01/M02 interfaces together, then implement/test each module separately. Freeze real sample checksums and hand-constructed edge fixtures. Verify Events/Mentions/GKG widths and nested parsing, encoding/quarantine policy, IDs, time fields and country mappings. Add configuration and structured evidence from the first module.

M01 exit: fixed interval manifest, resumable verified downloads, visible missing-file ledger, and identical raw identities on rerun. M02 exit: valid/invalid/duplicate accounting and stable typed outputs for fixtures; no silent lossy decoding.

Use small input limits locally. Profile a contiguous week with streaming/bounded-memory probes when authorized, rather than downloading a full week into laptop RAM/disk. Measure CPU/free disk and real process headroom before growing sample retention. Keep large archives outside Git; version manifests, hashes and retrieval commands.

## Phase 2 — canonical history and analytical reference

Build M04 after approved storage/catalog choices, initially with local files and then one storage boundary at a time. Validate repeatable Silver upserts or immutable-generation commits and recovery of metadata. Distribute archive tasks across files without driver collection.

Implement M05 metrics on canonical facts in bounded Spark. Independently verify hand-calculated country/category, document/mention distinctions, exact rolling boundaries, coverage shares, concentration and burst formulas. Create a frozen batch reference with pinned inputs and baseline cutoffs.

Exit: repeatable Bronze → Silver → Gold for a small interval, correct analytical fixtures, and measured sample physical sizes/cardinalities. Decide the larger interval from evidence; do not commit to 20–100 GB based on ZIP size alone.

## Phase 3 — messaging and incremental processing

Build/test M03 separately: deterministic envelopes/routing, paced replay, offset barriers, resumable publication and isolated run namespaces. Integrate with M01/M02 only after component checks pass.

Implement M06 for the approved candidate. For A, prove custom micro-batch retry safety and affected-window recomputation against M05. For B, prove stateful distinct counts, event-time behavior and baseline activation against the same reference. Test disorder, duplicates, late files, gaps, all-empty slots and beyond-horizon repairs.

Exit: repeated replay converges to the reference, checkpoint restart works, data accounting balances, and publication generations cannot race. Measure A's 24h read cost, queue/repair delays and recovery under [Experiment 2A](experiment_plan.md#experiment-2a--bounded-recomputation-cost-and-15m-optimization). Any future exact 15m-cell optimization must match the initial bounded reference and meet its adoption gate; B requires a reviewed reconsideration proposal.

## Phase 4 — analytical serving and dashboard

Implement/test M07 export independently using small Gold fixtures, including crashes during staging and corrected windows that lose an old dimension. Test visibility and duplicate handling before enabling a dashboard. Then integrate M08 panels for every mandatory analytic, source/processing freshness and baseline/completeness metadata.

Exit: representative historical/live queries, source drill-down, correct generation selection, and explainable topic rankings. A custom API or extra BI service requires a concrete unmet need.

## Phase 5 — distributed integration

Arrange infrastructure access in parallel with earlier phases, without assuming it exists. Implement M10 Kubernetes deployment only when authorized. Pin images/runtime compatibility, configure secrets externally, persistent checkpoints/metadata, replication, quotas and node placement.

Run independent module checks in the distributed environment, then end-to-end integration with a modest corpus. Demonstrate Spark/Flink workers on multiple nodes and replicated storage across failure domains. A local kind/k3d deployment alone is deployment practice, not final scale evidence.

Exit: reproducible deploy/restart instructions, a recorded topology, durable state, requirement traceability and baseline end-to-end correctness. If no multi-host environment is available, report the unmet deployment requirement explicitly and continue useful local modules; do not claim final completion.

## Phase 6 — experiments and evaluation

Use M09 and the [experiment plan](experiment_plan.md) for rate/window/worker-count sweeps and controlled fault injection. Grow to the agreed measured corpus, preferably 20–100 GB processed. If a smaller corpus is necessary, document retained-field volume, expanded workload, joins/cardinality, state/scan/shuffle pressure, observed bottlenecks and distributed evidence; obtain review of that justification.

Exit: versioned run manifests, raw metrics/results, correctness comparisons, repetitions and interpretation of throughput, latency, scaling and recovery semantics. Optimize only identified bottlenecks, rerun affected experiments, and record design changes as reviewed ADRs when significant.

## Phase 7 — reproducibility and handover

Synchronize implementation, module testing evidence, experiment reports, deployment/runbooks and requirement acceptance. Reproduce a selected run from its manifest in a clean environment. State remaining limitations and failed/unrun checks. Commit focused changes only when explicitly requested; do not automatically push.

## Documentation organization as modules appear

Keep current discovery documents under `docs/project`, `docs/data`, `docs/architecture`, and `docs/planning`. Create `docs/architecture/adr/` when recording significant decisions, and `docs/modules/<module>/` plus `docs/experiments/<phase-or-run>/` only as the corresponding work starts. Testing evidence belongs with the relevant module/experiment. Store large artifacts externally with stable URIs, checksums and access instructions. This roadmap does not authorize creating an empty full project tree.
