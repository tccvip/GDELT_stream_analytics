# ADR-009: Accuracy first; performance comes from removing redundant work

- Status: **Accepted** for the principle (§Decision 1–3, 2026-12-12). O1 **Accepted for the experimental replay
  Gold path only** (2026-12-12, see §O1 status). O2–O4 remain **Proposed**.
- Date: 2026-12-12.
- Decision owner: project owner/user.
- Approval evidence: owner, 2026-12-12: "yes i want to keep accuracy guarantees and continue removing redundant
  work". It answers the trade-off question "is this our trade-off to keep the accuracy rather than speed? or we have
  overcomplicated the work, made some redundant check?". The replay objective (Decision 3) restates the owner's
  instruction of the same day: "2 minutes to process a whole 20-100gb replay".
- Relates to: [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (A9 exact distinct counting, A10 sparse
  `m05-v3`, A14 evidence by reference, A18 periodic reconciliation, A19 live latency SLO),
  [ADR-006](ADR-006-incremental-gold.md) (approximate distinct counts rejected),
  [ADR-004](ADR-004-validation-and-identity-contracts.md) (identities, source-row accounting). Amends none of them.

## Context

Silver and Gold take most of the measured runtime ([end-to-end assessment](../../verification/e2e_performance_assessment.md)).
Two kinds of cost were found:

1. **Cost that buys accuracy or provenance.** Exact distinct counts, canonical deduplication with conflict detection
   (`DISPUTED`), raw-line provenance in Silver, and a content hash of committed Gold.
2. **Redundant work.** Measured on real data:
   - Silver decoded files several times and shuffled full rows; bulk replay gives identical output 4.6× faster.
   - Gold re-expanded every row into every window; gap cells complete all 32 endpoints, where the old computation
     ran out of memory.
   - Gold wrote dense baselines and embedded evidence arrays, which the accepted contract already removes.
   - Gold hashed every output twice and streamed every hash through the driver.

## Decision

1. **Accuracy guarantees are not traded for speed.** Exact distinct counts (A9), canonical semantics, the sparse
   contract's exact projection (A10), identities and source-row accounting (ADR-004), late-data correction,
   idempotent retries and a verified content identity for every committed Gold output stay mandatory. Approximate
   counting, sampling instead of complete checks, and dropping duplicate-key or completeness checks are **not**
   acceptable optimizations.
2. **Performance work removes redundant work first.** Before an optimization is adopted, three things are required:
   - **Equivalence:** identical results against the existing implementation as oracle (exact multiset equality,
     B′ float profile only where an ADR already allows it).
   - **Guarantees:** a statement of which guarantee each removed check provided and what now enforces it.
   - **Measurement:** before and after timings on the same real input.

   Expensive differential checks (full oracle comparisons) belong in tests, qualification runs or periodic
   reconciliation (A18), not in every run.
3. **Historical replay throughput is a project objective, not an SLA.** The objective is to replay 20–100 GB of
   compressed Bronze end to end (Bronze through verified Gold and serving) in about 120 s. It is separate from the
   live latency SLO (A19), and neither is claimed until measured.

## Open decisions (each needs owner approval; O1 approved for the replay path, see below)

| # | Choice | Saves (measured locally, 32 slots) | Guarantee impact |
|---|---|---|---|
| O1 | Replay Gold persistence `lean`: one duplicate-key scan and one content hash of the **committed** snapshot, plus count = the commit's added records; the in-memory pre-write hash moves to offline audit (`full` mode) | Gold 231 s → 164–167 s with O1 (two repeated runs; assessment §12.5) | Receipt value unchanged; it no longer proves that the writer stored exactly the computed rows; offline `full` audit does |
| O2 | Receipt hash definition: an order-independent hash aggregated in Spark, with no global sort and no driver streaming | ≈58 s of hashing per 32-slot replay (estimate) | Contract change (`sorted-row-sha256-v1`); consumers, serving and existing receipts are affected |
| O3 | Full content verification on every replay vs a periodic audit | Up to the remaining hash cost (estimate) | Weaker per-run detection of storage corruption |
| O4 | Silver stores GKG content twice (observations and canonical GKG) | ≈12 s of writing and 755 MB per 32 slots (measured write) | Silver storage contract |

## Consequences

- Speedups that relax a guarantee are refused or brought here as an explicit decision.
- Every optimization carries its equivalence evidence and the guarantee mapping in the assessment document.
- The legacy paths (`Gold.compute`, `Gold.run`, the current Silver path) remain the reference implementations until
  the replacement is qualified.

## Alternatives considered

- **Approximate distinct counts (HyperLogLog):** cheaper, but changes the published metrics. Rejected, as in ADR-006.
- **Lambda architecture (batch plus speed layer):** two analytics implementations that must agree exactly. It does
  not reduce replay work. Not adopted (ADR-008 chose one continuous path).
- **Merging the Silver and Gold layers:** saves about 10 s per 32 slots at most (estimate) and breaks canonical
  pinning, late-data correction and the required layer contract. Not adopted.

## O4 status (2026-12-13): resolved by ADR-010

Owner instruction of 2026-12-13 ("Silver: Thin Observation Index"): `observations` becomes a thin identity/provenance
index and Bronze the payload evidence; canonical GKG keeps its canonical payload. Decision, guarantee mapping and
migration: [ADR-010](ADR-010-thin-silver-observation-index.md). The O4 row above is the original open question.

## O1 status (2026-12-12): accepted for the experimental replay Gold path only

- **Approval evidence.** Owner instruction of 2026-12-12: "Proceed with ADR-009 O1 for the experimental gap-cell
  replay Gold path … This approval is strictly scoped to the experimental replay path. Do not change production
  `Gold.run`, the live streaming path, or other consumers."
- **Scope.** `prototypes/replay/persist.py` (`--persistence lean` is the replay default; `full` stays available).
  `storage/gold.py` (`Gold.run`), the live path and serving are unchanged. The receipt definition is unchanged
  (`sorted-row-sha256-v1`).
- **Protocol per table:**
  1. **Expected count:** observed while the candidate rows are written (Spark `Observation`, no extra pass;
     independent of commit metadata).
  2. **Receipted INSERT,** with leftover unreceipted rows refused.
  3. **Pinned snapshot:** the receipted snapshot is pinned and its `m04.operation`/`m04.step` checked.
  4. **Count reconciliation:** expected = `added-records`.
  5. **Duplicate keys:** one duplicate-key scan of the pinned generation rows.
  6. **Content hash:** one `logical_digest` of the same rows, whose count must equal the expected count.

  The head is published atomically only after all three tables pass. On retry an existing receipt is verified
  again, never re-inserted.
- **Moved to `full` audit mode:** the pre-write digest of the computed rows. It was the only check proving that the
  committed rows are exactly the computed rows. **Residual risk:** a writer or storage fault that changes values
  without changing the row count is not caught per replay. It is caught by a `full` audit, and consumers still
  verify the committed content against the receipt. A test documents this behavior
  (`test_lean_does_not_detect_a_count_preserving_value_change`).
- **Evidence:** assessment §14; `.local-data/replay-20261212-r5/`.
  - Gold 168.8–171.6 s (r4 `full`) → 128.0–128.9 s (`lean`, two runs).
  - Receipts identical to `full` on every table.
  - 16 persistence and fault-injection tests pass.
