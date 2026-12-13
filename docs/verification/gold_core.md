# Gold core, A14 + qrev, and content hash v2: local verification (2026-12-13)

**Scope (owner instructions of 2026-12-13):** ADR-009 O2 v2 adoption with version dispatch (committed `2cb5f25`);
A14 + `qrev` for `m05-v3` only; the standalone Gold core on Iceberg (`storage/gold_core.py`). Local only: Hadoop
catalog on the local file system, in-memory control and manifest store. No M6 bootstrap, Kafka, serving publication,
GKE or GCS run. `Gold.compute` (the oracle), the legacy `dense-v1` path and the serving boundary are unchanged.

## 1. What changed

| Area | Change |
|---|---|
| `storage/gold.py` | `WINDOW_SCHEMA_V3` / `SCHEMAS_V3`: `m05-v3` windows without `sources`/`evidence`. `SCHEMAS` and `class Gold` unchanged |
| `storage/gold_cells.py` | `qrev_value` / `quarter_revisions` / `with_qrev` (content-addressed quarter revision); `coordinates` (A05 coordinate cells as their own grain) |
| `storage/gold_assembly.py` | windows output in `SCHEMAS_V3`; optional stored coordinate cells; `evidence_table` carries `qrev` |
| `storage/bootstrap.py` (M6) | windows persisted in `SCHEMAS_V3`; evidence with `qrev`; oracle comparison drops the arrays and checks they are redundant (`ARRAYS_NOT_REDUNDANT`). Not rerun |
| `storage/gold_core.py` | new: `GoldCore.run(SilverSnapshot, Q*)` for bulk and incremental Gold; 8 Iceberg tables (`occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`, `windows`, `baselines`, `bursts`); receipted DELETE/INSERT per table with explicit layout; committed-snapshot verification; `gdelt-gold-core-v1` manifest; atomic head swap; rollback of abandoned or rejected writes; evidence retention for pinned releases |
| `prototypes/replay/qualify.py` | comparison accepts `m05-v3` windows without arrays |

Design notes: [window computation §3](../architecture/window_computation.md#3-gold-tables-iceberg-on-gcs-gold-namespace).

## 2. Guarantees and what enforces them

| Guarantee | Enforced by | Test |
|---|---|---|
| Core output = oracle `Gold.compute` (`m05-v2`, `m05-v3`), every shared column | exact multiset comparison on 9 boundary ends | `test_bulk_equals_oracle_and_evidence_drill_down` |
| Dropped arrays lose nothing | A03/A04 drill-down rebuilt from the pinned evidence = oracle arrays; every other oracle array empty or (A05 coordinate) equal to the dimension | same; `tests/test_gold_assembly.py` |
| Incremental = bulk | bulk(A) + incremental(B, Q*) equals a fresh bulk(B) on all 8 tables (v2 digest, `generation_id` excluded) | `test_incremental_equals_bulk` |
| Stored = computed | per table: committed scope rows equal the materialized candidate (count + v2 lanes); a writer that stores other rows is refused and the head does not move | `test_writer_storing_other_rows_is_detected` |
| Receipts identify content | manifest hash of every table = full v2 pass over its pinned snapshot; `serving.source.verify_outputs` accepts the manifest | `test_bulk_equals_oracle_and_evidence_drill_down` |
| Crash safety, no repeated commit | a crash after every DELETE, INSERT and verification step and after the manifest, each followed by resume; one INSERT snapshot per table and publication; result equals an uninterrupted run | `test_crash_after_every_step_then_resume` |
| Retry after an accepted swap | the request identity (independent of the head) returns the accepted publication | `test_crash_after_head_swap_is_idempotent` |
| One writer, atomic visibility | a second publication is refused while one is unfinished; `abandon` + rollback to the head's snapshots; a stale head is rejected and rolled back next time | `test_concurrent_publication_refused_then_abandon_rolls_back`, `test_stale_head_is_rejected_and_rolled_back_next_time` |
| Evidence retention | old quarter revisions stay while a retained release pins them, readers of the new head never see them, and they are removed once unpinned | `test_evidence_retention_follows_pinned_releases` |
| Explicit layout | at most one file per day partition (q tables) and per day and width (outputs) per commit | `test_bulk_equals_oracle_and_evidence_drill_down` |

## 3. Limits

- Quality policy `m05-v2` only: `m05-v1` quality flags are global, not slot-incremental.
- All three widths are recomputed for every affected end (A12 independent widths not yet exploited); `occ` and cells
  retention are not implemented; Iceberg snapshot expiry is not run.
- The M6 bootstrap still uses its own Gold stage; it is not switched to the core, and its changed code was not rerun.
- Synthetic data only; no performance measurement of the core; no GCS run.

## 4. Tests run (2026-12-13, all pass; logs in `.local-data/gold-digest-20261213/logs/`)

| Suite | Result |
|---|---|
| `RUN_GOLD_CORE=1 tests.test_gold_core` | 8 OK (404 s) |
| `RUN_REPLAY_SPARK=1 tests.test_gold_assembly tests.test_replay_cells_gold tests.test_gold_cells` | 14 OK, 5 skipped (other opt-ins) |
| `RUN_M05_SPARK=1 discover -s tests -p 'test_gold*.py'` (oracle, digest v1/v2, quality, assembly interface) | 75 OK, 11 skipped |
| `discover -s tests` (default offline) | 687 OK, 131 skipped |
| `discover -s serving/tests -t .` | 50 OK, 2 skipped |
