# M3/M4 local incremental slice: interim record

**Date:** 2026-12-12, updated 2026-12-14. **Status:** **all scenarios A–F pass locally on the merged `main`**
(run5c, 42/42 checks, 2026-12-14), including scenario E: incremental Silver equals a full rebuild, and the reference
`Gold.compute` (m05-v1 and m05-v2) gives identical windows, baselines and bursts on both. The Gold core (m05-v3) is
**not** driven by the stream yet; the paused run3 operation is still unresolved. Not cloud-qualified; not deployed.

Evidence (2026-12-14): `.local-data/bprime-m3-local-20261214/`, see [run5 series](#run5-series-2026-12-14).

Earlier evidence: `.local-data/bprime-m3-local-20261212/`:
- `run4/result.json` (28/28 checks);
- `run1-failed-jdk-pin/`, `run2-failed-owner-left-by-run1/`, `run3-failed-stale-catalog-cache/`.

## Implemented

| Component | File | Contract |
|---|---|---|
| Slot ledger and stream batch markers | `storage/sql/bprime-ledger.sql` + `storage/sql/bprime-stream.sql` (stream batch markers; applied only to local databases) | `MISSING → ACQUIRED → PUBLISHED → CONSUMED`, plus `HISTORICAL_COMMITTED` (M6). Transitions, marker immutability and no-delete are enforced by a PostgreSQL trigger |
| Ingest service path | `storage/ledger.py` (`ingest`, `Ledger`, `marker`) | `Bronze.promote` → ACQUIRED → `publication.publish` → PUBLISHED marker (written after the flush). A revised version is refused before any Bronze write |
| Incremental Silver | `storage/silver_incremental.py` | Dedup append; key-scoped `canonical_sql` MERGE (merge-on-read); Q* persisted before each canonical commit |
| Long-running stream | `processing/streaming/incremental.py` | Kafka `foreachBatch`; CONSUMED only when committed Silver reproduces the marker's publisher digest and the offsets cover every marker range; idle reconciliation ticks; `status.json`; SIGTERM drain. The Iceberg catalog cache is disabled |
| Harness | `processing/bprime_local.py`, `processing/bprime_fixtures.py`, `tests/test_bprime_incremental.py` | — |

**Schema prerequisite.** The harness creates no schema. Its control database (the `M04_*_DSN` environment) must hold the
control migrations plus `storage/sql/bprime-ledger.sql` then `storage/sql/bprime-stream.sql`, applied as `m04_control`.
`require_schema` checks the tables, the `HISTORICAL_COMMITTED` state and the three triggers before any write and names
what is missing. `stream_database` provisions a disposable database with all of it. Runs 1–4 used the shared local
control database, where these files were applied by hand.

## Results (run4)

- **A:** continuous processing of two slots by one process. Batches recompute only the touched keys (for example 13 of 25 event keys).
- **B:** a partial slot stays INCOMPLETE.
- **C:** out-of-order slots; a marker arriving after its data (consumed by reconciliation); delayed sources; duplicate source delivery (no re-publication); identical versus different repeated markers; an invalid transition refused by PostgreSQL; a revised version refused; duplicate Kafka messages adding 0 rows.
- **F:** idle CPU 1.7% of one core over 30 s, with status IDLE and lag 0. SIGTERM exits 0 with the owner STOPPED. Restart resumes without reprocessing.
- **D:** an ingest crash after Bronze and after Kafka; hard kills of the stream after the observations commit, after Silver, after the ledger, and before the Spark commit. All converged after restart.
- **Recovery cost of a crash:** the persistent `canonical` owner needs an explicit release once the process is proven dead (existing contract). The stream can't restart unattended on Kubernetes yet.

## Changes and checks after run4

These changes postdate the run4 evidence and have not run end to end:
- `storage/ledger.py`: `HISTORICAL_COMMITTED` is a state and terminal for slot completeness, and `ingest` returns the
  recorded row for a `HISTORICAL_COMMITTED` source of the same version without any Bronze, Kafka or ledger write;
- `storage/silver_incremental.py` creates its tables through the shared `bprime_tables.initialize_silver` (the same DDL);
- `processing/bprime_local.py`: helpers shared with M6 moved to `processing/qualification.py`; the schema check above.

Checks run on 2026-12-12 (`python -m unittest tests.test_bprime_incremental`):
- pure: 18 tests OK, including the `HISTORICAL_COMMITTED` completeness rules, the `ingest` early return (no Bronze,
  ledger, publisher or fault point is reached; another bound version is still a conflict; other states still reach
  Bronze) and `require_schema`. Removing `HISTORICAL_COMMITTED` from `TERMINAL`, or the early return, fails them;
- `RUN_BPRIME_LEDGER_PG=1`: the 5 trigger tests OK against a disposable database created from the current
  `bprime-ledger.sql` and `bprime-stream.sql` and dropped afterwards (the shared control database is not touched). They
  cover the lifecycle guards, the late arrival, `HISTORICAL_COMMITTED` as an insert-only terminal state that the stream
  cannot consume, and immutable stream batch markers.

## Run5 series (2026-12-14)

All three runs use the unchanged harness through an untracked wrapper
(`.local-data/bprime-m3-local-20261214/run5.sh`, `run5.py`), on local services only (Kafka, PostgreSQL and SeaweedFS;
Java 17, `local[2]`), base commit `3502172`:
- a throwaway control database per run from `stream_database` (all migrations, including the ledger and stream SQL);
- a fresh temporary SeaweedFS per run (`127.0.0.1:18333`, the same role-scoped identities), so the fixed 2031 fixture
  sources cannot collide with create-only Bronze manifests of earlier runs. The fixture dates are unchanged;
- new Kafka topics per run (`bp-<key>.*`).

Each run records its revision, `git status` and, for run5b and run5c, the exact uncommitted diff (`run5b.diff`,
`run5c.diff`).

| Run | Code | Result | Finding |
|---|---|---|---|
| run5 | `3502172` | 4 checks pass (A, B); the stream stops at slot 3 after 151 s | **Regression from ADR-010** (`f056358`): `Stream.digests` gave a valid-empty source (0 accepted, 0 landed) the digest `None` instead of the empty-input SHA-256, so `consumable` raised `Committed Silver differs from the published source version`. run4 passed this case at `6265935`; the unit tests called `consumable` directly and never reached `Stream.digests` |
| run5b | + digest fix and regression tests | 36 of 37 checks pass; A–D and F all pass; E stops in the Gold comparison | (1) Silver quarantine: 1 row only in the rebuild, the fixture's parser reject (events slot 1, row 8, `INVALID_COLUMN_COUNT`). This is the ADR-004 §6 archive/transport difference, which the harness compared row for row. (2) `Not enough memory to build and broadcast the table`: the comparison session's 768 MB local driver |
| run5c | + quarantine parity check and no broadcast on the comparison session | **42/42**, 854 s | — |

**Changes (uncommitted at the time of writing):**
- `processing/streaming/incremental.py` `Stream.digests`: the empty-input digest only for a version with 0 accepted and
  0 landed rows. A version still awaiting rows keeps `(count, None, 0)`, which `consumable` returns as PENDING
  (`count < accepted`) before any digest comparison.
- `tests/test_bprime_incremental.py` `StreamDigestTests`: `Stream.digests` → `consumable` for a valid-empty source
  (CONSUMED), a source expecting rows with none landed (PENDING), a partly landed source (PENDING), and a valid-empty
  source holding rows (raises). The first failed before the fix with run5's error.
- `processing/bprime_local.py` `quarantine_parity` (ADR-004 §6; nothing excluded):
  - typed rejects (`INVALID_TYPED_FIELD: …`): incremental quarantine equals the rebuild's typed-reject rows on every
    column but `ingested_at` and `raw_b64`;
  - parser rejects: the rebuild's identity set `(dataset, feed, slot, file_version_id, row_number, reason)` equals the
    rejects persisted in the consumed markers, and no incremental quarantine row sits at a persisted reject.
- `processing/bprime_local.py` `compare_with_rebuild`: `spark.sql.autoBroadcastJoinThreshold=-1` on the comparison
  session only. The join strategy changes, not the results; the stream under test keeps its own session.

**run5c checks:** A 3/3, B 1/1, C 11/11, D 6/6, F 7/7, E 14/14. In the E table, rows are stream / rebuild and the
last column counts rows found on only one side:

| E check | Rows | Only stream / only rebuild |
|---|---|---|
| Silver observations | 443 / 443 | 0 / 0 |
| Silver events | 114 / 114 | 0 / 0 |
| Silver mentions | 230 / 230 | 0 / 0 |
| Silver gkg | 96 / 96 | 0 / 0 |
| Quarantine, typed rejects | 1 / 1 | 0 / 0 |
| Quarantine, parser rejects | 1 persisted, 1 in the rebuild | identity sets equal; 0 stream rows at a reject |
| Fixture coverage (DISPUTED, RECORD_ID_REUSED, quarantine, parser reject) | — | pass |
| `Gold.compute` m05-v1 windows / baselines / bursts | 833 / 90 / 90 | 0 mismatches each |
| `Gold.compute` m05-v2 windows / baselines / bursts | 833 / 90 / 90 | 0 mismatches each |
| Changed quarters (Q*) per batch vs an independent full-snapshot diff | 18 batches | 0 mismatches |

Silver tables have 0 duplicate keys. Lowest free memory during run5c was 1.9 GB, highest swap 0.9 GB, lowest free disk
2.2 GB. Unit tests after the changes: `python -m unittest` over the B′, bootstrap, cadence, abandon, reader-group, Gold
core and thin Silver suites, 84 tests OK, 38 opt-in tests skipped.

**Scope of the E evidence:** a 10-slot synthetic fixture. Gold is compared with the reference `Gold.compute`, not the
Gold core: the stream does not call `GoldCore.run` yet.

## Open items

1. **Scenario E passes** (run5c). Remaining limits: per-run fixture dates (the harness still uses fixed 2031 slots and needs fresh object storage per run), and the Gold core is not yet driven by the stream.
2. **The paused run3 operation is not resolved.** `reconcile-operation` is qualified only on `silver-operation-v1` records, not on `bprime-silver` records. Resuming also needs the persistent `canonical` owner left RUNNING by run4 to be released once the writer is proven dead.
3. **Not implemented:**
   - `lastupdate` polling;
   - `masterfilelist` gap recovery;
   - locator partitioning;
   - scan and rewrite amplification measurement;
   - the handoff.
4. **Unbounded per-tick scans:** `Ledger.slots` reads every ledger row, and `committed_step` scans all snapshots.
