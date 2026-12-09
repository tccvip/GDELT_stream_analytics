# Stage C operational hardening — work log (C4, C3, C1)

Durable progress log for the owner-requested hardening (2026-12-09). **Resume from here:**
read this file, `git status`, `git log`, and the evidence directory before doing anything.

- **Scope and boundaries:** local implementation, emulators and qualification only.
  Attempt 8 stays intact: no live ClickHouse or config change, no restart, no image push
  or update, no GCP resources, no IAM, no migration, no destructive Iceberg maintenance.
  Stop after local work and the deployment plan; wait for owner review.
- **Evidence directory** (git-ignored, checksummed): `.local-data/hardening-20261209/`
  with `c4/`, `c3/` and `c1/`.
- **Commit rule:** one logical commit per workstream step; no cross-workstream mixing.

## Plan

1. Baseline: repository `8b8e031`; local disk 13 GB free; about 2.7 GiB RAM available;
   attempt 8 healthy.
2. **C4:** reproduce the `system.metric_log` merge-memory problem locally on the pinned
   ClickHouse 25.8.4.13 image; root cause; version-supported fix; regression test;
   deployment configuration and ADR proposal.
3. **C3:** profile the epoch-1 and epoch-2 evidence (per-batch Silver and Gold
   timings); explain 20 → 53 minutes; targeted optimization; before/after equivalence.
4. **C1:** index caching and bounded retention; landing pruning after verified
   registration; GCS Bronze abstraction on the native client, tested against an
   emulator; Workload Identity design.
5. Tests, kits, images (local only), deployment plan, final report.

## Progress

| Time (UTC) | Step | State | Commits / evidence |
|---|---|---|---|
| 2026-12-09 | Baseline and log created | done | — |
| 2026-12-09 16:45 | **C4 diagnosed, fixed, regression-tested** | done (local) | `5fd38f5`; evidence `c4/` |

## C4 — ClickHouse `system.metric_log` (state: implemented locally, NOT applied live)

**Root cause** (reproduced offline on pinned `clickhouse-server:25.8.4.13`, 3 GiB container
limit; `c4/repro/`):
- **Trigger:** `system.metric_log` has 1,412 columns. Once its parts hold about 20k rows,
  a merge result exceeds `min_bytes_for_wide_part` (10 MB) but stays below
  `vertical_merge_algorithm_min_rows_to_activate` (131,072). The merge is therefore
  **horizontal into a Wide part**, which opens writers for all 1,412 columns at once.
- **Why the tracker diverges from real memory:** the tracker counts every allocated
  per-column buffer, though few pages are touched (tracked 2,328 MB against resident
  1,339 MB at failure). `memory_worker_correct_memory_tracker=0`, so it never re-syncs.
- **Failure:** `Code 241 … would use 2.70 GiB (attempt to allocate chunk of 4.16 MiB)`,
  identical to production. While the tracker is saturated, unrelated allocations
  (serving inserts) fail too.

| Variant | Merge | Tracker / resident peak | Code 241 |
|---|---|---|---|
| Defaults | fails | 2,328 / 1,339 MB | 27 |
| F1: keep Compact parts | ok | 889 / 1,605 MB | 0 |
| **F2: vertical merges (chosen)** | ok, 1 Wide part | **408 / 994 MB** | 0 |
| F2 at ~120k rows | ok | 1,254 / 2,138 MB | 0 |
| F4: tracker correction only | ok, but marginal | 2,251 / 1,605 MB | 0 |

**Fix:** `deployment/kubernetes.py` renders
`<metric_log><settings>vertical_merge_algorithm_min_rows_to_activate = 1,
vertical_merge_algorithm_min_columns_to_activate = 1</settings></metric_log>`. metric_log
stays enabled and Wide. F4 is documented but not adopted, because it changes global
accounting and only narrowly avoids the cap.

**Tests:** `tests/test_clickhouse_metric_log.py`.
- Two unit tests: metric_log enabled with vertical settings; HTTPS-only unchanged.
- Two opt-in native tests (`RUN_CLICKHOUSE_NATIVE=1`): the defaults reproduce `Code 241`
  (sensitivity check), and the rendered settings merge every row. Run time 152 s.
- Full suite: 387 OK (39 skipped).

**Rollout behavior** (verified locally):
- At the first log flush after a restart, ClickHouse recreates `system.metric_log` with
  the new settings and **keeps the old data as `system.metric_log_0`**.
- `metric_log_0` keeps the **old** settings and fails the same merge (`Code 241`
  reproduced). After `ALTER TABLE system.metric_log_0 MODIFY SETTING …`, it merges all
  20,041 rows into one Wide part.

**Live rollout plan (prepared; needs owner approval, not executed):**
1. **Read-only diff of rendered vs live:** the only real change is ConfigMap
   `gdelt-clickhouse`. The StatefulSet "differences" are empty lists the API server drops
   (`live-vs-rendered-paths.txt`). The config fingerprint is unchanged, so the existing
   guarded `apply --execute` carries it; no image change.
2. `collect`, then `deployment apply --execute`.
3. Replace `clickhouse-0` using the documented cordon procedure, so it returns to the
   services node; the volume is retained. Serving is unavailable for about 20–30 s.
4. After the first flush:
   `ALTER TABLE system.metric_log_0 MODIFY SETTING vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1`
   (repeat for any other `metric_log_N`).
5. Verify:
   - `SHOW CREATE TABLE system.metric_log` shows the settings;
   - `OPTIMIZE TABLE system.metric_log_0 FINAL` succeeds;
   - no new `Code 241`;
   - B4/C4 reader checks (`verify -- retry` on the latest domain epoch) still pass.

**ADR:** none required. It's a system-table configuration change within the accepted
architecture, rolled out through the existing apply path. It does need live-change
approval.

**LIVE RISK (attempt 8):** `metric_log` held 6,600 rows at 16:42 UTC (about 60
rows/min since the 14:52 truncation). At about 20k rows the failure recurs: **expected
around 20:25 UTC on 2026-12-09.** Until the fix is applied (or the diagnostic truncation
repeated, owner-approved), ClickHouse writes and possibly Grafana queries will fail
intermittently.
