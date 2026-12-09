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

## C3 — processing efficiency (in progress)

**Profile** (existing epoch evidence: control-DB operations and Spark progress;
`c3/profile.json`, `c3/profile-analysis.txt`):

| | Epoch 1 (12 sources) | Epoch 2 (24 sources) |
|---|---|---|
| Driver run | 1,170 s | 3,208 s (first batch 729 s includes the crash and recovery) |
| Micro-batches | 11 (≈2,000 Kafka records each) | 22 |
| Silver MERGE per batch | 30 → 50 s | 29 → 82 s |
| Gold generation per batch | 38 → 88 s (261 cells) | 45 → 149 s (522 cells) |
| Outside batches | 24 s | 29 s |

**Root cause:** every micro-batch copy-on-write merges the cumulative Silver tables and
recomputes a full Gold generation. Per-batch cost grows with cumulative size, and the
batch count grows with records, so total time grows roughly quadratically. The batch
count comes from the contract's `max_offsets = min(2000, accepted//2)`, a Phase 4 harness
value (`343b8a6`) with no recorded resource rationale.

**Change, uncommitted pending measurement:** the C2 planner uses
`frozen_max_offsets = min(accepted, 50000)`, with an optional
`prepare -- epoch --max-offsets N` override. No M06 or algorithm change.

**Incident (my error, 2026-12-09 17:0x):** I edited `ingestion/` files for C1 while the
first local before/after runs were executing. `ingestion/` is part of the processing
artifact. Run B refused to start ("changed artifact"), and run A stopped at micro-batch 3
("Input artifact/policy differs"). The guards worked; no mixed output was accepted. Both
runs are invalid, and their partial local namespaces stay as local debris. **Rule from
now on: never modify `ingestion/`, `storage/` or `processing/` while a measured run
executes.**
- The C1 work in progress is in `git stash@{0}` ("C1 WIP: index cache"). Restore it with
  `git stash pop` after the C3 runs.

## C1 — design notes (written while C3 runs execute; implementation follows)

**GDELT master lists (probed 2026-12-09, `c1/gdelt-head.txt`):**
- Served from Google Cloud Storage: `ETag` = MD5, `x-goog-generation`,
  `x-goog-hash: md5=…, crc32c=…`, `accept-ranges: bytes`, 130,260,766 bytes.
- A conditional GET returns **304** with 0 bytes; a tail range returns **206** with exactly
  the requested bytes.
- **Design (stashed as WIP):** `ingestion/downloader/index_cache.py`. Append-range fetch
  with `If-None-Match`, verified against the whole-object MD5 and stored length, with a
  full-download fallback; per-run provenance JSON instead of full copies; one gzip
  snapshot per list per UTC day, `keep_days` = 3.

**Landing pruning:** `archive_source` re-hashes the local archive for any registered
source, so pruning needs an explicit receipt. Write `pruned.json` (object URI, SHA-256,
size, file-version ID, verification time) only after `Bronze.promote` returns REGISTERED
and the remote bytes re-verify. `archive_source` then accepts "registered + pruned
receipt with a matching checksum" without a local file.

**GCS Bronze (hybrid):**
- **Backend:** `storage/objects.py` gains a backend chosen per URI scheme. `s3://` stays
  boto3 on SeaweedFS (curated/Iceberg); `gs://` uses the native `google-cloud-storage`
  client with Application Default Credentials, i.e. Workload Identity. No keys in images
  or configuration.
- **Create-only and checksums:** create-only via `if_generation_match=0`; checksums via
  the server MD5/CRC32C plus a local SHA-256 on read-back (stored as object metadata as
  today).
- **Location:** the Bronze scheme comes from configuration (`M04_BRONZE_URI`, default
  `s3://gdelt-bronze`). Existing manifests keep their `s3://` URIs; there is no migration
  or rewrite. A new deployment registers new versions to `gs://`.
- **Local verification:** the `fake-gcs-server` emulator via `STORAGE_EMULATOR_HOST`.
- **New dependency:** `google-cloud-storage`, pinned in the image's wheelhouse. A1 needs
  requalifying.

### C3 result (committed `84b04d3`; local qualification only)

Local before/after on the same frozen slot (`20261106001500`, 6 sources, 8,559 records):
two independent epochs (A3, B3) on the local compose stack, pinned JDK, `local[1]`
(`c3/local/`).

| Measure | A3: `min(2000, accepted//2)` | B3: `min(accepted, 50000)` |
|---|---|---|
| Micro-batches / Gold generations | 5 / 5 | 1 / 1 |
| Wall time | 221 s | **82 s** |
| Peak memory (driver JVM + Python, sampled) | 2,526 MB | 2,456 MB |
| Silver objects / bytes | 107 / 83.0 MB | 23 / 38.7 MB |
| Gold objects / bytes | 63 / 4.0 MB | 15 / 1.1 MB |

**Equivalence** (`c3/local/compare-summary.txt`): all 5 Silver tables and the final Gold
generation (windows 44,730, baselines 27,783, bursts 27,783) are identical in row counts
and order-independent content hashes. Excluded: `ingested_at` (Silver) and
`generation_id` (Gold) only.

**Local incidents, all resolved:**
- The first two attempts were invalidated by my artifact edit, see above.
- Their interrupted run left the **local** canonical owner RUNNING. It was released with
  the existing `release-owner` API and the exact token, after verifying the stopped proof
  and that PID 382067 was absent (`owner-release-local.json`). Local only.
- The pinned JDK (`17.0.21.0.3`) had to be used; the system JDK is refused by the
  runtime guard.

**Not yet shown:**
- The 24-source epoch-2 scale in one batch; the local memory budget doesn't allow it.
  The projected speedup is larger there, because the cost being removed grows with batch
  count × cumulative size, but that's an estimate.
- Live qualification on GKE: the next deployment's C2 epoch reference check (final Gold
  equals single-pass batch Gold) is the acceptance gate.

**Unchanged, a proposal only:** each micro-batch still recomputes a full Gold generation,
and the Silver MERGE is copy-on-write. Both matter for *continuous* streaming domains.
Changing them would alter M06 or storage semantics and needs a separate proposal.

### C1 implementation progress (2026-12-09/10)

| Commit | Change | Tests |
|---|---|---|
| `4af049a` | `IndexCache`: verified append-range fetch of GDELT master lists; per-run provenance; bounded daily snapshots | `tests/test_index_cache.py` (7), against a local GCS-like origin |
| `9af0f05` | `archive_source` accepts pruned landings only with a matching REGISTERED receipt | `tests/test_landing_prune.py` (5) |
| `1534463` | Supervisor enables the cache and prunes after verified registration | included above |
| `abcf37a` | GCS Bronze backend (`google-cloud-storage` 3.18.0, ADC/Workload Identity only, create-only `if_generation_match=0`), `M04_BRONZE_SCHEME` | `tests/test_objects_gcs.py` (7, including 2 opt-in emulator tests; fake-gcs-server 1.52.2 pinned by digest) |

Full suite at `abcf37a`: 409 OK (41 skipped, opt-in).

**Live GDELT check of the cache** (public HTTPS, from this machine;
`c1/gdelt-live/measure.out`): the initial full fetch, then the immediate repeat and the
periodic polls all returned **304 with 0 bytes downloaded**. A 206 append is still
pending the next GDELT list update.

**Image consequence (important for resuming):** stage images are source-only overlays on
the qualified A1 base, and `deployment/stage_image.py reseal` **refuses any change** to
`requirements.txt` or `storage/requirements.txt`. The GCS closure (19 new wheels) therefore
needs a **new A1 base image** (`deployment/package.py prepare`, docker build) and A1
requalification. Until it exists, none of the three kits can qualify HEAD.
- Qualified A1 inputs available locally: base `ubuntu:26.04@sha256:59ece4bf…`, APT
  snapshot `20261203T000000Z`, Python 3.14.4 source, JDK debs
  (`.local-data/audits/native-unblock-20261129`), Ivy (`.local-data/phase3/ivy`), the
  wheelhouse (`a1-qualification-20261204/context-v4/inputs/wheels`) and the CA deb.
- **Next step:** build a new wheelhouse (qualified wheels plus the 19 GCS wheels, all
  hash-verified), run `package prepare --dry-run`, then build, then run the kits.
