# Stage C — safe repeated operational use: verification record

Live target: GKE attempt 8 (two e2-standard-4 nodes), reused as approved. The roadmap
criteria are in [§4 Stage C](../planning/minimum_cloud_implementation.md#stage-c--safe-repeated-operational-use).
Evidence lives under `.local-data/deployment/stage-c-20261209/` (git-ignored; checksummed).

**Owner decisions (2026-12-09):**
- Deliver code through a guarded in-place image update
  ([ADR-003 amendment 1](../architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md#amendment-1--guarded-in-place-application-image-update-accepted-2026-12-09)).
- Run C1's live acquisition as a bounded 1–2 hour window.

## U0 — guarded in-place image update (prerequisite)

**Implementation:**
- `deployment/update.py` and `deployment update-image [--execute]`.
- **Guards:**
  - the live config record must equal the namespace fingerprint and deployment label;
  - only `images.application` may change; the processing artifact stays equal;
  - the rendered change is limited to the namespace annotation, `gdelt-config`,
    `spark-master` and `spark-workers`;
  - no unresolved Job and no running Job pod.
- **Execution:** apply only those objects; the master recreates; workers are replaced
  one at a time.
- **Resume:** an applied but unfinished roll is completed rather than reported as
  NO_CHANGE.

**Tests:** `tests/test_deployment_update.py`, 7 tests.

**Live, 2026-12-09:**

| Step | Result |
|---|---|
| Image | `sha256:8b8b499e…` (`513de88`); storage, Spark and initializer kits PASS (`stage-a-*-20261209T1127/1131*`); registry digest = local ID; processing artifact unchanged `a758851f…` |
| Read-only check before the change | Live record matched the namespace fingerprint: NO_CHANGE |
| Plan | Config `deb8eca7…` → `06194a86…`; exactly the four expected resources |
| First execute | **Stopped after the master and `spark-workers-0`.** `kubectl delete` prints text and `kube()` parsed it as JSON. Services untouched |
| Fix | `ca5848c` (red-green): `kube(parse=False)` for delete; roll resume |
| Resume | `RESUME_PLAN ['spark-workers-1']`, then RESUMED. All Spark pods on `8b8b499e…`, 0 restarts, workers on distinct nodes. The master moved to `q4f2` (requests still fit) |
| Worker registration | Probe Job PASS on `spark-workers-0` and `-1`. The previous probe result was archived first (`evidence/worker-probe-app-20261209091610-0000.json`, hash-verified); the probe correctly refused to overwrite it |

The control-machine fix (`ca5848c`) postdates the image revision. `update.py` runs only
on the control machine, never in the cluster.

## C1 — supervised acquisition

**Implementation:**
- `deployment/supervisor.py`, run as `ingestion -- supervise`. It reuses the existing
  `gdelt-ingestion` Job identity: GDELT egress, ingestion database role and Bronze
  writer. No new Job type or NetworkPolicy.
- **Each cycle:** the existing `historical` acquisition (download and validate; never
  Kafka), then the existing idempotent `Bronze.promote`.
- **Durable state** on the epoch volume:
  - `supervisor/state.json`, plus one record per cycle;
  - cursor: the first unsettled slot; it never skips;
  - lookback re-checks recent slots, never before the explicit initial cursor (no
    implicit backfill);
  - backlog with attempt counts;
  - exponential backoff on cycle failure;
  - visible blocked work for landing or Bronze version conflicts;
  - an eligibility list of REGISTERED, unblocked versions only;
  - missing evidence once the lookback has passed.
- **Runs are bounded** (`--max-cycles` or `--until`).
- **Safe stop:** SIGTERM/SIGINT or the `supervisor/STOP` file stops between cycles. A
  restart after a crash records `unclean_exits`.

**Local tests:** `tests/test_supervisor.py`, 12 tests.
- Cursor and backlog; retry preserving registered entries; incomplete or unverified
  inputs never eligible; missing handling; landing and Bronze conflicts as blocked
  work; backoff of 60 → 120 → capped; STOP and single-holder lock; crash record;
  deployment binding.
- A run over the **real ingestion coordinator** with a fake GDELT transport: six real
  landings promoted with re-hashed bytes; no implicit backfill; an upstream republish
  with different bytes shows up as `LANDING_VERSION_CONFLICT` while all other versions
  stay identical.

**Live** (bounded window 11:45–12:09 UTC; start slot `20261209103000`; 60-minute
lookback, 30-minute delay; `c1/`):

| Run | What happened | Supervisor state |
|---|---|---|
| 1 (2 cycles) | Cycle 1: 17 archived, `gkg/translingual/…110000` listed but **HTTP 404** after 3 attempts (`unavailable`). Cycle 2: that source archived on retry; `…111500` translingual GKG 404 | Cursor held at 11:00, then advanced to 11:15; 23 eligible; backlog 1 (`ACQUISITION_UNAVAILABLE`); STOPPED, bound reached |
| 2 (pod deleted, SIGTERM) | Stop flag set; the in-flight cycle finished within the grace period; Job Complete | STOPPED (`requested`) after cycle 3; backlog attempts 2; cursor unchanged |
| 2b (force delete, SIGKILL during discovery) | Job **Failed**, no retry pod | State intact (atomic writes); still `RUNNING`, marking the unclean exit |
| 3 (restart, then STOP file) | Cycle 4 registered the previously missing source; the STOP file stopped the run 11 s later, between cycles | STOPPED (`requested`); cursor 11:30; 24 eligible; backlog 0; blocked 0 |

Bronze fingerprints, before against after (`42-c1-comparison.txt`):
- the 6 B1 rows are unchanged;
- all 23 Run-1 eligible versions are identical (SHA-256 and manifest reference) in the
  final Bronze rows and the final state;
- 24 new rows for slots 10:30–11:15, all REGISTERED, all eligible;
- 0 multi-version files.

The STOP file was archived (`43-stop-file-cleared.json`) and removed.

**Criteria:**
- **Poll, restart and retry preserve registered bytes and provenance:** live and local.
- **Incomplete or unverified input never eligible:** live (404s held in the backlog)
  and local (failed promotion, invalid archive).
- **Conflicting logical-source versions raise visible blocked work:** **local only.**
  GDELT can't be made to republish a file. Local evidence covers the real coordinator
  and landing conflict path, and the Bronze multi-version path.

**Limitations and costs:**
- **Index snapshots:** each cycle's discovery downloads and keeps both GDELT master
  lists (about 130 MB and 143 MB) as provenance. That's about 1.1 GB per hour at a
  15-minute interval on the 10 GiB epoch volume. Fine for bounded windows; continuous
  operation needs a reviewed discovery change (`ingestion/` is part of the processing
  artifact) or a retention policy.
- **Bronze growth:** about 24 sources per hour of slots, plus landing copies on the
  epoch volume.
- **Cost:** CPU per cycle is negligible; 40–45 s per cycle, dominated by downloads.
- **Not verified live:** the crash record (`unclean_exits`) ships with the next image;
  it was added after the live window.
