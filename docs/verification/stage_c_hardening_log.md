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
