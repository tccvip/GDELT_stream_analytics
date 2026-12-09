# Attempt 9 deployment plan (C1 + C3) — prepared for review, NOT executed

Status: **proposal**. Every cloud step below needs explicit owner approval. Nothing here has
been run against GCP or the cluster except the read-only inspections cited.
Depends on: [ADR-005](../architecture/adr/ADR-005-bronze-on-gcs.md) (Proposed),
[hardening log](../verification/stage_c_hardening_log.md).

## 1. What attempt 9 changes

| Area | Attempt 8 | Attempt 9 |
|---|---|---|
| Bronze archives and manifests | SeaweedFS `s3://gdelt-bronze` (ADR-002) | GCS `gs://<bucket>` (ADR-005), create-only, Workload Identity |
| Iceberg Silver/Gold | SeaweedFS | SeaweedFS (unchanged) |
| Control and catalog | PostgreSQL | PostgreSQL (unchanged) |
| Acquisition | Full master-list download per run; landings kept | Verified append-range index cache; landings pruned after verified registration (C1) |
| Frozen-epoch micro-batch | Many small batches | Up to 50,000 offsets per batch (C3); Gold semantics unchanged |
| ClickHouse `metric_log` | Fixed live on 2026-12-09 (C4) | Same rendered configuration |
| Image | `a40f8995…` (A1 base `b81f6334…`) | New A1 base `b7674f7d…` (GCS closure) plus overlay rebuilt at the final revision; processing artifact `ed2d3faa…` |

Configuration: the attempt-8 config plus a `bronze_store` block (`529378d`):
```json
"bronze_store": {"scheme": "gs", "bucket": "<bucket>", "project": "<project-id>",
  "writer_gsa": "gdelt-bronze-writer@<project-id>.iam.gserviceaccount.com",
  "reader_gsa": "gdelt-bronze-reader@<project-id>.iam.gserviceaccount.com",
  "google_apis": "private"}
```
It also needs a new `deployment_id`, `namespace` (for example `gdelt-a9`), `topic_prefix`,
`kafka_cluster_id`, the new image digest and artifact, and `storage.seaweedfs: 10Gi`
(see §3.6). Without `bronze_store` the render is byte-identical to attempt 8's.

## 2. Read-only facts (inspected 2026-12-09; evidence `.local-data/attempt9-prep-20261209/`)

- **Cluster:** `gdelt-trial`, `us-central1-a`, GKE 1.35.8-gke.1796003 (STABLE channel),
  `ADVANCED_DATAPATH` (Dataplane V2), **private nodes without external IPs**.
- **Identity:** Workload Identity **not enabled**. Node pool `default-pool`: 2 ×
  e2-standard-4, default compute service account with `cloud-platform` scope, upgrade
  settings `maxUnavailable: 1`, no surge configured.
- **Node labels** `gdelt.io/services` and `gdelt.io/compute` are set in the node-pool
  configuration, so they survive node recreation.
- **Network:** subnet `default` has **Private Google Access enabled**; Cloud NAT
  `gdelt-nat` (all ranges); default route `0.0.0.0/0` to the internet gateway; no egress
  deny firewall; no Cloud DNS private zones.
- **Quota (region):** SSD 180 / 250 GB used (two 50 GB boot disks plus attempt 8's
  30 + 5 × 10 GB volumes); CPUS 8 / 32; snapshots 0 / 1000.

## 3. Resolved design items

Sources for 3.1, 3.2, 3.4 and 3.5 are **web search result summaries of the official
Google Cloud documentation; the pages themselves could not be fetched in this session.**
Re-check the cited pages before executing.

### 3.1 Dataplane V2 metadata-server egress
Workload Identity tokens come from the GKE metadata server. The GKE network-policy
documentation lists **169.254.169.254/32 on TCP 80 and 8080** (Dataplane V2), and
**169.254.169.252/32 on TCP 987 and 988** (GKE ≥ 1.21). It advises allowing every
combination so that upgrades do not break token fetches.

- **Rendered:** NetworkPolicy `gdelt-google-apis` allows exactly these four destinations
  plus Google APIs on 443.
- **Who it applies to:**
  - Bronze writers: `gdelt-ingestion`, `gdelt-prepare`.
  - Bronze readers: `driver` (also used by serving and probe pods), `spark-worker`
    (executors read archives in `storage/silver.py`), `gdelt-reference`.
- **Unchanged:** the existing `gdelt-public-downloads` policy still excludes
  `169.254.0.0/16` for everything else.
- Sources: [network policy](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/network-policy),
  [authentication troubleshooting](https://docs.cloud.google.com/kubernetes-engine/docs/troubleshooting/authentication),
  [release notes](https://docs.cloud.google.com/kubernetes-engine/docs/release-notes).

### 3.2 Private Google API access for GCS
- With Private Google Access, private-IP VMs reach the **default** domain
  `storage.googleapis.com` on its public IPs with no DNS change. That requires a default
  route to the internet gateway and no blocking egress firewall, which section 2 confirms.
  However, a NetworkPolicy would then have to allow 443 to all public IP space, which
  would give Spark executors general internet egress.
- **Recommended: `google_apis: private`.** Use `private.googleapis.com` (199.36.153.8/30)
  with a **Cloud DNS private zone** for `googleapis.com`:
  - `private.googleapis.com` A records 199.36.153.8–11;
  - `*.googleapis.com` CNAME to `private.googleapis.com`.

  Egress is then limited to that /30. The zone applies VPC-wide, so GKE system components
  also use the VIP (a supported configuration). The documentation summary also lists
  34.126.0.0/18 for routes and firewalls. **Before rendering, confirm whether that range
  is used for `private.googleapis.com` DNS answers;** if it is, add it to
  `PRIVATE_GOOGLE_APIS`.
- **Fallback: `google_apis: public`.** No DNS change, but broader egress for the Bronze
  reader and writer pods.
- Sources: [configure Private Google Access](https://docs.cloud.google.com/vpc/docs/configure-private-google-access),
  [Private Google Access](https://docs.cloud.google.com/vpc/docs/private-google-access).

### 3.3 Least-privilege IAM (Workload Identity)

| Identity | Grant (bucket-level only) | KSA bound through `iam.gke.io/gcp-service-account` |
|---|---|---|
| `gdelt-bronze-writer` | `roles/storage.objectCreator` + `roles/storage.objectViewer` | `gdelt-ingestion` (ingestion and prepare Jobs) |
| `gdelt-bronze-reader` | `roles/storage.objectViewer` | `gdelt-driver`, `gdelt-worker` |

- Each GSA grants `roles/iam.workloadIdentityUser` to
  `serviceAccount:<project>.svc.id.goog[gdelt-a9/<ksa>]`.
- The writer has no delete permission, so it cannot overwrite an object. The client
  also writes with `if_generation_match=0`.
- **Accepted over-grant:** `gdelt-driver` is shared by the serving, probe and verify Jobs,
  so they get Bronze **read** access too. Bronze is public GDELT data; splitting the KSA is
  possible later.
- No keys are created, mounted or rendered (tested).
- **Open item O1:** every pod sets `automountServiceAccountToken: false`. Whether the
  GKE metadata server still issues tokens to such pods is **not verified**. Pilot step
  P5 tests it with a throwaway pod before any Job depends on it. If it fails, the fix is
  to set `automountServiceAccountToken: true` on the three bound KSAs only, which is a
  reviewed change.

### 3.4 Workload Identity enablement: cluster and node-pool changes, disruption
1. `gcloud container clusters update gdelt-trial --zone us-central1-a --workload-pool=<project-id>.svc.id.goog`
2. `gcloud container node-pools update default-pool --cluster gdelt-trial --zone us-central1-a --workload-metadata=GKE_METADATA`

- **Disruption.** The documentation warns that the node-pool change immediately moves
  workloads to the GKE metadata server, so they lose the node service account. Attempt 8
  uses no Google credentials: the Compute metadata server is blocked by NetworkPolicy,
  `AWS_EC2_METADATA_DISABLED=true` is set, and the attempt-8 image has no GCP client.
- **Recreation is unconfirmed.** Whether this change **recreates nodes**, and whether it
  respects maintenance windows, could not be confirmed. **Plan for recreation:** run it
  only while attempt 8 is scaled to zero (step P3).
- **Recreation cost** with the current settings (`maxUnavailable: 1`, no surge): one node
  at a time, **no extra VM**, so the 8-vCPU limit holds. Confirm `maxSurge` is 0 just
  before running; if not, set `--max-surge-upgrade=0 --max-unavailable-upgrade=1` first.
- **Side effects:** the GKE metadata server DaemonSet takes some allocatable
  capacity on each node. Measure it after P4 and re-run `preflight` before `apply`.

### 3.5 Bucket and retention (unlocked)
- **Bucket:** `us-central1`, Standard class, uniform bucket-level access, public access
  prevention enforced, no versioning.
- **Retention:** policy of **30 days, not locked**.
  - An unlocked policy can be removed or shortened.
  - **Locking is irreversible.** It then blocks bucket deletion until every object has
    met the period. Do not lock in the coursework timeline.
  - Objects under retention cannot be deleted or replaced. Teardown therefore needs
    the policy removed first. Soft delete (default 7 days) adds a short storage tail.
- Sources: [Bucket Lock](https://docs.cloud.google.com/storage/docs/bucket-lock),
  [using Bucket Lock](https://docs.cloud.google.com/storage/docs/using-bucket-lock).

### 3.6 Disk quota (verified blocker, resolved by sizing)
Attempt 9 with attempt 8's volume sizes would need 80 GB, giving 260 / 250 GB, which
**exceeds the SSD quota**.
- With Bronze on GCS, SeaweedFS holds only Iceberg data (MB-scale so far), so attempt 9
  uses `seaweedfs: 10Gi`: 6 × 10 GB = 60 GB, for **240 / 250 GB**.
- No attempt-8 disk is deleted.
- Node recreation replaces boot disks one at a time (no surge), so peak usage does not
  rise.

## 4. Data preservation and cutover from attempt 8

Attempt 8 is **preserved, not retired**: its namespace, PVCs, PVs, disks and publications
stay. Two deployments cannot run at once within 8 vCPUs, so attempt 8 is **scaled to
zero** with the documented shutdown and can be resumed for audit or rollback.

| Step | Action | Approval |
|---|---|---|
| P0 | Approve ADR-005, this plan, the bucket, IAM, DNS zone and image push | Owner |
| P1 | **Freeze and record attempt 8:** `status` (no unresolved epoch Job); `collect`; inventory of PVC → PV → disk IDs; active publication `f0cf9769…`; ClickHouse project-table checksums; control and Bronze registration export (file version, SHA-256, size, URI), read-only | Read-only |
| P2 | **Optional:** PD snapshots of attempt 8's 6 data disks (estimated a few GB of used data, well under US$1/month) | Owner (cloud change) |
| P3 | **Scale attempt 8 to zero** (`deployment_foundation.md` shutdown steps 1–3; **do not** resize the node pool). Verify no `gdelt-cloud` pods remain and the PVCs stay Bound | Owner |
| P4 | Enable Workload Identity (§3.4, both commands); wait for both nodes Ready with labels intact | Owner (cluster change) |
| P5 | **Pilot (O1):** in a temporary namespace, one pod with `automountServiceAccountToken: false` bound to the reader GSA, using the rendered egress policy. Check it gets a token and can `list` the bucket, and that writes are refused. Then delete it | Owner |
| P6 | Create the bucket and retention (§3.5), the GSAs and bucket bindings (§3.3), and the Cloud DNS private zone (§3.2) | Owner (cloud change) |
| P7 | Push the attempt-9 image (Artifact Registry, digest-pinned) | Owner |
| P8 | New namespace `gdelt-a9`: `apply`, placement procedure, `install-secrets`, `initialize`, `health`, `probe`. SeaweedFS has no Bronze bucket | Owner |
| P9 | **Qualification run.** Acquire the attempt-8 epoch windows again from GDELT into GCS Bronze. **Cross-check** each source's SHA-256 and size against the P1 export: same GDELT bytes, new store. Then B1–B4-style driver, reference, serving and verify on epoch 1 and a successor epoch | Owner |
| P10 | Observe C1 (index-cache bytes per poll, landing prune receipts, no landing growth) and C3 (batch count, runtime against epoch-2's 53 min); ClickHouse `metric_log` stable | — |

**Rollback:** scale `gdelt-a9` to zero, then scale attempt 8 back up (resume steps 2–3) and
run `health`. GCS Bronze objects stay under retention. Nothing in attempt 8 depends on
GCS or Workload Identity.

**Not done:** no migration or copy of attempt-8 Bronze to GCS; no Iceberg path rewrite;
no deletion. Attempt-8 data stays on its retained disks (plus optional snapshots).

## 5. Estimated incremental cost (list prices; estimates, not measured)
- GCS Bronze: under US$1/month.
- Cloud DNS private zone: about US$0.20/month.
- Attempt-9 volumes: 60 GB pd-balanced, about US$6/month, on top of attempt 8's
  retained 80 GB.
- Optional snapshots: under US$1/month.
- Workload Identity: no charge.
- Compute is unchanged (same 2 nodes).

## 6. Remaining open items
- **O1** Workload Identity with `automountServiceAccountToken: false` (pilot P5).
- **O2** Whether 34.126.0.0/18 is needed in `PRIVATE_GOOGLE_APIS` (§3.2).
- **O3** Whether the node-pool metadata change recreates nodes (planned as if it does).
- **O4** No end-to-end local test of `gs://` through the deployment kits. GCS object
  semantics are tested against the emulator (`tests/test_objects_gcs.py`); the
  deployment rendering is unit-tested (`tests/test_bronze_store_deployment.py`).
- **O5 (closed locally):** at `03de84f`, overlay `sha256:af5a7533…` on A1 base
  `b7674f7d…` (artifact `ed2d3faa…`) passes the storage, Spark and initializer kits
  (`.local-data/deployment/stage-a-{storage-20261209T202833Z,spark-20261209T203105Z,initializer-20261209T203105Z}`).
  It is not pushed. Later commits are documentation-only; rebuild if any code changes.
