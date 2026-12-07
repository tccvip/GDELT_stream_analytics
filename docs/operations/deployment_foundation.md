# Stage A — Kubernetes deployment foundation (A2–A6)

Status: **implemented and locally tested; NOT cluster-qualified**. This toolkit
prepares the first controlled deployment in the
[minimum cloud roadmap](../planning/minimum_cloud_implementation.md), using the
[deployment design](../architecture/deployment_design.md). It does not implement
Stage C epoch planning, continuous supervision, automatic failover or Phase 6.
[A1 qualification](../verification/a1_image_qualification.md) remains the runtime
reference; the new source requires a derivative image, not reuse of its old artifact.
See [Stage A evidence](../verification/stage_a_foundation.md) for checks actually run.

## Target and prerequisites

Use a dedicated IPv4 Kubernetes namespace on a selected **exact Kubernetes patch
version >=1.34**, an enforcing NetworkPolicy CNI, CoreDNS with the standard
`kube-system` / `k8s-app=kube-dns` labels, private pod/service routing and a CSI
StorageClass with **Retain** reclaim policy. NodeLocal DNS, proxy-only Internet
egress and nonstandard DNS labels need an owner-reviewed policy adjustment before
use; the supplied default-deny policy must not be disabled to make probes pass.
The CLI uses an explicit context and validates its actual server version; review
that context's API server/certificate/account before any mutation. No cloud
provider, account, region-specific service or paid resource is created by the tool.

A practical initial estimate is one service node with **8 vCPU / 32 GiB** and
two compute nodes each **4 vCPU / 16 GiB**, plus the cluster control plane.
These are capacity estimates, not measured throughput requirements or sufficient
Phase 6 sizing. Allocate headroom for kube-system, CSI, CNI, image extraction and
spills. Rendered application requests total **11 CPU / 27 GiB** while a driver
runs (two workers 4 CPU/12 GiB; services/master/driver 7 CPU/15 GiB).
Initialization/health/ingestion/prepare/serving/probe Jobs run sequentially; a
health Job during an active driver needs additional capacity. Stateful limits
and spills can exceed requests. Preflight subtracts existing pod requests and
uses conservative placement; CSI zone affinity and actual scheduling remain live
checks. Label two distinct compute nodes `gdelt.io/pool=compute` and service
nodes `gdelt.io/pool=services` (or supply existing provider labels).

Six separate RWO PVCs default to PostgreSQL 20 GiB, SeaweedFS 100 GiB, Kafka
50 GiB, ClickHouse 40 GiB, Grafana 5 GiB, epoch 20 GiB: **235 GiB total**.
All are separate resources, without workload owner references. The epoch PVC
holds POSIX locks, frozen contract, checkpoint, acquisition reports and evidence;
it is mounted by one controlled operation at a time. Confirm CSI fsGroup,
exclusive volume attachment, `flock`, rename and fsync behavior. RWO alone does
not prevent concurrent writers on the same node. Do not replace these paths with
object-store mounts. This profile is single-instance stateful infrastructure,
not HA or infrastructure-loss qualification. Bronze remains application append-only.

Services: PostgreSQL 5432 TLS; S3 8334 HTTPS; Kafka 9093 client mTLS / 9094 private
controller; ClickHouse 8443 HTTPS; Grafana 3000 HTTPS; Spark master 7077, worker
7078, driver 7090, block manager 7091, executor 7092. Spark web UIs 8080/8081 are
private administrative interfaces. There are no NodePorts, public load balancers
or public databases. Spark RPC uses shared-secret authentication and AES encryption
without SASL fallback. A shared worker credential for canonical object writes is
required by the existing Spark FileIO contract; workers receive no SQL/admin
credentials. Initialization alone receives admin credentials. Pod service accounts
have no mounted API tokens; the operator Role is namespace-scoped and has no
delete permission. An owner binds that Role to an existing trusted operator
identity; namespace creation and read-only nodes/StorageClass/all-namespace pod
inspection need owner-granted permissions outside that Role.

## Prepare immutable images and configuration — control machine

Commands below are **instructions, not evidence of execution**. Run from the
repository root with its pinned Python environment. Registry push and all
cluster operations require the owner's authorization. Keep generated artifacts
under ignored `.local-data/` or a private external evidence directory.

The qualified A1 images and their recorded identities are retained. Do not rebuild
or repeat their qualification. Registry/provider selection and publication are
separate, pending deployment steps; they are not prerequisites for local source
preparation or toolkit tests. Freeze the Stage A source without a registry:

```bash
.venv/bin/python -m deployment.stage_image snapshot \
  --output .local-data/deployment/stage-a-source-UNIQUE
```

This writes a source inventory and the existing qualified local parent identities.
It does not invoke Docker, create an image or produce a buildable Dockerfile.
It explicitly reports `SOURCE_FROZEN_IMAGE_BUILD_PENDING`. Like every export, it
refuses a dirty, untracked or ignored allowlisted source tree: commit first
([source integrity](deployment_packaging.md#source-integrity-exported-bytes-must-be-exactly-head-a1-2026-12-07)).

**Later, after registry selection/authorization:** publish the existing A1 image,
resolve its registry digest, and prepare one source-only derivative with the
following configurable reference. An unpushed local image ID is not a cluster
registry reference. This recipe packages changed Stage A application code while
retaining A1 runtimes/dependencies/JARs; it is not a rebuild of A1:

```bash
.venv/bin/python -m deployment.stage_image prepare \
  --parent REGISTRY/gdelt-a1@sha256:VERIFIED_PARENT_DIGEST \
  --output .local-data/deployment/stage-a-context
# Owner/build machine: creates a NEW image and runs network-disabled runtime checks.
docker build --platform linux/amd64 \
  -t REGISTRY/gdelt:stage-a .local-data/deployment/stage-a-context
docker push REGISTRY/gdelt:stage-a
```

The builder verifies the parent's recorded A1 build-manifest hash, preserves its
runtime/bridge hashes, refuses pin/JVM bridge changes and records the new source
inventory/artifact. The same derivative digest is used by master, workers and
Jobs. Its local Spark probe does **not** establish multi-node execution. Capture
build logs, image index/platform/config digests and runtime verification output.
Rebuild the small overlay after source changes; never point an old checkpoint at
a new artifact. A1's large dependency/base build is not repeated.

```bash
.venv/bin/python -m deployment example > /PRIVATE/cloud.json
.venv/bin/python -m deployment secret-contract
.venv/bin/python -m deployment --config /PRIVATE/cloud.json validate-config
.venv/bin/python -m deployment --config /PRIVATE/cloud.json render \
  --output .local-data/deployment/cloud-resources
.venv/bin/python -m deployment --config /PRIVATE/cloud.json preflight
```

Fill **all REQUIRED** fields in the template, including explicit context, exact
server version (including any vendor/build suffix), storage class, public region identifier, fresh Kafka cluster ID,
application artifact returned by `stage_image prepare`, and every immutable image
reference. Preserve service versions from the template contract: Kafka 3.9.1,
PostgreSQL 16.10-bookworm, SeaweedFS 4.53, ClickHouse 25.8.4.13, Grafana 12.2.0.
Resolve official registry digests for those exact tags; none are guessed or
silently pulled as latest. Use Linux/amd64 nodes. Registry auth uses existing
`image_pull_secrets` names, installed by the owner without writing credentials
into this repository. Review generated JSON with standard Kubernetes tooling.
The deployment file contains public configuration only; do not add credentials.
Preflight compares the complete server version, including build metadata; it does
not discard a vendor suffix to make a version match. The schema validator uses
the corresponding upstream Kubernetes patch version separately.
The namespace freezes its configuration hash. Changed configuration or adoption
of foreign resources is refused; resource/credential rotation needs explicit
review, not an automatic apply workaround.

## Provider-issued secrets and TLS

Use existing provider/organization mechanisms to supply certificates; no CA
service, mesh or custom secret platform is required. Prepare a private directory
outside Git with subdirectories and files listed by `secret-contract`, e.g.
`/PRIVATE/secrets/gdelt-canonical/password`. Private inputs must be owner-readable
only (`0600`, directory `0700`); never paste their contents into commands or logs.
Passwords are passed through files/Secret references and process environment,
never command arguments. Grafana's secret substitution should use credentials
without `$`, which Grafana interprets during environment expansion.

`gdelt-trust/ca-bundle.crt` must include public roots (for acquisition/plugin
retrieval) and all internal issuers. `gdelt-trust/cacerts` is a **public-CA-only
JKS truststore**, not a keystore containing private keys. Import each required CA
with the pinned JDK's `keytool`, using a temporary build directory and an
owner-controlled public truststore password; Java loads the mounted CA store
without a password. Verify its aliases/CA fingerprints independently. Python and
JDBC verify hostnames; the JVM trusts the mounted CA store.

Each TLS Secret supplies `ca.crt`, `tls.crt` (certificate/chain) and `tls.key`.
Server SANs must cover full service DNS names derived from configuration:
`postgres`, `seaweedfs`, `clickhouse`, `grafana` under
`NAMESPACE.svc.CLUSTER_DNS`; Kafka must cover both
`kafka.NAMESPACE.svc.CLUSTER_DNS` and
`kafka-0.kafka-headless.NAMESPACE.svc.CLUSTER_DNS`.
Kafka certificates need **CN-only subjects**:

| Secret suffix | CN / Kafka principal | Access |
|---|---|---|
| kafka-server-tls | gdelt-kafka | Broker/controller superuser, server and client EKUs |
| kafka-initializer-tls | gdelt-initializer | Bootstrap admin; initialization Job only |
| kafka-producer-tls | gdelt-producer | Write/describe selected topics; idempotent producer |
| kafka-consumer-tls | gdelt-consumer | Read/describe selected topics; Spark source groups |

The Kafka issuer must trust all four certificates; client CA files must trust
the broker. Use unencrypted **PKCS8 PEM** private keys for Kafka's Java clients.
The CLI checks certificate/key match, validity >24 hours, CA chain, server SANs,
Kafka subjects and PKCS8 format using OpenSSL. It cannot prove Java truststore
contents or a broker handshake; these are mandatory native gates.

`gdelt-spark/auth-secret` is 32–256 random alphanumeric/underscore/hyphen
characters. Five separate object identities preserve the existing
[storage role policy](../../storage/prepare.py). The CLI derives the SeaweedFS
server identity Secret in memory; it never prints or writes Secret manifests.
Secrets are immutable: identical installation is a no-op, differing existing
bytes/ownership are rejected. Rotation is a manual reviewed operation.
Do not collect `/run/credentials`, `/run/kafka`, `/run/gdelt`, environments or
raw Kubernetes Secrets in execution evidence.

### Generating Stage A material (`deployment.material`)

The manual preparation above is automated and checked by `deployment.material`. It
only writes local files; it never contacts a cluster.

```bash
# 1. Derive the exact inventory from the rendered resources (no values involved).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json inventory
# 2. Generate into a NEW owner-only directory outside Git (refuses a non-empty target).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json generate \
  --output /PRIVATE/stage-a-material
# 3. Re-validate at any time (exact layout, permissions, install-time TLS checks, Stage A checks, truststore).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json validate --directory /PRIVATE/stage-a-material
# 4. Later, against the cluster (plan first, then --execute):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets --directory /PRIVATE/stage-a-material/secrets
```

Use the **same** `cloud.json` as the deployment: certificate names derive from its
`namespace` and `cluster_dns`. Without `--config` the template names (`gdelt-cloud`,
`cluster.local`) are used, and `install-secrets` will reject them if the real
configuration differs.

Inventory, derived from the rendered workloads (volume `secretName`, `secretKeyRef`,
`envFrom`): **26 Kubernetes Secrets**. 25 are generated; `gdelt-s3-server` is derived
by `install-secrets` from the five object identities.

| Kubernetes Secret | Keys | Consumers | Material |
|---|---|---|---|
| gdelt-trust | ca-bundle.crt, cacerts | all application pods, Grafana env | 144 pinned public roots (A1 `ca-certificates` 20260223, SHA-256 `f7025ab9…`) + internal CA; JKS with only the internal CA |
| gdelt-{postgres,s3,clickhouse,grafana}-tls | ca.crt, tls.crt, tls.key | the matching service | EC P-256 leaf, `CN` = service name, SANs service + headless, serverAuth |
| gdelt-kafka-server-tls | same | Kafka | `CN=gdelt-kafka` only; SANs `kafka-0.kafka-headless…`, `kafka…`; serverAuth+clientAuth |
| gdelt-kafka-{producer,consumer,initializer}-tls | same | prepare/ingestion; driver/workers/serving/probe/health; initializer | CN-only `gdelt-producer` / `gdelt-consumer` / `gdelt-initializer`; clientAuth; no SAN |
| gdelt-postgres-admin, control-owner, ingestion, canonical, catalog, clickhouse-{admin,publisher,reader}, grafana | password | per role (see `role_secrets`) | 32-character random, unique |
| gdelt-grafana-verifier | username, password | verify Job | `gdelt-verifier` + random password; create this Grafana Viewer account |
| gdelt-spark | auth-secret | master, workers, Spark-driving Jobs | 48-character random |
| gdelt-object-{admin,bronze,owner,worker,reader} | access-key, secret-key | admin: initializer; bronze: ingestion/prepare; owner: driver, workers, reference, serving, probe, health; **worker, reader: no workload mounts them**, used only in SeaweedFS identities (`storage.prepare.SCOPES`) | random 20/40 characters |
| gdelt-s3-server | s3.json | SeaweedFS | derived at install time |

Observed least-privilege follow-ups (not changed here): the `canonical` role gives the
driver and probe Jobs ClickHouse publisher credentials that only the serving Job uses,
and two object identities exist only for the storage role policy.

Three kinds of material must not be confused:
- **test-only kit material**: profile `test`, 3-day validity, internal CA only, inside
  each kit directory;
- **Stage A deployment material**: profile `stage-a`, 365-day CA, 90-day leaves,
  public roots, generated by the owner under `/PRIVATE`;
- **installed Kubernetes Secrets**: created later and immutably by `install-secrets`.

The output directory holds `secrets/` (the install layout), `authority/` (CA key,
truststore password; never installed) and a value-free `manifest.json`. Everything is
mode `0700`/`0600`. Never commit or paste these files.

## Apply, initialize and check — owner-controlled target

The following commands contact the selected cluster. `apply`, `install-secrets`
and Job commands **plan/validate only unless `--execute` is supplied**. No command
provisions a cluster or managed cloud service.

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json preflight --cluster
.venv/bin/python -m deployment --config /PRIVATE/cloud.json apply
.venv/bin/python -m deployment --config /PRIVATE/cloud.json apply --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets \
  --directory /PRIVATE/secrets
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets \
  --directory /PRIVATE/secrets --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json initialize --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json status
```

Workloads can remain Pending until Secrets are installed. Wait for the
`gdelt-initialize` Job to report Complete and its log to report READY, then:

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json health --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json logs ACTUAL_HEALTH_POD
```

Readiness TCP probes are intentionally separate from semantic health. The health
Job checks verified SQL/catalog logins, bucket access, actual Kafka cluster/topic
IDs, ClickHouse identities and Grafana database health. It does not prove Gold
correctness, JDBC/FileIO writes, consumer offsets or dashboard query results.
Use the live qualification table below to establish those behaviors.

Initialization holds an SQL advisory lock and refuses existing databases/roles,
buckets, noninternal topics or nonstandard ClickHouse databases before bootstrap.
It reuses control/grant SQL and M07 schema initialization, creates the frozen
three dataset topics and least-privilege ACLs, then records READY in PostgreSQL.
A READY rerun performs health checks without resetting passwords, schema, source
state or serving releases. A partial INITIALIZING marker blocks automatic rerun:
inspect and reconcile the individually committed boundaries with the owner;
do not delete the marker to force adoption. Unknown state remains blocked.

All Jobs have fixed names, backoffLimit 0, restartPolicy Never and no TTL.
A second `create` refuses an existing Job, including a failed or completed one.
Contract staging also refuses unresolved prepare/serving/probe Jobs and foreign or
mutable existing contract ConfigMaps, even when their contract bytes match.
Completed Job removal for another operation is **manual**, only after preserving
logs/UIDs and proving its pods/tasks have stopped. No toolkit command deletes a
Job, checkpoint, PVC, topic or publication. Stateful updates are OnDelete;
`apply` does not automatically roll the databases/workers.

## Controlled acquisition, frozen epoch and serving

This is a Stage A launcher for existing module CLIs, not an epoch planner.
Stage B must provide a source selection and `m06-checkpoint-v1` contract using
the **new** packaged artifact, exact Kafka topic IDs/managed epoch, frozen source
versions/publications, coverage, clocks and endpoints. No old local contract or
checkpoint is imported. Refer to [M06](../modules/) and existing
[local E2E record](../verification/local_e2e_verification.md) for analytical and
completion gates; cloud evidence must be newly generated.

```bash
# Manual bounded acquisition; durable paths are fixed under /work/acquisition.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json ingestion --execute -- \
  historical --start START_UTC --end END_UTC
# After completion: register local landing bytes using existing Bronze checks.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json prepare --execute -- promote
# Archive and manually retire each completed fixed-name Job before its next use.
# B1: select the real slot, freeze, publish to the PROVISIONED topics, emit the contract.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json prepare --execute -- \
  real-slot --slot 20261106001500
# Recover the exact contract bytes from the prepare Job log (digest-checked, no overwrite):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json contract-from-logs \
  ACTUAL_PREPARE_POD --output /PRIVATE/contract.json
.venv/bin/python -m deployment --config /PRIVATE/cloud.json stage-contract \
  --contract /PRIVATE/contract.json --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json probe --execute
# Wait for probe completion; preserve /work/worker-probe.json and actual pod/node mapping.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json driver --execute
# B3: independent reference rebuild, only after gdelt-driver SUCCEEDED (retire the driver Job first):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json reference --execute
# Only after M06 Job completion and independent completion/Gold inspection:
.venv/bin/python -m deployment --config /PRIVATE/cloud.json serving --execute -- publish
```

### B1 real-slot preparation and offset semantics

`prepare -- real-slot` runs `serving.real.prepare_deployment` in the prepare Job
(ingestion role: SQL ingestion, object BRONZE, Kafka **producer** certificate). It
selects exactly one verified HTTP archive per dataset and feed for the slot, freezes
them with the image's artifact, and publishes through the existing durable M04
publisher to the topics the initializer provisioned. It **never creates topics**:
it checks the configured cluster ID, the `topic_prefix.{events,mentions,gkg}` names
and exactly `topic_partitions` partitions, and fails otherwise. Bootstrap is
`kafka.<namespace>.svc.<cluster_dns>:9093`. The existing producer ACLs (WRITE and
DESCRIBE per topic, cluster IDEMPOTENT_WRITE) cover publishing, metadata, topic IDs
and offset queries; no ACL or NetworkPolicy change was needed.

Offsets: after freezing and binding the destination, and immediately before the first
send, the **latest** offset (high watermark: the offset the next record receives) of
**every** partition of the three topics is captured, empty partitions included. These
are the contract's `initial_offsets`, Spark's inclusive starting offsets; they are never
reset to zero. After the last acknowledgement the end offsets are captured again. Without
transactions or compaction, offsets are contiguous, and every acknowledged record of the
epoch's publications must lie in `[start, end)`. Preparation then requires the number of
records in the range to equal the number acknowledged. A mismatch means another producer
interleaved or a send was duplicated; the epoch fails closed. M06 would otherwise stop on
an envelope from an unfrozen source (`Malformed transport input; checkpoint held`) or
consume another attempt's records. Toolkit Jobs that publish are serialized; the count
check also detects producers outside the toolkit.

Epoch lifecycle, under `/work/prepared/<key>/state.json` and serialized by a
non-blocking lock: `PREPARING → PUBLISHING → COMPLETE`, or `FAILED`. Any earlier
non-COMPLETE epoch blocks preparation until the operator inspects it and reruns with
`--supersede <key>`, which records it as `ABANDONED`. A retry is always a **new** epoch
with fresh offsets, so a partial publication's records stay outside the new range; a
partial epoch is never resumed with new offsets. Abandoned publications remain recorded
in SQL control state.

Durable outputs in `/work/prepared/<key>/` on the retained epoch PVC: `contract.json`,
`input.json` (source manifests, frozen batch, publications, start/end offsets and the
exclusivity result), `artifacts/<artifact>/` (exact source bytes), `checksums.json` and
`state.json`. The contract passes `deployment.contract.validate` before the epoch is
COMPLETE. The Job prints one JSON line with the epoch, directory, contract SHA-256 and
the exact contract text, never credentials. `contract-from-logs` verifies that digest
before writing. On the volume, `stage-contract` refuses any contract whose bytes differ
from a COMPLETE prepared epoch's `contract.json`.

Evidence: `tests/test_real_prepare.py` (offset capture, partition completeness, no topic
creation, exclusivity against foreign and duplicate records, lifecycle, supersede,
concurrency, full preparation against the deployment validator, log extraction). The
opt-in `RUN_B1_KAFKA=1` class passed against a disposable local Kafka 3.9.1 broker
(see [Stage A evidence](../verification/stage_a_foundation.md)). Live in-cluster
execution is **PENDING STAGE A/B**.

`prepare` otherwise permits only existing registration/coverage/freeze/publication commands;
Kafka and landing paths are fixed to the deployment. It does not grant source
resolution, canonical mutation or ownership release. The driver validates packaged
artifact, bootstrap, selected topic prefix and native source/checkpoint binding,
then runs existing M06 `availableNow`. **Job success is not an epoch-completion
certificate**: separately verify all expected source completions, repair states,
accepted Gold head/generation and independent reference results. In particular,
late availability or missing sources must not be hidden by a drained Kafka source.
The M06 30-minute claim remains unchanged: first use a bounded fixture and measure
claim duration. An expired claim or incomplete plan is a failed/blocked execution,
not permission to renew, steal ownership or mark the epoch complete.

### B2 executor placement evidence

After a successful M06 run the driver Job records which worker hosts ran executors
for that run's Spark application. It reads the in-cluster Spark Standalone master
(`spark-master:8080/json/`) and each worker's status page (8081; Spark-private ports
already allowed between Spark components), keeping executors of `gdelt-m04`
applications that started within the run window. The result is written to
`/work/evidence/executors-<run_id>.json` and printed. A read failure is recorded as
`UNAVAILABLE` without failing the completed run, but the verify Job then refuses: the
roadmap B2 acceptance needs executors observed on **two distinct worker hosts**.
`collect` now records each pod's IP, so worker hosts map to pods and nodes. This
proves executor allocation per worker host, not per-task placement; the probe Job
separately proves Python tasks ran on both workers.

### B3 reference Job

`reference` runs the canonical `processing.batch.reference.run` on the staged epoch.
It re-ingests the frozen Bronze batch into isolated `p3_ref_<epoch>` (Silver) and
`p3_refgold_<epoch>` (Gold) namespaces with the **same** Silver/Gold implementation,
recomputes Gold for the M06-recorded scope endpoints, and compares exact canonical
multisets and Gold within the approved tolerances. It is an independent *execution
path* over the same frozen inputs, **not** an independently implemented analytics
engine. Retain separate hand checks for that.

Ordering and prerequisites:
- `job()` creates it only if `gdelt-driver` has `completionTime`, a succeeded pod and
  no failure, and no other epoch-volume Job (driver, ingestion, prepare, serving,
  probe, reference, stage-contract) is unresolved. The RWO epoch PVC is therefore
  used by one Job at a time; completed Jobs are retired manually after their logs
  are preserved.
- In the pod, `completed_execution()` requires the staged contract to be the exact
  bytes of a COMPLETE B1 epoch, and the latest M06 run record for that epoch to show
  exit 0 with Spark stopped. The canonical owner must not be RUNNING.
  `reference.run` itself requires every batch version complete and repairs COMPLETE.
- Existing `/work/reference/reference-result.json` is never overwritten.

Access: component `gdelt-reference` reaches only PostgreSQL, SeaweedFS (HTTPS 8334)
and the Spark-private ports. It mounts Spark, SQL canonical and catalog, and object
OWNER credentials: no Kafka, ClickHouse or Grafana credentials. Executors reach it
through the `spark-driver` Service, which now selects the dedicated
`gdelt.io/spark-driver=true` label carried by every Spark-driving Job (driver,
serving, probe, reference) instead of `component=driver`. Each Job therefore keeps
its own NetworkPolicy scope. The Job prints one JSON line with the result, epoch and
evidence path. Tests: `tests/test_deployment_reference.py`. Live execution is
**PENDING STAGE A/B**.

The serving Job pins the contract's Gold namespace and calls the existing M07
publish/resume/refresh interface. M07 retains export verification, SQL authorization,
activation and reader visibility checks. No direct activation insert or fabricated
Gold is introduced. Inspect its durable evidence in `/work/serving` and query the
active release using `m08_reader`; Grafana uses the existing read-only dashboard
and provisioned datasource UID `gdelt-clickhouse`. The exact 4.10.0 ClickHouse
plugin is downloaded on Grafana start; public HTTPS access and its availability
must be qualified. Offline plugin baking is deferred until required.

### B3/B4 verification Job, credential isolation and A6 evidence

```bash
# After gdelt-driver, gdelt-reference and gdelt-serving all SUCCEEDED (and are retired):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json verify --execute
# Before retiring any Job: capture Job/pod status, timing, exit codes and Job logs.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json collect \
  --output .local-data/deployment/cloud-evidence-UNIQUE
```

`verify` runs the canonical `serving.real.run(verify_only=True)` with explicit split
paths: contract `/work/contract.json`, input `/work/prepared/<epoch>/input.json`,
runtime `/work/execution`, publication `/work/serving`, output `/work/verification`.
Split Jobs have no `commands.json`. The pod passes execution identities read from the
actual evidence instead: driver identity records, the latest M06 run record and the
reference summary. Verification without either refuses; nothing is synthesized. It
requires a PASS `reference-result.json` and M07 serving evidence, never overwrites
`verification-result.json`, and writes `evidence-manifest.json`, the SHA-256 of
`prepared/`, `evidence/`, `execution/`, `reference/`, `serving/`, `verification/` and
`worker-probe.json`. Acquisition archives, scratch, locks and pending files are
excluded. The volume holds no credentials; they are mounted under `/run`. The Job
prints the result, publication ID and manifest digest. The probe Job now also prints
its result JSON.

Grafana: the verifier reaches `https://grafana.<namespace>.svc.<cluster_dns>:3000`
with the CA bundle. Credentials come only from the new **`gdelt-grafana-verifier`**
Secret (`username`, `password`), mounted only by the `verifier` role. That role also
holds SQL canonical (control reads) and the ClickHouse reader, and nothing else.
`install-secrets` refuses `admin` as the verifier. Create a dedicated Grafana account
with the Viewer role and these credentials after Grafana starts. No other Job mounts
Grafana credentials. NetworkPolicy lets `gdelt-verify` reach PostgreSQL, ClickHouse
and Grafana, but not Kafka or SeaweedFS. Grafana accepts only `gdelt-health` and
`gdelt-verify` on port 3000.

B4 completed-retry check: after the first verification, `collect`, then retire
`gdelt-serving` and `gdelt-verify`. Repeat the identical serving step (`serving --execute
-- publish`, or `resume`), then run `verify --execute -- retry`. The retry verification
writes `/work/verification-retry/`, compares `publication_id`, `source_generation`,
serving counts, canonical counts and scope with the first result
(`retry-comparison.json`), and fails if anything changed. The partial-staging and
lost-activation boundaries remain covered by the isolated M07 fixtures
(`serving/tests/test_publication.py` and the M06/M07 local requalification), as the
roadmap's Stage B exit specifies.

Evidence durability: Job pods and logs disappear when a Job is retired. The epoch PVC
is a separate resource with a **Retain** StorageClass, so `/work` evidence survives Job
and PVC deletion. `collect` records each pod's Job, component, node, start time and,
per container, image ID, state, start/finish times, exit code and termination reason;
it also records every Job's start, completion, success/failure counts and conditions.
It saves each Job pod's logs (which carry the prepare/probe/reference/verify result
lines and digests) under `logs/`, with SHA-256 values in `logs.json`. Environments and
Secret data are never collected. Copying PVC files off the volume remains an
owner-controlled mount/snapshot step.

### Plaintext S3 port 8333 (open hardening item)

The rendered SeaweedFS arguments open plaintext S3 on 8333 inside the pod (observed
LISTENING in the A1 storage run). No Service exposes it: `seaweedfs` and
`seaweedfs-headless` expose only 8334. No NetworkPolicy permits 8333, and the
namespace default-denies ingress and egress (rendering tests assert this). That is
enforcement only if the CNI enforces NetworkPolicy; a missing Service port does not
protect the pod IP. The semantic `health` Job (non-admin) therefore resolves the
SeaweedFS pod IPs through the headless Service and **fails** unless every connection
to 8333 fails (`seaweedfs_plaintext_8333: BLOCKED`). Application endpoints use HTTPS
8334 (`M04_S3_ENDPOINT`). Removing the plaintext listener itself is a separate
hardening decision, not made here.

## Failure handling, evidence and ordinary recovery

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json status
.venv/bin/python -m deployment --config /PRIVATE/cloud.json logs ACTUAL_POD --tail 200
.venv/bin/python -m deployment --config /PRIVATE/cloud.json recovery-assessment
.venv/bin/python -m deployment --config /PRIVATE/cloud.json collect \
  --output .local-data/deployment/cloud-evidence-UNIQUE
```

`collect` captures configuration hash, actual image IDs, pod UIDs/node placement
and restart counts into a new directory. It deliberately excludes Secret data,
pod environments and arbitrary annotations. Preserve separately reviewed logs,
SQL ownership/operations/completion snapshots, native offsets/topic IDs, artifact
manifests, accepted head/export/activation evidence and PVC run/checkpoint files.
The driver records contract/config/artifact/pod/node identity before native work;
M06 and M07 retain their existing detailed per-run evidence. Export evidence using
an owner-controlled PVC mount/CSI snapshot procedure only while no writer is active.
Avoid public uploading of unreviewed logs; errors at the wrapper boundary report
type only because database exceptions can contain credentials.

For a failed driver or uncertain node: **stop submissions and preserve state**.
Inspect pod UID/node, Master application/executor registrations, all involved node
reachability and process/container termination. A Job status, missing pod, expired
claim or PID on the control machine is insufficient proof. If a node is unreachable,
fence that node/its access before considering any manual release; otherwise leave
ownership unresolved. Archive evidence, then use existing reviewed ownership recovery
interfaces only after positive stopped-task proof. Never use the fixture-only
`recover-fixture` helper as a cloud proof. The toolkit offers no automatic owner
release or restart. Resume must keep the same image, contract, topics and epoch PVC;
if topic IDs/offset retention differ, stop and plan explicit Bronze replay.
Worker replacement may allow Spark to retry tasks, but canonical commit reconciliation
and absence of duplicate effects still require deployment evidence.

For ordinary stateful pod replacement retain PVCs and Secret/config identities;
do not reformat Kafka, replace the PostgreSQL catalog or clear checkpoints. The
Kafka startup checks its existing cluster ID and refuses a nonempty unformatted
data directory. For infrastructure loss, freeze all writers and restore PostgreSQL
control+catalog, object data, epoch files and serving state from a **coordinated
quiescent snapshot set**; independent volume snapshots are not a consistent backup.
Single-broker retained transport can instead be reconstructed from frozen Bronze
only through a reviewed new binding/replay. Proposed first-deployment recovery
objective is lossless restore to the last validated quiescent snapshot; RTO and
ongoing RPO are unmeasured and require actual restore qualification.

No shutdown/delete/reset command is provided. Owner shutdown stops the driver and
waits for task termination first, records the final states, then stops compute
and stateful pods while retaining their PVCs/Secrets and backups. Never scale up
a second canonical driver to work around failure.

## Mandatory real-environment qualification gates

| Gate | Procedure and required evidence |
|---|---|
| Placement/runtime | `probe --execute`; require two observed worker hostnames mapped to two distinct Kubernetes nodes, exact runtime/JAR/source fingerprints; not replicas alone |
| Auth/transport | Real producer acknowledgement, metadata topic-ID and offset probes and Spark read over mTLS; wrong CA, untrusted certificate and unauthorized principal must fail; plaintext is blocked |
| Spark/private routing | Driver/executor RPC both ways, AES/auth enabled, no public database listeners; verify NetworkPolicy enforcement and required DNS |
| Initialization | Fresh disposable namespace succeeds; READY rerun only reads; foreign state and partial marker fail closed; observe roles/ACLs and admin separation |
| Persistence | Stop all writers, capture canonical facts/control/catalog and hashes, ordinarily replace each relevant pod, verify same state/IDs/checkpoint lock behavior before resume |
| Frozen recovery | Controlled driver failure retains owner/plans/evidence; no auto-replacement; explicit stopped-task proof, compatible resume and independent result comparison |
| Publication | Actual M06 accepted Gold → M07 verified export → persisted authorization → activation → m08_reader generation/results; interrupted export preserves old complete release |
| Grafana | Exact plugin loads, datasource query succeeds, dashboard panels reflect the same active publication/clock, not merely `/api/health` |
| Plaintext S3 isolation | `health --execute` reports `seaweedfs_plaintext_8333: BLOCKED` (every pod-IP connection to 8333 fails under the enforcing CNI); application S3 traffic uses HTTPS 8334 |
| B1 preparation | `prepare -- real-slot` reaches COMPLETE under the producer principal without creating topics; `input.json` exclusivity EXCLUSIVE; contract staged from `contract-from-logs` matches the prepared bytes |
| B3 reference / B3–B4 verification | Reference Job PASS after a succeeded driver; verify Job PASS with Grafana through the dedicated verifier account; evidence manifest digest in the log matches the PVC file; `collect` captured exit codes and timing before Jobs were retired |
| Backup | Quiesce, export coordinated state and restore into another fresh namespace; verify source/checkpoint/head/serving identities and compare logical results |

These gates require target infrastructure and approval. They have **not** run in
this task. Passing them would qualify a bounded first cloud deployment, not
Phase 6, multi-node failure resilience or unattended continuous operation.

## Upstream implementation references

- [Spark 4.1.3 security](https://spark.apache.org/docs/4.1.3/security.html): authenticated encrypted RPC.
- [Kafka 3.9 TLS](https://kafka.apache.org/39/security/encryption-and-authentication-using-ssl/): PEM/mTLS configuration.
- [Kubernetes Job lifecycle](https://kubernetes.io/docs/concepts/workloads/controllers/job/): replacement/failure behavior and duplicate-execution caveats.
- [ClickHouse pinned entrypoint](https://github.com/ClickHouse/ClickHouse/blob/v25.8.4.13-lts/docker/server/entrypoint.sh): password-file setup; no inline init scripts/native plaintext port needed here.
- [Grafana ClickHouse datasource](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/): HTTPS/CA settings. Native validation remains mandatory.

## Owner-run local A4 transport qualification

After the owner confirmed the existing local A1 and Kafka identities, a local
registry is **not** required for this isolated test. BuildKit did not resolve the
unpublished RepoDigest as a local `FROM`: the local recipe instead uses the existing
dated tag as a locator, checks its exact qualified image ID before/after building,
and verifies that the child retains every parent filesystem layer in order. The
recorded immutable parent identity remains authoritative; the tag alone is not a pin. Keep A1 unchanged. The optional
kit builds only a new Stage A source-overlay image using the already cached pinned
parent. It never pushes images or invokes the A1 dependency/base-image recipe.

```bash
# Preparation only: no Docker, broker or Spark execution.
.venv/bin/python -m deployment.qualify_kafka prepare \
  --output .local-data/deployment/stage-a-native-UNIQUE
# Owner reviews and executes the generated script, after permission/resource checks.
bash .local-data/deployment/stage-a-native-UNIQUE/run-native.sh
```

The script requires **3 GiB host MemAvailable** on Linux for the full or native
phase; `--build-only` requires 2 GiB for the single local build probe. These are
conservative local-test prerequisites, not measured production sizing or a
performance guarantee. `--native-only` reuses a successfully built overlay without
rebuilding it; always use a fresh kit after a failed native run to retain evidence. It stops before Docker if memory is insufficient. The
source overlay's local build probe runs first; then one disposable Kafka broker
(1 GiB cap, 512 MiB JVM heap) and one application container (2 GiB cap, 768 MiB
Spark driver) run on a new internal network, with no host ports or existing data.
Names are unique; existing names are rejected. Its exit cleanup removes only its
own client/broker/network, retaining the new image, test configuration, keys and
logs. Test CA private keys remain outside container bind mounts; generated leaf
keys are test-only and expire after three days. Regenerate a fresh kit after expiry
or source changes. Never reuse these certificates for deployment.

The kit reuses the actual renderer's `kafka_files` and initializer's `kafka_acls`,
the real row parser/envelope/publisher, M06 native metadata/offset preflight and
Spark Kafka source/checkpoint wrapper. It checks acknowledged byte preservation,
actual topic IDs, checkpoint reprocessing without duplicate records, wrong CA,
untrusted client, unauthorized principal and producer read denial. It ends with
a positive preflight to distinguish a dead broker from successful rejection.
This is **transport/security qualification only**: local Spark threads, no canonical
Silver/Gold/SQL/S3 writes, no serving or distributed/cloud claim.

Inspect `results/result.json` for PASS and each expected check, along with
`input-images.txt`, `application-image-id.txt`, `build.log`, `broker.log`,
`client.log` and `transport-contract.json`. A nonzero exit, missing result or
`failure.json` is not a pass. The short failure record contains only error type;
retain reviewed logs to establish root cause before changing behavior or retrying.
The build uses verified local RepoDigest references; these are not evidence that
images have been published to a registry usable by Kubernetes.

The successful native reference is the v7 run recorded in the [foundation evidence](../verification/stage_a_foundation.md).
Do not rerun its fixed output directory and overwrite evidence. Its result qualifies
only the recorded local Kafka/reader boundary. Later cloud provisioning, SQL/S3/TLS
bootstrap, Spark RPC on two nodes, persistence and recovery still require their own
qualification. ACL initialization now waits for broker-visible bindings before READY;
asynchronous admin helpers retain their client until request futures complete.
