# Operating M04

**Status: draft runbook; setup and service commands have not been executed or validated. Service acceptance is BLOCKED pending user-operated infrastructure.** See [validation](validation.md). M05/M06 are not implemented. All infrastructure commands below are for the user to execute manually; the coding agent must not run Docker, Compose, Kubernetes, sudo or change daemon permissions.

## Runtime and preparation

[runtime-versions.json](../runtime-versions.json) pins the candidate profile: Python 3.11.14, JDK 17.0.20.1+1, Spark 3.5.7/Scala 2.12.18, Iceberg 1.10.0, PostgreSQL 16.10, JDBC 42.7.8 and SeaweedFS 4.53. These are selected pins, **not a compatibility certificate**. Existing Python 3.14 Phase 1 remains unchanged; do not install Spark into that environment. Use an already available pinned Python/JDK or provision them manually; no system package installation is prescribed to the coding agent.

From the repository root, prepare a project-local environment and ignored secrets:

```bash
python3.11 -m venv .local-data/m04-venv
.local-data/m04-venv/bin/python -m pip install -r storage/requirements.txt
cp storage/env.example .local-data/m04.env
chmod 600 .local-data/m04.env
```

Replace every placeholder in `.local-data/m04.env`, choosing distinct keys/passwords. Then load it in your shell:

```bash
set -a
. .local-data/m04.env
set +a
.local-data/m04-venv/bin/python -m storage.prepare
```

`prepare` writes `.local-data/m04-s3.json` with mode 0600 and refuses to overwrite it. It contacts no services. Its five identities isolate admin, Bronze, owner, staging worker and reader object scopes. Bucket names in that initial profile are fixed; if changing names, update scopes/policy consistently. Never commit generated secret files. SeaweedFS advanced policy enforcement remains subject to C06; basic action scopes alone do not establish Bronze immutability.

The user may start the two-service local candidate profile:

```bash
docker compose -f storage/compose.yaml up -d
docker compose -f storage/compose.yaml images
docker image inspect chrislusf/seaweedfs:4.53 postgres:16.10-bookworm --format '{{json .RepoDigests}}'
```

Record resolved digests, pull source and license notices in the validation evidence before treating an image as reproducible. No floating `latest` tags are used. Only loopback endpoints are exposed. SeaweedFS uses ordinary S3; its Iceberg/Lance catalog listeners are disabled. Volume-size/count and memory settings are initial fixture limits, not capacity findings. Persist the entire SeaweedFS data directory, not just blob chunks.

## PostgreSQL credentials and schema

On a fresh disposable database, the user runs bootstrap as administrator:

```bash
docker compose -f storage/compose.yaml exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < storage/sql/bootstrap.sql
docker compose -f storage/compose.yaml exec postgres psql -U postgres
```

In the interactive session use `\password` for each of `m04_control`, `m04_catalog`, `m04_ingestion`, `m04_canonical`, `m04_worker`, and `m04_readonly`. Match the local environment file; do not put passwords into versioned SQL or command arguments. Bootstrap deliberately fails on existing roles/databases rather than resetting user state.

Then initialize application tables using the control role and grant read-only worker access:

```bash
M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" .local-data/m04-venv/bin/python -m storage init-control
docker compose -f storage/compose.yaml exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < storage/sql/grants.sql
```

Catalog and control are separate databases and credentials. Iceberg creates/manages catalog internals via supported APIs; application code never updates them directly. `m04_control` is the application schema administrator, not a runtime workflow identity. Ingestion writes sources/publications/batches; the canonical role writes operations/heads/dirty and reviewed source resolutions. Row-level policies restrict their owner markers to their own scopes. `m04_catalog` owns catalog tables. Worker/reader roles have SELECT, not canonical mutation privileges. The grants file is initial setup, not an idempotent policy migration. Reapply only relevant grants after catalog creation, not CREATE POLICY statements.

## Buckets and immutable credential gate

Using the admin S3 identity, create `gdelt-bronze`, `gdelt-curated`, `gdelt-staging`, and disposable `gdelt-test`. For example, run this application-level setup manually after setting standard AWS variables to the admin keys:

```python
from storage.config import Settings
from storage.objects import Objects
import json
client = Objects(Settings.environment()).client
for bucket in ('gdelt-bronze', 'gdelt-curated', 'gdelt-staging', 'gdelt-test'):
    client.create_bucket(Bucket=bucket)
client.put_bucket_policy(Bucket='gdelt-bronze', Policy=json.dumps(json.load(open('storage/bronze-policy.json'))))
```

[bronze-policy.json](../bronze-policy.json) is a **candidate policy requiring actual validation**. Principal mapping and `s3:if-none-match` condition behavior must match the endpoint. It denies the Bronze role deletion and PUT without conditional creation. Test conditional create, repeat verification, unconditional overwrite denial and deletion denial on synthetic disposable registered data before promoting real sources. If the policy is unsupported, stop and report C06 FAIL/BLOCKED; do not bypass it using admin credentials or claim SeaweedFS adoption. Adapt only the minimum equivalent tested S3 authorization policy, documenting the evidence. Do not delete or corrupt real Bronze in permission probes.

For promotion/publication use:

```bash
export AWS_ACCESS_KEY_ID="$M04_BRONZE_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$M04_BRONZE_SECRET_KEY"
```

For canonical ingestion, select OWNER keys and `export M04_CONTROL_DSN="$M04_CANONICAL_DSN"`; promotion/freeze/publication use `export M04_CONTROL_DSN="$M04_INGESTION_DSN"`. Independent worker jobs use WORKER keys plus restricted SQL roles, never owner/catalog credentials. The owner driver's catalog commit credentials and its managed executors' object-write credentials have different purposes; owner executors are trusted members of that write job. No claim is made that Spark's configuration is an enterprise secret-isolation boundary within one trusted job.

## JVM bridge and Spark

The supported Iceberg `CommitMetadata` wrapper must be on Spark's classpath. Build it locally after dependency installation:

```bash
.local-data/m04-venv/bin/python -m storage.build
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/m04-commit.jar"
```

The builder downloads exact Maven coordinates, verifies published checksums and records SHA-256 artifacts under `.local-data/m04-build/artifacts.json`, then uses `javac`/`jar`. Build failure is a failure, not permission to omit commit metadata. Record `java -version`, `python --version`, resolved Scala/JAR versions and output hashes. The Spark session separately resolves the same pinned packages; retain the resolved artifacts. No Java helper transaction logic is added: it only wraps actual SQL execution with Iceberg's supported metadata API.

Initially use `local[1]`, two shuffle partitions and configured disk-backed scratch. Ensure the scratch filesystem is not tmpfs. Do not use swap as the memory budget. Archive parsing is an executor `mapPartitions` function with one bounded compressed archive spool at a time; it does not collect all source rows on the driver. Configure the same interpreter and package distribution (`--py-files`/installed package) on future executors. No local absolute data path is stored as the authoritative remote source reference.

## Promote, select and process

Phase 1 remains the landing/downloader. M04 imports its completed registrations and reproduces acquisition states with `acquisition_origin=verified Phase 1 landing import`; M04 does not replace its downloader. `DOWNLOADING` in that import records the existing local acquisition evidence, not a new HTTP transfer. Source transition history/errors remain in SQL.

```bash
.local-data/m04-venv/bin/python -m storage promote --root .local-data
.local-data/m04-venv/bin/python -m storage inspect sources
.local-data/m04-venv/bin/python -m storage freeze history_001 --versions VERSION_ID_1 VERSION_ID_2
.local-data/m04-venv/bin/python -m storage inspect batches
.local-data/m04-venv/bin/python -m storage ingest history_001
.local-data/m04-venv/bin/python -m storage inspect operations
.local-data/m04-venv/bin/python -m storage inspect heads
```

Replace example IDs with inspected identities. Freeze pins exact selected versions, parser/policy versions and source-code digest. The explicit-source selection does not imply that all quarter-hour slots/feeds are complete; baseline/window coverage is not inferred from it. Use Phase 1 discovery reports to audit missing slots. Reusing a batch with changed sources/code fails. The same frozen batch/namespace reuses its operation; new input needs another batch. Raw bytes and manifest timestamps are never rewritten during retries.

Silver tables are `observations`, `quarantine`, `events`, `mentions`, `gkg`. Observations provide source-row provenance and retained variants; fact rows have `VALID`/`DISPUTED` status. Strict consumers must filter `status='VALID'`. Quarantine retains base64 raw rejects and reasons. Common columns expose typed event/document/observation fields; original source fields retain unprojected data. Action-country codes retain the upstream code system; an ISO crosswalk is not fabricated. The global source-observation relation drives canonical resolution across all dates/feeds. Full relation scans prioritize a correctness reference over performance.

Bounded ingestion and future normalized Kafka inputs share `storage.normalize.normalize` and the canonical schema. M04 implements no Kafka consumer or streaming checkpoint. Schema evolution uses explicit Iceberg ALTER statements under the owner; changes to policy/meaning require new batch/code and a reviewed rebuild.

## Durable publication

Pre-create the three dataset topics using existing Phase 1 instructions. Select the Bronze role and use the M04 entry point:

```bash
.local-data/m04-venv/bin/python -m storage publish VERSION_ID --epoch local_cluster_001 --bootstrap-servers localhost:9092 --topic-prefix gdelt --rate 100
.local-data/m04-venv/bin/python -m storage inspect publications
```

`M04_REQUIRE_DURABLE=1` in the storage profile makes the old local `publish_archive` boundary refuse publication. Standalone Phase 1 commands without this flag retain their documented local-only behavior for backwards compatibility and tests. Production/durable work must load this profile and use `storage publish`; local checkpoints never prove remote registration.

Each completed record stores the source, parser output digest/counts, destination epoch/incarnation, contiguous cursor, first offsets and exclusive barriers. Queue acceptance never advances progress. Partial failures retain the cursor; unresolved/timeout attempts require operator inspection, stopped-owner release and a new recovery epoch. Crash after acknowledgement but before SQL is intentionally blocked from completing that same uncertain publication. New epochs may duplicate records; canonical identity absorbs them. A metadata/log retention check refuses skipping expired/truncated completed progress. Managed epoch changes are required after topic recreation/restoration, especially when the client lacks topic IDs. There is no downstream processing proof in M04.

## Rebuild and fail-closed recovery

Rebuild directly from the same durable frozen batch into an isolated namespace:

```bash
.local-data/m04-venv/bin/python -m storage rebuild history_001 --candidate-namespace silver_rebuild_001
.local-data/m04-venv/bin/python -m storage inspect heads
```

Validate counts, schema, provenance and logical row equality against the same pinned input reference before cutover. The rebuild keeps old canonical tables. To select the reviewed head:

```bash
.local-data/m04-venv/bin/python -m storage activate-rebuild silver_rebuild_001 --expected-operation NONE
```

Use the current `active-silver` operation instead of `NONE` after the first activation. The command performs a conditional application-pointer update; no multi-table Iceberg transaction is assumed. Set `M04_NAMESPACE` to the selected namespace for subsequent writes and use its recorded snapshot vector for readers. Selection/cutover is not a substitute for numerical rebuild comparison.

After an interrupted driver/publisher, inspect `owners` and `operations`. First establish externally that the old process and write tasks have stopped. Then:

```bash
.local-data/m04-venv/bin/python -m storage release-owner canonical OWNER_TOKEN --previous-owner-stopped
.local-data/m04-venv/bin/python -m storage ingest history_001
```

For publication use the inspected `publication:...` owner key/token. Release does not erase an unresolved send or commit. Unknown Iceberg outcomes are reconciled against snapshot metadata; receipt/table UUID/ancestry mismatches fail closed. Unresolved producer attempts need a new epoch after stopping the old publisher. A database lease/disconnection is never taken as proof that an old driver stopped.

Source-version conflicts block selection. `resolve-source VERSION --reason 'reviewed evidence'` records a resolution and requires an isolated rebuild before further changes to existing canonical heads. It does not silently delete old observations. No automated source-resolution policy or automatic failover is implemented.

## Validation commands and limitations

Offline tests and compilation:

```bash
python3 -m unittest discover -s tests -p test_storage.py -v
python3 -m unittest discover -s tests -v
python3 -m compileall -q ingestion storage tests
```

For C01/C03/C04/C07/C08 select OWNER S3/catalog credentials and a fresh disposable `M04_NAMESPACE` for each case. The harness intentionally refuses to overwrite existing fixture tables. Examples:

```bash
M04_NAMESPACE=m04_c01 .local-data/m04-venv/bin/python -m storage.acceptance --case C01 --output .local-data/c01.json
M04_NAMESPACE=m04_c03 .local-data/m04-venv/bin/python -m storage.acceptance --case C03 --output .local-data/c03.json
M04_NAMESPACE=m04_c04 .local-data/m04-venv/bin/python -m storage.acceptance --case C04 --output .local-data/c04.json
M04_NAMESPACE=m04_c07 .local-data/m04-venv/bin/python -m storage.acceptance --case C07 --output .local-data/c07.json
M04_NAMESPACE=m04_c08 .local-data/m04-venv/bin/python -m storage.acceptance --case C08 --output .local-data/c08.json
```

C02 uses ADMIN credentials and `M04_TEST_BUCKET`; it tests object operations/multipart but remains BLOCKED for full acceptance until restart evidence is attached. C06 needs all role-specific environment keys, worker DSNs and a **synthetic disposable registered source** passed as `--version`. It attempts forbidden writes; misconfigured permissions can mutate that disposable fixture. Never use a real registered archive for fault probes. It tests actual denial, not namespace names; full driver/executor/read-only positive evidence is also required. B02 exercises a real SQL/S3 registration fault and refuses premature publisher access. S03 uploads invalid/empty fixtures with the explicit Bronze role, then uses `M04_CANONICAL_DSN` and standard OWNER AWS keys for actual quarantine/empty Silver checks in a fresh namespace. R01 exercises acquisition faults but remains BLOCKED until actual C08 and stopped-owner-transfer evidence is attached. Offline doubles alone cannot promote any service criterion to PASS.

B01/C09 require `--version` of a real HTTP-retrieved promoted source. S01 requires a frozen real-source `--batch` and independent `--expected-accepted` / `--expected-rejected` counts; S02 also requires an isolated namespace plus `--reference-namespace` built from the identical batch. R02 exports inspectable durable progress. Hashes/snapshots/counts and command/timing are recorded as JSON; Python RSS alone is not total resource measurement.

### Restart/restore procedure (C05, remaining C02)

1. Run C01, then C05 `--phase before` with the same namespace/probe path. It saves table UUID/snapshot/rows and reports BLOCKED awaiting your operation.
2. Quiesce all application writers. Back up both PostgreSQL databases with `pg_dump` and preserve referenced SeaweedFS data/metadata and immutable manifests. Record exact commands, versions, timestamps and protected references.
3. Manually restart the services, without deleting volumes, then run C05 `--phase after`. Capture service logs and compare object hashes/registration/rows. This establishes restart persistence only.
4. Separately restore dumps into a disposable PostgreSQL environment pointing at retained/copied object state. Re-run comparison. Record that metadata restore reused retained objects; it is not an object-data restore.
5. Separately restore/copy the complete disposable object-store state and verify hashes; deliberately mismatch a control receipt/catalog snapshot and confirm the application blocks acceptance.
6. Attach all procedures/results to evidence before marking full C05 PASS. The harness deliberately cannot attest that a human actually restarted/restored services.

Retain all snapshots for now. No expiry or generic object lifecycle deletion is enabled. Compaction/expiry automation, precise dirty-window enumeration and distributed fault tolerance remain unverified; dirty records conservatively invalidate all dependent analytics. Maintenance must use supported Iceberg procedures under the owner and protect referenced snapshots/unknown evidence. M05 analytics and M06 continuous recovery remain outside this implementation.
