# Operating M04

**Status: draft runbook; scoped live PostgreSQL/S3/Iceberg tests have executed, but full service acceptance is incomplete and Bronze protection has a failing regression.** See [validation](validation.md). M05/M06 are not implemented. All infrastructure commands below are for the user to execute manually; the coding agent must not run Docker, Compose, Kubernetes, sudo or change daemon permissions.

## Runtime and preparation

[config.py](../config.py) loads the profile and constructs session checks/Maven coordinates. [requirements.txt](../requirements.txt) owns Python dependency pins (including PySpark and Py4J), reusing the root Kafka pin. [runtime-versions.json](../runtime-versions.json) owns Python/JDK/Scala/Iceberg/JDBC/service pins; Spark is derived from the PySpark package pin. Service compatibility remains subject to C01–C09; a successful local worker test does not certify the storage stack.

### Python 3.14 runtime migration (2026-11-13)

| Component | Selected version | Compatibility boundary |
| --- | --- | --- |
| Python | 3.14.4 | Host driver and Python workers use this profile; reuse the existing project `.venv` |
| Spark Classic / PySpark | 4.1.3 | Spark 4.1 explicitly adds Python 3.14 support; this replaces the untested 3.5.7 profile |
| Scala | 2.13.17, binary suffix `2.13` | Bundled with Spark; do not install Scala separately or load `_2.12` artifacts |
| Iceberg | 1.12.0 | `iceberg-spark-runtime-4.1_2.13` and `iceberg-aws-bundle` must share this version |
| Py4J | 0.10.9.9 | Within Spark 4.1.3's declared `>=0.10.9.7,<0.10.9.10` range |
| JDK | 17.0.20.1+1 | Existing local JDK; vendor packaging suffix allowed, other runtime versions fail the profile check |
| PostgreSQL / JDBC | 16.10 / 42.7.8 | Server protocol and Java driver, independent of Python ABI; actual catalog acceptance still required |
| Psycopg binary | 3.2.13 | Python 3.14 support was added in 3.2.10; retain the existing pin and validate its installed wheel |
| S3 client | boto3/botocore 1.40.61 | Existing pins retained; dependency installation/imports and actual S3 authorization are distinct tests |
| Kafka client / broker | confluent-kafka 2.16.1 / Apache Kafka 3.9.1 | Phase 1 pins retained; no Spark Kafka connector is added in M04 (M06 is future work) |
| SeaweedFS | 4.53 | Candidate ordinary S3 endpoint; no Python ABI dependency or adoption claim |

Sources: [Spark 4.1 Python 3.14 support](https://spark.apache.org/releases/spark-release-4.1.0.html), [Spark runtime requirements](https://spark.apache.org/docs/4.1.0/index.html), [Spark 4.1.3 Scala pin](https://github.com/apache/spark/blob/v4.1.3/pom.xml), [PySpark packaging constraints](https://github.com/apache/spark/blob/v4.1.3/python/packaging/classic/setup.py), [Iceberg engine compatibility](https://iceberg.apache.org/multi-engine-support/), and [Psycopg release notes](https://www.psycopg.org/psycopg3/docs/news.html).

This is a coordinated runtime migration, not just removal of the old Python guard. The session still checks Python, Spark, Scala and Java versions. Its default driver/worker interpreter is the executable running the CLI. For future distributed jobs set `PYSPARK_PYTHON` to the matching interpreter available on every executor and distribute the project and dependencies there; a host-local venv path is not a deployment strategy. Optional pandas/Arrow/NumPy/Spark Connect dependencies are unused by M04 and are not installed.

[storage/compose.yaml](../compose.yaml) contains only PostgreSQL and SeaweedFS. Neither it nor the root Kafka profile embeds Python/Spark, so the existing image pins remain unchanged. No Python or Spark container is necessary for the local host-driven profile. Keep infrastructure commands manual. See [validation](validation.md#python-314-migration-verification) for actual checks and remaining limits.

### Reuse the existing project environment

Only `.venv` exists on the audited machine. It already uses Python 3.14.4 and contains confluent-kafka 2.16.1 plus pip; no storage dependency conflict requires a second environment. The former `.local-data/m04-venv` instructions are superseded. Do not create or recreate an environment for M04.

From the repository root:

```bash
source .venv/bin/activate
python --version
python -m storage --help
```

The audit found PATH Java/javac 17 but `JAVA_HOME` selecting Java 8. Before a Spark job or bridge build, select the **existing** JDK in that shell:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
javac -version
```

This does not change system configuration. `check_java_home` rejects an incompatible launcher selection; actual Spark/JVM versions are still checked after startup. Non-Spark CLI/control operations do not need Java or PySpark. The Spark driver and workers default to the CLI's interpreter; separate remote interpreter paths are supported through `PYSPARK_PYTHON` but must provide the same Python version and dependencies. Java is a separate runtime.

**Historical audit finding (2026-11-13):** boto3/botocore and psycopg were missing then. They and PySpark were already available for the 2026-11-16 tests; reuse the prepared environment instead of reinstalling. The full dependency list includes the large PySpark package. This fix did not install or download anything. A PySpark installation already supplies Spark and Scala JARs, so no second Spark distribution/JVM download is required. An existing matching external Spark may be reused if its version/classpath passes the same guards.

```bash
# User-only future preparation, not executed by this audit:
python -m pip install -r storage/requirements.txt
cp storage/env.example .local-data/m04.env
chmod 600 .local-data/m04.env
```

Copy the example only if the destination does not already exist; retain existing user configuration.

Replace every placeholder in `.local-data/m04.env`, choosing distinct keys/passwords. Then load it in your shell:

```bash
set -a
. .local-data/m04.env
set +a
python -m storage.prepare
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
M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" python -m storage init-control
docker compose -f storage/compose.yaml exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < storage/sql/grants.sql
```

Catalog and control are separate databases and credentials. Iceberg creates/manages catalog internals via supported APIs; application code never updates them directly. `m04_control` is the application schema administrator, not a runtime workflow identity. Ingestion writes sources/publications/batches; the canonical role writes operations/heads/dirty and reviewed source resolutions. Row-level policies restrict their owner markers to their own scopes. `m04_catalog` owns catalog tables. Worker/reader roles have SELECT, not canonical mutation privileges. The owner-access grants and three named RLS policies are reconciled transactionally by `init-control` through `sql/owner-access.sql`. Re-running `init-control` with the schema-owner DSN safely updates existing installations without changing owner payloads. `grants.sql` no longer recreates policies, so its grants can also be reapplied; do not rerun the fresh-cluster role/database bootstrap against an existing installation.

### Canonical owner RLS correction (2026-11-16)

The earlier CLI always used `Settings.environment().control_dsn`, sourced only from `M04_CONTROL_DSN`. The supplied local profile selects `m04_ingestion` there. Live read-only sessions confirmed `current_user=session_user=m04_ingestion` for that connection and `m04_canonical` for `M04_CANONICAL_DSN`. The ingestion role has INSERT/UPDATE table privileges but its owner policy checks `id LIKE 'publication:%'`; Silver requests `id='canonical'`. PostgreSQL therefore correctly rejected the proposed row. The canonical role's `FOR ALL` policy already permits `canonical` with both `USING` and `WITH CHECK`, covering reads, INSERT and the conflict-UPDATE side of UPSERT. No `current_user`/`session_user` expression was faulty; the wrong role was selected. [PostgreSQL policy semantics](https://www.postgresql.org/docs/16/sql-createpolicy.html).

The fix is workflow credential routing, not broader grants or disabled RLS. `m04_control` remains schema/initialization owner, `m04_catalog` remains Iceberg catalog owner, `m04_ingestion` owns acquisition/publication state, `m04_canonical` owns canonical operation state, and `m04_worker`/`m04_readonly` retain read-only control access. Normal workflows do not use schema-owner credentials.

For fresh installations, `init-control` creates tables and installs `owner-access.sql` before general grants. For existing installations the same explicit command reconciles only the known owner policies/grants, inside a transaction:

```bash
M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" python -m storage init-control
```

This is initialization/upgrade only. It does not grant RLS bypass, change role membership, clear owner rows or release a running owner. The coding agent already applied this reconciliation twice to the existing database during the 2026-11-16 investigation. No manual diagnostic SQL or policy recreation is needed for that inspected database.

Owner/operation inspection before and after regression tests found no owner markers and no operations for `history_001`. The failed INSERT had not created a RUNNING marker or begun canonical table initialization, so no owner release/deletion is indicated. Concurrent or subsequent executions must still obey normal stopped-owner recovery rules.

**Frozen artifact caveat:** `history_001` is READY but its immutable artifact digest predates this code fix. It must not be patched to match the new code. For this inspected batch, freeze a new batch from its same registered source, then ingest with OWNER S3 credentials:

```bash
# Existing project environment and local M04_* settings must be loaded.
export AWS_ACCESS_KEY_ID="$M04_BRONZE_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$M04_BRONZE_SECRET_KEY"
unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
python -m storage freeze history_001_rls_fix --versions fe57b6ed866aca9614ce4b550affeb72fc3f12b05aa8d41523eb470881f7ed6e
export AWS_ACCESS_KEY_ID="$M04_OWNER_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$M04_OWNER_SECRET_KEY"
python -m storage ingest history_001_rls_fix
```

Use a new batch identity if that suggested ID has already been frozen against different code. This preserves the original batch/manifests. The original batch can only be run with its matching preserved artifact and correct canonical credentials. The agent verified the actual canonical owner INSERT/UPSERT/STOP path with rolled-back live PostgreSQL tests, but did not run a Spark ingestion or create the replacement batch; stale artifact evidence prevented an unchanged `history_001` retry.

Authorization regression command (opt-in, existing PostgreSQL): `M04_TEST_POSTGRES_RLS=1 python -m unittest discover -s tests -p test_storage_control_authorization.py -v`. It requires the configured canonical/ingestion/worker/schema-owner DSNs plus `M04_TEST_POSTGRES_ADMIN_DSN` for test-only `SET LOCAL ROLE` checks of readonly/catalog roles. The latter is never an application credential. Tests use rollback-only writes, skip a populated canonical owner fixture instead of changing it, and transactionally roll back their isolated fresh-policy schema. See [validation](validation.md#canonical-owner-authorization-correction-2026-11-16) for results and limitations.

## Buckets and immutable credential gate

`M04_ADMIN_*` defines the generated server identity; it does **not** select boto3 credentials. `Objects` uses [boto3's standard credential provider chain](https://docs.aws.amazon.com/boto3/latest/guide/credentials.html). `Settings.environment()` supplies endpoint/region only. A shell left on BRONZE/WORKER credentials or another AWS profile may therefore receive `AccessDenied` before any bucket policy is applied.

Load the existing local environment file without printing it, then run the diagnostics below before retrying bucket setup. Use a fresh Python process after selecting credentials (existing boto3 clients/sessions can retain earlier credentials). Never run `env`, `set`, `cat` on secret files, or SDK debug logging for shared diagnostics.

```bash
source .venv/bin/activate
set -a
. .local-data/m04.env
set +a
python -m storage.diagnose_s3
# ADMIN is scoped to this setup subshell; normal ingestion credentials remain unchanged.
(
  export AWS_ACCESS_KEY_ID="$M04_ADMIN_ACCESS_KEY"
  export AWS_SECRET_ACCESS_KEY="$M04_ADMIN_SECRET_KEY"
  unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  python -m storage.diagnose_s3 --probe
  # Only after endpoint/config/credential checks are satisfactory:
  python -m storage.diagnose_s3 --probe --create-test
)
```

The default diagnostic is local-only; `--probe` lists buckets and HEADs one visible bucket. `--create-test` additionally attempts only `gdelt-test`, once per invocation, and refuses unless the actual client signer matches the file's static ADMIN credentials with no session token. Existing `gdelt-test` is checked rather than recreated. It never creates/deletes Bronze or applies policies. A match proves client selection, not server loading or authorization. Expected results are `resolved_credentials_match_admin=true`, `list_buckets.ok=true`, and `create_bucket.ok=true` (or an explicit existing-bucket skip). The endpoint must be `http://127.0.0.1:8333`; signature should be `s3v4` and addressing style `path`.

Once this succeeds, create `gdelt-bronze`, `gdelt-curated`, and `gdelt-staging` and apply the candidate policy using ADMIN in a separate setup-only subshell. Do not blindly retry an all-bucket loop after partial success: inspect existing buckets first. The bootstrap example below creates the remaining three buckets and assumes they do not already exist; omit any already created. `gdelt-test` was handled by the successful disposable probe:

```bash
(
  export AWS_ACCESS_KEY_ID="$M04_ADMIN_ACCESS_KEY"
  export AWS_SECRET_ACCESS_KEY="$M04_ADMIN_SECRET_KEY"
  unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  python - <<'PY'
from storage.config import Settings
from storage.objects import Objects
import json
client = Objects(Settings.environment()).client
for bucket in ('gdelt-bronze', 'gdelt-curated', 'gdelt-staging'):
    client.create_bucket(Bucket=bucket)
client.put_bucket_policy(Bucket='gdelt-bronze', Policy=json.dumps(json.load(open('storage/bronze-policy.json'))))
PY
)
```

[bronze-policy.json](../bronze-policy.json) is now a **fail-closed containment policy**, not a working create-only policy. It denies BRONZE `PutObject` and object deletion; **new Bronze uploads are suspended**, including conditional creation. Do not promote data or use ADMIN as an upload workaround. See the investigation below. Do not delete or corrupt registered Bronze in permission probes.

### Bronze immutability containment (2026-11-16)

**Full create-only acceptance remains BLOCKED; C06 remains FAIL/incomplete.** Two defects were established against the running endpoint:

1. Both original deny statements selected `Principal.AWS="bronze"`. A temporary `DeleteObject` deny restricted to one new fixture key matched only `arn:aws:iam::000000000000:user/bronze`. The bare name and the tested `admin`/`bronze` account ARN variants did not match. The installed bucket policy was present and identical to the original repository JSON, and all five credential pairs matched the static identity file. The unmatched deny fell through to BRONZE's legacy bucket `Write` action, which authorizes deletion as well as writing.
2. With the proven principal, a fixture-prefix-only `StringNotEquals` deny on `s3:if-none-match` rejected PUT both with and without `If-None-Match: *`. SeaweedFS 4.53's [condition extraction](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/policy_engine/engine.go) exposes selected context and `x-amz-*` headers, but not `If-None-Match`. An absent value satisfies `StringNotEquals`. The [authorization path](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/auth_credentials.go) and [principal/condition evaluation](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/policy_engine/engine.go) explain the two independent failures. Accepting a policy document does not establish enforcement.

The narrow safe containment corrects the principal and replaces the ineffective conditional rule with an explicit unconditional PUT deny. It adds no allows and leaves OWNER/WORKER/READER/ADMIN unchanged. Ordinary reads remain available. This policy was installed via ADMIN `PutBucketPolicy` and read back successfully; requests from fresh role clients confirmed enforcement without restart. The original policy is retained at `.local-data/m04-bronze-policy-before.json`. **Do not restore it**: it permits the demonstrated overwrite/delete bypass.

No regeneration/reload/restart of `.local-data/m04-s3.json` is required. Its bytes, credentials and permissions were preserved. No Docker commands were run. For another environment, the existing ADMIN policy-installation procedure above applies the tracked containment policy; it is a setup/security action, not normal ingestion.

The required conditional-create workflow cannot be restored using this unsupported condition key alone on the tested 4.53 service. The smallest proposed alternative is a reviewed server fix/version that exposes the signed `If-None-Match` value to policy evaluation and enforces atomic create-if-absent at the object write boundary. It must pass conditional creation, unconditional denial, repeated/concurrent conditional writes, copy/multipart bypass and delete tests before adoption. Alternatively evaluate an S3-compatible backend with demonstrated equivalent enforcement. Neither alternative is adopted or deployed here. Application-side HEAD checks, content-addressed names, PostgreSQL registration and client-supplied metadata do not prevent a credential holder from overwriting objects; they are not substitutes.

Repeat the existing-endpoint role tests after loading the private profile:

```bash
M04_TEST_S3_AUTH=1 python -m unittest discover -s tests -p test_storage_iceberg_authorization.py -v
```

Expect the positive BRONZE conditional-create subtest to report `AccessDenied` under containment. The remaining subtests must deny overwrite/delete, including on an ADMIN-seeded, unique unregistered fixture, and verify its bytes remain unchanged. ADMIN only seeds/cleans that disposable fixture and installs policy; BRONZE performs every Bronze authorization probe. The test verifies credential-to-static-identity/signing-key matches without printing keys. OWNER curated metadata/multipart and other roles' restrictions remain covered. See [evidence](validation.md#bronze-policy-enforcement-investigation-2026-11-16). Preserve `history_002` and its owner marker; do not create a replacement batch or retry ingestion during this blocker.

For promotion/publication use:

```bash
export AWS_ACCESS_KEY_ID="$M04_BRONZE_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$M04_BRONZE_SECRET_KEY"
```

For canonical ingestion, select OWNER S3 keys. The CLI automatically selects `M04_CANONICAL_DSN` for `ingest`, `rebuild`, `activate-rebuild` and `resolve-source`; it selects `M04_INGESTION_DSN` for `promote`, `freeze` and `publish`. `release-owner` selects canonical credentials for the `canonical` key and ingestion credentials for publication keys. A nonempty workflow-specific DSN takes precedence over `M04_CONTROL_DSN`; when absent, the generic DSN remains the legacy fallback. There is no runtime fallback to `M04_CONTROL_ADMIN_DSN`. `inspect` and `init-control` retain the explicitly selected generic DSN; for canonical owner inspection use `M04_CONTROL_DSN="$M04_CANONICAL_DSN" python -m storage inspect owners`. Independent worker jobs use WORKER keys plus restricted SQL roles, never owner/catalog credentials. The owner driver's catalog commit credentials and its managed executors' object-write credentials have different purposes; owner executors are trusted members of that write job. No claim is made that Spark's configuration is an enterprise secret-isolation boundary within one trusted job.

### Canonical Iceberg S3 credentials (2026-11-16)

The canonical Spark session now requires `M04_OWNER_ACCESS_KEY` and `M04_OWNER_SECRET_KEY` and passes them explicitly to Iceberg's `s3.access-key-id` and `s3.secret-access-key` catalog properties. Missing keys fail before Spark starts. These are [Iceberg S3FileIO properties](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/aws/src/main/java/org/apache/iceberg/aws/s3/S3FileIOProperties.java), not Hadoop S3A settings. Spark redaction patterns cover the hyphenated property names. Do not print session configuration or use ADMIN keys for this job.

Previously, FileIO used the Java default credential chain, independently of the selected PostgreSQL role. A controlled reproduction with ambient BRONZE credentials failed at `PutObject` under `gdelt-curated/warehouse/<test-table>/metadata/`. With explicit OWNER credentials, the same cached runtime can initialize Silver tables and write/read a fixture despite ambient BRONZE credentials. The original terminated user's JVM credentials cannot be reconstructed from the supplied traceback alone.

The Python `Objects` client still uses boto3's credential chain. Select OWNER in `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` for a canonical job's Bronze reads; ordinary promotion/publication uses its existing BRONZE selection. Both clients share the configured endpoint and region, but their credential selection is intentionally explicit here. Default FileIO settings are JDBC catalog `lake`, `S3FileIO`, `s3://gdelt-curated/warehouse`, endpoint `http://127.0.0.1:8333`, `us-east-1`, path-style access. Owner-managed executors belong to this trusted write job; independent WORKER identities remain unable to write curated objects or commit canonical catalog changes.

No identity JSON, bucket policy or SeaweedFS startup option was changed for this fix; no service reload is required. Live tests verified OWNER metadata and multipart access and denied curated writes for BRONZE/WORKER/READER. **C06 remains FAIL/incomplete:** the installed Bronze policy did not deny BRONZE unconditional overwrite or delete of an unregistered disposable fixture. Existing registered source objects were not touched. This separate enforcement defect must be resolved before treating Bronze as protected or resuming normal canonical ingestion; do not remove the failing tests or broaden permissions.

Reproduce the scoped tests with the already prepared environment and services (no service commands or downloads):

```bash
source .venv/bin/activate
set -a
. .local-data/m04.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
# Existing local Ivy cache; change only if your previously prepared cache differs.
export M04_TEST_CACHED_JARS="$HOME/.ivy2.5.2/jars"
M04_TEST_S3_AUTH=1 M04_TEST_ICEBERG_AUTH=1 \
  python -m unittest discover -s tests -p test_storage_iceberg_authorization.py -v
```

These tests create unique disposable objects; ADMIN only cleans up their unregistered Bronze fixture. Iceberg tables remain in unique `m04_auth_*` namespaces as evidence. No canonical batch/head is changed. Missing cached JARs fail instead of downloading. Expect the Bronze immutability test to fail until its separate enforcement issue is corrected.

`history_002` remains READY, with no operation recorded, but its frozen artifact digest predates this fix. Its RUNNING canonical owner marker was preserved; no tables or metadata from that failed attempt were found in the initial catalog/warehouse inspection. No surviving local Spark JVM was observed. Follow the existing confirmed-stop/token release procedure before another canonical run; a missing advisory lock alone does not authorize takeover. Preserve the original batch manifest. After recovery and security validation, freeze a new, unused batch ID from the same source versions rather than changing `history_002`:

```bash
python -m storage freeze history_002_s3_fix --versions fe57b6ed866aca9614ce4b550affeb72fc3f12b05aa8d41523eb470881f7ed6e
# Only after the owner is safely released and Bronze protection is validated:
python -m storage ingest history_002_s3_fix
```

Neither command above was executed during this fix. Use another new ID if that example has already been frozen.

### Diagnosing CreateBucket AccessDenied

**Observed 2026-11-15:** the host identity JSON has one ADMIN with `Admin` plus read/write/list/tagging actions, mode 0600, and credentials matching the existing `.local-data/m04.env`. That environment file does not assign standard AWS credentials. The agent process also has no AWS credentials selected; this is not evidence of the user's failing shell/session. No authenticated S3 probe was executed by the agent. Credential selection is the leading hypothesis, not a confirmed service fix. No configuration regeneration is currently justified.

The Compose source mounts `../.local-data/m04-s3.json` at `/etc/seaweedfs/s3.json:ro`, passes `-s3.config=/etc/seaweedfs/s3.json`, and maps loopback 8333. SeaweedFS 4.53 declares this flag, defaults S3 HTTP to 8333, and documents the same `identities/credentials/actions` JSON including the bare `Admin` action. See pinned [server flags](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/server.go), [identity example](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/s3.go) and [authentication/config loading](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/auth_credentials.go). This establishes source compatibility, not the running image's loaded state. Ring updates establish neither authentication nor authorization.

Run these infrastructure inspections **manually**; they deliberately exclude environment dumps and identity-file contents:

```bash
docker compose -f storage/compose.yaml port seaweedfs 8333
docker inspect --format '{{.Config.Image}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
docker inspect --format '{{json .Config.Cmd}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)" | python -c 'import json,sys; a=json.load(sys.stdin); print({"server_command": "server" in a, "s3_enabled": "-s3" in a, "expected_s3_config_argument": "-s3.config=/etc/seaweedfs/s3.json" in a})'
docker inspect --format '{{range .Mounts}}{{println .Source "->" .Destination "RW=" .RW}}{{end}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
sha256sum .local-data/m04-s3.json
docker compose -f storage/compose.yaml exec -T seaweedfs sha256sum /etc/seaweedfs/s3.json
docker compose -f storage/compose.yaml logs --no-color --tail=500 seaweedfs | python -m storage.diagnose_s3 --scan-logs
```

Check the expected image/argument, resolved host file, target path, `RW=false`, endpoint mapping, and equal host/container file hashes. Hash equality confirms mounted bytes, **not** that IAM loaded them. The log scanner prints marker counts only, never raw lines that might contain credentials. It looks for static-config loading/failure, authentication enabled/disabled, empty identity configuration, access denial and signature/key errors. Zero counts are inconclusive: startup may be outside the retained tail and some success messages require higher verbosity. Do not publish raw logs or signed requests. A startup load failure/empty-identity warning is a configuration problem; missing success markers alone is not proof of one. If arguments/mounts differ, reconcile the user-managed container with the Compose source before further probes.

| Evidence | Interpretation / next check |
| --- | --- |
| Active signer differs from generated ADMIN | Runtime credential selection; re-export ADMIN in a setup subshell and start fresh Python |
| ADMIN environment differs from file | Stale generated file or changed environment; choose the intended credential set before regeneration |
| `InvalidAccessKeyId`, `SignatureDoesNotMatch`, invalid/expired token or clock-skew code | Authentication/signing issue; inspect loaded key set, secret match, session-token presence, clock and endpoint/proxy |
| `AccessDenied` alone | Ambiguous: authorization, unknown credentials or server-side policy/configuration; it does not prove the request authenticated as ADMIN |
| Verified ADMIN pair and endpoint, but denied after correct mount/startup evidence | Inspect effective server identity/policy state and actual image version; preserve C06 blocker, do not broaden permissions |
| Endpoint/port or mounted bytes differ | Wrong endpoint/container or mount; fix that runtime configuration before changing identities |
| `NotImplemented` or startup flag/config parsing errors | Candidate compatibility issue; retain evidence and review the specific unsupported operation |

`bronze-policy.json` cannot explain the reported first `CreateBucket` failure because policy application was never reached. Keep it and the role separation unchanged. Successful ADMIN bucket creation is not C06: Bronze overwrite/delete denials, worker denials, scoped positive access and owner-managed executor evidence still need validation.

If a credential change is intentional and a mismatch is demonstrated, `prepare` will not update the generated file automatically. After stopping application writers, use this **manual** backup/regeneration procedure; never do it merely to try random credentials:

```bash
# Load the intended complete M04_* credential set first; do not print it.
backup=".local-data/m04-s3.json.backup.$(date -u +%Y%m%dT%H%M%SZ)"
(umask 077; cp -p --no-clobber .local-data/m04-s3.json "$backup")
# Proceed only after confirming the backup exists and retains mode 0600.
# Retain the old bytes; moving is necessary because prepare uses exclusive creation.
mv --no-clobber .local-data/m04-s3.json "${backup}.previous"
python -m storage.prepare
python -m storage.diagnose_s3
# Rebind the file and reload startup configuration; volumes/data are retained.
docker compose -f storage/compose.yaml up -d --force-recreate seaweedfs
```

Keep the secret backups private and ignored. File replacement may leave a running bind mount pointing at the old inode, so verify hashes again after recreation. Then repeat only the disposable probe. No such backup, regeneration or service command was executed by the agent.

### Diagnosing promotion PutObject InternalError

An `InternalError` at `Objects.create -> put_object` is an unresolved upload outcome, not durable registration. The server may or may not have stored bytes before returning the error. M04 must still verify the exact object bytes and manifest before registration. A previous verified object is conditionally reused on retry; never remove `IfNoneMatch='*'`, overwrite Bronze, delete its objects/state, or bypass the Bronze identity with ADMIN to get past this failure. Java/Spark are not involved in this promotion path.

Do not keep rerunning `promote` while the backend is unhealthy. Inspect the existing failure window manually, without changing services:

```bash
source .venv/bin/activate
docker compose -f storage/compose.yaml logs --no-color --since=15m seaweedfs | python -m storage.diagnose_s3 --scan-logs
docker compose -f storage/compose.yaml exec -T seaweedfs df -h /data
docker inspect --format '{{.State.Status}} OOMKilled={{.State.OOMKilled}} RestartCount={{.RestartCount}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
```

Widen the log time range if the failed upload is older; no upload retry is needed to scan retained logs. The scanner emits marker counts, never raw log lines or credentials. Share those counts and the storage/container-state output. A generic 500 alone cannot establish the exact failure. Zero marker counts are also inconclusive.

| Marker / observation | Next investigation |
| --- | --- |
| `assign volume`, `failed to find writable volumes`, `no free volumes left` | Master/volume topology, occupied volume slots, collection placement and writable capacity |
| `no space left on device` | Actual `/data` filesystem capacity; host repository free space is not a measurement of the Docker volume |
| `permission denied` | Object-store data/metadata filesystem access; distinguish this from S3 `AccessDenied` |
| `connection refused`, `deadline exceeded` | S3-to-filer/master/volume reachability or resource pressure |
| `checksum`, signature or body errors | Investigate the exact request and supported SDK/server behavior without publishing signed headers |
| OOM/restarts | Check resource limits and failure times before altering capacity or retrying |

**User-supplied evidence (2026-11-15):** topology reported `volume:2/2`, `free:0`, two small non-read-only volumes in the default collection, 28.9 GB free on `/data`, no container restart/OOM kill, and retained logs counted `failed to find writable volumes`, `no writable volumes`, `no free volumes left`, `assign volume` and `chunked upload failed`. Together these establish an allocation failure with exhausted slots, not an S3 permission diagnosis. The earlier short log window omitted those messages. Blank collection names and two occupied slots alone would not have established the cause.

The candidate profile now raises `-volume.max` from **2 to 32**, retaining `-master.volumeSizeLimitMB=64`. This is initial local-fixture headroom, not a measured long-term capacity target. SeaweedFS can grow volumes in batches (the pinned default for one-copy growth is seven); a two-slot cap is too restrictive. Thirty-two slots allow room for multiple allocation groups without changing authentication, collection routing or the 64 MB per-volume threshold. Multiplying those settings gives a nominal scale around 2 GiB, **not** a reservation or hard disk/RAM quota: metadata, overshoot, staging and other storage also consume resources. Monitor actual `/data` usage, volume occupancy and memory as fixtures grow. See the [pinned growth strategy](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/topology/volume_growth.go).

Stop/finish application writers before recreating this service. Apply the changed argument manually; an ordinary container restart does not apply edited Compose arguments:

```bash
# Load existing settings without printing them; do not overwrite the identity file.
set -a
. .local-data/m04.env
set +a
docker compose -f storage/compose.yaml up -d --no-deps --force-recreate seaweedfs
# After the service is ready, inspect actual master/volume topology:
printf 'volume.list\n' | docker compose -f storage/compose.yaml exec -T seaweedfs weed shell -master=localhost:9333 -filer=localhost:8888
```

The maximum should now report **32** with available allocation capacity; it need not allocate 32 volumes immediately. Existing volume IDs/data must remain present. This preserves the named data volume and PostgreSQL service. Never run `down -v`, delete volumes/collections, regenerate credentials or remove control progress to repair this incident. The agent did not execute these service operations. Post-change object writes/registration still require user verification. See [pinned server flag definitions](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/server.go) and [S3 upload/volume assignment path](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/s3api_object_handlers_put.go).

An offline `before-send` interception using the installed boto3/botocore 1.40.61, the project's client settings, an HTTP endpoint and a small file-like fixture observed `x-amz-sdk-checksum-algorithm: CRC32`, a Content-Length and no `aws-chunked` Content-Encoding/transfer trailer. No network request was sent. This does not reproduce the user's payload/environment, prove endpoint compatibility, or justify changing checksum settings solely from this traceback. Preserve remote SHA-256 verification and conditional creation.

After the confirmed backend issue is corrected manually, retry only the affected source with `python -m storage promote --root .local-data --version FILE_VERSION_ID`. Select the inspected source-version ID from `python -m storage inspect sources`; do not guess it or rewrite progress. Successful recovery must reach `REGISTERED` with verified remote hashes. B01/C02/C06 remain unproven by log scans or offline tests.

## JVM bridge and Spark

Before building the bridge or starting Spark 4.1.3, select the existing **JDK 17** in the same terminal. The system default can remain Java 8. Run this after activating the project environment/loading local settings:

```bash
source .venv/bin/activate
# Use the root of your existing JDK 17 installation, not its bin directory.
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
hash -r
command -v java javac jar
java -version
javac -version
jar --version
python -c 'from storage.config import check_java_home; check_java_home()'
```

If your downloaded JDK is elsewhere, replace only the `JAVA_HOME` path. All three tools must resolve to that JDK and report version 17; a JRE alone cannot compile the bridge. The detailed runtime pin in `runtime-versions.json` still applies: Spark's post-startup guard checks the exact Java runtime, not only its major version.

These exports affect this shell and its child processes only; they do not change system Java, alternatives or shell startup files. Repeat them in each new terminal used for bridge/Spark work. The builder uses `JAVA_HOME/bin/javac` and `JAVA_HOME/bin/jar`; Spark's launcher also uses `JAVA_HOME`, so updating PATH alone is insufficient when it still points at Java 8. Restart an already-running Spark driver or notebook kernel after switching JDKs; exports cannot replace its running JVM.

The supported Iceberg `CommitMetadata` wrapper must be on Spark's classpath. `python -m storage.build` is now **compile-only**: it never downloads JARs, Spark or Java. This intentional setup change prevents implicit downloads; storage CLI commands/options are unchanged. Reuse a matching local `iceberg-spark-runtime-4.1_2.13-1.12.0.jar` (for example from an already populated Spark dependency cache), then supply its publisher checksum:

```bash
python -m storage.build --help
# Substitute an existing file and its independently obtained publisher digest:
python -m storage.build --iceberg-jar .local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar --sha256 3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Without arguments the builder searches its versioned build directory and installed PySpark JAR directory for that exact filename. An adjacent `<jar>.sha256` can supply the publisher checksum instead of `--sha256`. Missing artifacts/checksums fail explicitly; acquisition remains a separate manual prerequisite. The official artifact location follows `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` in [Maven Central](https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/). A matching checksum verifies bytes against the supplied reference; retain how that reference was obtained.

Only the Iceberg runtime is needed to compile the bridge against installed Spark. The AWS bundle and PostgreSQL JDBC driver are execution dependencies, not bridge compilation dependencies. Build output and local source-JAR/bridge SHA-256 evidence go into `.local-data/m04-build/<profile>/artifacts.json`. The Java helper only wraps actual SQL execution with Iceberg's metadata API. Rebuild it when runtime pins change.

Spark's `spark.jars.packages` still resolves all three execution coordinates, potentially using Maven when its cache is empty; running a Spark workflow is not an offline dependency preparation step. Prepopulate approved caches manually for offline runs and record the resolved classpath/checksums. This audit does not invoke the resolver, compile the bridge or start Spark. No passing C07/C08 claim follows from source review.

Initially use `local[1]`, two shuffle partitions and configured disk-backed scratch. Ensure the scratch filesystem is not tmpfs. Do not use swap as the memory budget. Archive parsing is an executor `mapPartitions` function with one bounded compressed archive spool at a time; it does not collect all source rows on the driver. Configure the same interpreter and package distribution (`--py-files`/installed package) on future executors. No local absolute data path is stored as the authoritative remote source reference.

## Promote, select and process

Phase 1 remains the landing/downloader. M04 imports its completed registrations and reproduces acquisition states with `acquisition_origin=verified Phase 1 landing import`; M04 does not replace its downloader. `DOWNLOADING` in that import records the existing local acquisition evidence, not a new HTTP transfer. Source transition history/errors remain in SQL.

```bash
python -m storage promote --root .local-data
python -m storage inspect sources
python -m storage freeze history_001 --versions VERSION_ID_1 VERSION_ID_2
python -m storage inspect batches
python -m storage ingest history_001
python -m storage inspect operations
python -m storage inspect heads
```

Replace example IDs with inspected identities. Freeze pins exact selected versions, parser/policy versions and source-code digest. The explicit-source selection does not imply that all quarter-hour slots/feeds are complete; baseline/window coverage is not inferred from it. Use Phase 1 discovery reports to audit missing slots. Reusing a batch with changed sources/code fails. The same frozen batch/namespace reuses its operation; new input needs another batch. Raw bytes and manifest timestamps are never rewritten during retries. Refactoring changes the pinned source artifact digest: use the old revision for existing frozen batches or freeze a new batch; never rewrite an old manifest to bypass the check. The shared root dependency file is included in the artifact digest.

Silver tables are `observations`, `quarantine`, `events`, `mentions`, `gkg`. Observations provide source-row provenance and retained variants; fact rows have `VALID`/`DISPUTED` status. Strict consumers must filter `status='VALID'`. Quarantine retains base64 raw rejects and reasons. Common columns expose typed event/document/observation fields; original source fields retain unprojected data. Action-country codes retain the upstream code system; an ISO crosswalk is not fabricated. The global source-observation relation drives canonical resolution across all dates/feeds. Full relation scans prioritize a correctness reference over performance.

Bounded ingestion and future normalized Kafka inputs share `storage.normalize.normalize` and the canonical schema. M04 implements no Kafka consumer or streaming checkpoint. Schema evolution uses explicit Iceberg ALTER statements under the owner; changes to policy/meaning require new batch/code and a reviewed rebuild.

## Durable publication

Pre-create the three dataset topics using existing Phase 1 instructions. Select the Bronze role and use the M04 entry point:

```bash
python -m storage publish VERSION_ID --epoch local_cluster_001 --bootstrap-servers localhost:9092 --topic-prefix gdelt --rate 100
python -m storage inspect publications
```

`M04_REQUIRE_DURABLE=1` in the storage profile makes the old local `publish_archive` boundary refuse publication. Standalone Phase 1 commands without this flag retain their documented local-only behavior for backwards compatibility and tests. Production/durable work must load this profile and use `storage publish`; local checkpoints never prove remote registration.

Each completed record stores the source, parser output digest/counts, destination epoch/incarnation, contiguous cursor, first offsets and exclusive barriers. Queue acceptance never advances progress. Partial failures retain the cursor; unresolved/timeout attempts require operator inspection, stopped-owner release and a new recovery epoch. Crash after acknowledgement but before SQL is intentionally blocked from completing that same uncertain publication. New epochs may duplicate records; canonical identity absorbs them. A metadata/log retention check refuses skipping expired/truncated completed progress. Managed epoch changes are required after topic recreation/restoration, especially when the client lacks topic IDs. There is no downstream processing proof in M04.

## Rebuild and fail-closed recovery

Rebuild directly from the same durable frozen batch into an isolated namespace:

```bash
python -m storage rebuild history_001 --candidate-namespace silver_rebuild_001
python -m storage inspect heads
```

Validate counts, schema, provenance and logical row equality against the same pinned input reference before cutover. The rebuild keeps old canonical tables. To select the reviewed head:

```bash
python -m storage activate-rebuild silver_rebuild_001 --expected-operation NONE
```

Use the current `active-silver` operation instead of `NONE` after the first activation. The command performs a conditional application-pointer update; no multi-table Iceberg transaction is assumed. Set `M04_NAMESPACE` to the selected namespace for subsequent writes and use its recorded snapshot vector for readers. Selection/cutover is not a substitute for numerical rebuild comparison.

After an interrupted driver/publisher, inspect `owners` and `operations`. First establish externally that the old process and write tasks have stopped. Then:

```bash
python -m storage release-owner canonical OWNER_TOKEN --previous-owner-stopped
python -m storage ingest history_001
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

Dependency and local worker checks (no PostgreSQL, S3 or Kafka required):

```bash
python -m pip check
python -m unittest discover -s tests -v
SPARK_LOCAL_IP=127.0.0.1 RUN_M04_SPARK_SMOKE=1 python -m unittest discover -s tests -p test_storage_runtime.py -v
```

The opt-in smoke test runs Spark `local[1]` with 512 MiB driver/executor heap settings, two shuffle partitions and project disk-backed scratch. It exercises Python worker serialization, canonical normalization, explicit Silver schema, UTC timestamp, null and array handling. It does not access remote ZIPs or prove JDBC/Iceberg commits. Java bridge compilation is a separate check above. `spark.sql.session.timeZone=UTC` is enforced; run application processes in UTC (`TZ=UTC`) for consistent Python datetime conversion. Record actual JVM/process memory separately from configured heap sizes.

For C01/C03/C04/C07/C08 select OWNER S3/catalog credentials and a fresh disposable `M04_NAMESPACE` for each case. The harness intentionally refuses to overwrite existing fixture tables. Examples:

```bash
M04_NAMESPACE=m04_c01 python -m storage.acceptance --case C01 --output .local-data/c01.json
M04_NAMESPACE=m04_c03 python -m storage.acceptance --case C03 --output .local-data/c03.json
M04_NAMESPACE=m04_c04 python -m storage.acceptance --case C04 --output .local-data/c04.json
M04_NAMESPACE=m04_c07 python -m storage.acceptance --case C07 --output .local-data/c07.json
M04_NAMESPACE=m04_c08 python -m storage.acceptance --case C08 --output .local-data/c08.json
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

### Evidence for this diagnostic change

Local inspection and the default diagnostic ran without connecting to S3. The agent did not run `--probe`, create buckets, apply policies, operate infrastructure or modify generated configuration/credentials. `.venv/bin/python -m unittest discover -s tests -p test_storage_s3_diagnostics.py -v` passed 3 offline tests for credential mismatch detection, mutation gating and secret-safe error/log output. `.venv/bin/python -m unittest discover -s tests -v` passed 76 total tests (70 executed, 6 skipped); raw output is retained in `.local-data/m04-s3-diagnostic-tests-20261115T104213187114Z.log`. Targeted Python compilation, diagnostic `--help`, local documentation link targets and `git diff --check` passed. These are not S3 authorization results; the CreateBucket incident and C06 remain unverified/blocked pending the manual probes.
