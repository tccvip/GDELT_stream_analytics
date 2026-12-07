# A1 image build and runtime qualification — 2026-12-04

Assessment: **QUALIFIED WITH LIMITATIONS**. This record concerns the packaged image/runtime only;
it does not qualify A2, service integration, Kubernetes or multi-node execution.
The owner explicitly authorized safe A1 builds/tests and approval requests for
Docker/network access. No commit, push or deployment is authorized.

## Environment and evidence

Evidence root **R**: `.local-data/deployment/a1-qualification-20261204/` (ignored).
`execute.py` preserves exact argv, working directory, UTC start/end, duration,
exit code and raw log in `<label>-command.json` / `<label>.log`. Input retrieval
records contain upstream URLs, hashes and retained metadata. Large files/logs
are not duplicated in this report.

Host: Ubuntu 26.04, Linux/amd64. Docker client/server 29.9.0, buildx 0.38.0;
full versions in `docker-version.log`. Initial unprivileged daemon access failed;
approved escalation provided access. There were approximately 13 GiB free on
the shared filesystem initially; free space was monitored. No existing image,
container, volume, dataset, checkpoint or serving release was removed or rebound.

## Frozen build inputs

| Input | Verified identity / evidence |
|---|---|
| Official Ubuntu amd64 image | `ubuntu:26.04@sha256:59ece4bf6b7ecc5850550e13c2703fd252715fa4b0108bddb402651f68274c4c`; platform descriptor selected from official registry index; direct manifest bytes hash to that digest. `base-image-resolution.json`, `ubuntu-amd64.raw.json`, `pull-base-command.json` |
| Dated APT source | `https://snapshot.ubuntu.com/ubuntu/20261203T000000Z/`; explicit suite/component sources. The earlier `20261129T000000Z` probe failed. No live-version fallback adopted. |
| Ubuntu signature | `gpgv` verified the retained InRelease against Ubuntu archive key `F6ECB3762474EDA9D21B7022871920D1991BC93C`; signed InRelease SHA-256 `45f95ce276cdba3e41870516a130e03c58b8b7a79e9546b0efe9e526d255740c`. `apt-signature-command.json` |
| Python source | 3.14.4; official source SHA-256 `d923c51303e38e249136fc1bdf3568d56ecb03214efdef48516176d3d7faaef8`; downloaded bytes match the existing pin. `python-source.json` |
| Exact JDK | Both retained Launchpad build 33884705 DEBs match the SHA-256 values in the [packaging guide](../operations/deployment_packaging.md); runtime pin unchanged. `resolved-inputs-v4.json` |
| Bootstrap public roots | Ubuntu `ca-certificates` 20260223, SHA-256 `f7025ab9b24cd73215510931037b02d6960d89584d0d00afba81851abdbe6ef1`, verified against the selected snapshot's signed package index. Index fetched from official archive only after matching the frozen signed SHA-256. DEB fetched from the snapshot. `ca-bootstrap-input.json` |
| Runtime wheels | Twelve exact downloaded distributions match their public PyPI release SHA-256 values. `verified-downloads.json`; no host environment upgrade. |
| PySpark wheel | 4.1.3 built offline from official source SHA-256 `b600238e771e45618a58beaf9d63cfd9aa06f61ce193244cedf890a04a4409f7`; resulting wheel SHA-256 `cc45370d2fc5319d88d4c46666c7c8162db4c75d7c385d66053f9dc77ed130c2`. `build-pyspark-wheel-command.json` |
| Isolated wheel builder | Host Python 3.14.4 / pip 25.1.1; setuptools 80.9.0, wheel 0.45.1, packaging 25.0 installed only into R's builder directory, with upstream wheel hashes verified; no dependency download during PySpark wheel build. `install-builder-command.json`, `resolved-inputs-v4.json` |
| Connector closure | Fifteen cached JARs and their resolution copies match Maven Central SHA-256 or a SHA-256 of the exact upstream byte stream when no sidecar exists. `verified-jars.json`, `verify-jars-v2-command.json` |
| Processing artifact | `661a40789feba11b1bd59e062863a5cbd3ebd2c8a927bf2118edbb2cde7bea73`; runtime/application pins and processing contracts unchanged. |
| Source revision / context | Git HEAD `d6d092d9dfc6e017af96612df25764d231c39f86` plus manifest-listed uncommitted A1 source. Context-v4 manifest SHA-256 `f60e3160fd0b0cc70c08d24f72171f08a0f9a3a37c9d903e94e90dddb7c8dc50`; every context file checksum verified. Full revision/files in `context-v4/build-manifest.json`. |

The small versioned [qualified-input manifest](../../deployment/images/a1-qualified-inputs.json)
records upstream wheel/JAR URLs and hashes, source/builder identities and image
digests. `image-os-download-plan.txt` preserves exact OS package URLs and SHA-256
selected by the frozen signed indexes. Payloads may come from the official Ubuntu
archive only if they match those hashes; installation then uses `--no-download`.
Backports, restricted and multiverse are unnecessary for this build profile.

The wheel/cache inputs are build artifacts, not host environments mounted into
containers. The context excludes host `.venv`, `.local-data`, private `.env`,
Compose credentials and host Git configuration. Image-local `.local-data` is
created by bridge compilation and compatibility links; it is not host data.

## Execution and findings

1. Inspected implementation, runtime pins, dependency inputs, daemon/buildx access
   and disk availability. Resolved base registry manifests and verified source
   metadata before downloading large inputs.
2. Downloaded the pinned runtime wheels and verified their upstream hashes;
   built only PySpark's wheel using isolated fixed builder versions. Retained
   original input archives, wheels, public metadata and checksums.
3. Verified the complete existing Maven closure. The first evidence helper
   omitted Ivy's `bundles/` directory and correctly refused its inventory count;
   the second helper includes it. This is a verification-helper correction, not
   a native application defect.
4. Prepared immutable context-v1 and ran `build-image-v1`. It failed during APT
   setup: the minimal base had no usable HTTPS trust roots. APT tolerated failed
   index requests before the subsequent missing-package failure. No image was
   qualified and the failed context/log remain preserved.
5. Corrected A1 packaging only: require a trusted bootstrap CA DEB/hash, extract
   public roots temporarily, set explicit dated HTTPS repository URLs and make
   APT index errors fatal. TLS hostname/chain checks and Ubuntu signatures remain
   enabled. Added regression coverage for CA checksum/symlink rejection and
   rendered repository/security options. Thirteen packaging tests pass; seven
   existing runtime tests pass and one opt-in native test is skipped.
6. Context-v2 reached verified HTTPS indexes but encountered terminal snapshot
   HTTP 503 package errors. Only that uniquely tagged build client was interrupted
   (exit 130); no daemon or service was stopped. This was an infrastructure failure.
7. A network-disabled native APT probe verified SHA-256 output from the signed
   indexes. The new `fetch-apt.sh` downloads only those selected packages from the
   official archive, checks SHA-256, falls back to the same snapshot/hash if needed,
   then installs offline. It rejects weak hashes, changed snapshot URLs and unsafe
   filenames. Context-v3 passed downloads but exposed an offline APT/local-DEB
   integration defect: local JDK archives also needed staging in APT's archive
   cache. An inert native fixture reproduced failure without staging (exit 100)
   and success with staging (exit 0). The minimal cache-staging fix changes no JDK bytes.
8. Context-v4 built successfully, including bridge compilation and 16 Python task
   partitions under BuildKit `RUN --network=none`. Build duration was 658.21 seconds,
   an execution diagnostic, not a performance result. `build-image-v4-command.json`
   records exit 0. Fresh-container fingerprint verification and host isolation pass.
9. A fresh `docker run --network none` Spark launch initially failed hostname
   resolution before gateway startup. Repeating that local smoke with public
   `SPARK_LOCAL_IP=127.0.0.1` passed all 16 partitions using two Python worker PIDs
   (204/206), distinct from the driver. No image patch, external networking or
   guard relaxation was used. Keep this local-only setting out of distributed
   driver defaults. Both the failed and successful logs remain.

Only duplicate dependency copies from failed contexts v1–v3 were removed after
hash comparison with retained context-v4. Sources/manifests/logs and all unique
inputs remain. `context_input_copies.py restore` reconstructs the failed contexts'
input trees; their `INPUTS_RECONSTRUCTION.json` files document this cleanup.
No existing project dataset or checkpoint was cleaned. `checksums.json` indexes
the retained command/source/evidence records.

## Exact build/test entry points

Run at repository root. Complete input arguments and command results are retained
in the named `*-command.json` files; the runner does not record private env files.

```bash
.venv/bin/python -B -m deployment.package prepare \
  --base-image ubuntu:26.04@sha256:59ece4bf6b7ecc5850550e13c2703fd252715fa4b0108bddb402651f68274c4c \
  --apt-snapshot 20261203T000000Z \
  --python-source .local-data/deployment/a1-qualification-20261204/Python-3.14.4.tar.xz \
  --jdk-directory .local-data/audits/native-unblock-20261129 \
  --wheelhouse .local-data/deployment/a1-qualification-20261204/wheels \
  --ivy .local-data/phase3/ivy \
  --ca-certificates-deb .local-data/deployment/a1-qualification-20261204/ca-certificates.deb \
  --ca-certificates-sha256 f7025ab9b24cd73215510931037b02d6960d89584d0d00afba81851abdbe6ef1 \
  --output .local-data/deployment/a1-qualification-20261204/context-v4

DOCKER_BUILDKIT=1 docker build --progress=plain --platform linux/amd64 \
  --tag gdelt-application:a1-qualification-20261204-v4 \
  --iidfile .local-data/deployment/a1-qualification-20261204/image-v4.id \
  .local-data/deployment/a1-qualification-20261204/context-v4

.venv/bin/python -B .local-data/deployment/a1-qualification-20261204/qualify_image.py \
  .local-data/deployment/a1-qualification-20261204/image-v4.id
# The initial harness retained a failed no-network hostname launch. Finish with:
.venv/bin/python -B .local-data/deployment/a1-qualification-20261204/finish_qualification.py
```

The original commands used `R/execute.py` for output/status retention. Repeating
preparation requires a new output path; never overwrite the frozen contexts.

## Qualification matrix

| Check | Expected | Observed |
|---|---|---|
| Build input provenance/integrity | Exact signed/checksummed inputs and complete connector closure | PASS as above |
| Local regressions | New packaging guards and existing runtime guards pass | PASS: 13 + 7 tests; 1 opt-in native test skipped; final regression command/log pairs retained |
| Native image build | Exact runtime installed, bridge compiled, build-time network-disabled Spark probe passes | PASS, `build-image-v4.log`: 16 partitions, guarded live Spark/JVM, required connector classes load |
| Fresh image fingerprint | Same source, Python/JVM/Scala/package versions and JAR/bridge hashes | PASS, `fresh-default-verify-command.json`; 327 fingerprinted files, including 302 JARs |
| Fresh Python worker | Actual project/boto3/pyspark imports in packaged Python task | PASS with explicit local loopback: 16 partitions, two worker PIDs; `fresh-python-worker-result.json` |
| Host isolation | Non-root image, no application mounts/credentials, network disabled | PASS, `host-isolation.json`: UID 10001, `/opt/python`, packaged module paths, loopback-only interface, no `.venv`/private `.env` or injected service credentials |
| Driver/worker image identities | Both role tags identify the same immutable runtime image | PASS, `inspect-driver.log` / `inspect-worker.log`; both resolve to the index below |

## Qualified image and runtime

| Identity | Actual value |
|---|---|
| Local image/index ID | `sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8` |
| amd64 platform manifest | `sha256:30298bc05d006dca97d0efeebe28fa86523e657856667a2a4c5def5c8e755826` |
| Image configuration | `sha256:18b1632c679fb83772dce30dd17296a5f237c4be5f99b8a156ab43fde47cca07` |
| Driver alias | `gdelt-driver:a1-qualification-20261204` |
| Worker alias | `gdelt-worker:a1-qualification-20261204` |
| Docker-reported size | 4,266,729,881 bytes; one shared image, not two separate copies |
| Python / JVM / Scala / Spark | 3.14.4 / `17.0.21.0.3+1-1-26.04.1-Ubuntu` / 2.13.17 / 4.1.3 |
| Other Python distributions | All 13 match exact requirements, including boto3 1.40.61, psycopg and psycopg-binary 3.2.13, confluent-kafka 2.16.1 and Py4J 0.10.9.9; full inventory in `image-runtime.json` |
| Bridge SHA-256 | `ccf38a253097d8e191d7ecbc55f9ee86a44f3d70ab1ebe09827c8d8ef1726314` |
| Iceberg runtime 1.12.0 SHA-256 | `3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82` |
| Iceberg AWS bundle 1.12.0 SHA-256 | `dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957` |
| PostgreSQL JDBC 42.7.8 SHA-256 | `2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7` |
| Spark Kafka 4.1.3 SHA-256 | `cb31ffd9c8f5527dba061db8af671d295562092e4f3f5ff42fc249fab8a8fde6` |

Fresh smoke entry point, equivalent to the recorded payload-exporting Python
wrapper in `fresh-python-worker-probe-loopback-command.json`:

```bash
docker run --rm --network none --env SPARK_LOCAL_IP=127.0.0.1 \
  gdelt-driver:a1-qualification-20261204 \
  python -m deployment.runtime probe --master 'local[2]' --ivy /opt/ivy \
  --output /work/fresh-probe.json
```

`qualification-result.json` records **QUALIFIED WITH LIMITATIONS**. No user action
is needed to close this local A1 image gate. Rebuilding needs reachable signed
snapshot indexes and the retained verified inputs; public metadata availability
remains an external dependency. The image retains build tools/cache and is not
size-optimized. No image has been pushed to a registry.

Remote executor placement, Kubernetes, data-service integration, recovery, E2E
and Phase 6 are outside A1 and remain unqualified by this record. A registry push
is not authorized; local image identity and any registry identity must remain
distinct. Build outputs are reproducible by frozen inputs, not claimed bit-for-bit
deterministic OCI images.

## C4 source integrity and native storage qualification — 2026-12-07

This section extends A1; the record above is unchanged. Procedure and
interpretation: [packaging guide §§ Source integrity, 5](../operations/deployment_packaging.md).

### Why

The previously built Stage A v7 overlay recorded revision `d6d092d` while its
exported bytes were identical to HEAD `e8da1dc` (processing artifact
`8ed97716…`; verified file-by-file against the retained `stage-source.json`). The
recorded revision is bound into Bronze `freeze` and serving identity, so it must
name the code that is actually packaged. Separately, the image had only passed
import/class-loading probes; canonical Silver/Gold writes had only run from the host
`.venv`.

### Implemented and verified offline (no Docker)

| Item | Status | Evidence |
|---|---|---|
| Export refuses modified, staged, untracked, ignored, deleted or non-regular allowlisted source; verifies every copied byte against HEAD blobs; refuses a HEAD move; computes the artifact by executing the exported implementation | **IMPLEMENTED, TESTED LOCALLY** | `tests/test_deployment_packaging.py` against temporary clean clones |
| Overlay frontend `docker/dockerfile:1.7@sha256:a57df69d…dda33e` | **IMPLEMENTED**; digest verified read-only from the registry | `.local-data/deployment/frontend-resolution-20261207/` |
| `check_fresh_storage()` / `initialize_storage()` / `storage_health()` extracted and reused by the deployment initializer and the kit | **IMPLEMENTED, TESTED LOCALLY** | New ordering/region tests; the original HEAD `initialize()` and `health()` and the refactored ones produced **identical** recorded call sequences (SQL text and order) under the same mocks: 48/48 calls per region, 27/27 and 21/21 health calls. `.local-data/deployment/c4-a1-implementation-20261207/{compare.py,output.txt}` |
| `deployment.qualify_storage` kit preparation | **IMPLEMENTED, TESTED LOCALLY** (static) | `tests/test_deployment_storage_qualification.py` |
| Hand-calculated fixture expectations | **TESTED LOCALLY** against real `normalize`, `coverage_rows` and `Gold.compute` (local Spark, no Iceberg/S3) | Opt-in `RUN_M05_SPARK=1`; `kit-m05-spark.log` |

Exact offline commands (repository root; logs in
`.local-data/deployment/c4-a1-implementation-20261207/`):

```bash
env -u RUN_M05_SPARK PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -p 'test_deployment*.py' -v
JAVA_HOME=$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64 RUN_M05_SPARK=1 \
  .venv/bin/python -B -m unittest discover -s tests -p test_deployment_storage_qualification.py -k FixtureAnalytics -v
.venv/bin/python -B -m compileall -q deployment ingestion storage processing serving tests
git diff --check
```

Results: **71 deployment tests passed, 1 opt-in skipped** (previously 44); the
opt-in M05 fixture check **passed**. Related suites re-run unchanged and passing:
ingestion 20, events 11, publication 6, topic IDs 3, checkpoints 3, envelopes 3,
control 2, dispatcher 1, storage runtime 8 (1 skipped), Kafka 4 (4 opt-in
skipped), Gold 8 (1 skipped), coverage 9, repairs 8, storage 20, serving 17
(2 skipped). Compilation, generated-script `bash -n` and diff checks passed.
None of these is native image or storage evidence.

### Native storage gate — **PENDING OWNER EXECUTION**

Requires a clean committed HEAD, then `deployment.qualify_storage prepare` and the
owner-run `run-native.sh`. **No image was built, no container was started, and no
native result exists.** Acceptance (all required for PASS; reported separately
from the clean image build and registry publication):

| Criterion | Required evidence in `result.json` |
|---|---|
| Clean image build | Overlay built from the committed HEAD; image revision = `expected_revision`; `lineage.json` PASS (parent ID and layer prefix unchanged); `reseal`/probe in `build.log` |
| Deployment-equivalent TLS | `pg_stat_ssl` true; PostgreSQL plaintext, untrusted-CA and hostname-mismatch refused; S3 untrusted CA refused; JDBC catalog URI `verify-full` |
| Canonical operations in the image | `bootstrap` via the shared initializer helpers; `register` (6 archives, freeze with the image artifact); `write` (`Silver.ingest` COMPLETE, Gold `ACCEPTED`) |
| Live implementation | Catalog class `org.apache.iceberg.jdbc.JdbcCatalog`; table FileIO `org.apache.iceberg.aws.s3.S3FileIO`; required classes loaded from fingerprinted image JARs (`/opt/ivy/jars`, Spark JARs, `/opt/gdelt` bridge); Python modules under `/opt/python` or `/opt/gdelt`; no mounts over `/opt` |
| Persistence across restart | Restart timestamps changed; new container/session re-read gives identical Silver/Gold counts, logical digests and generation |
| Analytics | Silver counts and Gold values equal the hand-calculated table in the guide |
| Catalog and objects | Pinned tables present in `iceberg_tables`; every metadata file, manifest list and data file exists in SeaweedFS |
| Identity | Revision and processing artifact equal the prepared expectations; runtime fingerprint recorded |

Registry publication: **NOT DONE** (no registry selected or authorized).
