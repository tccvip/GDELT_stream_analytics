# M04 validation and evidence

**Retested 2026-11-12 at 10:55 UTC — M04 remains an unvalidated implementation draft.** Source code, offline tests and draft manual setup/acceptance procedures are present. The user confirmed PostgreSQL and S3 services are **not running** and requested manual instructions. The coding agent did not operate infrastructure, install system packages or change permissions. SeaweedFS remains a candidate, not an adopted production dependency. M05/M06 were not implemented.

## Status meanings

- **PASS:** the named test/procedure actually ran and its declared expected results matched.
- **FAIL:** an executed test did not meet its declared expectation; retain failure evidence even after correction.
- **NOT RUN:** no execution evidence exists for that test/procedure.
- **BLOCKED:** prerequisites prevent executing/completing the criterion. Passing an offline subtest does not promote a service criterion to PASS.

## Read this first

**There is no working-stack acceptance evidence yet.** The coding agent has not run a real S3 upload, PostgreSQL transaction, Spark job, Iceberg commit, durable publication or remote historical rebuild. Earlier wording such as “implemented” describes source code that was written; it must not be read as evidence those workflows work.

What is verified: offline tests, Python syntax, CLI argument discovery, deterministic manifest bytes/hash and local parsing of a retained real archive. What is unverified: the Java bridge, SQL grants, candidate container profile, backend policy, dependency combination and every service-dependent acceptance criterion below. Runtime pins are selections for testing, not a proven compatible stack.

## Fresh retest results

The retained machine-readable evidence is `.local-data/m04-retest/results.json`; it records exact argument vectors, exit codes, durations, Python version and installed dependencies. Per-command stdout/stderr is retained in `final-01.log` through `final-06.log` in the same directory. These generated files are ignored by Git; this document records their results for reviewers.

| Exact command / procedure | Observed result | What it establishes |
| --- | --- | --- |
| `python3 -m unittest discover -s tests -p test_storage.py -v` | PASS: 16 tests, 0 failures | Offline tests using in-memory control/S3 doubles and mocked snapshot boundaries |
| `python3 -m unittest discover -s tests -v` | PASS: 61 total, 5 skipped, 56 executed | Existing local regression tests plus M04 offline tests; skipped broker/live-source tests are not passes |
| `python3 -m compileall -q ingestion storage tests` | PASS: exit 0 | Python compilation only; no Java/SQL/Spark validation |
| `python3 -m storage --help` | PASS: exit 0 | CLI argument parsing without service connections |
| `python3 -m storage.acceptance --help` | PASS: exit 0 | Acceptance CLI argument parsing, not execution of its cases |
| `git diff --check` | PASS: exit 0 | Tracked diff whitespace check |
| `sha256sum` of literal manifest fixture | PASS: expected hash below | Independent command confirms exact fixture bytes/hash |
| `sha256sum` of retained Events ZIP, then local archive validation/normalization | PASS: expected hash, 2,591 accepted, 0 rejected | Original local bytes and pure parsing only; neither B01 nor S01 |

### Defect reproduced and fixed during this retest

`test_freeze_retry_returns_reconciled_ready_state` uses in-memory object/control doubles to simulate an upload/receipt recovery boundary: a manifest exists while the control record still says `PLANNED`. Before the fix, recovery updated that control record to `READY` but returned the old `PLANNED` dictionary. This reproduced an application return-value bug; it did not exercise a real PostgreSQL transaction. The added test failed exactly on that returned state. `Bronze._freeze` now reloads the reconciled control record before returning. The final 16/61-test runs include this regression.

Failing evidence is retained in `.local-data/m04-retest/before-recovery-fix.log`; final passing evidence is in `final-01.log` and `final-02.log`. The before-fix failure is not hidden or counted as a final pass. Earlier development also corrected a wrong literal hash and a string/Path mismatch; those were coding errors, not successful integration results.

### Independent data checks

`data-checks.json` in the retest directory records the timestamp, archive path/member and counts. The exact UTF-8 manifest fixture is `{"a":1,"b":"x"}` followed by LF. Its SHA-256, independently checked with `sha256sum`, is `2ab52f950a71d1e5f94d20b173018ba634a1eea2e9ea6803af994a20158fc247`.

The retained real HTTP archive is `20261106000000.export.CSV.zip`, member `20261106000000.export.CSV`, SHA-256 `4965bd64019cbc1198564a6444dfd2533b8592c1c2fcab5635b704036b164495`. The local probe verified the archive hash and applied M04 normalization row by row, yielding 2,591 accepted and zero rejected. It did not upload bytes, access a catalog or write Silver.

### Prerequisites actually inspected

| Component | Current tested interpreter/environment |
| --- | --- |
| Python | 3.14.4; candidate Spark profile instead requires 3.11.14 |
| `confluent-kafka` | Installed: 2.16.1; no real broker used in this retest |
| `pyspark` | NOT INSTALLED |
| `boto3` / `botocore` | NOT INSTALLED |
| `psycopg` | NOT INSTALLED |
| PostgreSQL / S3 services | User confirmed not running; agent did not operate them |
| JVM bridge | NOT COMPILED; no runtime evidence |

No dependencies were installed during the retest. No Docker, Compose, Kubernetes, sudo or service start/stop commands ran.

## Mandatory criterion status

All service-dependent cases currently lack actual snapshot IDs/logs/remote hashes. Do not populate them from examples. [Operations](operations.md) defines credentials, setup, exact harness commands and multi-phase manual procedures. Run each case in a fresh disposable namespace and retain its JSON output plus logs.

| Criterion | Status | Test/procedure prepared | Evidence still required |
| --- | --- | --- | --- |
| C01 catalog lifecycle | BLOCKED | `storage.acceptance --case C01`; writes and launches a fresh application/JVM process to reopen | Actual catalog/table UUID, location/schema/rows and fresh-process log |
| C02 object semantics | BLOCKED | `--case C02` with admin test-bucket identity, plus C05 restart procedure | PUT/HEAD/GET/range/LIST/DELETE, multipart complete/abort, hashes and restart persistence |
| C03 mutations | BLOCKED | `--case C03`: `{1:A,2:B}` → repeated `{2:B2,3:C}` MERGE → delete 1 | Final `{2:B2,3:C}`, snapshots and repeat count evidence |
| C04 evolution | BLOCKED | `--case C04`: old/current snapshot, nullable field, UTC/string/array fixture | Executed round trips and old snapshot reads |
| C05 restart/restore | BLOCKED | `--case C05 --phase before/after`; manual quiesced backup, service restart, disposable metadata/object restore | Separate restart, metadata restore, object restore and mismatch evidence; harness alone cannot attest operator actions |
| C06 permissions | BLOCKED | `--case C06 --version SYNTHETIC_DISPOSABLE_VERSION`; separate role DSNs/keys, plus managed-job positive tests | Actual denies and positive grants; conditional-create/bucket principal mapping; driver/executor distinction |
| C07 write metadata | BLOCKED | `--case C07`: actual append/MERGE/delete wrapped by Java CommitMetadata | Per-operation/table-step/input snapshot summaries on chosen runtime |
| C08 unknown commit | BLOCKED | `--case C08` plus canonical operation lost-receipt test; no Kafka involved | Actual snapshot-based reconstruction or explicit unresolved state, without blindly repeating append |
| C09 ZIP objects | BLOCKED | `--case C09 --version REAL_VERSION` and S01 source-row checks | Remote checksum/member plus parsed row provenance in Silver |
| B01 real promotion | BLOCKED | `storage promote`, `--case B01 --version REAL_VERSION` | Registered SQL state and remote byte/hash comparison for real source |
| B02 durable handoff | BLOCKED | `--case B02`: real SQL/S3 registration-boundary fault and publisher eligibility rejection; offline rejection PASS | Actual SQL/S3 fault boundary and no premature publisher access |
| S01 canonical real ingestion | BLOCKED | `--case S01 --batch BATCH --expected-accepted N --expected-rejected R` in fresh namespace | Explicit schema, independent counts, quality/provenance and global business-key checks |
| S02 historical rebuild | BLOCKED | `storage rebuild` then `--case S02 --reference-namespace REF` with same batch/count flags | Isolated-table row equality and idempotency from remote Bronze, no Kafka source |
| S03 invalid/empty | BLOCKED | `--case S03`: actual uploaded empty/malformed/header/missing/corrupt fixtures and canonical quarantine checks; offline classification PASS | Durable error/quarantine/counts, valid-empty completion versus missing/header/corrupt source |
| R01 interruption | BLOCKED | Offline state/receipt faults PASS; repeat at SQL/Iceberg service boundaries | Actual operations/receipts/owner tokens/snapshot reconciliation and stopped-owner evidence |
| R02 progress | BLOCKED | `storage inspect` and `--case R02` | Populated states, transition/error histories, counts and pending/failed/unresolved operations |

## Runtime and resource evidence

Selected exact pins and upstream/license references are in [runtime-versions.json](../runtime-versions.json) and [requirements.txt](../requirements.txt). Image digests and downloaded JAR hashes are **NOT RUN**, not fabricated. The builder records JAR hashes after successful download/verification; the user records image digests before validation.

Observed host inspection: Python 3.14.4, OpenJDK `17.0.20.1+1-1-26.04-Ubuntu`, no `spark-submit`, existing venv has only confluent-kafka/pip. `free -h` reported 6.6 GiB total and approximately 3.3 GiB available RAM, 7.6 GiB swap; `df -h .` reported approximately 35 GiB free. These are transient observations, not the M04 processing budget. Python 3.11.14/Spark profile installation, JVM/service RSS, spill, object allocation, restoration cost and runtime limits remain unmeasured.

## Known limitations and follow-up

1. No end-to-end service result exists; M04's definition of done is not met until blocked criteria are executed and defects addressed. No scalability, production readiness or end-to-end exactly-once guarantee is claimed.
2. SeaweedFS bucket principal/conditional-create policy semantics and candidate Compose flags must pass actual startup/C02/C06 tests; if incompatible, report evidence and review the smallest supported alternative. Do not bypass the policy with administrative credentials.
3. Spark SQL/JVM metadata bridge, physical JDBC permissions and artifact checksums are implemented/prepared but uncompiled/unexecuted in this environment.
4. The canonical reference recomputes full dataset relations and conservatively invalidates all dependent analytics. Exact dirty-window optimization is not implemented. No snapshot expiry is enabled; protect old evidence before future maintenance.
5. Unprojected nested GKG source fields remain lossless strings; no ISO country crosswalk, entity resolution or implicit source-conflict precedence is introduced. Source-version resolution requires an isolated rebuild; canonical payload disputes remain visible and excluded from strict analytics.
6. M04 imports completed Phase 1 landing registrations. It records acquisition history but does not replace the downloader or continuously mirror discoveries before import. Standalone legacy publication remains local-only unless `M04_REQUIRE_DURABLE=1` is loaded; the durable profile enforces the M04 entry point.
7. Querying current physical fact tables can expose a partially finished multi-table operation. Consumers must use the complete `heads` snapshot vector and reject unresolved operations; no multi-table Iceberg atomicity is claimed.
8. Restore objectives/durations and automatic failover remain unselected. Persistent owner markers require confirmation that old processes/tasks stopped; an advisory lock alone is not fencing.

Next action: follow manual setup and permission gates, compile the bridge, run C01–C09, then real-source B/S/R cases, recording independent expected counts and all failures. Fix observed incompatibilities before adopting the backend or starting M05/M06.
