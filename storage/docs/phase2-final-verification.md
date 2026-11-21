# Phase 2 final verification — 2026-11-21

**Conclusion: Phase 2 not yet complete against its original mandatory acceptance criteria.** The practical Bronze → canonical Silver → accepted bounded Gold path passes fresh checks. Remaining original coverage/loss-recovery, bounded correction/dependency/revision and protection/restore criteria are not waived by a working minimum pipeline. This review changes documentation only; it does not authorize M06/Phase 3.

Evidence directory: `.local-data/phase2-final-verification/20261121T105740Z/`. Results below were executed during this review, not copied from earlier reports. PASS means only the stated check passed; BLOCKED includes tests deliberately not executed because they need service intervention, destructive fault injection or unavailable representative inputs. FAIL in the acceptance matrix identifies an unsatisfied original requirement, not an invented execution failure. NOT APPLICABLE identifies an explicit prototype amendment or later-phase work.

## Scope and authoritative sources

- [Original roadmap](../../docs/planning/development_roadmap.md): M04a → M04b → M04c → M05; M06, serving, distributed deployment and scale experiments are later phases.
- [Phase 2 implementation/acceptance plan](implementation-plan.md): C01–C09; M04b acquisition/publication/loss cases; M04c identity/commit/rebuild/protection groups; all seven M05 acceptance groups. These remain original requirements even where minimum implementation was separately authorized.
- [ADR-001](../../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md): Spark hybrid, PostgreSQL control/JDBC catalog, Iceberg and versioned analytical outputs.
- [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md): retain SeaweedFS and use application append-only Bronze. Strict storage-enforced WORM/versioning/anti-deletion qualification is not a prototype gate. Historical C06 remains FAIL / INCOMPLETE.
- [Data contracts](data-contracts.md), [recovery/consistency](recovery-and-consistency.md), [metric catalogue](../../docs/project/business_problem.md#mandatory-analytics-catalogue), [record/time/population contracts](../../docs/data/preliminary_data_model.md), [window rules](../../docs/architecture/window_computation.md).
- Current [M04 runbook](operations.md), [M05 runbook](m05-operations.md), [historical validation](validation.md), CLI/configuration, SQL grants, source code and all tests. Historical refactor/validation records were read as dated evidence, not present service status.

There is a documentation boundary worth preserving: M06 owns continuous scheduling/checkpoint coupling. M05 still requires **bounded** correction, dependency invalidation and corrected-reference parity. Missing autonomous continuous scheduling is not a Phase 2 blocker; missing original bounded correction acceptance is.

Git baseline: branch `recovery/phase2-baseline-6bcf617`, HEAD `6bcf6171314bdfa257d22d4664d5d181605193cc`, with pre-existing modified/untracked implementation. Current application artifact: `be64aaec3e26c31ed89d9067371fd3696049409dc011250a292b00d02472ad20`. HEAD alone does not reproduce this working tree; retain its source alongside the artifact. `repository-before.json` records per-file hashes and `git-status.txt` records the initial state. No commit/reset/checkout, code/configuration/schema change or dependency installation occurred.

## Executed commands and evidence

Run from the repository root using the existing `.venv` and private M04 environment. Spark selected the existing `/usr/lib/jvm/java-17-openjdk-amd64`, UTC, `SPARK_LOCAL_IP=127.0.0.1` and existing `M04_COMMIT_JAR`. No secrets were printed in the final report or written into documentation. For read-only Python control checks, `PGOPTIONS='-c default_transaction_read_only=on'` was used; no mutation workflows ran under that setting. Isolated write fixtures used normal runtime identities, never an ADMIN ingestion fallback.

| Fresh check | Actual command/procedure | Result | Evidence |
| --- | --- | --- | --- |
| Full offline regression | `env -i PATH="$PATH" HOME="$HOME" PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -v` | PASS: 119 discovered, 100 passed, 19 skipped, 1.962 s | `offline-tests.log`, `offline-commands.json` |
| Installed dependencies | `.venv/bin/python -B -m pip check`; compare installed metadata with existing exact Python pins | PASS; all pinned packages match | `pip-check.log`, `static-results.json` |
| CLI argument interfaces | `python -m storage COMMAND --help` for all 12 subcommands, plus `storage.acceptance --help` and `storage.build --help` | PASS: 14 help checks, no operational calls | `help-*.txt`, `acceptance-help.txt`, `build-help.txt` |
| Python compilation | In-memory `compile` of every Python file under ingestion/storage/tests | PASS: 62 files, no bytecode writes | `static-results.json` |
| Actual Spark worker/runtime | `RUN_M04_SPARK_SMOKE=1 python -B -m unittest discover -s tests -p test_storage_runtime.py -v` | PASS: eight tests, 9.914 s; worker Python 3.14.4, Spark 4.1.3, Scala 2.13.17 | `runtime-worker.log` |
| Native local MERGE/snapshot regression | `RUN_PHASE2_NATIVE_MERGE=1 python -B -m unittest discover -s tests -p test_storage_native_merge.py -v` | PASS: one test, 15.488 s | `native-merge.log` |
| Gold numerical/recovery fixtures | `RUN_M05_SPARK=1 python -B -m unittest discover -s tests -p test_gold.py -v` | PASS: eight tests including real isolated Spark arithmetic, 28.031 s | `gold-numerical.log` |
| All seven SQL inspection commands | `python -m storage inspect TABLE --json` for sources/batches/publications/operations/heads/owners/dirty; separately inspect canonical owners using canonical DSN | PASS; original JSON retained locally, no recovery/publication implied | `inspect-*.json`, `canonical-owners.json` |
| Live SQL/S3/Kafka and configuration | Read-only control queries, standard S3 HEAD/GET/range/LIST, private role-pair equality checks, Kafka AdminClient metadata/offset inspection | PASS for protocol access and stated permission evidence; versioned service image provenance remains incomplete | `read-only-results.json` |
| New Bronze handoff fixture | `M04_TEST_BRONZE_HANDOFF=1 python -B -m unittest discover -s tests -p test_bronze_append_only.py -v` | PASS: nine tests; three initial PUTs, zero matching/conflicting retry PUTs | `bronze-handoff.log`, `new-handoff.json` |
| Actual CLI import/freeze/ingest/retry/rebuild | Commands below, with fresh synthetic data and unique namespaces | PASS; old sources/bindings/heads untouched | `isolated-commands.json`, per-command logs, `isolated-fixture.json` |
| Catalog reopen | `M04_NAMESPACE=p2v_20261121t105740z_c01 python -m storage.acceptance --case C01 --output <evidence>/c01.json --probe <evidence>/c01-probe.json` | PASS: fresh application reopens same catalog table, 22.837 s | `c01.json`, `c01.log` |
| Mutations/evolution/snapshots | Equivalent C04 command with unique `_c04` namespace | PASS: append/MERGE/retry/delete, old snapshots, nullable schema, UTC/string/array round trip, 16.449 s | `c04.json`, `c04.log` |
| Actual lost-receipt recovery | Equivalent C08 command with unique `_c08` namespace and canonical control DSN | PASS: real commit followed by injected receipt loss; snapshot recovery did not repeat append, 16.668 s | `c08.json`, `c08.log` |
| Real archive registration/provenance | `storage.acceptance --case B01 --version <registered-real-version>` and C09 with the same version | PASS for checksum/ZIP/member/first-row provenance; not full resource acceptance | `b01.json`, `c09.json` and logs |
| Public accepted Gold read | `python -m storage inspect-gold --gold-namespace gold --limit 3` | PASS; counts and pinned previews returned | `inspect-gold.log` |
| Pinned real Silver/Gold verification | Read-only API script: `Silver.read_head`, `Gold.read`, native commit lookup, full logical hashes, independent numerical reference and fixture parity | PASS: six check groups described below | `pinned-output-results.json`, `pinned-output-checks.log`, `output-commands.json` |
| Full current parsing and preservation | Download/verify/reparse all 24 selected original ZIPs with current validation/normalization; compare every original control record and effective SQL table privileges | PASS: 40,040 accepted, one INVALID_UTF8; all original records unchanged | `final-preservation-and-parse.json` |

The helper scripts used for read-only/static inspection are captured in this evidence directory as `phase2_*.py`; they are audit artifacts, not added application commands. Command manifests retain exact expanded paths/IDs and return codes. The first static-helper invocation lacked `PYTHONPATH=.` and failed before checks; it was rerun with that import path and passed. This was an audit invocation error, not a pipeline failure.

### Fresh isolated CLI sequence

The first real registered version was obtained from inspection and passed to `promote --root .local-data --version <id>`; it verified/reused the existing import without changing its registration. A new synthetic source from the handoff fixture was then used:

```bash
python -m storage freeze p2v_20261121t105740z_silver --versions 77276c31b97eafd8fada84f4bbaef35913110e46415fecd7b56c81ab4bb9fd25
M04_NAMESPACE=p2v_20261121t105740z_silver python -m storage ingest p2v_20261121t105740z_silver
M04_NAMESPACE=p2v_20261121t105740z_silver python -m storage ingest p2v_20261121t105740z_silver
M04_NAMESPACE=p2v_20261121t105740z_silver python -m storage rebuild p2v_20261121t105740z_silver --candidate-namespace p2v_20261121t105740z_rebuild
```

All four commands ran. They retained new fixture records; they are not instructions to recreate historical batches. New ingestion operation: `e58087d8007cf89119178c0358f2bf6a1607cc7eb9ca389cda7b1941c239d1a3`; rebuild operation: `1df8ea15b40364cbee8da8c64b2c6208da345aa4c83817c0fcf76f7495e2cd7f`. Each has one observation/event and zero quarantine/mentions/GKG rows. Bidirectional `exceptAll` over all five pinned tables proved full-row parity. `activate-rebuild` was not run: this would change an application selection pointer; offline activation guard tests passed instead.

## Current data and integrity observations

- Initial state: 25 REGISTERED sources; six READY batch manifests verified and three historical PLANNED batches preserved. Twenty-four completed Phase 1 local registrations matched registered remote source identities and local SHA-256 bytes.
- Full archive/source-manifest readback covered all 25 initial registered sources. Subsequent fresh parsing of all 24 archives in the real Silver batch returned exactly `ACCEPTED=40040`, `INVALID_UTF8=1`. ZIP/member/length/SHA-256 checks and original raw rejection bytes were retained.
- Real Silver head `phase2_recovery_20261120`: observations **40,040**, quarantine **1**, events **10,983**, mentions **18,679**, GKG **10,378**. Canonical business keys are unique; current status counts match COMPLETE operation evidence. Source version/SHA/URI/member/positive row-number provenance and native per-step commits were checked.
- Accepted Gold generation `53387838b675ed9de4417add93edfafe13c531f221a4713cd91316905df763ea`: windows **115,726**, baselines **83,349**, bursts **83,349**. Recorded snapshots: windows `8066605949778371717`, baselines `3965181304347572558`, bursts `8801976427298242268`.
- Manifest: `s3://gdelt-curated/warehouse/gold-manifests/53387838b675ed9de4417add93edfafe13c531f221a4713cd91316905df763ea.json`; SHA-256 `5ce8c08627df9f19705e8fc51160174bc148e62d8b425f2482ef3b84e15da0c3`. Fresh reads matched all three logical payload counts/hashes and native commit IDs. The complete row count is not an eligible-burst count.
- An independent Python set/counter reference over pinned VALID facts matched **all 115,726** A01–A06 Gold rows, including exact documents/pairs, category shares, HHI, geographic coverage and all three widths. Float relative/absolute tolerance was 1e-10. It did not call `Gold.compute` or reuse its SQL aggregates.
- Every real baseline row had support **0**; every burst row was **INCOMPLETE_OR_DEGRADED**, with unavailable scores/no ranks. This is correct for the selected one-hour/incomplete history and conservative quality exclusions. Positive baseline/score arithmetic passed the separate complete-history numerical fixture; it was not proved on representative real 28-day inputs.
- Kafka has `gdelt.events`, `gdelt.mentions`, `gdelt.gkg` and the `gdelt-replay.*` set: each three partitions, replication factor one, ISR count one. All 24 initial completed publication records matched the current cluster/topic/partition fingerprint, accepted cursor/counts and retained offset bounds. No records were sent, no consumer offsets changed and no topic was modified during this review. This is not new producer-delivery or downstream-processing evidence.
- Final state: 26 sources, 11 batches, 24 publications, seven heads, nine operations. The additions are the new retained synthetic handoff/freeze/ingestion/rebuild/C08 fixtures. Every original source, batch, publication, head and operation payload matched the saved before record. All operations are COMPLETE and the canonical owner is STOPPED. No owner was released.

## Acceptance checklist

### M04a — Compatibility/catalog

| Original criterion | Status | Fresh evidence / remaining boundary |
| --- | --- | --- |
| C01 catalog lifecycle | PASS | Actual JDBC create/reopen in fresh application; same UUID/location |
| C02 object semantics/persistence | BLOCKED | Fresh read/HEAD/range/LIST and new create/read checks pass; full multipart/delete/interruption/restart acceptance not executed |
| C03 native mutations | PASS | C04/C08 execute append, repeated native MERGE, update/insert/delete and assert exact final `{2:B2,3:C}` |
| C04 snapshots/schema/types | PASS | Native service fixture verifies old snapshot, nullable evolution and UTC/nested/null handling |
| C05 restart/restore | BLOCKED | No restart, backup restore, deliberate mismatch or object-data restore performed; requires separately approved operator exercise |
| C06 strict Bronze immutability | NOT APPLICABLE | ADR-002 replaces it for this prototype; historical FAIL / INCOMPLETE is preserved, not converted to PASS |
| Basic runtime identity separation | PASS | Configured role-pair checks, effective SQL privileges, actual Bronze/OWNER positive paths; not full cross-domain denied-operation qualification |
| Independent worker/reader negative-write qualification | BLOCKED | No potentially successful write probe against shared data; effective privileges inspected only |
| C07 corresponding commit metadata | PASS | C08 retrieves actual append/MERGE/delete metadata; current Silver/Gold native commits also checked |
| C08 unknown-commit recovery | PASS | Controlled real fixture recovers a lost receipt without duplicate append; larger driver/task failure coverage remains separate |
| C09 archive provenance/resource envelope | BLOCKED | Archive/member/row/source hashes pass; complete JVM/service/host peak resource budget and exact deployed image digest evidence incomplete |
| Runtime and dependency pins | PASS | Installed Python pins, Spark/Scala/JDK worker guards and cached native artifacts executed successfully |

### M04b — Durable acquisition/publication

| Original test group | Status | Fresh evidence / missing work |
| --- | --- | --- |
| Archive repeat/corruption/conflict | PASS | Offline fault fixtures and new live handoff; matching/conflicting retries cause no extra PUT; all initial source/archive hashes verified |
| Acquisition boundary faults | PASS | Current offline transition/unknown-outcome tests pass; live handoff verifies registration ordering. Full process/service-loss qualification is not claimed |
| Gaps/empty inputs | BLOCKED | Offline valid-empty/all-rejected/malformed tests pass; no complete persistent expected-slot disposition ledger or fresh combined live gap/recovery exercise |
| Publication ordering/failure | PASS | Fresh offline receipt/cursor/barrier tests and current persisted publication/retention evidence; no fresh service fault injection |
| Acknowledgement/SQL gap | BLOCKED | Offline injected gap tests pass; real lost-response producer restart/consumer accounting not executed |
| Local/database state loss | FAIL | SQL/S3 preserve registered sources/cursors, but expected discovery/selection coverage and tested full reconstruction of never-registered/missing slots after local loss are absent |
| Broker lifecycle | BLOCKED | Current destination/retention inspection passes; recreation/truncation/retention changes were not induced on shared topics |
| Integrated producer/consumer fixture | BLOCKED | No fresh durable publication + independent consumer reconciliation run; existing producer records do not prove downstream consumption |

### M04c — Canonical Silver/rebuild

| Original test group | Status | Fresh evidence / missing work |
| --- | --- | --- |
| Identity/retry | PASS | Fresh native conflict/planner fixture, current real key uniqueness, CLI idempotent tiny batch |
| Conflict/retraction | BLOCKED | Offline conflicts and native conflict fixture pass; full real cross-feed late conflict/source-resolution/retraction cycle not executed |
| Schema/quality/provenance | PASS | Full current real archive parse reconciles rows; pinned Silver schemas/provenance/quarantine and native type fixture verified |
| Table-step recovery | BLOCKED | Native single-step lost receipt and offline no-op/partial/unknown tests pass; complete real multi-table interrupted-driver recovery exercise remains open |
| Ownership/permissions | BLOCKED | Fresh jobs correctly finish STOPPED and effective privileges match roles; active-driver fencing/negative-write/approved-transfer scenarios not induced |
| Isolated rebuild parity | PASS | New actual CLI rebuild matches all five tables bidirectionally; existing canonical namespace/pointers preserved |
| Rebuild cutover/restore | BLOCKED | Offline cutover guards pass; no active-pointer change or full restore/mismatch exercise performed |
| Maintenance protection | BLOCKED | Old pinned inputs remain readable; no tested expiry/cleanup protection for active/accepted/unknown evidence |

### M05 — Gold/baselines/generations

| Original test group | Status | Fresh evidence / missing work |
| --- | --- | --- |
| Numerical reference | PASS | All 115,726 real A01–A06 rows match independent arithmetic; isolated Spark/scalar baseline/burst fixtures pass |
| Boundary/distinct/population | PASS | Fresh fixture covers half-open UTC, exact document/pair counts, unlabeled documents, WEB filtering and disputed event exclusion; real reference agrees |
| Coverage/baselines | BLOCKED | Missing-vs-zero/as-of/support fixtures and current null-score contract pass; representative complete real historical baseline qualification absent; quality accounting remains coarse |
| Multi-table publication/read contract | PASS | Fresh partial-output/stale/lost-response tests; current accepted manifest/inventory/native receipts/hashes and pinned public reader verified |
| Retry/stale/empty output | BLOCKED | Fresh mocked retry/stale-head tests and actual Spark empty computation pass; full real empty/disappearing-dimension release and independent completeness-revision staleness cases not exercised |
| Bounded late correction/dependency propagation | FAIL | Helper enumerates affected ends and manual recomputation exists, but durable bounded correction/dependency revisions and corrected-generation parity are not implemented/tested end to end. This is distinct from M06's deferred continuous scheduler |
| Protection/restore | BLOCKED | Existing accepted input/output snapshots read correctly; active-reader/pending-repair retention and complete restore demonstration not performed |
| Independent completeness/quality revision acceptance | FAIL | Acceptance checks Silver/previous Gold heads, but lacks the full separately versioned completeness/quality/authority contract specified for stale candidates |

### Explicitly deferred and safety-blocked work

- **NOT APPLICABLE:** M06 consumers/checkpoints/continuous scheduling, serving/dashboard, Kubernetes/multi-node deployment and scale experiments in this Phase 2 verification. Production security/durability qualification is a later deployment gate, not the cause of this exit decision.
- **BLOCKED:** service restarts; database/object-store restoration; shared Kafka topic recreation/retention faults; expiry/deletion/corruption; active-owner takeover; authoritative rebuild activation. No such actions were executed merely to force acceptance.
- **NOT APPLICABLE:** reinstalling historical strict containment or evaluating a replacement backend. SeaweedFS remains selected and the application append-only trade-off stands.

## Issues and documentation corrections

No executed application regression failed. The isolated fixtures and read-only integrity/arithmetic checks passed. Missing original functionality and unperformed operational qualification are not relabeled as passing tests.

Documentation corrections made during this review:

1. `operations.md`: default inspect output is now concise; full nested manifests/schemas/history require `--json`/`--verbose`. Artifact/manifest field names and publication-diagnostic instructions now match the CLI.
2. `architecture.md`, `data-contracts.md`, `recovery-and-consistency.md`, implementation-plan status notes, roadmap and cross-component status table: minimum bounded M05 is implemented; full recovery/correction/restore contracts remain incomplete. No metric/architecture requirement was removed.
3. `validation.md`: latest report index added; earlier matrices and limitations explicitly labeled historical. Original failing records remain intact.
4. Root/storage READMEs and M05 runbook link this report and avoid implying original Phase 2 closure.

A separate configuration risk was found: `storage/compose.yaml`, key `services.postgres.environment.POSTGRES_PASSWORD`, contains a literal credential in versioned configuration. Its value is deliberately withheld. No credential/configuration change or rotation occurred; the owner should resolve it separately before sharing/deployment. Exact running SeaweedFS image/binary provenance also remains unverified without user-managed infrastructure inspection. Neither finding justifies changing protected state during this audit.

## Minimum work before formal closure

1. Complete SQL-authoritative expected discovery/selection/coverage and prove reconstruction after disposable local-state loss, including missing/unavailable/rejected/empty distinctions.
2. Complete the original **bounded M05** correction/dependency/completeness-revision contract and prove corrected generations/baselines equal clean recomputation while preserving old as-of versions. Do not implement M06 scheduling as a substitute.
3. Use explicitly authorized disposable targets for the remaining acknowledgement-gap, broker-lifecycle, multi-table interruption, negative-permission, maintenance and coordinated catalog/control/object restore acceptance. Preserve all shared historical state.
4. Capture the missing deployed-artifact/resource evidence and representative eligible historical-baseline evidence, then rerun the unresolved criteria. Keep deployment-only qualification separate.

The most useful next implementation task is the missing durable expected-coverage/loss-reconstruction contract, followed by bounded correction/dependency validation. This report authorizes neither implementation nor progression to Phase 3. The current working pipeline can be used for bounded prototype analysis, but formal original Phase 2 completion is not established.
