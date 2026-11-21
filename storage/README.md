# M04 storage foundation

**Current closure status:** the practical Bronze → Silver → bounded Gold path passes fresh checks; original Phase 2 acceptance remains incomplete. See [final verification](docs/phase2-final-verification.md) for commands, counts and missing criteria.

**Prototype decision, 2026-11-21:** SeaweedFS is retained. [ADR-002](../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) defines Bronze as **application-level append-only**, not storage-enforced immutable. Original bytes/checksums, deterministic versions, frozen batches and registration ordering remain required. Strict C06 is historical evidence, not a prototype gate. Follow [prototype setup and acceptance](docs/operations.md#prototype-bronze-append-only) before writing. M04c and then M05 follow practical M04b acceptance; M06 remains excluded. Older candidate/qualification statements below describe the recovered baseline.

**Status: practical prototype M04b storage/handoff and M04c native ingest/retry/rebuild smoke tests PASS; full recovery/restore validation remains; bounded M05 is now implemented with evidence in its runbook.** [Validation](docs/validation.md) records actual results. SeaweedFS is the selected prototype backend; no strict-immutability qualification gate applies. M05 Gold analytics uses the existing Spark/Iceberg stack; M06 continuous processing is not implemented.

M04 extends [Phase 1 ingestion](../ingestion/README.md) from local landing ZIPs to verified, registered durable Bronze and canonical Silver. It preserves the accepted [Spark hybrid architecture](../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md): original ZIPs/manifests in ordinary S3; Kafka transport/replay; Spark transformations; Parquet-backed Iceberg tables. Historical ingestion and isolated rebuild read Bronze directly, without Kafka replay.

PostgreSQL has separate catalog and application-control databases/credentials. Iceberg owns individual-table commits and snapshots; application state records progress, owner markers, operation receipts and complete Silver snapshot vectors. There is no PostgreSQL/Iceberg cross-system transaction. Consumers use completed heads, not independently chosen latest-table snapshots. Original sources and existing data contracts are unchanged.

## Structure

```text
storage/
  __init__.py, __main__.py     package and CLI entry
  cli.py                      arguments, dispatch, resource lifetime
  config.py                   environment settings, pins and runtime checks
  control.py                  PostgreSQL progress, receipts and ownership
  local.py                    Phase 1 atomic files/serialization/locks
  manifests.py                immutable identities, bytes and artifact hashing
  objects.py                  S3 conditional create, verify and spool
  bronze/
    __init__.py, local.py      existing Phase 1 landing interfaces
    remote.py                 durable promotion, selection and frozen batches
  publication.py              registered-source Kafka handoff
  normalize.py                pure canonical projection and typed equality
  silver.py                   archive execution, canonical writes and rebuild
  spark.py                    session, SQL metadata bridge and snapshot reads
  acceptance.py               opt-in service fixtures/evidence
  prepare.py                  manual candidate credential-file preparation
  build.py                    local-JAR-only metadata bridge compiler
  jvm/Commit.java             small Iceberg SQL metadata wrapper
  sql/                        bootstrap.sql, control.sql, grants.sql
  compose.yaml, env.example   user-operated services and safe example settings
  bronze-policy.json          candidate immutable-Bronze policy
  requirements.txt            Python pins; includes root Kafka requirement
  runtime-versions.json       Python/JDK/Scala/Iceberg/JDBC/service pins
  docs/                       design, operations, audit and validation
```

`runtime.py` was merged into `config.py`; no replacement package hierarchy was introduced. Phase 1 still uses `storage.local` and `storage.bronze` exports. Generated caches remain ignored; runtime binaries, datasets and logs belong outside the tracked source files. [Audit and responsibility decisions](docs/refactor-audit.md) explain what was retained and simplified.

## Runtime and one project environment

The "Current validation" observations in this recovered-baseline table are historical. Current prototype execution evidence is in [validation](docs/validation.md#prototype-m04b-acceptance--2026-11-21); do not infer missing installed packages or a current storage blocker from the older observations.

| Component | Selected profile | Current validation |
| --- | --- | --- |
| CLI/control Python | 3.14.4, existing `.venv` | Offline tests; S3/SQL clients missing |
| Spark driver/workers | PySpark 4.1.3, Python 3.14.4 | PySpark absent; worker test NOT RUN |
| JVM / Scala | JDK 17.0.21.0.3+1-1-26.04.1-Ubuntu / Scala 2.13.17 | Current native regression and prototype ingestion/rebuild passed with explicit JAVA_HOME |
| Iceberg | 1.12.0, Spark `4.1_2.13`, matching AWS bundle | Integration/bridge NOT RUN |
| PostgreSQL / JDBC | 16.10 / 42.7.8 | Service acceptance BLOCKED |
| S3 candidate | SeaweedFS 4.53 | Policy/persistence/resource validation BLOCKED |

Python 3.14 support is explicit in [Spark 4.1](https://spark.apache.org/releases/spark-release-4.1.0.html); its documented JVM choices are [Java 17/21](https://spark.apache.org/docs/4.1.3/index.html). The project pins Java 17 for reproducibility. [Iceberg's support matrix](https://iceberg.apache.org/multi-engine-support/) includes the selected Spark line. These upstream statements do not prove this project's full stack works.

Reuse the existing environment; no second environment is required:

```bash
source .venv/bin/activate
python --version
python -m storage --help
python -m storage.acceptance --help
python -m storage.build --help
```

Non-Spark CLI commands need their S3/PostgreSQL/Kafka clients, not Java or PySpark. Spark drivers/workers need matching Python and packages; Java is a separate runtime. `config.py` derives Spark/Py4J from `requirements.txt` and reads other pins from JSON. Compose image references are checked against those pins by tests. Transitive Python pins are retained for reproducibility; no dependencies were added or installed by this audit.

## Configure and run

Follow [operations](docs/operations.md) to select the existing JDK 17, prepare missing dependencies manually when ready, configure scoped credentials from `env.example`, and load your existing local settings. Do not overwrite existing configuration. The builder reuses a local matching Iceberg runtime JAR and requires its publisher SHA-256; it never downloads Spark, Java or dependencies.

The **user** starts PostgreSQL and the candidate S3 service manually using the supplied Compose profile, then applies the SQL grants and validates the Bronze policy. Kafka is required only for publication integration. The agent does not operate these services. After those prerequisites and credential selection, supported workflows are:

```bash
python -m storage promote --root .local-data
python -m storage inspect sources
python -m storage freeze history_001 --versions VERSION_ID
python -m storage publish VERSION_ID --epoch DESTINATION_EPOCH
python -m storage ingest history_001
python -m storage rebuild history_001 --candidate-namespace silver_rebuild_001
python -m storage inspect operations
```

Replace IDs with inspected values. Promotion must finish durable registration before publication. `M04_REQUIRE_DURABLE=1` gates the legacy local publisher; use the M04 entry point for durable work. Rebuild activation, stopped-owner release and reconciliation require the checks described in the runbook. Refactored source has a new artifact digest: keep old frozen batches with their pinned revision or freeze a new batch.

## Tests and evidence

From the activated project environment:

```bash
python -m unittest discover -s tests -v
python -m unittest discover -s tests -p test_storage.py -v
python -m unittest discover -s tests -p test_storage_runtime.py -v
python -m compileall -q ingestion storage tests
```

These run offline fixtures/doubles; live-source, broker and Spark-worker tests are opt-in. Service-dependent C01–C09/B/S/R cases remain NOT RUN/BLOCKED until prerequisites exist. [Validation](docs/validation.md) lists exact results and manual commands; [operations](docs/operations.md#validation-commands-and-limitations) explains the acceptance procedures. A skipped test is not a pass.

Design references: [architecture](docs/architecture.md), [data contracts](docs/data-contracts.md), [recovery and consistency](docs/recovery-and-consistency.md), [implementation order](docs/implementation-plan.md). **Approved design baseline** describes required behavior; **initial hypotheses** describe unmeasured layouts/resource settings; **deferred/future work** includes remaining full M05 acceptance, M06 and later distributed validation. No production readiness or end-to-end exactly-once guarantee is claimed.

## M05 bounded Gold

Read the [M05 runbook](docs/m05-operations.md) for `storage gold` and `storage inspect-gold`: exact bounded A01–A07, pinned Silver inputs, historical baselines and complete-generation publication. Existing infrastructure/configuration is reused; M06 remains excluded.
