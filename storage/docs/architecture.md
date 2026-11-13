# Phase 2 architecture

**Status: approved design baseline; M04 application implementation under validation.** See [approval and status vocabulary](../README.md) and [observed evidence](validation.md). The accepted [ADR-001](../../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) governs architectural direction. The [implementation plan](implementation-plan.md) owns Phase 2 sequencing; [contracts](data-contracts.md) and [recovery](recovery-and-consistency.md) own storage interfaces and failure behavior. M05/M06 remain deferred.

## Components and data flow

```mermaid
flowchart TD
    G[GDELT manifests and archives] --> I[Phase 1 discovery, download and validation]
    I --> L[Local spool]
    L --> B[Ordinary S3: immutable Bronze ZIPs and manifests]
    B --> H[Bounded historical Spark parsing and staging]
    B --> P[Registered-source parser and publisher]
    P --> K[Kafka transport, buffer and replay]
    K -. future M06 .-> S[Checkpointed Spark micro-batches]
    H --> O[Canonical owner Spark driver]
    S -. normalized batches .-> O
    O --> V[Parquet-backed Iceberg Silver]
    V --> A[Bounded Spark analytics]
    A --> O
    O --> W[Parquet-backed Iceberg Gold candidates]
    W --> R[Accepted-generation reader]
    C[PostgreSQL JDBC catalog] --- O
    C --- V
    C --- W
    D[Separate PostgreSQL application control] --- I
    D --- P
    D --- O
    D --- R
```

Bronze, staging and Iceberg objects use the S3 endpoint. PostgreSQL data files/backups have their own persistence requirements. Catalog metadata files reside with Iceberg objects; catalog registration/current metadata references reside in PostgreSQL. An object prefix called `catalog/` is not a catalog implementation.

| Component | Responsibility and boundary |
| --- | --- |
| Object storage | Persist original bytes, immutable manifests, staging and Iceberg objects; no canonical record selection or analytical acceptance |
| Kafka | Acknowledged transport, bounded retention and rate-controlled replay; not the long-term rebuild archive |
| Spark | Parallel archive/record reads, shared transformations, canonical write preparation and bounded analytics |
| Parquet | Columnar data-file format; not a table transaction mechanism |
| Iceberg | Individual-table commits, snapshots, schema/partition evolution and maintenance using supported APIs |
| PostgreSQL JDBC catalog | Authoritative table registration and metadata references through Iceberg APIs |
| PostgreSQL application control | Durable acquisition/publication progress, operation receipts, snapshot vectors, dirty work and accepted-generation pointers |

Atomicity boundaries are defined in [recovery and consistency](recovery-and-consistency.md#guarantee-boundaries). Iceberg commits, S3 uploads, Kafka acknowledgements and application-control transactions do not form one transaction.

## Historical and incremental paths

```mermaid
flowchart LR
    subgraph Historical
        HB[Registered Bronze versions] --> HM[Frozen parsing-batch manifest]
        HM --> HS[Bounded Spark staging]
        HS --> HO[Shared canonical commit path]
        HO --> HV[Silver snapshot vector]
        HV --> HG[Bounded Gold and baseline generation]
    end
    subgraph Incremental
        IL[Validated local archive] --> IB[Remote verified and registered Bronze]
        IB --> IP[Pinned parsing and publication]
        IP --> IK[Kafka acknowledged publication]
        IK -. M06, future .-> IS[Micro-batch normalization]
        IS -. same contract .-> HO
    end
```

Historical bulk work reads Bronze directly; historical Kafka replay is an explicit transport/recovery experiment, not a required bulk-processing path. Every historical job pins source versions and transformation versions. Archive-level parallel reads must preserve ZIP member and 1-based row provenance; ordinary Spark CSV loading must not be assumed to supply this contract automatically.

Incremental publication is allowed only after durable source registration. Kafka rows reference source/version identity; they do not need to be converted back into Bronze. A Kafka envelope archive would not preserve exact ZIP bytes or rejected rows and is not required. Existing Phase 1 publications precede this remote durability rule: M04b must reconcile their source versions before claiming the new guarantee.

Historical rebuild uses isolated candidate tables, compares them with a defined reference and switches a coherent input vector through the canonical owner. It does not truncate live canonical tables. Independent historical/staging jobs cannot bypass the owner. M06 will later validate consumer processing barriers and checkpoint recovery separately.

## Module boundaries

```mermaid
flowchart LR
    P1[Existing Phase 1 local ingestion] --> B[M04b: durable Bronze and handoff]
    A[M04a: compatibility and catalog foundation] --> B
    B --> C[M04c: canonical Silver and rebuild]
    C --> D[M05: bounded Gold and baselines]
    D -. later authorization .-> E[M06: continuous processing and recovery]
```

M04a uses disposable fixtures to prove a storage/runtime combination, permissions and commit-metadata support. It does not implement ingestion state machines or canonical business processing. M04b owns remote Bronze and producer publication completion. M04c owns canonical facts, operation reconciliation and rebuild. M05 owns the bounded analytical reference, correction dependencies and coherent Gold publication. Infrastructure roles need not become separate services.

## Object-store candidate and portability

**Candidate pending validation:** SeaweedFS ordinary S3 is preferred for M04a. Its Apache-2.0 source, published binaries/containers and combined local deployment are practical reasons to evaluate it. They are not compatibility or resource measurements. Record the exact release, source revision, image digest or binary checksum, license/notice files and retrieval/build provenance before use. Candidate versions are selected in [runtime-versions.json](../runtime-versions.json); no combination has passed service acceptance. [Official SeaweedFS distribution and license](https://github.com/seaweedfs/seaweedfs).

Exclude SeaweedFS-specific Iceberg catalogs, table buckets and automatic table management. Use ordinary buckets and the preferred PostgreSQL JDBC catalog. Select only the required S3 operations and test them against the pinned artifact. A failed prototype may motivate another S3 backend; report the failure and review the replacement without redesigning the Spark baseline.

Endpoints, region, credentials, bucket names, path-style settings, warehouse location and scratch paths are external configuration. Avoid provider-specific object version IDs as source identities. Iceberg S3FileIO, raw-archive I/O and future checkpoint I/O may use different connectors; one passing path does not validate the others. [Iceberg object FileIO](https://iceberg.apache.org/docs/latest/aws/).

Cloud migration must verify object checksums and catalog references. Iceberg metadata can contain absolute file URIs: replacing the endpoint alone is not a proven relocation procedure. Preserve compatible locations or test supported relocation/rebuild before switching. Keep the previous objects and metadata protected until the migrated input vector is validated.

## PostgreSQL separation

One local PostgreSQL server may host both responsibilities, using separate databases or schemas and separate credentials/grants. Catalog credentials are consumed through Iceberg; application SQL modifies only its control schema. Never update JDBC catalog internal tables directly, including during recovery. Independent workers cannot mutate canonical catalog/control state. Read-only roles cannot accept generations. [JDBC catalog requirements](https://iceberg.apache.org/docs/latest/jdbc/).

This shared server is an availability dependency, not a distributed transaction coordinator. Backup/restore must cover both logical stores plus referenced objects; restoring one without reconciliation can invalidate receipts and pointers.

## Initial deployment assumptions

**Initial hypotheses:** tiny fixtures, Spark `local[1]`, explicitly low shuffle partitions and one object endpoint/PostgreSQL server. Kafka is not required for M04a. Resource evidence must include host available RAM, process/container RSS, disk allocation and growth, scratch peak, runtime and swap activity; no capacity is promised. The previously reported host has approximately 6.6 GiB RAM; check current headroom rather than treating that total as available.

Use configured disk-backed scratch for substantive intermediates; `/tmp` may be tmpfs. Do not use swap as the processing budget. The user operates Docker/deployments manually; do not change daemon permissions or request privileged setup. Manual setup is described in [operations](operations.md). Later multi-host storage placement, redundancy and executor failure tests remain required by [project requirements](../../docs/project/requirements.md).

## Existing-document clarifications

- Phase 1's “immutable Bronze” is implemented locally; broader diagrams describe the durable target, not existing remote storage.
- M03 stores row delivery offsets locally, but has no explicit durable completed-file barrier interface. M04b supplies that interface.
- Earlier “workers are staging-only” language means independent jobs; owner-managed Spark write executors need data-file write access.
- The older Phase 2 roadmap shorthand omitted explicit durable-Bronze ownership; M04a/b/c makes it explicit without creating another top-level module.
- Field-by-field typed equality, exact runtime pins, retention durations and numerical resource limits still require implementation evidence. Existing metric/window definitions remain linked authorities, not duplicated definitions here.
