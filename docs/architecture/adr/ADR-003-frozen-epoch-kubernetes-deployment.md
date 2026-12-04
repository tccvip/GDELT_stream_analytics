# ADR-003: Kubernetes deployment with explicit frozen epochs

- Status: **Proposed; awaiting owner decision**.
- Date: 2026-12-04.
- Decision owner: project owner/user.
- Approval evidence: D01 design work was authorized; the choices below have not
  yet been accepted. D02–D04 and infrastructure execution remain unauthorized.

## Context

The local E2E gate passed within its documented scope. M10 still supplies local
Compose services, not distributed packaging or production epoch supervision.
M06 freezes sources, clocks, artifacts and transport/checkpoint identities.
Its completion map cannot implicitly certify old Silver from a delta-only source
selection. Canonical ownership spans the control domain. Gold dependency scope
retains accepted endpoints; M07 separates acceptance, verification, authorization
and activation. ADR-001 and ADR-002 remain authoritative.

Evidence, topology, security, capacity estimates and acceptance gates are in the
[D01 design](../deployment_design.md), especially sections 1, 4, 5 and 9.

## Proposed decision

Use Spark Standalone on Kubernetes with client-mode Python driver jobs and
identical pinned driver/worker runtime images. Place workers on independent
compute hosts, initially serialize Spark applications, and retain the current
SeaweedFS/PostgreSQL/Iceberg/Kafka/ClickHouse/Grafana boundaries. Prefer a managed
Kubernetes control plane and conditionally managed PostgreSQL; select no provider.

Supervise acquisition independently. Each subsequent processing epoch freezes
the domain's cumulative admitted canonical population, reconstructs a fresh
Silver namespace, preserves retained Gold endpoints in its stable Gold namespace,
and publishes only its final verified generation through existing M07 steps.
Do not migrate checkpoints, infer completeness or dynamically admit files.

Persist POSIX execution state on single-holder volumes. Recovery requires proof
that prior writers stopped, not automatic pod retries. Back up a verified
quiescent cross-system bundle; do not equate database recovery with recovery of
Iceberg objects or serving state. Require private authenticated/TLS service paths.

## Alternatives

- **Native Spark Kubernetes:** Python-compatible and useful for executor-level
  scheduling; defer because pod/RBAC/dependency lifecycle adds a second new
  integration boundary without resolving application recovery by itself.
- **Compose-only:** retain for local development; insufficient for multi-node
  deployment qualification.
- **Delta-only shared Silver:** does not establish old source manifests and
  completion evidence under the existing consumer contract; reject as default.
- **Cumulative replay into shared Silver:** possible optimization, but requires
  separate timestamp/reference, source-resolution and handoff qualification.
- **Recent-history-only rebuild:** may lose identity/conflict context and retained
  corrections; not a transparent successor population.
- **Managed S3/managed Spark replacement:** not presumed compatible or approved;
  SeaweedFS retention follows ADR-002 and exact runtime remains unchanged.

## Consequences and limits

The first profile favors reproducibility and explicit recovery over elastic
multi-tenancy. Cumulative replay and endpoint retention grow storage and compute
cost. M06's unrenewed 30-minute claims limit admissible claimed computations;
large workloads may require a separate contract review. Single service/master
instances are not HA. Cross-epoch handoff, TLS, remote workers, persistent volumes
and restore must pass the design's deployment gates before operational claims.

Provider, budget, coverage/cadence, retention, availability/recovery objectives
and access policy require owner input. This proposal does not supersede accepted
ADRs, change analytical definitions or authorize dynamic source admission.
