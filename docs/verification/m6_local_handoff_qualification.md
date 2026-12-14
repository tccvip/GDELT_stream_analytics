# B′ local bootstrap-to-stream handoff and Gold driver: verification record

**Date:** 2026-12-14. **Status:** implemented and **qualified locally** on a synthetic fixture:
- the handoff harness passes 27/27 checks (run2);
- the incremental scenarios A–F still pass 42/42 on the changed code (run5d).

Not cloud-qualified, not deployed and not committed at the time of writing. Scope approved by the owner on
2026-12-14 (Step 2): Option B `full_cadence_from`, the Risk #3 fixes, the Gold driver with a frozen tick plan, and a
local handoff harness.

Related: [data flow §6](../architecture/data_flow.md#6-historical-bootstrap-and-live-handoff),
[M3/M4 record](m3_local_incremental_qualification.md), [M6 bootstrap record](m6_bootstrap_qualification.md),
[ADR-012](../architecture/adr/ADR-012-natural-cadence-bootstrap-outputs.md) (not edited; see
[cadence boundary](#cadence-boundary-full_cadence_from)), [ADR-004](../architecture/adr/ADR-004-validation-and-identity-contracts.md) §6.

## Spikes that shaped the implementation

Evidence: `.local-data/handoff-spike-20261214/`. No tracked code was changed during the spikes.

| Spike | Result | Consequence |
|---|---|---|
| Risk #1: incremental Silver continuing a Silver namespace written by a full-mode bootstrap with a ledger (`spike1`) | 14/14. Bootstrap A over [00:00, W) plus the stream after W equals one bootstrap over [00:00, 03:00): observations 540, events 138, mentions 278, gkg 121, 0 differences. The disputed event and the reused GKG record ID span W. Quarantine differs only by the one post-W parser reject kept in a ledger marker | Silver continuity holds. The stream's changed quarters include quarters **before** W (the rule (c) mention), so the Gold driver must accept corrections at or before the head clock |
| Risk #2: full-cadence Gold core runs on a natural-cadence head, using the Gold core test fixtures (`cadence1`) | Every stored row equals the full-cadence reference, and the quarter tables are identical. But corrections before the handoff H added **179** off-cadence window keys before H (173 for baselines and bursts) | The stored set before H depended on which quarters were corrected. Fixed by the boundary below (owner chose Option B) |
| Risk #3: stream starting at end offsets recorded at handoff (`offsets1`) | The first batch starts exactly at the recorded offsets and legacy messages are never read. A restart with other starting offsets is refused (`Incompatible checkpoint reuse`). A control stream from offset 0 fails closed on the legacy messages (`Source is not durably registered`, 0 batch markers) | Nothing recorded the offsets yet, and the refused restart left the `canonical` owner `RUNNING`. Both fixed below |

The design review also found that `coverage()` with `as_of = clock` would compare wall-clock `registered_at` with the
event-time clock. Any replay of historical data registered after its own slot would then count as absent. Future-dated
fixtures hide this.

## Implementation

| Component | File | Behaviour |
|---|---|---|
| Cadence boundary | `storage/gold_assembly.py` (`on_cadence`, `cadence_filter`, `requests`), `storage/gold_core.py` (`full_cadence_from`, `_boundary`), `storage/bootstrap.py` (optional spec key `gold_full_cadence_from`) | See [below](#cadence-boundary-full_cadence_from) |
| Handoff record | `storage/handoff.py` | `handoff:<ledger_id>` in control `heads` (canonical role), create-only (an identical repeat returns it, other content raises `HandoffConflict`): bootstrap id, range start, W, Silver and Gold namespaces, topics, per-partition Kafka end offsets, `recorded_at`. Requires a COMPLETE bootstrap with a ledger. `stream_config()` builds the stream configuration from it. Immutability is enforced in code; the `heads` table has no trigger |
| Publish gate | `storage/ledger.py` `ingest(..., require_handoff=False)`, `Ledger.bootstrapped()`, `Ledger.handoff()` | With `require_handoff`, or once the ledger holds `HISTORICAL_COMMITTED` rows, publishing is refused (`HandoffRequired`) until the record exists. The source stays `ACQUIRED` in Bronze only and a retry publishes it |
| Owner marker | `processing/streaming/incremental.py` `run()` | The checkpoint binding is checked before `control.owner('canonical')`: a refused restart leaves no owner marker |
| Gold driver | `processing/streaming/gold_driver.py` | See [below](#gold-driver) |
| Harness | `processing/handoff_local.py` | See [results](#handoff-harness-run2) |

### Cadence boundary (`full_cadence_from`)

ADR-012 states that the live path "writes full cadence from the handoff onward". The implementation makes that the
stored state, whatever corrections touch:
- **Rule:** with `full_cadence_from = H`, a window (E, w) is produced when E > H, or when E ≤ H and E is on w's
  natural cadence.
- **Training ends:** they follow their current end. A full-cadence end after H keeps its 28 daily training ends
  even where those lie before H and off the natural cadence. They are computed from the cells, not stored.
- **When it can be set:** at a first publication (a reference bootstrap), or at the first full-cadence publication
  on a natural head. There it must equal the head's clock. It is carried forward in the manifest unchanged.
- **Refused:**
  - a full-cadence publication on a natural head without the boundary;
  - a different boundary;
  - a boundary with natural cadence;
  - introducing a boundary on a uniform full-cadence namespace.
- **Unchanged without a boundary:** plans, request identities, manifests and requests (`requests()` equals the
  previous formula, which is unit-tested).

### Gold driver

A separate process, so a Gold failure never stops Silver ingestion. It continues the Gold core namespace of the
handoff record in persistence mode `full` and cadence `full`, with `full_cadence_from = W` when the head is natural.
- **State** lives in the Gold head manifest's Silver identity (`bprime-gold-driver-v1`): the last stream batch P,
  the pinned Silver snapshot vector and `pending_quarters`. A bootstrap head starts at cursor −1.
- **Frozen plan** (control `heads`, `gold-driver-plan:<gold namespace>`), written before `GoldCore.run`:
  - the new batches and P, and the snapshot vector after their receipts;
  - the clock, the quarters to publish and the new pending set;
  - a content-addressed presence object (SHA-256) with, for every expected source of the slots in
    [clock − 30 days, clock), whether it is present and its Bronze quality, plus the parser rejects kept in ledger
    markers.
- **Presence:** `HISTORICAL_COMMITTED`, or `CONSUMED` by a batch ≤ P; a version consumed by a later batch counts as
  not consumed yet. No `registered_at` test. Coverage is computed from the frozen object only, so a retry computes
  the same coverage.
- **Clock:** advanced over each slot whose six expected sources are terminal as of P. A slot completed by a
  `MISSING` source advances it with no new batch.
- **Quarters:** pending ∪ the batches' changed quarters. Those complete at the clock are published and the rest stay
  pending. A tick publishes when that set is non-empty or the clock advanced.
- **Recovery:**
  - head unchanged: resume the frozen plan (the same Gold core publication id);
  - head is the plan's own publication: mark the plan `DONE`;
  - any other head under an unfinished plan: refuse.
- **Faults:** `--fault POINT[:kill|raise]`, with Gold core points `GOLD:<point>`. run1 found that the first version
  split `GOLD:manifest:kill` at the first colon, so no fault fired. Fixed before run2.

## Checks

### Unit and opt-in tests (2026-12-14)

| Command | Result |
|---|---|
| `python -m unittest tests.test_gold_driver` | 18 tests OK. Covers the rules (pending quarters, clock advances including MISSING-only slots, a version consumed after P, presence independent of `registered_at`, quality, marker rejects, snapshot vector), the boundary rule, `requests()`, and driver recovery (crash before and after the head swap, foreign head, tampered presence object). Three rules patched in memory each make tests fail (1, 3 and 1 failures) |
| Affected suites: driver, B′, bootstrap, cadence, abandon, reader groups, Gold core, thin Silver | 104 tests OK, 40 opt-in skipped |
| `python -m unittest discover -s tests` | 718 tests. The 2 setUpClass errors (`test_gold_digest`, `test_gold_digest_v2`) are Spark start-up under the shell's Java 8; with Java 17 those suites pass (18 tests, 1 skipped) |
| `RUN_GOLD_CORE=1` (Java 17, local Hadoop catalog, 108 s): `test_natural_head_then_full_with_boundary_equals_one_boundary_bulk`, `test_cadence_switch_requires_the_head_clock_as_boundary` | OK. A natural head followed by full-cadence runs, with corrections before H, equals one bulk publication with the same boundary in every table, and stores no off-cadence window at or before H. The refusals hold |

### Handoff harness (run2)

`python -m processing.handoff_local` through `.local-data/handoff-local-20261214/run.sh`. Local PostgreSQL (throwaway
database `m6_hl_7d58e62541`), SeaweedFS and Kafka. Bootstrap and driver JVMs at 1 GB; lowest free memory 802 MB. Fixture
dates per run (2052-09-26). 415 s, 27/27 checks:

| Group | Checks |
|---|---|
| A | Natural-cadence bootstrap over [00:00, W = 02:00) COMPLETE, Gold persistence `full`, ledger L. All 48 sources before W are `HISTORICAL_COMMITTED` |
| H | Publishing a post-W source before the handoff record is refused (`HandoffRequired`); the source stays `ACQUIRED` and Kafka is unchanged. The handoff record's offsets equal the end offsets after the legacy messages (1–3 per partition), and an identical repeat returns it. Re-ingesting a pre-W source returns the recorded row with no Kafka write. 23 sources CONSUMED and 1 MISSING after W; rows before W unchanged. Stream batches start at the handoff offsets and carry no pre-W version. Graceful stop |
| D | Driver killed after its manifest, before the head swap (exit 137): head unchanged, plan `PLANNED` with clock 02:45. One more slot is consumed. The restart resumes the frozen plan (same identity, quarters and clock 02:45) and is killed right after the head swap (exit 137). The second restart marks the plan `DONE`, publishes the rest (clock 03:00, cursor 2, nothing pending), goes idle and exits 0 |
| B | Reference bootstrap over [00:00, 03:00) in fresh namespaces, cadence `full`, `gold_full_cadence_from = W`, COMPLETE including its oracle reconciliation at 03:00 |
| S | Silver, A plus stream against B (every column but `ingested_at`/`raw_b64`): observations 540, events 138, mentions 278, gkg 121, 0 rows only on either side, 0 duplicate keys. Quarantine: 0 rows only in A; the 1 row only in B is the persisted post-W parser reject (ADR-004 §6). Cross-W DISPUTED event and RECORD_ID_REUSED present |
| G | Both Gold heads: same range, clock 03:00, `full_cadence_from = W`, cadence `full`. Row by row with `generation_id` excluded, 0 rows only on either side in all 8 tables: occ 1,407, cells_distinct 275, cells_event_counts 228, cells_event_coords 91, evidence 759, windows 2,357, baselines 220, bursts 220. Receipt row counts are equal. Manifest content hashes are equal for the 5 quarter tables. For windows, baselines and bursts they differ by design, because the hash covers `generation_id`; their multiset digests without it are equal |

run1 (same code before the fault-parsing fix) passed every parity check, but its injected crashes never fired, so
its two crash checks failed. Its database was dropped.

### Regression of the incremental scenarios (run5d)

`processing.bprime_local` on the changed code, with a fresh temporary SeaweedFS (`127.0.0.1:18334`), a throwaway
control database and new topics. 777 s, **42/42**: A 3, B 1, C 11, D 6, E 14, F 7. Evidence in
`.local-data/bprime-m3-local-20261214/run5d/`.

## Limits

- **Fixture size:** a synthetic fixture of 8 + 4 slots. No real data and no cloud run. Scenario G in `bprime_local`
  was not added; this harness covers the Gold core after the handoff.
- **The driver reads the whole Bronze `sources` table each tick**, for the reject rule's version → slot mapping and
  for quality. Ledger reads are bounded to 30 days before the clock. Batches with no publishable quarter are read
  again on each tick until one is published.
- **Only the latest plan row is kept**; the history is in the Gold manifests.
- **Not implemented:**
  - ClickHouse serving of the driver's publications (data flow §7.2 steps 6–7);
  - catch-up publication of slots ≥ W acquired during the bootstrap (the gate holds them in Bronze; publishing them
    in slot order is an operator step);
  - recording the handoff in the ledger table itself (it is a control record).
