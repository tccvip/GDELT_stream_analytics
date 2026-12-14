"""B′ Gold driver: the live Gold core publisher after the handoff (data flow §6; Step 2, 2026-12-14).

A separate process from the Silver stream, so a Gold failure never stops Silver ingestion. It continues the
bootstrap's Gold core namespace named by the `handoff:<ledger_id>` record, in persistence mode ``full`` (``lean``
only for experiment runs with ``BPRIME_EXPERIMENT_LEAN_INCREMENTAL=1``, ADR-009 O1 extension 2026-12-14) and output cadence ``full`` after the handoff boundary (``full_cadence_from`` = W when the bootstrap head
is natural, ADR-012).

Each tick either resumes the unfinished plan or freezes a new one, then publishes it with `GoldCore.run`:

- **State** lives in the Gold head manifest's Silver identity (``kind`` = ``bprime-gold-driver-v1``): the last stream
  batch P folded in, the pinned Silver snapshot vector and the ``pending_quarters`` deferred past the clock. A
  bootstrap head has none of these: cursor −1, nothing pending, its own snapshot vector.
- **Plan** (control ``heads`` row ``gold-driver-plan:<gold namespace>``, written before `GoldCore.run`): the new
  batches B (batch id > P, in order) and the new P; the snapshot vector after B's Silver receipts; the clock; Q*;
  the new pending set; a content-addressed presence object (SHA-256) holding, for every expected source of the
  slots in [clock − 30 days, clock), whether it is present (``HISTORICAL_COMMITTED``, or ``CONSUMED`` by a batch
  <= P) and its Bronze quality, plus the (version, dataset) pairs with parser rejects kept in ledger markers
  (ADR-004 §6: the transport path never quarantines them).
- **Clock** (event time): from the head clock, advanced over every consecutive slot whose six expected sources are
  terminal as of P (``MISSING``, ``HISTORICAL_COMMITTED``, or ``CONSUMED`` by a batch <= P). A slot completed by a
  ``MISSING`` source advances it with no new batch.
- **Q\\***: pending ∪ the changed quarters of B. Quarters complete at the clock (q + 15 min <= clock) are published;
  the rest stay pending in the new head. A tick publishes when that set is non-empty or the clock advanced;
  otherwise it does nothing and the same batches are read again next tick.
- **Coverage** is derived from the frozen presence object only: no wall-clock comparison (``registered_at`` is
  wall time, the clock is event time; a replayed historical slot registered after its own slot is present), and
  no live ledger read, so a retry recomputes exactly the same coverage. The version → (dataset, slot) mapping of
  the reject rule reads the Bronze ``sources`` registrations, which never change for a registered version.

Recovery: a plan is ``PLANNED`` until its publication is accepted and the plan is marked ``DONE``.
- If the head is still the one the plan started from, the tick resumes that plan with its frozen inputs, never a
  new plan against a newer ledger state (`GoldCore.run` resumes the same publication id).
- If the head is the plan's own publication (a crash after the head swap), the plan is marked ``DONE``.
- Any other head under an unfinished plan is refused.
"""
from datetime import timedelta
import json
import os
from pathlib import Path
import signal
import sys
import time

from storage.bootstrap import coverage_policy, window_coverage
from storage.control import now
from storage.gold import utc
from storage.local import atomic_json, locked
from storage.manifests import serialize, sha256
from storage.spark import PROBES

KIND = 'bprime-gold-driver-v1'
Q = timedelta(minutes=15)
HORIZON = timedelta(days=30)          # 28 training days + the 24 h width + margin
POLICY = 'm05-v2'
TERMINAL = ('MISSING', 'CONSUMED', 'HISTORICAL_COMMITTED')
PRESENT = ('CONSUMED', 'HISTORICAL_COMMITTED')
EXPECTED = [(d, f) for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')]
SILVER_TABLES = ('observations', 'quarantine', 'events', 'mentions', 'gkg')


def stamp(t):
    return utc(t).strftime('%Y%m%d%H%M%S')


def iso(t):
    return utc(t).isoformat()


# -- pure rules (unit-tested) -------------------------------------------------------------------------------------
def as_of_batch(rows, batch_id):
    """Ledger rows as the pinned batch P sees them: a version CONSUMED by a later batch is not consumed yet."""
    out = []
    for r in rows:
        if r['state'] == 'CONSUMED' and int((r.get('consumed') or {}).get('batch_id', -1)) > batch_id:
            r = {**r, 'state': 'PUBLISHED'}
        out.append(r)
    return out


def advance_clock(rows, clock):
    """The clock after every consecutive slot from ``clock`` whose six expected sources are terminal."""
    slots = {}
    for r in rows:
        slots.setdefault(r['slot'], {})[(r['dataset'], r['feed'])] = r['state']
    clock = utc(clock)
    while True:
        states = slots.get(stamp(clock))
        if not states or any(states.get(k) not in TERMINAL for k in EXPECTED):
            return clock
        clock += Q


def split_quarters(pending, new, clock, start):
    """(publish, pending, outside): quarters complete at the clock, the rest deferred, and those before the range."""
    clock, start = utc(clock), utc(start)
    quarters = sorted({utc(q) for q in (*pending, *new)})
    return ([q for q in quarters if start <= q and q + Q <= clock],
            [q for q in quarters if start <= q and q + Q > clock],
            [q for q in quarters if q < start])


def presence(rows, sources, clock):
    """{'dataset|feed|slot': [present, quality_complete]} for ledger rows of slots before the clock.

    Present: ``HISTORICAL_COMMITTED`` or ``CONSUMED`` (rows already seen as of P). Quality follows the selection rule
    (`storage.coverage`): the Bronze registration is not DEGRADED and records no rejects. No ``registered_at``
    test: that is wall-clock time and the clock is event time."""
    def good(row):
        q = (row or {}).get('quality')
        return q != 'DEGRADED' and (not isinstance(q, dict) or not q.get('rejected'))
    registered = {s['id']: s for s in sources}
    limit = stamp(clock)
    out = {}
    for r in rows:
        if r['slot'] >= limit:
            continue
        present = r['state'] in PRESENT
        out[f"{r['dataset']}|{r['feed']}|{r['slot']}"] = [present, good(registered.get(r['file_version_id'])) if present else True]
    return out


def marker_rejects(rows):
    """(file_version_id, dataset) of consumed versions whose ledger marker records parser rejects."""
    return sorted({(r['file_version_id'], r['dataset']) for r in rows
                   if r['state'] == 'CONSUMED' and r.get('marker') and r['marker']['counts']['rejected']})


def lookup(frozen):
    def find(dataset, feed, slot):
        value = frozen.get(f'{dataset}|{feed}|{slot}')
        return (False, True) if value is None else (bool(value[0]), bool(value[1]))
    return find


def vector_after(vector, batches):
    """The Silver snapshot vector after the batches' committed receipts (tables a batch did not commit keep theirs)."""
    vector = {name: dict(receipt) for name, receipt in vector.items()}
    for batch in batches:
        for name, snapshot in batch['result'].get('receipts', {}).items():
            if snapshot is not None and name in vector:
                vector[name]['snapshot_id'] = snapshot
    return vector


# -- driver ---------------------------------------------------------------------------------------------------------
class Driver:
    """One tick at a time; every external effect goes through the injected collaborators (unit tests fake them).

    control: `get`/`put` on ``heads``; core(manifest) → a Gold core for the head; read_batches(after) → stream batch
    rows (batch_id, result) in order; read_ledger(from_slot) → ledger rows; read_sources(ids) → the Bronze
    registrations of those version ids;
    store: `create(uri, raw, sha, size)` / `read(uri)`; frames(vector) → pinned Silver frames."""

    def __init__(self, config, handoff, *, control, core, read_batches, read_ledger, read_sources, store, frames,
                 manifest_root, fault=lambda point: None):
        self.config, self.handoff, self.control, self.core = config, handoff, control, core
        self.read_batches, self.read_ledger, self.read_sources = read_batches, read_ledger, read_sources
        self.store, self.frames, self.fault = store, frames, fault
        self.root = manifest_root.rstrip('/')
        self.plan_key = 'gold-driver-plan:' + handoff['gold_namespace']

    def head(self):
        core = self.core(None)
        head = core.head()
        if not head:
            raise RuntimeError('No Gold core head: the bootstrap publication must exist before the driver runs')
        return head, core.manifest(head['manifest_ref'])

    def state(self, manifest):
        silver = manifest['silver']
        if silver.get('kind') == KIND:
            return silver['batch_id'], silver['pending_quarters'], silver['snapshot_vector']
        if silver.get('namespace') != self.handoff['silver_namespace']:
            raise RuntimeError('Gold head was not published from the handed-off Silver namespace')
        return -1, [], silver['snapshot_vector']

    def tick(self):
        head, manifest = self.head()
        plan = self.control.get('heads', self.plan_key)
        if plan and plan['state'] == 'PLANNED':
            if plan['head_publication'] == head['publication_id']:
                return self.execute(plan, manifest, resumed=True)
            if manifest['silver'] == plan['identity']:
                return self.finish(plan, head, recovered=True)
            raise RuntimeError('The Gold head moved under an unfinished driver plan')
        plan = self.plan(head, manifest)
        if plan is None:
            return {'state': 'IDLE', 'clock': manifest['clock'], 'cursor': self.state(manifest)[0]}
        self.control.put('heads', self.plan_key, plan)
        self.fault('PLANNED')
        return self.execute(plan, manifest)

    def plan(self, head, manifest):
        cursor, pending, vector = self.state(manifest)
        batches = self.read_batches(cursor)
        pinned = batches[-1]['batch_id'] if batches else cursor
        head_clock = utc(manifest['clock'])
        rows = as_of_batch(self.read_ledger(stamp(head_clock - HORIZON)), pinned)
        clock = advance_clock(rows, head_clock)
        changed = [q for b in batches for q in b['result'].get('changed_quarters', [])]
        publish, deferred, outside = split_quarters(pending, changed, clock, manifest['range_start'])
        if not publish and clock == head_clock:
            return None
        present = sorted({r['file_version_id'] for r in rows if r['state'] in PRESENT and r['slot'] < stamp(clock)})
        frozen = {'schema': KIND + ':presence', 'clock': iso(clock), 'batch_id': pinned,
                  'presence': presence(rows, self.read_sources(present), clock), 'marker_rejects': marker_rejects(rows)}
        raw = serialize(frozen)
        digest = sha256(raw)
        uri = f"{self.root}/gold-driver/{self.handoff['gold_namespace']}/presence-{digest}.json"
        self.store.create(uri, raw, digest, len(raw))
        identity = {'kind': KIND, 'stream_id': self.config['stream_id'], 'ledger_id': self.handoff['ledger_id'],
                    'silver_namespace': self.handoff['silver_namespace'], 'batch_id': pinned,
                    'snapshot_vector': vector_after(vector, batches), 'pending_quarters': [iso(q) for q in deferred],
                    'presence': {'uri': uri, 'sha256': digest}}
        return {'id': self.plan_key, 'kind': KIND, 'state': 'PLANNED', 'head_publication': head['publication_id'],
                'identity': identity, 'clock': iso(clock), 'changed_quarters': [iso(q) for q in publish],
                'outside_range': [iso(q) for q in outside], 'batches': [b['batch_id'] for b in batches],
                'created_at': now()}

    def execute(self, plan, manifest, resumed=False):
        from storage.gold_core import SilverSnapshot
        identity = plan['identity']
        raw = self.store.read(identity['presence']['uri'])
        if sha256(raw) != identity['presence']['sha256']:
            raise ValueError('Driver presence object checksum mismatch')
        frozen = json.loads(raw)
        frames = self.frames(identity['snapshot_vector'])
        find, rejects = lookup(frozen['presence']), [tuple(r) for r in frozen['marker_rejects']]

        def coverage(all_ends):
            # The reject rule reads only the registrations of the versions it maps (Step 3 fix #3).
            return coverage_policy(window_coverage(find, all_ends, training=False), frames, self.read_sources,
                                   POLICY, rejects)
        core = self.core(manifest)
        result = core.run(SilverSnapshot(identity, frames), [utc(q) for q in plan['changed_quarters']],
                          clock=utc(plan['clock']), coverage=coverage)
        if result.get('generation_state') != 'ACCEPTED':
            plan.update(state='FAILED', publication=result.get('id'), failed_at=now(),
                        reason=f"{result.get('generation_state')} {result.get('rejection_reason', '')}".strip())
            self.control.put('heads', self.plan_key, plan)
            raise RuntimeError('Gold core publication not accepted: ' + plan['reason'])
        head, _ = self.head()
        return self.finish(plan, head, resumed=resumed)

    def finish(self, plan, head, resumed=False, recovered=False):
        plan.update(state='DONE', publication=head['publication_id'], completed_at=now())
        self.control.put('heads', self.plan_key, plan)
        return {'state': 'PUBLISHED', 'resumed': resumed, 'recovered': recovered, 'publication': head['publication_id'],
                'clock': plan['clock'], 'cursor': plan['identity']['batch_id'],
                'changed_quarters': len(plan['changed_quarters']),
                'pending_quarters': len(plan['identity']['pending_quarters'])}


# -- process --------------------------------------------------------------------------------------------------------
def frames_at(spark, namespace, vector):
    """Silver tables read at the pinned snapshot ids (the same projection as `Silver.read_head`)."""
    from pyspark.sql.types import StructType
    frames = {}
    for name in SILVER_TABLES:
        receipt = vector[name]
        if receipt.get('snapshot_id') is None:
            frames[name] = spark.createDataFrame([], StructType.fromJson(json.loads(receipt['schema_json'])))
            continue
        columns = [f['name'] for f in json.loads(receipt['schema_json'])['fields']]
        frames[name] = (spark.read.format('iceberg').option('versionAsOf', receipt['snapshot_id'])
                        .load(f'lake.{namespace}.{name}').select(columns))
    return frames


def persistence_mode():
    """`full` (audited) unless the owner-approved experiment flag selects `lean` for incremental publications."""
    from storage.gold_core import lean_incremental_allowed
    return 'lean' if lean_incremental_allowed() else 'full'


def event_log():
    directory = os.environ.get('BPRIME_EVENT_LOG')
    return {'spark.eventLog.enabled': 'true', 'spark.eventLog.dir': directory} if directory else {}


def run(config_path, run_dir, ivy, *, once=False, seconds=None, fault_spec=None):
    from dataclasses import replace
    from storage.config import Settings
    from storage.control import Control
    from storage.gold_core import GoldCore
    from storage.handoff import read as read_handoff
    from storage.objects import Objects
    from storage.spark import session
    config = json.loads(Path(config_path).read_text())
    if config.get('schema') != KIND or not config.get('stream_id') or not config.get('ledger_id'):
        raise ValueError('Unsupported Gold driver configuration')
    run_dir = Path(run_dir).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    stop = []
    handlers = {s: signal.signal(s, lambda *_: stop.append(1)) for s in (signal.SIGINT, signal.SIGTERM)}
    # POINT[:kill|raise]; Gold core points carry their own colon (GOLD:manifest, GOLD:accepted).
    stage, _, mode = (fault_spec or '').rpartition(':')
    if mode not in ('kill', 'raise'):
        stage, mode = fault_spec or '', 'raise'

    def fault(point):
        if point != stage:
            return
        marker = run_dir / f'injected-{stage.replace(":", "_")}.json'
        if marker.exists():
            return   # one-shot: the restarted process passes the same boundary normally
        atomic_json(marker, {'stage': stage, 'mode': mode or 'raise', 'pid': os.getpid(), 'at': now()})
        if mode == 'kill':
            os._exit(137)
        raise InterruptedError('Injected failure at ' + stage)

    settings = Settings.environment('CANONICAL')
    control = Control(settings.control_dsn)
    handoff = read_handoff(control, config['ledger_id'])
    if handoff is None:
        raise RuntimeError('No handoff record for ledger ' + config['ledger_id'])
    settings = replace(settings, namespace=handoff['silver_namespace'])
    objects = Objects(settings, role='OWNER')
    spark = session(settings, options={'spark.jars.ivy': str(Path(ivy).resolve()), 'spark.ui.enabled': 'false',
                                       'spark.driver.memory': os.environ.get('BPRIME_GOLD_DRIVER_MEMORY', os.environ.get('BPRIME_DRIVER_MEMORY', '1500m')),
                                       'spark.sql.shuffle.partitions': '2', 'spark.sql.catalog.lake.cache-enabled': 'false',
                                       **event_log()})
    boundary = utc(handoff['watermark'])

    def core(manifest):
        # The boundary applies when the head is natural (the switch) or already carries one; a full-cadence
        # bootstrap head needs none.
        cadence_from = None
        if manifest is not None and (manifest.get('full_cadence_from') or manifest['output_cadence'] == 'natural'):
            cadence_from = boundary
        return GoldCore(spark, control, objects, namespace=handoff['gold_namespace'], manifest_root=settings.warehouse,
                        files_per_day=config.get('files_per_day', 1), mode=persistence_mode(), cadence='full',
                        full_cadence_from=cadence_from, fault=lambda point: fault('GOLD:' + point))

    def read_batches(after):
        return control.connection.execute(
            'SELECT batch_id, result FROM m04.stream_batches WHERE stream_id=%s AND batch_id>%s ORDER BY batch_id',
            (config['stream_id'], after)).fetchall()

    probe = {'sources_calls': 0, 'sources_s': 0.0, 'sources_rows': 0}

    def read_sources(ids):
        # Step 3 fix #3: only the registrations of the named versions (was: the whole Bronze `sources` table).
        began = time.monotonic()
        rows = [r['payload'] for r in control.connection.execute(
            'SELECT payload FROM m04.sources WHERE id = ANY(%s)', (list(ids),)).fetchall()] if ids else []
        probe.update(sources_calls=probe['sources_calls'] + 1, sources_rows=len(rows),
                     sources_s=round(probe['sources_s'] + time.monotonic() - began, 4))
        return rows

    def read_ledger(from_slot):
        return control.connection.execute(
            'SELECT dataset, feed, slot, state, file_version_id, marker, consumed FROM m04.slot_ledger '
            'WHERE ledger_id=%s AND slot>=%s', (config['ledger_id'], from_slot)).fetchall()

    status = {'kind': KIND, 'state': 'STARTING', 'pid': os.getpid(), 'started_at': now(), 'ticks': 0}
    exit_status = 1
    try:
        with locked(run_dir / 'driver-lock'), control.lock('gold-driver:' + handoff['gold_namespace']):
            driver = Driver(config, handoff, control=control, core=core, read_batches=read_batches,
                            read_ledger=read_ledger, read_sources=read_sources, store=objects,
                            frames=lambda vector: frames_at(spark, handoff['silver_namespace'], vector),
                            manifest_root=settings.warehouse, fault=fault)
            deadline = time.monotonic() + seconds if seconds else None
            while not stop and (deadline is None or time.monotonic() < deadline):
                began, before = time.monotonic(), dict(PROBES['committed_step'])
                result = driver.tick()
                result['timings'] = {'tick_s': round(time.monotonic() - began, 3), **{
                    f'committed_step_{k}': round(PROBES['committed_step'][k] - before[k], 3)
                    for k in ('calls', 'seconds', 'snapshots')}}
                if result['state'] != 'IDLE':
                    with (run_dir / 'ticks.jsonl').open('a') as log:   # one line per publication (Step 3 measurement)
                        log.write(json.dumps({**result, 'at': now()}) + '\n')
                status.update(state=result['state'], last=result, ticks=status['ticks'] + 1, last_tick_at=now(),
                              probes={**probe, **{f'committed_step_{k}': v for k, v in PROBES['committed_step'].items()}})
                atomic_json(run_dir / 'status.json', status)
                if once and result['state'] == 'IDLE':
                    break
                if result['state'] == 'IDLE':
                    time.sleep(config.get('tick_seconds', 5))
            status.update(state='STOPPED', stopped_at=now())
            exit_status = 0
    except BaseException as exc:
        status.update(state='FAILED', error=type(exc).__name__ + ': ' + str(exc)[:500], failed_at=now())
        raise
    finally:
        atomic_json(run_dir / 'status.json', status)
        for s, h in handlers.items():
            signal.signal(s, h)
        spark.stop()
        control.close()
    return exit_status


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('config')
    parser.add_argument('run_dir')
    parser.add_argument('ivy')
    parser.add_argument('--once', action='store_true', help='tick until there is nothing to publish, then exit')
    parser.add_argument('--seconds', type=float)
    parser.add_argument('--fault')
    a = parser.parse_args(argv)
    return run(a.config, a.run_dir, a.ivy, once=a.once, seconds=a.seconds, fault_spec=a.fault)


if __name__ == '__main__':
    sys.exit(main())
