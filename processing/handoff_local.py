"""B′ local bootstrap-to-stream handoff qualification (data flow §6; Step 2, 2026-12-14).

Real local services only: PostgreSQL (a throwaway control database from `stream_database`), SeaweedFS S3, Kafka.
Per-run fixture dates (2045 + key), so Bronze never collides with earlier runs.

A   natural-cadence bootstrap over [start, W) with ledger L (Gold persistence `full`): sources < W
    HISTORICAL_COMMITTED.
H   Kafka topics already hold legacy messages. Publishing a slot ≥ W is refused until the handoff record exists;
    `storage.handoff.record` takes the per-partition end offsets; the stream starts from them on A's Silver
    namespace; a re-ingested pre-W source is neither re-published nor re-processed; slots ≥ W are CONSUMED.
D   Gold driver (`processing.streaming.gold_driver`, a separate process) on A's Gold namespace, full cadence after
    W (`full_cadence_from`): killed after its manifest is written (before the head swap); the ledger and the
    stream move on; restarted, it resumes the frozen plan (not a newer one) and is killed right after the head
    swap; restarted again it marks that plan done and publishes the rest.
B   reference: one bootstrap over [start, W2) in fresh namespaces, cadence full with `gold_full_cadence_from` = W.
S/G A + stream + driver == B: Silver tables exactly (quarantine per ADR-004 §6), all 8 Gold core tables row by row
    (generation_id excluded) and their manifest receipts.

The fixture order puts index 0 before W and indices 1–3 after it, so the DISPUTED payload conflict, the rule (c)
mention, RECORD_ID_REUSED, the parser and typed rejects, a valid-empty and a MISSING source cross or follow W.

Usage: python -m processing.handoff_local RESULT_DIR IVY
"""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from storage.local import atomic_json, now
from .bprime_fixtures import archive, slots_from
from .qualification import Checks

ROOT = Path(__file__).resolve().parent.parent
DATASETS, FEEDS = ('events', 'mentions', 'gkg'), ('main', 'translingual')
Q = timedelta(minutes=15)


class Run:
    def __init__(self, directory, ivy):
        from .bprime_local import Harness, stream_database
        self.dir, self.ivy = Path(directory).resolve(), ivy
        self.key = uuid.uuid4().hex[:10]
        self.db, self.superuser, dsns = stream_database('hl_' + self.key)
        dsns.pop('owner')
        os.environ.update(dsns)                     # this process and every child use the isolated database
        os.environ['M04_SCRATCH'] = str(self.dir / 'scratch')
        day = datetime(2045, 1, 1) + timedelta(days=int(self.key, 16) % 3000)
        self.start = day.replace(tzinfo=timezone.utc)
        self.pre = slots_from(day.strftime('%Y%m%d'), 8)                  # 00:00 .. 01:45
        self.post = [(day + timedelta(hours=2) + k * Q).strftime('%Y%m%d%H%M%S') for k in range(4)]
        self.W, self.W2 = self.start + timedelta(hours=2), self.start + timedelta(hours=3)
        self.order = [self.pre[7], self.post[0], self.post[1], self.post[2], *self.pre[:7], self.post[3]]
        self.missing = {('mentions', 'translingual', self.order[3])}
        self.h = Harness(self.dir, ivy)                                   # topics, publisher, ledger L, stream plumbing
        from storage.coverage import Coverage
        self.cov = Coverage(self.h.ic)
        self.driver_dir = self.dir / 'driver'
        self.driver_config = self.dir / 'driver.json'
        self.processes = []

    # -- sources --------------------------------------------------------------------------------------------------
    def source(self, d, f, slot):
        return archive(self.dir / 'archives', d, f, slot, slots=self.order)

    def promote(self, slot):
        for d in DATASETS:
            for f in FEEDS:
                if (d, f, slot) not in self.missing:
                    self.h.writer.promote(*self.source(d, f, slot))

    def ingest(self, d, f, slot, **options):
        from storage.ledger import ingest
        if (d, f, slot) in self.missing:
            return self.h.ledger.missing(d, f, slot, {'kind': 'synthetic-upstream-absence'})
        return ingest(self.h.writer, self.h.ledger, self.h.publisher, self.h.epoch, *self.source(d, f, slot), **options)

    def ingest_slot(self, slot):
        for d in DATASETS:
            for f in FEEDS:
                self.ingest(d, f, slot, require_handoff=True)

    # -- processes --------------------------------------------------------------------------------------------------
    def spec(self, tag, selection, watermark, **over):
        return {'schema': 'bprime-bootstrap-v1', 'bootstrap_id': f'hl_{tag}_{self.key}', 'selection_id': selection,
                'start': self.start.isoformat(), 'watermark': watermark.isoformat(),
                'silver_namespace': f'hls_{tag}_{self.key}', 'gold_namespace': f'hlg_{tag}_{self.key}',
                'quality_policy': 'm05-v2', 'output_contract': 'm05-v3', 'oracle_ends': 'watermark', 'partitions': 4,
                'gold_mode': 'full', **over}

    def bootstrap(self, spec):
        path = self.dir / f"{spec['bootstrap_id']}.json"
        atomic_json(path, spec)
        return self.process(spec['bootstrap_id'], [sys.executable, '-m', 'storage.bootstrap', str(path), '--ivy', self.ivy])

    def driver(self, name, *extra):
        return self.process(name, [sys.executable, '-m', 'processing.streaming.gold_driver', str(self.driver_config),
                                   str(self.driver_dir), self.ivy, '--once', *extra])

    def process(self, name, cmd, timeout=1800):
        (self.dir / 'logs').mkdir(exist_ok=True)
        began = time.monotonic()
        code = subprocess.run(cmd, cwd=ROOT, stdout=(self.dir / 'logs' / (name + '.log')).open('wb'),
                              stderr=subprocess.STDOUT, timeout=timeout).returncode
        self.processes.append({'name': name, 'exit_code': code, 'seconds': round(time.monotonic() - began, 1)})
        return code

    def record(self, spec):
        return self.h.cc.get('heads', 'bootstrap:' + spec['bootstrap_id']) or {}

    def gold_head(self, namespace):
        head = self.h.cc.get('heads', 'gold-core:' + namespace)
        return head, self.h.cc.get('heads', 'gold-driver-plan:' + namespace)


def legacy_messages(h):
    from confluent_kafka import Producer
    producer = Producer({'bootstrap.servers': h.bootstrap})
    for topic in h.topics:
        for partition in range(3):
            for k in range(1 + partition):
                producer.produce(topic, partition=partition, key=f'legacy-{k}', value=json.dumps(
                    {'file_version_id': 'legacy-' + uuid.uuid4().hex, 'record_id': f'l{k}', 'payload': 'old epoch'}).encode())
    producer.flush(30)


def scenario(r, checks):
    from storage import handoff
    from storage.ledger import HandoffRequired
    h = r.h
    out = {}
    # ---- A: natural bootstrap [start, W) with ledger L ------------------------------------------------------------
    for slot in r.pre:
        r.promote(slot)
    r.cov.create('hlA_' + r.key, r.start, r.W)
    r.cov.reconcile('hlA_' + r.key, h.writer)
    a = r.spec('a', 'hlA_' + r.key, r.W, ledger_id=h.ledger_id, gold_cadence='natural')
    code = r.bootstrap(a)
    rec = r.record(a)
    checks.add('A', 'natural-cadence bootstrap [start, W) COMPLETE (Gold persistence full, ledger L)',
               code == 0 and rec.get('state') == 'COMPLETE', exit=code, state=rec.get('state'),
               failed=rec.get('validation', {}).get('failed'))
    pre_states = {f"{x['slot']}/{x['dataset']}/{x['feed']}": x['state'] for x in h.view.rows()}
    checks.add('A', 'every source < W HISTORICAL_COMMITTED (48)', len(pre_states) == 48 and
               set(pre_states.values()) == {'HISTORICAL_COMMITTED'}, rows=len(pre_states))
    # ---- H: legacy messages, publish gate, handoff record, stream -------------------------------------------------
    legacy_messages(h)
    before = h.end_offsets()
    first = r.post[0]
    try:
        r.ingest('events', 'main', first, require_handoff=True)
        refused = None
    except HandoffRequired as exc:
        refused = str(exc)
    checks.add('H', 'publishing a slot >= W before the handoff record is refused; source stays ACQUIRED, Kafka unchanged',
               refused is not None and h.state('events', 'main', first) == 'ACQUIRED' and h.end_offsets() == before,
               error=refused, state=h.state('events', 'main', first))
    record = handoff.record(h.cc, h.admin, bootstrap_id=a['bootstrap_id'], topics=h.topics)
    again = handoff.record(h.cc, h.admin, bootstrap_id=a['bootstrap_id'], topics=h.topics)
    expected = {t: {str(p): before[f'{t}:{p}'] for p in range(3)} for t in h.topics}
    checks.add('H', 'handoff record: bootstrap, W, end offsets after the legacy messages; an identical repeat returns it',
               record['starting_offsets'] == expected and again == record and record['watermark'] == a['watermark']
               and all(v > 0 for parts in expected.values() for v in parts.values()),
               starting_offsets=record['starting_offsets'])
    config = handoff.stream_config(record, stream_id='hl-stream-' + r.key, bootstrap=h.bootstrap,
                                   max_offsets=20000, trigger_seconds=2, tick_seconds=3)
    atomic_json(h.config, config)
    h.namespace = a['silver_namespace']
    h.start()
    h.wait(lambda: h.status().get('state') in ('RUNNING', 'IDLE'), 300, 'stream running')
    offsets = h.end_offsets()
    again = r.ingest('events', 'main', r.pre[7])
    checks.add('H', 'a pre-W source re-ingested: recorded HISTORICAL_COMMITTED row returned, no Kafka write',
               again['state'] == 'HISTORICAL_COMMITTED' and h.end_offsets() == offsets, state=again['state'])
    for slot in r.post[:3]:
        r.ingest_slot(slot)
    h.wait(lambda: all(h.slot_complete(s) for s in r.post[:3]), 600, 'slots W..W+2 complete')
    # ---- D: Gold driver crash before the head swap ----------------------------------------------------------------
    atomic_json(r.driver_config, {'schema': 'bprime-gold-driver-v1', 'stream_id': config['stream_id'],
                                  'ledger_id': h.ledger_id, 'tick_seconds': 2})
    boot_head, _ = r.gold_head(a['gold_namespace'])
    code = r.driver('driver-1-kill-before-swap', '--fault', 'GOLD:manifest:kill')
    head, plan = r.gold_head(a['gold_namespace'])
    frozen = plan and plan.get('clock')
    checks.add('D', 'driver killed after its manifest, before the head swap: head unchanged, plan PLANNED',
               code == 137 and head == boot_head and plan and plan['state'] == 'PLANNED' and
               frozen == (r.W + 3 * Q).isoformat(), exit=code, plan_state=plan and plan['state'], plan_clock=frozen)
    # the ledger and the stream move on before the restart
    r.ingest_slot(r.post[3])
    h.wait(lambda: h.slot_complete(r.post[3]), 600, 'slot W+3 complete')
    code = r.driver('driver-2-kill-after-swap', '--fault', 'GOLD:accepted:kill')
    head, plan2 = r.gold_head(a['gold_namespace'])
    checks.add('D', 'restart resumes the frozen plan (same clock, batches and presence), killed right after the head swap',
               code == 137 and head['publication_id'] != boot_head['publication_id'] and head['clock'] == frozen
               and plan2['state'] == 'PLANNED' and plan2['identity'] == plan['identity']
               and plan2['changed_quarters'] == plan['changed_quarters'],
               exit=code, head_clock=head['clock'], plan_state=plan2['state'])
    code = r.driver('driver-3')
    head, plan3 = r.gold_head(a['gold_namespace'])
    status = json.loads((r.driver_dir / 'status.json').read_text())
    manifest_silver = head['silver']
    checks.add('D', 'second restart: plan marked DONE after the swap, the rest published, then IDLE',
               code == 0 and plan3['state'] == 'DONE' and head['clock'] == r.W2.isoformat()
               and manifest_silver['pending_quarters'] == [] and status['state'] == 'STOPPED',
               exit=code, head_clock=head['clock'], cursor=manifest_silver.get('batch_id'),
               pending=manifest_silver.get('pending_quarters'))
    rows = h.view.rows()
    post_states = {f"{x['slot']}/{x['dataset']}/{x['feed']}": x['state'] for x in rows if x['slot'] in r.post}
    checks.add('H', 'every source >= W CONSUMED or MISSING (23 + 1); pre-W rows unchanged',
               sorted(post_states.values()).count('CONSUMED') == 23 and list(post_states.values()).count('MISSING') == 1
               and {f"{x['slot']}/{x['dataset']}/{x['feed']}": x['state'] for x in rows if x['slot'] not in r.post} == pre_states)
    batches = h.cc.connection.execute('SELECT batch_id, plan, result FROM m04.stream_batches WHERE stream_id=%s ORDER BY batch_id',
                                      (config['stream_id'],)).fetchall()
    pre_versions = {x['file_version_id'] for x in rows if x['slot'] not in r.post}
    carried = set().union(*(set(b['result'].get('versions', [])) for b in batches)) if batches else set()
    checks.add('H', 'stream batches start at the handoff offsets and carry no pre-W version',
               batches and batches[0]['plan']['offsets']['start'] == record['starting_offsets'] and not carried & pre_versions,
               batches=len(batches))
    out['changed_quarters'] = sorted(set().union(*(set(b['result']['changed_quarters']) for b in batches)))
    checks.add('H', 'graceful stream stop', h.stop() == 0)
    # ---- B: one reference bootstrap over [start, W2) with the same boundary ---------------------------------------
    r.cov.create('hlB_' + r.key, r.start, r.W2)
    for d, f, slot in r.missing:
        r.cov.record('hlB_' + r.key, d, f, slot, 'MISSING', {'reason': 'synthetic upstream absence'})
    r.cov.reconcile('hlB_' + r.key, h.writer)
    b = r.spec('b', 'hlB_' + r.key, r.W2, gold_cadence='full', gold_full_cadence_from=r.W.isoformat())
    code = r.bootstrap(b)
    rec = r.record(b)
    checks.add('B', 'reference bootstrap [start, W2), full cadence after W, COMPLETE (oracle reconciled at W2)',
               code == 0 and rec.get('state') == 'COMPLETE', exit=code, state=rec.get('state'),
               failed=rec.get('validation', {}).get('failed'))
    out['compare'] = compare(r, a, b, rows, checks)
    return out


def compare(r, a, b, rows, checks):
    from storage.gold import multiset_digest
    from storage.gold_core import GoldCore, ORDER
    from storage.objects import Objects
    from storage.spark import session
    h = r.h
    spark = session(h.canonical, options={'spark.jars.ivy': str(Path(r.ivy).resolve()), 'spark.ui.enabled': 'false',
                                          'spark.sql.catalog.lake.cache-enabled': 'false',
                                          'spark.sql.autoBroadcastJoinThreshold': '-1'})
    out = {}
    try:
        def table(ns, n):
            t = spark.table(f'lake.{ns}.{n}')
            return t.drop(*[c for c in ('ingested_at', 'raw_b64') if c in t.columns])
        for n in ('observations', 'events', 'mentions', 'gkg'):
            x, y = table(a['silver_namespace'], n), table(b['silver_namespace'], n)
            diff = (x.exceptAll(y).count(), y.exceptAll(x).count())
            k = 'row_id' if n == 'observations' else 'business_key'
            dup = x.groupBy(k).count().filter('count>1').count()
            checks.add('S', f'Silver {n}: bootstrap A + stream == bootstrap B (all columns but ingested_at/raw_b64)',
                       x.schema == y.schema and diff == (0, 0) and dup == 0, rows=x.count(), reference_rows=y.count(),
                       only_a=diff[0], only_b=diff[1], duplicate_keys=dup)
        x, y = table(a['silver_namespace'], 'quarantine'), table(b['silver_namespace'], 'quarantine')
        only_a, only_b = x.exceptAll(y), y.exceptAll(x)
        persisted = {(v['file_version_id'], int(n), reason) for v in rows if v['state'] == 'CONSUMED'
                     for n, reason in v['marker']['rejected']}
        got = {(v.file_version_id, v.row_number, v.rejection_reason) for v in only_b.collect()}
        checks.add('S', 'Silver quarantine: A + stream == B except the post-W parser rejects kept in markers (ADR-004 §6)',
                   only_a.count() == 0 and got == persisted and only_b.count() == len(persisted) and persisted,
                   rows=x.count(), reference_rows=y.count(), only_a=only_a.count(), only_b=only_b.count(),
                   persisted_post_w_rejects=len(persisted))
        status = {v['status']: v['count'] for v in table(a['silver_namespace'], 'events').groupBy('status').count().collect()}
        reused = table(a['silver_namespace'], 'gkg').filter("array_contains(quality_flags,'RECORD_ID_REUSED')").count()
        checks.add('S', 'cross-W cases exercised: DISPUTED event, RECORD_ID_REUSED', status.get('DISPUTED', 0) > 0 and reused > 0,
                   events_status=status, record_id_reused=reused)
        objects = Objects(h.canonical, role='OWNER')
        cores = {s: GoldCore(spark, h.cc, objects, namespace=spec['gold_namespace'], manifest_root=h.canonical.warehouse)
                 for s, spec in (('a', a), ('b', b))}
        (ma, fa), (mb, fb) = cores['a'].read(), cores['b'].read()
        checks.add('G', 'Gold heads: same range and clock; A switched to full cadence at W, B built with the same boundary',
                   ma['clock'] == mb['clock'] == r.W2.isoformat() and ma['range_start'] == mb['range_start']
                   and ma.get('full_cadence_from') == mb.get('full_cadence_from') == r.W.isoformat()
                   and ma['output_cadence'] == mb['output_cadence'] == 'full',
                   clock=[ma['clock'], mb['clock']], full_cadence_from=[ma.get('full_cadence_from'), mb.get('full_cadence_from')])
        for n in ORDER:
            x, y = fa[n], fb[n]
            if 'generation_id' in x.columns:          # the publication id differs by namespace and publication
                x, y = x.drop('generation_id'), y.drop('generation_id')
            diff = (x.exceptAll(y).count(), y.exceptAll(x).count())
            same_digest = multiset_digest(x) == multiset_digest(y)
            receipt_a, receipt_b = ma['tables'][n], mb['tables'][n]
            hashes_equal = receipt_a['content_hash'] == receipt_b['content_hash']
            has_generation = 'generation_id' in fa[n].columns
            checks.add('G', f'Gold {n}: A (bootstrap + driver) == B row by row; receipts consistent',
                       diff == (0, 0) and same_digest and receipt_a['row_count'] == receipt_b['row_count']
                       and (hashes_equal or has_generation),
                       rows=x.count(), reference_rows=y.count(), only_a=diff[0], only_b=diff[1],
                       receipt_rows=[receipt_a['row_count'], receipt_b['row_count']], manifest_hash_equal=hashes_equal,
                       hash_covers_generation_id=has_generation)
            out[n] = {'rows': receipt_a['row_count'], 'manifest_hash_equal': hashes_equal}
    finally:
        spark.stop()
    return out


def main(directory, ivy):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    checks = Checks(directory / 'result.json')
    begun = time.monotonic()
    r = Run(directory, ivy)
    result = {'started_at': now(), 'key': r.key, 'control_database': r.db, 'ledger_id': r.h.ledger_id,
              'range': [r.start.isoformat(), r.W.isoformat(), r.W2.isoformat()]}
    try:
        result.update(scenario(r, checks))
    except BaseException as exc:
        result['error'] = type(exc).__name__ + ': ' + str(exc)[:2000]
        raise
    finally:
        result.update(finished_at=now(), duration_seconds=time.monotonic() - begun, processes=r.processes + r.h.processes,
                      checks=checks.items, summary=checks.summary())
        atomic_json(directory / 'result.json', result)
        r.h.close()
    return 0 if not result['summary']['failed'] else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1], sys.argv[2]))
