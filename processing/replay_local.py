"""B′ local controlled-rate replay baseline (Step 3, ADR-009 measurement; as-is, before the hot-spot fixes).

Real local services only: PostgreSQL (a throwaway control database), a SeaweedFS S3 endpoint for this run only
(``M04_S3_ENDPOINT``), Kafka. Input: real GDELT archives in a local directory (``ARCHIVES/<slot>/<official name>``),
registered into this run's Bronze. A source with no file is recorded MISSING in the selections.

1. natural-cadence bootstrap over [start, W) with a ledger (Gold persistence `full`; oracle reconciliation off: this
   is a measurement run, correctness is qualified by `processing.handoff_local`);
2. handoff record, stream (`processing.streaming.incremental`) and Gold driver (`processing.streaming.gold_driver`),
   both with Spark event logs (``BPRIME_EVENT_LOG``);
3. the replay feeder (`processing.streaming.replay_feeder`) publishes [W, end) at ``--rate`` slots per minute;
4. a sampler records, every few seconds: free memory and swap, free disk, the stream and driver process-tree RSS,
   Kafka lag, the Gold head clock, and per Silver/Gold table the Iceberg metadata (snapshots, data and delete files,
   metadata file size, from the JDBC catalog and the current metadata JSON);
5. once the Gold head clock reaches ``end``, both processes stop, and the report joins feeder, stream batch, driver
   tick and sampler lines, then reads every Gold publication at its pinned snapshot to trace the top burst.

Usage: python -m processing.replay_local RESULT_DIR IVY ARCHIVES START W END [--rate N]
"""
from datetime import datetime, timedelta, timezone
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
import uuid

from storage.local import atomic_json, now
from .qualification import Checks

ROOT = Path(__file__).resolve().parent.parent
FEEDS = [(d, f) for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')]
Q = timedelta(minutes=15)


def utc(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00')).astimezone(timezone.utc)


def slots(start, end):
    t, out = start, []
    while t < end:
        out.append(t.strftime('%Y%m%d%H%M%S'))
        t += Q
    return out


def tree_rss_mb(pid):
    """Resident memory of a process and all its descendants (/proc; the Spark JVM is a child of the Python driver)."""
    total, stack = 0, [pid]
    while stack:
        p = stack.pop()
        try:
            for line in Path(f'/proc/{p}/status').read_text().splitlines():
                if line.startswith('VmRSS:'):
                    total += int(line.split()[1])
            for task in Path(f'/proc/{p}/task').iterdir():
                children = (task / 'children').read_text().split()
                stack.extend(int(c) for c in children)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    return round(total / 1024, 1)


def meminfo():
    values = {}
    for line in Path('/proc/meminfo').read_text().splitlines():
        key, value = line.split(':', 1)
        values[key] = int(value.split()[0])
    return {'available_mb': values['MemAvailable'] // 1024, 'swap_used_mb': (values['SwapTotal'] - values['SwapFree']) // 1024}


class Run:
    def __init__(self, directory, ivy, archives, start, watermark, end, rate, drop_seeds=False, live_master=None):
        from .bprime_local import Harness, stream_database
        self.dir, self.ivy, self.archives = Path(directory).resolve(), ivy, Path(archives).resolve()
        self.start, self.W, self.end, self.rate, self.drop_seeds = start, watermark, end, rate, drop_seeds
        self.live_master = live_master
        self.key = uuid.uuid4().hex[:10]
        self.db, self.superuser, dsns = stream_database('rl_' + self.key)
        dsns.pop('owner')
        os.environ.update(dsns)
        os.environ['M04_SCRATCH'] = str(self.dir / 'scratch')
        self.events = self.dir / 'eventlog'
        self.events.mkdir(parents=True, exist_ok=True)
        os.environ['BPRIME_EVENT_LOG'] = 'file://' + str(self.events)
        self.h = Harness(self.dir, ivy)
        from storage.coverage import Coverage
        self.cov = Coverage(self.h.ic)
        self.processes = []
        self.missing = set()

    # -- inventory ----------------------------------------------------------------------------------------------
    def register(self, slot):
        from dataclasses import asdict
        from ingestion.downloader.sources import expected_source
        promoted = 0
        for d, f in FEEDS:
            source = expected_source(d, f, slot)
            path = self.archives / slot / source.filename
            if not path.is_file():
                self.missing.add((d, f, slot))
                continue
            raw = path.read_bytes()
            metadata = {'source': asdict(source), 'sha256': hashlib.sha256(raw).hexdigest(), 'compressed_size': len(raw),
                        'downloaded_at': now(), 'retrieval_transport': 'local-replay-seed'}
            self.h.writer.promote(metadata, path)
            promoted += 1
            if self.drop_seeds:      # the registered Bronze copy is the replay input; keep one copy on a small disk
                path.unlink()
        return promoted

    def selection(self, name, start, end):
        self.cov.create(name, start, end)
        for d, f, slot in sorted(self.missing):
            if start.strftime('%Y%m%d%H%M%S') <= slot < end.strftime('%Y%m%d%H%M%S'):
                self.cov.record(name, d, f, slot, 'MISSING', {'reason': 'no archive in the local replay input'})
        self.cov.reconcile(name, self.h.writer)
        return name

    def spawn(self, name, cmd):
        (self.dir / 'logs').mkdir(exist_ok=True)
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=(self.dir / 'logs' / (name + '.log')).open('wb'), stderr=subprocess.STDOUT)
        self.processes.append({'name': name, 'pid': proc.pid, 'started_at': now()})
        return proc

    def finish(self, proc, timeout=3600):
        code = proc.wait(timeout)
        for p in self.processes:
            if p['pid'] == proc.pid:
                p.update(exit_code=code, finished_at=now())
        return code


class Sampler(threading.Thread):
    """Samples the machine, the two Spark processes, Kafka lag, the Gold head and Iceberg metadata growth."""

    def __init__(self, run, pids, namespaces, path, interval=5.0):
        super().__init__(daemon=True)
        self.run_, self.pids, self.namespaces, self.path, self.interval = run, pids, namespaces, path, interval
        self.stop_event = threading.Event()
        self.catalog = self.s3 = None

    def iceberg(self):
        """{namespace.table: metadata summary} from the JDBC catalog and the current metadata JSON (no Spark)."""
        import boto3
        import psycopg
        from psycopg.rows import dict_row
        if self.catalog is None:
            uri = os.environ['M04_CATALOG_URI'].removeprefix('jdbc:postgresql://')
            hostport, _, db = uri.partition('/')
            host, _, port = hostport.partition(':')
            self.catalog = psycopg.connect(host=host, port=port or 5432, dbname=db, user=os.environ['M04_CATALOG_USER'],
                                           password=os.environ['M04_CATALOG_PASSWORD'], row_factory=dict_row, autocommit=True)
            self.s3 = boto3.client('s3', endpoint_url=os.environ['M04_S3_ENDPOINT'],
                                   region_name=os.environ.get('M04_S3_REGION', 'us-east-1'),
                                   aws_access_key_id=os.environ['M04_OWNER_ACCESS_KEY'],
                                   aws_secret_access_key=os.environ['M04_OWNER_SECRET_KEY'])
        rows = self.catalog.execute('SELECT table_namespace, table_name, metadata_location FROM iceberg_tables '
                                    'WHERE table_namespace = ANY(%s)', (list(self.namespaces),)).fetchall()
        out = {}
        for r in rows:
            bucket, _, key = r['metadata_location'].removeprefix('s3://').partition('/')
            body = self.s3.get_object(Bucket=bucket, Key=key)['Body'].read()
            meta = json.loads(body)
            current = next((s for s in meta.get('snapshots', []) if s['snapshot-id'] == meta.get('current-snapshot-id')), {})
            summary = current.get('summary', {})
            out[f"{r['table_namespace']}.{r['table_name']}"] = {
                'snapshots': len(meta.get('snapshots', [])), 'metadata_bytes': len(body),
                'data_files': int(summary.get('total-data-files', 0)), 'delete_files': int(summary.get('total-delete-files', 0)),
                'position_deletes': int(summary.get('total-position-deletes', 0)), 'records': int(summary.get('total-records', 0))}
        return out

    def sample(self):
        status = {}
        for name, path in (('stream', self.run_.h.run_dir / 'status.json'), ('driver', self.run_.dir / 'driver' / 'status.json')):
            try:
                status[name] = json.loads(path.read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                status[name] = {}
        head = self.run_.h.cc.get('heads', 'gold-core:' + self.namespaces[1]) or {}
        lag = status['stream'].get('kafka_lag') or {}
        line = {'at': now(), 't': time.monotonic(), **meminfo(),
                'disk_free_mb': shutil.disk_usage(self.run_.dir).free // 2**20,
                'rss_mb': {n: tree_rss_mb(p) for n, p in self.pids.items()},
                'kafka_lag': sum(lag.values()) if lag else None, 'gold_clock': head.get('clock'),
                'stream_timings': status['stream'].get('timings'), 'driver_probes': status['driver'].get('probes')}
        try:
            line['iceberg'] = self.iceberg()
        except Exception as exc:                      # sampling must never stop the run; the gap is recorded
            line['iceberg_error'] = type(exc).__name__ + ': ' + str(exc)[:200]
        with self.path.open('a') as handle:
            handle.write(json.dumps(line, default=str) + '\n')
        return line

    def run(self):
        while not self.stop_event.is_set():
            self.sample()
            self.stop_event.wait(self.interval)


def scenario(r, checks):
    from storage import handoff
    from .streaming.replay_feeder import feed, plan
    h = r.h
    out = {'range': [r.start.isoformat(), r.W.isoformat(), r.end.isoformat()], 'rate_slots_per_minute': r.rate}
    pre, post = slots(r.start, r.W), slots(r.W, r.end)
    began = time.monotonic()
    out['registered'] = {'pre': sum(r.register(s) for s in pre), 'post': sum(r.register(s) for s in post),
                         'missing': len(r.missing), 'seconds': round(time.monotonic() - began, 1)}
    sel_a = r.selection('rlA_' + r.key, r.start, r.W)
    spec = {'schema': 'bprime-bootstrap-v1', 'bootstrap_id': f'rl_a_{r.key}', 'selection_id': sel_a,
            'start': r.start.isoformat(), 'watermark': r.W.isoformat(), 'silver_namespace': f'rls_a_{r.key}',
            'gold_namespace': f'rlg_a_{r.key}', 'quality_policy': 'm05-v2', 'output_contract': 'm05-v3',
            'oracle_ends': 'watermark', 'partitions': 4, 'gold_mode': 'full', 'gold_cadence': 'natural',
            'reconcile_oracle': False, 'ledger_id': h.ledger_id}
    path = r.dir / 'bootstrap.json'
    atomic_json(path, spec)
    began = time.monotonic()
    code = r.finish(r.spawn('bootstrap', [sys.executable, '-m', 'storage.bootstrap', str(path), '--ivy', r.ivy]))
    record = h.cc.get('heads', 'bootstrap:' + spec['bootstrap_id']) or {}
    out['bootstrap'] = {'exit': code, 'state': record.get('state'), 'seconds': round(time.monotonic() - began, 1),
                        'timings': record.get('attempts', [{}])[-1].get('timings') if record.get('attempts') else None}
    checks.add('R', 'bootstrap [start, W) COMPLETE', code == 0 and record.get('state') == 'COMPLETE', **out['bootstrap'])
    if record.get('state') != 'COMPLETE':
        return out
    if r.live_master:      # stream and Gold driver run together: fewer concurrent tasks per heap on a small machine
        os.environ['M04_SPARK_MASTER'] = r.live_master
    out['live_master'] = os.environ.get('M04_SPARK_MASTER')
    out['memory'] = {k: os.environ.get(k) for k in ('BPRIME_DRIVER_MEMORY', 'BPRIME_STREAM_DRIVER_MEMORY',
                                                    'BPRIME_GOLD_DRIVER_MEMORY', 'BPRIME_EXPERIMENT_LEAN_INCREMENTAL')}
    record_h = handoff.record(h.cc, h.admin, bootstrap_id=spec['bootstrap_id'], topics=h.topics)
    config = handoff.stream_config(record_h, stream_id='rl-stream-' + r.key, bootstrap=h.bootstrap,
                                   max_offsets=200000, trigger_seconds=2, tick_seconds=3)
    atomic_json(h.config, config)
    stream = h.start()
    h.wait(lambda: h.status().get('state') in ('RUNNING', 'IDLE'), 600, 'stream running')
    atomic_json(r.dir / 'driver.json', {'schema': 'bprime-gold-driver-v1', 'stream_id': config['stream_id'],
                                         'ledger_id': h.ledger_id, 'tick_seconds': 2})
    driver = r.spawn('driver', [sys.executable, '-m', 'processing.streaming.gold_driver', str(r.dir / 'driver.json'),
                                str(r.dir / 'driver'), r.ivy])
    sampler = Sampler(r, {'stream': stream.pid, 'driver': driver.pid},
                      (spec['silver_namespace'], spec['gold_namespace']), r.dir / 'samples.jsonl')
    sampler.start()
    try:
        sel_r = r.selection('rlR_' + r.key, r.W, r.end)
        planned = plan(r.cov.snapshot(sel_r)['slots'], r.W, r.end)
        began = time.monotonic()
        summary = feed(planned, bronze=h.writer, ledger=h.ledger, publisher=h.publisher, epoch=h.epoch,
                       end_offsets=lambda: handoff.end_offsets(h.admin, h.topics), out=r.dir / 'feeder.jsonl',
                       slots_per_minute=r.rate)
        out['feeder'] = summary
        deadline = time.monotonic() + 3600
        target = r.end.isoformat()
        while time.monotonic() < deadline:
            head = h.cc.get('heads', 'gold-core:' + spec['gold_namespace']) or {}
            if head.get('clock') == target:
                break
            if stream.poll() is not None or driver.poll() is not None:
                raise RuntimeError(f'stream exit {stream.poll()}, driver exit {driver.poll()} before the Gold clock reached the end')
            time.sleep(2)
        else:
            raise TimeoutError('Gold head clock did not reach the replay end')
        out['end_to_end_seconds'] = round(time.monotonic() - began, 1)
    finally:
        sampler.stop_event.set()
        sampler.join(30)
        sampler.sample()
        for proc in (driver, stream):
            if proc.poll() is None:
                proc.send_signal(15)
        out['exits'] = {'driver': r.finish(driver, 300), 'stream': r.finish(stream, 300)}
    checks.add('R', 'replay published, consumed and published to Gold through the end; both processes stop cleanly',
               out['exits'] == {'driver': 0, 'stream': 0}, **out['exits'])
    out['spec'] = spec
    return out


def report(r, out):
    """Joins the measurement lines; then the burst timeline from every Gold publication's pinned snapshot."""
    h = r.h
    feeder = [json.loads(x) for x in (r.dir / 'feeder.jsonl').read_text().splitlines()]
    samples = [json.loads(x) for x in (r.dir / 'samples.jsonl').read_text().splitlines()]
    ticks = [json.loads(x) for x in (r.dir / 'driver' / 'ticks.jsonl').read_text().splitlines()]
    batches = h.cc.connection.execute('SELECT batch_id, created_at, result FROM m04.stream_batches WHERE stream_id=%s '
                                      'ORDER BY batch_id', ('rl-stream-' + r.key,)).fetchall()
    rows = {(x['slot'], x['dataset'], x['feed']): x for x in h.view.rows()}
    published_at = {x['slot']: utc(x['finished_at']) for x in feeder}
    total_bytes = sum(x['bytes'] for x in feeder)
    feed_seconds = out['feeder']['seconds']
    result = {'throughput': {
        'slots': len(feeder), 'compressed_mb': round(total_bytes / 2**20, 2), 'records': sum(x['records'] for x in feeder),
        'feeder_seconds': feed_seconds, 'end_to_end_seconds': out.get('end_to_end_seconds'),
        'slots_per_min_feeder': round(len(feeder) / feed_seconds * 60, 2) if feed_seconds else None,
        'slots_per_min_end_to_end': round(len(feeder) / out['end_to_end_seconds'] * 60, 2) if out.get('end_to_end_seconds') else None,
        'mb_per_s_end_to_end': round(total_bytes / 2**20 / out['end_to_end_seconds'], 3) if out.get('end_to_end_seconds') else None}}
    result['batches'] = [{'batch_id': b['batch_id'], 'at': b['created_at'].isoformat(), 'versions': len(b['result'].get('versions', [])),
                          'rows': sum(b['result']['counts'].values()), 'touched_keys': b['result'].get('touched_keys'),
                          'changed_quarters': len(b['result']['changed_quarters']), 'appended': b['result'].get('appended'),
                          'table_rows': b['result'].get('table_rows'), 'timings': b['result'].get('timings')} for b in batches]
    result['publications'] = ticks
    gold_at = {}
    for t in ticks:
        for s in slots(r.W, utc(t['clock'])):
            gold_at.setdefault(s, utc(t['at']))
    latency = []
    for s in sorted(published_at):
        consumed = [x for (slot, _, _), x in rows.items() if slot == s and x['state'] == 'CONSUMED']
        latency.append({'slot': s, 'published_at': published_at[s].isoformat(),
                        'gold_seconds': round((gold_at[s] - published_at[s]).total_seconds(), 1) if s in gold_at else None,
                        'sources_consumed': len(consumed)})
    result['slot_latency'] = latency
    result['peaks'] = {'min_available_mb': min(x['available_mb'] for x in samples),
                       'max_swap_used_mb': max(x['swap_used_mb'] for x in samples),
                       'min_disk_free_mb': min(x['disk_free_mb'] for x in samples),
                       'max_rss_mb': {n: max(x['rss_mb'].get(n, 0) for x in samples) for n in ('stream', 'driver')},
                       'max_kafka_lag': max((x['kafka_lag'] or 0) for x in samples)}
    first, last = samples[0].get('iceberg', {}), samples[-1].get('iceberg', {})
    result['iceberg_growth'] = {name: {k: [first.get(name, {}).get(k), last[name][k]] for k in last[name]} for name in sorted(last)}
    # Final values from each process's own status file (written at stop), not the last sample: the sampler stops when
    # the Gold clock reaches the end, before the driver records the probes of that last publication.
    last_stream = json.loads((h.run_dir / 'status.json').read_text()).get('timings', {})
    last_driver = json.loads((r.dir / 'driver' / 'status.json').read_text()).get('probes', {})
    result['hotspots'] = {
        'ledger_slots': last_stream,
        'committed_step_stream': {k: round(sum((b['timings'] or {}).get(f'committed_step_{k}', 0) for b in result['batches']), 3)
                                  for k in ('calls', 'seconds', 'snapshots')},
        'committed_step_driver': {k: last_driver.get(f'committed_step_{k}') for k in ('calls', 'seconds', 'snapshots')},
        'sources_scan': {k: last_driver.get(k) for k in ('sources_calls', 'sources_s', 'sources_rows')},
        'iceberg_snapshots_last': {n: v['snapshots'] for n, v in last.items()}}
    try:
        result['burst_timeline'] = burst_timeline(r, out['spec'], ticks)
    except Exception as exc:                 # never lose the measurements above to a report error
        result['burst_timeline'] = {'error': type(exc).__name__ + ': ' + str(exc)[:500]}
    return result


def burst_timeline(r, spec, ticks):
    """Emerging-event visibility through every Gold publication, read at its pinned snapshots (time travel), plus the
    content digests of the final Silver and Gold state (before/after parity across runs).

    A scored z-score burst needs baselines over 28 daily training ends; a replay with hours of history has none
    (eligibility is reported as is). The trace therefore follows the emerging window: at the final clock E, the 1 h
    window key (metric, dimension kind, dimension) whose count rose most against the same key's 1 h window ending
    at W (the last pre-handoff hour, from the bootstrap). For each publication: its count and rank in the window
    ending at E (dense rank by count within the metric and dimension kind), and the burst row, if any."""
    from storage.gold import multiset_digest
    from storage.gold_core import GoldCore, ORDER
    from storage.manifests import verify_manifest
    from storage.objects import Objects
    from storage.spark import session
    from pyspark.sql import Window, functions as F
    h = r.h
    spark = session(h.canonical, options={'spark.jars.ivy': str(Path(r.ivy).resolve()), 'spark.ui.enabled': 'false',
                                          'spark.sql.catalog.lake.cache-enabled': 'false', 'spark.driver.memory': '1g'})
    try:
        objects = Objects(h.canonical, role='OWNER')
        core = GoldCore(spark, h.cc, objects, namespace=spec['gold_namespace'], manifest_root=h.canonical.warehouse)
        _, final = core.read(include_evidence=False)
        digests = {}
        for name in ('observations', 'quarantine', 'events', 'mentions', 'gkg'):
            t = spark.table(f"lake.{spec['silver_namespace']}.{name}")
            digests['silver.' + name] = multiset_digest(t.drop(*[c for c in ('ingested_at', 'raw_b64') if c in t.columns]))
        for name in ORDER:
            t = final[name]
            digests['gold.' + name] = multiset_digest(t.drop('generation_id') if 'generation_id' in t.columns else t)
        E = r.end
        key = ['metric', 'dimension_kind', 'dimension']
        hour = final['windows'].filter((F.col('width_minutes') == 60) & (F.col('dimension_kind') != 'total'))
        now_ = hour.filter(F.col('window_end') == F.lit(E)).select(*key, F.col('count').alias('c1'))
        before = hour.filter(F.col('window_end') == F.lit(r.W)).select(*key, F.col('count').alias('c0'))
        rise = (now_.join(before, key, 'left').fillna({'c0': 0}).withColumn('rise', F.col('c1') - F.col('c0'))
                .orderBy(F.col('rise').desc(), F.col('c1').desc(), *key).limit(1).collect())
        scored = final['bursts'].filter((F.col('window_end') > F.lit(r.W)) & F.col('score').isNotNull()).count()
        if not rise:
            return {'digests': digests, 'scored_bursts_after_W': scored, 'note': 'no 1 h window at the final clock'}
        target = rise[0]
        match = (F.col('metric') == target.metric) & (F.col('dimension_kind') == target.dimension_kind)
        rank_w = Window.partitionBy('metric', 'dimension_kind').orderBy(F.col('count').desc())
        timeline = []
        for t in ticks:
            record = h.cc.get('operations', t['publication'])
            manifest = verify_manifest(objects.read(record['manifest_ref']['uri']), record['manifest_ref']['sha256'],
                                       'gdelt-gold-core-v1')

            def at(name):
                return (spark.read.format('iceberg').option('versionAsOf', manifest['tables'][name]['snapshot_id'])
                        .load(f"lake.{spec['gold_namespace']}.{name}"))
            ranked = (at('windows').filter((F.col('window_end') == F.lit(E)) & (F.col('width_minutes') == 60) & match)
                      .withColumn('rank', F.dense_rank().over(rank_w))
                      .filter(F.col('dimension') == target.dimension).select('count', 'rank').collect())
            burst = (at('bursts').filter((F.col('window_end') == F.lit(E)) & (F.col('width_minutes') == 60)
                                         & (F.col('dimension_kind') == target.dimension_kind)
                                         & (F.col('dimension') == target.dimension))   # bursts carry no metric
                     .select('count', 'score', 'rank', 'eligibility').collect())
            timeline.append({'publication_at': t['at'], 'gold_clock': t['clock'],
                             'count': ranked[0]['count'] if ranked else 0, 'rank': ranked[0]['rank'] if ranked else None,
                             'burst': burst[0].asDict() if burst else None})
        first = next((x for x in timeline if x['count']), None)
        return {'digests': digests, 'scored_bursts_after_W': scored,
                'target': {'window_end': E.isoformat(), 'width_minutes': 60, 'metric': target.metric,
                           'dimension_kind': target.dimension_kind, 'dimension': target.dimension,
                           'count_hour_before_W': target.c0, 'count_final': target.c1},
                'first_nonzero_at': first and first['publication_at'], 'timeline': timeline}
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ('directory', 'ivy', 'archives', 'start', 'watermark', 'end'):
        parser.add_argument(name)
    parser.add_argument('--rate', type=float, help='slots per minute (default: as fast as possible)')
    parser.add_argument('--drop-seeds', action='store_true', help='delete each seed archive once it is registered')
    parser.add_argument('--live-master', help='Spark master for the stream and the Gold driver (e.g. local[1])')
    a = parser.parse_args(argv)
    directory = Path(a.directory)
    directory.mkdir(parents=True, exist_ok=False)
    checks = Checks(directory / 'result.json')
    begun = time.monotonic()
    r = Run(directory, a.ivy, a.archives, utc(a.start), utc(a.watermark), utc(a.end), a.rate, a.drop_seeds, a.live_master)
    result = {'started_at': now(), 'key': r.key, 'control_database': r.db}
    try:
        out = scenario(r, checks)
        result.update(out)
        if 'feeder' in out:
            result['report'] = report(r, out)
    except BaseException as exc:
        result['error'] = type(exc).__name__ + ': ' + str(exc)[:2000]
        raise
    finally:
        result.update(finished_at=now(), duration_seconds=round(time.monotonic() - begun, 1), processes=r.processes,
                      checks=checks.items, summary=checks.summary())
        atomic_json(directory / 'result.json', result)
        r.h.close()
    return 0 if not result['summary']['failed'] else 1


if __name__ == '__main__':
    sys.exit(main())
