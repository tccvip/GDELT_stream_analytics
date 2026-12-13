"""B′ M6 historical bootstrap: Bronze → Silver → Gold for [start, W), then a completion record (data flow §6).

One code path for any bounded range (a two-day integration range or the 28-day bootstrap); only the spec differs.

Stages (durable record `heads['bootstrap:<id>']`, re-run with the same spec to resume after any failure):

1. PREPARED   inventory: the frozen `Coverage` selection must cover exactly [start, W) for every dataset and feed, and
              every expected source must be terminal (REGISTERED/EMPTY bound to one registered version, or MISSING /
              REJECTED with recorded evidence). EXPECTED or UNAVAILABLE sources block the bootstrap (fail closed).
              The bound versions are frozen into an immutable batch manifest (`Bronze.freeze`: versions, code revision,
              artifact digest, selection revision).
2. SILVER     `Silver.ingest` of that batch into a fresh Silver namespace: Bronze archives read directly (A4, never
              Kafka), `normalize`, full `canonical_sql`, receipted Iceberg commits. Tables are created first with the
              B′ (merge-on-read) properties so the namespace can later continue under the incremental writer.
3. GOLD       `gold_assembly` (cells, endpoint assembly, `m05-v3`) for every quarter end in (start, W], persisted with
              receipts: cells_distinct, cells_events, evidence, windows, baselines, bursts.
4. VALIDATED  Silver accounting per source version, key uniqueness, receipt lineage, and reconciliation of the
              persisted Gold against the independent oracle `Gold.compute` (same Silver snapshot, same coverage) at the
              spec's oracle ends, plus evidence reconstruction (window computation G9).
5. COMPLETE   written in one PostgreSQL transaction, only after every check passed; optionally with the slot-ledger
              rows `HISTORICAL_COMMITTED` / `MISSING` for every source below W (data flow §6.1).

Nothing here publishes to serving or starts streaming. `require_complete` is the only accessor a later handoff may use.
"""
from datetime import datetime, timedelta, timezone
import json
import os
import sys
import time

from storage.control import now
from storage.manifests import artifact, identity, serialize, sha256

SCHEMA_VERSION = 'bprime-bootstrap-v1'
BOUND = ('REGISTERED', 'EMPTY')
UNBOUND_TERMINAL = ('MISSING', 'REJECTED')
SPEC_KEYS = ('bootstrap_id', 'selection_id', 'start', 'watermark', 'silver_namespace', 'gold_namespace')
GOLD_TABLES = ('cells_distinct', 'cells_events', 'evidence', 'windows', 'baselines', 'bursts')
KEYS = {'windows': ['generation_id', 'window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension'],
        'baselines': ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension'],
        'bursts': ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension']}


class NotReady(RuntimeError):
    """The inventory is not terminal; nothing was written."""


class ValidationFailed(RuntimeError):
    """A completed computation failed a bootstrap check; the record stays non-COMPLETE."""


def utc(value):
    value = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Explicit UTC offset required')
    return value.astimezone(timezone.utc)


def ends_for(start, watermark):
    """Every quarter end E with start < E <= W: each endpoint whose window lies inside the bootstrap range's history."""
    start, watermark = utc(start), utc(watermark)
    if start >= watermark or start.minute % 15 or watermark.minute % 15 or start.second or watermark.second:
        raise ValueError('Bootstrap range must be increasing UTC quarter hours')
    count = int((watermark - start) / timedelta(minutes=15))
    return [start + timedelta(minutes=15 * k) for k in range(1, count + 1)]


def validate_spec(spec):
    missing = [k for k in SPEC_KEYS if not spec.get(k)]
    if missing or spec.get('schema', SCHEMA_VERSION) != SCHEMA_VERSION:
        raise ValueError(f'Invalid bootstrap spec; missing {missing}')
    if spec['silver_namespace'] == spec['gold_namespace']:
        raise ValueError('Silver and Gold namespaces must differ')
    ends_for(spec['start'], spec['watermark'])
    from storage.gold import output_contract_value, quality_policy_value
    quality_policy_value(spec.get('quality_policy', 'm05-v2'))
    output_contract_value(spec.get('output_contract', 'm05-v3'))
    oracle = spec.get('oracle_ends', 'watermark')
    if oracle not in ('all', 'watermark') and not isinstance(oracle, list):
        raise ValueError("oracle_ends: 'all', 'watermark' or a list of ISO ends")
    return {'schema': SCHEMA_VERSION, 'quality_policy': 'm05-v2', 'output_contract': 'm05-v3',
            'oracle_ends': 'watermark', 'partitions': None, 'ledger_id': None, **spec}


def require_complete(control, bootstrap_id):
    """The only accessor for a handoff: a bootstrap that is not COMPLETE is never usable."""
    record = control.get('heads', 'bootstrap:' + bootstrap_id)
    if not record or record.get('state') != 'COMPLETE':
        raise RuntimeError('Bootstrap is not COMPLETE; its outputs must not be activated or handed off')
    return record


def inventory(control, bronze, spec):
    """Terminal, range-exact selection → (bound versions, dispositions, snapshot revision). Raises NotReady."""
    from storage.coverage import Coverage
    from ingestion.downloader.sources import DATASETS, FEEDS
    snapshot = Coverage(control).snapshot(spec['selection_id'])
    bound = snapshot['selection']['bound']
    if (utc(bound['start']), utc(bound['end'])) != (utc(spec['start']), utc(spec['watermark'])):
        raise NotReady('Selection range differs from the bootstrap range [start, W)')
    if sorted(bound['datasets']) != sorted(DATASETS) or sorted(bound['feeds']) != sorted(FEEDS):
        raise NotReady('Selection must cover every dataset and feed')
    counts, blocking, versions, files, slots = {}, [], [], set(), []
    for row in snapshot['slots']:
        state = row['acquisition']
        counts[state] = counts.get(state, 0) + 1
        source = row['source']
        slots.append({'dataset': source['dataset'], 'feed': source['feed'], 'slot': source['slot'], 'state': state,
                      'version': (row.get('binding') or {}).get('source_version'), 'evidence': row.get('evidence')})
        if state in BOUND:
            binding = row.get('binding')
            if not binding:
                blocking.append(f"{source['dataset']}/{source['feed']}/{source['slot']}: {state} without binding")
                continue
            if binding['file_id'] in files:
                blocking.append(f"duplicate file binding {binding['file_id']}")
            files.add(binding['file_id'])
            versions.append(binding['source_version'])
        elif state not in UNBOUND_TERMINAL:
            blocking.append(f"{source['dataset']}/{source['feed']}/{source['slot']}: {state}")
    if blocking:
        raise NotReady(f'{len(blocking)} expected sources are not terminal: {blocking[:20]}')
    for version in versions:
        bronze.registered(version)   # unresolved duplicate versions or a manifest mismatch fail closed here
    return sorted(versions), slots, counts, snapshot['revision']


def coverage(control, selection_slots, versions, ends, as_of, frames, policy):
    """Gold coverage exactly as `Gold.run` derives it for a selection-pinned head, then the policy's reject rule."""
    from storage.gold import WIDTHS, attribute_slot_quality, rejected_slots
    from storage.coverage import Coverage
    slots = {(r['source']['dataset'], r['source']['feed'], r['source']['slot']): r for r in selection_slots}
    versions = set(versions)
    rows = []
    for end in sorted({e - timedelta(days=k) for e in ends for k in range(29)}):
        for width in WIDTHS:
            for dataset in ('events', 'mentions', 'gkg'):
                missing, quality = 0, True
                for offset in range(width // 15):
                    stamp = (end - timedelta(minutes=width) + timedelta(minutes=15 * offset)).strftime('%Y%m%d%H%M%S')
                    for feed in ('main', 'translingual'):
                        row = slots.get((dataset, feed, stamp))
                        binding = row.get('binding') if row else None
                        present = bool(binding and row['acquisition'] in BOUND and binding['source_version'] in versions
                                       and utc(binding['registered_at']) <= as_of)
                        missing += int(not present)
                        quality &= bool(not row or row['quality_complete'])
                rows.append((end, width, dataset, missing, missing == 0, quality))
    if policy == 'm05-v1':
        # The archive path has no publisher parser-reject counts: parser rejects are quarantined rows here.
        if frames['quarantine'].limit(1).count():
            rows = [(e, w, d, m, s, False) for e, w, d, m, s, q in rows]
        return rows
    sources = control.rows('sources')
    rejected = {(r.file_version_id, r.dataset) for r in
                frames['quarantine'].select('file_version_id', 'dataset').distinct().toLocalIterator()}
    return attribute_slot_quality(rows, rejected_slots(sources, rejected))


def iceberg_store(spark, prefix):
    """gold_assembly store: intermediates as Iceberg tables in a work namespace (shared storage, works on a cluster)."""
    def store(name, frame):
        frame.writeTo(f'{prefix}.{name}').using('iceberg').createOrReplace()
        return spark.table(f'{prefix}.{name}')
    return store


# Oracle window rows whose arrays carry information the m05-v3 layout does not persist in the row itself (A14):
# anything other than A03 label / A04 event rows (served from evidence) with empty arrays, or A05 coordinate rows whose
# one-element evidence equals the dimension. Must be empty for the dropped arrays to lose nothing.
ARRAYS_NOT_REDUNDANT = ("NOT ((metric='A03' AND dimension_kind<>'total') OR (metric='A04' AND dimension_kind='event')) "
                        "AND NOT (size(sources)=0 AND (size(evidence)=0 OR (metric='A05' AND dimension_kind='coordinate' "
                        "AND evidence=array(dimension))))")


def masked(frame, name):
    """Comparison projection: generation dropped; the oracle's sources/evidence arrays dropped (m05-v3, A14:
    A03 label / A04 event drill-down is the evidence table, every other array is redundant, see
    ARRAYS_NOT_REDUNDANT)."""
    return frame.drop('generation_id', 'sources', 'evidence')


class Bootstrap:
    def __init__(self, settings, bronze, spark, spec, *, writer=None, fault=lambda point: None):
        """bronze: canonical-role Bronze (Silver/Gold/records). writer: ingestion-role Bronze for the frozen batch
        (the existing role split: only ingestion writes `batches` and batch manifests); defaults to `bronze`."""
        self.spec = validate_spec(spec)
        self.settings, self.bronze, self.spark, self.fault = settings, bronze, spark, fault
        self.writer = writer or bronze
        self.c = bronze.control
        self.key = 'bootstrap:' + self.spec['bootstrap_id']
        self.timings = {}

    # -- record ----------------------------------------------------------------------------------------------------
    def record(self):
        record = self.c.get('heads', self.key)
        if record and record['spec'] != json.loads(serialize(self.spec)):
            raise ValueError('Bootstrap identity reused with a different spec')
        return record

    def save(self, record, **updates):
        record.update(updated_at=now(), **updates)
        self.c.put('heads', self.key, record)
        return record

    def timed(self, name, action):
        begun = time.monotonic()
        try:
            return action()
        finally:
            self.timings[name] = round(time.monotonic() - begun, 3)

    def run(self):
        record = self.record()
        if record and record['state'] == 'COMPLETE':
            return record
        record = record or {'id': self.key, 'kind': 'bprime-bootstrap', 'spec': json.loads(serialize(self.spec)),
                            'state': 'RUNNING', 'stage': 'NEW', 'created_at': now(), 'attempts': []}
        record['attempts'].append({'started_at': now(), 'pid': os.getpid(), 'from_stage': record['stage']})
        self.save(record, state='RUNNING')
        try:
            if record['stage'] == 'NEW':
                record = self.timed('prepare', lambda: self.prepare(record))
            if record['stage'] == 'PREPARED':
                record = self.timed('bronze_to_silver', lambda: self.silver(record))
            if record['stage'] == 'SILVER':
                with self.c.owner('canonical'):   # single canonical writer, as Gold.run
                    record = self.timed('silver_to_gold', lambda: self.gold(record))
            if record['stage'] == 'GOLD':
                record = self.timed('validation', lambda: self.validate(record))
            if record['stage'] == 'VALIDATED':
                with self.c.owner('canonical'):
                    record = self.complete(record)
            record['attempts'][-1].update(result='COMPLETE', timings=self.timings, finished_at=now())
            return self.save(record)
        except BaseException as exc:
            latest = self.c.get('heads', self.key) or record
            latest['attempts'][-1].update(result=type(exc).__name__, error=str(exc)[:1000], timings=self.timings,
                                          finished_at=now())
            if latest['state'] != 'COMPLETE':
                latest['state'] = 'FAILED'
            self.save(latest)
            raise

    # -- 1. inventory and frozen batch -------------------------------------------------------------------------
    def prepare(self, record):
        spec = self.spec
        versions, slots, counts, revision = inventory(self.c, self.bronze, spec)
        if not versions:
            raise NotReady('No registered source version in the range')
        code_revision, digest = artifact()
        batch_id = 'bpb_' + identity('bprime-bootstrap-batch-v1', spec['bootstrap_id'], revision, versions)[:24]
        self.writer.freeze(batch_id, versions, code_revision, digest, spec['selection_id'])
        self.fault('FROZEN')
        ends = ends_for(spec['start'], spec['watermark'])
        plan = {'batch_id': batch_id, 'selection_revision': revision, 'dispositions': counts,
                'versions': len(versions), 'versions_sha256': sha256(serialize(versions)),
                'code_revision': code_revision, 'artifact_digest': digest, 'as_of': now(),
                'range': {'start': utc(spec['start']).isoformat(), 'watermark': utc(spec['watermark']).isoformat(),
                          'slots': int((utc(spec['watermark']) - utc(spec['start'])) / timedelta(minutes=15))},
                'ends': {'count': len(ends), 'first': ends[0].isoformat(), 'last': ends[-1].isoformat()},
                'unbound': [s for s in slots if s['state'] in UNBOUND_TERMINAL]}
        return self.save(record, stage='PREPARED', plan=plan)

    # -- 2. Silver -------------------------------------------------------------------------------------------------
    def silver(self, record):
        from dataclasses import replace
        from storage.silver import Silver
        from storage.bprime_tables import initialize_silver
        settings = replace(self.settings, namespace=self.spec['silver_namespace'])
        batch_id = record['plan']['batch_id']
        operation = identity('silver-operation-v1', batch_id, settings.namespace)
        if not self.c.get('operations', operation):
            self._require_fresh(settings.namespace)
        initialize_silver(self.spark, 'lake.' + settings.namespace)
        result = Silver(settings, self.bronze, self.spark).ingest(
            batch_id, fault=lambda point: self.fault('SILVER:' + point), partitions=self.spec['partitions'])
        head = self.c.get('heads', settings.namespace)
        if result['state'] != 'COMPLETE' or not head or head['operation_id'] != result['id']:
            raise RuntimeError('Silver operation did not produce the namespace head')
        self.fault('SILVER_COMMITTED')
        silver = {'operation': result['id'], 'snapshot_vector': head['snapshot_vector'], 'counts': head['counts'],
                  'canonical_counts': head['canonical_counts']}
        return self.save(record, stage='SILVER', silver=silver)

    def _require_fresh(self, namespace, generation=None):
        """Isolation: a bootstrap never writes into a namespace holding rows it did not write. With `generation`,
        a non-empty table is accepted only if this generation's receipted commit is on its lineage."""
        from storage.spark import committed_step
        tables = [r.tableName for r in self.spark.sql(f'SHOW TABLES IN lake.{namespace}').collect()] \
            if self._namespace_exists(namespace) else []
        for table in tables:
            name = f'lake.{namespace}.{table}'
            if self.spark.table(name).limit(1).count() and not (
                    generation and committed_step(self.spark, name, generation, table, generation)):
                raise RuntimeError(f'Namespace {namespace} holds foreign rows in {table}; a bootstrap needs a fresh namespace')

    def _namespace_exists(self, namespace):
        return any(r[0] == namespace for r in self.spark.sql('SHOW NAMESPACES IN lake').collect())

    def frames(self, record):
        from dataclasses import replace
        from storage.silver import Silver
        settings = replace(self.settings, namespace=self.spec['silver_namespace'])
        head, frames = Silver(settings, self.bronze, self.spark).read_head()
        if head['operation_id'] != record['silver']['operation'] or head['snapshot_vector'] != record['silver']['snapshot_vector']:
            raise RuntimeError('Silver head changed since the Silver stage; the bootstrap input is no longer pinned')
        return frames

    def gold_inputs(self, record, frames):
        from storage.coverage import Coverage
        spec = self.spec
        ends = ends_for(spec['start'], spec['watermark'])
        snapshot = Coverage(self.c).snapshot(spec['selection_id'])
        if snapshot['revision'] != record['plan']['selection_revision']:
            raise RuntimeError('Selection changed after the batch was frozen')
        batch = self.c.get('batches', record['plan']['batch_id'])
        rows = coverage(self.c, snapshot['slots'], batch['bound']['versions'], ends, utc(record['plan']['as_of']),
                        frames, spec['quality_policy'])
        generation = identity('bprime-bootstrap-gold-v1', spec['bootstrap_id'], record['plan']['batch_id'],
                              record['silver']['operation'], spec['quality_policy'], spec['output_contract'])
        return ends, rows, generation

    # -- 3. Gold -----------------------------------------------------------------------------------------------------
    def gold(self, record):
        from storage import gold_assembly
        frames = self.frames(record)
        ends, rows, generation = self.gold_inputs(record, frames)
        gold = record.get('gold') or {'generation': generation, 'receipts': {}}
        if gold['generation'] != generation:
            raise RuntimeError('Gold generation identity changed between attempts')
        prefix = 'lake.' + self.spec['gold_namespace']
        work = prefix + '_work'
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {prefix}')
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {work}')
        self._require_fresh(self.spec['gold_namespace'], generation)
        store = iceberg_store(self.spark, work)
        distinct, events = gold_assembly.build_cells(self.spark, frames, store)
        outputs = gold_assembly.compute(self.spark, frames, ends, rows, generation,
                                        quality_policy=self.spec['quality_policy'], store=store,
                                        cells_frames=(distinct, events))
        quarters = [end - timedelta(minutes=15) for end in ends]
        produced = {'cells_distinct': distinct, 'cells_events': events,
                    'evidence': gold_assembly.evidence_table(self.spark, frames, store, quarters), **outputs}
        for name in GOLD_TABLES:
            if name in gold['receipts'] and self._in_lineage(f'{prefix}.{name}', gold['receipts'][name]):
                continue
            gold['receipts'][name] = self._persist(prefix, name, produced[name], generation)
            self.save(record, gold=gold)
            self.fault('GOLD:' + name)
        return self.save(record, stage='GOLD', gold=gold)

    def _in_lineage(self, table, receipt):
        from storage.spark import table_identity
        if table_identity(self.spark, table)['table_uuid'] != receipt['table_uuid']:
            raise RuntimeError('Gold table identity changed since its receipt')
        if receipt['snapshot_id'] is None:
            return True
        ancestors = {r[0] for r in self.spark.sql(f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor=true').collect()}
        return receipt['snapshot_id'] in ancestors

    def _persist(self, prefix, name, frame, generation):
        from storage.gold import HASH_V2, SCHEMAS_V3, multiset_digest
        from storage.spark import committed_step, execute, table_identity
        table = f'{prefix}.{name}'
        frame = frame.persist()
        try:
            if name in KEYS and frame.groupBy(*KEYS[name]).count().filter('count>1').limit(1).count():
                raise ValidationFailed(f'Duplicate Gold dimensional keys in {name}')
            count, digest = multiset_digest(frame)
            frame.createOrReplaceTempView('bp_gold_output')
            if name in SCHEMAS_V3:
                self.spark.sql(f'CREATE TABLE IF NOT EXISTS {table} ({SCHEMAS_V3[name]}) USING iceberg '
                               'PARTITIONED BY (days(window_end))')
            else:
                self.spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING iceberg PARTITIONED BY (days(q)) "
                               "TBLPROPERTIES ('format-version'='2') AS SELECT * FROM bp_gold_output WHERE false")
            found = committed_step(self.spark, table, generation, name, generation)
            if not found:
                if self.spark.table(table).limit(1).count():
                    raise RuntimeError(f'Unreceipted rows in {table}; reconcile commit history before retry')
                if count:
                    execute(self.spark, f'INSERT INTO {table} SELECT * FROM bp_gold_output', generation, name, generation)
                    found = committed_step(self.spark, table, generation, name, generation)
                    if not found:
                        raise RuntimeError('Gold commit outcome unknown; inspect snapshot metadata')
                else:
                    found = table_identity(self.spark, table)
            persisted = (self.spark.read.format('iceberg').option('versionAsOf', found['snapshot_id']).load(table)
                         if found['snapshot_id'] is not None else self.spark.table(table).limit(0))
            if multiset_digest(persisted) != (count, digest):
                raise ValidationFailed(f'Gold receipt/content mismatch in {table}')
            return {k: found[k] for k in ('table_uuid', 'snapshot_id', 'location')} | {
                'table': table, 'row_count': count, 'content_hash': digest, 'hash_policy_version': HASH_V2}
        finally:
            frame.unpersist()

    # -- 4. validation --------------------------------------------------------------------------------------------------
    def validate(self, record):
        from pyspark.sql import functions as F
        frames = self.frames(record)
        checks = {}
        batch = self.c.get('batches', record['plan']['batch_id'])
        manifests = {v: self.bronze.registered(v) for v in batch['bound']['versions']}
        rows = (frames['observations'].select('file_version_id', 'row_number')
                .unionByName(frames['quarantine'].select('file_version_id', 'row_number')))
        per = {r.file_version_id: r for r in rows.groupBy('file_version_id').agg(
            F.count('*').alias('n'), F.countDistinct('row_number').alias('d'),
            F.min('row_number').alias('lo'), F.max('row_number').alias('hi')).collect()}
        bad = []
        for v, m in manifests.items():
            r = per.get(v)
            if m['valid_empty']:
                if r is not None:
                    bad.append(v)
            elif r is None or not (r.n == r.d == r.hi and r.lo == 1):
                bad.append(v)
        foreign = sorted(set(per) - set(manifests))
        checks['silver_accounting'] = {'pass': not bad and not foreign, 'versions': len(manifests),
                                       'rows': sum(r.n for r in per.values()), 'bad_versions': bad[:20],
                                       'foreign_versions': foreign[:20],
                                       'rule': 'per version: rows = distinct row numbers = max row number, min 1'}
        dup = {n: frames[n].groupBy('business_key').count().filter('count>1').count() for n in ('events', 'mentions', 'gkg')}
        checks['canonical_keys_unique'] = {'pass': not any(dup.values()), 'duplicates': dup}
        prefix = 'lake.' + self.spec['gold_namespace']
        from storage.spark import table_identity
        lineage = {n: self._in_lineage(f'{prefix}.{n}', r) for n, r in record['gold']['receipts'].items()}
        checks['gold_receipts'] = {'pass': all(lineage.values()) and set(lineage) == set(GOLD_TABLES), 'tables': lineage}
        # The handoff reads current tables: nothing may have been written after a receipt.
        later = {n: table_identity(self.spark, f'{prefix}.{n}')['snapshot_id'] for n, r in record['gold']['receipts'].items()
                 if r['snapshot_id'] is not None and table_identity(self.spark, f'{prefix}.{n}')['snapshot_id'] != r['snapshot_id']}
        checks['gold_unchanged_since_receipt'] = {'pass': not later, 'changed_tables': sorted(later)}
        checks['oracle'] = self.reconcile(record, frames)
        failed = [k for k, v in checks.items() if not v['pass']]
        record = self.save(record, validation={'checks': checks, 'at': now(), 'failed': failed})
        if failed:
            raise ValidationFailed(f'Bootstrap validation failed: {failed}')
        self.fault('VALIDATED')
        return self.save(record, stage='VALIDATED')

    def reconcile(self, record, frames):
        """G3–G5, G9 at the oracle ends: persisted Gold == Gold.compute over the same Silver and coverage."""
        from pyspark.sql import functions as F
        from processing.comparison import B_PRIME_ATOL, B_PRIME_RTOL, compare_all
        from storage import gold_cells as cells
        from storage.gold import Gold
        from storage.gold_assembly import BY_REFERENCE
        ends, rows, generation = self.gold_inputs(record, frames)
        wanted = self.spec['oracle_ends']
        sample = (ends if wanted == 'all' else [ends[-1]] if wanted == 'watermark' else sorted({utc(e) for e in wanted}))
        if not set(sample) <= set(ends):
            raise ValueError('Oracle ends must lie in the bootstrap range')
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(frames, sample, utc(record['plan']['as_of']), generation, rows,
                                self.spec['quality_policy'], self.spec['output_contract'])
        prefix = 'lake.' + self.spec['gold_namespace']
        result = {'ends': len(sample), 'tables': {}}
        for name in ('windows', 'baselines', 'bursts'):
            o = masked(oracle[name], name).localCheckpoint()
            c = masked(self.spark.read.format('iceberg').option(
                'versionAsOf', record['gold']['receipts'][name]['snapshot_id']).load(f'{prefix}.{name}')
                if record['gold']['receipts'][name]['snapshot_id'] else self.spark.table(f'{prefix}.{name}').limit(0),
                name).filter(F.col('window_end').isin(sample)).select(*o.columns)
            exact = (c.exceptAll(o).count(), o.exceptAll(c).count())
            item = {'rows': c.count(), 'oracle_rows': o.count(), 'only_bootstrap': exact[0], 'only_oracle': exact[1]}
            if exact != (0, 0):
                tolerant = compare_all(c, o, atol=B_PRIME_ATOL, rtol=B_PRIME_RTOL)
                item['b_prime_tolerance'] = {k: tolerant[k] for k in ('result', 'mismatch_count')}
            item['pass'] = exact == (0, 0) or item['b_prime_tolerance']['result'] == 'PASS'
            result['tables'][name] = item
        evidence = self.spark.read.format('iceberg').option(
            'versionAsOf', record['gold']['receipts']['evidence']['snapshot_id']).load(f'{prefix}.evidence') \
            if record['gold']['receipts']['evidence']['snapshot_id'] else None
        if evidence is not None:
            rebuilt = cells.window_evidence(evidence, cells.requests(self.spark, sample)).select(
                'window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
                F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'sources', 'evidence')
            arrays = oracle['windows'].filter(BY_REFERENCE).select(*rebuilt.columns)
            diff = (rebuilt.exceptAll(arrays).count(), arrays.exceptAll(rebuilt).count())
            result['evidence'] = {'pass': diff == (0, 0), 'rows': rebuilt.count(), 'only_rebuilt': diff[0], 'only_oracle': diff[1]}
        else:
            result['evidence'] = {'pass': oracle['windows'].filter(BY_REFERENCE).limit(1).count() == 0, 'rows': 0}
        unexplained = oracle['windows'].filter(ARRAYS_NOT_REDUNDANT).count()
        result['dropped_arrays'] = {'pass': unexplained == 0, 'rows_not_redundant': unexplained}
        result['quality_complete'] = {str(r[0]): r[1] for r in oracle['windows'].groupBy('quality_complete').count().collect()}
        result['pass'] = (all(t['pass'] for t in result['tables'].values()) and result['evidence']['pass']
                          and result['dropped_arrays']['pass'])
        return result

    # -- 5. completion ------------------------------------------------------------------------------------------------
    def complete(self, record):
        self.fault('BEFORE_COMPLETE')
        spec = self.spec
        with self.c.transaction():
            current = self.c.get('heads', self.key)
            head = self.c.get('heads', spec['silver_namespace'])
            if (current['stage'] != 'VALIDATED' or not head or head['operation_id'] != record['silver']['operation']
                    or head['snapshot_vector'] != record['silver']['snapshot_vector']):
                raise RuntimeError('Bootstrap inputs changed after validation; completion refused')
            if spec['ledger_id']:
                record['ledger'] = self._ledger(record)
            record.update(state='COMPLETE', stage='COMPLETE', completed_at=now())
            self.c.put('heads', self.key, record)
        self.fault('COMPLETED')
        return record

    def _ledger(self, record):
        """Data flow §6.1 'committed through W': every expected source below W HISTORICAL_COMMITTED or MISSING."""
        from storage.coverage import Coverage
        from ingestion.downloader.sources import Source
        snapshot = Coverage(self.c).snapshot(self.spec['selection_id'])
        written = {'HISTORICAL_COMMITTED': 0, 'MISSING': 0}
        evidence = {'bootstrap_id': self.spec['bootstrap_id'], 'batch_id': record['plan']['batch_id'],
                    'silver_operation': record['silver']['operation'], 'gold_generation': record['gold']['generation']}
        for row in snapshot['slots']:
            source = Source(**row['source'])
            binding = row.get('binding') if row['acquisition'] in BOUND else None
            state = 'HISTORICAL_COMMITTED' if binding else 'MISSING'
            self.c.connection.execute(
                '''INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,file_version_id,state,acquisition,consumed,history)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb) ON CONFLICT DO NOTHING''',
                (self.spec['ledger_id'], source.file_id, source.dataset, source.feed, source.slot,
                 binding['source_version'] if binding else None, state,
                 json.dumps({'object_uri': binding['object_uri'], 'sha256': binding['sha256']} if binding else None),
                 json.dumps(evidence) if binding else None,
                 json.dumps([{'state': state, 'bootstrap': self.spec['bootstrap_id'],
                              **({} if binding else {'disposition': row['acquisition']})}])))
            existing = self.c.connection.execute(
                'SELECT state, file_version_id FROM m04.slot_ledger WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s',
                (self.spec['ledger_id'], source.dataset, source.feed, source.slot)).fetchone()
            if (existing['state'], existing['file_version_id']) != (state, binding['source_version'] if binding else None):
                raise RuntimeError(f'Ledger already records {source.key} differently; handoff state conflicts')
            written[state] += 1
        return written


def run_cli(spec_path, *, fault_spec=None, ivy=None):
    from dataclasses import replace
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.objects import Objects
    from storage.spark import session
    spec = json.loads(open(spec_path).read())
    # STAGE or STAGE:kill; stage names may themselves contain ':' (e.g. SILVER:COMMITTED:observations).
    stage, mode = ((fault_spec[:-5], 'kill') if (fault_spec or '').endswith(':kill') else (fault_spec or '', 'raise'))

    def fault(point):
        if point == stage:
            if mode == 'kill':
                os._exit(137)
            raise InterruptedError('Injected bootstrap failure at ' + point)
    settings = Settings.environment('CANONICAL')
    ingestion = Settings.environment('INGESTION')
    begun = time.monotonic()
    options = {'spark.ui.enabled': 'false', 'spark.sql.catalog.lake.cache-enabled': 'false',
               'spark.driver.memory': os.environ.get('BPRIME_DRIVER_MEMORY', '2g'),
               'spark.sql.shuffle.partitions': os.environ.get('BPRIME_SHUFFLE_PARTITIONS', '8')}
    if ivy:
        from pathlib import Path
        options['spark.jars.ivy'] = str(Path(ivy).resolve())
    if os.environ.get('BPRIME_EVENT_LOG'):   # stage metrics (shuffle, spill, input) for measurement runs
        options.update({'spark.eventLog.enabled': 'true', 'spark.eventLog.dir': os.environ['BPRIME_EVENT_LOG']})
    spark = session(settings, options=options)
    startup = time.monotonic() - begun
    control = Control(settings.control_dsn)
    writer_control = Control(ingestion.control_dsn)
    try:
        bootstrap = Bootstrap(settings, Bronze(settings, Objects(settings, role='OWNER'), control), spark, spec,
                              writer=Bronze(ingestion, Objects(ingestion, role='BRONZE'), writer_control), fault=fault)
        bootstrap.timings['spark_startup'] = round(startup, 3)
        record = bootstrap.run()
        print(json.dumps({'state': record['state'], 'stage': record['stage'], 'timings': bootstrap.timings}))
        return 0
    finally:
        control.close()
        writer_control.close()
        spark.stop()


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='B′ M6 historical bootstrap (one bounded range)')
    parser.add_argument('spec')
    parser.add_argument('--fault')
    parser.add_argument('--ivy')
    a = parser.parse_args()
    sys.exit(run_cli(a.spec, fault_spec=a.fault, ivy=a.ivy))
