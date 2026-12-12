"""B′ incremental Silver for one stream micro-batch (data flow §4.1, §4.3, §7.2 steps 1–2).

Per batch Δ (decoded Kafka rows):
1. observations / quarantine: anti-join on `row_id` (restricted to the batch's file versions), then append;
2. canonical events / mentions / gkg: `canonical_sql` over the observations of the touched keys only,
       K_Δ = keys(Δ)                              (events, mentions)
       K_Δ = { k : record_id(k) ∈ records(Δ) }    (gkg; every key of Δ is included because its key holds its record)
   then MERGE on `business_key` (update only rows that differ, insert new keys). Keys outside K_Δ have unchanged
   observations, so their canonical rows are unchanged [data flow §4.1, P]. The full `canonical_sql` over all
   observations stays the independent oracle (`storage.silver.Silver`, rebuild path).
3. Q*: the old and new `floor15(observed_at)` of every canonical row inserted or changed, plus, for events whose
   DISPUTED status flips, the quarters of their canonical mentions (ADR-007 rule (c) and the mention filter).

Every Iceberg commit carries the operation/step/input snapshot properties of `storage.spark.execute`, so a retried
batch skips committed steps (`Silver._step`). Q* is persisted in the operation record *before* the step that changes
the canonical table, so a retry after that commit still reports the batch's real Q*.

Not implemented here (reported, not assumed): locator partitioning (§4.2; tables keep `days(observed_at)`), and the
measurement of physical scan/rewrite amplification.
"""
from storage.bprime_tables import initialize_silver
from storage.control import now
from storage.manifests import identity
from storage.silver import DATASETS, Silver, canonical_sql
from storage.spark import table_identity

IMMUTABLE_EXCLUDED = ('ingested_at', 'raw_b64')   # operational clock; raw bytes are absent on the transport path
# Session time zone is UTC (storage.spark); the result is an ISO-8601 UTC string, never a Python local datetime.
QUARTER = ("date_format(timestamp_seconds(CAST(floor(unix_timestamp({c}) / 900) AS BIGINT) * 900), "
           "\"yyyy-MM-dd'T'HH:mm:ss'+00:00'\")")


class IncrementalSilver(Silver):
    """Single writer of one B′ Silver namespace; the caller holds canonical ownership and the stream lock."""

    def initialize(self):
        initialize_silver(self.spark, self.prefix)

    def receipts(self):
        return {n: table_identity(self.spark, self.prefix + '.' + n) for n in ('observations', 'quarantine', *DATASETS)}

    def operation(self, stream_id, plan):
        """Get or create the batch's durable operation record; its `planned_at` is the batch's ingestion clock."""
        operation = identity('bprime-silver-v1', stream_id, self.settings.namespace, plan)
        record = self.control.get('operations', operation)
        if record is None:
            self.initialize()
            record = {'id': operation, 'kind': 'bprime-silver', 'stream_id': stream_id, 'plan': plan,
                      'batch_id': None, 'namespace': self.settings.namespace, 'state': 'PENDING',
                      'input_digest': identity('bprime-silver-input-v1', stream_id, plan, self.settings.namespace),
                      'planned_at': now(), 'receipts': {}, 'qstar': {}, 'created_at': now(),
                      'base_snapshots': self.receipts()}
            self.control.put('operations', operation, record)
        elif record['plan'] != plan:
            raise ValueError('Operation identity reused with a different batch plan')
        return record

    def apply_batch(self, record, incoming, *, fault=lambda point: None):
        from pyspark.sql import functions as F
        operation = record['id']
        if record['state'] == 'COMPLETE':
            return record
        p = self.prefix
        immutable = [c for c in incoming.columns if c not in IMMUTABLE_EXCLUDED]
        incoming = incoming.persist()
        try:
            # Same occurrence identity with a different payload: fail closed before any write.
            if incoming.groupBy('row_id').agg(F.countDistinct(F.to_json(F.struct(*immutable))).alias('n')) \
                    .filter('n>1').limit(1).count():
                raise ValueError('Conflicting payloads under one source occurrence identity')
            incoming = incoming.dropDuplicates(['row_id'])
            incoming.createOrReplaceTempView('bp_incoming')
            versions = [r[0] for r in incoming.select('file_version_id').distinct().collect()]
            scope = ','.join("'" + v + "'" for v in versions) or "''"
            for name in ('observations', 'quarantine'):
                prior = self.spark.sql(f'SELECT * FROM {p}.{name} WHERE file_version_id IN ({scope})').alias('p')
                same = F.struct(*[F.col('i.' + c) for c in immutable]).eqNullSafe(
                    F.struct(*[F.col('p.' + c) for c in immutable]))
                if incoming.alias('i').join(prior, F.col('i.row_id') == F.col('p.row_id')).filter(~same).limit(1).count():
                    raise ValueError('Conflicting payloads under one persisted source occurrence identity')
            counts = {r['rejection_reason'] or 'ACCEPTED': r['count']
                      for r in incoming.groupBy('rejection_reason').count().collect()}
            for name, predicate in (('observations', 'rejection_reason IS NULL'),
                                    ('quarantine', 'rejection_reason IS NOT NULL')):
                sql = f'''INSERT INTO {p}.{name} SELECT i.* FROM bp_incoming i LEFT ANTI JOIN
                          (SELECT row_id FROM {p}.{name} WHERE file_version_id IN ({scope})) t ON i.row_id=t.row_id
                          WHERE i.{predicate}'''
                expected = lambda name=name, predicate=predicate: self.spark.sql(f'''
                    SELECT i.row_id FROM bp_incoming i LEFT ANTI JOIN {p}.{name} t ON i.row_id=t.row_id
                    WHERE i.{predicate}''').limit(1).count() == 0
                self._step(operation, name, sql, expected, fault)
                fault('COMMITTED_' + name.upper())
            touched = {}
            for name in DATASETS:
                touched[name] = self._canonical(operation, name, fault)
            record = self.control.get('operations', operation)
            record['appended'], record['table_rows'] = self._commit_stats(record)
            qstar = sorted(set().union(*(set(v) for v in record['qstar'].values())) | set(self._rule_c(record)))
            record.update(state='COMPLETE', counts=counts, touched_keys=touched, changed_quarters=qstar,
                          completed_at=now())
            self.control.put('operations', operation, record)
            return record
        except BaseException as exc:
            record = self.control.get('operations', operation)
            if record['state'] not in ('UNRESOLVED', 'COMPLETE'):
                record.update(state='FAILED', error=type(exc).__name__, failed_at=now())
                self.control.put('operations', operation, record)
            raise
        finally:
            incoming.unpersist()

    def _canonical(self, operation, name, fault):
        """Key-scoped canonical recomputation for one dataset; returns |K_Δ|."""
        p, s = self.prefix, self.spark
        if name == 'gkg':
            s.sql("SELECT DISTINCT gkg_record_id FROM bp_incoming WHERE dataset='gkg' AND rejection_reason IS NULL") \
                .createOrReplaceTempView('bp_records')
            s.sql(f'''SELECT o.* FROM {p}.observations o LEFT SEMI JOIN bp_records r ON o.gkg_record_id=r.gkg_record_id
                      WHERE o.dataset='gkg' ''').createOrReplaceTempView('bp_scope_obs')
        else:
            s.sql(f'''SELECT o.* FROM {p}.observations o LEFT SEMI JOIN
                      (SELECT DISTINCT business_key FROM bp_incoming WHERE dataset='{name}' AND rejection_reason IS NULL) k
                      ON o.business_key=k.business_key WHERE o.dataset='{name}' ''').createOrReplaceTempView('bp_scope_obs')
        columns = s.table(p + '.' + name).columns
        desired = s.sql(canonical_sql('bp_scope_obs', name)).select(columns).persist()
        try:
            desired.createOrReplaceTempView('bp_desired')
            current = lambda: s.sql(f'SELECT t.* FROM {p}.{name} t LEFT SEMI JOIN bp_desired d '
                                    'ON t.business_key=d.business_key')
            record = self.control.get('operations', operation)
            if name not in record['qstar'] and not record['receipts'].get(name):
                record['qstar'][name], record.setdefault('flipped_events', {})[name] = self._changed(desired, current(), name)
                self.control.put('operations', operation, record)
            sql = f'''MERGE INTO {p}.{name} t USING bp_desired s ON t.business_key=s.business_key
                      WHEN MATCHED AND (t.row_id<>s.row_id OR t.status<>s.status OR
                         t.source_occurrences<>s.source_occurrences OR NOT (t.quality_flags <=> s.quality_flags))
                         THEN UPDATE SET *
                      WHEN NOT MATCHED THEN INSERT *'''
            expected = lambda: (desired.exceptAll(current()).limit(1).count() == 0 and
                                current().exceptAll(desired).limit(1).count() == 0)
            self._step(operation, name, sql, expected, fault)
            fault('COMMITTED_' + name.upper())
            return desired.count()
        finally:
            desired.unpersist()

    def _changed(self, desired, current, name):
        """Q* contribution of one dataset, and (events) the ids whose DISPUTED status flips."""
        from pyspark.sql import functions as F
        new_rows = desired.exceptAll(current)          # inserted or changed canonical rows (new state)
        old_rows = current.join(new_rows.select('business_key'), 'business_key', 'left_semi')
        quarters = set()
        for frame in (new_rows, old_rows):
            quarters |= {r[0] for r in frame.select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect()
                         if r[0] is not None}
        flipped = []
        if name == 'events':
            before = current.select('business_key', (F.col('status') == 'DISPUTED').alias('was'))
            after = desired.select('business_key', 'event_id', (F.col('status') == 'DISPUTED').alias('now'))
            flipped = sorted(r.event_id for r in after.join(before, 'business_key', 'left')
                             .filter(F.coalesce('was', F.lit(False)) != F.col('now')).select('event_id').collect())
        return sorted(quarters), flipped

    def _commit_stats(self, record):
        """Rows appended by this batch's own commits, and table size after them, from Iceberg snapshot summaries."""
        appended, rows = {}, {}
        for name, receipt in record['receipts'].items():
            sid = receipt.get('snapshot_id')
            summary = {} if sid is None else self.spark.sql(
                f'SELECT summary FROM {self.prefix}.{name}.snapshots WHERE snapshot_id={sid}').first()['summary']
            own = sid is not None and not receipt.get('no_change')
            appended[name] = int(summary.get('added-records', 0)) if own else 0
            rows[name] = {'records': int(summary.get('total-records', 0)),
                          'position_deletes': int(summary.get('total-position-deletes', 0))}
        return appended, rows

    def _rule_c(self, record):
        """Quarters of canonical mentions of events whose DISPUTED status flipped in this batch."""
        from pyspark.sql import functions as F
        flipped = sorted({e for ids in record.get('flipped_events', {}).values() for e in ids})
        if not flipped:
            return []
        rows = (self.spark.table(self.prefix + '.mentions').filter(F.col('event_id').isin(flipped))
                .select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect())
        return [r[0] for r in rows if r[0] is not None]

