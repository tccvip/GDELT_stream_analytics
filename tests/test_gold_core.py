"""storage.gold_core: standalone B′ Gold core (bulk and incremental, manifest-based publication).

Opt-in (RUN_GOLD_CORE=1, M04_COMMIT_JAR, pinned Iceberg runtime; local Hadoop catalog, in-memory control/objects).
Synthetic canonical Silver from tests/test_gold_cells.py: state A = generate(11); state B = mutate(A, 99) with its
exact changed quarters Q* (late insertions, removals, dispute flips in both directions).

- Correctness: bulk(B) equals the unchanged oracle Gold.compute (m05-v2, m05-v3) on boundary ends, every shared
  column; A03/A04 drill-down rebuilt from the pinned evidence equals the oracle's arrays.
- Incremental: bulk(A) then incremental(B, Q*) equals a fresh bulk(B), all 8 tables.
- Receipts: every manifest table hash equals a full multiset-sha256-sum-v2 pass over its pinned snapshot; serving's
  verify_outputs accepts the manifest; explicit layout bounds the files per day partition.
- Fault injection: a crash after every publication step, then resume; a writer that stores rows other than the
  computed ones; a second publication while one is unfinished; abandon + rollback; stale head; evidence retention.
"""
import os
import tempfile
import unittest
import uuid
from datetime import timedelta
from pathlib import Path

RUN = os.environ.get('RUN_GOLD_CORE') == '1' and os.environ.get('M04_COMMIT_JAR')
OUTPUTS = ('windows', 'baselines', 'bursts')


class MemoryObjects:
    def __init__(self):
        self.data = {}

    def create(self, uri, body, expected_sha, size):
        from storage.manifests import sha256
        if sha256(body) != expected_sha or len(body) != size:
            raise ValueError('checksum/size mismatch')
        if uri in self.data and self.data[uri] != body:
            raise ValueError('object exists with different bytes')
        self.data[uri] = bytes(body)

    def read(self, uri):
        return self.data[uri]


class Crash(Exception):
    pass


@unittest.skipUnless(RUN, 'Opt-in: RUN_GOLD_CORE=1 with M04_COMMIT_JAR and the pinned Iceberg runtime')
class GoldCoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        try:
            from tests.test_gold_cells import B, Q, QUARTERS, generate, mutate
        except ImportError:
            from test_gold_cells import B, Q, QUARTERS, generate, mutate
        runtime = Path('.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar').resolve()
        if not runtime.is_file():
            runtime = Path(os.environ['ICEBERG_RUNTIME_JAR'])
        cls.tmp = tempfile.TemporaryDirectory(prefix='gold-core-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('gold-core-tests')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2')
                     .config('spark.driver.memory', '2g').config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.local.dir', cls.tmp.name + '/local')
                     .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                     .config('spark.jars', str(runtime) + ',' + os.environ['M04_COMMIT_JAR'])
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.lake.type', 'hadoop')
                     .config('spark.sql.catalog.lake.warehouse', cls.tmp.name + '/warehouse').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.B, cls.Q, cls.N = B, Q, QUARTERS
        state_a = generate(11)
        state_b, changed = mutate(state_a, 99)
        cls.changed = changed
        cls.frames_a, cls.frames_b = cls.frames(state_a), cls.frames(state_b)
        cls.start, cls.clock = B, B + QUARTERS * Q
        cls.quarters = [B + k * Q for k in range(QUARTERS)]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    @classmethod
    def frames(cls, state, upto=None):
        from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField, StructType,
                                       TimestampType)
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType()),
                  ('file_version_id', StringType()), ('dataset', StringType())]
        names = [n for n, _ in fields]
        schema = StructType([StructField(n, t, True) for n, t in fields])
        base = dict(themes=[], persons=[], organizations=[], collection_id=1)
        keep = (lambda r: r['observed_at'] < upto) if upto else (lambda r: True)
        frames = {name: cls.spark.createDataFrame(
            [{**{n: None for n in names}, **base, **{k: v for k, v in r.items() if k in names}} for r in rows if keep(r)],
            schema).cache() for name, rows in state.items()}
        frames['quarantine'] = cls.spark.createDataFrame([], schema)
        return frames

    @staticmethod
    def coverage(all_ends):
        """Deterministic per end (independent of which ends are requested): some missing sources, some degraded."""
        from storage.gold import WIDTHS
        rows = []
        for end in all_ends:
            k = int(end.timestamp() // 900)
            for width in WIDTHS:
                for dataset in ('events', 'mentions', 'gkg'):
                    missing = 1 if (k + width) % 7 == 0 else 0
                    rows.append((end, width, dataset, missing, missing == 0, (k + len(dataset)) % 5 != 0))
        return rows

    def core(self, namespace=None, objects=None, control=None, fault=lambda point: None, files_per_day=1):
        import sys
        from storage.gold_core import GoldCore
        sys.path.insert(0, str(Path(__file__).resolve().parent))  # test_storage imports its sibling modules
        from test_storage import MemoryControl
        return GoldCore(self.spark, control or MemoryControl(), objects or MemoryObjects(),
                        namespace=namespace or 'gc_' + uuid.uuid4().hex[:8], manifest_root='mem://gold',
                        files_per_day=files_per_day, fault=fault)

    def silver(self, name, frames):
        from storage.gold_core import SilverSnapshot
        return SilverSnapshot({'namespace': 'synthetic', 'state': name}, frames)

    def bulk(self, core, frames, name, quarters=None, clock=None):
        return core.run(self.silver(name, frames), quarters or self.quarters, clock=clock or self.clock,
                        coverage=self.coverage, start=self.start)

    def content(self, core, name, frame=None):
        """Multiset digest of a table at the head, generation_id excluded (publication ids differ by namespace)."""
        from storage.gold import multiset_digest
        if frame is None:
            frame = core.read(include_evidence=False)[1][name]
        return multiset_digest(frame.drop('generation_id') if 'generation_id' in frame.columns else frame)

    def assertSameState(self, a, b):
        from storage.gold_core import ORDER
        for name in ORDER:
            with self.subTest(table=name):
                self.assertEqual(self.content(a, name), self.content(b, name))

    # -- correctness -----------------------------------------------------------------------------------------------
    def test_bulk_equals_oracle_and_evidence_drill_down(self):
        from pyspark.sql import functions as F
        from storage import gold_cells
        from storage.bootstrap import ARRAYS_NOT_REDUNDANT, masked
        from storage.gold import Gold, multiset_digest
        from storage.gold_assembly import BY_REFERENCE
        from storage.gold_core import ORDER
        from serving.source import verify_outputs
        core = self.core()
        record = self.bulk(core, self.frames_b, 'B')
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        manifest, frames = core.read()
        self.assertEqual(manifest['hash_policy_version'], 'multiset-sha256-sum-v2')
        self.assertEqual(len(manifest['affected_ends']), self.N)
        for name in ORDER:
            full = core.read(include_evidence=False)[1][name]
            self.assertEqual(multiset_digest(full), (manifest['tables'][name]['row_count'], manifest['tables'][name]['content_hash']))
        verify_outputs(manifest, frames)
        B, Q, N = self.B, self.Q, self.N
        ends = [B + k * Q for k in (1, 4, 37, 95, 96, 97, 101, 112, N)]
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(self.frames_b, ends, ends[-1], 'g', self.coverage(sorted({e - timedelta(days=d) for e in ends for d in range(29)})),
                                'm05-v2', 'm05-v3')
        oracle = {k: self.spark.createDataFrame(v.collect(), v.schema) for k, v in oracle.items()}
        for name in OUTPUTS:
            with self.subTest(table=name):
                expected = masked(oracle[name], name)
                candidate = frames[name].filter(F.col('window_end').isin(ends)).select(*expected.columns)
                self.assertGreater(expected.count(), 0)
                self.assertEqual((candidate.exceptAll(expected).count(), expected.exceptAll(candidate).count()), (0, 0))
        self.assertEqual(oracle['windows'].filter(ARRAYS_NOT_REDUNDANT).count(), 0)
        rebuilt = gold_cells.window_evidence(frames['evidence'], gold_cells.requests(self.spark, ends)).select(
            'window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
            F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'sources', 'evidence')
        arrays = oracle['windows'].filter(BY_REFERENCE).select(*rebuilt.columns)
        self.assertGreater(arrays.count(), 0)
        self.assertEqual((rebuilt.exceptAll(arrays).count(), arrays.exceptAll(rebuilt).count()), (0, 0))
        # Layout: at most 3 files (one per width) per day partition of each output commit, 1 per q table.
        for name, bound in (('windows', 3), ('baselines', 3), ('bursts', 3), ('occ', 1), ('cells_distinct', 1)):
            per_day = self.spark.sql(f"SELECT partition, count(*) n FROM {core.prefix}.{name}.files GROUP BY partition").collect()
            self.assertTrue(per_day and max(r.n for r in per_day) <= bound, (name, [r.n for r in per_day]))

    def test_incremental_equals_bulk(self):
        bulk_b = self.core()
        self.bulk(bulk_b, self.frames_b, 'B')
        core = self.core()
        self.bulk(core, self.frames_a, 'A')
        before = core.read(include_evidence=False)[0]
        record = core.run(self.silver('B', self.frames_b), self.changed, clock=self.clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        manifest = core.read(include_evidence=False)[0]
        self.assertLess(len(manifest['affected_ends']), self.N + 1)
        self.assertGreater(len(manifest['recomputed_quarters']), len(self.changed) - 1)
        self.assertEqual(manifest['previous'], core.control.get('operations', before['publication_id'])['manifest_ref'])
        self.assertSameState(core, bulk_b)
        # The previous publication stays readable at its pinned snapshots.
        old = core._at('windows', before['tables']['windows']['snapshot_id'])
        self.assertEqual(old.count(), before['tables']['windows']['row_count'])

    # -- fault injection -----------------------------------------------------------------------------------------------
    def small(self):
        """A short range (16 quarters) for repeated publications."""
        upto = self.B + 16 * self.Q
        return (self.frames(self._state('A'), upto), self.frames(self._state('B'), upto), upto,
                [q for q in self.changed if q < upto], [self.B + k * self.Q for k in range(16)])

    def _state(self, which):
        try:
            from tests.test_gold_cells import generate, mutate
        except ImportError:
            from test_gold_cells import generate, mutate
        state = generate(11)
        return state if which == 'A' else mutate(state, 99)[0]

    def test_crash_after_every_step_then_resume(self):
        from storage.gold_core import ORDER
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        points = [f'{n}:{s}' for n in ORDER for s in ('delete', 'insert', 'verified')] + ['assembled', 'manifest']
        seen, armed = [], {'point': None}

        def fault(point):
            seen.append(point)
            if point == armed['point']:
                raise Crash(point)
        core = self.core(fault=fault)
        self.bulk(core, frames_a, 'A', quarters, clock)
        crashed = []
        for point in points:
            armed['point'] = point
            try:
                core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
            except Crash:
                crashed.append(point)
        armed['point'] = None
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertGreaterEqual(len(crashed), 20, crashed)  # every reachable step crashed once and resumed
        self.assertSameState(core, reference)
        # Resume never repeats a committed step: one insert snapshot per table and publication.
        for name in ('occ', 'windows'):
            steps = [r.summary.get('m04.step') for r in self.spark.sql(
                f'SELECT summary FROM {core.prefix}.{name}.snapshots').collect() if r.summary.get('m04.operation') == record['id']]
            self.assertEqual(steps.count(name + ':insert'), 1, steps)

    def test_crash_after_head_swap_is_idempotent(self):
        frames_a, _, clock, _, quarters = self.small()

        def fault(point):
            if point == 'accepted':
                raise Crash(point)
        core = self.core(fault=fault)
        with self.assertRaises(Crash):
            self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()
        record = self.bulk(core, frames_a, 'A', quarters, clock)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertEqual(core.head(), head)

    def test_writer_storing_other_rows_is_detected(self):
        from storage.gold_core import GoldCore
        frames_a, _, clock, _, quarters = self.small()
        core = self.core()
        original = GoldCore._layout

        def corrupt(self, frame, name, days):
            frame = original(self, frame, name, days)
            return frame.unionByName(frame.limit(1)) if name == 'windows' else frame
        GoldCore._layout = corrupt
        try:
            with self.assertRaisesRegex(RuntimeError, 'differ from the computed candidate'):
                self.bulk(core, frames_a, 'A', quarters, clock)
        finally:
            GoldCore._layout = original
        self.assertIsNone(core.head())

    def test_concurrent_publication_refused_then_abandon_rolls_back(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)

        def fault(point):
            if point == 'windows:insert':
                raise Crash(point)
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()
        core.fault = fault
        with self.assertRaises(Crash):
            core.run(self.silver('A2', frames_a), quarters[:3], clock=clock, coverage=self.coverage)
        pending = [r for r in core.control.rows('operations') if r['state'] == 'PENDING']
        self.assertEqual(len(pending), 1)
        core.fault = lambda point: None
        with self.assertRaisesRegex(RuntimeError, 'Unfinished Gold core publication'):
            core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(core.head(), head)
        core.abandon(pending[0]['id'])
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertSameState(core, reference)

    def test_stale_head_is_rejected_and_rolled_back_next_time(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()

        def fault(point):
            if point == 'manifest':  # another writer moved the head meanwhile
                core.control.put('heads', core.head_key, {**head, 'publication_id': 'other'})
        core.fault = fault
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'REJECTED')
        self.assertEqual(core.head()['publication_id'], 'other')
        core.control.put('heads', core.head_key, head)  # restore the true head; tables hold the rejected writes
        core.fault = lambda point: None
        record = core.run(self.silver('B', frames_b), changed, clock=clock + self.Q, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        for name in ('occ', 'evidence', 'cells_distinct'):
            self.assertEqual(self.content(core, name), self.content(reference, name))

    def test_evidence_retention_follows_pinned_releases(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        first = core.head()['manifest_ref']
        old = core.manifest(first)['evidence_revisions']
        with_rows = {r.qrev for r in core.read()[1]['evidence'].select('qrev').distinct().collect()}
        core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage, retain=[first])
        manifest, frames = core.read()
        # Old revisions of changed quarters that had evidence rows (an empty quarter's qrev has no rows).
        replaced = {q: v for q, v in old.items() if manifest['evidence_revisions'][q] != v and v in with_rows}
        self.assertTrue(replaced)
        present = {r.qrev for r in core.read(include_evidence=False)[1]['evidence'].select('qrev').distinct().collect()}
        self.assertTrue(set(replaced.values()) <= present)          # pinned release keeps its quarter revisions
        self.assertFalse(set(replaced.values()) & {r.qrev for r in frames['evidence'].select('qrev').distinct().collect()})
        core.run(self.silver('B', frames_b), [], clock=clock + self.Q, coverage=self.coverage)  # release unpinned
        present = {r.qrev for r in core.read(include_evidence=False)[1]['evidence'].select('qrev').distinct().collect()}
        self.assertFalse(set(replaced.values()) & present)
        self.assertEqual(self.content(core, 'evidence'), self.content(core, 'evidence', core.read()[1]['evidence']))


if __name__ == '__main__':
    unittest.main()
