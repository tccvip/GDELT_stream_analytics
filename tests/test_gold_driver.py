"""B′ Gold driver (processing.streaming.gold_driver) and the handoff cadence boundary (storage.gold_assembly).

Pure tests: no Spark, no services. The Gold core, control, store and Silver frames are in-memory fakes; the real
Gold core with `full_cadence_from` is covered by the opt-in tests in test_gold_core.py.
"""
from datetime import datetime, timedelta, timezone
import json
import unittest

from processing.streaming import gold_driver as gd
from storage import gold_assembly as assembly

Q = timedelta(minutes=15)
START = datetime(2031, 3, 1, tzinfo=timezone.utc)
W = START + 8 * Q                                   # handoff: bootstrap clock
FEEDS = [(d, f) for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')]


def stamp(t):
    return t.strftime('%Y%m%d%H%M%S')


def slot_rows(t, state='CONSUMED', batch=0, missing=(), version=None):
    rows = []
    for d, f in FEEDS:
        s = 'MISSING' if (d, f) in missing else state
        rows.append({'dataset': d, 'feed': f, 'slot': stamp(t), 'state': s,
                     'file_version_id': None if s == 'MISSING' else (version or f'v-{d}-{f}-{stamp(t)}'),
                     'marker': {'counts': {'rejected': 0}} if s in ('CONSUMED', 'PUBLISHED') else None,
                     'consumed': {'batch_id': batch} if s == 'CONSUMED' else None})
    return rows


class _Quarantine:
    def select(self, *_):
        return self

    def distinct(self):
        return self

    def toLocalIterator(self):
        return iter([])


class FakeControl:
    def __init__(self):
        self.heads = {}

    def get(self, table, key):
        assert table == 'heads'
        value = self.heads.get(key)
        return json.loads(json.dumps(value)) if value is not None else None

    def put(self, table, key, value):
        assert table == 'heads'
        self.heads[key] = json.loads(json.dumps(value))


class FakeStore:
    def __init__(self):
        self.objects = {}

    def create(self, uri, raw, digest, size):
        if uri in self.objects and self.objects[uri] != raw:
            raise ValueError('conflict')
        self.objects[uri] = raw

    def read(self, uri):
        return self.objects[uri]


class FakeCore:
    """Head + manifests in memory; `run` records its inputs, evaluates coverage, then swaps the head."""
    def __init__(self, crash=None):
        self.crash, self.calls, self.manifests, self.n = crash, [], {}, 0
        bootstrap = {'silver': {'namespace': 'silver_ns', 'operation': 'op', 'snapshot_vector': {
            n: {'snapshot_id': 1, 'schema_json': '{}'} for n in gd.SILVER_TABLES}},
            'clock': W.isoformat(), 'range_start': START.isoformat(), 'output_cadence': 'natural'}
        self._swap('boot', bootstrap)

    def _swap(self, publication, manifest):
        self.manifests[publication] = manifest
        self._head = {'publication_id': publication, 'manifest_ref': {'uri': publication}}

    def head(self):
        return dict(self._head)

    def manifest(self, ref):
        return json.loads(json.dumps(self.manifests[ref['uri']]))

    def run(self, silver, quarters, *, clock, coverage):
        call = {'identity': json.loads(json.dumps(silver.identity)), 'quarters': [q.isoformat() for q in quarters],
                'clock': clock.isoformat(), 'coverage': coverage([clock])}
        self.calls.append(call)
        if self.crash == 'before':
            self.crash = None
            raise InterruptedError('crash before head swap')
        self.n += 1
        self._swap(f'pub{self.n}', {'silver': call['identity'], 'clock': call['clock'],
                                   'range_start': START.isoformat(), 'output_cadence': 'full',
                                   'full_cadence_from': W.isoformat()})
        if self.crash == 'after':
            self.crash = None
            raise InterruptedError('crash after head swap')
        return {'generation_state': 'ACCEPTED', 'id': f'pub{self.n}'}


class World:
    """Ledger rows, stream batches and Bronze registrations the driver reads."""
    def __init__(self, crash=None):
        self.rows = [r for k in range(8) for r in slot_rows(START + k * Q, state='HISTORICAL_COMMITTED')]
        self.batches = []
        self.sources = []
        self.control, self.store, self.core = FakeControl(), FakeStore(), FakeCore(crash)
        handoff = {'ledger_id': 'L', 'gold_namespace': 'gold_ns', 'silver_namespace': 'silver_ns',
                   'watermark': W.isoformat()}
        self.driver = gd.Driver({'stream_id': 's'}, handoff, control=self.control, core=lambda manifest: self.core,
                                read_batches=lambda after: [b for b in self.batches if b['batch_id'] > after],
                                read_ledger=lambda since: [r for r in self.rows if r['slot'] >= since],
                                read_sources=lambda ids: [x for x in self.sources if x['id'] in set(ids)], store=self.store,
                                frames=lambda vector: {'quarantine': _Quarantine()}, manifest_root='mem://w')

    def batch(self, batch_id, quarters, receipts=None):
        self.batches.append({'batch_id': batch_id, 'result': {'changed_quarters': [q.isoformat() for q in quarters],
                                                              'receipts': receipts or {}}})


class PureRuleTests(unittest.TestCase):
    def test_split_quarters_defers_incomplete_and_unions_pending(self):
        q1, q2, q3 = W, W + Q, W + 2 * Q
        publish, pending, outside = gd.split_quarters([q3.isoformat()], [q1.isoformat(), q2.isoformat()], W + 2 * Q, START)
        self.assertEqual(publish, [q1, q2])
        self.assertEqual(pending, [q3])
        self.assertEqual(outside, [])
        self.assertEqual(gd.split_quarters([], [START - Q], W, START)[2], [START - Q])

    def test_clock_advances_over_terminal_slots_only(self):
        rows = slot_rows(W) + slot_rows(W + Q, missing=FEEDS) + slot_rows(W + 2 * Q, state='PUBLISHED')
        self.assertEqual(gd.advance_clock(rows, W), W + 2 * Q)        # a MISSING-only slot completes too

    def test_consumed_by_a_later_batch_is_not_consumed_at_the_pinned_batch(self):
        rows = gd.as_of_batch(slot_rows(W, batch=5), 4)
        self.assertEqual({r['state'] for r in rows}, {'PUBLISHED'})
        self.assertEqual(gd.advance_clock(rows, W), W)
        self.assertEqual({r['state'] for r in gd.as_of_batch(slot_rows(W, batch=4), 4)}, {'CONSUMED'})

    def test_presence_ignores_wall_clock_registration_time(self):
        """A replayed historical slot is registered (wall clock) long after its own slot (event time)."""
        rows = slot_rows(START, state='HISTORICAL_COMMITTED') + slot_rows(START + Q)
        late = datetime(2099, 1, 1, tzinfo=timezone.utc).isoformat()
        sources = [{'id': r['file_version_id'], 'registered_at': late, 'quality': None} for r in rows]
        frozen = gd.presence(rows, sources, START + 2 * Q)
        self.assertTrue(all(v == [True, True] for v in frozen.values()))
        self.assertEqual(len(frozen), 12)
        find = gd.lookup(frozen)
        self.assertEqual(find('events', 'main', stamp(START)), (True, True))
        self.assertEqual(find('events', 'main', stamp(START + 5 * Q)), (False, True))   # no row: missing, quality kept

    def test_presence_quality_and_missing(self):
        rows = slot_rows(START, missing=[('gkg', 'main')])
        sources = [{'id': r['file_version_id'], 'quality': 'DEGRADED' if r['dataset'] == 'events' else None}
                   for r in rows if r['file_version_id']]
        frozen = gd.presence(rows, sources, START + Q)
        self.assertEqual(frozen[f'events|main|{stamp(START)}'], [True, False])
        self.assertEqual(frozen[f'gkg|main|{stamp(START)}'], [False, True])

    def test_marker_rejects_come_from_consumed_markers(self):
        rows = slot_rows(W)
        rows[0]['marker'] = {'counts': {'rejected': 1}}
        self.assertEqual(gd.marker_rejects(rows), [(rows[0]['file_version_id'], 'events')])

    def test_vector_after_folds_batch_receipts(self):
        vector = {'events': {'snapshot_id': 1, 'table_uuid': 'u'}, 'gkg': {'snapshot_id': 2, 'table_uuid': 'g'}}
        after = gd.vector_after(vector, [{'result': {'receipts': {'events': 7, 'gkg': None}}},
                                         {'result': {'receipts': {'events': 9}}}])
        self.assertEqual(after, {'events': {'snapshot_id': 9, 'table_uuid': 'u'}, 'gkg': {'snapshot_id': 2, 'table_uuid': 'g'}})
        self.assertEqual(vector['events']['snapshot_id'], 1)


class CadenceBoundaryTests(unittest.TestCase):
    H = datetime(2031, 3, 2, 2, 0, tzinfo=timezone.utc)

    def test_natural_before_and_full_after_the_boundary(self):
        off = self.H - Q                       # 01:45, off the hourly and daily cadence
        self.assertFalse(assembly.on_cadence(off, 60, 'full', self.H))
        self.assertTrue(assembly.on_cadence(off, 15, 'full', self.H))
        self.assertTrue(assembly.on_cadence(self.H, 60, 'full', self.H))          # on cadence at the boundary
        self.assertFalse(assembly.on_cadence(self.H, 1440, 'full', self.H))       # 02:00 is not a daily end
        self.assertTrue(assembly.on_cadence(self.H + Q, 1440, 'full', self.H))    # full after it
        with self.assertRaises(ValueError):
            assembly.on_cadence(self.H, 60, 'natural', self.H)

    def test_uniform_requests_are_unchanged(self):
        ends = [self.H + k * Q for k in range(3)]
        for cadence in ('full', 'natural'):
            all_ends = sorted({e - timedelta(days=k) for e in ends for k in range(29)})
            old = [(e, w, e in ends) for e in all_ends for w in assembly.WIDTHS if assembly.on_cadence(e, w, cadence)]
            self.assertEqual(assembly.requests(ends, cadence), old)

    def test_boundary_requests_keep_training_ends_of_full_cadence_ends(self):
        end = self.H + Q                       # 02:15: a full-cadence current end after the boundary
        wanted = assembly.requests([self.H - Q, end], 'full', self.H)
        keys = {(e, w): c for e, w, c in wanted}
        for k in range(1, 29):                 # its 1 h and 24 h training ends lie before H and off the natural cadence
            self.assertIn((end - timedelta(days=k), 60), keys)
            self.assertIn((end - timedelta(days=k), 1440), keys)
            self.assertFalse(keys[(end - timedelta(days=k), 60)])
        self.assertTrue(keys[(end, 60)])
        self.assertTrue(keys[(self.H - Q, 15)])
        self.assertNotIn((self.H - Q, 60), keys)      # 01:45 / 1 h: off the natural cadence, no current end needs it


class DriverTests(unittest.TestCase):
    def test_idle_without_new_batches_or_clock_movement(self):
        w = World()
        self.assertEqual(w.driver.tick()['state'], 'IDLE')
        self.assertEqual(w.core.calls, [])

    def test_deferred_quarters_persist_and_publish_when_the_clock_reaches_them(self):
        w = World()
        w.rows += slot_rows(W, batch=0)                               # slot W complete; slot W+Q still publishing
        w.rows += slot_rows(W + Q, state='PUBLISHED')
        w.batch(0, [W, W + Q], receipts={'events': 7})
        first = w.driver.tick()
        self.assertEqual((first['state'], first['clock'], first['changed_quarters'], first['pending_quarters']),
                         ('PUBLISHED', (W + Q).isoformat(), 1, 1))
        self.assertEqual(w.core.calls[0]['quarters'], [W.isoformat()])
        head_state = w.core.manifest(w.core.head()['manifest_ref'])['silver']
        self.assertEqual((head_state['batch_id'], head_state['pending_quarters']), (0, [(W + Q).isoformat()]))
        self.assertEqual(head_state['snapshot_vector']['events']['snapshot_id'], 7)
        # No new batch: slot W+Q completes because its last sources are recorded MISSING upstream.
        w.rows = [r for r in w.rows if r['slot'] != stamp(W + Q)] + slot_rows(W + Q, missing=FEEDS)
        second = w.driver.tick()
        self.assertEqual((second['state'], second['clock'], second['cursor']), ('PUBLISHED', (W + 2 * Q).isoformat(), 0))
        self.assertEqual(w.core.calls[1]['quarters'], [(W + Q).isoformat()])
        self.assertEqual(w.core.manifest(w.core.head()['manifest_ref'])['silver']['pending_quarters'], [])
        self.assertEqual(w.driver.tick()['state'], 'IDLE')

    def test_clock_only_advance_publishes_new_ends_with_no_changed_quarters(self):
        w = World()
        w.rows += slot_rows(W, missing=FEEDS)                         # an all-MISSING slot: no batch at all
        result = w.driver.tick()
        self.assertEqual((result['state'], result['clock'], result['cursor']), ('PUBLISHED', (W + Q).isoformat(), -1))
        self.assertEqual(w.core.calls[0]['quarters'], [])
        missing = {r[3] for r in w.core.calls[0]['coverage'] if r[1] == 15}
        self.assertEqual(missing, {2})        # the 15 min window at W+Q: both feeds of each dataset missing

    def test_registered_after_the_clock_is_still_present_in_coverage(self):
        w = World()
        w.rows += slot_rows(W, batch=0)
        w.sources = [{'id': r['file_version_id'], 'registered_at': '2099-01-01T00:00:00+00:00', 'quality': None}
                     for r in w.rows]
        w.batch(0, [W])
        w.driver.tick()
        rows = [r for r in w.core.calls[0]['coverage'] if r[1] == 15]
        self.assertTrue(rows and all(r[3] == 0 and r[4] for r in rows))

    def test_crash_before_head_swap_resumes_the_frozen_plan(self):
        w = World(crash='before')
        w.rows += slot_rows(W, batch=0)
        w.batch(0, [W])
        with self.assertRaises(InterruptedError):
            w.driver.tick()
        planned = w.control.get('heads', 'gold-driver-plan:gold_ns')
        self.assertEqual(planned['state'], 'PLANNED')
        # The ledger and the stream move on before the restart.
        w.rows += slot_rows(W + Q, batch=1)
        w.batch(1, [W + Q])
        resumed = w.driver.tick()
        self.assertTrue(resumed['resumed'])
        self.assertEqual(w.core.calls[1], w.core.calls[0])         # identical inputs: same identity, Q*, clock
        self.assertEqual(resumed['clock'], (W + Q).isoformat())
        self.assertEqual(w.control.get('heads', 'gold-driver-plan:gold_ns')['state'], 'DONE')
        nxt = w.driver.tick()                                       # only now a new plan against the newer state
        self.assertEqual((nxt['clock'], nxt['cursor']), ((W + 2 * Q).isoformat(), 1))

    def test_crash_after_head_swap_marks_the_plan_done_without_republishing(self):
        w = World(crash='after')
        w.rows += slot_rows(W, batch=0)
        w.batch(0, [W])
        with self.assertRaises(InterruptedError):
            w.driver.tick()
        recovered = w.driver.tick()
        self.assertTrue(recovered['recovered'])
        self.assertEqual(len(w.core.calls), 1)
        self.assertEqual(w.control.get('heads', 'gold-driver-plan:gold_ns')['state'], 'DONE')
        self.assertEqual(w.driver.tick()['state'], 'IDLE')

    def test_foreign_head_under_an_unfinished_plan_is_refused(self):
        w = World(crash='before')
        w.rows += slot_rows(W, batch=0)
        w.batch(0, [W])
        with self.assertRaises(InterruptedError):
            w.driver.tick()
        w.core._swap('other', {**w.core.manifests['boot'], 'clock': (W + Q).isoformat()})
        with self.assertRaises(RuntimeError):
            w.driver.tick()

    def test_presence_object_is_content_addressed_and_checked(self):
        w = World(crash='before')
        w.rows += slot_rows(W, batch=0)
        w.batch(0, [W])
        with self.assertRaises(InterruptedError):
            w.driver.tick()
        uri = w.control.get('heads', 'gold-driver-plan:gold_ns')['identity']['presence']['uri']
        w.store.objects[uri] = w.store.objects[uri].replace(b'true', b'false', 1)
        with self.assertRaises(ValueError):
            w.driver.tick()


if __name__ == '__main__':
    unittest.main()


class LeanIncrementalFlagTests(unittest.TestCase):
    """ADR-009 O1 extension (2026-12-14): lean incremental publications are an explicit experiment opt-in."""

    def test_only_exactly_one_enables_it(self):
        from unittest import mock
        from storage.gold_core import LEAN_INCREMENTAL_FLAG, lean_incremental_allowed
        self.assertEqual(LEAN_INCREMENTAL_FLAG, 'BPRIME_EXPERIMENT_LEAN_INCREMENTAL')
        with mock.patch.dict('os.environ', {}, clear=True):
            self.assertFalse(lean_incremental_allowed())
            self.assertEqual(gd.persistence_mode(), 'full')
        for value, expected in (('1', True), ('0', False), ('true', False), ('', False), (' 1', False)):
            with self.subTest(value=value), mock.patch.dict('os.environ', {LEAN_INCREMENTAL_FLAG: value}):
                self.assertEqual(lean_incremental_allowed(), expected)
                self.assertEqual(gd.persistence_mode(), 'lean' if expected else 'full')


class ScopedSourcesTests(unittest.TestCase):
    """Step 3 fix #3: the driver reads only the registrations of the versions it uses."""
    def test_reads_only_present_versions(self):
        w = World()
        asked = []
        w.driver.read_sources = lambda ids: (asked.append(sorted(ids)), [])[1]
        w.rows += slot_rows(W, batch=0)
        w.batch(0, [W])
        w.driver.tick()
        present = sorted(r['file_version_id'] for r in w.rows if r['state'] in ('HISTORICAL_COMMITTED', 'CONSUMED'))
        self.assertEqual(asked[0], present)                      # presence: exactly the present versions
        self.assertTrue(all(ids == [] for ids in asked[1:]))      # reject rule: no quarantine, no marker rejects
