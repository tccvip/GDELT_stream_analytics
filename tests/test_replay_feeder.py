"""B′ replay feeder (processing.streaming.replay_feeder): selection planning and rate pacing. Pure: no services."""
from datetime import datetime, timedelta, timezone
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from processing.streaming import replay_feeder as rf

START = datetime(2026, 11, 6, tzinfo=timezone.utc)
FEEDS = [(d, f) for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')]


def selection(slots, missing=(), absent=()):
    rows = []
    for t in slots:
        stamp = t.strftime('%Y%m%d%H%M%S')
        for d, f in FEEDS:
            if (d, f, stamp) in absent:
                continue
            if (d, f, stamp) in missing:
                rows.append({'source': {'dataset': d, 'feed': f, 'slot': stamp}, 'acquisition': 'MISSING', 'binding': None})
            else:
                rows.append({'source': {'dataset': d, 'feed': f, 'slot': stamp}, 'acquisition': 'REGISTERED',
                             'binding': {'source_version': f'v-{d}-{f}-{stamp}'}})
    return rows


class PlanTests(unittest.TestCase):
    def test_orders_slots_and_maps_bound_and_missing_sources(self):
        slots = [START, START + timedelta(minutes=15)]
        miss = ('mentions', 'translingual', '20261106001500')
        planned = rf.plan(selection(slots, missing={miss}), START, START + timedelta(minutes=30))
        self.assertEqual([s for s, _ in planned], ['20261106000000', '20261106001500'])
        self.assertEqual(len(planned[0][1]), 6)
        self.assertIn(('mentions', 'translingual', 'missing', None), planned[1][1])
        self.assertIn(('events', 'main', 'publish', 'v-events-main-20261106001500'), planned[1][1])

    def test_non_terminal_selection_is_refused_before_any_publication(self):
        rows = selection([START], absent={('gkg', 'main', '20261106000000')})
        with self.assertRaisesRegex(ValueError, 'gkg/main/20261106000000: absent'):
            rf.plan(rows, START, START + timedelta(minutes=15))
        rows = selection([START])
        rows[0]['acquisition'] = 'REJECTED'
        with self.assertRaisesRegex(ValueError, 'REJECTED'):
            rf.plan(rows, START, START + timedelta(minutes=15))


class FeedTests(unittest.TestCase):
    def run_feed(self, rate, publish_seconds=0.0):
        now = [0.0]
        sleeps = []

        def clock():
            return now[0]

        def sleep(s):
            sleeps.append(round(s, 3))
            now[0] += s

        class Bronze:
            def registered(self, version):
                return {'compressed_size_bytes': 1000}

        class Ledger:
            missing_calls = []

            def missing(self, *args):
                self.missing_calls.append(args[:3])

        def publish_registered(bronze, ledger, publisher, epoch, version, **kw):
            assert kw['require_handoff'] is True
            now[0] += publish_seconds
            return {'state': 'PUBLISHED', 'marker': {'expected_records': 7}}
        planned = rf.plan(selection([START + timedelta(minutes=15 * k) for k in range(3)],
                                    missing={('gkg', 'translingual', '20261106000000')}),
                          START, START + timedelta(minutes=45))
        ledger = Ledger()
        with tempfile.TemporaryDirectory() as d, mock.patch('storage.ledger.publish_registered', publish_registered):
            out = Path(d) / 'feeder.jsonl'
            summary = rf.feed(planned, bronze=Bronze(), ledger=ledger, publisher=None, epoch='e',
                              end_offsets=lambda: {'t': {'0': 1}}, out=out, slots_per_minute=rate, clock=clock, sleep=sleep)
            lines = [json.loads(x) for x in out.read_text().splitlines()]
        return summary, lines, sleeps, ledger

    def test_rate_paces_slot_starts(self):
        summary, lines, sleeps, ledger = self.run_feed(rate=4, publish_seconds=1.0)   # one slot per 15 s
        self.assertEqual(sleeps, [10.0, 9.0])     # 15 s interval minus the slot's publishing (5 then 6 sources × 1 s)
        self.assertEqual((summary['slots'], summary['published'], summary['missing']), (3, 17, 1))
        self.assertEqual(summary['bytes'], 17 * 1000)
        self.assertEqual(summary['records'], 17 * 7)
        self.assertEqual([l['published'] for l in lines], [5, 6, 6])
        self.assertEqual(ledger.missing_calls, [('gkg', 'translingual', '20261106000000')])

    def test_slow_slots_never_compress_the_schedule(self):
        _, _, sleeps, _ = self.run_feed(rate=60, publish_seconds=1.0)    # 1 s interval, 6 s per slot
        self.assertEqual(sleeps, [])

    def test_max_rate_does_not_sleep(self):
        summary, _, sleeps, _ = self.run_feed(rate=None)
        self.assertEqual((sleeps, summary['slots']), ([], 3))


if __name__ == '__main__':
    unittest.main()
