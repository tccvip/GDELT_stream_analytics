"""C2 frozen planner/admission: cumulative successors, refusals and immutability (synthetic inputs)."""
import copy
from pathlib import Path
import tempfile
import unittest

from deployment.planner import admit, digest, new_domain, write_once, DATASETS, FEEDS

K1, K2 = '111111111111', '222222222222'
SLOTS = ['20261209103000', '20261209104500', '20261209110000', '20261209111500']


def world(slots=SLOTS, cursor='20261209113000'):
    sources, eligible = {}, {}
    for s in slots + ['20261209113000']:  # one post-cutoff slot is registered too
        for d in DATASETS:
            for f in FEEDS:
                k = f'{d}/{f}/{s}';v = {'file_version_id': 'v-' + k, 'sha256': 'h-' + k, 'manifest_ref': {'sha256': 'm-' + k}}
                sources[k] = v;eligible[k] = {**v, 'file_id': 'f-' + k}
    supervisor = {'cursor': cursor, 'initial_cursor': slots[0], 'eligible': eligible, 'missing': {}, 'blocked': {}}
    return sources, supervisor


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.domain = new_domain('cday', SLOTS[0]);self.sources, self.sup = world()

    def first(self):
        m = admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.domain['epochs'].append({'key': K1, 'epoch_manifest_sha256': digest(m), 'state': 'COMPLETE', 'contract_sha256': 'c1'})
        return m

    def test_first_epoch_admits_complete_population_and_excludes_post_cutoff(self):
        m = self.first()
        self.assertEqual(len(m['admitted']), 12)
        self.assertEqual({a['key'].rsplit('/', 1)[1] for a in m['admitted']}, {SLOTS[0], SLOTS[1]})
        self.assertEqual(m['ends'], ['2026-12-09T11:00:00+00:00'])
        self.assertEqual((m['silver_namespace'], m['batch_id'], m['gold_namespace']), ('p5_s_' + K1, 'p5_b_' + K1, 'p5_g_cday'))
        self.assertIsNone(m['predecessor'])

    def test_successor_is_cumulative_and_bound_to_predecessor(self):
        first = self.first()
        m = admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)
        self.assertEqual(len(m['admitted']), 24)
        self.assertTrue({a['file_version_id'] for a in first['admitted']} <= {a['file_version_id'] for a in m['admitted']})
        self.assertEqual(m['ends'], ['2026-12-09T11:00:00+00:00', '2026-12-09T11:30:00+00:00'])
        self.assertEqual(m['predecessor'], {'key': K1, 'epoch_manifest_sha256': digest(first), 'contract_sha256': 'c1'})
        self.assertNotIn('20261209113000', {a['key'].rsplit('/', 1)[1] for a in m['admitted']})  # post-cutoff excluded

    def test_missing_manifests_and_eligibility_mismatch_refuse(self):
        del self.sup['eligible']['gkg/translingual/20261209104500']
        with self.assertRaisesRegex(ValueError, 'Missing manifests.*gkg/translingual/20261209104500'):
            admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.sources, self.sup = world();self.sources['events/main/20261209103000']['sha256'] = 'other'
        with self.assertRaisesRegex(ValueError, 'differs from Bronze'):
            admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)

    def test_recorded_missing_is_carried_not_manufactured(self):
        k = 'gkg/translingual/20261209104500';self.sup['missing'][k] = {'source': {}};del self.sup['eligible'][k]
        m = admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.assertEqual(m['missing'], [k]);self.assertEqual(len(m['admitted']), 11)

    def test_unresolved_work_refuses(self):
        cases = []
        s = copy.deepcopy(self.sup);s['cursor'] = '20261209104500';cases.append((s, 'not settled'))
        s = copy.deepcopy(self.sup);s['blocked']['events/main/20261209103000'] = {'kind': 'X'};cases.append((s, 'blocked sources'))
        s = copy.deepcopy(self.sup);s['initial_cursor'] = '20261209104500';cases.append((s, 'starts after the domain start'))
        for sup, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                admit(self.domain, None, '20261209110000', self.sources, sup, key=K1)
        first = self.first();self.domain['epochs'][-1]['state'] = 'PREPARED'
        with self.assertRaisesRegex(ValueError, 'predecessor epoch .* is PREPARED'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)

    def test_reused_bindings_refuse(self):
        first = self.first()
        with self.assertRaisesRegex(ValueError, 'Binding reused: epoch key'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K1)
        with self.assertRaisesRegex(ValueError, 'Binding reused: p5_b_' + K2):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2, existing={'p5_b_' + K2})

    def test_mismatched_predecessor_refuses(self):
        first = self.first()
        tampered = copy.deepcopy(first);tampered['admitted'].pop()
        with self.assertRaisesRegex(ValueError, 'Mismatched predecessor: the epoch manifest'):
            admit(self.domain, tampered, '20261209113000', self.sources, self.sup, key=K2)
        with self.assertRaisesRegex(ValueError, 'Mismatched predecessor: the domain has no epochs'):
            admit(new_domain('cday', SLOTS[0]), first, '20261209113000', self.sources, self.sup, key=K2)
        with self.assertRaisesRegex(ValueError, 'Cutoff must advance'):
            admit(self.domain, first, '20261209110000', self.sources, self.sup, key=K2)
        changed = 'events/main/20261209103000'
        self.sources[changed] = {**self.sources[changed], 'file_version_id': 'v-new', 'sha256': 'h-new'}
        self.sup['eligible'][changed] = {**self.sup['eligible'][changed], 'file_version_id': 'v-new', 'sha256': 'h-new'}
        with self.assertRaisesRegex(ValueError, 'Missing dependencies: predecessor version changed'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)

    def test_epoch_manifest_is_immutable(self):
        with tempfile.TemporaryDirectory() as t:
            path = Path(t) / 'epochs' / K1 / 'epoch.json'
            write_once(path, {'a': 1})
            with self.assertRaises(FileExistsError):
                write_once(path, {'a': 2})


if __name__ == '__main__':
    unittest.main()


class PrepareBindingTests(unittest.TestCase):
    def test_prepare_epoch_subcommand_dispatches_with_options(self):
        import os
        from unittest.mock import patch
        from deployment import node
        seen = []
        with patch.object(node, 'load', return_value={'application_artifact': 'a'}), patch.object(node, 'configure', return_value='d'), \
                patch('deployment.runtime.verify', return_value={'processing_artifact': 'a'}), \
                patch('deployment.planner.prepare_epoch', side_effect=lambda c, d, t, create_start=None, max_offsets=None: seen.append((d, t, create_start))), \
                patch.dict(os.environ, {'GDELT_CONFIG': '/dev/null'}):
            self.assertEqual(node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209110000', '--create-start', '20261209103000']), 0)
            self.assertEqual(node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000']), 0)
        self.assertEqual(seen, [('cday', '20261209110000', '20261209103000'), ('cday', '20261209113000', None)])


class BatchSizingTests(unittest.TestCase):
    """C3: a frozen epoch is consumed in as few micro-batches as the bound allows."""
    def test_default_consumes_epoch_in_one_batch_up_to_bound(self):
        from deployment.planner import frozen_max_offsets, FROZEN_EPOCH_MAX_OFFSETS
        self.assertEqual(frozen_max_offsets(43245), 43245)            # epoch 2: one batch instead of 22
        self.assertEqual(frozen_max_offsets(21575), 21575)
        self.assertEqual(frozen_max_offsets(10 ** 6), FROZEN_EPOCH_MAX_OFFSETS)
        self.assertEqual(frozen_max_offsets(0), 1)

    def test_operator_override_is_bounded_and_positive(self):
        from deployment.planner import frozen_max_offsets
        self.assertEqual(frozen_max_offsets(43245, override=2000), 2000)
        self.assertEqual(frozen_max_offsets(500, override=2000), 500)
        for bad in (0, -1, True, 1.5):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                frozen_max_offsets(43245, override=bad)

    def test_prepare_epoch_passes_override_from_cli(self):
        import os
        from unittest.mock import patch
        from deployment import node
        seen = []
        with patch.object(node, 'load', return_value={'application_artifact': 'a'}), patch.object(node, 'configure', return_value='d'), \
                patch('deployment.runtime.verify', return_value={'processing_artifact': 'a'}), \
                patch('deployment.planner.prepare_epoch', side_effect=lambda c, d, t, create_start=None, max_offsets=None: seen.append(max_offsets)), \
                patch.dict(os.environ, {'GDELT_CONFIG': '/dev/null'}):
            node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000', '--max-offsets', '5000'])
            node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000'])
        self.assertEqual(seen, [5000, None])
