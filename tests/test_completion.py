"""C4 serialized completion/publication gate and domain epoch states (synthetic control state)."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from deployment.completion import advance, authorize, domain_of, gate, published, verified

K = 'aaaaaaaaaaaa'
CONTRACT = {'query_epoch': K, 'publications': {'v1': 'p1', 'v2': 'p2'}, 'ends': ['2026-12-09T11:00:00+00:00'],
            'silver_namespace': 'p5_s_' + K, 'gold_namespace': 'p5_g_cday'}


class Control:
    def __init__(self):
        self.heads = {'m06:query:' + K: {'complete_versions': ['v2', 'v1']},
                      'p5_s_' + K: {'source_versions': ['v1', 'v2'], 'complete_source_versions': ['v1', 'v2']},
                      'm06:scope:p5_g_cday': {'ends': ['2026-12-09T11:00:00+00:00'], 'generation_id': 'g1'},
                      'gold:p5_g_cday': {'id': 'gold:p5_g_cday', 'generation_id': 'g1', 'operation_id': 'g1'}}
        self.operations = {'g1': {'state': 'COMPLETE', 'generation_state': 'ACCEPTED',
                                  'plan': {'silver_head': 'p5_s_' + K, 'ends': ['2026-12-09T11:00:00+00:00'], 'source_versions': ['v1', 'v2']}}}
        self.owners = {'canonical': {'state': 'STOPPED'}};self.dirty = [];self.repairs = []

    def get(self, table, key):
        return copy.deepcopy(getattr(self, table).get(key))

    def rows(self, table):
        return copy.deepcopy(getattr(self, table))


class GateTests(unittest.TestCase):
    def test_complete_final_scope_passes(self):
        facts = gate(Control(), CONTRACT)
        self.assertEqual((facts['generation_id'], facts['source_versions']), ('g1', 2))

    def test_every_disagreement_blocks_authorization(self):
        cases = {
            'not every frozen source version': lambda c: c.heads['m06:query:' + K].update(complete_versions=['v1']),
            'Silver head does not hold': lambda c: c.heads['p5_s_' + K].update(source_versions=['v1']),
            'scope endpoints differ': lambda c: c.heads['m06:scope:p5_g_cday'].update(ends=['2026-12-09T10:45:00+00:00']),
            'not the final scope generation': lambda c: c.heads['gold:p5_g_cday'].update(generation_id='g0'),
            'not accepted': lambda c: c.operations['g1'].update(generation_state='VALIDATED'),
            "does not pin this epoch": lambda c: c.operations['g1']['plan'].update(silver_head='p5_s_other'),
            'owner is RUNNING': lambda c: c.owners['canonical'].update(state='RUNNING'),
            'pending dirty work': lambda c: c.dirty.append({'query_epoch': K, 'state': 'PENDING'}),
            'unfinished repair': lambda c: c.repairs.append({'gold_head': 'gold:p5_g_cday', 'state': 'RUNNING'}),
        }
        for message, mutate in cases.items():
            control = Control();mutate(control)
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                gate(control, CONTRACT)


class DomainStateTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);base = Path(self.t.name)
        self.domain = base / 'domains' / 'cday.json';self.domain.parent.mkdir()
        self.root = base / 'epochs' / K;self.root.mkdir(parents=True)
        (self.root / 'epoch.json').write_text(json.dumps({'domain': 'cday', 'key': K}))
        (self.root / 'contract.json').write_text(json.dumps(CONTRACT))
        self.write([{'key': 'oldoldoldold', 'state': 'COMPLETE'}, {'key': K, 'state': 'PREPARED'}])

    def write(self, epochs):
        self.domain.write_text(json.dumps({'domain': 'cday', 'epochs': epochs}))

    def state(self):
        return json.loads(self.domain.read_text())['epochs'][-1]

    def test_lifecycle_records_evidence_and_never_skips(self):
        with self.assertRaisesRegex(ValueError, 'expected one of'):
            advance(self.root, 'COMPLETE', allowed_from=('ACTIVE',))
        authorize(self.root, Control());self.assertEqual(self.state()['state'], 'AUTHORIZING')
        serving = self.root / 'serving';serving.mkdir()
        (serving / 'failure-x.json').write_text(json.dumps({'exit_status': 1}))
        (serving / 'pub.json').write_text(json.dumps({'result': 'PASS', 'publication_id': 'pub', 'finished_at': 't',
                                                      'activation': {'sequence': 2}}))
        published(self.root);self.assertEqual((self.state()['state'], self.state()['evidence']['publication_id']), ('ACTIVE', 'pub'))
        authorize(self.root, Control());self.assertEqual(self.state()['state'], 'ACTIVE')  # retry re-checks, never regresses
        (self.root / 'verification').mkdir()
        (self.root / 'verification' / 'verification-result.json').write_text(json.dumps({'result': 'PASS'}))
        verified(self.root);self.assertEqual(self.state()['state'], 'COMPLETE')
        self.assertEqual([h['to'] for h in self.state()['history']], ['AUTHORIZING', 'ACTIVE', 'COMPLETE'])

    def test_incomplete_scope_never_reaches_authorizing(self):
        control = Control();control.heads['m06:query:' + K]['complete_versions'] = ['v1']
        with self.assertRaises(ValueError):
            authorize(self.root, control)
        self.assertEqual(self.state()['state'], 'PREPARED')

    def test_older_epoch_cannot_cut_scope_back(self):
        self.write([{'key': K, 'state': 'COMPLETE'}, {'key': 'bbbbbbbbbbbb', 'state': 'PREPARED'}])
        with self.assertRaisesRegex(ValueError, 'Implicit scope cutover refused'):
            authorize(self.root, Control())

    def test_legacy_layout_is_not_a_domain_epoch(self):
        self.assertIsNone(domain_of(Path(self.t.name)))
        self.assertIsNone(advance(Path(self.t.name), 'ACTIVE', allowed_from=('AUTHORIZING',)))


if __name__ == '__main__':
    unittest.main()
