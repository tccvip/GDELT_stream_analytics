"""storage.gold.gold_widths: opt-in BPRIME_GOLD_WIDTHS (E02 window-size experiment), fail-closed parsing."""
import os
import subprocess
import sys
import unittest
from unittest import mock

from storage.gold import DEFAULT_WIDTHS, WIDTHS, gold_widths


class GoldWidthsTests(unittest.TestCase):
    def test_default_is_unchanged(self):
        self.assertEqual(DEFAULT_WIDTHS, (15, 60, 1440))
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('BPRIME_GOLD_WIDTHS', None)
            self.assertEqual(gold_widths(), (15, 60, 1440))
        if 'BPRIME_GOLD_WIDTHS' not in os.environ:
            self.assertEqual(WIDTHS, (15, 60, 1440))

    def test_subsets_keep_canonical_order(self):
        for value, expected in (('15', (15,)), ('60', (60,)), ('1440', (1440,)), ('1440,15', (15, 1440)),
                                (' 60 , 15 ', (15, 60)), ('15,60,1440', (15, 60, 1440))):
            with self.subTest(value=value):
                self.assertEqual(gold_widths(value), expected)
        with mock.patch.dict(os.environ, {'BPRIME_GOLD_WIDTHS': '60'}):
            self.assertEqual(gold_widths(), (60,))

    def test_invalid_values_fail_closed(self):
        for value in ('', ' ', ',', '15,', '30', '15,30', '15,15', 'abc', '15;60', '-15', '1e2', '15.0'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                gold_widths(value)
        with mock.patch.dict(os.environ, {'BPRIME_GOLD_WIDTHS': '45'}), self.assertRaises(ValueError):
            gold_widths()

    def test_import_reads_the_environment(self):
        code = 'from storage.gold import WIDTHS; from storage.gold_cells import WIDTHS as C; print(WIDTHS, C)'
        out = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True, check=True,
                             env={**os.environ, 'BPRIME_GOLD_WIDTHS': '1440'}).stdout.strip()
        self.assertEqual(out, '(1440,) (1440,)')
        bad = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                             env={**os.environ, 'BPRIME_GOLD_WIDTHS': '15,99'})
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn('BPRIME_GOLD_WIDTHS', bad.stderr)


if __name__ == '__main__':
    unittest.main()
