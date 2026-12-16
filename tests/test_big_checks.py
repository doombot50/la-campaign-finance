#!/usr/bin/env python3
"""
test_big_checks.py — unit tests for build_big_checks.py (the phone widget feed).
Stdlib only; no network, no .la_cache/ release.
"""
import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import build_big_checks as bbc  # noqa: E402


def row(**kw):
    r = {'contributor': 'ACME SUPPLY LLC', 'candidate': 'Jane Q. Public', 'amount': 5000.0,
         'date': '2026-12-01', 'type': 'CONTRIB', 'party': 'DEM', 'filerNumber': '1', 'notes': ''}
    r.update(kw)
    return r


class TestBigChecks(unittest.TestCase):
    def test_filter(self):
        self.assertTrue(bbc.is_big_check(row()))
        for kw in ({'amount': 4999}, {'isTransfer': True}, {'isFilingFee': True}, {'type': 'OTHER'},
                   {'contributor': 'JANE PUBLIC'}, {'notes': 'Loan forgiveness'},
                   {'contributor': 'LOCAL UNION 683', 'candidate': 'IBEW PAC'},
                   {'contributor': 'INDIVIDUAL MEMBERSHIP CONTRIBUTIONS'}):
            self.assertFalse(bbc.is_big_check(row(**kw)), kw)

    def test_tidy(self):
        self.assertEqual(bbc.tidy('SEQUITUR, LLC'), 'Sequitur, LLC')
        self.assertEqual(bbc.tidy('M. Thomas ("Tom") Arceneaux'), 'Tom Arceneaux')
        self.assertEqual(bbc.tidy('DAVID VITTER FOR LOUISIANA'), 'David Vitter for Louisiana')

    def test_build(self):
        rows = [row(), row(), row(date='2026-12-05', amount=9000.0), row(date='2062-01-01')]
        out = bbc.build(rows, date(2026, 12, 15))
        self.assertEqual(out['through'], '2026-12-05')           # future typo ignored
        self.assertEqual([c['amount'] for c in out['checks']], [9000, 5000])   # newest first, de-duplicated
        self.assertEqual(out['biggest'][0]['amount'], 9000)
        self.assertEqual(sum(w['total'] for w in out['weeks']), 14000)

    def test_empty(self):
        with self.assertRaises(ValueError):
            bbc.build([], date(2026, 12, 15))


if __name__ == '__main__':
    unittest.main()
