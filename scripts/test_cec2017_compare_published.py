#!/usr/bin/env python3
"""Tests for scripts/cec2017_compare_published.py (OPT-01, #1620).

    python3 scripts/test_cec2017_compare_published.py

No network: the parsing and the tally are under test, on lines in the
format of jSO's published D10.rez.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cec2017_compare_published as cmp  # noqa: E402

# The first lines of jSO's D10.rez: function, best, worst, median, mean, std.
REZ = """f01 0 0 0 0 0
f02 0 0 0 0 0
f03 0 0 0 0 0
f05 0 2.98487717 1.98991811 1.75581010043137 0.760040237416595
"""


class Parse(unittest.TestCase):
    def test_reads_the_mean_column_and_skips_f2(self):
        m = cmp.parse_rez(REZ)
        self.assertEqual(sorted(m), [1, 3, 5])
        self.assertEqual(m[5], 1.75581010043137)

    def test_ignores_lines_that_are_not_rows(self):
        self.assertEqual(cmp.parse_rez("header\n\nf05 1 2 3\n"), {})


class Tally(unittest.TestCase):
    def test_counts_zero_lower_higher_and_equal_apart(self):
        theirs = {1: 0.0, 5: 1.756, 7: 11.79, 22: 100.0}
        ours = {1: 0.0, 5: 2.707, 7: 10.0, 22: 100.0}
        _, t = cmp.table(ours, theirs, 10)
        self.assertEqual(t, {"both_zero": 1, "ours_lower": 1, "ours_higher": 1, "equal": 1})

    def test_an_archive_that_is_not_the_pinned_one_is_refused(self):
        with self.assertRaises(SystemExit):
            cmp.jso_means(b"not the archive")


if __name__ == "__main__":
    unittest.main()
