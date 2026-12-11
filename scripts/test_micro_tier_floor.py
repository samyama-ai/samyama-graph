#!/usr/bin/env python3
"""Tests for scripts/micro_tier_floor.py (HW-04, #1679), without Docker.

    python3 scripts/test_micro_tier_floor.py

The container run needs Docker and an image; what is tested here is what
decides the answer: the query set, the percentile, and the verdict.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import micro_tier_floor as m  # noqa: E402

PASSING = {
    "loaded": True, "reads": 50, "reads_ok": 50, "write_refused": True,
    "oom_kills": 0, "peak_bytes": 100 * 1024 * 1024,
}


class Queries(unittest.TestCase):
    def test_fifty_reads_the_same_every_run(self):
        a, b = m.queries(), m.queries()
        self.assertEqual(len(a), 50)
        self.assertEqual(a, b)

    def test_every_value_is_a_parameter_never_spliced(self):
        for cypher, params, _ in m.queries():
            for name in params:
                self.assertIn(f"${name}", cypher)
            self.assertNotRegex(cypher, r"\{id: \d")

    def test_the_ids_are_inside_the_fixture(self):
        ids = {p["id"] for _, p, _ in m.queries() if "id" in p}
        self.assertTrue(ids and all(0 <= i < 20000 for i in ids))


class Percentile(unittest.TestCase):
    def test_nearest_rank(self):
        v = list(range(1, 101))
        self.assertEqual(m.percentile(v, 0.50), 50)
        self.assertEqual(m.percentile(v, 0.95), 95)
        self.assertEqual(m.percentile([7.0], 0.95), 7.0)
        self.assertIsNone(m.percentile([], 0.95))


class Verdict(unittest.TestCase):
    def test_a_run_that_meets_every_condition_passes(self):
        self.assertTrue(m.verdict(dict(PASSING)))

    def test_each_condition_alone_fails_it(self):
        for key, bad in [
            ("loaded", False),
            ("reads_ok", 49),
            ("write_refused", False),
            ("oom_kills", 1),
            ("oom_kills", None),
            ("peak_bytes", m.BUDGET_BYTES),
            ("peak_bytes", None),
        ]:
            record = dict(PASSING, **{key: bad})
            self.assertFalse(m.verdict(record), f"{key}={bad} passed")

    def test_the_budget_is_512_mib_and_swap_is_off(self):
        self.assertEqual(m.BUDGET_BYTES, 512 * 1024 * 1024)
        limits = dict(zip(m.LIMITS[::2], m.LIMITS[1::2]))
        self.assertEqual(limits["--memory"], limits["--memory-swap"], "swap is the difference between the two")
        self.assertEqual((limits["--cpus"], limits["--cpuset-cpus"]), ("1", "0"))


if __name__ == "__main__":
    unittest.main()
