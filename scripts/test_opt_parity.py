#!/usr/bin/env python3
"""Tests for scripts/opt_parity.py's statistics and problem definitions (OPT-04, #1760).

    python3 scripts/test_opt_parity.py

Needs numpy and scipy (scripts/opt_parity_requirements.txt); builds and runs
nothing. The comparisons themselves need the reference libraries and our
binary, and are what opt_parity.py runs.
"""

import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import opt_parity as op  # noqa: E402


class Holm(unittest.TestCase):
    def test_matches_the_step_down_by_hand(self):
        # Sorted p = .01, .02, .04 -> 3*.01=.03, 2*.02=.04, 1*.04=.04.
        self.assertEqual(op.holm([0.04, 0.01, 0.02]), [0.04, 0.03, 0.04])

    def test_is_monotone_and_capped_at_one(self):
        adj = op.holm([0.5, 0.001, 0.9, 0.3])
        self.assertTrue(all(0 <= a <= 1 for a in adj))
        order = np.argsort([0.5, 0.001, 0.9, 0.3])
        self.assertTrue(all(adj[order[i]] <= adj[order[i + 1]] for i in range(3)))


class A12(unittest.TestCase):
    def test_certain_win_loss_and_tie(self):
        self.assertEqual(op.a12([1, 1], [2, 2], lower_is_better=True), 1.0)
        self.assertEqual(op.a12([3, 3], [2, 2], lower_is_better=True), 0.0)
        self.assertEqual(op.a12([2, 2], [2, 2], lower_is_better=True), 0.5)

    def test_higher_is_better_flips_it(self):
        self.assertEqual(op.a12([3], [2], lower_is_better=False), 1.0)


class Floor(unittest.TestCase):
    def test_only_values_below_the_threshold_become_zero(self):
        self.assertEqual(op.floor([5e-9, 1e-8, 3.0]), [0.0, 1e-8, 3.0])

    def test_tiny_but_different_values_are_not_called_equal(self):
        # The bug this replaced: np.allclose's absolute tolerance of 1e-8
        # called 4.7e-26 and 3.1e-27 "equal" and scored the pair p = 1.
        # Below the threshold both are zero by rule, and said to be.
        x, y = op.floor([4.7e-26] * 3), op.floor([3.1e-27] * 3)
        self.assertEqual(x, y)
        self.assertNotEqual(op.floor([2e-8]), op.floor([3e-8]))


class Problems(unittest.TestCase):
    """The definitions the reference arm uses, at their known optima. That the
    crate's definitions agree with these is checked at run time, at random
    points, by `same_problem` -- this checks the Python side alone."""

    def test_each_takes_zero_at_its_optimum(self):
        for name, at in (("sphere", 0.0), ("rastrigin", 0.0), ("ackley", 0.0), ("rosenbrock", 1.0)):
            f, lo, hi = op.SO[name]
            self.assertAlmostEqual(f(np.full(10, at)), 0.0, places=12, msg=name)
            self.assertLess(lo, at)
            self.assertGreater(hi, at)

    def test_every_planned_problem_has_a_definition(self):
        for alg, problems, *_ in op.PLAN:
            for p in problems:
                self.assertTrue(p in op.SO or p in op.MO, f"{alg}: {p}")

    def test_every_aligned_variant_says_what_it_changes(self):
        for alg, *_, has_aligned in op.PLAN:
            self.assertEqual(has_aligned, alg in op.ALIGNED, alg)


if __name__ == "__main__":
    unittest.main()
