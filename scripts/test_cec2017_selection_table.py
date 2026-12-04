#!/usr/bin/env python3
"""Tests for scripts/cec2017_selection_table.py (OPT-12, #1801).

    python3 scripts/test_cec2017_selection_table.py

Standard library only. Synthetic summaries test the rule; the last test
checks that the committed table is the one the committed results derive.
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cec2017_selection_table as sel  # noqa: E402


def summary(means: dict[str, float], dims=(10,), worse: dict[str, float] | None = None) -> dict:
    """Every solver gets `means[s]` on every function, except `worse` per function id."""
    cells = []
    for d in dims:
        for _, _, fns in sel.CLASSES:
            for f in fns:
                for s, m in means.items():
                    cells.append({"solver": s, "function": f, "dim": d, "mean": m})
    return {"cells": cells}


class Ranks(unittest.TestCase):
    def test_ties_share_the_average_position(self):
        self.assertEqual(sel.average_ranks([3.0, 1.0, 3.0, 0.0]), [3.5, 2.0, 3.5, 1.0])

    def test_all_equal(self):
        self.assertEqual(sel.average_ranks([5.0, 5.0, 5.0]), [2.0, 2.0, 2.0])


class CriticalDifference(unittest.TestCase):
    def test_matches_demsar_s_table(self):
        # Demsar 2006, Table 5(b): Bonferroni-Dunn q_0.05 for k = 5 is 2.498.
        q = sel.critical_difference(5, 1) / ((5 * 6 / 6) ** 0.5)
        self.assertAlmostEqual(q, 2.498, places=3)

    def test_more_blocks_narrow_it(self):
        self.assertLess(sel.critical_difference(29, 30), sel.critical_difference(29, 4))


class Rule(unittest.TestCase):
    def test_a_solver_best_everywhere_is_first_and_the_worst_is_separated(self):
        means = {f"S{i:02d}": float(i) for i in range(29)}
        out = sel.derive(summary(means, dims=(10, 30, 50)))
        for c in out["classes"]:
            self.assertEqual(c["best"], "S00", c["class"])
        hybrid = next(c for c in out["classes"] if c["class"] == "hybrid")
        self.assertIn("S28", hybrid["worse_than_best"])
        self.assertTrue(hybrid["separates"])

    def test_identical_solvers_are_all_tied_and_the_table_says_it_cannot_separate(self):
        out = sel.derive(summary({f"S{i}": 1.0 for i in range(5)}))
        for c in out["classes"]:
            self.assertEqual(c["worse_than_best"], [], c["class"])
            self.assertFalse(c["separates"])
        self.assertIn("the data cannot separate them", sel.render(out))

    def test_solvers_exactly_level_on_the_best_rank_are_all_named_first(self):
        # Without this the first in alphabetical order would be "try first",
        # which is choosing by name (CMAES and LSHADE are level on unimodal).
        out = sel.derive(summary({"Zed": 1.0, "Alpha": 1.0, "Mid": 5.0, "Low": 9.0}))
        for c in out["classes"]:
            self.assertEqual(c["joint_best"], ["Alpha", "Zed"], c["class"])
        md = sel.render(out)
        self.assertIn("**Alpha** / **Zed** (joint)", md)
        single = sel.render(sel.derive(summary({"A": 1.0, "B": 2.0})))
        self.assertNotIn("(joint)", single.split("## The rule")[0])

    def test_a_dimension_missing_a_cell_is_left_out(self):
        s = summary({"A": 1.0, "B": 2.0}, dims=(10, 30))
        s["cells"] = [c for c in s["cells"] if not (c["dim"] == 30 and c["function"] == 5 and c["solver"] == "B")]
        self.assertEqual(sel.derive(s)["dimensions"], [10])

    def test_the_rendered_table_names_its_source_and_says_it_is_generated(self):
        md = sel.render(sel.derive(summary({"A": 1.0, "B": 2.0})))
        self.assertIn("**Generated**", md)
        self.assertIn("cec2017/summary.json", md)


class Check(unittest.TestCase):
    def test_check_fails_on_a_hand_edited_table_and_passes_on_a_fresh_one(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            (d / "s.json").write_text(json.dumps(summary({"A": 1.0, "B": 2.0})))
            args = ["--summary", str(d / "s.json"), "--table", str(d / "t.md"), "--json", str(d / "t.json")]
            self.assertEqual(sel.main(args), 0)
            self.assertEqual(sel.main(args + ["--check"]), 0)
            (d / "t.md").write_text((d / "t.md").read_text().replace("**A**", "**B**"))
            import contextlib, io  # noqa: E401
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(sel.main(args + ["--check"]), 1)

    def test_the_committed_table_is_derived_from_the_committed_results(self):
        if not sel.SUMMARY.is_file():
            self.skipTest("no committed CEC2017 summary yet")
        self.assertEqual(sel.main(["--check"]), 0)


if __name__ == "__main__":
    unittest.main()
