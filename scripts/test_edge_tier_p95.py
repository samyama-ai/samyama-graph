"""Tests for scripts/edge_tier_p95.py's pure parts (no server needed).

    python3 -m unittest scripts/test_edge_tier_p95.py
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import edge_tier_p95 as e  # noqa: E402


class Percentile(unittest.TestCase):
    def test_nearest_rank(self):
        v = [float(i) for i in range(1, 101)]
        self.assertEqual(e.percentile(v, 0.95), 95.0)
        self.assertEqual(e.percentile(v, 0.50), 50.0)
        self.assertEqual(e.percentile(v, 0.99), 99.0)
        self.assertEqual(e.percentile([7.0], 0.95), 7.0)
        self.assertIsNone(e.percentile([], 0.95))

    def test_order_does_not_matter(self):
        self.assertEqual(e.percentile([5.0, 1.0, 3.0, 2.0, 4.0], 0.95), 5.0)


class QuerySet(unittest.TestCase):
    def test_the_committed_set_loads(self):
        qs = e.load_queries(e.DEFAULT_QUERIES)
        self.assertEqual(len(qs), 50)
        kinds = {q["kind"] for q in qs}
        self.assertEqual(kinds, {"lookup", "one_hop", "two_hop", "aggregate", "vector", "vector_expand"})
        vec = [q for q in qs if q["kind"].startswith("vector")]
        self.assertTrue(all(len(q["params"]["v"]) == 64 for q in vec), "every vector query carries a 64-d vector")

    def _write(self, queries):
        f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        json.dump({"queries": queries}, f)
        f.close()
        return Path(f.name)

    def test_a_set_of_the_wrong_size_or_with_repeated_ids_is_refused(self):
        q = {"id": "x", "kind": "lookup", "cypher": "RETURN 1", "params": {}}
        with self.assertRaises(ValueError):
            e.load_queries(self._write([q] * 49))
        with self.assertRaises(ValueError):
            e.load_queries(self._write([dict(q, id=f"q{i % 49}") for i in range(50)]))

    def test_a_query_without_params_is_refused(self):
        qs = [{"id": f"q{i}", "kind": "lookup", "cypher": "RETURN 1", "params": {}} for i in range(50)]
        del qs[3]["params"]
        with self.assertRaises(ValueError):
            e.load_queries(self._write(qs))


class Verdict(unittest.TestCase):
    def test_met_only_when_loaded_without_failures_and_under_budget(self):
        ok = {"loaded": True, "failures": [], "p95_ms": 99.9}
        self.assertTrue(e.verdict(ok))
        self.assertFalse(e.verdict(dict(ok, p95_ms=100.0)), "the budget is strict: p95 < 100 ms")
        self.assertFalse(e.verdict(dict(ok, failures=["lookup-01: no rows"])), "a query without rows fails the run")
        self.assertFalse(e.verdict(dict(ok, loaded=False)))
        self.assertFalse(e.verdict({"loaded": True, "failures": []}), "no measurement is not a pass")


class Summary(unittest.TestCase):
    def test_overall_by_kind_and_slowest(self):
        samples = {"a": [1.0, 2.0, 3.0], "b": [10.0, 20.0, 30.0]}
        s = e.summarise(samples, {"a": "lookup", "b": "vector"})
        self.assertEqual(s["samples"], 6)
        self.assertEqual(s["p95_ms"], 30.0)
        self.assertEqual(s["by_kind_p95_ms"], {"lookup": 3.0, "vector": 30.0})
        self.assertEqual(s["slowest_by_p95_ms"][0], {"id": "b", "p95_ms": 30.0})


class Host(unittest.TestCase):
    def test_a_non_pi_host_says_so(self):
        h = e.host()
        self.assertIn("machine", h)
        self.assertIn("is_pi5", h)
        if "model" not in h:
            self.assertFalse(h["is_pi5"])


class Paths(unittest.TestCase):
    def test_a_relative_binary_is_resolved_before_the_server_starts_elsewhere(self):
        # The server's working directory is a scratch directory; a relative
        # binary path must still name the binary the caller meant.
        import os
        here = Path(tempfile.mkdtemp())
        fake = here / "fake-samyama"
        fake.write_text("#!/bin/sh\nexit 3\n")
        fake.chmod(0o755)
        old = os.getcwd()
        os.chdir(here)
        try:
            server, _, record = e.start_and_load(Path("fake-samyama"), Path("missing.sgsnap"))
            server.wait(timeout=10)
            self.assertEqual(server.returncode, 3, "the relative path ran the binary it named")
            self.assertEqual(record["binary"], str(fake.resolve()))
            self.assertFalse(record["loaded"])
        finally:
            os.chdir(old)


if __name__ == "__main__":
    unittest.main()
