"""Tests for scripts/throughput_per_watt.py's pure parts (no server, no meter).

    python3 -m unittest scripts/test_throughput_per_watt.py
"""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import throughput_per_watt as t  # noqa: E402


class Rapl(unittest.TestCase):
    def test_a_plain_delta(self):
        self.assertEqual(t.rapl_delta(1_000, 5_000, 2**32), 4_000)

    def test_a_wrapped_counter_is_undone(self):
        # The counter went past max_energy_range_uj and restarted at 0.
        self.assertEqual(t.rapl_delta(9_900, 300, 10_000), 400)

    def powercap(self, **domains):
        """A /sys/class/powercap with these {directory: name} domains, 1 J each."""
        root = Path(tempfile.mkdtemp())
        for d, name in domains.items():
            z = root / d.replace("_", ":").replace("rapl", "intel-rapl")
            z.mkdir()
            (z / "name").write_text(name + "\n")
            (z / "energy_uj").write_text("1000000\n")
            (z / "max_energy_range_uj").write_text("9000000\n")
        return root

    def test_psys_is_not_added_to_the_package_it_includes(self):
        root = self.powercap(rapl_0="package-0", rapl_1="psys", rapl_0_0="core")
        source = t.Rapl(root)
        self.assertEqual([d.name for d in source.domains], ["intel-rapl:0"])

        def spend():  # 2 J in the package; psys sees it too, and 1 J more
            (root / "intel-rapl:0" / "energy_uj").write_text("3000000\n")
            (root / "intel-rapl:1" / "energy_uj").write_text("4000000\n")
        self.assertEqual(source.window(spend), 2.0)

    def test_every_cpu_package_is_counted(self):
        root = self.powercap(rapl_0="package-0", rapl_1="package-1", rapl_10="package-10")
        self.assertEqual(len(t.rapl_domains(root)), 3)

    def test_psys_alone_is_refused(self):
        with self.assertRaises(RuntimeError):
            t.Rapl(self.powercap(rapl_0="psys"))

    def test_no_rapl_here_is_an_error_not_a_zero(self):
        if t.rapl_domains():
            self.skipTest("this host has RAPL")
        with self.assertRaises(RuntimeError):
            t.Rapl()


class Meter(unittest.TestCase):
    def test_constant_power_integrates_to_watts_times_seconds(self):
        samples = [(100.0 + i, 5.0) for i in range(11)]
        self.assertAlmostEqual(t.integrate(samples, 101.0, 109.0), 40.0)

    def test_a_ramp_uses_the_trapezoid_and_interpolates_at_the_edges(self):
        # 0 W at t=0 rising to 10 W at t=10: energy between 2 and 6 is the
        # area under the line, (2 + 6) / 2 * 4 = 16 J.
        samples = [(0.0, 0.0), (10.0, 10.0)]
        self.assertAlmostEqual(t.integrate(samples, 2.0, 6.0), 16.0)

    def test_a_log_that_does_not_cover_the_window_is_refused(self):
        with self.assertRaises(ValueError):
            t.integrate([(10.0, 5.0), (20.0, 5.0)], 5.0, 15.0)
        with self.assertRaises(ValueError):
            t.integrate([(10.0, 5.0), (20.0, 5.0)], 12.0, 25.0)
        with self.assertRaises(ValueError):
            t.integrate([], 0.0, 1.0)

    def test_the_csv_reader_skips_a_header_and_comments(self):
        f = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False)
        f.write("unix_seconds,watts\n# meter A\n100.0,4.5\n101.0,4.7\n\n")
        f.close()
        self.assertEqual(t.read_meter_csv(Path(f.name)), [(100.0, 4.5), (101.0, 4.7)])


class PowerMetrics(unittest.TestCase):
    def test_combined_power_lines_are_read_in_milliwatts(self):
        text = ("CPU Power: 900 mW\nGPU Power: 20 mW\n"
                "Combined Power (CPU + GPU + ANE): 1234 mW\n...\n"
                "Combined Power (CPU + GPU + ANE): 1500 mW\n")
        self.assertEqual(t.parse_powermetrics(text), [1234.0, 1500.0])


class Sources(unittest.TestCase):
    def test_an_unknown_source_is_refused(self):
        with self.assertRaises(ValueError):
            t.energy_source("guess")

    def test_a_missing_meter_log_stops_before_the_run(self):
        # The binary does not exist either: exit 2 shows the server was not tried.
        code = t.main(["--tier", "edge", "--binary", "/nonexistent", "--snapshot", "/nonexistent",
                       "--energy", "meter:/nonexistent.csv"])
        self.assertEqual(code, 2)

    def test_powermetrics_without_a_sample_is_refused(self):
        silent = subprocess.CompletedProcess([], 1, stdout="", stderr="must be invoked as the superuser")
        with mock.patch.object(t.subprocess, "run", return_value=silent), self.assertRaises(RuntimeError):
            t.energy_source("powermetrics")

    def test_main_writes_no_figure_without_a_readable_source(self):
        if t.rapl_domains():
            self.skipTest("this host has RAPL")
        out = Path(tempfile.mkdtemp()) / "tpw.json"
        code = t.main(["--tier", "server", "--binary", "/nonexistent", "--snapshot", "/nonexistent",
                       "--energy", "rapl", "--json", str(out)])
        self.assertEqual(code, 2)
        self.assertFalse(out.exists(), "no record is written without an energy measurement")


class Summary(unittest.TestCase):
    def test_per_joule_in_total_and_above_idle(self):
        # Idle 2 W for 10 s; load 6 W for 100 s answering 3,000 queries.
        s = t.summarise("edge", idle_j=20.0, idle_s=10.0, load_j=600.0, load_s=100.0, answered=3000)
        self.assertEqual(s["idle_watts"], 2.0)
        self.assertEqual(s["load_watts"], 6.0)
        self.assertEqual(s["queries_per_second"], 30.0)
        self.assertEqual(s["queries_per_joule"], 5.0)            # 30 q/s / 6 W
        self.assertEqual(s["queries_per_joule_above_idle"], 7.5)  # 30 q/s / (6 - 2) W
        self.assertEqual(s["joules_per_1000_queries"], 200.0)     # 600 J / 3,000 q x 1,000
        self.assertEqual(s["joules_per_1000_queries_above_idle"], 133.333)  # (600 - 200) J / 3,000 q x 1,000

    def test_load_at_or_below_idle_has_no_above_idle_figure(self):
        s = t.summarise("server", idle_j=50.0, idle_s=10.0, load_j=500.0, load_s=100.0, answered=10)
        self.assertIsNone(s["queries_per_joule_above_idle"])
        self.assertIsNone(s["joules_per_1000_queries_above_idle"])

    def test_no_answered_queries_has_no_joules_per_query(self):
        s = t.summarise("edge", 20.0, 10.0, 600.0, 100.0, answered=0)
        self.assertIsNone(s["joules_per_1000_queries"])
        self.assertIsNone(s["joules_per_1000_queries_above_idle"])

    def test_joules_per_1000_is_1000_over_queries_per_joule(self):
        s = t.summarise("server", 120.0, 10.0, 25_000.0, 100.0, answered=40_000)
        self.assertAlmostEqual(s["joules_per_1000_queries"], 1000 / s["queries_per_joule"], places=2)

    def test_a_table_row_names_the_tier_and_host(self):
        s = t.summarise("edge", 20.0, 10.0, 600.0, 100.0, 3000)
        s["energy_covers"] = t.Meter.covers
        s["host"] = {"model": "Raspberry Pi 5 Model B Rev 1.0", "machine": "aarch64"}
        row = t.table_row(s)
        self.assertTrue(row.startswith("| edge | Raspberry Pi 5 Model B Rev 1.0 | whole machine | 30.0 |"), row)
        self.assertIn("| 5.0 | 7.5 | 200.0 | 133.333 |", row)


if __name__ == "__main__":
    unittest.main()
