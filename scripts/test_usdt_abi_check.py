#!/usr/bin/env python3
"""The CH-USDT-ABI check (scripts/usdt_abi_check.py) fails for each way the
probes can be wrong, and passes on the real list (#2219)."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import usdt_abi_check as c  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

X86 = """
Displaying notes found in: .note.stapsdt
  Owner                Data size \tDescription
  stapsdt              0x0000004c\tNT_STAPSDT (SystemTap probe descriptors)
    Provider: samyama
    Name: query__start
    Location: 0x0000000000a1b2c3, Base: 0x0000000000000000, Semaphore: 0x0000000003f00010
    Arguments: -8@%rdi -8@%rsi -8@%rax
  stapsdt              0x00000040\tNT_STAPSDT (SystemTap probe descriptors)
    Provider: samyama
    Name: lock__acquired
    Location: 0x0000000000a1b2d0, Base: 0x0000000000000000, Semaphore: 0x0000000003f00012
    Arguments: -8@%rcx -8@%rdx
  stapsdt              0x00000030\tNT_STAPSDT (SystemTap probe descriptors)
    Provider: other
    Name: query__start
    Location: 0x0000000000a1b2e0, Base: 0x0000000000000000, Semaphore: 0x0000000000000000
    Arguments: -8@%rdi
"""

AARCH64 = """
    Provider: samyama
    Name: query__start
    Location: 0x0000000000a1b2c3, Base: 0x0000000000000000, Semaphore: 0x0000000003f00010
    Arguments: -8@x0 -8@x1 -8@x2
    Provider: samyama
    Name: lock__acquired
    Location: 0x0000000000a1b2d0, Base: 0x0000000000000000, Semaphore: 0x0000000003f00012
    Arguments: -8@x3 -8@x4
"""


class UsdtAbiCheck(unittest.TestCase):
    def test_the_real_list_parses(self):
        want = c.documented((ROOT / "src/usdt.rs").read_text())
        self.assertGreaterEqual(len(want), 11)
        self.assertEqual(want["query__done"], 6)
        self.assertEqual(want["lock__wait_start"], 1)

    def test_both_architectures_read_the_same(self):
        expected = {"query__start": 3, "lock__acquired": 2}
        self.assertEqual(c.notes(X86), expected, "another provider's probe was counted")
        self.assertEqual(c.notes(AARCH64), expected)
        self.assertEqual(c.compare(expected, c.notes(AARCH64)), [])

    def test_a_missing_probe_fails(self):
        problems = c.compare({"query__start": 3, "lock__acquired": 2, "wal__fsync_done": 1}, c.notes(X86))
        self.assertEqual(len(problems), 1)
        self.assertIn("wal__fsync_done", problems[0])

    def test_a_dropped_argument_fails(self):
        problems = c.compare({"query__start": 4, "lock__acquired": 2}, c.notes(X86))
        self.assertEqual(len(problems), 1)
        self.assertIn("3 arguments", problems[0])

    def test_an_undocumented_probe_fails(self):
        problems = c.compare({"query__start": 3}, c.notes(X86))
        self.assertEqual(len(problems), 1)
        self.assertIn("not documented", problems[0])

    def test_no_notes_at_all_fails(self):
        self.assertEqual(len(c.compare({"query__start": 3}, c.notes(""))), 1)


if __name__ == "__main__":
    unittest.main()
