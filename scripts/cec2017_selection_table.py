#!/usr/bin/env python3
"""The algorithm-selection table, derived from the CEC2017 results (OPT-12, #1801).

    python3 scripts/cec2017_selection_table.py            # write the table
    python3 scripts/cec2017_selection_table.py --check    # fail if the committed table is stale

OPT-12 asks for "a documented decision table mapping problem characteristics to
recommended algorithms, derived from OPT-01 results, not from intuition". This
script is the derivation. It reads `docs/optimization/cec2017/summary.json`
(written by `cec2017_benchmark summarize`) and writes
`docs/optimization/ALGORITHM-SELECTION.md` and `docs/optimization/selection.json`.
Nothing in either is typed by hand: `--check` regenerates both and fails if the
committed files differ, so the table cannot drift from the data.

**Problem characteristics** are CEC2017's own four classes, which describe the
landscape rather than the application:

    unimodal             F1, F3      one optimum; ill-conditioned
    simple multimodal    F4-F10      many local optima, one structure
    hybrid               F11-F20     variables in groups with different landscapes
    composition          F21-F30     several landscapes blended; deceptive

**Recommendation rule.** In each class, every solver is ranked on every
(function, dimension) by mean error, ties sharing the average rank, and the
ranks are averaged (Friedman). The best average rank is the control. A solver
is *tied with the best* when its average rank is within the Bonferroni-Dunn
critical difference of it (Demsar, JMLR 7, 2006, the test for comparing every
solver with one control); *recommended* is the best and everything tied with
it. A solver whose average rank is beyond the difference is worse than the
best at alpha = 0.05.

Choosing the control after seeing the ranks makes the test somewhat liberal
about calling a solver worse; the table says so beside it.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from statistics import NormalDist

ROOT = Path(__file__).resolve().parent.parent
SUMMARY = ROOT / "docs/optimization/cec2017/summary.json"
TABLE = ROOT / "docs/optimization/ALGORITHM-SELECTION.md"
JSON_OUT = ROOT / "docs/optimization/selection.json"
ALPHA = 0.05

CLASSES = [
    ("unimodal", "one optimum, badly conditioned (bent cigar, Zakharov)", [1, 3]),
    ("simple multimodal", "many local optima of one kind (Rastrigin, Schwefel, Levy, ...)", list(range(4, 11))),
    ("hybrid", "variables in groups, each group a different landscape", list(range(11, 21))),
    ("composition", "several landscapes blended around different optima; deceptive", list(range(21, 31))),
]


def average_ranks(values: list[float]) -> list[float]:
    """Ranks 1..n, lowest value first, ties sharing the average of their positions."""
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for k in range(i, j + 1):
            ranks[order[k]] = (i + j) / 2 + 1
        i = j + 1
    return ranks


def critical_difference(k: int, n: int, alpha: float = ALPHA) -> float:
    """Bonferroni-Dunn: k treatments, one compared with each of the other k-1, n blocks."""
    q = NormalDist().inv_cdf(1 - alpha / (2 * (k - 1)))
    return q * math.sqrt(k * (k + 1) / (6 * n))


def rank_class(means: dict[tuple[str, int, int], float], solvers: list[str],
               blocks: list[tuple[int, int]]) -> dict:
    """Average rank of each solver over `blocks` of (function, dim)."""
    total = {s: 0.0 for s in solvers}
    wins = {s: 0 for s in solvers}
    for f, d in blocks:
        vals = [means[(s, f, d)] for s in solvers]
        for s, r in zip(solvers, average_ranks(vals)):
            total[s] += r
        best = min(vals)
        for s, v in zip(solvers, vals):
            wins[s] += v == best
    avg = {s: total[s] / len(blocks) for s in solvers}
    k, n = len(solvers), len(blocks)
    cd = critical_difference(k, n)
    control = min(solvers, key=lambda s: (avg[s], s))
    ordered = sorted(solvers, key=lambda s: (avg[s], s))
    tied = [s for s in ordered if avg[s] - avg[control] < cd]
    worse = [s for s in ordered if avg[s] - avg[control] >= cd]
    # Solvers exactly level with the best average rank are all "try first":
    # naming one of them would be choosing by name, not by the data.
    joint = [s for s in ordered if avg[s] == avg[control]]
    return {
        "blocks": n, "critical_difference": cd, "best": control, "joint_best": joint,
        "recommended": tied, "worse_than_best": worse,
        # The data separates nothing when even the last solver is tied with the first.
        "separates": bool(worse),
        "average_rank": {s: avg[s] for s in ordered},
        "best_mean_on": {s: wins[s] for s in ordered if wins[s]},
    }


def derive(summary: dict) -> dict:
    cells = summary["cells"]
    means = {(c["solver"], c["function"], c["dim"]): c["mean"] for c in cells}
    dims = sorted({c["dim"] for c in cells})
    solvers = sorted({c["solver"] for c in cells})
    # Only dimensions where every solver ran every function; a partial
    # dimension would rank solvers on different functions.
    complete = [d for d in dims
                if all((s, f, d) in means for s in solvers for _, _, fs in CLASSES for f in fs)]
    out = {"source": str(SUMMARY.relative_to(ROOT)), "dimensions": complete,
           "solvers": len(solvers), "alpha": ALPHA,
           "test": "Friedman average ranks; Bonferroni-Dunn against the best",
           "classes": [], "by_dimension": []}
    for name, what, fns in CLASSES:
        r = rank_class(means, solvers, [(f, d) for d in complete for f in fns])
        out["classes"].append({"class": name, "description": what, "functions": fns, **r})
    all_fns = [f for _, _, fs in CLASSES for f in fs]
    for d in complete:
        r = rank_class(means, solvers, [(f, d) for f in all_fns])
        out["by_dimension"].append({"dim": d, **r})
    return out


def fmt(names: list[str], limit: int = 12) -> str:
    if not names:
        return "none"
    shown = ", ".join(names[:limit])
    return shown + (f", and {len(names) - limit} more" if len(names) > limit else "")


def first(row: dict) -> str:
    """The "try first" cell: the best solver, or every solver exactly level with it."""
    joint = row["joint_best"]
    if len(joint) == 1:
        return f"**{joint[0]}**"
    return " / ".join(f"**{s}**" for s in joint) + " (joint)"


def render(sel: dict) -> str:
    dims = "/".join(f"D{d}" for d in sel["dimensions"])
    lines = [
        "# Choosing an optimisation algorithm",
        "",
        "Which of `algo.or.solve`'s single-objective solvers to try first, by the shape",
        "of the problem. **Generated** by `scripts/cec2017_selection_table.py` from the",
        f"CEC2017 results in [cec2017/summary.json](./cec2017/summary.json) ({dims}, 30 runs",
        "each, 10,000 x D evaluations); do not edit it by hand -- the script's `--check`",
        "fails when this file and the data disagree. How the results were produced is",
        "[CEC2017.md](./CEC2017.md); the rule below is the script's docstring.",
        "",
        "## By problem shape",
        "",
        "| Problem shape | CEC2017 functions | Try first | Statistically tied with it | Worse than the best |",
        "|---|---|---|---|---|",
    ]
    for c in sel["classes"]:
        fns = f"F{c['functions'][0]}-F{c['functions'][-1]}" if len(c["functions"]) > 2 else \
            ", ".join(f"F{f}" for f in c["functions"])
        tied = [s for s in c["recommended"] if s not in c["joint_best"]]
        if not c["separates"]:
            tied_txt = (f"**all {len(tied)} others** -- the data cannot separate them" if tied
                        else "none left -- the data cannot separate them")
        else:
            tied_txt = fmt(tied)
        lines.append(f"| **{c['class']}**: {c['description']} | {fns} | {first(c)} | "
                     f"{tied_txt} | {fmt(c['worse_than_best'])} |")
    lines += [
        "",
        "## By dimension, all 29 functions",
        "",
        "| Dimension | Try first | Statistically tied with it | Worse than the best |",
        "|---|---|---|---|",
    ]
    for d in sel["by_dimension"]:
        tied = [s for s in d["recommended"] if s not in d["joint_best"]]
        lines.append(f"| D{d['dim']} | {first(d)} | {fmt(tied)} | {fmt(d['worse_than_best'])} |")
    lines += [
        "",
        "## The rule",
        "",
        "- Each solver is ranked on each (function, dimension) by its **mean error over 30",
        "  runs**, ties sharing the average rank, and its ranks averaged over the class",
        "  (Friedman).",
        "- **Try first** is the best average rank; solvers exactly level on it are all named,",
        "  as *joint*. **Statistically tied** means within the",
        "  Bonferroni-Dunn critical difference of it at alpha = 0.05 (Demsar 2006): the data",
        "  does not show that solver to be worse. **Worse than the best** is beyond it.",
        "- The control is chosen after seeing the ranks, which makes \"worse than the best\"",
        "  somewhat easier to reach than the nominal 5%.",
        "",
        "| Class | (function, dimension) blocks | Critical difference (ranks) |",
        "|---|---|---|",
    ]
    for c in sel["classes"]:
        lines.append(f"| {c['class']} | {c['blocks']} | {c['critical_difference']:.2f} |")
    lines += [
        "",
        "## Average ranks",
        "",
        "Lower is better; 1 would be best on every block. Solvers in rank order per class.",
        "",
    ]
    for c in sel["classes"]:
        ranks = ", ".join(f"{s} {r:.1f}" for s, r in c["average_rank"].items())
        lines.append(f"- **{c['class']}**: {ranks}")
    lines += [
        "",
        "## What this table is not",
        "",
        "- **Not a guarantee for graph problems.** CEC2017 is continuous, box-constrained",
        "  and noise-free. A `CALL algo.or.solve` whose objective runs a Cypher query is",
        "  none of those for certain; the table is where to start, not where to stop.",
        "- **Not tuned.** Every solver ran with its defaults (population 50; L-SHADE 18 x D,",
        "  CMA-ES 4 + 3 ln D). A tuned solver can move many places.",
        "- **Not an auto-selector.** Choosing the solver from the problem automatically is",
        "  OPT-12's H2 target; this is the H1 table it would be built on.",
        "- **Not multi-objective.** The six multi-objective solvers are not on CEC2017.",
        "",
    ]
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--summary", type=Path, default=SUMMARY)
    ap.add_argument("--table", type=Path, default=TABLE)
    ap.add_argument("--json", type=Path, default=JSON_OUT)
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args(argv)
    sel = derive(json.loads(a.summary.read_text()))
    md, js = render(sel), json.dumps(sel, indent=1, sort_keys=True) + "\n"
    if a.check:
        stale = [p for p, want in ((a.table, md), (a.json, js))
                 if not p.is_file() or p.read_text() != want]
        for p in stale:
            print(f"{p} does not match what {a.summary} derives; rerun this script",
                  file=sys.stderr)
        return 1 if stale else 0
    a.table.write_text(md)
    a.json.write_text(js)
    print(f"wrote {a.table} and {a.json} from {len(sel['dimensions'])} dimension(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
