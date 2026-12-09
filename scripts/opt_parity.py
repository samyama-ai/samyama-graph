#!/usr/bin/env python3
"""Our solvers against canonical implementations (OPT-04, #1760).

    python3 -m venv .venv && .venv/bin/pip install -r scripts/opt_parity_requirements.txt
    cargo build --release -p samyama-optimization --example opt_parity
    .venv/bin/python scripts/opt_parity.py --out docs/optimization/reference-parity.json

OPT-04: "where a canonical implementation exists (pymoo, DEAP, SciPy),
results are statistically indistinguishable". Seven of the solvers this crate
ships have one:

    DE       scipy.optimize.differential_evolution (rand1bin)
    GA       DEAP's selTournament, cxUniform and mutGaussian
    PSO      pymoo PSO (adaptive=False)
    CMAES    pycma, Hansen's own implementation
    NSGA2    pymoo NSGA2
    SPEA2    pymoo SPEA2
    MOEAD    pymoo MOEAD (Tchebycheff)

No other solver we ship -- the Rao, Jaya and TLBO families, L-SHADE, ABC, GWO
and the rest -- exists in SciPy, pymoo or DEAP, and a reference written here
would not be an independent one.

**What "the same" means here.** Each reference is configured with our
parameters (population, F and CR, w/c1/c2, sigma0, operator rates and indices,
neighbourhood size) and given exactly the number of evaluations our run made.
Both arms run 30 seeds on the same problems, and before anything runs, this
script checks that the problems *are* the same by evaluating both definitions
at random points. The final values are compared with a two-sided Mann-Whitney
U test, Holm-corrected over each algorithm's problems; an algorithm is
indistinguishable from its reference when no problem rejects at 0.05 after
correction.

Two variants are reported where a reference cannot be configured to match:

    published   the reference as its library ships it, configured as far as
                its options allow -- the comparison OPT-04 asks for
    aligned     the same, with the one rule that differs changed to ours by a
                short, named override (see ALIGNED below)

When `aligned` agrees and `published` does not, the difference is that rule,
not a fault in our search. Both are reported; neither replaces the other.

A non-rejection is not a proof of equality: with 30 runs a small difference
can go undetected. The Vargha-Delaney A12 effect size is reported beside
every p-value so a reader can see how far apart the two arms actually are.
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from pathlib import Path

import numpy as np
from scipy.stats import mannwhitneyu

ROOT = Path(__file__).resolve().parent.parent
BINARY = ROOT / "target" / "release" / "examples" / "opt_parity"
SEEDS = 30
ALPHA = 0.05

# ─────────────────────────────────────────────────────────────── problems

#: The crate's definitions (benchmarks/single_objective.rs) and bounds.
SO = {
    "sphere": (lambda x: float(np.sum(x * x)), -100.0, 100.0),
    "rastrigin": (lambda x: float(10 * len(x) + np.sum(x * x - 10 * np.cos(2 * np.pi * x))), -5.12, 5.12),
    "rosenbrock": (lambda x: float(np.sum(100 * (x[1:] - x[:-1] ** 2) ** 2 + (1 - x[:-1]) ** 2)), -5.0, 10.0),
    "ackley": (lambda x: float(-20 * np.exp(-0.2 * np.sqrt(np.mean(x * x)))
                               - np.exp(np.mean(np.cos(2 * np.pi * x))) + 20 + np.e), -32.768, 32.768),
}
MO = ("zdt1", "zdt2", "zdt3")
#: Hypervolume reference point for ZDT, whose fronts lie in [0, 1] x [-1, 1].
HV_REF = np.array([1.1, 1.1])


def zdt(name: str, dim: int):
    from pymoo.problems import get_problem  # noqa: PLC0415
    return get_problem(name, n_var=dim)


# ─────────────────────────────────────────────────────────────── our arm

def ours(algorithm: str, problem: str, dim: int, pop: int, iters: int) -> list[dict]:
    out = subprocess.run(
        [str(BINARY), "run", "--algorithm", algorithm, "--problem", problem, "--dim", str(dim),
         "--pop", str(pop), "--iterations", str(iters), "--seeds", str(SEEDS)],
        check=True, capture_output=True, text=True).stdout
    # Several solvers print progress to stdout; results are the JSON lines.
    rows = [json.loads(l) for l in out.splitlines() if l.startswith("{")]
    if len(rows) != SEEDS:
        raise SystemExit(f"{algorithm} {problem}: {len(rows)} results, expected {SEEDS}")
    return rows


def same_problem(problem: str, dim: int) -> float:
    """Largest relative difference between the two definitions at 50 points."""
    rng = np.random.default_rng(1760)
    if problem in SO:
        f, lo, hi = SO[problem]
        pts = rng.uniform(lo, hi, size=(50, dim))
        theirs = np.array([f(p) for p in pts])
    else:
        p = zdt(problem, dim)
        pts = rng.uniform(0, 1, size=(50, dim))
        theirs = p.evaluate(pts)
    got = subprocess.run([str(BINARY), "evaluate", "--problem", problem, "--dim", str(dim)],
                         input=json.dumps(pts.tolist()), check=True, capture_output=True,
                         text=True).stdout
    mine = np.array(json.loads(got.strip().splitlines()[-1]))
    return float(np.max(np.abs(mine - theirs) / np.maximum(np.abs(theirs), 1.0)))


def hv(front) -> float:
    from pymoo.indicators.hv import HV  # noqa: PLC0415
    f = np.asarray(front, dtype=float).reshape(-1, 2)
    return float(HV(ref_point=HV_REF)(f)) if len(f) else 0.0


# ─────────────────────────────────────────────────────────────── references

def ref_de(problem, dim, pop, iters, evals, seed, aligned):
    from scipy.optimize import _differentialevolution as de  # noqa: PLC0415
    f, lo, hi = SO[problem]
    saved = de.DifferentialEvolutionSolver._ensure_constraint
    if aligned:
        # SciPy re-draws an out-of-range coordinate uniformly; ours clamps it.
        de.DifferentialEvolutionSolver._ensure_constraint = (
            lambda self, trial: np.clip(trial, 0.0, 1.0, out=trial))
    try:
        r = de.differential_evolution(
            f, [(lo, hi)] * dim, strategy="rand1bin", mutation=0.5, recombination=0.9,
            popsize=pop // dim, maxiter=iters, tol=0, atol=0, polish=False,
            init="random", updating="deferred", rng=seed)
    finally:
        de.DifferentialEvolutionSolver._ensure_constraint = saved
    assert r.nfev == evals, (r.nfev, evals)
    return float(r.fun)


def ref_ga(problem, dim, pop, iters, evals, seed, aligned):
    """DEAP's operators, in the generational loop our GA runs: one elite, then
    binary tournaments, uniform crossover at 0.8 and per-gene Gaussian
    mutation at 0.1 with sigma a tenth of the range, clamped to the bounds."""
    import random  # noqa: PLC0415
    from deap import tools  # noqa: PLC0415
    f, lo, hi = SO[problem]
    rnd = random.Random(seed)
    random.seed(seed)  # DEAP's operators draw from the module-level generator
    pop_x = [[rnd.uniform(lo, hi) for _ in range(dim)] for _ in range(pop)]
    fit = [f(np.array(x)) for x in pop_x]
    n = pop
    for _ in range(iters):
        best = int(np.argmin(fit))
        new_x, new_f = [list(pop_x[best])], [fit[best]]
        while len(new_x) < pop:
            def pick():
                a, b = random.randrange(pop), random.randrange(pop)
                return a if fit[a] < fit[b] else b  # selTournament(k=1, tournsize=2)
            c1, c2 = list(pop_x[pick()]), list(pop_x[pick()])
            if random.random() < 0.8:
                tools.cxUniform(c1, c2, indpb=0.5)
            for c in (c1, c2):
                tools.mutGaussian(c, mu=0.0, sigma=0.1 * (hi - lo), indpb=0.1)
                c[:] = [min(max(v, lo), hi) for v in c]
            for c in (c1, c2):
                if len(new_x) < pop:
                    new_x.append(c)
                    new_f.append(f(np.array(c)))
                    n += 1
        pop_x, fit = new_x, new_f
    assert n == evals, (n, evals)
    return float(min(fit))


def ref_pso(problem, dim, pop, iters, evals, seed, aligned):
    from pymoo.algorithms.soo.nonconvex import pso as P  # noqa: PLC0415
    from pymoo.core.problem import ElementwiseProblem  # noqa: PLC0415
    from pymoo.core.population import Population  # noqa: PLC0415
    from pymoo.operators.sampling.rnd import FloatRandomSampling  # noqa: PLC0415
    from pymoo.optimize import minimize  # noqa: PLC0415
    f, lo, hi = SO[problem]

    class Prob(ElementwiseProblem):
        def __init__(self):
            super().__init__(n_var=dim, n_obj=1, xl=lo, xu=hi)

        def _evaluate(self, x, out, *a, **k):
            out["F"] = f(x)

    class Clamped(P.PSO):
        """pymoo redraws a step that leaves the box, up to 20 times, then
        re-initialises it at random; ours clamps the position."""

        def _infill(self):
            X, V = self.particles.get("X", "V")
            Xp, Vp = P.pso_equation(X, self.pop.get("X"), self._social_best().get("X"), V,
                                    self.V_max, self.w, self.c1, self.c2,
                                    random_state=self.random_state)
            self.sbest = self._social_best()
            return Population.new(X=np.clip(Xp, lo, hi), V=Vp)

    algo = (Clamped if aligned else P.PSO)(
        pop_size=pop, sampling=FloatRandomSampling(), w=0.7, c1=1.5, c2=1.5,
        adaptive=False, initial_velocity="zero", max_velocity_rate=1e12, pertube_best=False)
    r = minimize(Prob(), algo, ("n_eval", evals), seed=seed, verbose=False)
    assert r.algorithm.evaluator.n_eval == evals, (r.algorithm.evaluator.n_eval, evals)
    return float(r.F[0])


def ref_cmaes(problem, dim, pop, iters, evals, seed, aligned):
    """pycma in [0, 1]^n, as ours searches: a uniform random start, sigma0 0.3,
    lambda = our population, positive recombination weights only (our
    tutorial update), no mirrored sampling and no early stopping."""
    import cma  # noqa: PLC0415
    f, lo, hi = SO[problem]
    rng = np.random.default_rng(seed)
    opts = {"popsize": pop, "seed": seed + 1, "CMA_active": False, "CMA_mirrors": 0,
            "verbose": -9, "tolfun": 0, "tolfunhist": 0, "tolx": 0, "tolflatfitness": 10**9,
            "tolstagnation": 10**9, "tolconditioncov": False, "maxfevals": evals - 1,
            "maxiter": 10**9}
    if not aligned:
        opts["bounds"] = [0.0, 1.0]
    x0 = rng.uniform(0, 1, dim)
    es = cma.CMAEvolutionStrategy(x0, 0.3, opts)
    scale = lambda u: lo + np.asarray(u) * (hi - lo)  # noqa: E731
    # Ours evaluates its starting mean once before the first generation, and
    # that point can be the best it reports; so does this arm.
    best, n = f(scale(x0)), 1
    while n + pop <= evals:
        X = es.ask()
        if aligned:
            # Ours evaluates the clamped point and learns from it.
            X = [np.clip(x, 0.0, 1.0) for x in X]
        F = [f(scale(x)) for x in X]
        es.tell(X, F)
        n += len(X)
        best = min(best, min(F))
    assert n == evals, (n, evals)
    return float(best)


def ref_mo(name, problem, dim, pop, iters, evals, seed, aligned):
    from pymoo.algorithms.moo.moead import MOEAD  # noqa: PLC0415
    from pymoo.algorithms.moo.nsga2 import NSGA2  # noqa: PLC0415
    from pymoo.algorithms.moo.spea2 import SPEA2  # noqa: PLC0415
    from pymoo.decomposition.tchebicheff import Tchebicheff  # noqa: PLC0415
    from pymoo.operators.crossover.sbx import SBX  # noqa: PLC0415
    from pymoo.operators.mutation.pm import PM  # noqa: PLC0415
    from pymoo.optimize import minimize  # noqa: PLC0415
    from pymoo.util.ref_dirs import get_reference_directions  # noqa: PLC0415
    ops = {"crossover": SBX(prob=0.9, eta=15), "mutation": PM(eta=20)}
    if name == "NSGA2":
        algo = NSGA2(pop_size=pop, **ops)
    elif name == "SPEA2":
        algo = SPEA2(pop_size=pop, **ops)
    else:
        algo = MOEAD(get_reference_directions("uniform", 2, n_partitions=pop - 1),
                     n_neighbors=max(2, round(0.2 * pop)), decomposition=Tchebicheff(),
                     prob_neighbor_mating=1.0, **ops)
    r = minimize(zdt(problem, dim), algo, ("n_eval", evals), seed=seed, verbose=False)
    return hv(r.F)


# ─────────────────────────────────────────────────────────────── the plan

#: (algorithm, problems, dim, population, iterations, reference, aligned variant?)
PLAN = [
    ("DE", list(SO), 10, 50, 200, ref_de, True),
    ("GA", list(SO), 10, 50, 200, ref_ga, False),
    ("PSO", list(SO), 10, 50, 200, ref_pso, True),
    ("CMAES", list(SO), 10, 10, 500, ref_cmaes, True),
    ("NSGA2", list(MO), 30, 50, 100, lambda *a: ref_mo("NSGA2", *a), False),
    ("SPEA2", list(MO), 30, 50, 100, lambda *a: ref_mo("SPEA2", *a), False),
    ("MOEAD", list(MO), 30, 50, 100, lambda *a: ref_mo("MOEAD", *a), False),
]

#: What `aligned` changes, per algorithm.
ALIGNED = {
    "DE": "out-of-range trial coordinates clamped (SciPy re-draws them uniformly)",
    "PSO": "positions clamped to the box (pymoo redraws the step, then re-initialises)",
    "CMAES": "samples clamped and the update learns from the clamped point (pycma's own "
             "bound handling transforms the search space instead)",
}


#: Final values below this count as 0 on the single-objective problems, whose
#: minimum is 0: both arms have converged, and what is left is floating-point
#: precision -- 8e-14 against 2e-14 on Ackley says nothing about the search.
#: The CEC competitions use the same rule and the same threshold. Raw medians
#: are reported beside the floored ones.
SOLVED_BELOW = 1e-8


def floor(values: list[float]) -> list[float]:
    return [0.0 if v < SOLVED_BELOW else v for v in values]


def a12(x, y, lower_is_better: bool) -> float:
    """Vargha-Delaney A12: the chance a run of ours beats a run of theirs."""
    x, y = np.asarray(x), np.asarray(y)
    gt = (x[:, None] < y[None, :]) if lower_is_better else (x[:, None] > y[None, :])
    eq = x[:, None] == y[None, :]
    return float((gt.sum() + 0.5 * eq.sum()) / (len(x) * len(y)))


def holm(ps: list[float]) -> list[float]:
    order = sorted(range(len(ps)), key=lambda i: ps[i])
    adj, running = [0.0] * len(ps), 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(ps) - rank) * ps[i]))
        adj[i] = running
    return adj


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path)
    ap.add_argument("--only", help="comma-separated algorithms")
    a = ap.parse_args(argv)
    if not BINARY.exists():
        raise SystemExit(f"no {BINARY}; cargo build --release -p samyama-optimization --example opt_parity")

    import cma, deap, pymoo, scipy  # noqa: E401, PLC0415
    versions = {"numpy": np.__version__, "scipy": scipy.__version__, "pymoo": pymoo.__version__,
                "deap": deap.__version__, "cma": cma.__version__.split()[0]}

    plan = [p for p in PLAN if not a.only or p[0] in a.only.split(",")]
    checked = {}
    for alg, problems, dim, *_ in plan:
        for prob in problems:
            if (prob, dim) not in checked:
                checked[(prob, dim)] = same_problem(prob, dim)
                if checked[(prob, dim)] > 1e-12:
                    raise SystemExit(f"{prob} D{dim}: the two definitions differ by "
                                     f"{checked[(prob, dim)]:.3g}; nothing compared")

    rows = []
    for alg, problems, dim, pop, iters, ref, has_aligned in plan:
        for prob in problems:
            mine = ours(alg, prob, dim, pop, iters)
            evals = mine[0]["evaluations"]
            if any(r["evaluations"] != evals for r in mine):
                raise SystemExit(f"{alg} {prob}: evaluation counts differ between seeds")
            is_mo = prob in MO
            raw_x = [hv(r["front"]) if is_mo else r["best"] for r in mine]
            x = raw_x if is_mo else floor(raw_x)
            for variant in (["published", "aligned"] if has_aligned else ["published"]):
                raw_y = [ref(prob, dim, pop, iters, evals, s, variant == "aligned") for s in range(SEEDS)]
                y = raw_y if is_mo else floor(raw_y)
                if len(set(x)) == 1 and len(set(y)) == 1 and x[0] == y[0]:
                    p = 1.0  # both arms identical constants: nothing to tell apart
                else:
                    p = float(mannwhitneyu(x, y, alternative="two-sided").pvalue)
                rows.append({
                    "algorithm": alg, "problem": prob, "dim": dim, "variant": variant,
                    "population": pop, "iterations": iters, "evaluations": evals,
                    "metric": "hypervolume" if is_mo else "best fitness",
                    "ours_median": float(np.median(x)), "reference_median": float(np.median(y)),
                    "ours_raw_median": float(np.median(raw_x)),
                    "reference_raw_median": float(np.median(raw_y)),
                    "ours_solved": sum(v == 0 for v in x) if not is_mo else None,
                    "reference_solved": sum(v == 0 for v in y) if not is_mo else None,
                    "p": p, "a12_ours_better": a12(x, y, lower_is_better=not is_mo),
                })
                print(f"{alg:6s} {prob:10s} {variant:9s} ours {np.median(x):10.4g}  "
                      f"ref {np.median(y):10.4g}  p {p:.3g}", file=sys.stderr)

    # Holm within each (algorithm, variant): "does our DE match SciPy's?" is
    # one question asked on several problems, and its answer should not move
    # with how many other algorithms happened to be in the same run.
    for key in {(r["algorithm"], r["variant"]) for r in rows}:
        family = [r for r in rows if (r["algorithm"], r["variant"]) == key]
        for r, h in zip(family, holm([r["p"] for r in family])):
            r["p_holm"] = h
            r["distinguishable"] = h < ALPHA

    verdict = {}
    for alg, *_ , has_aligned in plan:
        for variant in (["published", "aligned"] if has_aligned else ["published"]):
            mine = [r for r in rows if r["algorithm"] == alg and r["variant"] == variant]
            verdict.setdefault(alg, {})[variant] = not any(r["distinguishable"] for r in mine)

    summary = {
        "requirement": "OPT-04", "seeds": SEEDS, "alpha": ALPHA, "correction": "Holm, within each (algorithm, variant) over its problems",
        "test": "Mann-Whitney U, two-sided", "libraries": versions,
        "single_objective_solved_below": SOLVED_BELOW,
        "problem_check_max_relative_difference": max(checked.values()),
        "aligned_overrides": ALIGNED,
        "indistinguishable_as_published": sum(v["published"] for v in verdict.values()),
        "algorithms_compared": len(verdict), "verdict": verdict, "comparisons": rows,
    }
    print(json.dumps({k: summary[k] for k in ("indistinguishable_as_published",
                                              "algorithms_compared", "verdict")}, indent=1))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(summary, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
