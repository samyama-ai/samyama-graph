# Choosing an optimisation algorithm

Which of `algo.or.solve`'s single-objective solvers to try first, by the shape
of the problem. **Generated** by `scripts/cec2017_selection_table.py` from the
CEC2017 results in [cec2017/summary.json](./cec2017/summary.json) (D10/D30/D50, 30 runs
each, 10,000 x D evaluations); do not edit it by hand -- the script's `--check`
fails when this file and the data disagree. How the results were produced is
[CEC2017.md](./CEC2017.md); the rule below is the script's docstring.

## By problem shape

| Problem shape | CEC2017 functions | Try first | Statistically tied with it | Worse than the best |
|---|---|---|---|---|
| **unimodal**: one optimum, badly conditioned (bent cigar, Zakharov) | F1, F3 | **CMAES** / **LSHADE** (joint) | DE, TLBO, FPA, GOTLBO, ITLBO, SAPHR, Cuckoo, Rao1, QORao, HS, GA, SA, and 5 more | EHRJaya, Jaya, SAMPJaya, QOJaya, Rao2, BMR, GSA, Firefly, Rao3, Bat |
| **simple multimodal**: many local optima of one kind (Rastrigin, Schwefel, Levy, ...) | F4-F10 | **LSHADE** | CMAES, ABC, DE, FPA, HS, TLBO, GA, GOTLBO, Cuckoo | GWO, ITLBO, SAPHR, Rao1, PSO, QORao, Jaya, EHRJaya, SAMPJaya, BWR, QOJaya, BMWR, and 7 more |
| **hybrid**: variables in groups, each group a different landscape | F11-F20 | **LSHADE** | DE, FPA, QORao, Rao1, SAPHR | TLBO, CMAES, GOTLBO, ABC, BMWR, ITLBO, HS, GA, Cuckoo, EHRJaya, SAMPJaya, Jaya, and 11 more |
| **composition**: several landscapes blended around different optima; deceptive | F21-F30 | **LSHADE** | ABC, DE, FPA, GOTLBO, TLBO, CMAES | GA, HS, Cuckoo, QORao, ITLBO, SAPHR, GWO, BWR, Rao1, BMWR, QOJaya, EHRJaya, and 10 more |

## By dimension, all 29 functions

| Dimension | Try first | Statistically tied with it | Worse than the best |
|---|---|---|---|
| D10 | **LSHADE** | DE, FPA, ABC, QORao, TLBO, Rao1, GOTLBO | SAPHR, GA, HS, Cuckoo, BMWR, CMAES, EHRJaya, ITLBO, SAMPJaya, QOJaya, Jaya, BWR, and 9 more |
| D30 | **LSHADE** | DE, CMAES, FPA, ABC, TLBO, HS | GOTLBO, GA, QORao, SAPHR, Cuckoo, ITLBO, Rao1, GWO, BWR, BMWR, EHRJaya, SAMPJaya, and 10 more |
| D50 | **LSHADE** | CMAES, DE, FPA, ABC, TLBO, GOTLBO | ITLBO, Cuckoo, GA, HS, SAPHR, GWO, QORao, Rao1, BWR, BMWR, PSO, SAMPJaya, and 10 more |

## The rule

- Each solver is ranked on each (function, dimension) by its **mean error over 30
  runs**, ties sharing the average rank, and its ranks averaged over the class
  (Friedman).
- **Try first** is the best average rank; solvers exactly level on it are all named,
  as *joint*. **Statistically tied** means within the
  Bonferroni-Dunn critical difference of it at alpha = 0.05 (Demsar 2006): the data
  does not show that solver to be worse. **Worse than the best** is beyond it.
- The control is chosen after seeing the ranks, which makes "worse than the best"
  somewhat easier to reach than the nominal 5%.

| Class | (function, dimension) blocks | Critical difference (ranks) |
|---|---|---|
| unimodal | 6 | 15.36 |
| simple multimodal | 21 | 8.21 |
| hybrid | 30 | 6.87 |
| composition | 30 | 6.87 |

## Average ranks

Lower is better; 1 would be best on every block. Solvers in rank order per class.

- **unimodal**: CMAES 2.5, LSHADE 2.5, DE 5.8, TLBO 6.1, FPA 6.3, GOTLBO 7.2, ITLBO 8.2, SAPHR 8.8, Cuckoo 11.2, Rao1 11.8, QORao 12.0, HS 12.2, GA 13.3, SA 13.7, PSO 14.8, ABC 15.7, BMWR 17.3, BWR 17.5, GWO 17.8, EHRJaya 18.5, Jaya 19.2, SAMPJaya 19.2, QOJaya 20.3, Rao2 22.0, BMR 22.3, GSA 26.8, Firefly 27.0, Rao3 27.3, Bat 27.5
- **simple multimodal**: LSHADE 2.4, CMAES 4.4, ABC 4.7, DE 5.1, FPA 6.6, HS 7.4, TLBO 7.8, GA 8.3, GOTLBO 9.0, Cuckoo 9.6, GWO 10.8, ITLBO 12.6, SAPHR 13.2, Rao1 13.8, PSO 14.0, QORao 15.0, Jaya 17.7, EHRJaya 17.8, SAMPJaya 18.1, BWR 18.3, QOJaya 20.6, BMWR 21.7, Rao2 22.6, BMR 23.0, SA 23.6, Bat 25.1, Firefly 27.0, Rao3 27.0, GSA 27.9
- **hybrid**: LSHADE 1.1, DE 3.4, FPA 4.9, QORao 7.4, Rao1 7.6, SAPHR 7.8, TLBO 8.3, CMAES 8.9, GOTLBO 9.5, ABC 10.3, BMWR 12.2, ITLBO 13.0, HS 13.1, GA 14.3, Cuckoo 14.5, EHRJaya 15.2, SAMPJaya 15.8, Jaya 16.4, GWO 18.5, QOJaya 18.6, BWR 18.9, PSO 20.3, SA 20.9, Rao2 22.6, BMR 22.9, Firefly 25.9, Rao3 26.9, Bat 27.0, GSA 28.7
- **composition**: LSHADE 2.8, ABC 3.6, DE 5.0, FPA 6.1, GOTLBO 8.0, TLBO 8.2, CMAES 9.6, GA 10.5, HS 10.8, Cuckoo 10.9, QORao 11.9, ITLBO 12.7, SAPHR 13.1, GWO 14.1, BWR 14.2, Rao1 14.4, BMWR 17.1, QOJaya 17.8, EHRJaya 18.9, SAMPJaya 18.9, SA 19.5, Jaya 19.8, BMR 20.0, Rao2 20.6, PSO 21.0, Firefly 24.7, Rao3 25.1, Bat 26.9, GSA 28.9

## What this table is not

- **Not a guarantee for graph problems.** CEC2017 is continuous, box-constrained
  and noise-free. A `CALL algo.or.solve` whose objective runs a Cypher query is
  none of those for certain; the table is where to start, not where to stop.
- **Not tuned.** Every solver ran with its defaults (population 50; L-SHADE 18 x D,
  CMA-ES 4 + 3 ln D). A tuned solver can move many places.
- **Not an auto-selector.** Choosing the solver from the problem automatically is
  OPT-12's H2 target; this is the H1 table it would be built on.
- **Not multi-objective.** The six multi-objective solvers are not on CEC2017.
