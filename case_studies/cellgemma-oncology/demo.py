#!/usr/bin/env python3
"""Narrated CellGemma Oncology & Cross-Therapeutic Pareto Discovery demo (#2452).
Run via `RECORD=1 ./run.sh` (server + snapshot managed by run_case_study.sh)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "_lib"))
from demo_lib import run_demo

run_demo(
    domain="CellGemma Closed-Loop Perturbation & Pareto Combination KG",
    tagline="Federated 4-KG pruning + CellGemma single-cell DE + HNSW + OEH + MO-BMWR Pareto discovery",
    source="data: Reactome/GO (CC-BY 4.0) · ChEMBL/AACT (CC-BY-SA/CC0) · CellGemma Apache-2.0 benchmark",
    takeaway_text="NVP-BHG712 surfaces on Rank-1 Pareto frontier for +GPNMB CAR-T priming while\n"
                  "Vorinostat (ABCB1 efflux + cardiac off-tumor) and Ketoconazole (CYP3A4 DDI) are pruned.",
)
