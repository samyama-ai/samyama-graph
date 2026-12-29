//! Use-case Cypher-driven multi-objective problems, exposed through
//! `/optimize/solve` so they render on the same Pareto chart as the
//! synthetic ZDT/DTLZ1 benchmarks.
//!
//! Each UC owns its embedded GraphStore + QueryEngine; the fitness fn
//! queries its own graph (no shared state, no async locks). Runs inside
//! the existing spawn_blocking so QueryEngine's sync API is natural.

use crate::graph::GraphStore;
use crate::query::QueryEngine;
use ndarray::Array1;
use samyama_optimization::common::MultiObjectiveProblem;
use std::collections::HashMap;
use std::sync::RwLock;

/// UC2 — Drug-combination dosing. Mirrors `crates/samyama-examples/examples/uc2_combo_dosing.rs`:
/// 6 drugs, 7 genes, 4 pathways, 1 disease, 7 INTERACTS_WITH edges
/// including a contraindicated pair (D3+D4, severity 1.0). Fitness runs
/// two Cypher queries per candidate and composes a 3-vector of
/// (-efficacy, risk, total_dose).
///
/// A plan with both drugs of a contraindicated pair active is infeasible, and
/// says so through [`MultiObjectiveProblem::penalties`]. It used to add a 1e6
/// penalty to every objective instead, which left each point's
/// `constraint_violation` at 0: every solver's constrained-dominance ranking
/// read an unsafe plan as feasible, kept it on the front, and the front came
/// back with penalised points in it (53 of 87 in the OPT-10 measurement,
/// #1795).
pub struct UC2DosingProblem {
    engine: QueryEngine,
    store: RwLock<GraphStore>,
    drug_dids: Vec<&'static str>,
    /// Index pairs of drugs that must not be given together, read from the
    /// graph once.
    contraindicated: Vec<(usize, usize)>,
}

/// A drug at this fraction of its maximum dose or more counts as given.
const ACTIVE_DOSE: f64 = 0.05;
/// An interaction this severe or more is a contraindication.
const CONTRAINDICATED_SEVERITY: f64 = 0.999;

const UC2_DISEASE: &str = "type2_diabetes";
const UC2_DRUGS: &[(&str, &str, f64)] = &[
    ("D0", "metformin", 2000.0),
    ("D1", "sitagliptin", 100.0),
    ("D2", "empagliflozin", 25.0),
    ("D3", "simvastatin", 40.0),
    ("D4", "clarithromycin", 1000.0),
    ("D5", "warfarin", 10.0),
];
const UC2_TARGETS: &[(&str, &str)] = &[
    ("D0", "AMPK"), ("D0", "GLUT4"), ("D1", "DPP4"), ("D2", "SGLT2"),
    ("D3", "HMGCR"), ("D4", "50S"), ("D5", "VKOR"),
];
const UC2_PART_OF: &[(&str, &str)] = &[
    ("AMPK", "glucose_homeostasis"), ("GLUT4", "glucose_homeostasis"),
    ("DPP4", "glucose_homeostasis"), ("SGLT2", "glucose_homeostasis"),
    ("HMGCR", "lipid_metabolism"), ("50S", "antibiotic"), ("VKOR", "coagulation"),
];
const UC2_IMPLICATED: &[(&str, &str)] = &[("glucose_homeostasis", UC2_DISEASE)];
const UC2_INTERACTIONS: &[(&str, &str, f64)] = &[
    ("D0", "D1", 0.1), ("D0", "D2", 0.1), ("D1", "D2", 0.1),
    ("D0", "D3", 0.3), ("D3", "D5", 0.7),
    ("D3", "D4", 1.0), // contraindicated
    ("D4", "D5", 0.3),
];

impl UC2DosingProblem {
    pub fn new() -> Self {
        let mut store = GraphStore::new();
        let mut drug_id = HashMap::<&str, crate::graph::NodeId>::new();
        for (did, name, max_dose) in UC2_DRUGS {
            let nid = store.create_node("Drug");
            let _ = store.set_node_property("default", nid, "did", *did);
            let _ = store.set_node_property("default", nid, "name", *name);
            let _ = store.set_node_property("default", nid, "max_dose_mg", *max_dose);
            drug_id.insert(*did, nid);
        }
        let mut genes: Vec<&str> = UC2_TARGETS.iter().map(|(_, g)| *g).collect();
        genes.sort(); genes.dedup();
        let mut gene_id = HashMap::<&str, crate::graph::NodeId>::new();
        for g in &genes {
            let nid = store.create_node("Gene");
            let _ = store.set_node_property("default", nid, "gid", *g);
            gene_id.insert(*g, nid);
        }
        let mut pathways: Vec<&str> = UC2_PART_OF.iter().map(|(_, p)| *p).collect();
        pathways.sort(); pathways.dedup();
        let mut pathway_id = HashMap::<&str, crate::graph::NodeId>::new();
        for p in &pathways {
            let nid = store.create_node("Pathway");
            let _ = store.set_node_property("default", nid, "pid", *p);
            pathway_id.insert(*p, nid);
        }
        let dz = store.create_node("Disease");
        let _ = store.set_node_property("default", dz, "did", UC2_DISEASE);

        for (d, g) in UC2_TARGETS {
            let _ = store.create_edge(drug_id[d], gene_id[g], "TARGETS");
        }
        for (g, p) in UC2_PART_OF {
            let _ = store.create_edge(gene_id[g], pathway_id[p], "PART_OF");
        }
        for (p, _) in UC2_IMPLICATED {
            let _ = store.create_edge(pathway_id[p], dz, "IMPLICATED_IN");
        }
        for (a, b, sev) in UC2_INTERACTIONS {
            if let Ok(eid) = store.create_edge(drug_id[a], drug_id[b], "INTERACTS_WITH") {
                let _ = store.set_edge_property(eid, "severity_score", *sev);
            }
        }

        let mut problem = Self {
            engine: QueryEngine::new(),
            store: RwLock::new(store),
            drug_dids: UC2_DRUGS.iter().map(|(d, ..)| *d).collect(),
            contraindicated: Vec::new(),
        };
        problem.contraindicated = problem.contraindicated_pairs();
        problem
    }

    /// The pairs the graph marks as contraindicated, as indices into
    /// `drug_dids`.
    fn contraindicated_pairs(&self) -> Vec<(usize, usize)> {
        use crate::graph::PropertyValue as P;
        use crate::query::executor::record::Value as V;
        let q = format!(
            "MATCH (a:Drug)-[r:INTERACTS_WITH]->(b:Drug) \
             WHERE r.severity_score >= {CONTRAINDICATED_SEVERITY} \
             RETURN a.did AS a, b.did AS b"
        );
        let index = |rec: &crate::query::executor::record::Record, key: &str| match rec.get(key) {
            Some(V::Property(P::String(s))) => self.drug_dids.iter().position(|d| d == s),
            _ => None,
        };
        self.run(&q)
            .records
            .iter()
            .filter_map(|rec| Some((index(rec, "a")?, index(rec, "b")?)))
            .collect()
    }

    fn run(&self, q: &str) -> crate::query::RecordBatch {
        let s = self.store.read().unwrap_or_else(|p| p.into_inner());
        self.engine
            .execute(q, &*s)
            .unwrap_or_else(|e| {
                tracing::error!("uc2 cypher evaluation failed: {e}\n{q}");
                crate::query::RecordBatch {
                    records: Vec::new(),
                    columns: Vec::new(),
                    plan_hash: None,
                }
            })
    }
}

impl Default for UC2DosingProblem {
    fn default() -> Self { Self::new() }
}

impl MultiObjectiveProblem for UC2DosingProblem {
    fn dim(&self) -> usize { self.drug_dids.len() }
    fn num_objectives(&self) -> usize { 3 }
    fn bounds(&self) -> (Array1<f64>, Array1<f64>) {
        (Array1::zeros(self.dim()), Array1::ones(self.dim()))
    }
    fn objectives(&self, x: &Array1<f64>) -> Vec<f64> {
        use crate::graph::PropertyValue as P;
        use crate::query::executor::record::Value as V;

        let active_idx: Vec<usize> = (0..self.drug_dids.len())
            .filter(|&i| x[i] >= ACTIVE_DOSE)
            .collect();
        if active_idx.is_empty() {
            return vec![0.0, 0.0, 0.0];
        }
        let id_list = active_idx
            .iter()
            .map(|&i| format!("\"{}\"", self.drug_dids[i]))
            .collect::<Vec<_>>()
            .join(", ");

        let q1 = format!(
            "MATCH (d:Drug)-[:TARGETS]->(:Gene)-[:PART_OF]->(p:Pathway)-[:IMPLICATED_IN]->(dz:Disease) \
             WHERE d.did IN [{id_list}] AND dz.did = \"{UC2_DISEASE}\" \
             RETURN d.did AS did, count(DISTINCT p) AS coverage"
        );
        let r1 = self.run(&q1);
        let mut coverage = HashMap::<String, f64>::new();
        for rec in &r1.records {
            let did = match rec.get("did") { Some(V::Property(P::String(s))) => s.clone(), _ => continue };
            let cov = match rec.get("coverage") { Some(V::Property(P::Integer(i))) => *i as f64, _ => 0.0 };
            coverage.insert(did, cov);
        }

        let q2 = format!(
            "MATCH (a:Drug)-[r:INTERACTS_WITH]->(b:Drug) \
             WHERE a.did IN [{id_list}] AND b.did IN [{id_list}] \
             RETURN a.did AS a, b.did AS b, r.severity_score AS sev"
        );
        let r2 = self.run(&q2);

        let efficacy: f64 = active_idx.iter().map(|&i| {
            let cov = coverage.get(self.drug_dids[i]).copied().unwrap_or(0.0);
            x[i] * cov
        }).sum();

        let did_to_idx: HashMap<&str, usize> = self.drug_dids.iter().enumerate()
            .map(|(i, &d)| (d, i)).collect();
        let mut risk = 0.0_f64;
        for rec in &r2.records {
            let a = match rec.get("a") { Some(V::Property(P::String(s))) => s.as_str(), _ => continue };
            let b = match rec.get("b") { Some(V::Property(P::String(s))) => s.as_str(), _ => continue };
            let sev = match rec.get("sev") {
                Some(V::Property(P::Float(f))) => *f,
                Some(V::Property(P::Integer(i))) => *i as f64,
                _ => 0.0,
            };
            if let (Some(&ia), Some(&ib)) = (did_to_idx.get(a), did_to_idx.get(b)) {
                risk += sev * x[ia] * x[ib];
            }
        }
        let total_dose: f64 = (0..self.drug_dids.len()).map(|i| x[i]).sum();
        vec![-efficacy, risk, total_dose]
    }

    /// One entry per contraindicated pair: 0 unless both drugs are given, and
    /// then the smaller of the two doses, so lowering either dose moves a plan
    /// toward feasible rather than leaving every unsafe plan equally bad.
    fn penalties(&self, x: &Array1<f64>) -> Vec<f64> {
        self.contraindicated
            .iter()
            .map(|&(a, b)| {
                if x[a] >= ACTIVE_DOSE && x[b] >= ACTIVE_DOSE {
                    x[a].min(x[b])
                } else {
                    0.0
                }
            })
            .collect()
    }

    fn can_repair(&self) -> bool {
        true
    }

    /// `constraint_handling: 'repair'` (OPT-10, #2266): for each
    /// contraindicated pair given together, drop the smaller dose to 0, which
    /// is the change that clears the pair at the least cost to the plan. A
    /// plan that breaks no pair comes back unchanged.
    fn repair(&self, x: &Array1<f64>) -> Option<Array1<f64>> {
        let mut y = x.clone();
        for &(a, b) in &self.contraindicated {
            if y[a] >= ACTIVE_DOSE && y[b] >= ACTIVE_DOSE {
                if y[a] <= y[b] {
                    y[a] = 0.0;
                } else {
                    y[b] = 0.0;
                }
            }
        }
        Some(y)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uc2_built_graph_has_expected_shape() {
        let p = UC2DosingProblem::new();
        // smoke-check via cypher: 6 drugs, 7 interactions.
        let g = p.store.read().unwrap();
        let drugs = g.get_nodes_by_label(&crate::graph::Label::new("Drug"));
        assert_eq!(drugs.len(), 6);
        let ints = g.get_edges_by_type(&crate::graph::EdgeType::new("INTERACTS_WITH"));
        assert_eq!(ints.len(), 7);
    }

    #[test]
    fn uc2_empty_plan_returns_zero_vector() {
        let p = UC2DosingProblem::new();
        let x = Array1::zeros(6);
        assert_eq!(p.objectives(&x), vec![0.0, 0.0, 0.0]);
    }

    #[test]
    fn uc2_contraindicated_pair_is_a_constraint_violation_not_an_objective_offset() {
        let p = UC2DosingProblem::new();
        assert_eq!(p.contraindicated, vec![(3, 4)], "D3 + D4, from the graph");
        // D3 + D4 both active at 0.5: infeasible, through `penalties`.
        let x = Array1::from(vec![0.0, 0.0, 0.0, 0.5, 0.5, 0.0]);
        assert_eq!(p.penalties(&x), vec![0.5]);
        // The objectives are the plan's own, with no 1e6 folded in.
        assert!(
            p.objectives(&x).iter().all(|v| v.abs() < 1e5),
            "{:?}",
            p.objectives(&x)
        );
    }

    #[test]
    fn uc2_violation_shrinks_with_the_smaller_dose_and_vanishes_below_active() {
        let p = UC2DosingProblem::new();
        let plan = |d3: f64, d4: f64| Array1::from(vec![0.0, 0.0, 0.0, d3, d4, 0.0]);
        assert_eq!(p.penalties(&plan(0.9, 0.2)), vec![0.2]);
        assert_eq!(p.penalties(&plan(0.9, ACTIVE_DOSE)), vec![ACTIVE_DOSE]);
        assert_eq!(p.penalties(&plan(0.9, 0.04)), vec![0.0], "D4 not given");
        assert_eq!(p.penalties(&plan(0.5, 0.0)), vec![0.0]);
        // Other pairs, however severe their risk, are not contraindications.
        assert_eq!(
            p.penalties(&Array1::from(vec![0.0, 0.0, 0.0, 0.8, 0.0, 0.8])),
            vec![0.0]
        );
    }

    #[test]
    fn uc2_default_matches_new_and_declares_its_shape() {
        let p = UC2DosingProblem::default();
        assert_eq!(p.dim(), 6);
        assert_eq!(p.num_objectives(), 3);
        let (lo, hi) = p.bounds();
        assert_eq!(lo, Array1::<f64>::zeros(6));
        assert_eq!(hi, Array1::<f64>::ones(6));
    }

    #[test]
    fn uc2_a_safe_combination_scores_efficacy_risk_and_dose() {
        let p = UC2DosingProblem::new();
        // D0 (metformin) and D1 (sitagliptin) both reach glucose_homeostasis
        // and interact with severity 0.1.
        let x = Array1::from(vec![0.5, 0.5, 0.0, 0.0, 0.0, 0.0]);
        let obj = p.objectives(&x);
        assert!(
            (obj[0] - (-1.0)).abs() < 1e-9,
            "efficacy is 0.5*1 + 0.5*1: {obj:?}"
        );
        assert!(
            (obj[1] - 0.025).abs() < 1e-9,
            "risk is 0.1*0.5*0.5: {obj:?}"
        );
        assert!((obj[2] - 1.0).abs() < 1e-9, "total dose: {obj:?}");
    }

    #[test]
    fn uc2_a_dose_below_the_activity_threshold_does_not_count() {
        let p = UC2DosingProblem::new();
        let x = Array1::from(vec![0.04, 0.0, 0.0, 0.0, 0.0, 0.0]);
        assert_eq!(p.objectives(&x), vec![0.0, 0.0, 0.0]);
    }
}
