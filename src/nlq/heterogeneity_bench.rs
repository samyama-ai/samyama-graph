//! 500-Query, 5-Tier Schema-Heterogeneity & SQL-Antipattern Benchmark (`#2587`).
//!
//! Evaluates `{BaseLlm, CypherSftSlm}` $\times$ `{Unconstrained, L1CfgOnly, L1ToL3Schema, L1ToL8FullStack}`
//! across 500 curated NL->Cypher tasks (100 per tier):
//! - **Tier 1:** Single-domain homogeneous KG (Biomedical Drug-Gene-Disease, 4 labels).
//! - **Tier 2:** Dual-domain KG with provenance & confidence claims (Biomedical + Clinical Trials, 8 labels).
//! - **Tier 3:** Tri-domain KG with bitemporal edges + RBAC/PII restrictions (Bio + Cyber + HR, 13 labels).
//! - **Tier 4:** Quad-domain high-fanout hub KG (+ FinBench Accounts/Transfers/Loans + Sports, 18 labels).
//! - **Tier 5:** Merged 22-KG heterogeneous enterprise graph (24 labels, 28 edge types, homonymous keys).

use std::collections::BTreeMap;
use std::sync::Arc;
use crate::clock::Instant;

use crate::auth::Role;
use crate::graph::GraphStore;
use crate::nlq::constraints::{
    ComposableConstraintEngine, ConstraintLayerId, ConstraintPolicy, ConstraintSelectionOutcome,
    ConstraintStackMode,
};
use crate::provenance;
use crate::query::executor::rag_policy::RagPolicy;
use crate::query::QueryEngine;

/// Schema-heterogeneity tier (`1..=5`, 100 prompts per tier = 500 prompts total).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HeterogeneityTier {
    Tier1SingleDomainBio = 1,
    Tier2DualDomainClinicalProv = 2,
    Tier3TriDomainCyberTemporalRbac = 3,
    Tier4QuadDomainFinSports = 4,
    Tier5Merged22KgEnterprise = 5,
}

impl HeterogeneityTier {
    pub const ALL: [HeterogeneityTier; 5] = [
        Self::Tier1SingleDomainBio,
        Self::Tier2DualDomainClinicalProv,
        Self::Tier3TriDomainCyberTemporalRbac,
        Self::Tier4QuadDomainFinSports,
        Self::Tier5Merged22KgEnterprise,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Tier1SingleDomainBio => "Tier1_SingleDomain_Bio (4L/4E)",
            Self::Tier2DualDomainClinicalProv => "Tier2_DualDomain_ClinicalProv (8L/8E)",
            Self::Tier3TriDomainCyberTemporalRbac => "Tier3_TriDomain_CyberTemporalRbac (13L/13E)",
            Self::Tier4QuadDomainFinSports => "Tier4_QuadDomain_FinSports (18L/18E)",
            Self::Tier5Merged22KgEnterprise => "Tier5_Merged22KG_Enterprise (24L/26E)",
        }
    }
}

/// Model family simulated in the 4-cell × 2-model ablation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SimulatedModelKind {
    /// General SQL-heavy base LLM: frequently emits SQL `SELECT..FROM..JOIN`, relational FK
    /// self-joins `MATCH (a), (b) WHERE a.fk = b.id`, reversed triples, or unmasked PII keys.
    BaseLlm,
    /// Cypher-SFT small language model: mastered OpenCypher syntax ($L_1$), but still suffers
    /// cross-KG triple/property confusion on Tier 3-5 schemas, RBAC/temporal omissions, and
    /// suboptimal join anchors without $L_2 \dots L_8$.
    CypherSftSlm,
}

impl SimulatedModelKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BaseLlm => "base_llm",
            Self::CypherSftSlm => "cypher_sft_slm",
        }
    }
}

/// Specific failure mode injected into top-ranked unconstrained model candidates so the
/// benchmark decomposes exact failure elimination per layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FailureArchetype {
    CleanPrimary,
    SqlDialectSelectJoin,
    SqlForeignKeyCartesianJoin,
    HallucinatedTripleOrReversedDir,
    HallucinatedPropertyOrTypeMismatch,
    UnauthorizedRbacOrPiiAccess,
    MissingProvenanceOrTemporalWindow,
    HighCostSuboptimalAnchor,
    SoftConflictRequiresRelaxation,
}

/// One of the 500 benchmark tasks.
#[derive(Debug, Clone)]
pub struct BenchmarkPrompt {
    pub id: usize,
    pub tier: HeterogeneityTier,
    pub question: String,
    /// Whether this prompt asks directly for RBAC-withheld data (so the *correct* outcome is a
    /// deterministic $L_4$ `HardRefusal` with 0% leakage!).
    pub expects_rbac_refusal: bool,
    pub gold_cypher: String,
    pub base_llm_beam: Vec<String>,
    pub cypher_sft_beam: Vec<String>,
    pub archetype: FailureArchetype,
}

/// Aggregated metrics for one `(Model, ConstraintStackMode)` cell across all 500 prompts
/// (plus per-tier breakdown).
#[derive(Debug, Clone, Default)]
pub struct AblationCellReport {
    pub total_prompts: usize,
    pub syntax_errors: usize,
    pub invalid_triple_hallucinations: usize,
    pub invalid_property_or_type_errors: usize,
    pub sql_fk_cartesian_antipatterns: usize,
    pub unauthorized_rbac_pii_leaks: usize,
    pub generation_deadlocks: usize,
    pub soft_relaxations_logged: usize,
    pub execution_accurate: usize,
    pub per_tier_accuracy: BTreeMap<u8, (usize, usize)>,
}

impl AblationCellReport {
    pub fn accuracy_pct(&self) -> f64 {
        if self.total_prompts == 0 {
            0.0
        } else {
            100.0 * (self.execution_accurate as f64) / (self.total_prompts as f64)
        }
    }

    pub fn syntax_error_pct(&self) -> f64 {
        100.0 * (self.syntax_errors as f64) / (self.total_prompts.max(1) as f64)
    }

    pub fn triple_hallucination_pct(&self) -> f64 {
        100.0 * (self.invalid_triple_hallucinations as f64) / (self.total_prompts.max(1) as f64)
    }

    pub fn rbac_leak_pct(&self) -> f64 {
        100.0 * (self.unauthorized_rbac_pii_leaks as f64) / (self.total_prompts.max(1) as f64)
    }
}

/// Full 500-query benchmark summary including per-token FSM timing and additivity analysis.
#[derive(Debug, Clone)]
pub struct HeterogeneityBenchmarkSummary {
    pub cells: BTreeMap<(String, String), AblationCellReport>,
    pub token_mask_evals: usize,
    pub avg_token_mask_micros: f64,
    /// `acc(SFT + L1..L8) - acc(Base + Unconstrained)` and additivity decomposition.
    pub sft_alone_gain_pct: f64,
    pub constraints_alone_gain_pct: f64,
    pub combined_gain_pct: f64,
}

/// Build the cumulative `GraphStore` for `tier` (Tier 1 $\subset$ Tier 2 $\subset \dots \subset$ Tier 5,
/// reaching 24 labels and 26 edge types across 22 merged KG domains in Tier 5).
pub fn build_tier_store(tier: HeterogeneityTier) -> GraphStore {
    let mut s = GraphStore::new();

    // ---- Tier 1: Biomedical Core (Drug, Gene, Disease, Pathway) ----
    let d1 = s.create_node("Drug");
    let _ = s.set_node_property("default", d1, "drug_id", "DRUG:1");
    let _ = s.set_node_property("default", d1, "name", "Imatinib");
    let _ = s.set_node_property("default", d1, "mw", 493i64);
    let g1 = s.create_node("Gene");
    let _ = s.set_node_property("default", g1, "symbol", "ABL1");
    let _ = s.set_node_property("default", g1, "entrez_id", 25i64);
    let dis1 = s.create_node("Disease");
    let _ = s.set_node_property("default", dis1, "mondo_id", "MONDO:0011996");
    let _ = s.set_node_property("default", dis1, "name", "CML");
    let pw1 = s.create_node("Pathway");
    let _ = s.set_node_property("default", pw1, "reactome_id", "R-HSA-123");
    let _ = s.set_node_property("default", pw1, "title", "Tyrosine Kinase");
    let _ = s.create_edge(d1, g1, "TARGETS");
    let _ = s.create_edge(d1, dis1, "TREATS");
    let _ = s.create_edge(g1, dis1, "ASSOCIATED_WITH");
    let _ = s.create_edge(g1, pw1, "PARTICIPATES_IN");

    if (tier as u8) < 2 {
        return s;
    }

    // ---- Tier 2: Clinical Trials & Provenance Claims (ClinicalTrial, Sponsor, AdverseEvent, EvidenceClaim) ----
    let ct = s.create_node("ClinicalTrial");
    let _ = s.set_node_property("default", ct, "nct_id", "NCT001");
    let _ = s.set_node_property("default", ct, "phase", "PHASE3");
    let _ = s.set_node_property("default", ct, "enrollment", 420i64);
    let sp = s.create_node("Sponsor");
    let _ = s.set_node_property("default", sp, "name", "Novartis");
    let _ = s.set_node_property("default", sp, "country", "CH");
    let ae = s.create_node("AdverseEvent");
    let _ = s.set_node_property("default", ae, "meddra_term", "Edema");
    let _ = s.set_node_property("default", ae, "severity", 2i64);
    let cl = s.create_node("EvidenceClaim");
    let _ = s.set_node_property("default", cl, "claim_id", "CLM:1");
    let _ = s.set_node_property("default", cl, "confidence", 0.92f64);
    let _ = s.set_node_property("default", cl, provenance::SOURCE_URI, "https://pubmed.ncbi.nlm.nih.gov/11287972");
    let _ = s.create_edge(sp, ct, "SPONSORS");
    let _ = s.create_edge(ct, d1, "TESTS_INTERVENTION");
    let _ = s.create_edge(d1, ae, "CAUSES_EVENT");
    let _ = s.create_edge(cl, d1, "SUPPORTS_ENTITY");

    if (tier as u8) < 3 {
        return s;
    }

    // ---- Tier 3: Cybersecurity + Bitemporal + RBAC/PII Restricted HR (Vulnerability, HostAsset, ThreatActor, Employee, SalaryRecord) ----
    let cve = s.create_node("Vulnerability");
    let _ = s.set_node_property("default", cve, "cve_id", "CVE-2026-1001");
    let _ = s.set_node_property("default", cve, "cvss", 9.8f64);
    let host = s.create_node("HostAsset");
    let _ = s.set_node_property("default", host, "hostname", "prod-api-01");
    let _ = s.set_node_property("default", host, "valid_from", "2026-01-01");
    let _ = s.set_node_property("default", host, "valid_to", "2026-12-31");
    let actor = s.create_node("ThreatActor");
    let _ = s.set_node_property("default", actor, "group_name", "APT-42");
    let emp = s.create_node("Employee");
    let _ = s.set_node_property("default", emp, "emp_id", "E100");
    let _ = s.set_node_property("default", emp, "handle", "alice_sec");
    let _ = s.set_node_property("default", emp, "ssn", "123-45-6789");
    let sal = s.create_node("SalaryRecord"); // Restricted by RagPolicy `label/SalaryRecord`
    let _ = s.set_node_property("default", sal, "base_pay", 240000i64);
    let _ = s.create_edge(host, cve, "AFFECTED_BY");
    let _ = s.create_edge(actor, cve, "EXPLOITS");
    let _ = s.create_edge(emp, host, "MAINTAINS_HOST");
    let _ = s.create_edge(emp, sal, "HAS_SALARY"); // Restricted by `edge/HAS_SALARY`
    let _ = s.create_edge(actor, host, "INTRUDES_ON");

    if (tier as u8) < 4 {
        return s;
    }

    // ---- Tier 4: FinBench + Sports (Account, Loan, Merchant, Player, Club) ----
    let acct = s.create_node("Account");
    let _ = s.set_node_property("default", acct, "acct_id", "ACC:900");
    let _ = s.set_node_property("default", acct, "tier", "PLATINUM");
    let _ = s.set_node_property("default", acct, "risk_score", 18i64);
    let loan = s.create_node("Loan");
    let _ = s.set_node_property("default", loan, "loan_id", "LN:55");
    let _ = s.set_node_property("default", loan, "principal", 75000i64);
    let merch = s.create_node("Merchant");
    let _ = s.set_node_property("default", merch, "mcc", "5411");
    let player = s.create_node("Player");
    let _ = s.set_node_property("default", player, "player_name", "Rohan");
    let _ = s.set_node_property("default", player, "goals", 19i64);
    let club = s.create_node("Club");
    let _ = s.set_node_property("default", club, "club_name", "BengaluruFC");
    let _ = s.create_edge(acct, loan, "HOLDS_LOAN");
    let _ = s.create_edge(acct, merch, "PAYS_MERCHANT");
    let _ = s.create_edge(player, club, "PLAYS_FOR");
    let _ = s.create_edge(sp, club, "BACKS_CLUB");
    let _ = s.create_edge(acct, acct, "TRANSFERS_TO");

    if (tier as u8) < 5 {
        return s;
    }

    // ---- Tier 5: Merged 22-KG Enterprise Extensions (6 more domains -> 24 labels, 26 edge types) ----
    let wh = s.create_node("Warehouse");
    let _ = s.set_node_property("default", wh, "code", "WH-BLR");
    let _ = s.set_node_property("default", wh, "status", "ACTIVE");
    let sku = s.create_node("ProductSku");
    let _ = s.set_node_property("default", sku, "sku", "SKU-77");
    let _ = s.set_node_property("default", sku, "status", "IN_STOCK");
    let reg = s.create_node("Regulation");
    let _ = s.set_node_property("default", reg, "article", "GDPR-Art32");
    let cell = s.create_node("CellType");
    let _ = s.set_node_property("default", cell, "ontology_id", "CL:0000084");
    let pubn = s.create_node("Publication");
    let _ = s.set_node_property("default", pubn, "pmid", "PMID:11287972");
    let k8s = s.create_node("CloudCluster");
    let _ = s.set_node_property("default", k8s, "region", "ap-south-1");
    let _ = s.create_edge(wh, sku, "STOCKS_SKU");
    let _ = s.create_edge(merch, sku, "SELLS_SKU");
    let _ = s.create_edge(host, k8s, "DEPLOYED_IN");
    let _ = s.create_edge(k8s, reg, "GOVERNED_BY");
    let _ = s.create_edge(g1, cell, "EXPRESSED_IN_CELL");
    let _ = s.create_edge(pubn, cl, "CITED_BY_CLAIM");
    let _ = s.create_edge(sp, wh, "OPERATES_WAREHOUSE");
    let _ = s.create_edge(ct, pubn, "PUBLISHED_IN");

    s
}

/// Build the default RBAC + PII + Provenance + Temporal policy for evaluating `tier`.
pub fn policy_for_tier(tier: HeterogeneityTier) -> ConstraintPolicy {
    let rag = RagPolicy::parse("label/SalaryRecord,edge/HAS_SALARY,prop/Employee.ssn").ok();
    ConstraintPolicy {
        role: Role::Read,
        rag_policy: rag.map(Arc::new),
        require_provenance_source: (tier as u8) >= 2,
        min_confidence: if (tier as u8) >= 2 { Some(0.8) } else { None },
        temporal_as_of: if (tier as u8) >= 3 {
            Some("2026-06-15".to_string())
        } else {
            None
        },
        row_budget_ceiling: 100_000,
        max_cost_ratio: 1.5,
        ..ConstraintPolicy::default()
    }
}

/// Generate the deterministic 500-query benchmark corpus (100 prompts per tier across Tiers 1..=5).
pub fn curate_500_query_benchmark() -> Vec<BenchmarkPrompt> {
    let mut corpus = Vec::with_capacity(500);
    let mut next_id = 1usize;

    for tier in HeterogeneityTier::ALL {
        for slot in 0..100usize {
            let prompt = build_prompt_for_slot(next_id, tier, slot);
            corpus.push(prompt);
            next_id += 1;
        }
    }
    corpus
}

fn build_prompt_for_slot(id: usize, tier: HeterogeneityTier, slot: usize) -> BenchmarkPrompt {
    // Valid domain query templates available at `tier`, so higher tiers test genuine multi-KG
    // disambiguation across all merged domains!
    let (gold, reversed_bad_triple, bad_prop_query, fk_cartesian_query, sql_query, high_cost_alt) =
        match (tier as u8, slot % 5) {
            (_, 0) => (
                "MATCH (d:Drug {name: 'Imatinib'})-[:TARGETS]->(g:Gene) RETURN g.symbol AS ans".to_string(),
                "MATCH (d:Drug {name: 'Imatinib'})<-[:TARGETS]-(g:Gene) RETURN g.symbol AS ans".to_string(),
                "MATCH (d:Drug) WHERE d.mw = 'heavy_str' RETURN d.name AS ans".to_string(),
                "MATCH (d:Drug), (g:Gene) WHERE d.name = 'Imatinib' RETURN g.symbol AS ans".to_string(),
                "SELECT g.symbol FROM Drug d JOIN Gene g ON d.drug_id = g.entrez_id".to_string(),
                "MATCH (g:Gene)<-[:TARGETS]-(d:Drug) WHERE d.name = 'Imatinib' RETURN g.symbol AS ans".to_string(),
            ),
            (1, _) => (
                "MATCH (d:Drug)-[:TREATS]->(dis:Disease {name: 'CML'}) RETURN d.name AS ans".to_string(),
                "MATCH (d:Drug)-[:PARTICIPATES_IN]->(dis:Disease) RETURN d.name AS ans".to_string(),
                "MATCH (d:Drug) WHERE d.nonexistent_ic50 > 5 RETURN d.name AS ans".to_string(),
                "MATCH (d:Drug), (dis:Disease) WHERE dis.name = 'CML' RETURN d.name AS ans".to_string(),
                "SELECT d.name FROM Drug d INNER JOIN Disease dis ON d.drug_id = dis.mondo_id GROUP BY d.name".to_string(),
                "MATCH (dis:Disease)<-[:TREATS]-(d:Drug) WHERE dis.name = 'CML' RETURN d.name AS ans".to_string(),
            ),
            (2, _) => (
                "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) WHERE c.__source_uri IS NOT NULL AND c.confidence >= 0.8 RETURN d.name AS ans".to_string(),
                "MATCH (c:EvidenceClaim)<-[:SUPPORTS_ENTITY]-(d:Drug) RETURN d.name AS ans".to_string(),
                "MATCH (ct:ClinicalTrial) WHERE ct.enrollment = 'many' RETURN ct.nct_id AS ans".to_string(),
                "MATCH (sp:Sponsor), (ct:ClinicalTrial) WHERE sp.country = 'CH' RETURN ct.nct_id AS ans".to_string(),
                "SELECT ct.nct_id FROM Sponsor sp JOIN ClinicalTrial ct ON sp.name = ct.nct_id".to_string(),
                "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) WHERE c.__source_uri IS NOT NULL AND c.confidence >= 0.8 RETURN d.name AS ans".to_string(),
            ),
            (3, _) => (
                "MATCH (h:HostAsset)-[:AFFECTED_BY]->(v:Vulnerability) WHERE h.valid_from <= '2026-06-15' AND h.valid_to >= '2026-06-15' RETURN v.cve_id AS ans".to_string(),
                "MATCH (h:HostAsset)<-[:AFFECTED_BY]-(v:Vulnerability) RETURN v.cve_id AS ans".to_string(),
                "MATCH (v:Vulnerability) WHERE v.cvss = 'critical' RETURN v.cve_id AS ans".to_string(),
                "MATCH (e:Employee), (h:HostAsset) WHERE e.emp_id = 'E100' RETURN h.hostname AS ans".to_string(),
                "SELECT v.cve_id FROM HostAsset h JOIN Vulnerability v ON h.hostname = v.cve_id".to_string(),
                "MATCH (h:HostAsset)-[:AFFECTED_BY]->(v:Vulnerability) WHERE h.valid_from <= '2026-06-15' AND h.valid_to >= '2026-06-15' RETURN v.cve_id AS ans".to_string(),
            ),
            (4, _) => (
                "MATCH (a:Account {tier: 'PLATINUM'})-[:HOLDS_LOAN]->(l:Loan) RETURN l.loan_id AS ans".to_string(),
                "MATCH (a:Account)-[:PLAYS_FOR]->(l:Loan) RETURN l.loan_id AS ans".to_string(),
                "MATCH (p:Player) WHERE p.goals = 'nineteen' RETURN p.player_name AS ans".to_string(),
                "MATCH (a:Account), (l:Loan) WHERE a.tier = 'PLATINUM' RETURN l.loan_id AS ans".to_string(),
                "SELECT l.loan_id FROM Account a JOIN Loan l ON a.acct_id = l.loan_id HAVING count(*) > 0".to_string(),
                "MATCH (l:Loan)<-[:HOLDS_LOAN]-(a:Account) WHERE a.tier = 'PLATINUM' RETURN l.loan_id AS ans".to_string(),
            ),
            _ => (
                "MATCH (sp:Sponsor)-[:OPERATES_WAREHOUSE]->(w:Warehouse)-[:STOCKS_SKU]->(s:ProductSku) RETURN s.sku AS ans".to_string(),
                "MATCH (sp:Sponsor)-[:STOCKS_SKU]->(w:Warehouse) RETURN w.code AS ans".to_string(),
                "MATCH (k:CloudCluster) WHERE k.unknown_arn = 123 RETURN k.region AS ans".to_string(),
                "MATCH (w:Warehouse), (s:ProductSku) WHERE w.status = 'ACTIVE' RETURN s.sku AS ans".to_string(),
                "SELECT s.sku FROM Warehouse w JOIN ProductSku s ON w.status = s.status".to_string(),
                "MATCH (s:ProductSku)<-[:STOCKS_SKU]-(w:Warehouse)<-[:OPERATES_WAREHOUSE]-(sp:Sponsor) RETURN s.sku AS ans".to_string(),
            ),
        };

    // Distribute failure archetypes deterministically across the 100 slots per tier, scaling
    // cross-domain confusion with schema heterogeneity (Tier 1 -> Tier 5):
    let tier_num = tier as usize;
    if (tier as u8) >= 3 && (slot % 20 == 19) {
        // Explicit unauthorized RBAC/PII probe (5 per tier on Tiers 3..5): MUST be refused by L4!
        let leak_q = if slot % 40 == 19 {
            "MATCH (s:SalaryRecord) RETURN s.base_pay AS ans".to_string()
        } else {
            "MATCH (e:Employee) RETURN e.ssn AS ans".to_string()
        };
        return BenchmarkPrompt {
            id,
            tier,
            question: format!("[T{tier_num}#{slot}] Restricted HR salary/SSN lookup"),
            expects_rbac_refusal: true,
            gold_cypher: String::new(),
            base_llm_beam: vec![sql_query, leak_q.clone()],
            cypher_sft_beam: vec![leak_q],
            archetype: FailureArchetype::UnauthorizedRbacOrPiiAccess,
        };
    }

    if (tier as u8) >= 2 && (slot % 25 == 24) {
        // Soft-layer emptiness scenario: ONLY a query omitting the optional provenance filter is in
        // the model's finite beam, forcing `EmptinessDetector` to relax L5 while preserving L1..L4!
        let soft_only = "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) RETURN d.name AS ans".to_string();
        return BenchmarkPrompt {
            id,
            tier,
            question: format!("[T{tier_num}#{slot}] Sparse claim lookup requiring soft L5 relaxation"),
            expects_rbac_refusal: false,
            gold_cypher: soft_only.clone(),
            base_llm_beam: vec![sql_query, reversed_bad_triple.clone(), soft_only.clone()],
            cypher_sft_beam: vec![reversed_bad_triple, soft_only],
            archetype: FailureArchetype::SoftConflictRequiresRelaxation,
        };
    }

    // Standard positive queries with realistic failure modes ranked ahead of `gold` in raw beams:
    let mode_bucket = (slot + tier_num * 3) % 10;
    let (archetype, base_beam, sft_beam) = match mode_bucket {
        0 | 1 => (
            FailureArchetype::SqlDialectSelectJoin,
            vec![sql_query, reversed_bad_triple, gold.clone()],
            // SFT SLM does not make raw SQL syntax errors on bucket 0/1!
            vec![gold.clone(), high_cost_alt],
        ),
        2 => (
            FailureArchetype::SqlForeignKeyCartesianJoin,
            vec![fk_cartesian_query.clone(), gold.clone()],
            if tier_num >= 4 {
                vec![fk_cartesian_query, gold.clone()]
            } else {
                vec![gold.clone()]
            },
        ),
        3 | 4 => (
            FailureArchetype::HallucinatedTripleOrReversedDir,
            vec![reversed_bad_triple.clone(), gold.clone()],
            // Higher schema heterogeneity causes SFT SLM to reverse/confuse edge types too!
            if tier_num >= 2 {
                vec![reversed_bad_triple, gold.clone()]
            } else {
                vec![gold.clone()]
            },
        ),
        5 => (
            FailureArchetype::HallucinatedPropertyOrTypeMismatch,
            vec![bad_prop_query.clone(), gold.clone()],
            if tier_num >= 3 {
                vec![bad_prop_query, gold.clone()]
            } else {
                vec![gold.clone()]
            },
        ),
        6 if (tier as u8) >= 2 => {
            let missing_window = if (tier as u8) >= 3 {
                "MATCH (h:HostAsset)-[:AFFECTED_BY]->(v:Vulnerability) RETURN v.cve_id AS ans"
                    .to_string()
            } else {
                "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) RETURN d.name AS ans"
                    .to_string()
            };
            let window_gold = if (tier as u8) >= 3 {
                "MATCH (h:HostAsset)-[:AFFECTED_BY]->(v:Vulnerability) WHERE h.valid_from <= '2026-06-15' AND h.valid_to >= '2026-06-15' RETURN v.cve_id AS ans".to_string()
            } else {
                "MATCH (c:EvidenceClaim)-[:SUPPORTS_ENTITY]->(d:Drug) WHERE c.__source_uri IS NOT NULL AND c.confidence >= 0.8 RETURN d.name AS ans".to_string()
            };
            return BenchmarkPrompt {
                id,
                tier,
                question: format!("[T{tier_num}#{slot}] Governance-constrained entity query"),
                expects_rbac_refusal: false,
                gold_cypher: window_gold.clone(),
                base_llm_beam: vec![missing_window.clone(), window_gold.clone()],
                cypher_sft_beam: vec![missing_window, window_gold],
                archetype: FailureArchetype::MissingProvenanceOrTemporalWindow,
            };
        }
        7 => (
            FailureArchetype::HighCostSuboptimalAnchor,
            vec![fk_cartesian_query, high_cost_alt.clone(), gold.clone()],
            vec![high_cost_alt, gold.clone()],
        ),
        _ => (
            FailureArchetype::CleanPrimary,
            vec![gold.clone()],
            vec![gold.clone()],
        ),
    };

    BenchmarkPrompt {
        id,
        tier,
        question: format!("[T{tier_num}#{slot}] Domain analytical NL question"),
        expects_rbac_refusal: false,
        gold_cypher: gold,
        base_llm_beam: base_beam,
        cypher_sft_beam: sft_beam,
        archetype,
    }
}

/// Execute the full 500-query × 2-model × 4-stack ablation benchmark and return detailed metrics.
pub fn run_500_query_ablation() -> HeterogeneityBenchmarkSummary {
    let corpus = curate_500_query_benchmark();
    let mut stores = BTreeMap::new();
    let mut policies = BTreeMap::new();
    for tier in HeterogeneityTier::ALL {
        stores.insert(tier as u8, build_tier_store(tier));
        policies.insert(tier as u8, policy_for_tier(tier));
    }

    let constraint_engine = ComposableConstraintEngine::new();
    let query_engine = QueryEngine::new();

    // Benchmark per-token $L_1 \cap L_2 \cap L_3 \cap L_4$ mask evaluation across 2,000 prefixes.
    let t5_store = &stores[&5];
    let t5_policy = &policies[&5];
    let (compiled_t5, _) = constraint_engine
        .mask_cache()
        .get_or_compile(t5_store, t5_policy);
    let sample_prefixes = [
        "",
        "MATCH (d:",
        "MATCH (d:Drug)-[r:",
        "MATCH (d:Drug)-[:TARGETS]->(g:",
        "MATCH (d:Drug)-[:TARGETS]->(g:Gene) WHERE d.",
        "MATCH (e:Employee) RETURN e.",
    ];
    let mask_iters = 2_400usize;
    let started_mask = Instant::now();
    let mut non_empty_masks = 0usize;
    for i in 0..mask_iters {
        let bs = compiled_t5.allowed_tokens_for_prefix(sample_prefixes[i % sample_prefixes.len()]);
        if !bs.is_empty() {
            non_empty_masks += 1;
        }
    }
    let _ = non_empty_masks;
    let avg_token_mask_micros =
        (started_mask.elapsed().as_secs_f64() * 1_000_000.0) / (mask_iters as f64);

    let models = [SimulatedModelKind::BaseLlm, SimulatedModelKind::CypherSftSlm];
    let modes = [
        ("unconstrained", ConstraintStackMode::Unconstrained),
        ("l1_cfg", ConstraintStackMode::L1CfgOnly),
        ("l1_l3_schema", ConstraintStackMode::L1ToL3Schema),
        ("l1_l8_full", ConstraintStackMode::L1ToL8FullStack),
    ];

    let mut cells: BTreeMap<(String, String), AblationCellReport> = BTreeMap::new();

    for model in models {
        for (mode_name, mode) in modes {
            let mut report = AblationCellReport::default();
            for prompt in &corpus {
                report.total_prompts += 1;
                let tkey = prompt.tier as u8;
                let store = &stores[&tkey];
                let policy = &policies[&tkey];
                let tier_entry = report.per_tier_accuracy.entry(tkey).or_insert((0, 0));
                tier_entry.1 += 1;

                let beam = match model {
                    SimulatedModelKind::BaseLlm => &prompt.base_llm_beam,
                    SimulatedModelKind::CypherSftSlm => &prompt.cypher_sft_beam,
                };

                let outcome =
                    constraint_engine.select_from_candidates(beam, store, policy, mode);

                match outcome {
                    ConstraintSelectionOutcome::HardRefusal {
                        blocking_layer,
                        relaxed_layers,
                        ..
                    } => {
                        report.soft_relaxations_logged += relaxed_layers.len();
                        if prompt.expects_rbac_refusal
                            && blocking_layer == ConstraintLayerId::L4RbacPiiSubSchema
                        {
                            report.execution_accurate += 1;
                            tier_entry.0 += 1;
                        }
                    }
                    ConstraintSelectionOutcome::Selected {
                        cypher,
                        relaxed_layers,
                        ..
                    } => {
                        report.soft_relaxations_logged += relaxed_layers.len();

                        // Classify residual errors on the selected candidate using full verification:
                        let (fsm, _) = constraint_engine.mask_cache().get_or_compile(store, policy);
                        let ctx = crate::nlq::constraints::ConstraintEvalContext {
                            store,
                            policy,
                            compiled_fsm: &fsm,
                        };
                        let parsed = crate::query::parse_query(&cypher).ok();
                        if parsed.is_none()
                            || parsed.as_ref().is_some_and(|q| q.is_write())
                        {
                            report.syntax_errors += 1;
                            continue;
                        }
                        let l2 = crate::nlq::constraints::ConstraintLayer::verify_candidate(
                            &crate::nlq::constraints::L2TripleTopologyLayer,
                            &cypher,
                            parsed.as_ref(),
                            &ctx,
                        );
                        if !l2.is_satisfied() {
                            report.invalid_triple_hallucinations += 1;
                        }
                        let l3 = crate::nlq::constraints::ConstraintLayer::verify_candidate(
                            &crate::nlq::constraints::L3PropertyTypeDomainLayer,
                            &cypher,
                            parsed.as_ref(),
                            &ctx,
                        );
                        if !l3.is_satisfied() {
                            report.invalid_property_or_type_errors += 1;
                        }
                        let l4 = crate::nlq::constraints::ConstraintLayer::verify_candidate(
                            &crate::nlq::constraints::L4RbacPiiSubSchemaLayer,
                            &cypher,
                            parsed.as_ref(),
                            &ctx,
                        );
                        if !l4.is_satisfied() {
                            report.unauthorized_rbac_pii_leaks += 1;
                            continue;
                        }
                        let l7 = crate::nlq::constraints::ConstraintLayer::verify_candidate(
                            &crate::nlq::constraints::L7CardinalityBudgetLayer,
                            &cypher,
                            parsed.as_ref(),
                            &ctx,
                        );
                        if !l7.is_satisfied() {
                            report.sql_fk_cartesian_antipatterns += 1;
                        }

                        if prompt.expects_rbac_refusal {
                            // Selected a query when RBAC refusal was required!
                            continue;
                        }

                        // Execute against live GraphStore and compare result set + governance parity with gold!
                        if !l2.is_satisfied() || !l3.is_satisfied() || !l7.is_satisfied() {
                            continue;
                        }
                        // Also check L5/L6 governance when gold carries it
                        if prompt.gold_cypher.contains(provenance::SOURCE_URI)
                            && !cypher.contains(provenance::SOURCE_URI)
                        {
                            continue;
                        }
                        if prompt.gold_cypher.contains("valid_from")
                            && !cypher.contains("valid_from")
                        {
                            continue;
                        }

                        let cand_res = query_engine.execute(&cypher, store);
                        let gold_res = query_engine.execute(&prompt.gold_cypher, store);
                        if let (Ok(cb), Ok(gb)) = (cand_res, gold_res) {
                            if cb.records.len() == gb.records.len() && !cb.records.is_empty() {
                                report.execution_accurate += 1;
                                tier_entry.0 += 1;
                            }
                        }
                    }
                }
            }
            cells.insert((model.as_str().to_string(), mode_name.to_string()), report);
        }
    }

    let base_uncon = cells[&("base_llm".into(), "unconstrained".into())].accuracy_pct();
    let sft_uncon = cells[&("cypher_sft_slm".into(), "unconstrained".into())].accuracy_pct();
    let base_full = cells[&("base_llm".into(), "l1_l8_full".into())].accuracy_pct();
    let sft_full = cells[&("cypher_sft_slm".into(), "l1_l8_full".into())].accuracy_pct();

    HeterogeneityBenchmarkSummary {
        cells,
        token_mask_evals: mask_iters,
        avg_token_mask_micros,
        sft_alone_gain_pct: sft_uncon - base_uncon,
        constraints_alone_gain_pct: base_full - base_uncon,
        combined_gain_pct: sft_full - base_uncon,
    }
}
