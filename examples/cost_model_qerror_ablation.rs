//! Reproducible per-constant Q-error attribution & G-CARE / LDBC / FinBench
//! comparison harness for `src/query/executor/cost_model.rs` (#2583).
//!
//! Usage:
//!   cargo run --example cost_model_qerror_ablation
//!   cargo run --example cost_model_qerror_ablation -- --json /tmp/qerror_ablation.json

use std::fs;

use serde_json::json;
use samyama::graph::{GraphStore, PropertyValue};
use samyama::index::sketch::CorrelationSketchSet;
use samyama::query::executor::cost_model::{CostAblationFlags, CostModelContext};
use samyama::query::executor::logical_plan::PatternGraph;
use samyama::query::executor::plan_enumerator::{enumerate_plans_with_context, EnumerationConfig};
use samyama::query::{parse_query, QueryEngine};

fn build_benchmark_graph() -> GraphStore {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    for ddl in [
        "CREATE INDEX ON :Country(name)",
        "CREATE INDEX ON :TagClass(name)",
        "CREATE INDEX ON :Account(id)",
    ] {
        engine.execute_mut(ddl, &mut store, "default").unwrap();
    }

    let mut countries = Vec::new();
    for i in 0..25usize {
        let c = store.create_node("Country");
        let name = if i == 0 {
            "Burma".to_string()
        } else {
            format!("Country_{i}")
        };
        store.set_node_property("default", c, "name", name).unwrap();
        countries.push(c);
    }

    let mut accounts = Vec::new();
    for i in 0..200usize {
        let a = store.create_node("Account");
        let (risk, status) = if i < 140 {
            ("low", "active")
        } else if i < 190 {
            ("medium", "review")
        } else {
            ("high", "blocked")
        };
        store
            .set_node_property("default", a, "id", (5000 + i) as i64)
            .unwrap();
        store.set_node_property("default", a, "risk", risk).unwrap();
        store
            .set_node_property("default", a, "status", status)
            .unwrap();
        store
            .set_node_property("default", a, "balance", (i * 250) as i64)
            .unwrap();
        store
            .create_edge(a, countries[i % 25], "IS_LOCATED_IN")
            .unwrap();
        accounts.push(a);
    }

    // FinBench transfer motif + heavy-tail exchange hub (Account 0 & 1 send 80 transfers each; tail sends 1)
    for i in 0..200usize {
        let fanout = if i < 2 { 80 } else { 1 };
        for k in 0..fanout {
            let dst = accounts[(i + k + 1) % 200];
            store.create_edge(accounts[i], dst, "TRANSFER").unwrap();
        }
    }

    let mut tag_classes = Vec::new();
    for i in 0..20usize {
        let tc = store.create_node("TagClass");
        let name = if i == 0 {
            "MusicalArtist".to_string()
        } else {
            format!("TC_{i}")
        };
        store
            .set_node_property("default", tc, "name", name)
            .unwrap();
        tag_classes.push(tc);
    }
    for i in 0..60usize {
        let m = store.create_node("Message");
        store
            .set_node_property("default", m, "days_old", (i * 3) as i64)
            .unwrap();
        store
            .create_edge(m, accounts[i % 200], "HAS_CREATOR")
            .unwrap();
        store
            .create_edge(m, tag_classes[i % 20], "HAS_TAG_CLASS")
            .unwrap();
    }

    let _ = PropertyValue::Null;
    store
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let json_out = args
        .windows(2)
        .find(|w| w[0] == "--json")
        .map(|w| w[1].clone());

    let store = build_benchmark_graph();
    let engine = QueryEngine::new();
    let stats = store.statistics();
    let sketches = CorrelationSketchSet::build_from_store(&store, 512);
    let enum_cfg = EnumerationConfig::default();

    let queries: &[(&str, &str, &str)] = &[
        ("LDBC-IS1", "LDBC-SNB", "MATCH (a:Account) WHERE a.id = 5001 RETURN a.id"),
        ("LDBC-BI3", "LDBC-BI", "MATCH (c:Country) WHERE c.name = 'Burma' RETURN c.name"),
        ("LDBC-BI9", "LDBC-BI", "MATCH (m:Message) WHERE m.days_old < 15 RETURN m.days_old"),
        ("FIN-CORR", "FinBench", "MATCH (a:Account) WHERE a.risk = 'high' AND a.status = 'blocked' RETURN a.id"),
        ("FIN-TRI", "FinBench", "MATCH (a:Account)-[:TRANSFER]->(b:Account), (b)-[:TRANSFER]->(c:Account), (a)-[:TRANSFER]->(c) RETURN a.id"),
        ("GCARE-TAIL", "G-CARE", "MATCH (a:Account)-[:TRANSFER]->(b:Account) WHERE a.risk = 'high' RETURN b.id"),
        ("GCARE-UNTYPED", "G-CARE", "MATCH (m:Message)-->(x) RETURN x"),
    ];

    let arms: &[(&str, CostAblationFlags)] = &[
        ("1_legacy_4_constants", CostAblationFlags::legacy_four_constants()),
        (
            "2_plus_filter_propertystats",
            CostAblationFlags {
                use_property_stats_filter: true,
                ..CostAblationFlags::legacy_four_constants()
            },
        ),
        (
            "3_plus_index_propertystats",
            CostAblationFlags {
                use_property_stats_filter: true,
                use_property_stats_index: true,
                ..CostAblationFlags::legacy_four_constants()
            },
        ),
        (
            "4_plus_expand_into_density",
            CostAblationFlags {
                use_property_stats_filter: true,
                use_property_stats_index: true,
                use_catalog_expand_into: true,
                ..CostAblationFlags::legacy_four_constants()
            },
        ),
        (
            "5_plus_untyped_expand_sum",
            CostAblationFlags {
                use_property_stats_filter: true,
                use_property_stats_index: true,
                use_catalog_expand_into: true,
                use_catalog_untyped_expand: true,
                ..CostAblationFlags::legacy_four_constants()
            },
        ),
        ("6_full_hub_tail_and_sketches", CostAblationFlags::all_enabled()),
    ];

    println!("| Arm | GMean Q-Error | Median Q-Error | Max Q-Error | >10x Errors |");
    println!("|---|---:|---:|---:|---:|");

    let mut arm_json = Vec::new();
    for (arm_name, flags) in arms {
        let ctx = CostModelContext::with_store_stats(store.catalog(), &stats, Some(&sketches))
            .with_ablation(*flags);
        let mut q_errors = Vec::new();
        for &(_, _, cypher) in queries {
            let actual = engine.execute(cypher, &store).unwrap().records.len() as f64;
            let mut parsed = parse_query(cypher).unwrap();
            let mc = parsed.match_clauses.remove(0);
            let pg = PatternGraph::from_match_clause(&mc);
            let cands = enumerate_plans_with_context(
                &pg,
                parsed.where_clause.as_ref(),
                &ctx,
                &store.property_index,
                &enum_cfg,
            );
            let est = cands.first().map(|(_, c)| *c).unwrap_or(1.0).max(1.0);
            let act = actual.max(1.0);
            q_errors.push(est.max(act) / est.min(act));
        }
        q_errors.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let gmean = (q_errors.iter().map(|q| q.ln()).sum::<f64>() / q_errors.len() as f64).exp();
        let median = q_errors[q_errors.len() / 2];
        let max_q = *q_errors.last().unwrap_or(&1.0);
        let over_10x = q_errors.iter().filter(|&&q| q > 10.0).count();

        println!(
            "| `{arm_name}` | {gmean:.2}x | {median:.2}x | {max_q:.2}x | {over_10x}/{} |",
            q_errors.len()
        );
        arm_json.push(json!({
            "arm": arm_name,
            "gmean_q_error": gmean,
            "median_q_error": median,
            "max_q_error": max_q,
            "over_10x_count": over_10x,
            "query_count": q_errors.len(),
        }));
    }

    if let Some(path) = json_out {
        let doc = json!({
            "issue": 2583,
            "suites": ["LDBC-SNB", "LDBC-BI", "FinBench", "G-CARE"],
            "arms": arm_json,
        });
        fs::write(&path, serde_json::to_string_pretty(&doc).unwrap()).expect("write ablation json");
    }
}
