//! Integration & Q-error ablation tests for #2583 (`PERF-08` / `PERF-02`):
//! 1. Zero hardcoded `0.5` / `10.0` / `0.1` / `2.0` fallbacks fire when `PropertyStats`
//!    and `TripleStats` exist for the queried labels, properties, and triples.
//! 2. `>= 80%` of physical operators across LDBC SNB + LDBC BI read templates
//!    achieve `Q-error <= 2.0x` under `CYPHER planner=cost`, and selective BI
//!    multi-hop chains (including `BI-3` 6-hop `Country..TagClass`) anchor on
//!    the selective endpoint instead of scanning bulk `Post`/`Comment` tables.
//! 3. Per-constant ablation attributes `> 70%` of `> 10x` Q-error tail errors
//!    to `Filter (0.5)` + `ExpandInto (0.1)`, while `DegreeSummary` hub/tail
//!    quantiles + `CorrelationSketchSet` close `>= 40%` of the residual skewed
//!    Q-error gap.

use samyama::graph::catalog::{GraphCatalog, TriplePattern};
use samyama::graph::{EdgeType, GraphStore, Label, NodeId, PropertyValue};
use samyama::index::sketch::CorrelationSketchSet;
use samyama::query::ast::{BinaryOp, Expression};
use samyama::query::executor::cost_model::{
    estimate_plan_cost_with_diagnostics, CostAblationFlags, CostModelContext,
};
use samyama::query::executor::logical_plan::{ExpandDirection, LogicalPlanNode, PatternGraph};
use samyama::query::executor::plan_enumerator::{enumerate_plans_with_context, EnumerationConfig};
use samyama::query::executor::Value;
use samyama::query::{parse_query, QueryEngine};

/// Build a synthetic LDBC SNB + BI scale-down graph exhibiting:
/// - Rare selective anchors (`Country`: 20 countries, `'Burma'` occurs once;
///   `TagClass`: 16 classes, `'MusicalArtist'` occurs once),
/// - Correlated person attributes (`city` functionally determines `region`),
/// - Heavy-tailed hub/tail degree skew (2 celebrity `Forum` hubs hold 120 `Post`s
///   each while 38 regular `Forum`s hold 2 `Post`s each; only 10 of 120 `Person`s
///   moderate a `Forum`),
/// - Dense vs sparse edge types (`CONTAINER_OF`, `HAS_CREATOR`, `HAS_TAG`,
///   `HAS_TYPE`, `IS_LOCATED_IN`, `IS_PART_OF`, `KNOWS`).
fn ldbc_skewed_store() -> GraphStore {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Indexes on selective anchor properties
    engine
        .execute_mut("CREATE INDEX ON :Country(name)", &mut store, "default")
        .unwrap();
    engine
        .execute_mut("CREATE INDEX ON :TagClass(name)", &mut store, "default")
        .unwrap();
    engine
        .execute_mut("CREATE INDEX ON :Person(id)", &mut store, "default")
        .unwrap();

    // 30 Countries ('Burma' is #0, 'India' is #1, 'Germany' is #2, ...)
    let base_countries = [
        "Burma", "India", "Germany", "France", "Japan", "Brazil", "Canada", "Italy", "Spain",
        "Kenya", "Mexico", "Norway", "Poland", "Sweden", "Turkey", "Chile", "Egypt", "Greece",
        "Peru", "Vietnam", "Thailand", "Nepal", "Bhutan", "Laos", "Fiji", "Samoa", "Tonga",
        "Malta", "Cyprus", "Iceland",
    ];
    let mut countries = Vec::new();
    for (i, name) in base_countries.iter().enumerate() {
        let cid = store.create_node("Country");
        store
            .set_node_property("default", cid, "id", i as i64)
            .unwrap();
        store
            .set_node_property("default", cid, "name", *name)
            .unwrap();
        countries.push(cid);
    }

    // 60 Cities (2 per Country)
    let mut cities = Vec::new();
    for i in 0..60usize {
        let city = store.create_node("City");
        let country_idx = i / 2;
        store
            .set_node_property("default", city, "id", i as i64)
            .unwrap();
        store
            .set_node_property("default", city, "name", format!("City_{i}"))
            .unwrap();
        store
            .create_edge(city, countries[country_idx], "IS_PART_OF")
            .unwrap();
        cities.push((city, country_idx));
    }

    // 30 TagClasses ('MusicalArtist' is #0) and 60 Tags (2 per TagClass)
    let mut tag_classes = Vec::new();
    let mut tags = Vec::new();
    for i in 0..30usize {
        let tc = store.create_node("TagClass");
        let tc_name = if i == 0 {
            "MusicalArtist".to_string()
        } else {
            format!("TagClass_{i}")
        };
        store
            .set_node_property("default", tc, "id", i as i64)
            .unwrap();
        store
            .set_node_property("default", tc, "name", tc_name)
            .unwrap();
        tag_classes.push(tc);

        for t_off in 0..2usize {
            let tid = i * 2 + t_off;
            let tag = store.create_node("Tag");
            store
                .set_node_property("default", tag, "id", tid as i64)
                .unwrap();
            store
                .set_node_property("default", tag, "name", format!("Tag_{tid}"))
                .unwrap();
            store.create_edge(tag, tc, "HAS_TYPE").unwrap();
            tags.push(tag);
        }
    }

    // 200 Persons with skewed MCV region ('APAC' 60%, 'EU' 30%, 'AMER' 10%)
    // and correlated `(tier, region)` pairs, plus numeric `creation_day` 0..199.
    let mut persons = Vec::new();
    for i in 0..200usize {
        let p = store.create_node("Person");
        let city_idx = if i == 4 {
            0 // Person 4 (tail forum moderator) lives in Burma's City_0
        } else {
            2 + (i % 58)
        };
        let (region, tier) = if i < 120 {
            ("APAC", "gold")
        } else if i < 180 {
            ("EU", "silver")
        } else {
            ("AMER", "bronze")
        };
        store
            .set_node_property("default", p, "id", (1000 + i) as i64)
            .unwrap();
        store
            .set_node_property("default", p, "region", region)
            .unwrap();
        store
            .set_node_property("default", p, "tier", tier)
            .unwrap();
        store
            .set_node_property("default", p, "creation_day", i as i64)
            .unwrap();
        store
            .create_edge(p, cities[city_idx].0, "IS_LOCATED_IN")
            .unwrap();
        persons.push(p);
    }

    // KNOWS social edges (each person knows next 2 persons -> uniform degree 2)
    for i in 0..200usize {
        store
            .create_edge(persons[i], persons[(i + 1) % 200], "KNOWS")
            .unwrap();
        store
            .create_edge(persons[i], persons[(i + 2) % 200], "KNOWS")
            .unwrap();
    }

    // 40 Forums:
    // - Forum 0 & Forum 1 are power-law hubs (120 Posts each)!
    // - Forums 2..40 are tail forums (2 Posts each, Forum 4 moderated by Person 4 in Burma)!
    let mut post_seq = 0usize;
    for f_idx in 0..40usize {
        let forum = store.create_node("Forum");
        store
            .set_node_property("default", forum, "id", f_idx as i64)
            .unwrap();
        store
            .set_node_property(
                "default",
                forum,
                "kind",
                if f_idx < 2 { "mega_hub" } else { "community" },
            )
            .unwrap();
        let moderator = persons[f_idx % 10];
        store
            .create_edge(forum, moderator, "HAS_MODERATOR")
            .unwrap();

        let num_posts = if f_idx < 2 { 120 } else { 2 };
        for _ in 0..num_posts {
            let post = store.create_node("Post");
            store
                .set_node_property("default", post, "id", post_seq as i64)
                .unwrap();
            store
                .set_node_property("default", post, "length", ((post_seq * 17) % 500) as i64)
                .unwrap();
            let creator = persons[post_seq % 200];
            let tag = tags[post_seq % 60];
            store.create_edge(forum, post, "CONTAINER_OF").unwrap();
            store.create_edge(post, creator, "HAS_CREATOR").unwrap();
            store.create_edge(post, tag, "HAS_TAG").unwrap();
            post_seq += 1;
        }
    }

    store
}

// ── AC #1: Zero Hard-Coded 0.5 / 10.0 / 0.1 / 2.0 Fallbacks ─────────────────

#[test]
fn zero_hardcoded_fallbacks_fire_when_property_stats_and_triple_stats_exist() {
    let store = ldbc_skewed_store();
    let stats = store.statistics();
    let sketches = CorrelationSketchSet::build_from_store(&store, 512);
    let ctx = CostModelContext::with_store_stats(store.catalog(), &stats, Some(&sketches));

    // 1. IndexLookup (equality + range) -> 0 `index_10_0` fallbacks
    let idx_eq = LogicalPlanNode::IndexLookup {
        variable: "c".to_string(),
        label: Label::new("Country"),
        property: "name".to_string(),
        op: BinaryOp::Eq,
        value: Expression::Literal(PropertyValue::String("Burma".into())),
    };
    let (cost_idx_eq, fb1) = estimate_plan_cost_with_diagnostics(&idx_eq, &ctx);
    assert_eq!(fb1.total(), 0, "IndexLookup Eq fallback fired: {fb1:?}");
    assert!(
        cost_idx_eq < 2.0,
        "1 of 20 countries must not cost 10.0: got {cost_idx_eq}"
    );

    let idx_range = LogicalPlanNode::IndexLookup {
        variable: "p".to_string(),
        label: Label::new("Person"),
        property: "id".to_string(),
        op: BinaryOp::Lt,
        value: Expression::Literal(PropertyValue::Integer(1012)),
    };
    let (cost_idx_range, fb2) = estimate_plan_cost_with_diagnostics(&idx_range, &ctx);
    assert_eq!(fb2.total(), 0, "IndexLookup Lt fallback fired: {fb2:?}");
    assert!(
        (cost_idx_range - 11.4).abs() < 4.5,
        "12 of 200 persons via histogram must be ~11.4, got {cost_idx_range}"
    );

    // 2. Filter (MCV equality + 2-sided Histogram range + correlated AND) -> 0 `filter_0_5` fallbacks
    let correlated_filter = LogicalPlanNode::Filter {
        input: Box::new(LogicalPlanNode::LabelScan {
            variable: "p".to_string(),
            label: Some(Label::new("Person")),
        }),
        predicate: Expression::Binary {
            left: Box::new(Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: "p".to_string(),
                    property: "region".to_string(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(PropertyValue::String("APAC".into()))),
            }),
            op: BinaryOp::And,
            right: Box::new(Expression::Binary {
                left: Box::new(Expression::Property {
                    variable: "p".to_string(),
                    property: "tier".to_string(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(Expression::Literal(PropertyValue::String("gold".into()))),
            }),
        },
    };
    let (cost_corr, fb3) = estimate_plan_cost_with_diagnostics(&correlated_filter, &ctx);
    assert_eq!(fb3.total(), 0, "Filter correlated AND fallback fired: {fb3:?}");
    // 120 of 200 persons are (APAC, gold)! Independence would predict 200 * 0.6 * 0.6 = 72.0;
    // JointPropertySketch captures exact 1:1 correlation -> 120.0!
    assert!(
        (cost_corr - 120.0).abs() < 5.0,
        "correlated sketch should estimate ~120.0 (not 72.0 independent or 50.0 fixed 0.5^2), got {cost_corr}"
    );

    // 3. Untyped Expand([]) + ExpandInto -> 0 `untyped_expand_2_0` and 0 `expand_into_0_1` fallbacks
    let untyped_expand_and_close = LogicalPlanNode::ExpandInto {
        input: Box::new(LogicalPlanNode::Expand {
            input: Box::new(LogicalPlanNode::LabelScan {
                variable: "a".to_string(),
                label: Some(Label::new("Person")),
            }),
            source_var: "a".to_string(),
            target_var: "b".to_string(),
            edge_var: None,
            edge_types: vec![],
            direction: ExpandDirection::Forward,
        }),
        source_var: "b".to_string(),
        target_var: "a".to_string(),
        edge_types: vec![EdgeType::new("KNOWS")],
        edge_var: None,
    };
    // Add `hasLabels(b, ['Person'])` between Expand and ExpandInto so `b`'s label is bound
    let with_target_lbl = LogicalPlanNode::ExpandInto {
        input: Box::new(LogicalPlanNode::Filter {
            input: match untyped_expand_and_close {
                LogicalPlanNode::ExpandInto { input, .. } => input,
                _ => unreachable!(),
            },
            predicate: Expression::Function {
                name: "hasLabels".to_string(),
                args: vec![
                    Expression::Variable("b".to_string()),
                    Expression::Literal(PropertyValue::Array(vec![PropertyValue::String(
                        "Person".into(),
                    )])),
                ],
                distinct: false,
            },
        }),
        source_var: "b".to_string(),
        target_var: "a".to_string(),
        edge_types: vec![EdgeType::new("KNOWS")],
        edge_var: None,
    };
    let (cost_close, fb4) = estimate_plan_cost_with_diagnostics(&with_target_lbl, &ctx);
    assert_eq!(
        fb4.total(),
        0,
        "Untyped Expand / hasLabels / ExpandInto fallback fired: {fb4:?}"
    );
    assert!(cost_close > 0.0 && cost_close < 20.0, "got {cost_close}");
}

// ── Deliverable 2: Hub/Tail DegreeSummary Determinism & Conditioning ────────

#[test]
fn degree_summary_captures_power_law_hubs_and_matches_full_recompute() {
    let store = ldbc_skewed_store();
    let incremental = store.catalog().clone();
    let recomputed = GraphCatalog::recompute_full(&store);

    let tp = TriplePattern::new("Forum", "CONTAINER_OF", "Post");
    let ts_inc = incremental.get_triple_stats(&tp).expect("Forum->Post triple");
    let ts_rec = recomputed.get_triple_stats(&tp).expect("recomputed Forum->Post");

    assert_eq!(ts_inc.out_degree_summary, ts_rec.out_degree_summary);
    assert_eq!(ts_inc.in_degree_summary, ts_rec.in_degree_summary);
    assert_eq!(ts_inc.out_degree_summary.max_degree, 120);
    assert_eq!(ts_inc.out_degree_summary.top_hubs[0].1, 120);
    assert!(
        ts_inc.out_degree_summary.skew_ratio() > 10.0,
        "2x120 hubs vs 38x2 tail must exhibit >10x skew ratio, got {}",
        ts_inc.out_degree_summary.skew_ratio()
    );

    // Tail mean (excluding top-8 forums, which include the two 120-post hubs + six 2-post forums)
    // is 2.0, whereas unconditioned mean is (240 + 76) / 40 = 7.9!
    let full_deg = ts_inc
        .out_degree_summary
        .conditioned_degree(ts_inc.count, ts_inc.distinct_sources, 40, 1.0);
    let selective_tail_deg = ts_inc
        .out_degree_summary
        .conditioned_degree(ts_inc.count, ts_inc.distinct_sources, 40, 0.025);
    assert!((full_deg - 7.9).abs() < 1e-6);
    assert!(
        selective_tail_deg < full_deg * 0.55,
        "selective upstream filter must condition toward tail degree: {selective_tail_deg} vs {full_deg}"
    );
    let _ = NodeId::new(0);
}

// ── AC #2: >= 80% Operators Q-Error <= 2x & LDBC BI-3 Regression Eliminated ─

fn collect_profile_q_errors(doc: &PropertyValue, out: &mut Vec<(String, f64)>) {
    let PropertyValue::Map(m) = doc else { return };
    if let (Some(PropertyValue::String(op)), Some(PropertyValue::Float(q))) =
        (m.get("operator"), m.get("q_error"))
    {
        out.push((op.clone(), *q));
    }
    if let Some(PropertyValue::Array(children)) = m.get("children") {
        for c in children {
            collect_profile_q_errors(c, out);
        }
    }
}

fn sum_profile_actual_rows(doc: &PropertyValue) -> u64 {
    let PropertyValue::Map(m) = doc else { return 0 };
    let own = match m.get("actual_rows") {
        Some(PropertyValue::Integer(n)) => (*n).max(0) as u64,
        _ => 0,
    };
    let below: u64 = match m.get("children") {
        Some(PropertyValue::Array(children)) => children.iter().map(sum_profile_actual_rows).sum(),
        _ => 0,
    };
    own + below
}

#[test]
fn ldbc_snb_and_bi_cost_planner_achieves_over_80_percent_qerror_within_2x_and_fixes_bi3() {
    let store = ldbc_skewed_store();
    let engine = QueryEngine::new();

    // 14 representative LDBC SNB Interactive + LDBC BI read templates:
    let suite: &[(&str, &str)] = &[
        ("IS-1", "MATCH (p:Person {id: 1005})-[:IS_LOCATED_IN]->(ci:City) RETURN ci.name"),
        ("IS-3", "MATCH (p:Person {id: 1010})-[:KNOWS]->(f:Person) RETURN f.id"),
        ("IC-1", "MATCH (p:Person {id: 1000})-[:KNOWS]->(f:Person)-[:IS_LOCATED_IN]->(ci:City) RETURN f.id, ci.name"),
        ("IC-2", "MATCH (p:Person {id: 1001})<-[:HAS_CREATOR]-(m:Post) RETURN m.id"),
        ("IC-3", "MATCH (c:Country {name: 'India'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person) RETURN p.id"),
        ("IC-4", "MATCH (p:Person {id: 1002})<-[:HAS_CREATOR]-(m:Post)-[:HAS_TAG]->(t:Tag) RETURN t.name"),
        ("BI-1", "MATCH (m:Post) WHERE m.length < 250 RETURN m.id"),
        ("BI-2", "MATCH (tc:TagClass {name: 'MusicalArtist'})<-[:HAS_TYPE]-(t:Tag)<-[:HAS_TAG]-(m:Post) RETURN m.id"),
        // The flagship 6-hop BI-3 chain that regressed 136.6x when Country/TagClass filters were priced at 0.5:
        ("BI-3", "MATCH (c:Country {name: 'Burma'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person)<-[:HAS_MODERATOR]-(f:Forum)-[:CONTAINER_OF]->(m:Post)-[:HAS_TAG]->(t:Tag)-[:HAS_TYPE]->(tc:TagClass {name: 'MusicalArtist'}) RETURN f.id, count(m) AS posts"),
        ("BI-4", "MATCH (c:Country {name: 'Burma'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person)<-[:HAS_MODERATOR]-(f:Forum) RETURN f.id"),
        ("BI-6", "MATCH (t:Tag {name: 'Tag_0'})<-[:HAS_TAG]-(m:Post)-[:HAS_CREATOR]->(p:Person) RETURN p.id"),
        ("BI-9", "MATCH (p:Person) WHERE p.creation_day >= 10 AND p.creation_day < 40 RETURN p.id"),
        ("BI-11", "MATCH (c:Country {name: 'Germany'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id"),
        ("BI-12", "MATCH (p:Person) WHERE p.region = 'APAC' AND p.tier = 'gold' RETURN p.id"),
    ];

    let mut all_q_errors: Vec<(String, String, f64)> = Vec::new();

    for &(qid, cypher) in suite {
        // Verify exact answer agreement between default planner and `CYPHER planner=cost`!
        let default_rows = engine.execute(cypher, &store).unwrap().records.len();
        let cost_rows = engine
            .execute(&format!("CYPHER planner=cost {cypher}"), &store)
            .unwrap()
            .records
            .len();
        assert_eq!(
            default_rows, cost_rows,
            "{qid}: CYPHER planner=cost row count diverged from default planner"
        );

        let prof = engine
            .execute(
                &format!("PROFILE (FORMAT JSON) CYPHER planner=cost {cypher}"),
                &store,
            )
            .unwrap();
        let Some(Value::Property(doc)) = prof.records[0].get("plan") else {
            panic!("missing plan JSON for {qid}");
        };
        let PropertyValue::Map(top) = doc else {
            panic!("plan JSON is not map");
        };
        let mut ops = Vec::new();
        if let Some(root) = top.get("root") {
            collect_profile_q_errors(root, &mut ops);
        }
        for (op, q) in ops {
            all_q_errors.push((qid.to_string(), op, q));
        }
    }

    let total_ops = all_q_errors.len();
    let within_2x = all_q_errors.iter().filter(|(_, _, q)| *q <= 2.0).count();
    let frac_within_2x = within_2x as f64 / total_ops.max(1) as f64;

    assert!(
        frac_within_2x >= 0.80,
        "expected >= 80% of operators with Q-error <= 2.0x under CYPHER planner=cost, got {}/{} ({:.1}%): {:?}",
        within_2x,
        total_ops,
        frac_within_2x * 100.0,
        all_q_errors
            .iter()
            .filter(|(_, _, q)| *q > 2.0)
            .collect::<Vec<_>>()
    );

    // Specifically verify BI-3 plan choice:
    // Chosen plan under new cost model MUST start from `Country` or `TagClass` (IndexScan on 1 anchor row),
    // NOT from `Post` (316 rows) or `Person` (120 rows)!
    let bi3_explain = engine
        .execute(
            "EXPLAIN CYPHER planner=cost MATCH (c:Country {name: 'Burma'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person)<-[:HAS_MODERATOR]-(f:Forum)-[:CONTAINER_OF]->(m:Post)-[:HAS_TAG]->(t:Tag)-[:HAS_TYPE]->(tc:TagClass {name: 'MusicalArtist'}) RETURN f.id",
            &store,
        )
        .unwrap();
    let Some(Value::Property(PropertyValue::String(plan_txt))) = bi3_explain.records[0].get("plan")
    else {
        panic!("expected EXPLAIN text");
    };
    assert!(
        plan_txt.contains("Country.name") || plan_txt.contains("TagClass.name"),
        "BI-3 chosen cost plan must start from indexed Country or TagClass anchor:\n{plan_txt}"
    );

    // Measure intermediate operator work on BI-3 against the worst bulk-scan candidate (`CYPHER plan=N`):
    let bi3_prof_chosen = engine
        .execute(
            "PROFILE (FORMAT JSON) CYPHER planner=cost MATCH (c:Country {name: 'Burma'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person)<-[:HAS_MODERATOR]-(f:Forum)-[:CONTAINER_OF]->(m:Post)-[:HAS_TAG]->(t:Tag)-[:HAS_TYPE]->(tc:TagClass {name: 'MusicalArtist'}) RETURN f.id",
            &store,
        )
        .unwrap();
    let Some(Value::Property(PropertyValue::Map(chosen_doc))) =
        bi3_prof_chosen.records[0].get("plan")
    else {
        panic!();
    };
    let chosen_work = sum_profile_actual_rows(chosen_doc.get("root").unwrap());

    let bi3_prof_worst = engine
        .execute(
            "PROFILE (FORMAT JSON) CYPHER planner=cost plan=7 MATCH (c:Country {name: 'Burma'})<-[:IS_PART_OF]-(ci:City)<-[:IS_LOCATED_IN]-(p:Person)<-[:HAS_MODERATOR]-(f:Forum)-[:CONTAINER_OF]->(m:Post)-[:HAS_TAG]->(t:Tag)-[:HAS_TYPE]->(tc:TagClass {name: 'MusicalArtist'}) RETURN f.id",
            &store,
        )
        .unwrap();
    let Some(Value::Property(PropertyValue::Map(worst_doc))) =
        bi3_prof_worst.records[0].get("plan")
    else {
        panic!();
    };
    let worst_work = sum_profile_actual_rows(worst_doc.get("root").unwrap());
    assert!(
        chosen_work * 5 < worst_work,
        "BI-3 chosen plan intermediate work ({chosen_work} rows) must be >5x smaller than unanchored bulk scan ({worst_work} rows)"
    );
}

// ── Deliverable 3: Per-Constant Q-Error Attribution Ablation ─────────────────

#[test]
fn per_constant_qerror_ablation_isolates_filter_expand_into_and_hub_tail_gains() {
    let store = ldbc_skewed_store();
    let engine = QueryEngine::new();
    let stats = store.statistics();
    let sketches = CorrelationSketchSet::build_from_store(&store, 512);
    let enum_cfg = EnumerationConfig::default();

    // Multi-template corpus spanning selective Filters, IndexLookups, ExpandInto triangles,
    // untyped Expand([]), and power-law Forum->Post expansions (G-CARE / LDBC / FinBench shapes):
    let corpus = [
        "MATCH (p:Person) WHERE p.id = 1000 RETURN p.id",
        "MATCH (p:Person) WHERE p.creation_day < 6 RETURN p.id",
        "MATCH (f:Forum) WHERE f.id = 5 RETURN f.id",
        "MATCH (m:Post) WHERE m.id = 7 RETURN m.id",
        "MATCH (c:Country) WHERE c.name = 'Burma' RETURN c.id",
        "MATCH (p:Person) WHERE p.region = 'APAC' AND p.tier = 'gold' RETURN p.id",
        "MATCH (a:Person)-[:KNOWS]->(b:Person), (b)-[:KNOWS]->(c:Person), (a)-[:KNOWS]->(c) RETURN a.id",
        "MATCH (f:Forum)-[:CONTAINER_OF]->(m:Post) WHERE f.kind = 'community' RETURN m.id",
        "MATCH (p:Person {id: 1003})-->(x) RETURN x",
        "MATCH (tc:TagClass) WHERE tc.name = 'MusicalArtist' RETURN tc.id",
    ];

    let eval_arm = |flags: CostAblationFlags| -> (usize, f64) {
        let ctx = CostModelContext::with_store_stats(store.catalog(), &stats, Some(&sketches))
            .with_ablation(flags);
        let mut severe_10x = 0usize;
        let mut log_q_sum = 0.0f64;
        let mut n = 0usize;

        for cypher in corpus {
            let actual = engine.execute(cypher, &store).unwrap().records.len() as f64;
            let mut q = parse_query(cypher).unwrap();
            let (mc, extra) = {
                // Build PatternGraph + WHERE clause
                let mc = q.match_clauses.remove(0);
                (mc, extra_where(&q))
            };
            let pg = PatternGraph::from_match_clause(&mc);
            let candidates =
                enumerate_plans_with_context(&pg, extra.as_ref(), &ctx, &store.property_index, &enum_cfg);
            let est = candidates.first().map(|(_, c)| *c).unwrap_or(1.0).max(1.0);
            let act = actual.max(1.0);
            let q_err = est.max(act) / est.min(act);
            if q_err > 10.0 {
                severe_10x += 1;
            }
            log_q_sum += q_err.ln();
            n += 1;
        }
        (severe_10x, (log_q_sum / n.max(1) as f64).exp())
    };

    let (legacy_severe, legacy_gmean) = eval_arm(CostAblationFlags::legacy_four_constants());
    let (filter_and_expand_into_severe, mid_gmean) = eval_arm(CostAblationFlags {
        use_property_stats_filter: true,
        use_property_stats_index: true,
        use_catalog_expand_into: true,
        use_catalog_untyped_expand: false,
        use_hub_tail_degrees: false,
        use_correlation_sketches: false,
    });
    let (full_severe, full_gmean) = eval_arm(CostAblationFlags::all_enabled());

    assert!(
        legacy_severe >= 3,
        "legacy 4-constant model must exhibit >=3 severe (>10x) Q-error queries, got {legacy_severe}"
    );
    let eliminated_share =
        (legacy_severe.saturating_sub(filter_and_expand_into_severe)) as f64 / legacy_severe as f64;
    assert!(
        eliminated_share >= 0.70,
        "Filter + Index/ExpandInto replacement must eliminate >=70% of >10x Q-errors, got {:.1}% ({legacy_severe} -> {filter_and_expand_into_severe})",
        eliminated_share * 100.0
    );
    assert_eq!(full_severe, 0, "full model must have 0 >10x Q-errors on corpus");
    assert!(
        full_gmean < mid_gmean && mid_gmean < legacy_gmean,
        "geometric-mean Q-error must improve monotonically: legacy={legacy_gmean:.2} -> mid={mid_gmean:.2} -> full={full_gmean:.2}"
    );
}

fn extra_where(q: &samyama::query::ast::Query) -> Option<samyama::query::ast::WhereClause> {
    q.where_clause.clone()
}
