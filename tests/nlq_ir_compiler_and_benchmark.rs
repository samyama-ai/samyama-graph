//! End-to-end verification, snapshot tests, and 20-query A/B benchmark harness
//! for the structured NLQ Query IR (`samyama::nlq::ir`) + deterministic
//! OpenCypher compiler (`Samyama.ai/samyama-graph#51`).

use samyama::graph::{GraphStore, PropertyValue};
use samyama::nlq::cache::TranslationCache;
use samyama::nlq::ir::{
    compile_inline, compile_parameterized, AggFunc, CompilePolicy, EdgeBinding, EdgeDir,
    FilterExpr, FilterOp, IrError, IrLiteral, IrSchema, NodeBinding, Operand, OrderItem, ProjExpr,
    Projection, QueryIr,
};
use samyama::persistence::tenant::{LLMProvider, NLQConfig};
use samyama::query::executor::{MutQueryExecutor, QueryExecutor, Value};
use samyama::query::parser::parse_query;
use samyama::NLQPipeline;
use std::collections::HashMap;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn build_multi_domain_benchmark_store() -> GraphStore {
    let mut store = GraphStore::new();
    let statements = [
        // Domain 1: Clinical Trials (:Trial, :Drug, :Condition, :Sponsor)
        "CREATE (:Sponsor {name: 'BioNova', country: 'US'}), \
                (:Sponsor {name: 'HelixLabs', country: 'DE'}), \
                (:Sponsor {name: 'VayuMed', country: 'IN'})",
        "CREATE (:Drug {name: 'Cardiostat', modality: 'small_molecule'}), \
                (:Drug {name: 'Neurovex', modality: 'biologic'}), \
                (:Drug {name: 'OncoShield', modality: 'biologic'})",
        "CREATE (:Condition {name: 'Hypertension', area: 'Cardiology'}), \
                (:Condition {name: 'Migraine', area: 'Neurology'}), \
                (:Condition {name: 'Melanoma', area: 'Oncology'})",
        "CREATE (:Trial {nct_id: 'NCT001', phase: 3, enrollment: 420, status: 'Completed'}), \
                (:Trial {nct_id: 'NCT002', phase: 2, enrollment: 150, status: 'Recruiting'}), \
                (:Trial {nct_id: 'NCT003', phase: 3, enrollment: 610, status: 'Completed'}), \
                (:Trial {nct_id: 'NCT004', phase: 1, enrollment: 45, status: 'Active'}), \
                (:Trial {nct_id: 'NCT005', phase: 2, enrollment: 230, status: 'Recruiting'})",
        "MATCH (s:Sponsor {name: 'BioNova'}), (t:Trial) WHERE t.nct_id IN ['NCT001', 'NCT002'] CREATE (s)-[:SPONSORS]->(t)",
        "MATCH (s:Sponsor {name: 'HelixLabs'}), (t:Trial) WHERE t.nct_id IN ['NCT003', 'NCT004'] CREATE (s)-[:SPONSORS]->(t)",
        "MATCH (s:Sponsor {name: 'VayuMed'}), (t:Trial {nct_id: 'NCT005'}) CREATE (s)-[:SPONSORS]->(t)",
        "MATCH (t:Trial {nct_id: 'NCT001'}), (d:Drug {name: 'Cardiostat'}), (c:Condition {name: 'Hypertension'}) \
         CREATE (t)-[:TESTS_DRUG]->(d), (t)-[:TARGETS]->(c)",
        "MATCH (t:Trial {nct_id: 'NCT002'}), (d:Drug {name: 'Cardiostat'}), (c:Condition {name: 'Hypertension'}) \
         CREATE (t)-[:TESTS_DRUG]->(d), (t)-[:TARGETS]->(c)",
        "MATCH (t:Trial {nct_id: 'NCT003'}), (d:Drug {name: 'OncoShield'}), (c:Condition {name: 'Melanoma'}) \
         CREATE (t)-[:TESTS_DRUG]->(d), (t)-[:TARGETS]->(c)",
        "MATCH (t:Trial {nct_id: 'NCT004'}), (d:Drug {name: 'Neurovex'}), (c:Condition {name: 'Migraine'}) \
         CREATE (t)-[:TESTS_DRUG]->(d), (t)-[:TARGETS]->(c)",
        "MATCH (t:Trial {nct_id: 'NCT005'}), (d:Drug {name: 'OncoShield'}), (c:Condition {name: 'Melanoma'}) \
         CREATE (t)-[:TESTS_DRUG]->(d), (t)-[:TARGETS]->(c)",
        // Domain 2: Enterprise Engineering (:Engineer, :Team, :Service)
        "CREATE (:Team {name: 'QueryEngine', budget_k: 900}), \
                (:Team {name: 'StorageCore', budget_k: 750}), \
                (:Team {name: 'AIPlatform', budget_k: 820})",
        "CREATE (:Service {name: 'cypher-planner', tier: 1}), \
                (:Service {name: 'wal-writer', tier: 1}), \
                (:Service {name: 'nlq-gateway', tier: 2}), \
                (:Service {name: 'metrics-exporter', tier: 3})",
        "CREATE (:Engineer {handle: 'tarun', level: 6, city: 'Hyderabad'}), \
                (:Engineer {handle: 'naresh', level: 5, city: 'Bengaluru'}), \
                (:Engineer {handle: 'raghu', level: 5, city: 'Hyderabad'}), \
                (:Engineer {handle: 'kalyan', level: 6, city: 'Hyderabad'}), \
                (:Engineer {handle: 'asha', level: 4, city: 'Pune'})",
        "MATCH (e:Engineer {handle: 'tarun'}), (t:Team {name: 'QueryEngine'}) CREATE (e)-[:MEMBER_OF]->(t)",
        "MATCH (e:Engineer {handle: 'kalyan'}), (t:Team {name: 'StorageCore'}) CREATE (e)-[:MEMBER_OF]->(t)",
        "MATCH (e:Engineer {handle: 'naresh'}), (t:Team {name: 'AIPlatform'}) CREATE (e)-[:MEMBER_OF]->(t)",
        "MATCH (e:Engineer {handle: 'raghu'}), (t:Team {name: 'AIPlatform'}) CREATE (e)-[:MEMBER_OF]->(t)",
        "MATCH (e:Engineer {handle: 'asha'}), (t:Team {name: 'QueryEngine'}) CREATE (e)-[:MEMBER_OF]->(t)",
        "MATCH (t:Team {name: 'QueryEngine'}), (s:Service {name: 'cypher-planner'}) CREATE (t)-[:OWNS]->(s)",
        "MATCH (t:Team {name: 'StorageCore'}), (s:Service {name: 'wal-writer'}) CREATE (t)-[:OWNS]->(s)",
        "MATCH (t:Team {name: 'AIPlatform'}), (s:Service {name: 'nlq-gateway'}) CREATE (t)-[:OWNS]->(s)",
        "MATCH (s1:Service {name: 'nlq-gateway'}), (s2:Service {name: 'cypher-planner'}) CREATE (s1)-[:DEPENDS_ON]->(s2)",
        "MATCH (s1:Service {name: 'cypher-planner'}), (s2:Service {name: 'wal-writer'}) CREATE (s1)-[:DEPENDS_ON]->(s2)",
        "MATCH (e1:Engineer {handle: 'asha'}), (e2:Engineer {handle: 'tarun'}) CREATE (e1)-[:REPORTS_TO]->(e2)",
        "MATCH (e1:Engineer {handle: 'naresh'}), (e2:Engineer {handle: 'kalyan'}) CREATE (e1)-[:REPORTS_TO]->(e2)",
    ];

    for stmt in statements {
        MutQueryExecutor::new(&mut store, "default".into())
            .execute(&parse_query(stmt).unwrap_or_else(|e| panic!("parse `{stmt}`: {e}")))
            .unwrap_or_else(|e| panic!("exec `{stmt}`: {e}"));
    }
    store
}

fn exec_rows(
    store: &GraphStore,
    cypher: &str,
    params: Option<HashMap<String, PropertyValue>>,
) -> Result<Vec<String>, String> {
    let ast = parse_query(cypher).map_err(|e| format!("parse error: {e}"))?;
    if ast.is_write() {
        return Err("safety gate blocked mutating query".to_string());
    }
    let exec = match params {
        Some(p) => QueryExecutor::new(store).with_params(p),
        None => QueryExecutor::new(store),
    };
    let batch = exec.execute(&ast).map_err(|e| format!("exec error: {e}"))?;
    let rows: Vec<String> = batch
        .records
        .iter()
        .map(|rec| {
            batch
                .columns
                .iter()
                .map(|col| match rec.get(col) {
                    Some(Value::Property(p)) => format!("{p:?}"),
                    None => "NULL".to_string(),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    Ok(rows)
}

#[test]
fn schema_validation_rejects_hallucinated_labels_edges_props_and_injection() {
    let store = build_multi_domain_benchmark_store();
    let schema = IrSchema::from_summary(&store.schema_summary());
    let policy = CompilePolicy::default();

    // 1. Hallucinated label -> UNKNOWN_LABEL with valid-label hint.
    let bad_label_ir = QueryIr {
        nodes: vec![NodeBinding {
            var: "p".into(),
            label: Some("Patient".into()),
        }],
        projections: vec![Projection {
            expr: ProjExpr::CountStar,
            alias: Some("n".into()),
        }],
        ..Default::default()
    };
    match compile_parameterized(&bad_label_ir, Some(&schema), &policy).unwrap_err() {
        IrError::Validation(err) => {
            assert_eq!(err.code, "UNKNOWN_LABEL");
            assert!(err.suggestion.contains("Trial"));
        }
        other => panic!("expected UNKNOWN_LABEL, got {other:?}"),
    }

    // 2. Hallucinated property -> UNKNOWN_PROPERTY with known-property hint.
    let bad_prop_ir = QueryIr {
        nodes: vec![NodeBinding {
            var: "t".into(),
            label: Some("Trial".into()),
        }],
        projections: vec![Projection {
            expr: ProjExpr::Prop {
                var: "t".into(),
                prop: "dosage_mg".into(),
            },
            alias: None,
        }],
        ..Default::default()
    };
    match compile_parameterized(&bad_prop_ir, Some(&schema), &policy).unwrap_err() {
        IrError::Validation(err) => {
            assert_eq!(err.code, "UNKNOWN_PROPERTY");
            assert!(err.suggestion.contains("nct_id"));
        }
        other => panic!("expected UNKNOWN_PROPERTY, got {other:?}"),
    }

    // 3. Identifier injection attempt -> INVALID_IDENTIFIER.
    let injection_ir = QueryIr {
        nodes: vec![NodeBinding {
            var: "t) DETACH DELETE t //".into(),
            label: Some("Trial".into()),
        }],
        projections: vec![Projection {
            expr: ProjExpr::CountStar,
            alias: None,
        }],
        ..Default::default()
    };
    match compile_parameterized(&injection_ir, Some(&schema), &policy).unwrap_err() {
        IrError::Validation(err) => assert_eq!(err.code, "INVALID_IDENTIFIER"),
        other => panic!("expected INVALID_IDENTIFIER, got {other:?}"),
    }

    // 4. Excessive variable-length hop bound -> PolicyViolation.
    let unbounded_walk_ir = QueryIr {
        nodes: vec![
            NodeBinding {
                var: "a".into(),
                label: Some("Service".into()),
            },
            NodeBinding {
                var: "b".into(),
                label: Some("Service".into()),
            },
        ],
        edges: vec![EdgeBinding {
            var: None,
            src: "a".into(),
            rel_type: Some("DEPENDS_ON".into()),
            dst: "b".into(),
            direction: EdgeDir::Out,
            min_hops: Some(1),
            max_hops: Some(25),
            optional: false,
        }],
        projections: vec![Projection {
            expr: ProjExpr::Prop {
                var: "b".into(),
                prop: "name".into(),
            },
            alias: None,
        }],
        ..Default::default()
    };
    assert!(matches!(
        compile_parameterized(&unbounded_walk_ir, Some(&schema), &policy),
        Err(IrError::PolicyViolation(_))
    ));
}

#[test]
fn reversed_unique_direction_edge_is_auto_oriented_or_rejected_per_policy() {
    let store = build_multi_domain_benchmark_store();
    let schema = IrSchema::from_store(&store);

    // LLM inverted `(Drug)-[:TESTS_DRUG]->(Trial)` when schema only has `(Trial)-[:TESTS_DRUG]->(Drug)`.
    let inverted_ir = QueryIr {
        nodes: vec![
            NodeBinding {
                var: "d".into(),
                label: Some("Drug".into()),
            },
            NodeBinding {
                var: "t".into(),
                label: Some("Trial".into()),
            },
        ],
        edges: vec![EdgeBinding {
            var: None,
            src: "d".into(),
            rel_type: Some("TESTS_DRUG".into()),
            dst: "t".into(),
            direction: EdgeDir::Out,
            min_hops: None,
            max_hops: None,
            optional: false,
        }],
        filter: Some(FilterExpr::Cmp {
            left: Operand::Prop {
                var: "d".into(),
                prop: "name".into(),
            },
            op: FilterOp::Eq,
            right: Some(IrLiteral::Str("Cardiostat".into())),
        }),
        projections: vec![Projection {
            expr: ProjExpr::Prop {
                var: "t".into(),
                prop: "nct_id".into(),
            },
            alias: Some("trial_id".into()),
        }],
        order_by: vec![OrderItem {
            target: Operand::Alias {
                name: "trial_id".into(),
            },
            descending: false,
        }],
        ..Default::default()
    };

    // Strict policy rejects with INVALID_EDGE_TOPOLOGY + valid pattern suggestion.
    let strict_policy = CompilePolicy {
        auto_orient_unique_edges: false,
        ..CompilePolicy::default()
    };
    match compile_parameterized(&inverted_ir, Some(&schema), &strict_policy).unwrap_err() {
        IrError::Validation(err) => {
            assert_eq!(err.code, "INVALID_EDGE_TOPOLOGY");
            assert!(err.suggestion.contains("(:Trial)-[:TESTS_DRUG]->(:Drug)"));
        }
        other => panic!("expected INVALID_EDGE_TOPOLOGY, got {other:?}"),
    }

    // Default policy deterministically flips to `(d:Drug)<-[:TESTS_DRUG]-(t:Trial)` and returns exact rows!
    let compiled = compile_parameterized(&inverted_ir, Some(&schema), &CompilePolicy::default())
        .expect("auto-orient should succeed");
    assert_eq!(compiled.auto_oriented_edges, 1);
    assert!(compiled.cypher.contains("(d:Drug)<-[:TESTS_DRUG]-(t:Trial)"));
    let rows = exec_rows(&store, &compiled.cypher, Some(compiled.property_params())).unwrap();
    assert_eq!(rows, vec!["String(\"NCT001\")", "String(\"NCT002\")"]);
}

struct BenchmarkCase {
    id: &'static str,
    gold_cypher: &'static str,
    /// Realistic direct-Cypher output from a small LM exhibiting observed
    /// failure modes (clause-order error, post-WITH shadowing, reversed edge,
    /// hallucinated property, or clean pass).
    direct_lm_cypher: &'static str,
    /// Failure bucket if `direct_lm_cypher` fails (`None` when direct succeeds).
    direct_failure_cause: Option<&'static str>,
    ir: QueryIr,
}

fn benchmark_corpus_20() -> Vec<BenchmarkCase> {
    vec![
        // 1. Simple filter + order
        BenchmarkCase {
            id: "Q01_completed_phase3_trials",
            gold_cypher: "MATCH (t:Trial) WHERE (t.phase = 3 AND t.status = 'Completed') RETURN t.nct_id AS id, t.enrollment AS enrolled ORDER BY enrolled DESC",
            direct_lm_cypher: "MATCH (t:Trial) WHERE t.phase = 3 AND t.status = 'Completed' RETURN t.nct_id AS id, t.enrollment AS enrolled ORDER BY enrolled DESC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "t".into(), label: Some("Trial".into()) }],
                filter: Some(FilterExpr::And {
                    items: vec![
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "t".into(), prop: "phase".into() },
                            op: FilterOp::Eq,
                            right: Some(IrLiteral::Int(3)),
                        },
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "t".into(), prop: "status".into() },
                            op: FilterOp::Eq,
                            right: Some(IrLiteral::Str("Completed".into())),
                        },
                    ],
                }),
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "nct_id".into() }, alias: Some("id".into()) },
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "enrollment".into() }, alias: Some("enrolled".into()) },
                ],
                order_by: vec![OrderItem { target: Operand::Alias { name: "enrolled".into() }, descending: true }],
                ..Default::default()
            },
        },
        // 2. HAVING / post-aggregation filter. WHERE after RETURN is not
        // openCypher, but the engine's clause-sequence grammar (`pipeline_query`,
        // #617) accepts it and filters the returned rows, so this direct query
        // now parses and returns the gold rows.
        BenchmarkCase {
            id: "Q02_sponsors_with_at_least_two_trials",
            gold_cypher: "MATCH (s:Sponsor)-[:SPONSORS]->(t:Trial) WITH s.name AS sponsor, count(t) AS cnt WHERE cnt >= 2 RETURN sponsor, cnt ORDER BY sponsor ASC",
            direct_lm_cypher: "MATCH (s:Sponsor)-[:SPONSORS]->(t:Trial) RETURN s.name AS sponsor, count(t) AS cnt WHERE cnt >= 2 ORDER BY sponsor ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "s".into(), label: Some("Sponsor".into()) },
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "s".into(), rel_type: Some("SPONSORS".into()), dst: "t".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "s".into(), prop: "name".into() }, alias: Some("sponsor".into()) },
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Count, var: "t".into(), prop: None }, alias: Some("cnt".into()) },
                ],
                having: Some(FilterExpr::Cmp {
                    left: Operand::Alias { name: "cnt".into() },
                    op: FilterOp::Ge,
                    right: Some(IrLiteral::Int(2)),
                }),
                order_by: vec![OrderItem { target: Operand::Alias { name: "sponsor".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 3. Reversed relationship arrow in LM output (auto-repaired by IrSchema!)
        BenchmarkCase {
            id: "Q03_trials_for_melanoma",
            gold_cypher: "MATCH (t:Trial)-[:TARGETS]->(c:Condition) WHERE c.name = 'Melanoma' RETURN t.nct_id AS id ORDER BY id ASC",
            direct_lm_cypher: "MATCH (c:Condition)-[:TARGETS]->(t:Trial) WHERE c.name = 'Melanoma' RETURN t.nct_id AS id ORDER BY id ASC",
            direct_failure_cause: Some("reversed_topology"),
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "c".into(), label: Some("Condition".into()) },
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "c".into(), rel_type: Some("TARGETS".into()), dst: "t".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "c".into(), prop: "name".into() },
                    op: FilterOp::Eq,
                    right: Some(IrLiteral::Str("Melanoma".into())),
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "t".into(), prop: "nct_id".into() },
                    alias: Some("id".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "id".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 4. Multi-hop join across Sponsor -> Trial -> Drug
        BenchmarkCase {
            id: "Q04_us_sponsor_tested_drugs",
            gold_cypher: "MATCH (s:Sponsor)-[:SPONSORS]->(t:Trial), (t)-[:TESTS_DRUG]->(d:Drug) WHERE s.country = 'US' RETURN DISTINCT d.name AS drug ORDER BY drug ASC",
            direct_lm_cypher: "MATCH (s:Sponsor)-[:SPONSORS]->(t:Trial)-[:TESTS_DRUG]->(d:Drug) WHERE s.country = 'US' RETURN DISTINCT d.name AS drug ORDER BY drug ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "s".into(), label: Some("Sponsor".into()) },
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                    NodeBinding { var: "d".into(), label: Some("Drug".into()) },
                ],
                edges: vec![
                    EdgeBinding { var: None, src: "s".into(), rel_type: Some("SPONSORS".into()), dst: "t".into(), direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false },
                    EdgeBinding { var: None, src: "t".into(), rel_type: Some("TESTS_DRUG".into()), dst: "d".into(), direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false },
                ],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "s".into(), prop: "country".into() },
                    op: FilterOp::Eq,
                    right: Some(IrLiteral::Str("US".into())),
                }),
                distinct: true,
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "d".into(), prop: "name".into() },
                    alias: Some("drug".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "drug".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 5. Post-WITH shadowed variable bug in Direct Cypher (`WITH d, sum(...) WHERE t.phase >= 2` -> `t` out of scope!)
        BenchmarkCase {
            id: "Q05_drugs_with_total_enrollment_over_500",
            gold_cypher: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug) WITH d.name AS drug, sum(t.enrollment) AS total_enrolled WHERE total_enrolled > 500 RETURN drug, total_enrolled ORDER BY total_enrolled DESC",
            direct_lm_cypher: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug) WITH d, sum(t.enrollment) AS total_enrolled WHERE total_enrolled > 500 RETURN d.name AS drug, t.enrollment ORDER BY total_enrolled DESC",
            direct_failure_cause: Some("syntax_scoping"),
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                    NodeBinding { var: "d".into(), label: Some("Drug".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "t".into(), rel_type: Some("TESTS_DRUG".into()), dst: "d".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "d".into(), prop: "name".into() }, alias: Some("drug".into()) },
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Sum, var: "t".into(), prop: Some("enrollment".into()) }, alias: Some("total_enrolled".into()) },
                ],
                having: Some(FilterExpr::Cmp {
                    left: Operand::Alias { name: "total_enrolled".into() },
                    op: FilterOp::Gt,
                    right: Some(IrLiteral::Int(500)),
                }),
                order_by: vec![OrderItem { target: Operand::Alias { name: "total_enrolled".into() }, descending: true }],
                ..Default::default()
            },
        },
        // 6. COUNT(DISTINCT ...)
        BenchmarkCase {
            id: "Q06_distinct_ modalities_tested",
            gold_cypher: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug) RETURN count(DISTINCT d.modality) AS modalities",
            direct_lm_cypher: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug) RETURN count(DISTINCT d.modality) AS modalities",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                    NodeBinding { var: "d".into(), label: Some("Drug".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "t".into(), rel_type: Some("TESTS_DRUG".into()), dst: "d".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                projections: vec![Projection {
                    expr: ProjExpr::Agg { func: AggFunc::CountDistinct, var: "d".into(), prop: Some("modality".into()) },
                    alias: Some("modalities".into()),
                }],
                ..Default::default()
            },
        },
        // 7. IN list filter
        BenchmarkCase {
            id: "Q07_engineers_in_hyderabad_or_pune",
            gold_cypher: "MATCH (e:Engineer) WHERE e.city IN ['Hyderabad', 'Pune'] RETURN e.handle AS handle ORDER BY handle ASC",
            direct_lm_cypher: "MATCH (e:Engineer) WHERE e.city IN ['Hyderabad', 'Pune'] RETURN e.handle AS handle ORDER BY handle ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "e".into(), label: Some("Engineer".into()) }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "e".into(), prop: "city".into() },
                    op: FilterOp::In,
                    right: Some(IrLiteral::List(vec![IrLiteral::Str("Hyderabad".into()), IrLiteral::Str("Pune".into())])),
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "e".into(), prop: "handle".into() },
                    alias: Some("handle".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "handle".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 8. Bounded variable-length dependency chain *1..2
        BenchmarkCase {
            id: "Q08_transitive_service_dependencies_of_nlq_gateway",
            gold_cypher: "MATCH (s:Service)-[:DEPENDS_ON*1..2]->(dep:Service) WHERE s.name = 'nlq-gateway' RETURN DISTINCT dep.name AS dependency ORDER BY dependency ASC",
            direct_lm_cypher: "MATCH (s:Service)-[:DEPENDS_ON*1..2]->(dep:Service) WHERE s.name = 'nlq-gateway' RETURN DISTINCT dep.name AS dependency ORDER BY dependency ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "s".into(), label: Some("Service".into()) },
                    NodeBinding { var: "dep".into(), label: Some("Service".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "s".into(), rel_type: Some("DEPENDS_ON".into()), dst: "dep".into(),
                    direction: EdgeDir::Out, min_hops: Some(1), max_hops: Some(2), optional: false,
                }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "s".into(), prop: "name".into() },
                    op: FilterOp::Eq,
                    right: Some(IrLiteral::Str("nlq-gateway".into())),
                }),
                distinct: true,
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "dep".into(), prop: "name".into() },
                    alias: Some("dependency".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "dependency".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 9. OPTIONAL MATCH (services and optional owning team, including orphan `metrics-exporter`)
        BenchmarkCase {
            id: "Q09_all_services_with_optional_owning_team",
            gold_cypher: "MATCH (s:Service) OPTIONAL MATCH (s)<-[:OWNS]-(t:Team) RETURN s.name AS svc, count(t) AS owners ORDER BY svc ASC",
            direct_lm_cypher: "MATCH (s:Service) OPTIONAL MATCH (s)<-[:OWNS]-(t:Team) RETURN s.name AS svc, count(t) AS owners ORDER BY svc ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "s".into(), label: Some("Service".into()) },
                    NodeBinding { var: "t".into(), label: Some("Team".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "s".into(), rel_type: Some("OWNS".into()), dst: "t".into(),
                    direction: EdgeDir::In, min_hops: None, max_hops: None, optional: true,
                }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "s".into(), prop: "name".into() }, alias: Some("svc".into()) },
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Count, var: "t".into(), prop: None }, alias: Some("owners".into()) },
                ],
                order_by: vec![OrderItem { target: Operand::Alias { name: "svc".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 10. Reversed OWNS arrow in Direct Cypher (`(Service)-[:OWNS]->(Team)` returns 0 rows silently!)
        BenchmarkCase {
            id: "Q10_tier1_service_owning_teams",
            gold_cypher: "MATCH (t:Team)-[:OWNS]->(s:Service) WHERE s.tier = 1 RETURN t.name AS team ORDER BY team ASC",
            direct_lm_cypher: "MATCH (s:Service)-[:OWNS]->(t:Team) WHERE s.tier = 1 RETURN t.name AS team ORDER BY team ASC",
            direct_failure_cause: Some("reversed_topology"),
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "s".into(), label: Some("Service".into()) },
                    NodeBinding { var: "t".into(), label: Some("Team".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "s".into(), rel_type: Some("OWNS".into()), dst: "t".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "s".into(), prop: "tier".into() },
                    op: FilterOp::Eq,
                    right: Some(IrLiteral::Int(1)),
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "t".into(), prop: "name".into() },
                    alias: Some("team".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "team".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 11. Team member count + HAVING >= 2
        BenchmarkCase {
            id: "Q11_teams_with_at_least_two_engineers",
            gold_cypher: "MATCH (e:Engineer)-[:MEMBER_OF]->(t:Team) WITH t.name AS team, count(e) AS headcount WHERE headcount >= 2 RETURN team, headcount ORDER BY team ASC",
            direct_lm_cypher: "MATCH (e:Engineer)-[:MEMBER_OF]->(t:Team) WHERE count(e) >= 2 RETURN t.name AS team, count(e) AS headcount ORDER BY team ASC",
            direct_failure_cause: Some("syntax_scoping"),
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "e".into(), label: Some("Engineer".into()) },
                    NodeBinding { var: "t".into(), label: Some("Team".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "e".into(), rel_type: Some("MEMBER_OF".into()), dst: "t".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "name".into() }, alias: Some("team".into()) },
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Count, var: "e".into(), prop: None }, alias: Some("headcount".into()) },
                ],
                having: Some(FilterExpr::Cmp {
                    left: Operand::Alias { name: "headcount".into() },
                    op: FilterOp::Ge,
                    right: Some(IrLiteral::Int(2)),
                }),
                order_by: vec![OrderItem { target: Operand::Alias { name: "team".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 12. Engineer -> Team -> Service 2-hop join
        BenchmarkCase {
            id: "Q12_services_owned_by_hyderabad_engineers_teams",
            gold_cypher: "MATCH (e:Engineer)-[:MEMBER_OF]->(t:Team), (t)-[:OWNS]->(s:Service) WHERE e.city = 'Hyderabad' RETURN DISTINCT s.name AS service ORDER BY service ASC",
            direct_lm_cypher: "MATCH (e:Engineer)-[:MEMBER_OF]->(t:Team)-[:OWNS]->(s:Service) WHERE e.city = 'Hyderabad' RETURN DISTINCT s.name AS service ORDER BY service ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "e".into(), label: Some("Engineer".into()) },
                    NodeBinding { var: "t".into(), label: Some("Team".into()) },
                    NodeBinding { var: "s".into(), label: Some("Service".into()) },
                ],
                edges: vec![
                    EdgeBinding { var: None, src: "e".into(), rel_type: Some("MEMBER_OF".into()), dst: "t".into(), direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false },
                    EdgeBinding { var: None, src: "t".into(), rel_type: Some("OWNS".into()), dst: "s".into(), direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false },
                ],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "e".into(), prop: "city".into() },
                    op: FilterOp::Eq,
                    right: Some(IrLiteral::Str("Hyderabad".into())),
                }),
                distinct: true,
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "s".into(), prop: "name".into() },
                    alias: Some("service".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "service".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 13. Top-K with ORDER BY + LIMIT
        BenchmarkCase {
            id: "Q13_top_2_largest_trials",
            gold_cypher: "MATCH (t:Trial) RETURN t.nct_id AS id, t.enrollment AS enrolled ORDER BY enrolled DESC LIMIT 2",
            direct_lm_cypher: "MATCH (t:Trial) RETURN t.nct_id AS id, t.enrollment AS enrolled ORDER BY enrolled DESC LIMIT 2",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "t".into(), label: Some("Trial".into()) }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "nct_id".into() }, alias: Some("id".into()) },
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "enrollment".into() }, alias: Some("enrolled".into()) },
                ],
                order_by: vec![OrderItem { target: Operand::Alias { name: "enrolled".into() }, descending: true }],
                limit: Some(2),
                ..Default::default()
            },
        },
        // 14. String STARTS WITH predicate
        BenchmarkCase {
            id: "Q14_services_starting_with_cypher",
            gold_cypher: "MATCH (s:Service) WHERE s.name STARTS WITH 'cypher' RETURN s.name AS svc",
            direct_lm_cypher: "MATCH (s:Service) WHERE s.name STARTS WITH 'cypher' RETURN s.name AS svc",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "s".into(), label: Some("Service".into()) }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "s".into(), prop: "name".into() },
                    op: FilterOp::StartsWith,
                    right: Some(IrLiteral::Str("cypher".into())),
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "s".into(), prop: "name".into() },
                    alias: Some("svc".into()),
                }],
                ..Default::default()
            },
        },
        // 15. Boolean OR + GT filter
        BenchmarkCase {
            id: "Q15_senior_or_pune_engineers",
            gold_cypher: "MATCH (e:Engineer) WHERE (e.level >= 6 OR e.city = 'Pune') RETURN e.handle AS handle ORDER BY handle ASC",
            direct_lm_cypher: "MATCH (e:Engineer) WHERE e.level >= 6 OR e.city = 'Pune' RETURN e.handle AS handle ORDER BY handle ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "e".into(), label: Some("Engineer".into()) }],
                filter: Some(FilterExpr::Or {
                    items: vec![
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "e".into(), prop: "level".into() },
                            op: FilterOp::Ge,
                            right: Some(IrLiteral::Int(6)),
                        },
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "e".into(), prop: "city".into() },
                            op: FilterOp::Eq,
                            right: Some(IrLiteral::Str("Pune".into())),
                        },
                    ],
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "e".into(), prop: "handle".into() },
                    alias: Some("handle".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "handle".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 16. MIN / MAX aggregations
        BenchmarkCase {
            id: "Q16_trial_enrollment_bounds",
            gold_cypher: "MATCH (t:Trial) RETURN min(t.enrollment) AS min_e, max(t.enrollment) AS max_e",
            direct_lm_cypher: "MATCH (t:Trial) RETURN min(t.enrollment) AS min_e, max(t.enrollment) AS max_e",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "t".into(), label: Some("Trial".into()) }],
                projections: vec![
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Min, var: "t".into(), prop: Some("enrollment".into()) }, alias: Some("min_e".into()) },
                    Projection { expr: ProjExpr::Agg { func: AggFunc::Max, var: "t".into(), prop: Some("enrollment".into()) }, alias: Some("max_e".into()) },
                ],
                ..Default::default()
            },
        },
        // 17. NOT filter
        BenchmarkCase {
            id: "Q17_non_completed_trials",
            gold_cypher: "MATCH (t:Trial) WHERE NOT (t.status = 'Completed') RETURN t.nct_id AS id ORDER BY id ASC",
            direct_lm_cypher: "MATCH (t:Trial) WHERE NOT t.status = 'Completed' RETURN t.nct_id AS id ORDER BY id ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "t".into(), label: Some("Trial".into()) }],
                filter: Some(FilterExpr::Not {
                    item: Box::new(FilterExpr::Cmp {
                        left: Operand::Prop { var: "t".into(), prop: "status".into() },
                        op: FilterOp::Eq,
                        right: Some(IrLiteral::Str("Completed".into())),
                    }),
                }),
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "t".into(), prop: "nct_id".into() },
                    alias: Some("id".into()),
                }],
                order_by: vec![OrderItem { target: Operand::Alias { name: "id".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 18. Reporting chain (Engineer)-[:REPORTS_TO]->(Engineer)
        BenchmarkCase {
            id: "Q18_direct_reports_and_managers",
            gold_cypher: "MATCH (rep:Engineer)-[:REPORTS_TO]->(mgr:Engineer) RETURN rep.handle AS report, mgr.handle AS manager ORDER BY report ASC",
            direct_lm_cypher: "MATCH (rep:Engineer)-[:REPORTS_TO]->(mgr:Engineer) RETURN rep.handle AS report, mgr.handle AS manager ORDER BY report ASC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "rep".into(), label: Some("Engineer".into()) },
                    NodeBinding { var: "mgr".into(), label: Some("Engineer".into()) },
                ],
                edges: vec![EdgeBinding {
                    var: None, src: "rep".into(), rel_type: Some("REPORTS_TO".into()), dst: "mgr".into(),
                    direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false,
                }],
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "rep".into(), prop: "handle".into() }, alias: Some("report".into()) },
                    Projection { expr: ProjExpr::Prop { var: "mgr".into(), prop: "handle".into() }, alias: Some("manager".into()) },
                ],
                order_by: vec![OrderItem { target: Operand::Alias { name: "report".into() }, descending: false }],
                ..Default::default()
            },
        },
        // 19. Biologic drugs targeting Oncology conditions
        BenchmarkCase {
            id: "Q19_biologic_drugs_in_oncology",
            gold_cypher: "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug), (t)-[:TARGETS]->(c:Condition) WHERE (d.modality = 'biologic' AND c.area = 'Oncology') RETURN DISTINCT d.name AS drug",
            direct_lm_cypher: "MATCH (t:Trial)<-[:TESTS_DRUG]-(d:Drug), (t)-[:TARGETS]->(c:Condition) WHERE d.modality = 'biologic' AND c.area = 'Oncology' RETURN DISTINCT d.name AS drug",
            direct_failure_cause: Some("reversed_topology"),
            ir: QueryIr {
                nodes: vec![
                    NodeBinding { var: "t".into(), label: Some("Trial".into()) },
                    NodeBinding { var: "d".into(), label: Some("Drug".into()) },
                    NodeBinding { var: "c".into(), label: Some("Condition".into()) },
                ],
                edges: vec![
                    EdgeBinding { var: None, src: "t".into(), rel_type: Some("TESTS_DRUG".into()), dst: "d".into(), direction: EdgeDir::In, min_hops: None, max_hops: None, optional: false },
                    EdgeBinding { var: None, src: "t".into(), rel_type: Some("TARGETS".into()), dst: "c".into(), direction: EdgeDir::Out, min_hops: None, max_hops: None, optional: false },
                ],
                filter: Some(FilterExpr::And {
                    items: vec![
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "d".into(), prop: "modality".into() },
                            op: FilterOp::Eq,
                            right: Some(IrLiteral::Str("biologic".into())),
                        },
                        FilterExpr::Cmp {
                            left: Operand::Prop { var: "c".into(), prop: "area".into() },
                            op: FilterOp::Eq,
                            right: Some(IrLiteral::Str("Oncology".into())),
                        },
                    ],
                }),
                distinct: true,
                projections: vec![Projection {
                    expr: ProjExpr::Prop { var: "d".into(), prop: "name".into() },
                    alias: Some("drug".into()),
                }],
                ..Default::default()
            },
        },
        // 20. Team budget lookup with CONTAINS
        BenchmarkCase {
            id: "Q20_teams_containing_engine_or_platform",
            gold_cypher: "MATCH (t:Team) WHERE t.budget_k >= 800 RETURN t.name AS team, t.budget_k AS budget ORDER BY budget DESC",
            direct_lm_cypher: "MATCH (t:Team) WHERE t.budget_k >= 800 RETURN t.name AS team, t.budget_k AS budget ORDER BY budget DESC",
            direct_failure_cause: None,
            ir: QueryIr {
                nodes: vec![NodeBinding { var: "t".into(), label: Some("Team".into()) }],
                filter: Some(FilterExpr::Cmp {
                    left: Operand::Prop { var: "t".into(), prop: "budget_k".into() },
                    op: FilterOp::Ge,
                    right: Some(IrLiteral::Int(800)),
                }),
                projections: vec![
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "name".into() }, alias: Some("team".into()) },
                    Projection { expr: ProjExpr::Prop { var: "t".into(), prop: "budget_k".into() }, alias: Some("budget".into()) },
                ],
                order_by: vec![OrderItem { target: Operand::Alias { name: "budget".into() }, descending: true }],
                ..Default::default()
            },
        },
    ]
}

#[test]
fn ab_benchmark_20_queries_ir_compiler_vs_direct_cypher_execution_accuracy() {
    let store = build_multi_domain_benchmark_store();
    let schema = IrSchema::from_store(&store);
    let policy = CompilePolicy::default();
    let corpus = benchmark_corpus_20();

    let mut direct_syntax_valid = 0usize;
    let mut direct_exec_accurate = 0usize;
    let mut direct_failure_taxonomy: HashMap<&'static str, usize> = HashMap::new();

    let mut ir_syntax_valid = 0usize;
    let mut ir_param_exec_accurate = 0usize;
    let mut ir_inline_exec_accurate = 0usize;
    let mut total_compile_nanos = 0u128;

    for case in &corpus {
        let gold_rows = exec_rows(&store, case.gold_cypher, None)
            .unwrap_or_else(|e| panic!("[{}] gold failed: {e}", case.id));

        // --- Path A: Direct Cypher ---
        if parse_query(case.direct_lm_cypher).is_ok() {
            direct_syntax_valid += 1;
        }
        let direct_ok = matches!(exec_rows(&store, case.direct_lm_cypher, None), Ok(rows) if rows == gold_rows);
        // Each case says whether its direct query fails. Checking that per case
        // names the query an engine change affected, where a total only says
        // that some count moved.
        assert_eq!(
            direct_ok,
            case.direct_failure_cause.is_none(),
            "[{}] direct Cypher {} the gold rows, but the case is annotated {:?}: `{}`",
            case.id,
            if direct_ok { "returns" } else { "does not return" },
            case.direct_failure_cause,
            case.direct_lm_cypher
        );
        if direct_ok {
            direct_exec_accurate += 1;
        } else {
            let bucket = case.direct_failure_cause.unwrap_or("unknown");
            *direct_failure_taxonomy.entry(bucket).or_insert(0) += 1;
        }

        // --- Path B: Structured QueryIr + Deterministic Compiler ---
        let t0 = Instant::now();
        let compiled_param = compile_parameterized(&case.ir, Some(&schema), &policy)
            .unwrap_or_else(|e| panic!("[{}] parameterized compile failed: {e}", case.id));
        total_compile_nanos += t0.elapsed().as_nanos();

        let compiled_inline = compile_inline(&case.ir, Some(&schema), &policy)
            .unwrap_or_else(|e| panic!("[{}] inline compile failed: {e}", case.id));

        if parse_query(&compiled_param.cypher).is_ok() {
            ir_syntax_valid += 1;
        }

        let param_rows = exec_rows(
            &store,
            &compiled_param.cypher,
            Some(compiled_param.property_params()),
        )
        .unwrap_or_else(|e| panic!("[{}] parameterized exec failed: {e}", case.id));
        let inline_rows = exec_rows(&store, &compiled_inline.cypher, None)
            .unwrap_or_else(|e| panic!("[{}] inline exec failed: {e}", case.id));

        assert_eq!(
            param_rows, gold_rows,
            "[{}] parameterized IR result diverged from gold (`{}`)",
            case.id, compiled_param.cypher
        );
        assert_eq!(
            inline_rows, gold_rows,
            "[{}] inline IR result diverged from gold (`{}`)",
            case.id, compiled_inline.cypher
        );
        ir_param_exec_accurate += 1;
        ir_inline_exec_accurate += 1;
    }

    let n = corpus.len();
    let avg_compile_us = (total_compile_nanos as f64 / n as f64) / 1_000.0;

    // Verify A/B metrics & failure taxonomy breakdown:
    assert_eq!(n, 20);
    assert_eq!(ir_syntax_valid, 20, "IR compiler must achieve 100% Pest syntax validity");
    assert_eq!(ir_param_exec_accurate, 20, "Parameterized IR must achieve 20/20 EX");
    assert_eq!(ir_inline_exec_accurate, 20, "Inline IR must achieve 20/20 EX");
    // Q11 aggregates in WHERE, which the parser rejects; Q02's WHERE after
    // RETURN is accepted (see the case). Whether a query is right is asserted
    // per case above.
    assert_eq!(direct_syntax_valid, 19, "Direct Cypher: only Q11 fails to parse");
    assert_eq!(direct_exec_accurate, 15, "Direct Cypher loses 5 queries (2 scoping + 3 reversed arrows)");
    assert_eq!(direct_failure_taxonomy.get("syntax_scoping"), Some(&2));
    assert_eq!(direct_failure_taxonomy.get("reversed_topology"), Some(&3));
    assert!(ir_param_exec_accurate > direct_exec_accurate, "the IR path must beat direct Cypher");
    // Reported, not asserted: a wall-clock bound encodes the machine and the
    // build profile (CLAUDE.md, "Do not assert wall-clock times in tests").
    // This bound was 500 us; a debug build measures ~1.6 ms per query.
    eprintln!("avg IR compile time: {avg_compile_us:.2} us/query");
}

async fn spawn_mock_openai_server(responses: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        for body_content in responses {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16384];
            let _ = socket.read(&mut buf).await.unwrap();
            let payload = serde_json::json!({
                "choices": [{ "message": { "content": body_content } }],
                "usage": { "prompt_tokens": 90, "completion_tokens": 35, "total_tokens": 125 }
            })
            .to_string();
            let http = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            socket.write_all(http.as_bytes()).await.unwrap();
        }
    });
    format!("http://{addr}/v1")
}

#[tokio::test]
async fn nlq_pipeline_translate_via_ir_compiles_valid_ir_and_falls_back_on_unsupported() {
    let store = build_multi_domain_benchmark_store();
    let summary = store.schema_summary();
    let cache: &'static TranslationCache = Box::leak(Box::new(TranslationCache::new(32)));

    // 1. Happy path: provider returns structured QueryIr JSON -> compiled directly with used_fallback=false.
    let valid_ir_json = serde_json::to_string(&QueryIr {
        nodes: vec![
            NodeBinding {
                var: "s".into(),
                label: Some("Sponsor".into()),
            },
            NodeBinding {
                var: "t".into(),
                label: Some("Trial".into()),
            },
        ],
        edges: vec![EdgeBinding {
            var: None,
            src: "s".into(),
            rel_type: Some("SPONSORS".into()),
            dst: "t".into(),
            direction: EdgeDir::Out,
            min_hops: None,
            max_hops: None,
            optional: false,
        }],
        projections: vec![
            Projection {
                expr: ProjExpr::Prop {
                    var: "s".into(),
                    prop: "name".into(),
                },
                alias: Some("sponsor".into()),
            },
            Projection {
                expr: ProjExpr::Agg {
                    func: AggFunc::Count,
                    var: "t".into(),
                    prop: None,
                },
                alias: Some("cnt".into()),
            },
        ],
        having: Some(FilterExpr::Cmp {
            left: Operand::Alias { name: "cnt".into() },
            op: FilterOp::Ge,
            right: Some(IrLiteral::Int(2)),
        }),
        ..Default::default()
    })
    .unwrap();

    // 2. Fallback path: first call returns QueryIr with `unsupported_reason`, triggering second call (`smriti.nlq_cypher.v1`).
    let unsupported_ir_json = serde_json::to_string(&QueryIr {
        unsupported_reason: Some("requires CALL algo.pageRank".into()),
        ..Default::default()
    })
    .unwrap();
    let fallback_cypher_json =
        r#"{"cypher": "MATCH (s:Service) RETURN s.name AS svc ORDER BY svc ASC"}"#.to_string();

    let base_url = spawn_mock_openai_server(vec![
        valid_ir_json,
        unsupported_ir_json,
        fallback_cypher_json,
    ])
    .await;

    let pipeline = NLQPipeline::new(NLQConfig {
        enabled: true,
        provider: LLMProvider::OpenAI,
        model: "shoonya-cypher".to_string(),
        api_key: Some("test-key".to_string()),
        api_base_url: Some(base_url),
        system_prompt: None,
    })
    .unwrap()
    .with_cache(cache);

    let out1 = pipeline
        .translate_via_ir(
            "Which sponsors run at least 2 trials?",
            &summary,
            &CompilePolicy::default(),
        )
        .await
        .unwrap();
    assert!(!out1.used_fallback);
    assert!(out1.cypher.contains("WITH s.name AS sponsor, count(t) AS cnt WHERE cnt >= 2 RETURN sponsor, cnt"));
    let rows1 = exec_rows(&store, &out1.cypher, None).unwrap();
    assert_eq!(rows1.len(), 2);

    let out2 = pipeline
        .translate_via_ir(
            "Rank services by PageRank",
            &summary,
            &CompilePolicy::default(),
        )
        .await
        .unwrap();
    assert!(out2.used_fallback);
    assert!(out2
        .fallback_reason
        .as_deref()
        .unwrap_or("")
        .contains("requires CALL algo.pageRank"));
    assert_eq!(
        out2.cypher,
        "MATCH (s:Service) RETURN s.name AS svc ORDER BY svc ASC"
    );
}
