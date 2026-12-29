//! Mechanism tests for the execution-trace repair and monotonic loop code (#2588):
//! 1. `RepairWitness` names the collapsing operator on a fixed set of plan shapes.
//! 2. The repair loop passes the witness to the model, enforces its constraints and
//!    skips the model when the witness says the empty answer is correct.
//! 3. The subgraph-coverage loop terminates and bounds its fan-out (`proptest`).
//!
//! The model here is a script that returns the right query when the prompt holds the
//! expected hint. These tests show the plumbing works. They do not measure how much
//! repair helps a real model.

use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use proptest::prelude::*;
use serde_json::{json, Value as JsonValue};
use tokio::sync::RwLock;

use samyama::agent::tools::CypherTool;
use samyama::agent::{
    detect_monotonicity_violation, AgentError, AgentResult, MonotonicLoopConfig,
    MonotonicLoopOutcome, MonotonicStepProposal,
    PlanExecutor, SubgraphCoverage, TerminationReason, Tool, ToolCall, ToolPlan,
};
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::nlq::cache::TranslationCache;
use samyama::nlq::repair::{candidate_violates_witness, TraceRepairConfig};
use samyama::nlq::NLQPipeline;
use samyama::persistence::tenant::{LLMProvider, NLQConfig};
use samyama::persistence::PersistedWriter;
use samyama::query::executor::profile::{EmptyClassification, WitnessKind};
use samyama::query::executor::Value;
use samyama::query::{parse_query, QueryEngine};

// ── Biomedical / Clinical Trial Knowledge Graph Fixture ─────────────────────

fn bio_clinical_store() -> GraphStore {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();
    let setup = [
        // Drugs
        "CREATE (:Drug {id: 'DRUG:1', name: 'Metformin Hydrochloride', curie: 'CHEBI:6801', class: 'biguanide'})",
        "CREATE (:Drug {id: 'DRUG:2', name: 'Semaglutide', curie: 'CHEBI:167554', class: 'glp1_agonist'})",
        "CREATE (:Drug {id: 'DRUG:3', name: 'Imatinib Mesylate', curie: 'CHEBI:45783', class: 'tki'})",
        // Targets / Genes
        "CREATE (:Gene {id: 'GENE:1', symbol: 'PRKAA1', name: 'AMPK alpha-1'})",
        "CREATE (:Gene {id: 'GENE:2', symbol: 'GLP1R', name: 'Glucagon-like peptide 1 receptor'})",
        "CREATE (:Gene {id: 'GENE:3', symbol: 'ABL1', name: 'ABL proto-oncogene 1'})",
        // Pathways
        "CREATE (:Pathway {id: 'PATH:1', name: 'AMPK Signaling Pathway'})",
        "CREATE (:Pathway {id: 'PATH:2', name: 'Incretin Hormone Signaling'})",
        "CREATE (:Pathway {id: 'PATH:3', name: 'BCR-ABL Tyrosine Kinase Cascade'})",
        // Diseases
        "CREATE (:Disease {id: 'DIS:1', name: 'Type 2 Diabetes Mellitus', curie: 'DOID:9352', synonyms: ['adult-onset diabetes', 'T2DM']})",
        "CREATE (:Disease {id: 'DIS:2', name: 'Chronic Myeloid Leukemia', curie: 'DOID:8552', synonyms: ['CML']})",
        // Trials & Countries
        "CREATE (:Country {code: 'IN', name: 'India'})",
        "CREATE (:Country {code: 'DE', name: 'Germany'})",
        "CREATE (:Trial {nct_id: 'NCT001', phase: 3, status: 'COMPLETED'})",
        "CREATE (:Trial {nct_id: 'NCT002', phase: 2, status: 'RECRUITING'})",
        // Directed Edges:
        // (:Drug)-[:TREATS]->(:Disease)
        "MATCH (dr:Drug {id: 'DRUG:1'}), (di:Disease {id: 'DIS:1'}) CREATE (dr)-[:TREATS]->(di)",
        "MATCH (dr:Drug {id: 'DRUG:2'}), (di:Disease {id: 'DIS:1'}) CREATE (dr)-[:TREATS]->(di)",
        "MATCH (dr:Drug {id: 'DRUG:3'}), (di:Disease {id: 'DIS:2'}) CREATE (dr)-[:TREATS]->(di)",
        // (:Drug)-[:TARGETS]->(:Gene)-[:PARTICIPATES_IN]->(:Pathway)-[:ASSOCIATED_WITH]->(:Disease)
        "MATCH (dr:Drug {id: 'DRUG:1'}), (g:Gene {id: 'GENE:1'}) CREATE (dr)-[:TARGETS]->(g)",
        "MATCH (dr:Drug {id: 'DRUG:2'}), (g:Gene {id: 'GENE:2'}) CREATE (dr)-[:TARGETS]->(g)",
        "MATCH (dr:Drug {id: 'DRUG:3'}), (g:Gene {id: 'GENE:3'}) CREATE (dr)-[:TARGETS]->(g)",
        "MATCH (g:Gene {id: 'GENE:1'}), (p:Pathway {id: 'PATH:1'}) CREATE (g)-[:PARTICIPATES_IN]->(p)",
        "MATCH (g:Gene {id: 'GENE:2'}), (p:Pathway {id: 'PATH:2'}) CREATE (g)-[:PARTICIPATES_IN]->(p)",
        "MATCH (g:Gene {id: 'GENE:3'}), (p:Pathway {id: 'PATH:3'}) CREATE (g)-[:PARTICIPATES_IN]->(p)",
        "MATCH (p:Pathway {id: 'PATH:1'}), (di:Disease {id: 'DIS:1'}) CREATE (p)-[:ASSOCIATED_WITH]->(di)",
        "MATCH (p:Pathway {id: 'PATH:2'}), (di:Disease {id: 'DIS:1'}) CREATE (p)-[:ASSOCIATED_WITH]->(di)",
        "MATCH (p:Pathway {id: 'PATH:3'}), (di:Disease {id: 'DIS:2'}) CREATE (p)-[:ASSOCIATED_WITH]->(di)",
        // (:Trial)-[:STUDIES]->(:Disease), (:Trial)-[:TESTS_INTERVENTION]->(:Drug), (:Trial)-[:CONDUCTED_IN]->(:Country)
        "MATCH (t:Trial {nct_id: 'NCT001'}), (di:Disease {id: 'DIS:1'}), (dr:Drug {id: 'DRUG:1'}), (c:Country {code: 'IN'}) \
         CREATE (t)-[:STUDIES]->(di), (t)-[:TESTS_INTERVENTION]->(dr), (t)-[:CONDUCTED_IN]->(c)",
        "MATCH (t:Trial {nct_id: 'NCT002'}), (di:Disease {id: 'DIS:2'}), (dr:Drug {id: 'DRUG:3'}), (c:Country {code: 'DE'}) \
         CREATE (t)-[:STUDIES]->(di), (t)-[:TESTS_INTERVENTION]->(dr), (t)-[:CONDUCTED_IN]->(c)",
    ];
    for q in setup {
        engine
            .execute_mut(q, &mut store, "default")
            .unwrap_or_else(|e| panic!("setup query failed `{q}`: {e}"));
    }
    store
}

// ── Zero-row cliff attribution ──────────────────────────────────────────────

#[test]
fn zero_row_witness_names_the_collapsing_operator_for_each_plan_shape_in_the_corpus() {
    let store = bio_clinical_store();
    let engine = QueryEngine::new();

    // (query, expected_cliff_kind, expected_operator_substring, expected_recoverable)
    let corpus: &[(&str, &str, &str, bool)] = &[
        // 1. Leaf scan collapse on misspelled label (:Drugs instead of :Drug)
        (
            "MATCH (d:Drugs) RETURN d.name",
            "leaf",
            "NodeScan",
            true,
        ),
        // 2. Scan/filter collapse on lowercase substring ('metformin' vs 'Metformin Hydrochloride')
        (
            "MATCH (d:Drug) WHERE d.name = 'metformin' RETURN d.name",
            "any",
            "Scan",
            true,
        ),
        // 3. Interior Expand collapse on reversed edge orientation (:Disease)-[:TREATS]->(:Drug)
        (
            "MATCH (di:Disease)-[:TREATS]->(dr:Drug) RETURN dr.name",
            "cliff",
            "Expand",
            true,
        ),
        // 4. Multi-hop 2nd-hop Expand collapse: 1st hop (:Drug)-[:TARGETS]->(:Gene) > 0 rows,
        //    2nd hop (:Gene)<-[:PARTICIPATES_IN]-(:Pathway) collapses to 0 rows!
        (
            "MATCH (dr:Drug)-[:TARGETS]->(g:Gene)<-[:PARTICIPATES_IN]-(p:Pathway) RETURN p.name",
            "cliff",
            "Expand",
            true,
        ),
        // 5. Direct 1-hop edge between Country and Disease where 2-hop Trial bridge exists
        (
            "MATCH (c:Country)-[:STUDIES]->(di:Disease) RETURN di.name",
            "cliff",
            "Expand",
            true,
        ),
        // 6. Post-expansion Filter collapse (upstream Expand > 0 rows, downstream Filter = 0)
        //    True `correct_empty`: phase 99 does not exist on any Trial!
        (
            "MATCH (t:Trial)-[:STUDIES]->(di:Disease) WHERE t.phase = 99 RETURN t.nct_id",
            "any",
            "",
            false,
        ),
        // 7. True `correct_empty`: valid schema & orientation, non-existent disease 'Martian Fever'
        (
            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.name = 'Martian Fever' RETURN dr.name",
            "any",
            "",
            false,
        ),
    ];

    for &(cypher, expected_kind, expected_op_sub, expected_recoverable) in corpus {
        // Check 1: Single-pass `execute_with_repair_witness`
        let (batch, witness_opt) = engine
            .execute_with_repair_witness(cypher, &store)
            .unwrap_or_else(|(e, _)| panic!("query `{cypher}` failed: {e}"));
        assert!(batch.records.is_empty(), "expected 0 rows for `{cypher}`");
        let witness = witness_opt
            .unwrap_or_else(|| panic!("missing RepairWitness on 0-row query `{cypher}`"));

        if expected_kind == "leaf" {
            assert_eq!(witness.kind, WitnessKind::ZeroRowLeaf, "`{cypher}`: {witness:?}");
        } else if expected_kind == "cliff" {
            assert_eq!(witness.kind, WitnessKind::ZeroRowCliff, "`{cypher}`: {witness:?}");
            assert!(
                witness.child_rows.iter().all(|(_, r)| *r > 0),
                "interior cliff must have strictly positive child rows for `{cypher}`: {witness:?}"
            );
        }
        if !expected_op_sub.is_empty() {
            assert!(
                witness.cliff_operator.contains(expected_op_sub),
                "expected cliff operator containing `{expected_op_sub}`, got `{}` for `{cypher}`",
                witness.cliff_operator
            );
        }
        assert_eq!(
            witness.is_recoverable(),
            expected_recoverable,
            "unexpected recoverability classification for `{cypher}`: {witness:?}"
        );

        // Check 2: `PROFILE` text and `PROFILE (FORMAT JSON)` both expose the exact same cliff!
        let profile_text_batch = engine
            .execute(&format!("PROFILE {cypher}"), &store)
            .expect("PROFILE text");
        let Some(Value::Property(PropertyValue::String(profile_text))) =
            profile_text_batch.records[0].get("plan")
        else {
            panic!("expected PROFILE text string");
        };
        assert!(
            profile_text.contains("Zero-row cliff:"),
            "PROFILE text must name the zero-row cliff for `{cypher}`:\n{profile_text}"
        );

        let profile_json_batch = engine
            .execute(&format!("PROFILE (FORMAT JSON) {cypher}"), &store)
            .expect("PROFILE JSON");
        let Some(Value::Property(PropertyValue::Map(doc))) =
            profile_json_batch.records[0].get("plan")
        else {
            panic!("expected PROFILE JSON map");
        };
        let Some(PropertyValue::Map(cliff_map)) = doc.get("zero_row_cliff") else {
            panic!("expected non-null zero_row_cliff in PROFILE JSON for `{cypher}`: {doc:?}");
        };
        assert_eq!(
            cliff_map.get("operator"),
            Some(&PropertyValue::String(witness.cliff_operator.clone())),
            "PROFILE JSON and RepairWitness must agree on collapsing operator for `{cypher}`"
        );
    }

    // Check 3: Reversed orientation witness explicitly populates `banned_orientations`
    // and live `(:Drug)-[:TREATS]->(:Disease)` hint; 2-hop Country-Disease witness finds Trial bridge.
    let (_, rev_w) = engine
        .execute_with_repair_witness(
            "MATCH (di:Disease)-[:TREATS]->(dr:Drug) RETURN dr.name",
            &store,
        )
        .unwrap();
    let rev_w = rev_w.unwrap();
    assert!(
        rev_w.banned_orientations.contains(&(
            "Disease".to_string(),
            "TREATS".to_string(),
            "Drug".to_string()
        )),
        "expected banned dead orientation: {rev_w:?}"
    );
    assert!(
        rev_w.edge_hints.iter().any(|h| h.live_orientations.contains(&(
            "Drug".to_string(),
            "TREATS".to_string(),
            "Disease".to_string()
        ))),
        "expected live reversed orientation hint: {rev_w:?}"
    );

    let (_, bridge_w) = engine
        .execute_with_repair_witness(
            "MATCH (c:Country)-[:STUDIES]->(di:Disease) RETURN di.name",
            &store,
        )
        .unwrap();
    let bridge_w = bridge_w.unwrap();
    assert!(
        bridge_w
            .edge_hints
            .iter()
            .any(|h| h.two_hop_bridges.iter().any(|b| b.contains("Trial"))),
        "expected 2-hop Trial bridge hint between Country and Disease: {bridge_w:?}"
    );
}

#[test]
fn budget_cliff_witness_pinpoints_cartesian_product_and_cypher_tool_surfaces_it() {
    let mut store = GraphStore::new();
    for _ in 0..40 {
        store.create_node_with_labels([Label::new("Item")]);
    }
    let engine = Arc::new(QueryEngine::new().with_row_budget(500));
    let err_out = engine
        .execute_with_repair_witness("MATCH (a:Item), (b:Item) RETURN a, b", &store)
        .expect_err("1,600 cartesian rows must trip 500-row budget");
    let witness = err_out.1.expect("BudgetCliff RepairWitness must be attached");
    assert_eq!(witness.cliff_operator, "CartesianProduct");
    assert_eq!(
        witness.classification,
        EmptyClassification::RecoverableFormulation
    );
    assert!(matches!(witness.kind, WitnessKind::BudgetCliff { .. }));

    // CypherTool with `with_repair_witness(true)` surfaces `repair_witness` on 0-row queries.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let bio = Arc::new(RwLock::new(bio_clinical_store()));
    let tool = CypherTool::new(Arc::new(QueryEngine::new()), bio).with_repair_witness(true);
    let out = rt
        .block_on(tool.execute(json!({
            "query": "MATCH (di:Disease)-[:TREATS]->(dr:Drug) RETURN dr.name"
        })))
        .expect("0-row query succeeds with repair_witness attached");
    assert_eq!(out["records"], json!([]));
    assert_eq!(out["repair_witness"]["cliff_operator"], json!("Expand"));
}

/// Build a store of `Person` nodes with the given names and classify an equality
/// lookup for `queried`.
fn classify_name_lookup(stored: &[&str], queried: &str) -> EmptyClassification {
    let mut store = GraphStore::new();
    for name in stored {
        let n = store.create_node("Person");
        store
            .set_node_property("default", n, "name", (*name).to_string())
            .unwrap();
    }
    let (batch, witness) = QueryEngine::new()
        .execute_with_repair_witness(
            &format!("MATCH (p:Person) WHERE p.name = '{queried}' RETURN p.name"),
            &store,
        )
        .unwrap();
    assert!(batch.records.is_empty());
    witness.unwrap().classification
}

#[test]
fn unrelated_stored_values_do_not_make_an_empty_answer_look_repairable() {
    for (stored, queried) in [
        ("", "Martian Fever"),       // empty value: contained in every string
        ("   ", "Martian Fever"),    // blank value
        ("a", "Martian Fever"),      // one letter
        ("-", "well-known"),         // punctuation only
        ("Joanna", "Ann"),           // inside a longer word
        ("Joanna Smith", "Anna"),    // inside a longer word, four letters
    ] {
        assert_eq!(
            classify_name_lookup(&[stored], queried),
            EmptyClassification::CorrectEmpty,
            "stored {stored:?} is not a near match for {queried:?}"
        );
    }
    for (stored, queried) in [
        ("Type 2 Diabetes Mellitus", "diabetes"),
        ("Diabetes", "Type 2 diabetes"),
        ("covid 19", "COVID-19"),
    ] {
        assert_eq!(
            classify_name_lookup(&[stored], queried),
            EmptyClassification::RecoverableFormulation,
            "stored {stored:?} is a near match for {queried:?}"
        );
    }
}

// ── Repair loop, driven by a scripted model ─────────────────────────────────

/// Scripted OpenAI-compatible server. When the prompt holds the hint a case is
/// expected to produce, it returns that case's corrected query. It can also repeat
/// a banned orientation once, so the constraint check has something to reject.
/// While answering, it records whether a writer could take the store lock.
struct WitnessAwareMockLlm {
    base_url: String,
    calls: Arc<Mutex<usize>>,
    writer_blocked: Arc<Mutex<usize>>,
}

impl WitnessAwareMockLlm {
    fn start(test_banned_rejection_once: bool, store: Arc<RwLock<GraphStore>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock llm");
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(0usize));
        let calls_bg = Arc::clone(&calls);
        let writer_blocked = Arc::new(Mutex::new(0usize));
        let writer_blocked_bg = Arc::clone(&writer_blocked);
        let injected_bad_once = Arc::new(Mutex::new(false));

        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let Ok(cloned) = stream.try_clone() else {
                    continue;
                };
                let mut reader = BufReader::new(cloned);
                let mut first_line = String::new();
                if reader.read_line(&mut first_line).unwrap_or(0) == 0 {
                    continue;
                }
                let mut content_length = 0usize;
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 {
                        break;
                    }
                    let trimmed = h.trim_end();
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            content_length = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let mut body_bytes = vec![0u8; content_length];
                if reader.read_exact(&mut body_bytes).is_err() {
                    continue;
                }
                let body_json: JsonValue =
                    serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
                let prompt = body_json["messages"]
                    .as_array()
                    .and_then(|msgs| {
                        msgs.iter()
                            .filter_map(|m| m["content"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n")
                            .into()
                    })
                    .unwrap_or_default();
                let prompt = prompt.as_str();

                {
                    let mut c = calls_bg.lock().unwrap();
                    *c += 1;
                }
                if store.try_write().is_err() {
                    *writer_blocked_bg.lock().unwrap() += 1;
                }

                let has_witness = prompt.contains("Execution-Trace Witness:");
                let cypher_reply = if has_witness {
                    if prompt.contains("(:Drug)-[:TREATS]->(:Disease)")
                        && prompt.contains("BANNED DEAD EDGE ORIENTATIONS")
                    {
                        let mut flag = injected_bad_once.lock().unwrap();
                        if test_banned_rejection_once && !*flag && !prompt.contains("PREVIOUS REPAIR REJECTED") {
                            *flag = true;
                            // Intentionally repeat banned orientation once to verify AST constraint guard catches & re-prompts!
                            "MATCH (di:Disease)-[:TREATS]->(dr:Drug) RETURN dr.name ORDER BY dr.name"
                        } else {
                            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) RETURN dr.name ORDER BY dr.name"
                        }
                    } else if prompt.contains("VERIFIED 2-HOP BRIDGES") && prompt.contains("Trial") {
                        "MATCH (c:Country {code: 'IN'})<-[:CONDUCTED_IN]-(t:Trial)-[:STUDIES]->(di:Disease) RETURN di.name"
                    } else if prompt.contains("toLower(n.name) CONTAINS 'diabetes'") {
                        "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE toLower(di.name) CONTAINS 'diabetes' RETURN dr.name ORDER BY dr.name"
                    } else if prompt.contains("matched via curie='DOID:9352'") || prompt.contains("curie='DOID:9352'") {
                        "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.curie = 'DOID:9352' RETURN dr.name ORDER BY dr.name"
                    } else if prompt.contains("synonym 'T2DM'") {
                        "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE 'T2DM' IN di.synonyms RETURN dr.name ORDER BY dr.name"
                    } else if prompt.contains("Label `:Drugs` has 0 nodes; use verified store label(s): :Drug") {
                        "MATCH (d:Drug) RETURN d.name ORDER BY d.name"
                    } else if prompt.contains("row budget ceiling") && prompt.contains("CartesianProduct") {
                        "MATCH (dr:Drug)-[:TREATS]->(di:Disease) RETURN dr.name, di.name ORDER BY dr.name"
                    } else {
                        "MATCH (d:Drug) WHERE d.id = 'NONE' RETURN d.name"
                    }
                } else {
                    // No case sends a prompt without a witness.
                    "MATCH (d:Drug) WHERE d.id = 'NONE' RETURN d.name"
                };

                let resp_body = serde_json::to_string(&json!({
                    "choices": [{
                        "message": { "content": cypher_reply }
                    }],
                    "usage": {
                        "prompt_tokens": 120,
                        "completion_tokens": 28,
                        "total_tokens": 148
                    }
                }))
                .unwrap();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let mut stream = stream;
                let _ = stream.write_all(http.as_bytes());
                let _ = stream.flush();
            }
        });

        Self {
            base_url: format!("http://{addr}/v1"),
            calls,
            writer_blocked,
        }
    }
}

#[tokio::test]
async fn repair_loop_feeds_the_witness_back_and_skips_the_model_on_correct_empties() {
    let store = Arc::new(RwLock::new(bio_clinical_store()));
    let schema = store.read().await.schema_summary();
    let mock = WitnessAwareMockLlm::start(true, Arc::clone(&store));
    let cache: &'static TranslationCache = Box::leak(Box::new(TranslationCache::new(64)));

    let nlq_cfg = NLQConfig {
        enabled: true,
        provider: LLMProvider::OpenAI,
        model: "gpt-4o-mini".to_string(),
        api_key: Some("test-key".to_string()),
        api_base_url: Some(mock.base_url.clone()),
        system_prompt: None,
    };
    let pipeline = NLQPipeline::new(nlq_cfg).unwrap().with_cache(cache);
    let engine = QueryEngine::new().with_row_budget(6);

    // 7 recoverable empty/budget-cliff NLQ formulations:
    let recoverable_cases: &[(&str, &str, usize)] = &[
        (
            "Which drugs treat any disease?",
            "MATCH (di:Disease)-[:TREATS]->(dr:Drug) RETURN dr.name ORDER BY dr.name",
            3,
        ),
        (
            "Which diseases are studied by trials conducted in India?",
            "MATCH (c:Country {code: 'IN'})-[:STUDIES]->(di:Disease) RETURN di.name",
            1,
        ),
        (
            "Which drugs treat diabetes?",
            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.name = 'diabetes' RETURN dr.name ORDER BY dr.name",
            2,
        ),
        (
            "Which drugs treat disease DOID:9352?",
            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.name = 'DOID:9352' RETURN dr.name ORDER BY dr.name",
            2,
        ),
        (
            "Which drugs treat T2DM?",
            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.name = 'T2DM' RETURN dr.name ORDER BY dr.name",
            2,
        ),
        (
            "List all drug names.",
            "MATCH (d:Drugs) RETURN d.name ORDER BY d.name",
            3,
        ),
        (
            "List every drug paired with the disease it treats.",
            // 3 Drugs x 2 Diseases x 2 Countries = 12 rows > row_budget(6) CartesianProduct cliff!
            "MATCH (dr:Drug), (di:Disease), (c:Country) RETURN dr.name, di.name",
            3,
        ),
    ];

    // 3 `correct_empty` control questions where ground-truth answer IS 0 rows:
    let correct_empty_controls: &[(&str, &str)] = &[
        (
            "Which drugs treat Martian Fever?",
            "MATCH (dr:Drug)-[:TREATS]->(di:Disease) WHERE di.name = 'Martian Fever' RETURN dr.name",
        ),
        (
            "Which phase-99 clinical trials exist?",
            "MATCH (t:Trial)-[:STUDIES]->(di:Disease) WHERE t.phase = 99 RETURN t.nct_id",
        ),
        (
            "Which trials are conducted in Antarctica?",
            "MATCH (t:Trial)-[:CONDUCTED_IN]->(c:Country) WHERE c.code = 'AQ' RETURN t.nct_id",
        ),
    ];

    let repair_cfg = TraceRepairConfig {
        max_repair_attempts: 2,
    };

    for &(question, broken_empty_cypher, expected_rows) in recoverable_cases {
        let out = pipeline
            .repair_executed_query(
                question,
                &schema,
                broken_empty_cypher,
                &engine,
                &store,
                &repair_cfg,
            )
            .await
            .unwrap_or_else(|e| panic!("trace repair error on `{question}`: {e}"));
        assert!(out.repaired, "`{question}`: {:?}", out.trace);
        assert_eq!(out.batch.records.len(), expected_rows, "`{question}`");
    }
    assert_eq!(
        *mock.writer_blocked.lock().unwrap(),
        0,
        "the store lock must be free while the model is answering"
    );

    // A witness classified `CorrectEmpty` ends the loop without a model call.
    let calls_before_controls = *mock.calls.lock().unwrap();
    for &(question, empty_control_cypher) in correct_empty_controls {
        let out = pipeline
            .repair_executed_query(
                question,
                &schema,
                empty_control_cypher,
                &engine,
                &store,
                &repair_cfg,
            )
            .await
            .expect("correct_empty control must return cleanly");
        assert_eq!(
            out.initial_classification,
            Some(EmptyClassification::CorrectEmpty),
            "control `{question}` must classify as CorrectEmpty"
        );
        assert!(!out.repaired, "CorrectEmpty control must not be rewritten");
        assert!(out.batch.records.is_empty());
    }
    let calls_after_controls = *mock.calls.lock().unwrap();
    assert_eq!(
        calls_after_controls, calls_before_controls,
        "CorrectEmpty controls must not call the model"
    );
}

// ── Coverage loop: termination and fan-out ──────────────────────────────────

struct SyntheticGraphTool {
    universe_nodes: Vec<u64>,
    universe_edges: Vec<u64>,
}

#[async_trait]
impl Tool for SyntheticGraphTool {
    fn name(&self) -> &str {
        "subgraph_probe"
    }
    fn description(&self) -> &str {
        "Return a slice of verified node and edge IDs from a bounded synthetic universe."
    }
    fn parameters(&self) -> JsonValue {
        json!({"type": "object"})
    }
    async fn execute(&self, args: JsonValue) -> AgentResult<JsonValue> {
        let node_idx = args.get("node_idx").and_then(JsonValue::as_u64).unwrap_or(0) as usize;
        let edge_idx = args.get("edge_idx").and_then(JsonValue::as_u64).unwrap_or(0) as usize;
        let mut records = Vec::new();
        if let Some(&nid) = self.universe_nodes.get(node_idx) {
            records.push(vec![json!({"node_id": nid})]);
        }
        if let Some(&eid) = self.universe_edges.get(edge_idx) {
            records.push(vec![json!({"edge_id": eid})]);
        }
        Ok(json!({
            "headers": ["entity"],
            "records": records
        }))
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Join-semilattice algebraic laws on `SubgraphCoverage`:
    /// idempotence, commutativity, associativity, and upper-bound inclusion.
    #[test]
    fn subgraph_coverage_forms_a_valid_join_semilattice(
        a_nodes in prop::collection::btree_set(0u64..32, 0..10),
        a_edges in prop::collection::btree_set(0u64..32, 0..10),
        b_nodes in prop::collection::btree_set(0u64..32, 0..10),
        b_edges in prop::collection::btree_set(0u64..32, 0..10),
        c_nodes in prop::collection::btree_set(0u64..32, 0..10),
        c_edges in prop::collection::btree_set(0u64..32, 0..10),
    ) {
        let a = SubgraphCoverage { nodes: a_nodes, edges: a_edges, facts: BTreeSet::new() };
        let b = SubgraphCoverage { nodes: b_nodes, edges: b_edges, facts: BTreeSet::new() };
        let c = SubgraphCoverage { nodes: c_nodes, edges: c_edges, facts: BTreeSet::new() };

        // Idempotence: a U a == a
        prop_assert_eq!(a.join(&a), a.clone());
        // Commutativity: a U b == b U a
        let ab = a.join(&b);
        prop_assert_eq!(ab.clone(), b.join(&a));
        // Associativity: (a U b) U c == a U (b U c)
        prop_assert_eq!(ab.join(&c), a.join(&b.join(&c)));
        // Upper bound: a <= a U b and b <= a U b
        prop_assert!(ab.includes(&a));
        prop_assert!(ab.includes(&b));
        // Violation detector fires iff `!b.includes(&a)`
        prop_assert_eq!(detect_monotonicity_violation(1, &a, &b).is_none(), b.includes(&a));
    }

    /// Arbitrary multi-step agent schedules (including oscillating / duplicate /
    /// excess-fanout proposals over a finite graph universe with `max_steps = 10_000`)
    /// MUST deterministically terminate in at most `|V| + |E| + 1` steps, enforce
    /// `max_step_fanout`, and strictly increase verified subgraph cardinality on
    /// every accepted step.
    #[test]
    fn monotonic_agent_loop_deterministically_terminates_and_bounds_fanout(
        universe_size in 1usize..12,
        max_fanout in 1usize..5,
        halt_on_violation in any::<bool>(),
        // Sequence of (fanout_requested, node_idx, edge_idx, retract_previous)
        schedule in prop::collection::vec((0usize..7, 0u64..16, 0u64..16, any::<bool>()), 1..40),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let store = Arc::new(RwLock::new(GraphStore::new()));
        let writer = PersistedWriter::in_memory(store);
        let universe_nodes: Vec<u64> = (0..universe_size as u64).collect();
        let universe_edges: Vec<u64> = (100..(100 + universe_size as u64)).collect();

        let mut tools: HashMap<String, Arc<dyn Tool>> = HashMap::new();
        tools.insert(
            "subgraph_probe".to_string(),
            Arc::new(SyntheticGraphTool {
                universe_nodes: universe_nodes.clone(),
                universe_edges: universe_edges.clone(),
            }),
        );
        let executor = PlanExecutor::new(tools, writer, "default");

        // Deliberately set `max_steps` far higher than `schedule.len()` and `2 * universe_size`
        // to prove termination comes from lattice monotonicity + fan-out bounds, NOT `max_steps`!
        let cfg = MonotonicLoopConfig {
            max_steps: 10_000,
            max_step_fanout: max_fanout,
            halt_on_violation,
        };

        let outcome = rt.block_on(executor.execute_monotonic_loop(
            "prop_monotonic_termination",
            &cfg,
            |step, cov, _records| {
                let entry = schedule.get(step - 1).copied();
                let fallback = schedule[0];
                let current_cov = cov.clone();
                async move {
                    let Some((fanout, n_idx, e_idx, retract)) = entry else {
                        // Even if controller keeps repeating step 0 forever instead of setting `done`,
                        // zero new coverage forces `\perp` lattice fixed-point termination!
                        let (_, n0, e0, _) = fallback;
                        return Ok(MonotonicStepProposal {
                            calls: vec![ToolCall {
                                tool: "subgraph_probe".to_string(),
                                args: json!({"node_idx": n0, "edge_idx": e0}),
                                parallel_with_prev: false,
                            }],
                            proposed_coverage: None,
                            done: false,
                        });
                    };

                    let calls: Vec<ToolCall> = (0..fanout)
                        .map(|offset| ToolCall {
                            tool: "subgraph_probe".to_string(),
                            args: json!({
                                "node_idx": n_idx + offset as u64,
                                "edge_idx": e_idx + offset as u64,
                            }),
                            parallel_with_prev: offset > 0,
                        })
                        .collect();

                    let proposed_coverage = if retract && current_cov.cardinality() > 0 {
                        // Attempt an illegal non-monotonic oscillation discarding prior evidence!
                        Some(SubgraphCoverage::empty())
                    } else {
                        Some(current_cov)
                    };

                    Ok(MonotonicStepProposal {
                        calls,
                        proposed_coverage,
                        done: false,
                    })
                }
            },
        )).unwrap();

        // 1. Strict upper bound on executed steps: at most `|V| + |E| + 1` (since each
        //    non-terminal step adds >= 1 element from the finite universe of size `2 * universe_size`,
        //    plus at most 1 final step reaching `\perp`).
        let max_theoretical_steps = universe_nodes.len() + universe_edges.len() + 1;
        prop_assert!(
            outcome.annotation.steps_executed <= max_theoretical_steps,
            "executed {} steps > theoretical lattice bound {}",
            outcome.annotation.steps_executed,
            max_theoretical_steps
        );

        // 2. Strictly increasing coverage chain across every accepted step.
        prop_assert!(outcome.annotation.monotonic_chain_verified);
        for pair in outcome.step_cardinalities.windows(2) {
            prop_assert!(pair[0] < pair[1], "non-strict step transition: {:?}", outcome.step_cardinalities);
        }

        // 3. Never reached the 10,000 safety cap: lattice fixed-point / fan-out / violation halted it!
        prop_assert_ne!(outcome.termination, TerminationReason::MaxStepsReached);
    }
}

#[tokio::test]
async fn execute_with_fanout_bound_refuses_parallel_burst_above_ceiling() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let executor = PlanExecutor::new(HashMap::new(), PersistedWriter::in_memory(store), "default");
    let plan = ToolPlan {
        calls: vec![
            ToolCall { tool: "a".into(), args: json!(null), parallel_with_prev: false },
            ToolCall { tool: "b".into(), args: json!(null), parallel_with_prev: true },
            ToolCall { tool: "c".into(), args: json!(null), parallel_with_prev: true },
        ],
    };
    let err = executor
        .execute_with_fanout_bound("burst", &plan, 2)
        .await
        .expect_err("fan-out 3 > ceiling 2 must be refused");
    assert!(err.to_string().contains("exceeds max_step_fanout 2"), "{err}");
}

struct FailingTool;

#[async_trait]
impl Tool for FailingTool {
    fn name(&self) -> &str {
        "failing"
    }
    fn description(&self) -> &str {
        "Always fails."
    }
    fn parameters(&self) -> JsonValue {
        json!({"type": "object"})
    }
    async fn execute(&self, _args: JsonValue) -> AgentResult<JsonValue> {
        Err(AgentError::ToolError("backend down".into()))
    }
}

/// Run one loop whose controller proposes the same calls and coverage every step.
async fn run_fixed_loop(tools: &[&str], proposed: Option<SubgraphCoverage>) -> MonotonicLoopOutcome {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let mut registry: HashMap<String, Arc<dyn Tool>> = HashMap::new();
    registry.insert("failing".into(), Arc::new(FailingTool));
    registry.insert(
        "subgraph_probe".into(),
        Arc::new(SyntheticGraphTool { universe_nodes: vec![7], universe_edges: vec![] }),
    );
    let executor = PlanExecutor::new(registry, PersistedWriter::in_memory(store), "default");
    let cfg = MonotonicLoopConfig { max_steps: 5, ..MonotonicLoopConfig::default() };
    executor
        .execute_monotonic_loop("fixed", &cfg, |_, _, _| {
            let proposal = MonotonicStepProposal {
                calls: tools
                    .iter()
                    .map(|t| ToolCall { tool: (*t).into(), args: json!({}), parallel_with_prev: false })
                    .collect(),
                proposed_coverage: proposed.clone(),
                done: false,
            };
            async move { Ok(proposal) }
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn a_step_whose_tools_fail_is_not_reported_as_a_fixed_point() {
    // Every tool of the step fails.
    let all = run_fixed_loop(&["failing", "failing"], None).await;
    assert!(!all.annotation.terminated_at_bottom, "{:?}", all.termination);
    assert_eq!(
        serde_json::to_value(&all.termination).unwrap(),
        json!({"reason": "tool_calls_failed", "failed": 2, "requested": 2})
    );

    // Step 1 finds node 7. Step 2 finds nothing new, but one of its tools failed,
    // so whether anything is left to find is unknown.
    let some = run_fixed_loop(&["subgraph_probe", "failing"], None).await;
    assert_eq!(some.annotation.steps_executed, 2);
    assert!(!some.annotation.terminated_at_bottom, "{:?}", some.termination);

    // Every tool answers and nothing new appears: a real fixed point.
    let none = run_fixed_loop(&["subgraph_probe"], None).await;
    assert_eq!(none.termination, TerminationReason::LatticeFixedPointBottom);
    assert!(none.annotation.terminated_at_bottom);
}

#[tokio::test]
async fn a_loop_allowed_no_steps_does_not_claim_a_fixed_point() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let executor = PlanExecutor::new(HashMap::new(), PersistedWriter::in_memory(store), "default");
    let cfg = MonotonicLoopConfig { max_steps: 0, ..MonotonicLoopConfig::default() };
    let out = executor
        .execute_monotonic_loop("none", &cfg, |_, _, _| async {
            Err(AgentError::ExecutionError("no step may run".into()))
        })
        .await
        .unwrap();
    assert_eq!(out.termination, TerminationReason::MaxStepsReached);
    assert!(!out.annotation.terminated_at_bottom);
}

#[tokio::test]
async fn coverage_the_agent_only_claims_is_not_counted_as_verified() {
    let claimed = SubgraphCoverage {
        nodes: [7u64, 999].into_iter().collect(),
        ..SubgraphCoverage::empty()
    };
    let out = run_fixed_loop(&["subgraph_probe"], Some(claimed)).await;
    assert_eq!(out.coverage.nodes, BTreeSet::from([7u64]), "no tool returned node 999");
}

// ── Witness on 2-hop and 3-hop queries ──────────────────────────────────────

#[test]
fn witness_flags_reversed_hops_in_two_and_three_hop_queries() {
    let store = bio_clinical_store();
    let engine = QueryEngine::new();
    for (cypher, banned) in [
        (
            "MATCH (c:Country)-[:CONDUCTED_IN]->(t:Trial)-[:STUDIES]->(di:Disease {name: 'diabetes'}) RETURN c.name",
            ("Country", "CONDUCTED_IN", "Trial"),
        ),
        (
            "MATCH (dr:Drug)-[:TARGETS]->(:Gene)<-[:PARTICIPATES_IN]-(:Pathway)-[:ASSOCIATED_WITH]->(:Disease {curie: 'DOID:9352'}) RETURN dr.name",
            ("Pathway", "PARTICIPATES_IN", "Gene"),
        ),
    ] {
        let (_, witness) = engine.execute_with_repair_witness(cypher, &store).unwrap();
        let witness = witness.unwrap();
        assert!(witness.is_recoverable(), "`{cypher}`: {witness:?}");
        let banned = (banned.0.to_string(), banned.1.to_string(), banned.2.to_string());
        assert!(witness.banned_orientations.contains(&banned), "`{cypher}`: {witness:?}");
    }
}

#[test]
fn a_join_in_a_pipeline_where_connects_the_patterns() {
    let store = bio_clinical_store();
    let engine = QueryEngine::new().with_row_budget(6);
    let (_, witness) = engine
        .execute_with_repair_witness("MATCH (dr:Drug), (di:Disease), (c:Country) RETURN dr.name", &store)
        .expect_err("12 rows trip a budget of 6");
    let witness = witness.unwrap();
    let query = |on: &str| {
        let q = parse_query(&format!(
            "MATCH (dr:Drug), (di:Disease) WHERE {on} UNWIND [1] AS i UNWIND [2] AS j \
             RETURN dr.name, di.name, i, j"
        ))
        .unwrap();
        assert!(q.needs_clause_pipeline, "the case must take the clause-pipeline shape");
        q
    };
    assert_eq!(candidate_violates_witness(&query("dr.area = di.area"), &witness), None);
    assert!(candidate_violates_witness(&query("dr.area = 'x'"), &witness).is_some());
}
