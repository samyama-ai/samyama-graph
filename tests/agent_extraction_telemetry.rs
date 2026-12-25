//! Extraction telemetry: `ExtractionAttempt` and `ExtractionSource` (#2130,
//! Samyama Smriti Phase 2).
//!
//! - an attempt is stored under the field names the extractor already writes;
//! - re-recording one attempt id updates it and never un-attests it;
//! - a source declares its current version and an attempt never moves it, so
//!   an attempt that read an older version stays visibly stale;
//! - a refused attempt writes nothing;
//! - what an attempt extracted is linked once, however often it is recorded;
//! - what is written is agent memory, so export leaves it out (#2242);
//! - persistence: an attempt recorded through `PersistedWriter` survives a
//!   restart under the tenant that wrote it (#2241).

use samyama::agent::extraction::{
    current_version, labels, link_extracted_in, record, record_in, record_source_in, Attempt,
    STATUS_SUCCESS,
};
use samyama::agent::memory_labels::is_memory_node;
use samyama::graph::{GraphStore, Label, NodeId, PropertyValue};
use samyama::persistence::{PersistedWriter, PersistenceManager};
use serde_json::json;
use std::sync::Arc;
use tokio::sync::RwLock;

const T: &str = "default";
const SIG: &str = "smriti.gak_enrich.v1";
const URI: &str = "file:///corpus/alpha.pdf";
const NOW: i64 = 1_700_000_000_000;

/// A successful first try over one chunk, as the extractor records it.
fn attempt(id: &str) -> Attempt {
    Attempt {
        attempt_id: id.into(),
        run_id: "run-7".into(),
        signature_id: SIG.into(),
        contract_hash: "c0ffee".into(),
        prompt_hash: "p1".into(),
        request_hash: "r1".into(),
        signature_backend: "signature_runner".into(),
        started_at: "2026-12-22T04:00:00Z".into(),
        source_uri: URI.into(),
        source_version: "v3".into(),
        chunk_id: "chunk-1".into(),
        page_start: Some(7),
        page_end: Some(8),
        attempt: 1,
        status: STATUS_SUCCESS.into(),
        http_status: Some(200),
        terminal: true,
        elapsed_ms: 812,
        provider: "gemini".into(),
        requested_model: Some("gemini-2.5-pro".into()),
        model: Some("gemini-2.5-pro-002".into()),
        input_tokens: Some(1_200),
        output_tokens: Some(340),
        generation_mode: "response_schema".into(),
        input_hash: "ih".into(),
        output_hash: Some("oh".into()),
        feedback: json!([]),
    }
}

fn ids(store: &GraphStore, label: &str) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = store
        .nodes_with_label(&Label::new(label))
        .map(|ids| ids.iter().collect())
        .unwrap_or_default();
    ids.sort_unstable();
    ids
}

fn text(store: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::String(s)) => Some(s),
        _ => None,
    }
}

fn int(store: &GraphStore, id: NodeId, key: &str) -> Option<i64> {
    match store.node_property(id, key) {
        Some(PropertyValue::Integer(i)) => Some(i),
        _ => None,
    }
}

fn flag(store: &GraphStore, id: NodeId, key: &str) -> Option<bool> {
    match store.node_property(id, key) {
        Some(PropertyValue::Boolean(b)) => Some(b),
        _ => None,
    }
}

#[test]
fn an_attempt_is_stored_under_the_names_the_extractor_already_writes() {
    let mut store = GraphStore::new();
    let written = record_in(&mut store, T, &attempt("a1"), NOW).expect("record");
    assert!(written.created);
    assert_eq!(ids(&store, labels::ATTEMPT), vec![written.attempt_id]);

    let a = written.attempt_id;
    for (key, expected) in [
        ("attempt_id", "a1"),
        ("run_id", "run-7"),
        ("signature_id", SIG),
        ("contract_hash", "c0ffee"),
        ("prompt_hash", "p1"),
        ("request_hash", "r1"),
        ("signature_backend", "signature_runner"),
        ("started_at", "2026-12-22T04:00:00Z"),
        ("source_uri", URI),
        ("source_version", "v3"),
        ("chunk_id", "chunk-1"),
        ("status", STATUS_SUCCESS),
        ("provider", "gemini"),
        ("requested_model", "gemini-2.5-pro"),
        ("model", "gemini-2.5-pro-002"),
        ("generation_mode", "response_schema"),
        ("input_hash", "ih"),
        ("output_hash", "oh"),
        ("feedback", "[]"),
    ] {
        assert_eq!(text(&store, a, key).as_deref(), Some(expected), "{key}");
    }
    for (key, expected) in [
        ("attempt", 1),
        ("page_start", 7),
        ("page_end", 8),
        ("http_status", 200),
        ("elapsed_ms", 812),
        ("input_tokens", 1_200),
        ("output_tokens", 340),
    ] {
        assert_eq!(int(&store, a, key), Some(expected), "{key}");
    }
    assert_eq!(flag(&store, a, "terminal"), Some(true));

    // Nothing here attests anything: that is a person's, and it arrives with
    // the demonstration path.
    assert_eq!(flag(&store, a, "verified"), Some(false));
    assert_eq!(flag(&store, a, "document_eligible"), Some(false));

    // Stamped for the retention and archive passes (#2244).
    assert_eq!(text(&store, a, "tenant").as_deref(), Some(T));
    assert_eq!(text(&store, a, "tier").as_deref(), Some("hot"));
    assert_eq!(int(&store, a, "created_at"), Some(NOW));
    assert_eq!(int(&store, a, "last_used"), Some(NOW));
}

#[test]
fn an_unreported_measurement_is_absent_rather_than_zero() {
    let mut store = GraphStore::new();
    let written = record_in(
        &mut store,
        T,
        &Attempt {
            input_tokens: None,
            output_tokens: None,
            http_status: None,
            model: None,
            requested_model: None,
            output_hash: None,
            page_start: None,
            page_end: None,
            ..attempt("a1")
        },
        NOW,
    )
    .expect("record");

    // An attempt whose token count is unknown must not read as a free one.
    for key in [
        "input_tokens",
        "output_tokens",
        "http_status",
        "model",
        "requested_model",
        "output_hash",
        "page_start",
        "page_end",
    ] {
        assert!(
            store.node_property(written.attempt_id, key).is_none(),
            "{key} was invented"
        );
    }
}

#[test]
fn recording_one_attempt_id_again_updates_it_and_keeps_its_attestation() {
    let mut store = GraphStore::new();
    let first = record_in(&mut store, T, &attempt("a1"), NOW).expect("first");

    // Someone attests the result.
    store
        .set_node_property(
            T,
            first.attempt_id,
            "verified",
            PropertyValue::Boolean(true),
        )
        .unwrap();
    store
        .set_node_property(
            T,
            first.attempt_id,
            "document_eligible",
            PropertyValue::Boolean(true),
        )
        .unwrap();

    let again = record_in(
        &mut store,
        T,
        &Attempt {
            status: "http_error".into(),
            elapsed_ms: 99,
            ..attempt("a1")
        },
        NOW + 500,
    )
    .expect("again");

    assert_eq!(again.attempt_id, first.attempt_id, "one attempt, one node");
    assert!(!again.created);
    assert_eq!(ids(&store, labels::ATTEMPT).len(), 1);

    // The new measurements landed...
    assert_eq!(
        text(&store, first.attempt_id, "status").as_deref(),
        Some("http_error")
    );
    assert_eq!(int(&store, first.attempt_id, "elapsed_ms"), Some(99));
    assert_eq!(int(&store, first.attempt_id, "last_used"), Some(NOW + 500));
    assert_eq!(
        int(&store, first.attempt_id, "created_at"),
        Some(NOW),
        "and when it was first seen is not backdated"
    );

    // ...and a write did not silently un-attest a signed-off result.
    assert_eq!(flag(&store, first.attempt_id, "verified"), Some(true));
    assert_eq!(
        flag(&store, first.attempt_id, "document_eligible"),
        Some(true)
    );
}

#[test]
fn a_source_declares_its_version_and_an_attempt_never_moves_it() {
    let mut store = GraphStore::new();
    let source = record_source_in(&mut store, T, URI, "v3", NOW).expect("source");
    assert_eq!(current_version(&store, URI).as_deref(), Some("v3"));

    // An attempt that read an older version says so, and leaves the source
    // alone: that difference is what marks its result stale later.
    record_in(
        &mut store,
        T,
        &Attempt {
            source_version: "v2".into(),
            ..attempt("a1")
        },
        NOW,
    )
    .expect("older version");
    assert_eq!(
        current_version(&store, URI).as_deref(),
        Some("v3"),
        "the attempt moved the source's current version"
    );
    assert_eq!(
        ids(&store, labels::SOURCE),
        vec![source],
        "and made no second source"
    );

    // Declaring a new version updates the one node.
    let again = record_source_in(&mut store, T, URI, "v4", NOW + 10).expect("new version");
    assert_eq!(again, source);
    assert_eq!(current_version(&store, URI).as_deref(), Some("v4"));
    assert_eq!(int(&store, source, "created_at"), Some(NOW));
    assert_eq!(int(&store, source, "last_used"), Some(NOW + 10));
    assert!(current_version(&store, "file:///nothing").is_none());
}

#[test]
fn a_refused_attempt_writes_nothing_at_all() {
    for (bad, expected) in [
        (
            Attempt {
                attempt_id: "  ".into(),
                ..attempt("a1")
            },
            "needs a attempt_id",
        ),
        (
            Attempt {
                signature_id: String::new(),
                ..attempt("a1")
            },
            "needs a signature_id",
        ),
        (
            Attempt {
                source_uri: String::new(),
                ..attempt("a1")
            },
            "needs a source_uri",
        ),
        (
            Attempt {
                source_version: String::new(),
                ..attempt("a1")
            },
            "needs a source_version",
        ),
        (
            Attempt {
                status: String::new(),
                ..attempt("a1")
            },
            "needs a status",
        ),
        (
            Attempt {
                attempt: 0,
                ..attempt("a1")
            },
            "they count from 1",
        ),
        (
            Attempt {
                page_start: Some(9),
                page_end: Some(2),
                ..attempt("a1")
            },
            "run backwards",
        ),
        (
            Attempt {
                elapsed_ms: -1,
                ..attempt("a1")
            },
            "is negative",
        ),
    ] {
        let mut store = GraphStore::new();
        let error = record_in(&mut store, T, &bad, NOW).expect_err("refused");
        assert!(error.contains(expected), "{expected:?} not in {error:?}");
        assert!(
            ids(&store, labels::ATTEMPT).is_empty(),
            "{expected}: written anyway"
        );
    }

    let mut store = GraphStore::new();
    for (uri, version, expected) in [("   ", "v1", "needs a uri"), (URI, " ", "needs a version")] {
        let error = record_source_in(&mut store, T, uri, version, NOW).expect_err("refused");
        assert!(error.contains(expected), "{expected:?} not in {error:?}");
        assert!(ids(&store, labels::SOURCE).is_empty());
    }
}

#[test]
fn what_an_attempt_extracted_is_linked_once() {
    let mut store = GraphStore::new();
    let written = record_in(&mut store, T, &attempt("a1"), NOW).expect("record");
    let entity = store.create_node("Entity");
    let other = store.create_node("Entity");

    link_extracted_in(&mut store, "a1", entity).expect("link");
    link_extracted_in(&mut store, "a1", entity).expect("again");
    link_extracted_in(&mut store, "a1", other).expect("other");

    let edges: Vec<(NodeId, String)> = store
        .get_outgoing_edge_targets_owned(written.attempt_id)
        .into_iter()
        .map(|(_, _, target, edge_type)| (target, edge_type.as_str().to_owned()))
        .collect();
    assert_eq!(
        edges,
        vec![
            (entity, labels::EXTRACTED.to_owned()),
            (other, labels::EXTRACTED.to_owned())
        ],
        "re-recording a chunk multiplied its provenance"
    );

    let error = link_extracted_in(&mut store, "absent", entity).expect_err("no such attempt");
    assert!(error.contains("no extraction attempt `absent`"), "{error}");
}

#[test]
fn every_node_written_here_is_agent_memory() {
    let mut store = GraphStore::new();
    let written = record_in(&mut store, T, &attempt("a1"), NOW).expect("record");
    let source = record_source_in(&mut store, T, URI, "v3", NOW).expect("source");

    // The claim the export exclusion and the publish gate rest on (#2242):
    // telemetry is recognised as memory by its label, with nothing to
    // configure at the call site.
    for id in [written.attempt_id, source] {
        let node = store.get_node(id).expect("the node");
        assert!(is_memory_node(node), "{:?} is not memory", node.labels);
    }
}

#[tokio::test]
async fn a_recorded_attempt_survives_a_restart_under_its_own_tenant() {
    const TENANT: &str = "tenant-a";

    /// Open the directory with `TENANT` registered, as the memory tests do:
    /// the registry is per-manager here, so a reopen registers it again.
    fn open(dir: &std::path::Path, tenant: &str) -> PersistenceManager {
        let pm = PersistenceManager::new(dir).expect("persistence");
        pm.tenants()
            .create_tenant(tenant.to_string(), tenant.to_string(), None)
            .ok();
        pm
    }

    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(open(dir.path(), TENANT));
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let writer = PersistedWriter::new(store.clone(), Some(pm.clone()));

    let written = record(&writer, TENANT, attempt("a1"))
        .await
        .expect("record");

    pm.checkpoint().unwrap();
    // The writer holds a handle to the manager, and the reopen needs the only
    // one.
    drop(writer);
    let pm = Arc::try_unwrap(pm).unwrap_or_else(|_| panic!("a handle is still alive"));
    drop(pm);
    let (nodes, _) = open(dir.path(), TENANT).recover(TENANT).expect("recover");

    let back = nodes
        .iter()
        .find(|n| n.id == written.attempt_id)
        .expect("the attempt did not come back");
    assert!(
        back.labels.iter().any(|l| l.as_str() == labels::ATTEMPT),
        "{:?}",
        back.labels
    );
}

// ------------------------------------------------- the Cypher procedures --

/// `CALL agent.extraction.record` for a minimal successful attempt.
fn call_record(id: &str, version: &str) -> String {
    format!(
        "CALL agent.extraction.record({{attempt_id: '{id}', signature_id: '{SIG}', \
           source_uri: '{URI}', source_version: '{version}', status: '{STATUS_SUCCESS}', \
           attempt: 1, terminal: true, elapsed_ms: 812, chunk_id: 'chunk-1', \
           feedback: '[]'}})"
    )
}

#[test]
fn the_procedure_records_an_attempt_and_says_whether_it_was_new() {
    let engine = samyama::query::QueryEngine::new();
    let mut store = GraphStore::new();

    let first = engine
        .execute_mut(&call_record("a1", "v3"), &mut store, T)
        .expect("record");
    assert_eq!(first.records.len(), 1);
    assert_eq!(
        first.records[0]
            .get("created")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::Boolean(true))
    );

    let again = engine
        .execute_mut(&call_record("a1", "v3"), &mut store, T)
        .expect("again");
    assert_eq!(
        again.records[0]
            .get("created")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::Boolean(false)),
        "the same attempt id was recorded as a second attempt"
    );
    assert_eq!(ids(&store, labels::ATTEMPT).len(), 1);

    // The source procedure, and what it declares.
    engine
        .execute_mut(
            &format!("CALL agent.extraction.source('{URI}', 'v4')"),
            &mut store,
            T,
        )
        .expect("source");
    assert_eq!(current_version(&store, URI).as_deref(), Some("v4"));

    // Readable back as ordinary graph data.
    let read = engine
        .execute(
            "MATCH (a:ExtractionAttempt) RETURN a.signature_id, a.status, a.attempt",
            &store,
        )
        .expect("read back");
    assert_eq!(
        read.records[0]
            .get("a.signature_id")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::String(SIG.into()))
    );
}

#[test]
fn the_procedure_refuses_a_field_it_does_not_know() {
    let engine = samyama::query::QueryEngine::new();
    let mut store = GraphStore::new();

    // A misspelt field must not become telemetry nobody reads.
    let error = engine
        .execute_mut(
            &format!(
                "CALL agent.extraction.record({{attempt_id: 'a1', signature_id: '{SIG}', \
                   source_uri: '{URI}', source_version: 'v3', status: 'success', \
                   elapsed_msec: 812}})"
            ),
            &mut store,
            T,
        )
        .expect_err("refused");
    let error = error.to_string();
    assert!(error.contains("elapsed_msec"), "{error}");
    assert!(ids(&store, labels::ATTEMPT).is_empty());

    // And unparseable diagnostics are refused rather than stored.
    let error = engine
        .execute_mut(
            &format!(
                "CALL agent.extraction.record({{attempt_id: 'a1', signature_id: '{SIG}', \
                   source_uri: '{URI}', source_version: 'v3', status: 'success', \
                   feedback: 'not json'}})"
            ),
            &mut store,
            T,
        )
        .expect_err("refused");
    assert!(error.to_string().contains("a JSON string"), "{error}");
    assert!(ids(&store, labels::ATTEMPT).is_empty());
}

#[test]
fn recording_extraction_telemetry_is_routed_to_the_write_path() {
    // Both write, so `Query::is_write` must route them and the read path must
    // refuse them: telemetry that silently did not persist would be worse
    // than none.
    for call in [
        "CALL agent.extraction.record({attempt_id: 'a1'})",
        "CALL agent.extraction.source('u', 'v')",
    ] {
        let parsed = samyama::query::parse_query(call).expect("parses");
        assert!(parsed.is_write(), "{call} is not routed as a write");
    }

    let engine = samyama::query::QueryEngine::new();
    let store = GraphStore::new();
    let error = engine
        .execute(&call_record("a1", "v3"), &store)
        .expect_err("the read path must refuse it");
    assert!(
        error.to_string().contains("needs the write path"),
        "{error}"
    );
}

// ----------------------------------------------------- attestation (#2130) --

use samyama::agent::extraction::{demos_for_signature, verified_demos, verify_in, ATTESTED_REWARD};

const INPUT: &str = r#"{"text":"Acme was founded in Pune."}"#;
const OUTPUT: &str = r#"{"entities":[{"name":"Acme","kind":"Organisation"}]}"#;

fn sha(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

/// A recorded, eligible attempt whose hashes match [`INPUT`]/[`OUTPUT`], with
/// its source declared current: everything `verify` insists on.
fn attestable(store: &mut GraphStore, id: &str) -> NodeId {
    record_source_in(store, T, URI, "v3", NOW).expect("source");
    let written = record_in(
        store,
        T,
        &Attempt {
            input_hash: sha(INPUT.as_bytes()),
            output_hash: Some(sha(OUTPUT.as_bytes())),
            ..attempt(id)
        },
        NOW,
    )
    .expect("record");
    // Reconciliation is the extractor's to declare; `record` never infers it.
    store
        .set_node_property(
            T,
            written.attempt_id,
            "document_eligible",
            PropertyValue::Boolean(true),
        )
        .unwrap();
    written.attempt_id
}

fn attest(
    store: &mut GraphStore,
    id: &str,
) -> Result<samyama::agent::extraction::Attested, String> {
    verify_in(
        store,
        T,
        id,
        INPUT,
        OUTPUT,
        "reviewer@example.test",
        NOW + 10,
    )
}

#[test]
fn attesting_a_clean_extraction_stores_the_demonstration_it_was_made_against() {
    let mut store = GraphStore::new();
    let a = attestable(&mut store, "a1");

    let done = attest(&mut store, "a1").expect("attested");
    assert!(done.created);
    assert_eq!(
        done.demo_id,
        sha(format!("a1:{}", sha(INPUT.as_bytes())).as_bytes()),
        "the demonstration is identified by the attempt and the input attested"
    );

    let d = done.demo;
    assert_eq!(
        text(&store, d, "demo_id").as_deref(),
        Some(done.demo_id.as_str())
    );
    assert_eq!(text(&store, d, "signature_id").as_deref(), Some(SIG));
    assert_eq!(text(&store, d, "contract_hash").as_deref(), Some("c0ffee"));
    assert_eq!(text(&store, d, "source_uri").as_deref(), Some(URI));
    assert_eq!(text(&store, d, "source_version").as_deref(), Some("v3"));
    assert_eq!(
        text(&store, d, "verified_by").as_deref(),
        Some("reviewer@example.test")
    );
    assert_eq!(flag(&store, d, "verified"), Some(true));
    assert_eq!(int(&store, d, "verified_at"), Some(NOW + 10));
    assert_eq!(
        store.node_property(d, "reward"),
        Some(PropertyValue::Float(ATTESTED_REWARD))
    );

    // Stored as given, so the text and the hash it was checked by cannot
    // disagree.
    assert_eq!(text(&store, d, "input_json").as_deref(), Some(INPUT));
    assert_eq!(text(&store, d, "output_json").as_deref(), Some(OUTPUT));

    // The attempt is now attested, and the demonstration names it.
    assert_eq!(flag(&store, a, "verified"), Some(true));
    let edges: Vec<(NodeId, String)> = store
        .get_outgoing_edge_targets_owned(d)
        .into_iter()
        .map(|(_, _, target, t)| (target, t.as_str().to_owned()))
        .collect();
    assert_eq!(edges, vec![(a, labels::DEMONSTRATES.to_owned())]);
}

#[test]
fn attesting_the_same_result_twice_confirms_the_one_demonstration() {
    let mut store = GraphStore::new();
    attestable(&mut store, "a1");
    let first = attest(&mut store, "a1").expect("first");
    let again = attest(&mut store, "a1").expect("again");

    assert_eq!(again.demo_id, first.demo_id);
    assert_eq!(again.demo, first.demo);
    assert!(
        !again.created,
        "a second signature made a second demonstration"
    );
    assert_eq!(ids(&store, labels::DEMO).len(), 1);
}

#[test]
fn a_revoked_demonstration_is_never_revived() {
    let mut store = GraphStore::new();
    attestable(&mut store, "a1");
    let done = attest(&mut store, "a1").expect("attested");

    // Retiring it keeps the record and withdraws the demonstration.
    store
        .set_node_property(T, done.demo, "verified", PropertyValue::Boolean(false))
        .unwrap();

    let error = attest(&mut store, "a1").expect_err("refused");
    assert!(error.contains("was revoked"), "{error}");
    assert!(
        error.contains("new extraction"),
        "the refusal must say what is actually required: {error}"
    );
    assert_eq!(flag(&store, done.demo, "verified"), Some(false), "revived");
}

/// One way an attestation can be wrong: what it is, how to make it so, and
/// what the refusal must say.
type Case = (&'static str, Box<dyn Fn(&mut GraphStore)>, &'static str);

#[test]
fn an_attestation_is_refused_unless_everything_about_it_holds() {
    // Each case leaves one requirement unmet; none may write a demonstration.
    let cases: Vec<Case> = vec![
        (
            "a failed extraction",
            Box::new(|s: &mut GraphStore| {
                let a = find(s, "a1");
                s.set_node_property(T, a, "status", PropertyValue::String("http_error".into()))
                    .unwrap();
            }),
            "only a success",
        ),
        (
            "an unreconciled document",
            Box::new(|s: &mut GraphStore| {
                let a = find(s, "a1");
                s.set_node_property(T, a, "document_eligible", PropertyValue::Boolean(false))
                    .unwrap();
            }),
            "not a clean complete-document extraction",
        ),
        (
            "an input that is not the one recorded",
            Box::new(|s: &mut GraphStore| {
                let a = find(s, "a1");
                s.set_node_property(T, a, "input_hash", PropertyValue::String("other".into()))
                    .unwrap();
            }),
            "not the input",
        ),
        (
            "an output that is not the one recorded",
            Box::new(|s: &mut GraphStore| {
                let a = find(s, "a1");
                s.set_node_property(T, a, "output_hash", PropertyValue::String("other".into()))
                    .unwrap();
            }),
            "not the output",
        ),
        (
            "a source that has moved on",
            Box::new(|s: &mut GraphStore| {
                record_source_in(s, T, URI, "v4", NOW).expect("newer version");
            }),
            "which is now at `v4`",
        ),
    ];

    for (what, break_it, expected) in cases {
        let mut store = GraphStore::new();
        attestable(&mut store, "a1");
        break_it(&mut store);
        let error = attest(&mut store, "a1").expect_err(what);
        assert!(
            error.contains(expected),
            "{what}: {expected:?} not in {error:?}"
        );
        assert!(ids(&store, labels::DEMO).is_empty(), "{what}: demo written");
    }

    // An unnamed verifier, an absent attempt, and text that is not JSON.
    let mut store = GraphStore::new();
    attestable(&mut store, "a1");
    for (input, output, by, expected) in [
        (INPUT, OUTPUT, "   ", "must name the person"),
        (INPUT, "not json", "r", "output is not JSON"),
        ("not json", OUTPUT, "r", "input is not JSON"),
    ] {
        let error = verify_in(&mut store, T, "a1", input, output, by, NOW).expect_err("refused");
        assert!(error.contains(expected), "{expected:?} not in {error:?}");
    }
    let error = verify_in(&mut store, T, "absent", INPUT, OUTPUT, "r", NOW).expect_err("refused");
    assert!(error.contains("no extraction attempt `absent`"), "{error}");
    assert!(ids(&store, labels::DEMO).is_empty());
}

#[test]
fn an_attempt_with_no_declared_source_cannot_be_attested() {
    // Not a stale source: no source at all. Refused for its own reason, so the
    // message does not claim a version it never saw.
    let mut store = GraphStore::new();
    let written = record_in(
        &mut store,
        T,
        &Attempt {
            input_hash: sha(INPUT.as_bytes()),
            output_hash: Some(sha(OUTPUT.as_bytes())),
            ..attempt("a1")
        },
        NOW,
    )
    .expect("record");
    store
        .set_node_property(
            T,
            written.attempt_id,
            "document_eligible",
            PropertyValue::Boolean(true),
        )
        .unwrap();

    let error = attest(&mut store, "a1").expect_err("refused");
    assert!(error.contains("no version of"), "{error}");
    assert!(ids(&store, labels::DEMO).is_empty());
}

#[test]
fn only_eligible_demonstrations_are_offered_for_a_signature_and_contract() {
    let mut store = GraphStore::new();

    // Three attested demonstrations over the same current source.
    attestable(&mut store, "a1");
    let keep = attest(&mut store, "a1").expect("a1");

    // A revoked one, and one whose verifier is blank, are not offered.
    attestable(&mut store, "a2");
    let revoked = verify_in(&mut store, T, "a2", INPUT, OUTPUT, "r", NOW).expect("a2");
    store
        .set_node_property(T, revoked.demo, "verified", PropertyValue::Boolean(false))
        .unwrap();

    attestable(&mut store, "a3");
    let unnamed = verify_in(&mut store, T, "a3", INPUT, OUTPUT, "r", NOW).expect("a3");
    store
        .set_node_property(
            T,
            unnamed.demo,
            "verified_by",
            PropertyValue::String("  ".into()),
        )
        .unwrap();

    let offered = verified_demos(&store, SIG, "c0ffee");
    assert_eq!(
        offered
            .iter()
            .map(|d| d.demo_id.clone())
            .collect::<Vec<_>>(),
        vec![keep.demo_id.clone()],
        "a revoked or unattributed demonstration was offered"
    );
    assert_eq!(
        offered[0].input,
        serde_json::json!({"text": "Acme was founded in Pune."})
    );
    assert_eq!(offered[0].verified_by, "reviewer@example.test");

    // Another signature or another contract gets nothing of this one's.
    assert!(verified_demos(&store, "smriti.other.v1", "c0ffee").is_empty());
    assert!(verified_demos(&store, SIG, "different-contract").is_empty());

    // Moving the source on withdraws it: a demonstration of a superseded
    // version is not a demonstration of the current one.
    record_source_in(&mut store, T, URI, "v9", NOW + 1).expect("newer");
    assert!(
        verified_demos(&store, SIG, "c0ffee").is_empty(),
        "a demonstration of a superseded source version was still offered"
    );

    // And the runner's own form of them.
    record_source_in(&mut store, T, URI, "v3", NOW + 2).expect("back");
    let demos = demos_for_signature(&store, SIG, "c0ffee");
    assert_eq!(demos.len(), 1);
    assert_eq!(
        demos[0].output,
        serde_json::json!({"entities":[{"name":"Acme","kind":"Organisation"}]})
    );
}

/// The attempt node with this `attempt_id`.
fn find(store: &GraphStore, attempt_id: &str) -> NodeId {
    ids(store, labels::ATTEMPT)
        .into_iter()
        .find(|&id| text(store, id, "attempt_id").as_deref() == Some(attempt_id))
        .expect("the attempt")
}

#[test]
fn the_attestation_procedures_run_from_cypher() {
    let engine = samyama::query::QueryEngine::new();
    let mut store = GraphStore::new();
    attestable(&mut store, "a1");

    let attested = engine
        .execute_mut(
            &format!(
                "CALL agent.extraction.verify('a1', '{INPUT}', '{OUTPUT}', 'reviewer@example.test')"
            ),
            &mut store,
            T,
        )
        .expect("verify");
    assert_eq!(
        attested.records[0]
            .get("created")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::Boolean(true))
    );

    let offered = engine
        .execute(
            &format!("CALL agent.extraction.demos('{SIG}', 'c0ffee')"),
            &store,
        )
        .expect("demos");
    assert_eq!(offered.records.len(), 1);
    assert_eq!(
        offered.records[0]
            .get("input_json")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::String(INPUT.into())),
        "the demonstration did not come back as it was attested"
    );
    assert_eq!(
        offered.records[0]
            .get("verified_by")
            .and_then(|v| v.as_property()),
        Some(&PropertyValue::String("reviewer@example.test".into()))
    );

    // `verify` writes, so the read path must refuse it; `demos` does not.
    assert!(
        samyama::query::parse_query("CALL agent.extraction.verify('a','b','c','d')")
            .expect("parses")
            .is_write()
    );
    assert!(!samyama::query::parse_query(&format!(
        "CALL agent.extraction.demos('{SIG}', 'c0ffee')"
    ))
    .expect("parses")
    .is_write());
}

#[test]
fn an_attestation_matches_the_bytes_recorded_not_a_reserialisation_of_them() {
    // The same JSON, written with incidental spacing. Re-serialising it would
    // produce different bytes and a different hash, so an attestation that
    // re-serialised would refuse this -- or, with the keys in another order,
    // accept it against bytes nobody inspected.
    const SPACED: &str = "{ \"text\" : \"Acme was founded in Pune.\" }";
    assert_ne!(
        SPACED,
        serde_json::to_string(&serde_json::from_str::<serde_json::Value>(SPACED).unwrap()).unwrap(),
        "the fixture no longer differs from its re-serialisation, so it proves nothing"
    );

    let mut store = GraphStore::new();
    record_source_in(&mut store, T, URI, "v3", NOW).expect("source");
    let written = record_in(
        &mut store,
        T,
        &Attempt {
            input_hash: sha(SPACED.as_bytes()),
            output_hash: Some(sha(OUTPUT.as_bytes())),
            ..attempt("a1")
        },
        NOW,
    )
    .expect("record");
    store
        .set_node_property(
            T,
            written.attempt_id,
            "document_eligible",
            PropertyValue::Boolean(true),
        )
        .unwrap();

    let done = verify_in(&mut store, T, "a1", SPACED, OUTPUT, "reviewer", NOW)
        .expect("the exact bytes recorded were refused");
    assert_eq!(
        text(&store, done.demo, "input_json").as_deref(),
        Some(SPACED),
        "the demonstration was stored as something other than what was attested"
    );
}
