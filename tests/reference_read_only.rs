//! Reference data a hub sent down is read-only on the edge (#2217, hub -> edge).
//!
//! After a replace import, the snapshot's labels are reference labels. A local
//! write may not change a node carrying one, create one, give a local node one,
//! or touch a relationship between two of them: those are the hub's, and only
//! the next replace changes them. Local data, and local relationships to
//! reference nodes (`(:Incident)-[:ON]->(:Asset)`), stay writable. The rule
//! survives a restart, and a graph that never had a replace is unaffected.

use std::sync::Arc;

use samyama::graph::{GraphStore, Label, NodeId, PropertyValue, WriteAdmission};
use samyama::persistence::PersistenceManager;
use samyama::query::QueryEngine;
use samyama::snapshot::replace::replace_reference;

const T: &str = "default";

fn asset(s: &mut GraphStore, id: &str, site: &str) -> NodeId {
    let n = s.create_node("Asset");
    s.set_node_property(T, n, "id", id).unwrap();
    s.set_node_property(T, n, "site", site).unwrap();
    n
}

/// The hub's reference graph: A feeds B.
fn hub(site: &str) -> GraphStore {
    let mut s = GraphStore::new();
    let a = asset(&mut s, "A", site);
    let b = asset(&mut s, "B", site);
    s.create_edge(a, b, "FEEDS").unwrap();
    s
}

/// An edge graph after the hub's first replace, with one local incident on A.
fn edge() -> GraphStore {
    let mut s = GraphStore::new();
    replace_reference(&mut s, &hub("north"), "id").unwrap();
    let e = QueryEngine::new();
    e.execute_mut(
        "MATCH (a:Asset {id: 'A'}) CREATE (:Incident {note: 'vibration'})-[:ON]->(a)",
        &mut s,
        T,
    )
    .unwrap();
    s
}

fn picture(s: &GraphStore) -> Vec<String> {
    let mut out: Vec<String> = s
        .all_nodes()
        .iter()
        .map(|n| {
            let mut labels: Vec<_> = n.labels.iter().map(|l| l.as_str().to_string()).collect();
            labels.sort();
            let mut props: Vec<_> = s.node_properties_full(n.id).into_iter().collect();
            props.sort_by(|a, b| a.0.cmp(&b.0));
            format!("node {} {labels:?} {props:?}", n.id.as_u64())
        })
        .collect();
    out.extend(s.all_edges().iter().map(|e| {
        let mut props: Vec<_> = e
            .properties
            .iter()
            .map(|(k, v)| format!("{k}={v:?}"))
            .collect();
        props.sort();
        format!(
            "edge {}-{}->{} {props:?}",
            e.source.as_u64(),
            e.edge_type.as_str(),
            e.target.as_u64()
        )
    }));
    out.sort();
    out
}

fn site_of_a(s: &GraphStore) -> Option<PropertyValue> {
    let a = s
        .get_nodes_by_label(&Label::new("Asset"))
        .iter()
        .find(|n| s.node_property(n.id, "id") == Some(PropertyValue::String("A".into())))
        .map(|n| n.id)?;
    s.node_property(a, "site")
}

#[test]
fn every_kind_of_local_write_to_reference_data_is_refused() {
    let mut s = edge();
    let e = QueryEngine::new();
    let before = picture(&s);
    let writes = [
        // A reference node's properties, set, nulled, removed or replaced.
        "MATCH (a:Asset {id: 'A'}) SET a.site = 'south'",
        "MATCH (a:Asset {id: 'A'}) SET a.site = null",
        "MATCH (a:Asset {id: 'A'}) REMOVE a.site",
        "MATCH (a:Asset {id: 'A'}) SET a = {id: 'A'}",
        "MATCH (a:Asset {id: 'A'}) SET a += {extra: 1}",
        // Its labels.
        "MATCH (a:Asset {id: 'A'}) SET a:Retired",
        "MATCH (a:Asset {id: 'A'}) REMOVE a:Asset",
        // The node itself.
        "MATCH (a:Asset {id: 'A'}) DETACH DELETE a",
        // A new node under a reference label, by CREATE or MERGE, and a local
        // node taking one.
        "CREATE (:Asset {id: 'Z'})",
        "MERGE (:Asset {id: 'Z'})",
        "MATCH (i:Incident) SET i:Asset",
        // A relationship between two reference nodes: created, deleted, or
        // its properties written.
        "MATCH (a:Asset {id: 'A'}), (b:Asset {id: 'B'}) CREATE (b)-[:FEEDS]->(a)",
        "MATCH (:Asset)-[r:FEEDS]->(:Asset) DELETE r",
        "MATCH (:Asset)-[r:FEEDS]->(:Asset) SET r.weight = 1",
    ];
    for q in writes {
        let err = e.execute_mut(q, &mut s, T).expect_err(q).to_string();
        assert!(err.contains("ReadOnlyReference"), "{q}: {err}");
        assert_eq!(picture(&s), before, "{q} changed the graph");
    }
}

#[test]
fn local_data_and_its_links_to_reference_data_stay_writable() {
    let mut s = edge();
    let e = QueryEngine::new();
    for q in [
        "MATCH (i:Incident) SET i.note = 'bearing', i.severity = 2",
        "MATCH (i:Incident) REMOVE i.severity",
        "MATCH (b:Asset {id: 'B'}) CREATE (:Incident {note: 'leak'})-[:ON]->(b)",
        "MATCH (i:Incident {note: 'leak'})-[r:ON]->(:Asset) SET r.reported_by = 'op-7'",
        "MATCH (i:Incident {note: 'leak'})-[r:ON]->(:Asset) DELETE r",
        "MATCH (i:Incident {note: 'leak'}) DELETE i",
        "MATCH (i:Incident) DETACH DELETE i",
    ] {
        e.execute_mut(q, &mut s, T)
            .unwrap_or_else(|err| panic!("{q}: {err}"));
    }
    assert!(s.get_nodes_by_label(&Label::new("Incident")).is_empty());
    assert_eq!(
        s.get_nodes_by_label(&Label::new("Asset")).len(),
        2,
        "the reference data is untouched"
    );
}

#[test]
fn only_the_next_replace_changes_it_and_the_labels_follow_the_hub() {
    let mut s = edge();
    let e = QueryEngine::new();

    // The hub's next version changes A: the replace may.
    replace_reference(&mut s, &hub("south"), "id").unwrap();
    assert_eq!(site_of_a(&s), Some(PropertyValue::String("south".into())));
    assert!(e
        .execute_mut("MATCH (a:Asset {id: 'A'}) SET a.site = 'x'", &mut s, T)
        .is_err());

    // A hub that now sends only SOPs: assets are no longer its data, so they
    // are local again, and the SOPs are read-only.
    let mut sops = GraphStore::new();
    let p = sops.create_node("Sop");
    sops.set_node_property(T, p, "id", "SOP-HVAC-07").unwrap();
    replace_reference(&mut s, &sops, "id").unwrap();
    assert_eq!(s.reference_labels(), vec![Label::new("Sop")]);
    e.execute_mut("MATCH (a:Asset {id: 'A'}) SET a.site = 'west'", &mut s, T)
        .unwrap();
    assert_eq!(site_of_a(&s), Some(PropertyValue::String("west".into())));
    let err = e
        .execute_mut("MATCH (p:Sop) SET p.version = 'v5'", &mut s, T)
        .unwrap_err();
    assert!(err.to_string().contains("ReadOnlyReference"), "{err}");
}

#[test]
fn a_second_replace_that_fails_halfway_still_rolls_back_whole() {
    // The rollback puts reference data back through the guarded setters, with
    // reference labels already in force from the first replace.
    let mut s = edge();
    let before = picture(&s);
    let mut next = hub("south");
    let c = asset(&mut next, "C", "south");
    let a = next
        .get_nodes_by_label(&Label::new("Asset"))
        .iter()
        .find(|n| next.node_property(n.id, "id") == Some(PropertyValue::String("A".into())))
        .map(|n| n.id)
        .unwrap();
    next.create_edge(c, a, "FEEDS").unwrap();
    let full = WriteAdmission {
        nodes_used: s.node_count() as u64,
        max_nodes: Some(s.node_count() as u64),
        edges_used: 0,
        max_edges: None,
    };
    let out = s.with_write_admission(Some(full), |s| replace_reference(s, &next, "id"));
    assert!(out.is_err(), "{out:?}");
    assert_eq!(picture(&s), before);
    assert_eq!(s.reference_labels(), vec![Label::new("Asset")]);
    assert!(
        QueryEngine::new()
            .execute_mut("MATCH (a:Asset {id: 'A'}) SET a.site = 'x'", &mut s, T)
            .is_err(),
        "still read-only after the rollback"
    );
}

#[test]
fn a_graph_that_never_had_a_replace_is_unaffected() {
    let mut s = hub("north");
    let e = QueryEngine::new();
    assert!(s.reference_labels().is_empty());
    e.execute_mut("MATCH (a:Asset {id: 'A'}) SET a.site = 'south'", &mut s, T)
        .unwrap();
    e.execute_mut("MATCH (:Asset)-[r:FEEDS]->(:Asset) DELETE r", &mut s, T)
        .unwrap();
    e.execute_mut("CREATE (:Asset {id: 'Z'})", &mut s, T)
        .unwrap();
    assert_eq!(s.get_nodes_by_label(&Label::new("Asset")).len(), 3);
}

// --- Over HTTP, with persistence -------------------------------------------

fn state(pm: &Arc<PersistenceManager>) -> samyama::http::server::AppState {
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store).expect("recover");
    samyama::http::server::AppState {
        store: Arc::new(tokio::sync::RwLock::new(store)),
        engine: Arc::new(QueryEngine::new()),
        data_path: None,
        tenant_manager: None,
        embed_pipeline: None,
        embed_cache: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        persistence: Some(pm.clone()),
        snapshot_key: None,
        transactions: Default::default(),
        query_catalogs: Default::default(),
    }
}

async fn post(
    state: &samyama::http::server::AppState,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (u16, String) {
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    let app = axum::Router::new()
        .route(
            "/api/snapshot/import",
            axum::routing::post(samyama::http::handler::restore_snapshot_handler),
        )
        .route(
            "/api/query",
            axum::routing::post(samyama::http::handler::query_handler),
        )
        .route(
            "/api/import/json",
            axum::routing::post(samyama::http::handler::import_json_handler),
        )
        .with_state(state.clone());
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status().as_u16();
    let b = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&b).into_owned())
}

async fn replace(state: &samyama::http::server::AppState, s: &GraphStore) -> (u16, String) {
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(s, &mut bytes).unwrap();
    let boundary = "----samyamatestboundary";
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"r.sgsnap\"\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(&bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    post(
        state,
        "/api/snapshot/import?replace_key=id",
        &format!("multipart/form-data; boundary={boundary}"),
        body,
    )
    .await
}

async fn query(state: &samyama::http::server::AppState, q: &str) -> (u16, String) {
    let body = serde_json::to_vec(&serde_json::json!({ "query": q })).unwrap();
    post(state, "/api/query", "application/json", body).await
}

#[tokio::test]
async fn over_http_a_local_write_is_refused_and_the_rule_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
    let st = state(&pm);

    let (code, body) = replace(&st, &hub("north")).await;
    assert_eq!(code, 200, "{body}");
    let (code, body) = query(&st, "MATCH (a:Asset {id: 'A'}) SET a.site = 'south'").await;
    assert!((400..500).contains(&code), "{code} {body}");
    assert!(body.contains("ReadOnlyReference"), "{body}");
    let (code, body) = query(
        &st,
        "MATCH (a:Asset {id: 'A'}) CREATE (:Incident {note: 'x'})-[:ON]->(a)",
    )
    .await;
    assert_eq!(code, 200, "a local incident on a reference asset: {body}");
    let import = serde_json::to_vec(&serde_json::json!({
        "label": "Asset",
        "nodes": [{ "id": "Z" }],
    }))
    .unwrap();
    let (code, body) = post(&st, "/api/import/json", "application/json", import).await;
    assert!(
        (400..500).contains(&code) && body.contains("ReadOnlyReference"),
        "{code} {body}"
    );
    assert_eq!(
        st.store
            .read()
            .await
            .get_nodes_by_label(&Label::new("Asset"))
            .len(),
        2
    );

    pm.flush().unwrap();
    drop(st);
    let st = state(&pm);
    assert_eq!(
        st.store.read().await.reference_labels(),
        vec![Label::new("Asset")]
    );
    let (code, body) = query(&st, "MATCH (a:Asset {id: 'A'}) SET a.site = 'south'").await;
    assert!(
        body.contains("ReadOnlyReference"),
        "after a restart: {code} {body}"
    );
    assert_eq!(
        site_of_a(&*st.store.read().await),
        Some(PropertyValue::String("north".into()))
    );
}

/// The read-only rule belongs to the store a replace fed, not to its data. An
/// export of that store, imported plainly elsewhere, is ordinary local data
/// there: a plain import does not make anything read-only, and only a replace
/// says which labels are reference labels. The catalog line is also read by
/// older importers, which cannot decode a variant they do not know.
#[test]
fn an_export_of_an_edge_is_ordinary_data_after_a_plain_import() {
    let s = edge();
    assert_eq!(s.reference_labels(), vec![Label::new("Asset")]);
    let mut bytes = Vec::new();
    samyama::snapshot::export_tenant(&s, &mut bytes).unwrap();

    let mut other = GraphStore::new();
    samyama::snapshot::import_tenant(&mut other, &bytes[..]).unwrap();
    assert!(other.reference_labels().is_empty(), "{:?}", other.reference_labels());
    QueryEngine::new()
        .execute_mut("MATCH (a:Asset {id: 'A'}) SET a.site = 'south'", &mut other, T)
        .expect("a plain import leaves the data writable");
    assert_eq!(site_of_a(&other), Some(PropertyValue::String("south".into())));
}
