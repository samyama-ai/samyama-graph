//! A hub's new reference snapshot replaces the old one on an edge node, and
//! the edge's own data stays (#2217, hub -> edge).
//!
//! The edge graph holds reference data (`:Asset`, from the hub) and local data
//! (`:Incident`, written on the device) linked to it. A replace must update
//! the assets in place, so the incidents stay linked to the same nodes, add
//! and remove assets as the hub did, and leave the incidents alone. A replace
//! that cannot finish must change nothing, and one that did must survive a
//! restart.

use std::sync::Arc;

use samyama::graph::{GraphStore, Label, NodeId, PropertyValue, WriteAdmission};
use samyama::persistence::PersistenceManager;
use samyama::snapshot::replace::replace_reference;

const T: &str = "default";

fn asset(s: &mut GraphStore, id: &str, site: &str) -> NodeId {
    let n = s.create_node("Asset");
    s.set_node_property(T, n, "id", id).unwrap();
    s.set_node_property(T, n, "site", site).unwrap();
    n
}

/// The hub's first reference graph, as it stands on the edge: pumps A and B
/// with A feeding B, and two local incidents, one on each.
fn edge_graph() -> (GraphStore, NodeId, NodeId) {
    let mut s = GraphStore::new();
    let a = asset(&mut s, "A", "north");
    let b = asset(&mut s, "B", "north");
    s.set_node_property(T, a, "retired_field", "old").unwrap();
    s.create_edge(a, b, "FEEDS").unwrap();
    for target in [a, b] {
        let i = s.create_node("Incident");
        s.set_node_property(T, i, "note", "vibration").unwrap();
        s.create_edge(i, target, "ON").unwrap();
    }
    (s, a, b)
}

/// The hub's next version: A moved site, B is gone, C is new and feeds A.
fn next_reference() -> GraphStore {
    let mut s = GraphStore::new();
    let a = asset(&mut s, "A", "south");
    let c = asset(&mut s, "C", "south");
    s.add_label_to_node(T, c, "Pump").unwrap();
    s.create_edge(c, a, "FEEDS").unwrap();
    s
}

fn by_id(s: &GraphStore, id: &str) -> Option<NodeId> {
    s.get_nodes_by_label(&Label::new("Asset"))
        .iter()
        .find(|n| s.node_property(n.id, "id") == Some(PropertyValue::String(id.into())))
        .map(|n| n.id)
}

/// Everything a reader could see, as text, to compare before and after.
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
        format!(
            "edge {}-{}->{}",
            e.source.as_u64(),
            e.edge_type.as_str(),
            e.target.as_u64()
        )
    }));
    out.sort();
    out
}

#[test]
fn the_reference_data_is_replaced_and_the_local_data_stays_linked() {
    let (mut s, a, _) = edge_graph();
    let stats = replace_reference(&mut s, &next_reference(), "id").unwrap();

    assert_eq!(
        (stats.nodes_updated, stats.nodes_added, stats.nodes_removed),
        (1, 1, 1),
        "{stats:?}"
    );
    assert_eq!(
        (stats.edges_removed, stats.edges_added),
        (1, 1),
        "{stats:?}"
    );
    assert_eq!(
        stats.local_edges_cut, 1,
        "the incident on B loses its target"
    );

    // A is the same node, so the incident on it is still on it.
    assert_eq!(by_id(&s, "A"), Some(a));
    assert_eq!(
        s.node_property(a, "site"),
        Some(PropertyValue::String("south".into()))
    );
    assert_eq!(
        s.node_property(a, "retired_field"),
        None,
        "the hub dropped it"
    );
    let on_a: Vec<_> = s
        .get_incoming_edges(a)
        .into_iter()
        .filter(|e| e.edge_type.as_str() == "ON")
        .collect();
    assert_eq!(on_a.len(), 1);

    // B's id may be reused by C, so B is looked for by its key.
    assert!(by_id(&s, "B").is_none());
    let c = by_id(&s, "C").expect("C added");
    assert!(s.get_node(c).unwrap().labels.contains(&Label::new("Pump")));
    let feeds: Vec<_> = s.get_outgoing_edges(c);
    assert_eq!(feeds.len(), 1);
    assert_eq!((feeds[0].edge_type.as_str(), feeds[0].target), ("FEEDS", a));
    assert!(
        s.get_outgoing_edges(a)
            .iter()
            .all(|e| e.edge_type.as_str() != "FEEDS"),
        "A->B went with the old version"
    );

    // Both incidents are still there, untouched.
    let incidents = s.get_nodes_by_label(&Label::new("Incident"));
    assert_eq!(incidents.len(), 2);
    assert!(incidents
        .iter()
        .all(|n| s.node_property(n.id, "note") == Some(PropertyValue::String("vibration".into()))));
}

#[test]
fn replacing_with_the_same_snapshot_twice_changes_nothing_the_second_time() {
    let (mut s, _, _) = edge_graph();
    let next = next_reference();
    replace_reference(&mut s, &next, "id").unwrap();
    let once = picture(&s);
    let stats = replace_reference(&mut s, &next, "id").unwrap();
    assert_eq!(
        (
            stats.nodes_added,
            stats.nodes_removed,
            stats.local_edges_cut
        ),
        (0, 0, 0)
    );
    assert_eq!(picture(&s), once);
}

#[test]
fn a_snapshot_that_cannot_be_matched_is_refused_before_anything_changes() {
    let (mut s, _, _) = edge_graph();
    let before = picture(&s);

    let mut twice = next_reference();
    asset(&mut twice, "A", "east");
    let e = replace_reference(&mut s, &twice, "id").unwrap_err();
    assert!(e.contains("share `id`"), "{e}");

    let mut keyless = next_reference();
    keyless.create_node("Asset");
    let e = replace_reference(&mut s, &keyless, "id").unwrap_err();
    assert!(e.contains("no string or integer `id`"), "{e}");

    assert_eq!(picture(&s), before);
}

#[test]
fn a_replace_that_fails_halfway_is_rolled_back_whole() {
    let (mut s, _, _) = edge_graph();
    let before = picture(&s);
    // By the time C is created, B and A->B are already gone: a quota with no
    // room for C fails the replace after it has started writing.
    let full = WriteAdmission {
        nodes_used: s.node_count() as u64,
        max_nodes: Some(s.node_count() as u64),
        edges_used: 0,
        max_edges: None,
    };
    let out = s.with_write_admission(Some(full), |s| {
        replace_reference(s, &next_reference(), "id")
    });
    assert!(out.is_err(), "{out:?}");
    assert_eq!(
        picture(&s),
        before,
        "B, A->B and A's old properties are all back"
    );
}

// --- Over HTTP, with persistence -------------------------------------------

fn state(pm: &Arc<PersistenceManager>) -> samyama::http::server::AppState {
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store).expect("recover");
    samyama::http::server::AppState {
        store: Arc::new(tokio::sync::RwLock::new(store)),
        engine: Arc::new(samyama::query::QueryEngine::new()),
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

async fn upload(
    state: &samyama::http::server::AppState,
    query: &str,
    bytes: &[u8],
) -> (u16, String) {
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    let boundary = "----samyamatestboundary";
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"r.sgsnap\"\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let app = axum::Router::new()
        .route(
            "/api/snapshot/import",
            axum::routing::post(samyama::http::handler::restore_snapshot_handler),
        )
        .with_state(state.clone());
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/snapshot/import?{query}"))
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status().as_u16();
    let b = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&b).into_owned())
}

fn export(s: &GraphStore) -> Vec<u8> {
    let mut out = Vec::new();
    samyama::snapshot::export_tenant(s, &mut out).unwrap();
    out
}

#[tokio::test]
async fn a_replace_over_http_survives_a_restart_and_a_bad_upload_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(PersistenceManager::new(dir.path()).unwrap());
    let st = state(&pm);

    // The first reference version arrives as an ordinary import; the
    // incidents are written locally after it.
    let (first, _, _) = edge_graph();
    let mut hub_v1 = first;
    for n in hub_v1
        .get_nodes_by_label(&Label::new("Incident"))
        .iter()
        .map(|n| n.id)
        .collect::<Vec<_>>()
    {
        hub_v1.delete_node(T, n).unwrap();
    }
    let (code, body) = upload(&st, "", &export(&hub_v1)).await;
    assert_eq!(code, 200, "{body}");
    st.mutate(T, |s| {
        let a = by_id(s, "A").unwrap();
        let i = s.create_node("Incident");
        s.create_edge(i, a, "ON").unwrap();
    })
    .await;

    let (code, body) = upload(&st, "replace_key=id", &export(&next_reference())).await;
    assert_eq!(code, 200, "{body}");
    assert!(
        body.contains("\"nodes_added\":1") && body.contains("\"nodes_removed\":1"),
        "{body}"
    );
    let after = picture(&*st.store.read().await);

    // Cut off half way: refused, and the graph is as the replace left it.
    let good = export(&next_reference());
    let (code, body) = upload(&st, "replace_key=id", &good[..good.len() / 2]).await;
    assert_eq!(code, 400, "{body}");
    assert!(body.contains("nothing was replaced"), "{body}");
    let (code, _) = upload(&st, "replace_key=id&dedup_key=id", &good).await;
    assert_eq!(code, 400);
    assert_eq!(picture(&*st.store.read().await), after);

    pm.flush().unwrap();
    drop(st);
    let st = state(&pm);
    let s = st.store.read().await;
    assert_eq!(picture(&s), after, "a restart recovers the replaced graph");
    let a = by_id(&s, "A").unwrap();
    assert_eq!(
        s.get_incoming_edges(a).len(),
        2,
        "the local incident and C's FEEDS"
    );
}
