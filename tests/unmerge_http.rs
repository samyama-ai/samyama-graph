//! `POST /api/snapshot/unmerge` (KG-10, #1796), the way CH-KG-DEDUP drives it:
//! two stores, a dedup import on `name`, then an un-merge by `{"name": ...}`,
//! with a persistence layer, so a restart must agree with the reply.

use std::sync::Arc;

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::persistence::PersistenceManager;
use samyama::snapshot::unmerge::MERGE_PROVENANCE_KEY;

const T: &str = "default";

fn snapshot_of(cypher: &str) -> Vec<u8> {
    let mut g = GraphStore::new();
    samyama::query::QueryEngine::new().execute_mut(cypher, &mut g, T).expect("fixture");
    let mut out = Vec::new();
    samyama::snapshot::export_tenant(&g, &mut out).expect("export");
    out
}

struct Server {
    state: samyama::http::server::AppState,
    pm: Arc<PersistenceManager>,
}

fn boot(dir: &std::path::Path) -> Server {
    let pm = Arc::new(PersistenceManager::new(dir).expect("persistence"));
    let mut store = GraphStore::new();
    pm.recover_into(T, &mut store).expect("recover");
    let state = samyama::http::server::AppState {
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
    };
    Server { state, pm }
}

fn stop(server: Server) {
    let Server { state, pm } = server;
    pm.flush().expect("flush");
    drop(state);
    assert_eq!(Arc::strong_count(&pm), 1, "something still holds the database");
    drop(pm);
}

fn app(state: &samyama::http::server::AppState) -> axum::Router {
    use axum::routing::post;
    use samyama::http::handler::{restore_snapshot_handler, unmerge_handler};
    axum::Router::new()
        .route("/api/snapshot/import", post(restore_snapshot_handler))
        .route("/api/snapshot/unmerge", post(unmerge_handler))
        .with_state(state.clone())
}

async fn send(
    state: &samyama::http::server::AppState,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (u16, serde_json::Value) {
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let res = app(state)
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
    (status, serde_json::from_slice(&b).unwrap_or(serde_json::Value::Null))
}

async fn import(state: &samyama::http::server::AppState, query: &str, bytes: &[u8]) -> (u16, serde_json::Value) {
    let boundary = "----samyamatestboundary";
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"file\"; filename=\"a.sgsnap\"\r\n\r\n",
    );
    body.extend_from_slice(bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    send(
        state,
        &format!("/api/snapshot/import{query}"),
        &format!("multipart/form-data; boundary={boundary}"),
        body,
    )
    .await
}

async fn unmerge(state: &samyama::http::server::AppState, body: serde_json::Value) -> (u16, serde_json::Value) {
    send(state, "/api/snapshot/unmerge", "application/json", body.to_string().into_bytes()).await
}

fn drugs(store: &GraphStore) -> Vec<(NodeId, Option<PropertyValue>)> {
    let mut out: Vec<_> = store
        .all_nodes()
        .into_iter()
        .filter(|n| n.labels.iter().any(|l| l.as_str() == "Drug"))
        .map(|n| (n.id, store.node_property(n.id, "name")))
        .collect();
    out.sort_by_key(|(id, _)| *id);
    out
}

fn pregabalins(store: &GraphStore) -> Vec<NodeId> {
    drugs(store)
        .into_iter()
        .filter(|(_, name)| *name == Some(PropertyValue::String("Pregabalin".into())))
        .map(|(id, _)| id)
        .collect()
}

const KG_A: &str = "CREATE (:Drug {name: 'Pregabalin', kgA_prop: 'side-effects'}), (:Drug {name: 'Aspirin', kgA_prop: 'x'})";
const KG_B: &str = "CREATE (:Drug {name: 'Pregabalin', kgB_prop: 'trials'}), (:Drug {name: 'Ibuprofen'})";

async fn merged_server(dir: &std::path::Path) -> Server {
    let server = boot(dir);
    server
        .state
        .mutate(T, |s| {
            samyama::query::QueryEngine::new().execute_mut(KG_B, s, T).expect("fixture");
        })
        .await;
    let (status, report) = import(&server.state, "?dedup_key=name", &snapshot_of(KG_A)).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["nodes_merged"], 1, "{report}");
    server
}

#[tokio::test]
async fn the_merge_record_survives_a_restart_and_the_unmerge_does_too() {
    let dir = tempfile::tempdir().unwrap();

    let server = merged_server(dir.path()).await;
    stop(server);

    // The record is a property like any other, so it was journalled with
    // the merge.
    let server = boot(dir.path());
    {
        let store = server.state.store.read().await;
        assert_eq!(drugs(&store).len(), 3);
        let p = pregabalins(&store)[0];
        assert!(matches!(
            store.node_property(p, MERGE_PROVENANCE_KEY),
            Some(PropertyValue::Array(ref items)) if items.len() == 1
        ));
    }

    let (status, body) = unmerge(&server.state, serde_json::json!({"name": "Pregabalin"})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["unmerged"]["properties_moved"], serde_json::json!(["kgA_prop"]));
    assert!(body["unmerged"]["record"]["absorbed_id"].as_u64().is_some(), "{body}");
    stop(server);

    let server = boot(dir.path());
    let store = server.state.store.read().await;
    assert_eq!(drugs(&store).len(), 4, "the absorbed Pregabalin is a node again");
    let ps = pregabalins(&store);
    assert_eq!(ps.len(), 2);
    let with = |key: &str| {
        ps.iter()
            .filter(|&&id| store.node_property(id, key).is_some())
            .count()
    };
    assert_eq!(with("kgA_prop"), 1);
    assert_eq!(with("kgB_prop"), 1);
    assert_eq!(with(MERGE_PROVENANCE_KEY), 0);
    for &id in &ps {
        assert!(
            store.node_property(id, "kgA_prop").is_none() || store.node_property(id, "kgB_prop").is_none(),
            "no node holds both sides any more"
        );
    }
    drop(store);
    stop(server);
}

#[tokio::test]
async fn by_node_id_and_the_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let server = merged_server(dir.path()).await;

    // Never merged: nothing to undo, and said so.
    let (status, body) = unmerge(&server.state, serde_json::json!({"name": "Ibuprofen"})).await;
    assert_eq!(status, 404, "{body}");
    let ibuprofen = drugs(&*server.state.store.read().await)
        .into_iter()
        .find(|(_, n)| *n == Some(PropertyValue::String("Ibuprofen".into())))
        .unwrap()
        .0;
    let (status, body) =
        unmerge(&server.state, serde_json::json!({"node_id": ibuprofen.as_u64()})).await;
    assert_eq!(status, 404, "{body}");
    assert!(body["error"].as_str().unwrap().contains("no merge record"), "{body}");

    // Nothing named at all.
    let (status, _) = unmerge(&server.state, serde_json::json!({})).await;
    assert_eq!(status, 400);
    let (status, _) = unmerge(&server.state, serde_json::json!({"node_id": "seven"})).await;
    assert_eq!(status, 400);

    // By id, then again: the second has nothing left.
    let p = pregabalins(&*server.state.store.read().await)[0];
    // `7.0` names node 7: JSON Schema counts it as an integer.
    let (status, body) =
        unmerge(&server.state, serde_json::json!({"node_id": p.as_u64() as f64})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["unmerged"]["merges_remaining"], 0);
    let (status, _) = unmerge(&server.state, serde_json::json!({"node_id": p.as_u64()})).await;
    assert_eq!(status, 404);
    stop(server);
}

#[tokio::test]
async fn two_merged_candidates_are_refused_with_their_ids() {
    let dir = tempfile::tempdir().unwrap();
    let server = boot(dir.path());
    server
        .state
        .mutate(T, |s| {
            samyama::query::QueryEngine::new()
                .execute_mut("CREATE (:Drug {name: 'X', id: 1}), (:Drug {name: 'X', id: 2})", s, T)
                .expect("fixture");
        })
        .await;
    // Merges on `id`, so both existing X nodes absorb one incoming node each.
    let (status, report) = import(
        &server.state,
        "?dedup_key=id",
        &snapshot_of("CREATE (:Drug {id: 1, a: 1}), (:Drug {id: 2, a: 2})"),
    )
    .await;
    assert_eq!(status, 200, "{report}");
    let (status, body) = unmerge(&server.state, serde_json::json!({"name": "X"})).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["node_ids"].as_array().unwrap().len(), 2);
    stop(server);
}

#[tokio::test]
async fn merge_provenance_false_records_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let server = boot(dir.path());
    server
        .state
        .mutate(T, |s| {
            samyama::query::QueryEngine::new().execute_mut(KG_B, s, T).expect("fixture");
        })
        .await;
    let (status, report) =
        import(&server.state, "?dedup_key=name&merge_provenance=false", &snapshot_of(KG_A)).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["nodes_merged"], 1);
    let p = pregabalins(&*server.state.store.read().await)[0];
    assert_eq!(server.state.store.read().await.node_property(p, MERGE_PROVENANCE_KEY), None);
    let (status, _) = unmerge(&server.state, serde_json::json!({"name": "Pregabalin"})).await;
    assert_eq!(status, 404);
    stop(server);
}
