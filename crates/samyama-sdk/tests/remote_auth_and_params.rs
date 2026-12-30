//! `RemoteClient::with_bearer_token` and `query_with_params` /
//! `query_readonly_with_params` against a credential-protected `HttpServer`
//! (#2292).

use std::collections::HashMap;
use std::sync::Arc;

use samyama::auth::Credential;
use samyama::graph::GraphStore;
use samyama::http::HttpServer;
use samyama_sdk::{EmbeddedClient, RemoteClient, SamyamaClient};
use tokio::sync::RwLock;

// SHA-256("foo") = 2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae
const TOKEN: &str = "foo";
const TOKEN_SHA256: &str =
    "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae";

fn params(json: serde_json::Value) -> HashMap<String, serde_json::Value> {
    serde_json::from_value(json).expect("an object")
}

async fn start_authed_server() -> String {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let cred = Credential::parse(&format!("ops:{TOKEN_SHA256}:roles=admin"))
        .expect("valid credential line")
        .expect("non-comment credential");
    let app = HttpServer::new(store, 0)
        .with_credentials(vec![cred])
        .router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn remote_client_authenticates_with_bearer_token_and_fails_without_it() {
    let url = start_authed_server().await;

    let unauthed = RemoteClient::new(&url);
    assert!(!unauthed.has_bearer_token());
    let err = unauthed
        .query_readonly("default", "RETURN 1 AS x")
        .await
        .expect_err("unauthenticated request should be rejected with 401");
    assert!(
        err.to_string().to_lowercase().contains("credential")
            || err.to_string().to_lowercase().contains("unauthorized")
            || err.to_string().contains("401")
            || err.to_string().to_lowercase().contains("bearer"),
        "unexpected unauthed error: {err}"
    );

    let authed = RemoteClient::new(&url).with_bearer_token(TOKEN);
    assert!(authed.has_bearer_token());
    authed
        .query("default", "CREATE (:Patient {id: 42, name: 'Ada'})")
        .await
        .expect("authenticated write succeeds");

    let status = authed.status().await.expect("authenticated status");
    assert_eq!(status.storage.nodes, 1);

    // Integer parameter lookup matches `{id: 42}`, whereas string `"42"` does not.
    let hit = authed
        .query_readonly_with_params(
            "default",
            "MATCH (p:Patient {id: $value}) RETURN p.name AS name",
            &params(serde_json::json!({ "value": 42 })),
        )
        .await
        .expect("bound integer lookup");
    assert_eq!(hit.records.len(), 1);
    assert_eq!(hit.records[0][0], serde_json::json!("Ada"));

    let miss = authed
        .query_readonly_with_params(
            "default",
            "MATCH (p:Patient {id: $value}) RETURN p.name AS name",
            &params(serde_json::json!({ "value": "42" })),
        )
        .await
        .expect("bound string lookup");
    assert!(miss.records.is_empty());

    // Streamed reads also carry the bearer token.
    let mut stream = authed
        .query_stream("default", "MATCH (p:Patient) RETURN p.id AS id")
        .await
        .expect("authenticated stream");
    assert_eq!(
        stream.next_row().await.expect("first row"),
        Some(vec![serde_json::json!(42)])
    );
    assert_eq!(stream.next_row().await.expect("end of stream"), None);
}

#[tokio::test]
async fn embedded_client_binds_typed_parameters() {
    let client = EmbeddedClient::new();
    client
        .query_with_params(
            "default",
            "CREATE (:Patient {id: $id, name: $name})",
            &params(serde_json::json!({ "id": 42, "name": "Ada" })),
        )
        .await
        .expect("parameterized create");

    let hit = client
        .query_readonly_with_params(
            "default",
            "MATCH (p:Patient {id: $value}) RETURN p.name AS name",
            &params(serde_json::json!({ "value": 42 })),
        )
        .await
        .expect("bound integer lookup");
    assert_eq!(hit.records, vec![vec![serde_json::json!("Ada")]]);

    let miss = client
        .query_readonly_with_params(
            "default",
            "MATCH (p:Patient {id: $value}) RETURN p.name AS name",
            &params(serde_json::json!({ "value": "42" })),
        )
        .await
        .expect("bound string lookup");
    assert!(miss.records.is_empty());
}
