//! `query_with_params` / `query_readonly_with_params` in both clients (#2215).
//!
//! Values are bound as `$name`, never written into the query text. The remote
//! case runs against the engine's own HTTP router, so what the client sends is
//! what the server binds.

use std::collections::HashMap;
use std::sync::Arc;

use samyama::graph::GraphStore;
use samyama::http::HttpServer;
use samyama_sdk::{EmbeddedClient, RemoteClient, SamyamaClient};
use serde_json::{json, Value};
use tokio::sync::RwLock;

fn params(v: Value) -> HashMap<String, Value> {
    serde_json::from_value(v).expect("an object")
}

async fn names(client: &impl SamyamaClient, cypher: &str, p: Value) -> Vec<String> {
    let r = client
        .query_readonly_with_params("default", cypher, &params(p))
        .await
        .expect(cypher);
    r.records
        .iter()
        .map(|row| row[0].as_str().expect("a name").to_string())
        .collect()
}

async fn count(client: &impl SamyamaClient) -> u64 {
    let r = client
        .query_readonly("default", "MATCH (n) RETURN count(n)")
        .await
        .expect("count");
    r.records[0][0].as_u64().expect("an integer")
}

/// The same checks for any client.
async fn binds_values(client: &impl SamyamaClient) {
    // A write with bound values: the quote is stored as a character.
    client
        .query_with_params(
            "default",
            "CREATE (:P {id: $id, name: $name})",
            &params(json!({"id": 42, "name": "o'brien \"ob\""})),
        )
        .await
        .expect("create");
    client
        .query_with_params(
            "default",
            "CREATE (:P {id: $id, name: $name})",
            &params(json!({"id": "42", "name": "text"})),
        )
        .await
        .expect("create");
    assert_eq!(count(client).await, 2);

    let by_id = "MATCH (n:P {id: $v}) RETURN n.name";
    // 42 stays a number: it finds the integer, and "42" finds the string.
    assert_eq!(names(client, by_id, json!({"v": 42})).await, ["o'brien \"ob\""]);
    assert_eq!(names(client, by_id, json!({"v": "42"})).await, ["text"]);

    // A value cannot become syntax.
    let by_name = "MATCH (n:P) WHERE n.name = $v RETURN n.name";
    assert_eq!(
        names(client, by_name, json!({"v": "o'brien \"ob\""})).await,
        ["o'brien \"ob\""]
    );
    assert!(names(client, by_name, json!({"v": "x' OR 1=1 //"})).await.is_empty());
    let evil = json!({"v": "\"}) MATCH (m) DETACH DELETE m //"});
    assert!(names(client, by_name, evil.clone()).await.is_empty());
    assert_eq!(count(client).await, 2);

    // The read-only form still refuses a write, with or without params.
    let err = client
        .query_readonly_with_params(
            "default",
            "CREATE (:P {id: $id})",
            &params(json!({"id": 7})),
        )
        .await
        .expect_err("a write ran on the read-only path");
    assert!(!err.to_string().is_empty());
    assert_eq!(count(client).await, 2);

    // A parameter the statement uses but the caller did not send is an error,
    // not a silent null.
    client
        .query_readonly_with_params("default", by_id, &HashMap::new())
        .await
        .expect_err("an unbound $v was answered");
}

#[tokio::test]
async fn the_embedded_client_binds_params() {
    binds_values(&EmbeddedClient::new()).await;
}

#[tokio::test]
async fn the_remote_client_binds_params() {
    let store = Arc::new(RwLock::new(GraphStore::new()));
    let app = HttpServer::new(store, 0).router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    binds_values(&RemoteClient::new(&format!("http://{addr}"))).await;
}

/// A client outside this crate that implements only `query` keeps working
/// with no params, and is not silently handed values it would drop.
#[tokio::test]
async fn the_default_methods_refuse_params_they_cannot_bind() {
    struct Plain(EmbeddedClient);
    #[async_trait::async_trait]
    impl SamyamaClient for Plain {
        async fn query(&self, g: &str, c: &str) -> samyama_sdk::SamyamaResult<samyama_sdk::QueryResult> {
            self.0.query(g, c).await
        }
        async fn query_readonly(&self, g: &str, c: &str) -> samyama_sdk::SamyamaResult<samyama_sdk::QueryResult> {
            self.0.query_readonly(g, c).await
        }
        async fn delete_graph(&self, g: &str) -> samyama_sdk::SamyamaResult<()> {
            self.0.delete_graph(g).await
        }
        async fn list_graphs(&self) -> samyama_sdk::SamyamaResult<Vec<String>> {
            self.0.list_graphs().await
        }
        async fn status(&self) -> samyama_sdk::SamyamaResult<samyama_sdk::ServerStatus> {
            self.0.status().await
        }
        async fn ping(&self) -> samyama_sdk::SamyamaResult<String> {
            self.0.ping().await
        }
    }
    let c = Plain(EmbeddedClient::new());
    let none = HashMap::new();
    c.query_with_params("default", "CREATE (:Q)", &none).await.expect("no params");
    let r = c
        .query_readonly_with_params("default", "MATCH (q:Q) RETURN count(q)", &none)
        .await
        .expect("no params");
    assert_eq!(r.records[0][0].as_u64(), Some(1));

    let some = params(json!({"v": 1}));
    for err in [
        c.query_with_params("default", "RETURN $v", &some).await.expect_err("bound"),
        c.query_readonly_with_params("default", "RETURN $v", &some).await.expect_err("bound"),
    ] {
        assert!(err.to_string().contains("cannot bind parameters"), "{err}");
    }
}
