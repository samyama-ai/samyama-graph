//! The server's query timeout stops a SQL statement (#2383). On its own because it
//! sets `SAMYAMA_QUERY_TIMEOUT` for the whole process.

use samyama::graph::{GraphStore, PropertyValue};

fn people(n: i64) -> GraphStore {
    let mut g = GraphStore::new();
    for i in 0..n {
        let id = g.create_node("P");
        g.set_node_property("default", id, "x", PropertyValue::Integer(i)).unwrap();
    }
    g
}

/// `SAMYAMA_QUERY_TIMEOUT` governs SQL without a tenant limit, on both interfaces.
/// The query compares 9,000,000 pairs, and none matches, so no row budget stops it.
#[tokio::test]
async fn the_server_timeout_stops_a_sql_query() {
    use samyama::protocol::{command::CommandHandler, RespValue};
    use tower::ServiceExt;

    std::env::set_var("SAMYAMA_QUERY_TIMEOUT", "1");
    let store = std::sync::Arc::new(tokio::sync::RwLock::new(people(3000)));
    let sql = "SELECT COUNT(*) FROM P a JOIN P b ON a.x + b.x < 0";

    let started = std::time::Instant::now();
    let app = samyama::http::HttpServer::new(store.clone(), 0).router();
    let request = axum::http::Request::post("/api/sql")
        .header("content-type", "application/sql")
        .body(axum::body::Body::from(sql))
        .unwrap();
    let status = app.oneshot(request).await.unwrap().status();
    let http = started.elapsed();

    let bulk = |s: &str| RespValue::BulkString(Some(s.as_bytes().to_vec()));
    let cmd = RespValue::Array(vec![bulk("GRAPH.SQL"), bulk("default"), bulk(sql)]);
    let reply = CommandHandler::new(None).handle_command(&cmd, &store, None).await;

    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "after {http:?}");
    assert!(matches!(&reply, RespValue::Error(m) if m.contains("timeout")), "{reply:?}");
}
