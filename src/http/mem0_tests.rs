//! The Mem0-compatible routes, end to end through the shipped router (#2134).
//!
//! Every test builds `HttpServer::router()` -- the stack a client meets, with
//! its credential, read-only and error-body layers -- over an in-memory store,
//! so nothing outside the process is needed.

use super::*;
use crate::auth::Credential;
use crate::http::server::HttpServer;
use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower::util::ServiceExt;

/// sha256("test").
const D: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

fn store() -> Arc<RwLock<GraphStore>> {
    Arc::new(RwLock::new(GraphStore::new()))
}

fn app(s: &Arc<RwLock<GraphStore>>) -> Router {
    HttpServer::new(Arc::clone(s), 0).router()
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    call_as(app, method, uri, body, None).await
}

async fn call_as(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    let req = match body {
        Some(v) => b
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => b.body(Body::empty()).unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let v = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, v)
}

async fn add(app: &Router, body: Value) -> Vec<Value> {
    let (s, v) = call(app, "POST", "/v1/memories/", Some(body)).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v["results"].as_array().unwrap().clone()
}

async fn search(app: &Router, body: Value) -> Vec<Value> {
    let (s, v) = call(app, "POST", "/v1/memories/search/", Some(body)).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v["results"].as_array().unwrap().clone()
}

async fn list(app: &Router, query: &str) -> Vec<Value> {
    let (s, v) = call(app, "GET", &format!("/v1/memories/?{query}"), None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v["results"].as_array().unwrap().clone()
}

fn memories(results: &[Value]) -> Vec<String> {
    let mut out: Vec<String> = results
        .iter()
        .map(|r| r["memory"].as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn add_list_and_search_answer_in_mem0_shape() {
    let s = store();
    let app = app(&s);
    let added = add(
        &app,
        json!({
            "messages": [
                {"role": "system", "content": "You are a helpful assistant."},
                {"role": "user", "content": "I am vegetarian and I love pizza"},
                {"role": "assistant", "content": "Noted: vegetarian pizza lover"}
            ],
            "user_id": "alice",
            "metadata": {"category": "food", "n": 3}
        }),
    )
    .await;
    // The system message is not a memory, as in Mem0.
    assert_eq!(added.len(), 2, "{added:?}");
    for a in &added {
        assert_eq!(a["event"], "ADD");
        assert!(a["id"].as_str().unwrap().parse::<u64>().is_ok(), "{a}");
    }
    assert_eq!(added[0]["memory"], "I am vegetarian and I love pizza");
    assert_eq!(added[0]["role"], "user");
    assert_eq!(added[1]["role"], "assistant");

    let all = list(&app, "user_id=alice").await;
    assert_eq!(all.len(), 2);
    for m in &all {
        for key in [
            "id",
            "memory",
            "metadata",
            "user_id",
            "agent_id",
            "run_id",
            "created_at",
            "updated_at",
        ] {
            assert!(m.get(key).is_some(), "{key} missing from {m}");
        }
        assert_eq!(m["user_id"], "alice");
        assert_eq!(m["agent_id"], Value::Null);
        assert_eq!(m["metadata"], json!({"category": "food", "n": 3}));
        assert!(m["created_at"].as_str().unwrap().ends_with('Z'), "{m}");
    }

    let hits = search(&app, json!({"query": "pizza", "user_id": "alice"})).await;
    assert_eq!(
        memories(&hits),
        vec![
            "I am vegetarian and I love pizza",
            "Noted: vegetarian pizza lover"
        ]
    );
    for h in &hits {
        let score = h["score"].as_f64().unwrap();
        assert!(score > 0.0 && score <= 1.0, "{h}");
        assert_eq!(h["user_id"], "alice");
        assert_eq!(h["metadata"]["category"], "food");
    }
    // `limit` is honoured.
    let one = search(
        &app,
        json!({"query": "pizza", "user_id": "alice", "limit": 1}),
    )
    .await;
    assert_eq!(one.len(), 1);

    // One by id.
    let id = added[0]["id"].as_str().unwrap();
    let (st, m) = call(&app, "GET", &format!("/v1/memories/{id}/"), None).await;
    assert_eq!(st, StatusCode::OK, "{m}");
    assert_eq!(m["memory"], "I am vegetarian and I love pizza");
    assert_eq!(m["id"], id);

    // A memory added here is Smriti memory: Cypher's `recall`, scoped to the
    // same user, finds it.
    let store = s.read().await;
    let recalled = smriti::recall(
        &store,
        &RecallQuery {
            text: Some("vegetarian".into()),
            scope: Some(MemoryScope {
                user_id: Some("alice".into()),
                ..MemoryScope::default()
            }),
            ..RecallQuery::default()
        },
    )
    .unwrap();
    assert_eq!(recalled.len(), 2, "{recalled:?}");
}

#[tokio::test]
async fn one_users_memories_never_reach_another_user() {
    let s = store();
    let app = app(&s);
    add(
        &app,
        json!({"messages": "I love pizza margherita", "user_id": "alice"}),
    )
    .await;
    add(&app, json!({"messages": "I love pasta", "user_id": "bob"})).await;

    let bob = search(
        &app,
        json!({"query": "love pizza margherita", "user_id": "bob"}),
    )
    .await;
    assert_eq!(memories(&bob), vec!["I love pasta"]);
    assert_eq!(
        memories(&list(&app, "user_id=bob").await),
        vec!["I love pasta"]
    );
    assert_eq!(
        memories(&list(&app, "user_id=alice").await),
        vec!["I love pizza margherita"]
    );
    // A filter naming alice does not widen bob's search: both must hold.
    let both = search(
        &app,
        json!({"query": "love", "user_id": "bob", "filters": {"user_id": "alice"}}),
    )
    .await;
    assert!(both.is_empty(), "{both:?}");
    // Nobody's memory for a user that has none.
    assert!(search(&app, json!({"query": "love", "user_id": "carol"}))
        .await
        .is_empty());
    assert!(list(&app, "user_id=carol").await.is_empty());
}

#[tokio::test]
async fn agent_and_run_ids_narrow_the_scope() {
    let s = store();
    let app = app(&s);
    add(
        &app,
        json!({"messages": "pizza on monday", "user_id": "alice", "run_id": "r1"}),
    )
    .await;
    add(
        &app,
        json!({"messages": "pizza on tuesday", "user_id": "alice", "run_id": "r2"}),
    )
    .await;
    add(
        &app,
        json!({"messages": "the user prefers green tea", "agent_id": "bot"}),
    )
    .await;
    add(
        &app,
        json!({"messages": "tea ceremony notes", "agent_id": "bot", "run_id": "r9"}),
    )
    .await;

    let r1 = search(
        &app,
        json!({"query": "pizza", "user_id": "alice", "run_id": "r1"}),
    )
    .await;
    assert_eq!(memories(&r1), vec!["pizza on monday"]);
    assert_eq!(r1[0]["run_id"], "r1");
    let alice = search(&app, json!({"query": "pizza", "user_id": "alice"})).await;
    assert_eq!(alice.len(), 2);
    assert_eq!(
        memories(&list(&app, "run_id=r2").await),
        vec!["pizza on tuesday"]
    );

    let bot = search(&app, json!({"query": "tea", "agent_id": "bot"})).await;
    assert_eq!(
        memories(&bot),
        vec!["tea ceremony notes", "the user prefers green tea"]
    );
    assert_eq!(
        bot.iter().find(|m| m["run_id"].is_null()).unwrap()["agent_id"],
        "bot"
    );
    assert!(search(&app, json!({"query": "tea", "agent_id": "other"}))
        .await
        .is_empty());
    // A run id alone finds what was written in that run, and no more.
    let r9 = search(&app, json!({"query": "tea", "run_id": "r9"})).await;
    assert_eq!(memories(&r9), vec!["tea ceremony notes"]);
    // Ids given in `filters` count like top-level ones.
    let f = search(
        &app,
        json!({"query": "tea", "filters": {"agent_id": "bot", "run_id": "r9"}}),
    )
    .await;
    assert_eq!(memories(&f), vec!["tea ceremony notes"]);
}

#[tokio::test]
async fn metadata_filters_select_on_the_stored_metadata() {
    let s = store();
    let app = app(&s);
    add(
        &app,
        json!({"messages": "likes pizza", "user_id": "u", "metadata": {"topic": "food"}}),
    )
    .await;
    add(&app, json!({"messages": "likes pizza documentaries", "user_id": "u", "metadata": {"topic": "film"}})).await;
    let food = search(
        &app,
        json!({"query": "pizza", "user_id": "u", "filters": {"topic": "food"}}),
    )
    .await;
    assert_eq!(memories(&food), vec!["likes pizza"]);
    let (st, v) = call(
        &app,
        "POST",
        "/v1/memories/search/",
        Some(json!({"query": "pizza", "user_id": "u", "filters": {"AND": [{"topic": "food"}]}})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{v}");
}

#[tokio::test]
async fn a_request_without_an_identifier_is_a_400() {
    let s = store();
    let app = app(&s);
    for (method, uri, body) in [
        ("POST", "/v1/memories/", Some(json!({"messages": "hello"}))),
        (
            "POST",
            "/v1/memories/",
            Some(json!({"messages": "hello", "user_id": ""})),
        ),
        (
            "POST",
            "/v1/memories/",
            Some(json!({"messages": "hello", "agent_id": "   "})),
        ),
        (
            "POST",
            "/v1/memories/",
            Some(json!({"messages": "hello", "run_id": "x".repeat(257)})),
        ),
        (
            "POST",
            "/v1/memories/search/",
            Some(json!({"query": "hello"})),
        ),
        (
            "POST",
            "/v1/memories/search/",
            Some(json!({"query": "hello", "limit": 0, "user_id": "a"})),
        ),
        ("POST", "/v1/memories/", Some(json!({"user_id": "a"}))),
        ("GET", "/v1/memories/", None),
        ("GET", "/v1/memories/?limit=5", None),
    ] {
        let (st, v) = call(&app, method, uri, body.clone()).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{method} {uri} {body:?}: {v}");
        assert!(v["error"].is_string(), "{v}");
    }
    assert_eq!(
        s.read().await.node_count(),
        0,
        "a refused add wrote something"
    );
}

#[tokio::test]
async fn a_deleted_memory_is_gone() {
    let s = store();
    let app = app(&s);
    let added = add(&app, json!({"messages": "forget me", "user_id": "alice"})).await;
    let id = added[0]["id"].as_str().unwrap().to_string();
    let (st, v) = call(&app, "DELETE", &format!("/v1/memories/{id}/"), None).await;
    assert_eq!(st, StatusCode::OK, "{v}");
    assert_eq!(v, json!({"message": "Memory deleted successfully"}));
    let (st, _) = call(&app, "GET", &format!("/v1/memories/{id}/"), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert!(list(&app, "user_id=alice").await.is_empty());
    assert!(search(&app, json!({"query": "forget", "user_id": "alice"}))
        .await
        .is_empty());
    let (st, _) = call(&app, "DELETE", &format!("/v1/memories/{id}/"), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(s.read().await.node_count(), 0);
}

#[tokio::test]
async fn only_this_apis_memories_can_be_read_or_deleted_by_id() {
    let s = store();
    let app = app(&s);
    let (person, episode) = {
        let mut g = s.write().await;
        let person = g.create_node("Person");
        // An episode written through Smriti directly, not through this API.
        let input = RememberInput {
            episode: EpisodeInput {
                session_id: "s".into(),
                content: "written by cypher".into(),
                user_id: Some("alice".into()),
                ..EpisodeInput::default()
            },
            ..RememberInput::default()
        };
        let episode = smriti::remember_in(&mut g, GRAPH, &input, 1)
            .unwrap()
            .episode_id;
        (person, episode)
    };
    for id in [
        person.as_u64().to_string(),
        episode.as_u64().to_string(),
        "nope".into(),
        "99999".into(),
    ] {
        let (st, v) = call(&app, "DELETE", &format!("/v1/memories/{id}"), None).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "DELETE {id}: {v}");
        let (st, _) = call(&app, "GET", &format!("/v1/memories/{id}"), None).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "GET {id}");
    }
    let g = s.read().await;
    assert!(
        g.has_node(person) && g.has_node(episode),
        "a refused delete removed a node"
    );
    drop(g);
    assert!(list(&app, "user_id=alice").await.is_empty());
}

#[tokio::test]
async fn quotes_backslashes_and_unicode_are_stored_as_sent() {
    let s = store();
    let app = app(&s);
    let text = "it's \"quoted\" \\ back'); MATCH (n) DETACH DELETE n // 日本語 🍕";
    let added = add(
        &app,
        json!({"messages": [{"role": "user", "content": text}], "user_id": "o'neil \"x\""}),
    )
    .await;
    assert_eq!(added[0]["memory"], text);
    let all = list(&app, "user_id=o%27neil%20%22x%22").await;
    assert_eq!(all.len(), 1);
    assert_eq!(all[0]["memory"], text);
    assert_eq!(all[0]["user_id"], "o'neil \"x\"");
    let hits = search(&app, json!({"query": "日本語", "user_id": "o'neil \"x\""})).await;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["memory"], text);
    // A query with nothing to match on finds nothing rather than failing.
    assert!(
        search(&app, json!({"query": "?!", "user_id": "o'neil \"x\""}))
            .await
            .is_empty()
    );
    assert_eq!(s.read().await.node_count(), 1);
}

#[tokio::test]
async fn every_route_answers_with_and_without_the_trailing_slash() {
    let s = store();
    let app = app(&s);
    let mut ids = Vec::new();
    for uri in ["/v1/memories", "/v1/memories/"] {
        let (st, v) = call(
            &app,
            "POST",
            uri,
            Some(json!({"messages": "slash test", "user_id": "u"})),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "POST {uri}: {v}");
        ids.push(v["results"][0]["id"].as_str().unwrap().to_string());
        let (st, v) = call(&app, "GET", &format!("{uri}?user_id=u"), None).await;
        assert_eq!(st, StatusCode::OK, "GET {uri}: {v}");
    }
    for uri in ["/v1/memories/search", "/v1/memories/search/"] {
        let (st, v) = call(
            &app,
            "POST",
            uri,
            Some(json!({"query": "slash", "user_id": "u"})),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "POST {uri}: {v}");
        assert_eq!(v["results"].as_array().unwrap().len(), 2);
    }
    for (id, slash) in ids.iter().zip(["", "/"]) {
        let uri = format!("/v1/memories/{id}{slash}");
        assert_eq!(
            call(&app, "GET", &uri, None).await.0,
            StatusCode::OK,
            "GET {uri}"
        );
        assert_eq!(
            call(&app, "DELETE", &uri, None).await.0,
            StatusCode::OK,
            "DELETE {uri}"
        );
    }
}

#[tokio::test]
async fn writes_are_persisted_through_mutate() {
    let dir = tempfile::tempdir().unwrap();
    let pm = Arc::new(crate::persistence::PersistenceManager::new(dir.path()).unwrap());
    let s = store();
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_persistence(Arc::clone(&pm))
        .router();
    let added = add(
        &app,
        json!({"messages": "persist me", "user_id": "alice", "metadata": {"k": 1}}),
    )
    .await;
    let id: u64 = added[0]["id"].as_str().unwrap().parse().unwrap();
    let (nodes, _) = pm.recover("default").unwrap();
    let node = nodes
        .iter()
        .find(|n| n.id.as_u64() == id)
        .expect("the memory reached disk");
    assert_eq!(
        node.get_property("content"),
        Some(&PropertyValue::String("persist me".into()))
    );
    assert_eq!(
        node.get_property("ingested_via"),
        Some(&PropertyValue::String("mem0".into()))
    );
    let (st, _) = call(&app, "DELETE", &format!("/v1/memories/{id}/"), None).await;
    assert_eq!(st, StatusCode::OK);
    let (nodes, _) = pm.recover("default").unwrap();
    assert!(
        nodes.iter().all(|n| n.id.as_u64() != id),
        "the deletion did not reach disk"
    );
}

/// The rule `no_handler_takes_the_write_lock_outside_mutate` holds handler.rs
/// to, held here too: this module writes only through `AppState::try_mutate`.
#[test]
fn no_route_here_takes_the_write_lock_outside_mutate() {
    let source = include_str!("mem0.rs");
    let production = source.split("#[cfg(test)]").next().unwrap();
    let lock = ["store_lock::", "write("].concat();
    assert!(
        !production.contains(&lock),
        "mem0.rs takes the write lock directly"
    );
    assert!(
        !production.contains(".write().await"),
        "mem0.rs takes the write lock directly"
    );
}

#[tokio::test]
async fn adding_and_deleting_need_write_and_search_needs_read() {
    let s = store();
    let read = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![Credential::parse(&format!("r:{D}:roles=read"))
            .unwrap()
            .unwrap()])
        .router();
    let body = json!({"messages": "hi there", "user_id": "u"});
    for uri in ["/v1/memories", "/v1/memories/"] {
        let (st, v) = call_as(&read, "POST", uri, Some(body.clone()), Some("test")).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "POST {uri}: {v}");
    }
    let (st, _) = call_as(&read, "DELETE", "/v1/memories/1/", None, Some("test")).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, v) = call_as(
        &read,
        "POST",
        "/v1/memories/search/",
        Some(json!({"query": "hi", "user_id": "u"})),
        Some("test"),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{v}");
    let (st, _) = call_as(&read, "GET", "/v1/memories/?user_id=u", None, Some("test")).await;
    assert_eq!(st, StatusCode::OK);
    // No credential at all: 401.
    let (st, _) = call(&read, "GET", "/v1/memories/?user_id=u", None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let write = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![Credential::parse(&format!("w:{D}:roles=write"))
            .unwrap()
            .unwrap()])
        .router();
    let (st, v) = call_as(&write, "POST", "/v1/memories/", Some(body), Some("test")).await;
    assert_eq!(st, StatusCode::OK, "{v}");

    // A credential bound to another tenant reaches none of this graph's memory.
    let acme = HttpServer::new(Arc::clone(&s), 0)
        .with_credentials(vec![Credential::parse(&format!("a:{D}:tenant=acme"))
            .unwrap()
            .unwrap()])
        .router();
    let (st, _) = call_as(
        &acme,
        "POST",
        "/v1/memories/search/",
        Some(json!({"query": "hi", "user_id": "u"})),
        Some("test"),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = call_as(&acme, "GET", "/v1/memories/?user_id=u", None, Some("test")).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_read_only_server_refuses_adds_and_deletes_and_still_searches() {
    let s = store();
    let app = HttpServer::new(Arc::clone(&s), 0)
        .with_read_only("x.sgsnap")
        .router();
    let (st, v) = call(
        &app,
        "POST",
        "/v1/memories/",
        Some(json!({"messages": "hi", "user_id": "u"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{v}");
    let (st, _) = call(&app, "DELETE", "/v1/memories/1", None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, v) = call(
        &app,
        "POST",
        "/v1/memories/search",
        Some(json!({"query": "hi", "user_id": "u"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{v}");
    assert_eq!(s.read().await.node_count(), 0);
}

#[test]
fn search_is_the_only_post_that_reads() {
    use crate::auth::Role;
    use crate::http::server::required_role;
    use axum::http::Method;
    assert_eq!(required_role(&Method::POST, "/v1/memories"), Role::Write);
    assert_eq!(required_role(&Method::POST, "/v1/memories/"), Role::Write);
    assert_eq!(
        required_role(&Method::DELETE, "/v1/memories/7/"),
        Role::Write
    );
    assert_eq!(
        required_role(&Method::POST, "/v1/memories/search"),
        Role::Read
    );
    assert_eq!(
        required_role(&Method::POST, "/v1/memories/search/"),
        Role::Read
    );
    assert_eq!(required_role(&Method::GET, "/v1/memories/"), Role::Read);
}
