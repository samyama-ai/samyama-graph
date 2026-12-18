//! The MCP server's protocol and tools against a small graph (#2215).

use super::*;

/// Six people in a chain of KNOWS, one WORKS_AT, a full-text index on bios.
///
///   alice -KNOWS-> bob -KNOWS-> carol -KNOWS-> dave -KNOWS-> erin -KNOWS-> frank
///   alice -WORKS_AT-> acme
fn graph() -> (GraphStore, QueryEngine) {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for stmt in [
        "CREATE (:Person {name: 'alice', age: 30, bio: 'graph databases and cats'})\
         -[:KNOWS]->(:Person {name: 'bob', age: 41, bio: 'rust compilers'})\
         -[:KNOWS]->(:Person {name: 'carol', age: 25, bio: 'gardening'})\
         -[:KNOWS]->(:Person {name: 'dave', age: 52, bio: 'graph theory'})\
         -[:KNOWS]->(:Person {name: 'erin', age: 33, bio: 'sailing'})\
         -[:KNOWS]->(:Person {name: 'frank', age: 47, bio: 'cats'})",
        "MATCH (a:Person {name: 'alice'}) CREATE (a)-[:WORKS_AT]->(:Company {name: 'acme'})",
        "CREATE FULLTEXT INDEX bios FOR (p:Person) ON (p.bio)",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    (store, engine)
}

fn id_of(store: &GraphStore, engine: &QueryEngine, name: &str) -> i64 {
    let mut p = BoundParams::new();
    p.insert("n".into(), PropertyValue::String(name.into()));
    let b = engine.execute_with_params("MATCH (n {name: $n}) RETURN id(n) AS id", store, &p).unwrap();
    crate::snapshot::results::rows_json(&b)[0]["id"].as_i64().unwrap()
}

fn rpc(server: &McpServer, store: &GraphStore, engine: &QueryEngine, method: &str, params: J) -> J {
    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    server.handle(&msg, store, engine).expect("a request has a reply")
}

/// `tools/call`, returning `(isError, structuredContent or the error text)`.
fn call(server: &McpServer, store: &GraphStore, engine: &QueryEngine, tool: &str, args: J) -> (bool, J) {
    let r = rpc(server, store, engine, "tools/call", json!({"name": tool, "arguments": args}));
    let result = &r["result"];
    assert!(result.is_object(), "tools/call answered with a protocol error: {r}");
    let is_error = result["isError"].as_bool().unwrap();
    if is_error {
        (true, result["content"][0]["text"].clone())
    } else {
        // The text block is the same JSON, for clients that ignore structuredContent.
        let text: J = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, result["structuredContent"]);
        (false, result["structuredContent"].clone())
    }
}

fn names(rows: &J) -> Vec<String> {
    let mut out: Vec<String> = rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let n = r.as_object().unwrap().values().next().unwrap();
            n["properties"]["name"].as_str().unwrap_or_default().to_string()
        })
        .collect();
    out.sort();
    out
}

// ---- protocol --------------------------------------------------------------

#[test]
fn initialize_agrees_a_version_and_says_it_serves_tools() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let r = rpc(&s, &store, &engine, "initialize", json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}));
    assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
    assert!(r["result"]["capabilities"]["tools"].is_object());
    assert_eq!(r["result"]["serverInfo"]["name"], "samyama");
    // A version it does not know: the newest it does, as the spec says.
    let r = rpc(&s, &store, &engine, "initialize", json!({"protocolVersion": "1999-01-01"}));
    assert_eq!(r["result"]["protocolVersion"], PROTOCOL_VERSIONS[0]);
}

#[test]
fn notifications_get_no_reply_and_bad_messages_get_json_rpc_errors() {
    let (store, engine) = graph();
    let s = McpServer::default();
    assert_eq!(s.handle_text(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#, &store, &engine), None);
    let code = |text: &str| -> i64 {
        let r: J = serde_json::from_str(&s.handle_text(text, &store, &engine).unwrap()).unwrap();
        r["error"]["code"].as_i64().unwrap()
    };
    assert_eq!(code("{not json"), PARSE_ERROR);
    assert_eq!(code(r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#), INVALID_REQUEST, "no batches since 2025-06-18");
    assert_eq!(code(r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#), INVALID_REQUEST);
    assert_eq!(code(r#"{"jsonrpc":"2.0","id":1,"method":"resources/list"}"#), METHOD_NOT_FOUND);
    assert_eq!(code(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope"}}"#), INVALID_PARAMS);
    let pong: J = serde_json::from_str(&s.handle_text(r#"{"jsonrpc":"2.0","id":"p","method":"ping"}"#, &store, &engine).unwrap()).unwrap();
    assert_eq!(pong, json!({"jsonrpc": "2.0", "id": "p", "result": {}}));
    // A malformed notification still gets no reply: it has no id to answer.
    assert_eq!(s.handle_text(r#"{"jsonrpc":"1.0","method":"notifications/initialized"}"#, &store, &engine), None);
    // tools/call with no tool name, or arguments that are not an object.
    assert_eq!(code(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}"#), INVALID_PARAMS);
    assert_eq!(
        code(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"graph_traverse","arguments":[1]}}"#),
        INVALID_PARAMS
    );
}

#[test]
fn traverse_refuses_each_bad_argument_with_a_reason() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let alice = id_of(&store, &engine, "alice");
    for (args, says) in [
        (json!({"start_id": -1}), "start_id must not be negative"),
        (json!({}), "start_id is required"),
        (json!({"start_id": alice, "max_hops": 0}), "max_hops must be 1 to"),
        (json!({"start_id": alice, "max_hops": MAX_HOPS + 1}), "max_hops must be 1 to"),
        (json!({"start_id": alice, "edge_types": "KNOWS"}), "edge_types"),
        (json!({"start_id": alice, "edge_types": [7]}), "edge_types"),
        (json!({"start_id": alice, "edge_types": ["NOPE"]}), "KNOWS"),
        (json!({"start_id": alice, "direction": "sideways"}), "direction"),
        (json!({"start_id": alice, "limit": 0}), "limit"),
    ] {
        let (err, msg) = call(&s, &store, &engine, "graph_traverse", args.clone());
        assert!(err, "{args}: {msg}");
        assert!(msg.as_str().unwrap().contains(says), "{args}: {msg}");
    }
}

#[test]
fn an_algorithm_is_found_by_any_of_its_names_and_bad_arguments_are_refused() {
    let (store, engine) = graph();
    let s = McpServer::default();
    for name in ["algo.wcc", "wcc", "ALGO.WCC"] {
        let (err, out) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": name}));
        assert!(!err, "{name}: {out}");
    }
    for (args, says) in [
        (json!({"algorithm": "algo.pageRank", "config": [1]}), "config must be an object"),
        (json!({"algorithm": "algo.pageRank", "args": "x"}), "args must be an array"),
        (json!({"algorithm": "algo.pageRank", "config": {}, "args": []}), "config or args, not both"),
        (json!({}), "algorithm is required"),
    ] {
        let (err, msg) = call(&s, &store, &engine, "graph_run_algorithm", args.clone());
        assert!(err && msg.as_str().unwrap().contains(says), "{args}: {msg}");
    }
}

#[test]
fn a_very_long_intent_is_refused_not_ranked() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let long = "graph ".repeat(MAX_INTENT_CHARS);
    let (err, msg) = call(&s, &store, &engine, "graph_search_tools", json!({"intent_query": long}));
    assert!(err && msg.as_str().unwrap().contains(&format!("at most {MAX_INTENT_CHARS}")), "{msg}");
    let just = "g".repeat(MAX_INTENT_CHARS);
    let (err, msg) = call(&s, &store, &engine, "graph_search_tools", json!({"intent_query": just}));
    assert!(!err, "exactly the limit is allowed: {msg}");
}

#[test]
fn the_tool_list_is_fixed_read_only_and_small_whatever_the_graph() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let tools = rpc(&s, &store, &engine, "tools/list", json!({}))["result"]["tools"].clone();
    let tools = tools.as_array().unwrap();
    assert_eq!(tools.len(), 7, "no catalogue, so no graph_invoke_catalog_query");
    for t in tools {
        assert_eq!(t["annotations"]["readOnlyHint"], true, "{}", t["name"]);
        assert_eq!(t["annotations"]["destructiveHint"], false, "{}", t["name"]);
        assert_eq!(t["inputSchema"]["type"], "object", "{}", t["name"]);
    }
    // #2215's progressive budget is 2,500 tokens; estimated at 4 bytes each,
    // as db.schema.forLLM estimates.
    let bytes = serde_json::to_string(tools).unwrap().len();
    assert!(bytes / 4 <= 2500, "tools/list is ~{} tokens", bytes / 4);

    // A graph ten times wider lists exactly the same tools.
    let (mut wide, engine2) = graph();
    for i in 0..30 {
        engine2.execute_mut(&format!("CREATE (:L{i})-[:E{i}]->(:M{i})"), &mut wide, "default").unwrap();
    }
    let wide_tools = rpc(&s, &wide, &engine2, "tools/list", json!({}))["result"]["tools"].clone();
    assert_eq!(&wide_tools, &J::Array(tools.clone()));
}

// ---- tools -----------------------------------------------------------------

#[test]
fn discover_schema_names_the_labels_and_relationships() {
    let (store, engine) = graph();
    let (err, out) = call(&McpServer::default(), &store, &engine, "graph_discover_schema", json!({"token_budget": 500}));
    assert!(!err, "{out}");
    let text = out.to_string();
    for word in ["Person", "Company", "KNOWS", "WORKS_AT"] {
        assert!(text.contains(word), "{word} missing from {text}");
    }
}

#[test]
fn a_value_is_bound_so_a_quote_in_it_is_just_a_character() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_query_readonly",
        json!({"cypher": "MATCH (p:Person) WHERE p.name = $n RETURN p.name AS name", "params": {"n": "bob"}}));
    assert!(!err, "{out}");
    assert_eq!(out["rows"], json!([{"name": "bob"}]));
    // The classic injection, as a value: matches nothing rather than everything.
    let (err, out) = call(&s, &store, &engine, "graph_query_readonly",
        json!({"cypher": "MATCH (p:Person) WHERE p.name = $n RETURN p.name AS name", "params": {"n": "x' OR 1=1 OR p.name = '"}}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 0);
}

#[test]
fn the_read_only_tool_refuses_writes_and_parameters_the_query_does_not_use() {
    let (store, engine) = graph();
    let s = McpServer::default();
    for cypher in ["CREATE (:X)", "MATCH (n) DETACH DELETE n", "MATCH (p:Person) SET p.age = 0"] {
        let (err, msg) = call(&s, &store, &engine, "graph_query_readonly", json!({"cypher": cypher}));
        assert!(err, "{cypher} was accepted");
        // The tool's own check, named as the tool's: the read path would
        // refuse the write too (it holds `&GraphStore`), but that is the
        // second layer, not this one.
        assert!(msg.as_str().unwrap().contains("this tool is read-only"), "{msg}");
    }
    let (err, _) = call(&s, &store, &engine, "graph_query_readonly",
        json!({"cypher": "MATCH (n) RETURN count(n)", "params": {"unused": 1}}));
    assert!(err, "an unused parameter is a mistake worth reporting");
    assert_eq!(store.node_count(), 7, "nothing was written");
}

#[test]
fn lookup_checks_the_label_against_the_graph_and_binds_the_value() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_lookup_entity", json!({"label": "Person", "key": "age", "value": 41}));
    assert!(!err, "{out}");
    assert_eq!(names(&out), ["bob"]);
    assert_eq!(out["rows"][0]["n"]["_labels"], json!(["Person"]));
    // A quote in the value is part of the value: no error, no match.
    let (err, out) = call(&s, &store, &engine, "graph_lookup_entity", json!({"label": "Person", "key": "name", "value": "o'brien\" OR true //"}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 0);
    // A label that is not in the graph, or one that tries to close the quote.
    for label in ["Nobody", "Person`) DETACH DELETE n //"] {
        let (err, msg) = call(&s, &store, &engine, "graph_lookup_entity", json!({"label": label, "key": "name", "value": "x"}));
        assert!(err, "{label} was accepted");
        assert!(msg.as_str().unwrap().contains("Company"), "the error lists the real labels: {msg}");
    }
    let (err, _) = call(&s, &store, &engine, "graph_lookup_entity", json!({"label": "Person", "key": "name` = 1 OR n.`x", "value": "x"}));
    assert!(err, "a property name that is not an identifier");
    assert_eq!(store.node_count(), 7);
}

#[test]
fn traverse_honours_hops_direction_and_relationship_types() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let alice = id_of(&store, &engine, "alice");
    let carol = id_of(&store, &engine, "carol");
    let t = |args: J| {
        let (err, out) = call(&s, &store, &engine, "graph_traverse", args);
        assert!(!err, "{out}");
        names(&out)
    };
    assert_eq!(t(json!({"start_id": alice})), ["acme", "bob"]);
    assert_eq!(t(json!({"start_id": alice, "edge_types": ["KNOWS"], "max_hops": 3})), ["bob", "carol", "dave"]);
    assert_eq!(t(json!({"start_id": carol, "direction": "in", "max_hops": 2})), ["alice", "bob"]);
    assert_eq!(t(json!({"start_id": carol, "direction": "both"})), ["bob", "dave"]);
    let (err, _) = call(&s, &store, &engine, "graph_traverse", json!({"start_id": alice, "max_hops": 6}));
    assert!(err, "deeper than MAX_HOPS");
    let (err, _) = call(&s, &store, &engine, "graph_traverse", json!({"start_id": alice, "edge_types": ["NOPE"]}));
    assert!(err, "a relationship type the graph does not have");
}

#[test]
fn answers_are_cut_to_max_rows_and_to_the_byte_budget_and_say_so() {
    let (store, engine) = graph();
    let few = McpServer::new(McpConfig { max_rows: 2, ..McpConfig::default() });
    let (_, out) = call(&few, &store, &engine, "graph_query_readonly", json!({"cypher": "MATCH (p:Person) RETURN p.name AS name"}));
    assert_eq!((out["row_count"].as_u64(), out["returned"].as_u64()), (Some(6), Some(2)));
    assert_eq!(out["truncated"], true);
    assert_eq!(out["truncated_by"], "max_rows");

    let small = McpServer::new(McpConfig { inline_budget_bytes: 60, ..McpConfig::default() });
    let (_, out) = call(&small, &store, &engine, "graph_query_readonly", json!({"cypher": "MATCH (p:Person) RETURN p.name AS name, p.bio AS bio"}));
    assert_eq!(out["truncated_by"], "inline_budget_bytes");
    let returned = out["returned"].as_u64().unwrap();
    assert!((1..6).contains(&returned), "{out}");
    assert!(out["rows"].to_string().len() <= 60 + 64, "rows stay near the budget: {out}");

    let (_, out) = call(&McpServer::default(), &store, &engine, "graph_query_readonly", json!({"cypher": "MATCH (p:Person) RETURN p.name AS name"}));
    assert_eq!(out["truncated"], false);
    assert!(out.get("truncated_by").is_none());
}

#[test]
fn algorithms_run_from_the_catalogue_and_writing_ones_are_refused() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.pageRank", "config": {"iterations": 10}}));
    assert!(!err, "{out}");
    assert_eq!(out["columns"], json!(["node", "score"]));
    assert_eq!(out["row_count"], 7);
    // A ranking comes highest first, with nodes compact: id, labels, name.
    let scores: Vec<f64> = out["rows"].as_array().unwrap().iter().map(|r| r["score"].as_f64().unwrap()).collect();
    assert!(scores.windows(2).all(|w| w[0] >= w[1]), "{scores:?}");
    let top = &out["rows"][0]["node"];
    assert!(top["name"].is_string() && top["_labels"].is_array(), "{top}");
    assert!(top.get("properties").is_none(), "algorithm rows carry compact nodes: {top}");
    // Any case, as the executor resolves it.
    let (err, out) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "ALGO.WCC"}));
    assert!(!err, "{out}");
    let (err, msg) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.node2vec"}));
    assert!(err && msg.as_str().unwrap().contains("read-only"), "{msg}");
    let (err, msg) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.noSuchThing"}));
    assert!(err && msg.as_str().unwrap().contains("algo.pageRank"), "the error lists what exists: {msg}");
    let (err, _) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.pageRank) RETURN 1 //"}));
    assert!(err, "a name is looked up, never spliced");
}

#[test]
fn an_algorithm_takes_positional_args_as_bound_values() {
    // `args` is the other way to call an algorithm: positional values, each
    // bound as `$a0`, `$a1`, ... -- here pageRank limited to one label.
    let (store, engine) = graph();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.pageRank", "args": ["Company"]}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 1, "only the one Company is ranked: {out}");
    assert_eq!(out["rows"][0]["node"]["name"], "acme");
    let (err, msg) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.pageRank", "args": "Company"}));
    assert!(err && msg.as_str().unwrap().contains("args must be an array"), "{msg}");
}

#[test]
fn tool_search_ignores_one_letter_words() {
    assert_eq!(words("a B cd, E fg"), ["cd", "fg"]);
    // Characters, not bytes: one CJK character is one letter, two are a word.
    assert_eq!(words("图 图谱 é"), ["图谱"]);
    let docs = vec![(json!({"name": "t"}), "find a node by a value".to_string())];
    assert!(rank("a", &docs, 5).is_empty(), "a one-letter query matches nothing");
}

#[test]
fn tool_search_scores_are_bm25() {
    // Worked by hand: n = 3 documents, average length 7/3, k1 = 1.2, b = 0.75.
    // "graph" is in 2 of them (idf = ln((3 - 2 + 0.5) / (2 + 0.5) + 1) = ln 1.6)
    // and twice in the first, so both the document-frequency and the
    // term-frequency parts of the formula decide the two scores.
    let docs: Vec<(J, String)> = [("d0", "graph graph schema"), ("d1", "graph query"), ("d2", "pagerank algorithm")]
        .iter()
        .map(|(n, t)| (json!({"name": n}), t.to_string()))
        .collect();
    let ranked = rank("graph", &docs, 5);
    let got: Vec<(String, f64)> = ranked
        .iter()
        .map(|d| (d["name"].as_str().unwrap().to_string(), d["score"].as_f64().unwrap()))
        .collect();
    assert_eq!(got, [("d0".to_string(), 0.598), ("d1".to_string(), 0.499)], "a document without the word is left out");
}

/// Terms under `root`: `mammal` and its child `lynx` (also `:Rare`), and
/// `fish`; every text mentions cats, so a search for cats finds all four.
fn taxonomy() -> (GraphStore, QueryEngine) {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for stmt in [
        "CREATE (r:Term {name: 'root', text: 'cats'}), \
                (m:Term {name: 'mammal', text: 'cats and dogs'}), \
                (l:Term:Rare {name: 'lynx', text: 'wild cats'}), \
                (f:Term {name: 'fish', text: 'cats eat fish'}), \
                (m)-[:IS_A]->(r), (l)-[:IS_A]->(m), (f)-[:IS_A]->(r)",
        "CREATE FULLTEXT INDEX texts FOR (n:Term) ON (n.text)",
        "CREATE HIERARCHY INDEX h ON ()-[:IS_A]->()",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    (store, engine)
}

fn codes(out: &J) -> Vec<String> {
    let mut c: Vec<String> = out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["node"]["properties"]["name"].as_str().unwrap().to_string())
        .collect();
    c.sort();
    c
}

#[test]
fn hybrid_search_keeps_only_a_label_or_a_subtree_when_asked() {
    let (store, engine) = taxonomy();
    let s = McpServer::default();
    let search = |extra: J| {
        let mut args = json!({"fulltext_index": "texts", "query_text": "cats"});
        args.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        call(&s, &store, &engine, "graph_hybrid_search", args)
    };
    let (err, out) = search(json!({}));
    assert!(!err, "{out}");
    assert_eq!(codes(&out), ["fish", "lynx", "mammal", "root"]);

    let (err, out) = search(json!({"label_filter": "Rare"}));
    assert!(!err, "{out}");
    assert_eq!(codes(&out), ["lynx"]);
    // k = 1: the best match overall is not Rare, so the filter needs more
    // candidates than k to find the one that is.
    let (err, out) = search(json!({"label_filter": "Rare", "k": 1}));
    assert!(!err, "{out}");
    assert_eq!(codes(&out), ["lynx"], "a filter still finds k when there are k to find");

    let mammal = id_of(&store, &engine, "mammal");
    let (err, out) = search(json!({"hierarchy_root": mammal}));
    assert!(!err, "{out}");
    let under = codes(&out);
    assert!(under.contains(&"lynx".to_string()), "{under:?}");
    assert!(!under.contains(&"fish".to_string()) && !under.contains(&"root".to_string()), "{under:?}");

    let (err, out) = search(json!({"hierarchy_root": mammal, "label_filter": "Rare"}));
    assert!(!err, "{out}");
    assert_eq!(codes(&out), ["lynx"]);

    // k still bounds a filtered answer, and the best-scoring rows come first.
    let root = id_of(&store, &engine, "root");
    let (err, out) = search(json!({"hierarchy_root": root, "k": 1}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 1);
}

#[test]
fn hybrid_search_refuses_a_filter_that_names_nothing() {
    let (store, engine) = taxonomy();
    let s = McpServer::default();
    let base = |extra: J| {
        let mut args = json!({"fulltext_index": "texts", "query_text": "cats"});
        args.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        call(&s, &store, &engine, "graph_hybrid_search", args)
    };
    let (err, msg) = base(json!({"label_filter": "Nope"}));
    assert!(err && msg.as_str().unwrap().contains("Rare"), "lists the labels there are: {msg}");
    let (err, msg) = base(json!({"label_filter": "Term`) DETACH DELETE n //"}));
    assert!(err, "a label is looked up, never spliced: {msg}");
    let (err, msg) = base(json!({"hierarchy_root": 9_999}));
    assert!(err && msg.as_str().unwrap().contains("no node with id 9999"), "{msg}");
    let (err, msg) = base(json!({"hierarchy_root": -1}));
    assert!(err && msg.as_str().unwrap().contains("no node with id -1"), "{msg}");
}

#[test]
fn hybrid_search_runs_a_vector_query_alone_and_with_a_label_filter() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for stmt in [
        "CREATE (:Doc {name: 'near', emb: [1.0, 0.0, 0.0]}), (:Doc:Old {name: 'mid', emb: [0.7, 0.3, 0.0]}), \
                (:Doc {name: 'far', emb: [0.0, 0.0, 1.0]})",
        "CREATE VECTOR INDEX doc_emb FOR (d:Doc) ON (d.emb) OPTIONS {dimensions: 3, similarity: 'cosine'}",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_hybrid_search",
        json!({"vector_index": "doc_emb", "query_vector": [1.0, 0.0, 0.0], "k": 2}));
    assert!(!err, "{out}");
    assert_eq!(out["rows"][0]["node"]["properties"]["name"], "near", "nearest first: {out}");
    assert_eq!(out["row_count"], 2);
    let (err, out) = call(&s, &store, &engine, "graph_hybrid_search",
        json!({"vector_index": "doc_emb", "query_vector": [1.0, 0.0, 0.0], "label_filter": "Old"}));
    assert!(!err, "{out}");
    assert_eq!(out["rows"].as_array().unwrap().len(), 1, "{out}");
    assert_eq!(out["rows"][0]["node"]["properties"]["name"], "mid");
}

#[test]
fn hybrid_search_runs_a_full_text_query_and_refuses_an_empty_one() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_hybrid_search", json!({"fulltext_index": "bios", "query_text": "cats", "k": 5}));
    assert!(!err, "{out}");
    assert_eq!(names(&out), ["alice", "frank"]);
    let (err, _) = call(&s, &store, &engine, "graph_hybrid_search", json!({"query_text": "cats"}));
    assert!(err, "a query with no index to run it on");
}

#[test]
fn search_tools_ranks_by_intent_and_finds_catalogued_questions() {
    let (store, engine) = graph();
    let catalog: QueryCatalog = serde_json::from_value(json!({
        "format": "samyama.queries/1", "generated_by": "test", "provenance": "authored",
        "entries": [{"id": "colleagues", "question": "Who works at the same company as a person?",
                     "cypher": "MATCH (p:Person {name: $name})-[:WORKS_AT]->(c) RETURN c.name AS company",
                     "rows": 1, "hash": "x", "work": 100,
                     "params": [{"name": "name", "type": "string", "sample": "alice"}]}]
    })).unwrap();
    let s = McpServer::new(McpConfig { catalog: Some(catalog), ..McpConfig::default() });
    assert_eq!(rpc(&s, &store, &engine, "tools/list", json!({}))["result"]["tools"].as_array().unwrap().len(), 8);

    let (_, out) = call(&s, &store, &engine, "graph_search_tools", json!({"intent_query": "which company does a person work at"}));
    assert_eq!(out["matches"][0]["entry_id"], "colleagues", "{out}");
    let (_, out) = call(&s, &store, &engine, "graph_search_tools", json!({"intent_query": "run pagerank algorithm"}));
    assert_eq!(out["matches"][0]["name"], "graph_run_algorithm", "{out}");

    let (err, out) = call(&s, &store, &engine, "graph_invoke_catalog_query", json!({"entry_id": "colleagues", "params": {"name": "alice"}}));
    assert!(!err, "{out}");
    assert_eq!(out["rows"], json!([{"company": "acme"}]));
    let (err, _) = call(&s, &store, &engine, "graph_invoke_catalog_query", json!({"entry_id": "colleagues", "params": {"other": 1}}));
    assert!(err, "a parameter the entry does not declare");
    let (err, msg) = call(&s, &store, &engine, "graph_invoke_catalog_query", json!({"entry_id": "nope"}));
    assert!(err && msg.as_str().unwrap().contains("no catalogued question nope"), "{msg}");
    let (err, msg) = call(&s, &store, &engine, "graph_invoke_catalog_query", json!({"entry_id": "colleagues", "params": [1]}));
    assert!(err && msg.as_str().unwrap().contains("params must be an object"), "{msg}");
}

#[test]
fn stdio_answers_requests_line_by_line_and_notifications_not_at_all() {
    let (store, engine) = graph();
    let input = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        "",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"graph_query_readonly","arguments":{"cypher":"MATCH (c:Company) RETURN c.name AS name"}}}"#,
    ]
    .join("\n");
    let mut out = Vec::new();
    serve_stdio(&McpServer::default(), &store, &engine, input.as_bytes(), &mut out).unwrap();
    let lines: Vec<J> = String::from_utf8(out).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines.len(), 2, "one reply per request, none for the notification");
    assert_eq!(lines[0]["id"], 1);
    assert_eq!(lines[1]["id"], 2);
    assert_eq!(lines[1]["result"]["structuredContent"]["rows"], json!([{"name": "acme"}]));
}

// ---- gaps the mutation check found (#2453) ---------------------------------

#[test]
fn the_catalogue_tool_is_an_unknown_tool_when_no_catalogue_is_served() {
    // Not listed, so not callable: a protocol error naming the tool, not a
    // tool result about a missing catalogue.
    let (store, engine) = graph();
    let r = rpc(&McpServer::default(), &store, &engine, "tools/call",
        json!({"name": "graph_invoke_catalog_query", "arguments": {"entry_id": "x"}}));
    assert!(r.get("result").is_none(), "{r}");
    assert_eq!(r["error"]["code"], INVALID_PARAMS);
    assert!(r["error"]["message"].as_str().unwrap().contains("unknown tool: graph_invoke_catalog_query"), "{r}");
}

#[test]
fn every_read_only_centrality_comes_highest_score_first() {
    let (store, engine) = graph();
    let s = McpServer::default();
    let mut ranked = 0;
    for entry in ALGORITHM_CATALOG
        .iter()
        .filter(|e| e.category == AlgorithmCategory::Centrality && !e.writes && e.yields.contains(&"score"))
    {
        // Straight from structuredContent: `call` also re-parses the text
        // block, and a float can come back one ulp off.
        let r = rpc(&s, &store, &engine, "tools/call", json!({"name": "graph_run_algorithm", "arguments": {"algorithm": entry.name}}));
        if r["result"]["isError"] == true {
            // Some cannot run on this little chain (eigenvector does not
            // converge on a DAG); the count below keeps the check honest.
            continue;
        }
        let out = &r["result"]["structuredContent"];
        let scores: Vec<f64> = out["rows"].as_array().unwrap().iter().filter_map(|r| r["score"].as_f64()).collect();
        assert!(scores.windows(2).all(|w| w[0] >= w[1]), "{}: {scores:?}", entry.name);
        ranked += 1;
    }
    assert!(ranked >= 3, "only {ranked} centralities were checked");
}

#[test]
fn the_byte_budget_counts_a_separator_for_every_row() {
    // Each row costs its JSON plus one byte. A budget of exactly two rows
    // without that byte must hold only one.
    let (store, engine) = graph();
    let q = json!({"cypher": "MATCH (p:Person) WHERE p.name IN ['dave', 'erin'] RETURN p.name AS name ORDER BY name"});
    let (_, all) = call(&McpServer::default(), &store, &engine, "graph_query_readonly", q.clone());
    let rows = all["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{all}");
    let (a, b) = (rows[0].to_string().len(), rows[1].to_string().len());
    assert_eq!(a, b, "same-length names keep the arithmetic simple");

    let fits_two = McpServer::new(McpConfig { inline_budget_bytes: a + 1 + b + 1, ..McpConfig::default() });
    let (_, out) = call(&fits_two, &store, &engine, "graph_query_readonly", q.clone());
    assert_eq!(out["returned"], 2, "{out}");

    let one_byte_short = McpServer::new(McpConfig { inline_budget_bytes: a + 1 + b, ..McpConfig::default() });
    let (_, out) = call(&one_byte_short, &store, &engine, "graph_query_readonly", q);
    assert_eq!(out["returned"], 1, "{out}");
    assert_eq!(out["truncated_by"], "inline_budget_bytes");
}

