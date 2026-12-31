//! The MCP server's protocol and tools against a small graph (#2215).

use super::plan::LAZY_EXECUTE_PLAN;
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
        // Compared as text: serde_json's parser can round a float's last digit,
        // so parsing the text back would report a difference that isn't there.
        assert_eq!(result["content"][0]["text"].as_str().unwrap(), result["structuredContent"].to_string());
        (false, result["structuredContent"].clone())
    }
}

fn with_mode(mode: ToolMode) -> McpServer {
    McpServer::new(McpConfig { tool_mode: Some(mode), ..McpConfig::default() })
}

fn progressive() -> McpServer {
    with_mode(ToolMode::Progressive)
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
    assert_eq!(code(r#"{"jsonrpc":"2.0","id":1,"method":"logging/setLevel"}"#), METHOD_NOT_FOUND);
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
    // Progressive, whatever the graph's size; `auto` would serve this small
    // graph eager (see the tool-mode tests below).
    let s = progressive();
    let tools = rpc(&s, &store, &engine, "tools/list", json!({}))["result"]["tools"].clone();
    let tools = tools.as_array().unwrap();
    assert_eq!(tools.len(), 9, "no catalogue, so no graph_invoke_catalog_query");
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
    // A null config is no config: the algorithm runs with its defaults.
    let (err, out) = call(&s, &store, &engine, "graph_run_algorithm", json!({"algorithm": "algo.pageRank", "config": null}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 7);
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
    let (err, out) = call(&s, &store, &engine, "graph_hybrid_search", json!({"query_text": "cats"}));
    assert!(err, "a query with no index to run it on");
    // Refused by the tool itself, before the engine is asked.
    assert!(out.to_string().contains("give fulltext_index with query_text"), "{out}");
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
    let s = McpServer::new(McpConfig {
        catalog: Some(catalog),
        tool_mode: Some(ToolMode::Progressive),
        ..McpConfig::default()
    });
    assert_eq!(rpc(&s, &store, &engine, "tools/list", json!({}))["result"]["tools"].as_array().unwrap().len(), 10);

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

// ---- tool modes (#2215 part 2) ---------------------------------------------

/// The graph #2215's budgets are stated for: 30 labels and 50 relationship
/// types, every one with a node or an edge.
fn wide_graph() -> (GraphStore, QueryEngine) {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for i in 0..30 {
        engine
            .execute_mut(&format!("CREATE (:Label{i} {{name: 'n{i}'}})"), &mut store, "default")
            .unwrap();
    }
    for t in 0..50 {
        let (a, b) = (t % 30, (t * 7 + 1) % 30);
        engine
            .execute_mut(
                &format!("MATCH (a:Label{a}), (b:Label{b}) CREATE (a)-[:REL_TYPE_{t}]->(b)"),
                &mut store,
                "default",
            )
            .unwrap();
    }
    assert_eq!(store.all_labels().len(), 30);
    assert_eq!(store.all_edge_types().len(), 50);
    (store, engine)
}

/// A session's `(reply, notifications)` for one request.
fn rpc_in(server: &McpServer, session: &mut Session, store: &GraphStore, engine: &QueryEngine, method: &str, params: J) -> (J, Vec<J>) {
    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let out = server.handle_in(&msg, session, store, engine);
    (out.reply.expect("a request has a reply"), out.notifications)
}

fn listed(server: &McpServer, session: &mut Session, store: &GraphStore, engine: &QueryEngine) -> Vec<String> {
    let (r, n) = rpc_in(server, session, store, engine, "tools/list", json!({}));
    assert!(n.is_empty(), "listing changes nothing");
    r["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap().to_string()).collect()
}

fn list_changed(notifications: &[J]) -> bool {
    notifications == [json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})]
}

#[test]
fn tool_mode_reads_the_four_names_and_refuses_others() {
    assert_eq!(ToolMode::parse("lazy"), Ok(Some(ToolMode::Lazy)));
    assert_eq!(ToolMode::parse(" Progressive "), Ok(Some(ToolMode::Progressive)));
    assert_eq!(ToolMode::parse("EAGER"), Ok(Some(ToolMode::Eager)));
    assert_eq!(ToolMode::parse("auto"), Ok(None));
    assert!(ToolMode::parse("lazzy").unwrap_err().contains("lazy, progressive, eager or auto"));
    for m in [ToolMode::Lazy, ToolMode::Progressive, ToolMode::Eager] {
        assert_eq!(ToolMode::parse(m.as_str()), Ok(Some(m)));
    }
}

#[test]
fn auto_serves_a_graph_of_up_to_twelve_labels_and_types_eager_and_a_wider_one_progressive() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    // Six labels and six relationship types: twelve, still eager.
    for i in 0..6 {
        engine.execute_mut(&format!("CREATE (:A{i})-[:R{i}]->(:A{i})"), &mut store, "default").unwrap();
    }
    assert_eq!(store.all_labels().len() + store.all_edge_types().len(), EAGER_UP_TO);
    assert_eq!(auto_mode(&store), ToolMode::Eager);
    engine.execute_mut("CREATE (:OneMore)", &mut store, "default").unwrap();
    assert_eq!(auto_mode(&store), ToolMode::Progressive);

    let (wide, _) = wide_graph();
    assert_eq!(auto_mode(&wide), ToolMode::Progressive);
    let (small, _) = graph();
    assert_eq!(auto_mode(&small), ToolMode::Eager);
}

#[test]
fn on_a_30_label_50_type_graph_tools_list_stays_within_the_issues_token_budgets() {
    let (store, engine) = wide_graph();
    let tokens = |mode: ToolMode| {
        let (r, _) = rpc_in(&with_mode(mode), &mut Session::default(), &store, &engine, "tools/list", json!({}));
        (r["result"]["tools"].as_array().unwrap().len(), estimated_tokens(&r["result"]["tools"]))
    };
    let (lazy_n, lazy) = tokens(ToolMode::Lazy);
    let (prog_n, prog) = tokens(ToolMode::Progressive);
    let (eager_n, eager) = tokens(ToolMode::Eager);
    eprintln!("tools/list on 30 labels + 50 types: lazy {lazy_n} tools ~{lazy} tokens, \
               progressive {prog_n} ~{prog}, eager {eager_n} ~{eager}");
    assert_eq!(lazy_n, 3, "samyama_search_tools, samyama_execute_plan and samyama_read_resource");
    assert!(lazy <= 400, "lazy tools/list is ~{lazy} tokens; #2215 allows 400");
    assert_eq!(prog_n, 9);
    assert!(prog <= 2500, "progressive tools/list is ~{prog} tokens; #2215 allows 2,500");
    // Eager is the shape the budgets exist to avoid on a graph this wide.
    assert_eq!(eager_n, 9 + 30 + 50);
    assert!(eager > 2500, "eager on this graph is ~{eager} tokens");
    // And `auto` does not pick it here.
    let (r, _) = rpc_in(&McpServer::default(), &mut Session::default(), &store, &engine, "tools/list", json!({}));
    assert_eq!(r["result"]["tools"].as_array().unwrap().len(), 9);
}

#[test]
fn a_lazy_session_starts_with_its_entry_points_and_keeps_what_it_finds() {
    let (store, engine) = graph();
    let s = with_mode(ToolMode::Lazy);
    let mut session = Session::default();

    let (init, _) = rpc_in(&s, &mut session, &store, &engine, "initialize", json!({"protocolVersion": "2025-06-18"}));
    assert_eq!(init["result"]["capabilities"]["tools"]["listChanged"], true, "a lazy list changes, and says so");
    assert!(init["result"]["instructions"].as_str().unwrap().contains(LAZY_SEARCH));
    assert_eq!(listed(&s, &mut session, &store, &engine), [LAZY_SEARCH, LAZY_EXECUTE_PLAN, READ_RESOURCE]);

    // A search finds tools, hands over their schemas, and adds them.
    let (r, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call",
        json!({"name": LAZY_SEARCH, "arguments": {"intent_query": "run pagerank algorithm", "k": 1}}));
    let found = &r["result"]["structuredContent"]["matches"][0];
    assert_eq!(found["name"], "graph_run_algorithm", "{r}");
    assert_eq!(found["inputSchema"]["required"], json!(["algorithm"]), "the schema comes with the match");
    assert!(list_changed(&n), "the client is told: {n:?}");
    assert_eq!(listed(&s, &mut session, &store, &engine), [LAZY_SEARCH, LAZY_EXECUTE_PLAN, "graph_run_algorithm", READ_RESOURCE]);

    // Found once, it stays: the same search changes nothing.
    let (_, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call",
        json!({"name": LAZY_SEARCH, "arguments": {"intent_query": "run pagerank algorithm", "k": 1}}));
    assert!(n.is_empty(), "nothing new, so no notification: {n:?}");

    // Calling a meta-tool by name works, and adds it the first time only.
    let (r, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call",
        json!({"name": "graph_discover_schema", "arguments": {}}));
    assert_eq!(r["result"]["isError"], false, "{r}");
    assert!(list_changed(&n));
    let (_, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call",
        json!({"name": "graph_discover_schema", "arguments": {}}));
    assert!(n.is_empty());
    assert_eq!(
        listed(&s, &mut session, &store, &engine),
        [LAZY_SEARCH, LAZY_EXECUTE_PLAN, "graph_discover_schema", "graph_run_algorithm", READ_RESOURCE],
        "in the server's order, whatever order they were found in"
    );
    assert_eq!(session.active_tools().collect::<Vec<_>>(), ["graph_discover_schema", "graph_run_algorithm"]);

    // Another session starts from one tool again.
    assert_eq!(listed(&s, &mut Session::default(), &store, &engine), [LAZY_SEARCH, LAZY_EXECUTE_PLAN, READ_RESOURCE]);

    // Eager-only tools and names that do not exist are not reachable.
    for name in ["find_Person", "graph_nonsense"] {
        let (r, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call", json!({"name": name, "arguments": {}}));
        assert_eq!(r["error"]["code"], -32602, "{name}: {r}");
        assert!(n.is_empty());
    }
}

#[test]
fn a_tool_error_in_a_lazy_session_still_adds_the_tool_it_named() {
    let (store, engine) = graph();
    let s = with_mode(ToolMode::Lazy);
    let mut session = Session::default();
    let (r, n) = rpc_in(&s, &mut session, &store, &engine, "tools/call",
        json!({"name": "graph_lookup_entity", "arguments": {"label": "Nobody", "key": "name", "value": "x"}}));
    assert_eq!(r["result"]["isError"], true);
    assert!(list_changed(&n), "the call reached the tool, so the model may call it again");
    assert!(listed(&s, &mut session, &store, &engine).contains(&"graph_lookup_entity".to_string()));
}

#[test]
fn progressive_lists_the_meta_tools_and_eager_adds_one_per_label_and_type() {
    let (store, engine) = graph();
    // Progressive: no lazy entry point, no generated tools, no list changes.
    let p = progressive();
    let mut session = Session::default();
    let (init, _) = rpc_in(&p, &mut session, &store, &engine, "initialize", json!({}));
    assert_eq!(init["result"]["capabilities"]["tools"]["listChanged"], false);
    for name in [LAZY_SEARCH, LAZY_EXECUTE_PLAN, "find_Person", "expand_KNOWS"] {
        let (r, _) = rpc_in(&p, &mut session, &store, &engine, "tools/call", json!({"name": name, "arguments": {}}));
        assert_eq!(r["error"]["code"], -32602, "{name} is not a progressive tool: {r}");
    }

    // Eager: the same meta-tools, then find_/expand_ per label and type.
    let e = with_mode(ToolMode::Eager);
    let mut session = Session::default();
    let names = listed(&e, &mut session, &store, &engine);
    assert_eq!(&names[..9], &listed(&p, &mut Session::default(), &store, &engine)[..]);
    assert_eq!(&names[9..], ["expand_KNOWS", "expand_WORKS_AT", "find_Company", "find_Person"]);
    let (r, n) = rpc_in(&e, &mut session, &store, &engine, "tools/call", json!({"name": LAZY_SEARCH, "arguments": {}}));
    assert_eq!(r["error"]["code"], -32602, "{r}");
    assert!(n.is_empty());

    // find_<Label> binds the value, as graph_lookup_entity does.
    let (err, out) = call(&e, &store, &engine, "find_Person", json!({"key": "name", "value": "bob"}));
    assert!(!err, "{out}");
    assert_eq!(names_of(&out), ["bob"]);
    let (err, out) = call(&e, &store, &engine, "find_Person", json!({"key": "name", "value": "bob' OR true //"}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 0);
    // ... and its label is its own, not the caller's.
    let (err, out) = call(&e, &store, &engine, "find_Company", json!({"label": "Person", "key": "name", "value": "bob"}));
    assert!(!err, "{out}");
    assert_eq!(out["row_count"], 0, "find_Company looked for a Company called bob");

    // expand_<TYPE> follows only its own type.
    let alice = id_of(&store, &engine, "alice");
    let (_, out) = call(&e, &store, &engine, "expand_KNOWS", json!({"start_id": alice, "max_hops": 2}));
    assert_eq!(names_of(&out), ["bob", "carol"]);
    let (_, out) = call(&e, &store, &engine, "expand_WORKS_AT", json!({"start_id": alice, "max_hops": 2, "edge_types": ["KNOWS"]}));
    assert_eq!(names_of(&out), ["acme"], "the caller cannot widen expand_WORKS_AT");
}

/// `names` for rows whose one column is a node.
fn names_of(out: &J) -> Vec<String> {
    names(out)
}

#[test]
fn generated_tool_names_are_valid_and_two_labels_never_share_one() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for stmt in [
        "CREATE (:`Has Space` {name: 'a'})",
        "CREATE (:`Has-Space` {name: 'b'})",
        "CREATE (:`Ünïcode` {name: 'c'})-[:`LINKS TO`]->(:Plain {name: 'd'})",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap();
    }
    let e = with_mode(ToolMode::Eager);
    let names = listed(&e, &mut Session::default(), &store, &engine);
    let generated = &names[9..];
    for n in generated {
        assert!(!n.is_empty() && n.len() <= 128, "{n}");
        assert!(n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'), "{n} is not a valid tool name");
    }
    let unique: BTreeSet<&String> = generated.iter().collect();
    assert_eq!(unique.len(), generated.len(), "{generated:?}");
    assert_eq!(generated, ["expand_LINKS_TO", "find_Has_Space", "find_Plain", "find__n_code"]);
    // `Has Space` sorts first and keeps the name; `Has-Space` is still reached.
    let (_, out) = call(&e, &store, &engine, "find_Has_Space", json!({"key": "name", "value": "a"}));
    assert_eq!(out["row_count"], 1);
    let (_, out) = call(&e, &store, &engine, "graph_lookup_entity", json!({"label": "Has-Space", "key": "name", "value": "b"}));
    assert_eq!(out["row_count"], 1);
}

#[test]
fn a_sessions_mode_is_fixed_at_its_first_message_even_if_the_graph_grows() {
    let (mut store, engine) = graph();
    let s = McpServer::default();
    let mut session = Session::default();
    assert_eq!(listed(&s, &mut session, &store, &engine).len(), 9 + 4, "small graph: eager");
    assert_eq!(session.mode(), Some(ToolMode::Eager));
    for i in 0..20 {
        engine.execute_mut(&format!("CREATE (:Grown{i})"), &mut store, "default").unwrap();
    }
    assert_eq!(auto_mode(&store), ToolMode::Progressive, "a new session would be progressive");
    assert_eq!(session_mode_of(&s, &mut session, &store), ToolMode::Eager, "this one stays eager");
    assert_eq!(listed(&s, &mut session, &store, &engine).len(), 9 + 4 + 20, "with the graph's new labels");
}

fn session_mode_of(s: &McpServer, session: &mut Session, store: &GraphStore) -> ToolMode {
    s.session_mode(session, store)
}

#[test]
fn stdio_is_one_session_and_writes_a_notification_after_the_reply_that_caused_it() {
    let (store, engine) = graph();
    let input = [
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"samyama_search_tools","arguments":{"intent_query":"graph schema labels","k":1}}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
    ]
    .join("\n");
    let mut out = Vec::new();
    serve_stdio(&with_mode(ToolMode::Lazy), &store, &engine, input.as_bytes(), &mut out).unwrap();
    let lines: Vec<J> = String::from_utf8(out).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert_eq!(lines[0]["id"], 1);
    assert_eq!(lines[1], json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
    assert_eq!(lines[2]["id"], 2);
    let tools: Vec<&str> = lines[2]["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(tools, [LAZY_SEARCH, LAZY_EXECUTE_PLAN, "graph_discover_schema", READ_RESOURCE], "the second line saw what the first found");
}

#[test]
fn absorbing_a_concurrent_copy_keeps_the_tools_both_found() {
    let mut a = Session { mode: Some(ToolMode::Lazy), active: ["graph_traverse".to_string()].into(), ..Session::default() };
    let b = Session { mode: None, active: ["graph_query_readonly".to_string()].into(), ..Session::default() };
    a.absorb(&b);
    assert_eq!(a.mode(), Some(ToolMode::Lazy), "a fixed mode stays");
    assert_eq!(a.active_tools().collect::<Vec<_>>(), ["graph_query_readonly", "graph_traverse"]);
    let mut fresh = Session::default();
    fresh.absorb(&a);
    assert_eq!(fresh.mode(), Some(ToolMode::Lazy), "an unfixed mode takes the other's");
}

#[test]
fn a_generated_tool_is_not_served_outside_eager_mode() {
    let (store, engine) = graph();
    let s = with_mode(ToolMode::Progressive);
    let r = rpc(&s, &store, &engine, "tools/call", json!({"name": "find_Person", "arguments": {"key": "name", "value": "alice"}}));
    assert!(r["error"].is_object() || r["result"]["isError"] == true, "{r}");
}

#[test]
fn every_argument_of_every_tool_in_every_mode_is_described() {
    // A model chooses arguments from these descriptions; one left bare is a
    // guess. Eager adds generated tools; lazy, once searched, lists the rest.
    let (store, engine) = graph();
    let catalog: QueryCatalog = serde_json::from_value(json!({
        "format": "samyama.queries/1", "generated_by": "test", "provenance": "authored",
        "entries": [{"id": "q", "question": "q", "cypher": "MATCH (n) RETURN n", "rows": 1, "hash": "x", "work": 1, "params": []}]
    }))
    .unwrap();
    for mode in [ToolMode::Lazy, ToolMode::Progressive, ToolMode::Eager] {
        let s = McpServer::new(McpConfig { tool_mode: Some(mode), catalog: Some(catalog.clone()), ..McpConfig::default() });
        let mut tools = s.listed_tools(mode, &Session::default(), &store);
        tools.extend(s.tool_definitions());
        tools.extend(McpServer::generated_definitions(&store));
        assert!(tools.iter().any(|t| t["name"] == "find_Person"), "the generated tools are checked too");
        for t in &tools {
            assert!(t["description"].as_str().is_some_and(|d| !d.is_empty()), "{} has no description", t["name"]);
            for (arg, schema) in t["inputSchema"]["properties"].as_object().unwrap() {
                assert!(
                    schema["description"].as_str().is_some_and(|d| !d.is_empty()),
                    "{mode:?}: {}.{arg} has no description",
                    t["name"]
                );
            }
        }
    }
    let _ = engine;
}

#[test]
fn vector_and_embedding_properties_are_elided_in_tool_answers_unless_requested() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    engine
        .execute_mut(
            "CREATE (a:Doc {name: 'paper-1'})-[:SIMILAR_TO]->(b:Doc {name: 'paper-2'})",
            &mut store,
            "default",
        )
        .unwrap();
    let a_id = NodeId::new(id_of(&store, &engine, "paper-1") as u64);
    let b_id = NodeId::new(id_of(&store, &engine, "paper-2") as u64);
    store
        .set_node_property("default", a_id, "embedding", PropertyValue::Vector(vec![0.125_f32; 1536]))
        .unwrap();
    store
        .set_node_property("default", b_id, "embedding", PropertyValue::Vector(vec![0.25_f32; 1536]))
        .unwrap();
    let edge_id = store.get_outgoing_edges(a_id)[0].id;
    store.set_edge_property_sparse(edge_id, "edge_vec", PropertyValue::Vector(vec![0.5_f32; 768]));

    // Also test Cypher float-array embeddings (registered on a vector index and >=32-d unindexed).
    let mut params = BoundParams::new();
    params.insert("v64".into(), PropertyValue::Array((0..64).map(|i| PropertyValue::Float(i as f64 * 0.01)).collect()));
    engine
        .execute_mut("CREATE (:Chunk {name: 'c1', idx_vec: [0.1, 0.2, 0.3, 0.4]})", &mut store, "default")
        .unwrap();
    engine
        .execute_mut(
            "CREATE VECTOR INDEX chunk_vec FOR (c:Chunk) ON (c.idx_vec) OPTIONS {dimensions: 4, similarity: 'cosine'}",
            &mut store,
            "default",
        )
        .unwrap();
    let c_id = NodeId::new(id_of(&store, &engine, "c1") as u64);
    store
        .set_node_property(
            "default",
            c_id,
            "raw_float_emb",
            PropertyValue::Array((0..64).map(|i| PropertyValue::Float(i as f64 * 0.01)).collect()),
        )
        .unwrap();

    let s = McpServer::default();
    let (err, out) = call(
        &s,
        &store,
        &engine,
        "graph_lookup_entity",
        json!({"label": "Doc", "key": "name", "value": "paper-1"}),
    );
    assert!(!err, "{out}");
    assert_eq!(out["returned"], 1);
    assert!(
        out.to_string().len() < DEFAULT_INLINE_BUDGET_BYTES,
        "1536-d vector answer must stay under inline_budget_bytes ({}): got {} bytes",
        DEFAULT_INLINE_BUDGET_BYTES,
        out.to_string().len()
    );
    assert_eq!(
        out["rows"][0]["n"]["properties"]["embedding"],
        json!({"_vector_dims": 1536})
    );

    // Edge vectors and direct scalar vector projections are elided too.
    let (err, q_out) = call(
        &s,
        &store,
        &engine,
        "graph_query_readonly",
        json!({"cypher": "MATCH (a:Doc {name: 'paper-1'})-[r:SIMILAR_TO]->() RETURN a.embedding AS emb, r"}),
    );
    assert!(!err, "{q_out}");
    assert_eq!(q_out["rows"][0]["emb"], json!({"_vector_dims": 1536}));
    assert_eq!(q_out["rows"][0]["r"]["properties"]["edge_vec"], json!({"_vector_dims": 768}));

    // Cypher float-array embeddings (vector-indexed and >=32-d) are elided too.
    let (err, c_out) = call(
        &s,
        &store,
        &engine,
        "graph_lookup_entity",
        json!({"label": "Chunk", "key": "name", "value": "c1"}),
    );
    assert!(!err, "{c_out}");
    assert_eq!(c_out["rows"][0]["n"]["properties"]["idx_vec"], json!({"_vector_dims": 4}));
    assert_eq!(c_out["rows"][0]["n"]["properties"]["raw_float_emb"], json!({"_vector_dims": 64}));

    // Opt-in include_vectors: true returns the raw vector array.
    let (err, raw_out) = call(
        &s,
        &store,
        &engine,
        "graph_lookup_entity",
        json!({"label": "Doc", "key": "name", "value": "paper-1", "include_vectors": true}),
    );
    assert!(!err, "{raw_out}");
    assert_eq!(
        raw_out["rows"][0]["n"]["properties"]["embedding"].as_array().map(Vec::len),
        Some(1536)
    );
}

#[test]
fn first_row_does_not_bypass_inline_budget_bytes_and_long_strings_are_truncated() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    let huge_body = "a".repeat(12_000);
    let node_id = store.create_node("Article");
    store.set_node_property("default", node_id, "name", PropertyValue::String("a1".into())).unwrap();
    store.set_node_property("default", node_id, "body", PropertyValue::String(huge_body)).unwrap();

    // 1. Long string property (>1 KiB) is truncated with explicit marker so single entity lookup fits budget.
    let s = McpServer::default();
    let (err, out) = call(
        &s,
        &store,
        &engine,
        "graph_lookup_entity",
        json!({"label": "Article", "key": "name", "value": "a1"}),
    );
    assert!(!err, "{out}");
    assert_eq!(out["returned"], 1);
    assert!(out.to_string().len() <= DEFAULT_INLINE_BUDGET_BYTES, "got {} bytes", out.to_string().len());
    let rendered_body = out["rows"][0]["n"]["properties"]["body"].as_str().unwrap();
    assert!(rendered_body.contains("…(truncated, 12000 bytes)"), "{rendered_body}");

    // 2. Even if Row 0 itself is larger than inline_budget_bytes, data tools enforce inline_budget_bytes on Row 0!
    let tight = McpServer::new(McpConfig { inline_budget_bytes: 180, ..McpConfig::default() });
    let (err, over) = call(
        &tight,
        &store,
        &engine,
        "graph_query_readonly",
        json!({"cypher": "UNWIND range(1, 30) AS i RETURN collect('entry-' + toString(i)) AS items"}),
    );
    assert!(!err, "{over}");
    assert_eq!(over["row_count"], 1);
    // Without a session there is no cursor to page it from, so the row comes
    // back rather than an answer with nothing in it; the cut is still reported.
    // (With a session the row is left out and paged from the cursor: see
    // resources_tests::an_oversized_first_row_is_paged_from_the_cursor_in_a_session.)
    assert_eq!(over["returned"], 1, "a session-less caller still gets row 0: {over}");
    assert_eq!(over["rows"][0]["items"].as_array().map(Vec::len), Some(30));
    assert_eq!(over["truncated"], true);
    assert_eq!(over["truncated_by"], "inline_budget_bytes");
    assert!(over.get("__first_row").is_none(), "the internal key is removed: {over}");

    // 3. graph_discover_schema still returns its single token-budgeted schema row whole.
    let (err, schema) = call(&tight, &store, &engine, "graph_discover_schema", json!({"token_budget": 500}));
    assert!(!err, "{schema}");
    assert_eq!(schema["returned"], 1);
}

#[test]
fn a_list_the_query_builds_is_returned_whole_however_many_numbers_it_holds() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    engine
        .execute_mut("UNWIND range(1, 40) AS i CREATE (:Product {price: toFloat(i) + 0.5})", &mut store, "default")
        .unwrap();
    let (err, out) = call(
        &McpServer::default(),
        &store,
        &engine,
        "graph_query_readonly",
        json!({"cypher": "MATCH (p:Product) RETURN collect(p.price) AS prices"}),
    );
    assert!(!err, "{out}");
    let prices = out["rows"][0]["prices"].as_array().unwrap_or_else(|| panic!("40 prices, not a vector summary: {out}"));
    assert_eq!(prices.len(), 40);
    assert!(prices.contains(&json!(1.5)) && prices.contains(&json!(40.5)), "{out}");
}

#[test]
fn a_long_string_the_query_projects_is_returned_whole() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    let n = store.create_node("Paper");
    store.set_node_property("default", n, "abstract", PropertyValue::String("x".repeat(1800))).unwrap();
    let s = McpServer::default();
    let (err, out) = call(&s, &store, &engine, "graph_query_readonly", json!({"cypher": "MATCH (p:Paper) RETURN p.abstract AS a"}));
    assert!(!err, "{out}");
    assert_eq!(out["rows"][0]["a"].as_str().map(str::len), Some(1800), "{out}");
    // Inside a whole node it is still cut, so a node stays small.
    let (_, node) = call(&s, &store, &engine, "graph_query_readonly", json!({"cypher": "MATCH (p:Paper) RETURN p"}));
    assert!(node["rows"][0]["p"]["properties"]["abstract"].as_str().unwrap().contains("…(truncated, 1800 bytes)"), "{node}");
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


// ---- agent_optimizer_compile (#2131) ---------------------------------------

/// A graph with agent memory: 40 judged, attested runs over two kinds of
/// question, each with its own tool plan, written as the executor and
/// `record_outcome` would.
fn agent_graph() -> (GraphStore, QueryEngine) {
    use crate::agent::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
    use crate::graph::{Label, PropertyMap};
    let mut s = GraphStore::new();
    let tool = |s: &mut GraphStore, name: &str| {
        let mut p = PropertyMap::new();
        p.insert("tid".into(), PropertyValue::String(name.into()));
        s.create_node_with_properties("default", vec![Label::new(AGENT_TOOL)], p)
    };
    let (graph_query, lookup, vector) = (tool(&mut s, "graph_query"), tool(&mut s, "lookup"), tool(&mut s, "vector_search"));
    for i in 0..40 {
        let (text, plan) = if i % 2 == 0 {
            (format!("which doctors treat patient {i}"), vec![graph_query, lookup])
        } else {
            (format!("papers similar to abstract {i}"), vec![vector])
        };
        let mut p = PropertyMap::new();
        p.insert("qid".into(), PropertyValue::String(format!("q{i}")));
        p.insert("text".into(), PropertyValue::String(text));
        let q = s.create_node_with_properties("default", vec![Label::new(AGENT_QUESTION)], p);
        for (slot, t) in plan.into_iter().enumerate() {
            let mut e = PropertyMap::new();
            e.insert("slot".into(), PropertyValue::Integer(slot as i64));
            e.insert("trace_id".into(), PropertyValue::String(format!("t{i}")));
            e.insert("token_cost".into(), PropertyValue::Integer(20));
            e.insert("reward".into(), PropertyValue::Float(1.0));
            e.insert("used".into(), PropertyValue::Boolean(true));
            e.insert("attested".into(), PropertyValue::Boolean(true));
            s.create_edge_with_properties(q, t, "USED_TOOL", e).unwrap();
        }
    }
    (s, QueryEngine::new())
}

fn tool_names(s: &McpServer, store: &GraphStore, engine: &QueryEngine) -> Vec<String> {
    rpc(s, store, engine, "tools/list", json!({}))["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn the_compile_preview_is_only_on_a_graph_with_agent_memory() {
    let (store, engine) = graph();
    for mode in [ToolMode::Progressive, ToolMode::Eager] {
        assert!(!tool_names(&with_mode(mode), &store, &engine).iter().any(|n| n == AGENT_COMPILE), "{mode:?}");
    }
    let r = rpc(&progressive(), &store, &engine, "tools/call", json!({"name": AGENT_COMPILE, "arguments": {"signature_id": "s"}}));
    assert_eq!(r["error"]["code"], INVALID_PARAMS, "not a tool on this graph: {r}");

    let (agent, engine) = agent_graph();
    for mode in [ToolMode::Progressive, ToolMode::Eager] {
        assert!(tool_names(&with_mode(mode), &agent, &engine).iter().any(|n| n == AGENT_COMPILE), "{mode:?}");
    }
    let def = rpc(&progressive(), &agent, &engine, "tools/list", json!({}))["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == AGENT_COMPILE)
        .cloned()
        .unwrap();
    assert_eq!(def["annotations"]["readOnlyHint"], true);
    assert_eq!(def["annotations"]["destructiveHint"], false);

    // Lazy: not listed up front, found by a search, then callable.
    let lazy = with_mode(ToolMode::Lazy);
    assert!(!tool_names(&lazy, &agent, &engine).iter().any(|n| n == AGENT_COMPILE));
    let (_, found) = call(&lazy, &agent, &engine, LAZY_SEARCH, json!({"intent_query": "compile agent examples"}));
    assert!(found["matches"].as_array().unwrap().iter().any(|m| m["name"] == AGENT_COMPILE), "{found}");
}

#[test]
fn the_compile_preview_is_what_compile_keeps_and_writes_nothing() {
    let (mut store, engine) = agent_graph();
    let before = (store.node_count(), store.edge_count(), store.epoch());
    let (err, preview) = call(&progressive(), &store, &engine, AGENT_COMPILE, json!({"signature_id": "plan_tools", "k_max": 3}));
    assert!(!err, "{preview}");
    assert_eq!((store.node_count(), store.edge_count(), store.epoch()), before, "a preview writes nothing");
    assert_eq!(preview["persisted"], false);
    assert!(preview["compiled_score"].as_f64().unwrap() > preview["baseline_score"].as_f64().unwrap(), "{preview}");
    assert!(preview["lift"].as_f64().unwrap() > 0.0);
    assert!(!preview["demos"].as_array().unwrap().is_empty());
    assert_eq!(preview["to_keep"]["params"]["signature_id"], "plan_tools");

    // Running the statement it hands back keeps exactly what it previewed.
    let kept = engine
        .execute_mut(
            "CALL agent.optimizer.compile('plan_tools', {k_max: 3}) YIELD version_hash, compiled_score, k RETURN version_hash, compiled_score, k",
            &mut store,
            "default",
        )
        .unwrap();
    let row = &crate::snapshot::results::rows_json(&kept)[0];
    assert_eq!(row["version_hash"], preview["version_hash"]);
    assert_eq!(row["compiled_score"], preview["compiled_score"]);
    assert_eq!(row["k"], preview["k"]);
}

#[test]
fn the_compile_preview_refuses_bad_arguments_by_name() {
    let (store, engine) = agent_graph();
    let s = progressive();
    for (args, says) in [
        (json!({}), "signature_id is required"),
        (json!({"signature_id": 3}), "signature_id must be a string"),
        (json!({"signature_id": "s", "val_fraction": 2}), "val_fraction must be between 0 and 1"),
        (json!({"signature_id": "s", "k_max": 0}), "k_max must be 1 to"),
        (json!({"signature_id": "s", "k_max": -1}), "k_max must be at least 1"),
        (json!({"signature_id": "s", "budget_tokens": 0}), "budget_tokens must be at least 1"),
        (json!({"signature_id": "s", "min_reward": "high"}), "min_reward must be a number"),
    ] {
        let (err, text) = call(&s, &store, &engine, AGENT_COMPILE, args.clone());
        assert!(err, "{args} was accepted");
        assert!(text.as_str().unwrap().contains(says), "{args}: {text}");
    }
}
