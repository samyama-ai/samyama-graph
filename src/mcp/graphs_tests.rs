//! Several graphs behind one server (#2523).

use super::*;

/// `sales`: 30 customers. `hr`: 2 employees and a catalogue. Both have a node
/// with id 1, so an answer from the wrong graph would look right.
fn graphs(mode: Option<ToolMode>) -> Graphs {
    let engine = QueryEngine::new();
    let store = |stmt: &str| {
        let mut s = GraphStore::new();
        engine.execute_mut(stmt, &mut s, "default").unwrap();
        s
    };
    let catalog = serde_json::from_value(json!({
        "format": "samyama.queries/1", "generated_by": "test", "provenance": "authored",
        "entries": [{"id": "staff", "question": "Who works here?", "cypher": "MATCH (e:Employee) RETURN e.name AS name ORDER BY name",
                     "rows": 2, "hash": "x", "work": 1, "params": []}]
    }))
    .unwrap();
    Graphs::new(
        McpConfig { tool_mode: mode, ..McpConfig::default() },
        vec![
            Graph { name: "sales".into(), store: store("UNWIND range(1, 30) AS i CREATE (:Customer {name: 'c' + toString(i)})"), catalog: None },
            Graph { name: "hr".into(), store: store("CREATE (:Employee {name: 'ann'}), (:Employee {name: 'bob'})"), catalog: Some(catalog) },
        ],
    )
    .unwrap()
}

/// One client.
struct Client {
    graphs: Graphs,
    session: GraphSessions,
}

impl Client {
    fn new(mode: Option<ToolMode>) -> Client {
        let graphs = graphs(mode);
        let session = graphs.session();
        Client { graphs, session }
    }

    fn send(&mut self, method: &str, params: J) -> (J, Vec<J>) {
        let msg = json!({"jsonrpc": "2.0", "id": 7, "method": method, "params": params}).to_string();
        let out = self.graphs.handle_text(&msg, &mut self.session, &QueryEngine::new());
        let reply = out.reply.expect("a request is answered");
        assert_eq!(reply["id"], 7, "{reply}");
        (reply, out.notifications)
    }

    fn call(&mut self, tool: &str, args: J) -> (bool, J) {
        let r = self.send("tools/call", json!({"name": tool, "arguments": args})).0["result"].clone();
        let failed = r["isError"].as_bool().unwrap_or_else(|| panic!("not a tool's answer: {r}"));
        (failed, if failed { r["content"][0]["text"].clone() } else { r["structuredContent"].clone() })
    }

    fn tools(&mut self) -> Vec<J> {
        self.send("tools/list", json!({})).0["result"]["tools"].as_array().unwrap().clone()
    }

    fn uris(&mut self) -> Vec<String> {
        let r = self.send("resources/list", json!({})).0;
        r["result"]["resources"].as_array().unwrap().iter().map(|x| x["uri"].as_str().unwrap().into()).collect()
    }
}

const COUNT: &str = "MATCH (n) RETURN count(n) AS n";

#[test]
fn each_call_is_answered_from_the_graph_it_names() {
    let mut c = Client::new(None);
    for (graph, n) in [("sales", 30), ("hr", 2), ("sales", 30)] {
        let (failed, out) = c.call("graph_query_readonly", json!({"graph": graph, "cypher": COUNT}));
        assert!(!failed, "{out}");
        assert_eq!(out["rows"], json!([{"n": n}]), "{graph}");
    }
    let (_, out) = c.call("graph_execute_plan", json!({"graph": "hr", "steps": [{"op": "cypher_read", "cypher": COUNT}]}));
    assert_eq!(out["rows"], json!([{"n": 2}]));
    let (failed, out) = c.call("graph_invoke_catalog_query", json!({"graph": "hr", "entry_id": "staff"}));
    assert_eq!((failed, &out["rows"][0]["name"]), (false, &json!("ann")));
}

#[test]
fn a_call_that_names_no_graph_is_refused_not_guessed() {
    let mut c = Client::new(None);
    for (args, why) in [
        (json!({"cypher": COUNT}), "graph is required: this server has several, sales, hr"),
        (json!({"cypher": COUNT, "graph": "HR"}), "no graph \"HR\"; there are sales, hr"),
        (json!({"cypher": COUNT, "graph": 1}), "no graph 1; there are sales, hr"),
    ] {
        assert_eq!(c.call("graph_query_readonly", args), (true, json!(why)));
    }
    let (r, _) = c.send("prompts/get", json!({"name": "explore-kg", "arguments": {"goal": "x"}}));
    assert!(r["error"]["message"].as_str().unwrap().contains("graph is required"), "{r}");
    // No arguments at all, or not an object, is an answer too, not a panic.
    let (r, _) = c.send("tools/call", json!({"name": "graph_discover_schema"}));
    assert_eq!(r["result"]["isError"], true, "{r}");
    let (r, _) = c.send("tools/call", json!({"name": "graph_discover_schema", "arguments": [1]}));
    assert_eq!(r["result"]["isError"], true, "{r}");
}

#[test]
fn every_tool_asks_for_the_graph_and_is_listed_once() {
    let mut c = Client::new(None);
    let tools = c.tools();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names.iter().collect::<BTreeSet<_>>().len(), names.len(), "{names:?}");
    assert!(names.contains(&"graph_invoke_catalog_query"), "one of the graphs has a catalogue: {names:?}");
    for t in &tools {
        let asks = t["inputSchema"]["required"].as_array().is_some_and(|r| r.contains(&json!("graph")));
        assert_eq!(asks, t["name"] != READ_RESOURCE, "{t}");
        if asks {
            assert_eq!(t["inputSchema"]["properties"]["graph"]["enum"], json!(["sales", "hr"]));
        }
    }
    let (init, _) = c.send("initialize", json!({}));
    assert!(init["result"]["instructions"].as_str().unwrap().contains("several graphs: sales, hr"), "{init}");
    let (r, _) = c.send("resources/read", json!({"uri": "samyama://hr/sdk/tools.d.ts"}));
    assert!(r["result"]["contents"][0]["text"].as_str().unwrap().contains("graph: \"sales\" | \"hr\";"), "{r}");
}

#[test]
fn resources_are_read_from_the_graph_in_their_uri() {
    let mut c = Client::new(None);
    let mut node = |g: &str| {
        let r = c.send("resources/read", json!({"uri": format!("samyama://{g}/node/1")})).0;
        r["result"]["contents"][0]["text"].as_str().unwrap_or_else(|| panic!("{r}")).to_string()
    };
    assert!(node("sales").contains("Customer") && node("hr").contains("Employee"));
    let (r, _) = c.send("resources/read", json!({"uri": "samyama://default/node/1"}));
    assert!(r["error"]["message"].as_str().unwrap().contains("serves the graphs sales, hr"), "{r}");
    let (failed, out) = c.call(READ_RESOURCE, json!({"uri": "samyama://hr/node/1"}));
    assert!(!failed && out.to_string().contains("Employee"), "{out}");
    let (failed, out) = c.call(READ_RESOURCE, json!({}));
    assert!(failed, "{out}");

    let uris = c.uris();
    assert!(uris.contains(&"samyama://sales/schema".into()) && uris.contains(&"samyama://hr/schema".into()), "{uris:?}");
    assert_eq!(uris.iter().filter(|u| u.ends_with("/catalog/queries")).collect::<Vec<_>>(), ["samyama://hr/catalog/queries"]);
    let (r, _) = c.send("resources/templates/list", json!({}));
    let templates = r["result"]["resourceTemplates"].to_string();
    assert!(templates.contains("samyama://sales/node/{id}") && templates.contains("samyama://hr/node/{id}"), "{templates}");
    let (r, _) = c.send("resources/subscribe", json!({"uri": "samyama://hr/schema"}));
    assert_eq!(r["result"], json!({}));
}

#[test]
fn a_cut_answer_is_paged_from_its_own_graph() {
    let mut c = Client::new(None);
    let (_, out) = c.call("graph_query_readonly", json!({"graph": "sales", "cypher": "MATCH (c:Customer) RETURN c.name AS n"}));
    let uri = out["resource_uri"].as_str().unwrap().to_string();
    assert!(uri.starts_with("samyama://sales/results/"), "{uri}");
    // Listing tools looks at every graph's session; the cursors stay put.
    c.call("graph_query_readonly", json!({"graph": "hr", "cypher": "UNWIND range(1, 40) AS i RETURN i"}));
    c.tools();
    assert_eq!(c.uris().iter().filter(|u| u.contains("/results/")).count(), 2);
    let (failed, page) = c.call(READ_RESOURCE, json!({"uri": format!("{uri}?offset=29")}));
    assert!(!failed, "{page}");
    assert_eq!(page["rows"].as_array().unwrap().len(), 1);
    assert!(c.uris().contains(&uri));
    let (failed, _) = c.call(READ_RESOURCE, json!({"uri": uri.replace("sales", "hr")}));
    assert!(failed, "the other graph has no such cursor");
}

#[test]
fn a_lazy_client_finds_a_tool_once_for_all_graphs() {
    let mut c = Client::new(Some(ToolMode::Lazy));
    assert_eq!(c.tools().len(), 3);
    let use_on = |c: &mut Client, g: &str| {
        let (r, n) = c.send("tools/call", json!({"name": "graph_query_readonly", "arguments": {"graph": g, "cypher": COUNT}}));
        assert_eq!(r["result"]["isError"], false, "{r}");
        n.len()
    };
    assert_eq!(use_on(&mut c, "sales"), 1, "the list grew, and the client is told");
    assert_eq!(c.tools().len(), 4);
    assert_eq!(use_on(&mut c, "hr"), 0, "the same tool: the list did not grow");
    assert_eq!(c.tools().len(), 4);
    // A match hands over the schema the tool is really called with.
    let (_, out) = c.call(super::super::LAZY_SEARCH, json!({"graph": "hr", "intent_query": "run pagerank algorithm", "k": 1}));
    assert_eq!(out["matches"][0]["inputSchema"]["properties"]["graph"]["enum"], json!(["sales", "hr"]), "{out}");
}

#[test]
fn a_prompt_names_its_graph() {
    let mut c = Client::new(None);
    let (r, _) = c.send("prompts/list", json!({}));
    for p in r["result"]["prompts"].as_array().unwrap() {
        assert_eq!(p["arguments"].as_array().unwrap().last().unwrap()["name"], "graph", "{p}");
    }
    let (r, _) = c.send("prompts/get", json!({"name": "explore-kg", "arguments": {"goal": "x", "graph": "hr"}}));
    let text = r["result"]["messages"][0]["content"]["text"].as_str().unwrap();
    assert!(text.contains("samyama://hr/schema") && text.ends_with("Pass \"graph\": \"hr\" to every tool."), "{text}");
}

#[test]
fn one_graph_is_served_as_before_whatever_its_name() {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    engine.execute_mut("CREATE (:A {name: 'x'})", &mut store, "default").unwrap();
    let mut alone = GraphStore::new();
    engine.execute_mut("CREATE (:A {name: 'x'})", &mut alone, "default").unwrap();
    let one = Graphs::new(McpConfig::default(), vec![Graph { name: "clinical".into(), store, catalog: None }]).unwrap();
    let plain = McpServer::default();
    let (mut a, mut b) = (one.session(), Session::persistent());
    for (method, params) in [
        ("initialize", json!({})),
        ("tools/list", json!({})),
        ("prompts/list", json!({})),
        ("tools/call", json!({"name": "graph_query_readonly", "arguments": {"cypher": COUNT}})),
        ("nope", json!({})),
    ] {
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
        assert_eq!(
            one.handle_text(&msg, &mut a, &engine).reply,
            plain.handle_text_in(&msg, &mut b, &alone, &engine).reply,
            "{method}"
        );
    }
    let read = json!({"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"uri": "samyama://clinical/schema"}});
    let r = one.handle_text(&read.to_string(), &mut a, &engine).reply.unwrap();
    assert!(r["result"].is_object(), "its URIs carry its name: {r}");
}

#[test]
fn messages_that_are_not_requests_are_handled_as_for_one_graph() {
    let mut c = Client::new(None);
    let mut raw = |text: &str| c.graphs.handle_text(text, &mut c.session, &QueryEngine::new()).reply;
    assert_eq!(raw(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#), None);
    assert_eq!(raw("{").unwrap()["error"]["code"], -32700);
    assert_eq!(raw("[]").unwrap()["error"]["code"], -32600);
    assert_eq!(raw(r#"{"id":1,"method":"tools/list"}"#).unwrap()["error"]["code"], -32600, "no jsonrpc");
    for (id, params) in [("null", "{}"), ("1", "[1]"), ("1", "null"), ("1", "\"x\"")] {
        for method in ["tools/call", "tools/list", "prompts/get", "resources/read", "resources/list"] {
            let r = raw(&format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{params}}}"#));
            assert!(r.is_some(), "{method} {params}");
        }
    }
    // A null id is still a request, and still has to say which graph.
    let r = raw(r#"{"jsonrpc":"2.0","id":null,"method":"tools/call","params":{"name":"graph_discover_schema","arguments":{}}}"#);
    assert_eq!(r.unwrap()["result"]["isError"], true);
    assert_eq!(raw(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#).unwrap()["result"], json!({}));
}

#[test]
fn graphs_that_cannot_be_told_apart_are_refused() {
    let new = |names: &[&str], mode| {
        let graphs = names.iter().map(|n| Graph { name: n.to_string(), store: GraphStore::new(), catalog: None }).collect();
        Graphs::new(McpConfig { tool_mode: mode, ..McpConfig::default() }, graphs).err()
    };
    assert_eq!(new(&["a", "b-1.x_y"], None), None);
    assert!(new(&["a", "a"], None).unwrap().contains("two graphs are named \"a\""));
    assert!(new(&[], None).is_some());
    for bad in ["", "a b", "a/b", "..", "é", &"x".repeat(65)] {
        assert!(new(&[bad], None).unwrap().contains("cannot name a graph"), "{bad:?}");
    }
    assert!(new(&["a", "b"], Some(ToolMode::Eager)).unwrap().contains("several graphs"));
    assert_eq!(new(&["a"], Some(ToolMode::Eager)), None);
}
