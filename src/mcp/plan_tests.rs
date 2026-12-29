//! `graph_execute_plan` against a small graph (#2220).

use super::super::{estimated_tokens, McpConfig, Session, ToolMode, LAZY_SEARCH, READ_RESOURCE};
use super::*;

/// Drugs and what they interact with, and one company.
///
///   warfarin -INTERACTS-> aspirin (score 9), ibuprofen (7), vitamin k (no score)
///   aspirin  -INTERACTS-> ibuprofen, ginkgo (3)
///   acme     -MAKES-> warfarin
fn graph() -> (GraphStore, QueryEngine) {
    let engine = QueryEngine::new();
    let mut store = GraphStore::new();
    for stmt in [
        "CREATE (:Drug {name: 'warfarin', risk: 10, approved: true, since: date('1954-06-08')}), \
         (:Drug {name: 'aspirin', risk: 9, approved: true}), (:Drug {name: 'ibuprofen', risk: 7.0, approved: true}), \
         (:Drug {name: 'ginkgo', risk: 3, approved: false}), (:Drug {name: 'vitamin k'}), (:Company {name: 'acme'})",
        "MATCH (a:Drug {name: 'warfarin'}), (b:Drug) WHERE b.name IN ['aspirin', 'ibuprofen', 'vitamin k'] CREATE (a)-[:INTERACTS]->(b)",
        "MATCH (a:Drug {name: 'aspirin'}), (b:Drug) WHERE b.name IN ['ibuprofen', 'ginkgo'] CREATE (a)-[:INTERACTS]->(b)",
        "MATCH (a:Company), (b:Drug {name: 'warfarin'}) CREATE (a)-[:MAKES]->(b)",
        "CREATE FULLTEXT INDEX names FOR (d:Drug) ON (d.name)",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    (store, engine)
}

fn server() -> McpServer {
    McpServer::new(McpConfig { tool_mode: Some(ToolMode::Progressive), ..McpConfig::default() })
}

/// The tool's answer, or its error.
fn run(s: &McpServer, session: &mut Session, args: J) -> Result<J, String> {
    let (store, engine) = graph();
    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": {"name": EXECUTE_PLAN, "arguments": args}});
    let reply = s.handle_in(&msg, session, &store, &engine).reply.unwrap();
    let r = &reply["result"];
    match r["isError"].as_bool() {
        Some(false) => Ok(r["structuredContent"].clone()),
        Some(true) => Err(r["content"][0]["text"].as_str().unwrap().to_string()),
        None => panic!("a protocol error: {reply}"),
    }
}

fn plan(steps: J) -> Result<J, String> {
    run(&server(), &mut Session::default(), json!({"steps": steps}))
}

/// The one column of a plan's rows.
fn column(answer: &J, name: &str) -> Vec<J> {
    answer["rows"].as_array().unwrap().iter().map(|r| r[name].clone()).collect()
}

fn lookup(name: &str) -> J {
    json!({"op": "lookup_entity", "label": "Drug", "key": "name", "value": name})
}

/// Every drug, as `name`, `risk` and `d`.
fn drugs() -> J {
    json!({"op": "cypher_read", "cypher": "MATCH (d:Drug) RETURN d, d.name, d.risk AS risk ORDER BY d.name"})
}

#[test]
fn a_plan_chains_its_steps_and_returns_only_the_last_ones_rows() {
    let out = plan(json!([
        lookup("warfarin"),
        {"op": "traverse", "start_id": "$step_1", "edge_types": ["INTERACTS"], "max_hops": 2},
        {"op": "filter", "where": [{"column": "node.risk", "op": ">", "value": 5}]},
        {"op": "project", "columns": ["node.name AS drug", "node.risk AS risk", "hops"], "order_by": "risk", "descending": true},
    ]))
    .unwrap();
    assert_eq!(out["rows"], json!([
        {"drug": "aspirin", "risk": 9, "hops": 1},
        {"drug": "ibuprofen", "risk": 7.0, "hops": 1},
    ]));
    assert_eq!(out["columns"], json!(["drug", "risk", "hops"]));
    assert_eq!(out["step_rows"], json!([1, 4, 2, 2]), "how many rows each step had, and nothing else of them");
    assert!(!out.to_string().contains("ginkgo"), "an intermediate row reached the answer: {out}");
}

#[test]
fn return_names_an_earlier_step() {
    let steps = json!([lookup("aspirin"), {"op": "traverse", "start_id": "$step_1"}]);
    let out = run(&server(), &mut Session::default(), json!({"steps": steps, "return": "$step_1"})).unwrap();
    assert_eq!(column(&out, "node")[0]["properties"]["name"], "aspirin");
    for bad in ["$step_3", "$step_0", "$step_1.node", "$step_1[0]", "step_1"] {
        let e = run(&server(), &mut Session::default(), json!({"steps": steps, "return": bad})).unwrap_err();
        assert!(e.contains("return must be one of this plan's steps"), "{bad}: {e}");
    }
}

#[test]
fn a_traversal_gives_each_node_once_at_its_nearest_distance() {
    // ibuprofen is one hop from warfarin and two through aspirin.
    let hops = |args: J| -> Vec<(String, i64)> {
        let mut step = json!({"op": "traverse", "start_id": "$step_1"});
        step.as_object_mut().unwrap().extend(args.as_object().unwrap().clone());
        let out = plan(json!([lookup("warfarin"), step, {"op": "project", "columns": ["node.name AS n", "hops"]}])).unwrap();
        let mut v: Vec<(String, i64)> = out["rows"].as_array().unwrap().iter()
            .map(|r| (r["n"].as_str().unwrap().into(), r["hops"].as_i64().unwrap())).collect();
        v.sort();
        v
    };
    let named = |v: &[(&str, i64)]| v.iter().map(|(n, h)| (n.to_string(), *h)).collect::<Vec<_>>();
    assert_eq!(hops(json!({"max_hops": 3})), named(&[("aspirin", 1), ("ginkgo", 2), ("ibuprofen", 1), ("vitamin k", 1)]));
    assert_eq!(hops(json!({"direction": "in"})), named(&[("acme", 1)]));
    assert_eq!(hops(json!({"direction": "both", "edge_types": ["MAKES"]})), named(&[("acme", 1)]));
    assert_eq!(hops(json!({"direction": "both"})).len(), 4);
    assert_eq!(hops(json!({"max_hops": 3, "limit": 2})).len(), 2);
}

#[test]
fn a_traversal_agrees_with_graph_traverse() {
    let (store, engine) = graph();
    let s = server();
    let ids = |v: &J, c: &str| { let mut i: Vec<u64> = column(v, c).iter().map(|n| n["_id"].as_u64().unwrap()).collect(); i.sort(); i };
    for start in 1..=6 {
        for direction in ["out", "in", "both"] {
            for max_hops in 1..=3 {
                let args = json!({"start_id": start, "direction": direction, "max_hops": max_hops});
                let mut step = args.clone();
                step["op"] = json!("traverse");
                let Ok(tool) = s.traverse(&args, &store, &engine) else { panic!("graph_traverse failed") };
                let Ok(plan) = s.execute_plan(&json!({"steps": [step]}), &store, &engine) else { panic!("the plan failed") };
                assert_eq!(ids(&plan, "node"), ids(&tool, "m"), "{args}");
            }
        }
    }
}

#[test]
fn a_binding_is_a_list_a_property_or_one_rows_value() {
    // A list of ids into a query's parameters.
    let q = "MATCH (d) WHERE id(d) IN $ids RETURN count(d) AS n";
    let out = plan(json!([drugs(), {"op": "cypher_read", "cypher": q, "params": {"ids": "$step_1.d"}}])).unwrap();
    assert_eq!(column(&out, "n"), [json!(5)]);
    // A property of a node; a null one is left out.
    let out = plan(json!([drugs(), {"op": "cypher_read", "cypher": "RETURN size($r) AS n", "params": {"r": "$step_1.d.risk"}}])).unwrap();
    assert_eq!(column(&out, "n"), [json!(4)]);
    // A column whose own name has a dot in it.
    let out = plan(json!([drugs(), {"op": "lookup_entity", "label": "Drug", "key": "name", "value": "$step_1.d.name"}])).unwrap();
    assert_eq!(out["row_count"], 5);
    // One row's value, nested in a longer argument.
    let out = plan(json!([drugs(), {"op": "cypher_read", "cypher": "RETURN $m.first AS n", "params": {"m": {"first": "$step_1[0].d.name"}}}])).unwrap();
    assert_eq!(column(&out, "n"), [json!("aspirin")]);
}

#[test]
fn a_bound_value_is_a_value_whatever_it_says() {
    let evil = "x' OR 1=1 RETURN n //";
    let out = plan(json!([
        {"op": "cypher_read", "cypher": "RETURN $v AS v", "params": {"v": evil}},
        {"op": "lookup_entity", "label": "Drug", "key": "name", "value": "$step_1"},
    ]))
    .unwrap();
    assert_eq!(out["step_rows"], json!([1, 0]));
}

#[test]
fn a_filter_compares_numbers_strings_nulls_and_lists() {
    let kept = |op: &str, column_: &str, value: J| -> Vec<J> {
        let mut c = json!({"column": column_, "op": op});
        if !value.is_null() {
            c["value"] = value;
        }
        let out = plan(json!([drugs(), {"op": "filter", "where": [c]}, {"op": "project", "columns": ["d.name AS n"]}])).unwrap();
        column(&out, "n")
    };
    let all = ["aspirin", "ginkgo", "ibuprofen", "vitamin k", "warfarin"];
    // 7 finds the 7.0 stored as a float.
    assert_eq!(kept("=", "risk", json!(7)), ["ibuprofen"]);
    assert_eq!(kept("<>", "risk", json!(7)), ["aspirin", "ginkgo", "warfarin"], "a null is neither equal nor unequal");
    assert_eq!(kept("<", "risk", json!(7)), ["ginkgo"]);
    assert_eq!(kept("<=", "risk", json!(7)), ["ginkgo", "ibuprofen"]);
    assert_eq!(kept(">", "risk", json!(9)), ["warfarin"]);
    assert_eq!(kept(">=", "risk", json!(9)), ["aspirin", "warfarin"]);
    assert_eq!(kept("in", "risk", json!([3, 10, "9"])), ["ginkgo", "warfarin"], "\"9\" is not 9");
    assert_eq!(kept("contains", "d.name", json!("in")), ["aspirin", "ginkgo", "vitamin k", "warfarin"]);
    assert_eq!(kept("starts_with", "d.name", json!("w")), ["warfarin"]);
    assert_eq!(kept("is_null", "risk", J::Null), ["vitamin k"]);
    assert_eq!(kept("is_not_null", "risk", J::Null).len(), 4);
    assert_eq!(kept("=", "d.approved", json!(false)), ["ginkgo"]);
    assert_eq!(kept(">", "d.name", json!(5)), Vec::<J>::new(), "a string does not order against a number");
    assert_eq!(kept("contains", "d._labels", json!("Drug")), Vec::<J>::new(), "a list is not a string");
    assert_eq!(kept(">=", "d._id", json!(0)), all);
}

#[test]
fn a_filter_keeps_the_nodes_another_step_found() {
    // The ranking, cut down to the drugs warfarin interacts with.
    let out = plan(json!([
        lookup("warfarin"),
        {"op": "traverse", "start_id": "$step_1", "edge_types": ["INTERACTS"]},
        {"op": "run_algorithm", "algorithm": "algo.pageRank"},
        {"op": "filter", "where": [{"column": "node", "op": "in", "value": "$step_2"}]},
        {"op": "project", "columns": ["node.name AS n"], "limit": 1},
    ]))
    .unwrap();
    assert_eq!(out["step_rows"], json!([1, 3, 6, 3, 1]));
    assert_eq!(column(&out, "n"), ["ibuprofen"], "the one with two relationships in");
}

#[test]
fn every_condition_must_hold_and_from_picks_the_input() {
    let out = plan(json!([
        drugs(),
        lookup("aspirin"),
        {"op": "filter", "from": "$step_1", "where": [
            {"column": "risk", "op": ">", "value": 2}, {"column": "risk", "op": "<", "value": 8}]},
    ]))
    .unwrap();
    assert_eq!(column(&out, "d.name"), ["ginkgo", "ibuprofen"]);
}

#[test]
fn a_projection_orders_cuts_and_drops_repeats() {
    let rows = |args: J| {
        let mut step = json!({"op": "project"});
        step.as_object_mut().unwrap().extend(args.as_object().unwrap().clone());
        plan(json!([drugs(), step])).unwrap()
    };
    let out = rows(json!({"columns": ["d.name AS n"], "order_by": "risk", "descending": true}));
    assert_eq!(column(&out, "n"), ["warfarin", "aspirin", "ibuprofen", "ginkgo", "vitamin k"], "no risk comes last");
    let out = rows(json!({"columns": ["d.name AS n"], "order_by": "risk"}));
    assert_eq!(column(&out, "n"), ["ginkgo", "ibuprofen", "aspirin", "warfarin", "vitamin k"], "and last again");
    let out = rows(json!({"columns": ["d.approved as ok"], "distinct": true, "order_by": "ok", "descending": true, "limit": 2}));
    assert_eq!(column(&out, "ok"), [json!(true), json!(false)]);
    let out = rows(json!({"limit": 2}));
    assert_eq!(out["columns"], json!(["d", "d.name", "risk"]), "no columns named keeps them all");
    assert_eq!(out["returned"], 2);
}

#[test]
fn a_relationships_ends_and_type_can_be_read() {
    let out = plan(json!([
        {"op": "cypher_read", "cypher": "MATCH (:Company)-[r]->() RETURN r"},
        {"op": "project", "columns": ["r._type AS t", "r._start AS s", "r._end AS e", "r.none AS x"]},
    ]))
    .unwrap();
    assert_eq!(out["rows"], json!([{"t": "MAKES", "s": 6, "e": 1, "x": null}]));
}

#[test]
fn a_full_text_search_feeds_the_next_step() {
    let out = plan(json!([
        {"op": "vector_search", "fulltext_index": "names", "query_text": "aspirin"},
        {"op": "traverse", "start_id": "$step_1"},
        {"op": "project", "columns": ["node.name AS n"], "order_by": "n"},
    ]))
    .unwrap();
    assert_eq!(column(&out, "n"), ["ginkgo", "ibuprofen"]);
}

#[test]
fn a_bad_plan_is_refused_before_any_step_runs_and_says_which_step() {
    let ok = lookup("aspirin");
    for (steps, why) in [
        (json!([]), "a plan has 1 to 20 steps, not 0"),
        (json!("x"), "steps must be an array"),
        (J::Array(vec![ok.clone(); MAX_PLAN_STEPS + 1]), "a plan has 1 to 20 steps, not 21"),
        (json!([ok, 5]), "step 2: must be an object"),
        (json!([{"label": "Drug"}]), "step 1: needs an op"),
        (json!([ok, {"op": "delete"}]), "step 2: no op \"delete\"; the ops are lookup_entity, vector_search"),
        (json!([{"op": "traverse", "start_id": 1, "hops": 2}]), "step 1: traverse takes no \"hops\"; it takes start_id"),
        (json!([{"op": "traverse", "start_id": "$step_1"}]), "step 1: $step_1 has not run yet"),
        (json!([ok, {"op": "cypher_read", "cypher": "RETURN 1", "params": {"a": [{"b": "$step_9"}]}}]), "step 2: $step_9 has not run yet"),
        (json!([ok, {"op": "traverse", "start_id": "$step_x"}]), "step 2: \"$step_x\" is not a binding"),
        (json!([ok, {"op": "traverse", "start_id": "$step_1[a]"}]), "is not a binding"),
        (json!([ok, {"op": "traverse", "start_id": "$step_1."}]), "is not a binding"),
        (json!([ok, {"op": "traverse", "start_id": "$step_0"}]), "is not a binding"),
    ] {
        let e = plan(steps.clone()).unwrap_err();
        assert!(e.contains(why), "{steps}: {e}");
    }
    let e = run(&server(), &mut Session::default(), json!({"steps": [ok], "limit": 3})).unwrap_err();
    assert!(e.contains("not \"limit\""), "{e}");
}

#[test]
fn a_step_that_fails_says_which_one_and_why() {
    let d = drugs();
    for (steps, why) in [
        (json!([{"op": "lookup_entity", "label": "Nope", "key": "name", "value": 1}]), "step 1 (lookup_entity): no label \"Nope\""),
        (json!([{"op": "lookup_entity", "label": "Drug", "key": "a b", "value": 1}]), "key must match"),
        (json!([{"op": "lookup_entity", "label": "Drug", "key": "name"}]), "value is required"),
        (json!([{"op": "cypher_read", "cypher": "CREATE (n)"}]), "step 1 (cypher_read): this tool is read-only"),
        (json!([{"op": "run_algorithm", "algorithm": "algo.fastRP"}]), "writes to the graph"),
        (json!([{"op": "traverse", "start_id": 999}]), "no node with id 999"),
        (json!([{"op": "traverse", "start_id": "x"}]), "is not a node id"),
        (json!([{"op": "traverse"}]), "start_id is required"),
        (json!([{"op": "traverse", "start_id": 1, "max_hops": 9}]), "max_hops must be 1 to 5"),
        (json!([{"op": "traverse", "start_id": 1, "direction": "up"}]), "direction must be"),
        (json!([{"op": "traverse", "start_id": 1, "limit": 0}]), "limit must be at least 1"),
        (json!([{"op": "filter", "where": []}]), "there is no step before this one"),
        (json!([d, {"op": "filter"}]), "step 2 (filter): filter needs where"),
        (json!([d, {"op": "filter", "from": "$step_1.d", "where": []}]), "from must be a whole step"),
        (json!([d, {"op": "filter", "where": [{"column": "age", "op": "=", "value": 1}]}]), "no column \"age\"; the step has d, d.name, risk"),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "~", "value": 1}]}]), "no comparison \"~\""),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "="}]}]), "= needs a value"),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "=", "value": [1]}]}]), "= needs one value, not a list"),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "in", "value": 1}]}]), "in needs a list"),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "contains", "value": 1}]}]), "contains needs a string"),
        (json!([d, {"op": "filter", "where": [{"column": "risk", "op": "is_null", "value": 1}]}]), "is_null takes no value"),
        (json!([d, {"op": "project", "columns": ["risk", "d.risk AS risk"]}]), "two columns are named \"risk\""),
        (json!([d, {"op": "project", "columns": []}]), "columns must be a list"),
        (json!([d, {"op": "traverse", "start_id": "$step_1"}]), "$step_1 has the columns d, d.name, risk; say which"),
        (json!([d, {"op": "traverse", "start_id": "$step_1[7].d"}]), "the step has 5 rows"),
    ] {
        let e = plan(steps.clone()).unwrap_err();
        assert!(e.contains(why), "{steps}: {e}");
    }
}

#[test]
fn a_date_is_not_passed_between_steps_as_a_string() {
    // As a string it would equal no date, and the next step would find nothing.
    let e = plan(json!([lookup("warfarin"), {"op": "lookup_entity", "label": "Drug", "key": "since", "value": "$step_1.node.since"}])).unwrap_err();
    assert!(e.contains("$step_1.node.since: a date") && e.contains("cypher_read"), "{e}");
}

#[test]
fn a_plan_that_runs_out_of_time_says_so() {
    let mut s = server();
    s.config.time_limit = Some(std::time::Duration::ZERO);
    let e = run(&s, &mut Session::default(), json!({"steps": [{"op": "traverse", "start_id": 1}]})).unwrap_err();
    assert_eq!(e, "step 1 (traverse): the plan ran out of time");
}

#[test]
fn a_step_over_the_row_limit_fails_instead_of_being_cut() {
    let many = |n: usize| json!([{"op": "cypher_read", "cypher": format!("UNWIND range(1, {n}) AS i RETURN i")},
                                 {"op": "cypher_read", "cypher": "RETURN size($l) AS n", "params": {"l": "$step_1"}}]);
    assert_eq!(column(&plan(many(MAX_STEP_ROWS)).unwrap(), "n"), [json!(MAX_STEP_ROWS)]);
    let e = plan(many(MAX_STEP_ROWS + 1)).unwrap_err();
    assert!(e.contains("step 1 (cypher_read): more than 100000 rows"), "{e}");
}

#[test]
fn a_long_final_answer_is_cut_and_paged_like_any_tools() {
    let (store, engine) = graph();
    let s = server();
    let mut session = Session::persistent();
    let steps = json!([{"op": "cypher_read", "cypher": "UNWIND range(1, 500) AS i RETURN i"}]);
    let out = run(&s, &mut session, json!({"steps": steps})).unwrap();
    assert_eq!((out["returned"].as_u64(), out["row_count"].as_u64()), (Some(20), Some(500)));
    let uri = format!("{}?offset=498", out["resource_uri"].as_str().expect("a uri to page through the rest"));
    let page = s.resource_value(&uri, &session, &store, &engine).unwrap();
    assert_eq!(page["rows"], json!([{"i": 499}, {"i": 500}]));
}

#[test]
fn a_lazy_session_can_run_a_plan_straight_away_and_other_modes_name_it_in_full() {
    let (store, engine) = graph();
    let call = |mode: ToolMode, name: &str| {
        let s = McpServer::new(McpConfig { tool_mode: Some(mode), ..McpConfig::default() });
        let mut session = Session::default();
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": name, "arguments": {"steps": [lookup("aspirin")]}}});
        let out = s.handle_in(&msg, &mut session, &store, &engine);
        (out.reply.unwrap(), out.notifications.len())
    };
    let (r, changed) = call(ToolMode::Lazy, LAZY_EXECUTE_PLAN);
    assert_eq!((r["result"]["isError"].as_bool(), changed), (Some(false), 0), "{r}");
    let (r, changed) = call(ToolMode::Lazy, EXECUTE_PLAN);
    assert_eq!((r["result"]["isError"].as_bool(), changed), (Some(false), 1), "calling it by name lists it: {r}");
    for mode in [ToolMode::Progressive, ToolMode::Eager] {
        assert_eq!(call(mode, EXECUTE_PLAN).0["result"]["isError"], false);
        assert_eq!(call(mode, LAZY_EXECUTE_PLAN).0["error"]["code"], -32602, "{mode:?}");
    }
}

#[test]
fn the_schema_names_every_op_and_every_argument_an_op_takes() {
    let def = definition(&json!({}));
    let item = &def["inputSchema"]["properties"]["steps"]["items"]["properties"];
    for (op, takes) in OPS {
        assert!(item["op"]["enum"].as_array().unwrap().contains(&json!(op)));
        for arg in *takes {
            // Two rarely used search filters are left to graph_hybrid_search's schema.
            assert!(item[*arg].is_object() || ["label_filter", "hierarchy_root"].contains(arg), "{op}.{arg}");
        }
    }
    eprintln!("{EXECUTE_PLAN}: ~{} tokens; {LAZY_EXECUTE_PLAN}: ~{}", estimated_tokens(&def), estimated_tokens(&lazy_definition()));
}

#[test]
fn tools_d_ts_declares_the_tools_the_session_is_shown() {
    let (store, engine) = graph();
    let read = |mode: ToolMode| {
        let s = McpServer::new(McpConfig { tool_mode: Some(mode), ..McpConfig::default() });
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"uri": "samyama://default/sdk/tools.d.ts"}});
        s.handle(&msg, &store, &engine).unwrap()["result"]["contents"][0].clone()
    };
    let progressive = read(ToolMode::Progressive);
    assert_eq!(progressive["mimeType"], "application/typescript");
    let ts = progressive["text"].as_str().unwrap();
    for line in [
        "export declare function graph_lookup_entity(args: {",
        "  label: string;",
        "  value: unknown;",
        "  limit?: number;",
        "  direction?: \"out\" | \"in\" | \"both\";",
        "  edge_types?: Array<string>;",
        "  params?: Record<string, unknown>;",
        "  steps: Array<{",
        "}): Promise<Answer>;",
    ] {
        assert!(ts.contains(line), "no {line:?} in:\n{ts}");
    }
    assert!(!ts.contains("find_Drug"));
    assert!(read(ToolMode::Eager)["text"].as_str().unwrap().contains("function find_Drug(args: {"));
    let lazy = read(ToolMode::Lazy);
    let lazy = lazy["text"].as_str().unwrap();
    assert_eq!(lazy.matches("export declare function").count(), 3, "{LAZY_SEARCH}, {LAZY_EXECUTE_PLAN}, {READ_RESOURCE}");
    // Braces and comments close, so the file parses.
    assert_eq!(ts.matches('{').count(), ts.matches('}').count());
    assert_eq!(ts.matches("/**").count(), ts.matches("*/").count());

    let s = server();
    let Ok(out) = s.read_resource_tool(&json!({"uri": "samyama://default/sdk/tools.d.ts"}), &Session::default(), &store, &engine)
    else { panic!("the tool reads it too") };
    assert_eq!(out["text"].as_str().unwrap(), ts);
}
