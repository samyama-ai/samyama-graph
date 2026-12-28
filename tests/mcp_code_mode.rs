//! What `graph_execute_plan` saves over separate calls (#2220): 25 questions,
//! each a chain of at least four operations, answered both ways.
//!
//! **No model is run.** Both arms are scripted, so this measures the tokens
//! the *protocol* puts in front of a model, not how well a model plans:
//!
//! - *separate calls*: one tool call per operation, by the plain tool that
//!   does it, reading every page of a cut answer because the next call needs
//!   all of it. Its queries return only the columns the next step uses.
//! - *one plan*: the same operations as one `graph_execute_plan` call.
//!
//! Tokens are JSON at four bytes each, counted three ways:
//!
//! 1. *calls and answers*: each call's arguments and its answer, once.
//! 2. *whole conversation*: what a client sends its model to get there. Every
//!    turn carries the tool list and everything before it. The separate calls
//!    are given the list **without** `graph_execute_plan`, as if this server
//!    had never had it.
//! 3. *schema on one side*: as 1, plus the plan tool's schema on every
//!    question and nothing for the other tools' schemas. Unfair to the plan,
//!    and below 60%; printed so the number is not hidden.
//!
//! The first two are held to #2220's 60%.
//!
//! Both arms must give the true answer, computed here from the lists the graph
//! was built from; a saving on a wrong answer is no saving.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::mcp::{estimated_tokens, McpConfig, McpServer, Session, ToolMode};
use samyama::query::QueryEngine;
use serde_json::{json, Value as J};

const SERVICES: usize = 600;
const TEAMS: usize = 12;
const PACKAGES: usize = 40;
const HOSTS: usize = 60;
const INCIDENTS: usize = 200;
const SYMPTOMS: [&str; 5] = ["timeout", "corruption", "throttling", "deadlock", "overheating"];

/// The lists the graph is built from. Service `i` uses package `i % PACKAGES`.
struct World {
    /// `depends[i]`: the services `i` depends on.
    depends: Vec<Vec<usize>>,
}

/// A fixed scatter of `i` over `0..n`, so no two of the lists line up.
fn scatter(i: usize, salt: u64, n: usize) -> usize {
    let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt.wrapping_mul(0xD6E8_FEB8_6659_FD93);
    x = (x ^ (x >> 32)).wrapping_mul(0xD6E8_FEB8_6659_FD93);
    ((x ^ (x >> 32)) % n as u64) as usize
}
fn tier(i: usize) -> usize {
    1 + scatter(i, 1, 4)
}
fn team(i: usize) -> usize {
    scatter(i, 2, TEAMS)
}
fn host(i: usize) -> usize {
    scatter(i, 3, HOSTS)
}
fn disk(h: usize) -> usize {
    scatter(h, 4, 100)
}
fn incident_service(n: usize) -> usize {
    scatter(n, 5, SERVICES)
}
fn region(h: usize) -> &'static str {
    ["eu", "us", "in"][h % 3]
}
fn svc(i: usize) -> String {
    format!("svc-{i:03}")
}

fn world() -> (World, GraphStore, QueryEngine) {
    let depends: Vec<Vec<usize>> = (0..SERVICES)
        .map(|i| BTreeSet::from([scatter(i, 6, SERVICES), scatter(i, 7, SERVICES)]).into_iter().filter(|d| *d != i).collect())
        .collect();
    let mut store = GraphStore::new();
    let node = |store: &mut GraphStore, label: &str, props: Vec<(&str, PropertyValue)>| {
        let id = store.create_node(label);
        for (key, value) in props {
            store.set_node_property("default", id, key, value).unwrap();
        }
        id
    };
    let text = |s: String| PropertyValue::String(s);
    let int = |n: usize| PropertyValue::Integer(n as i64);
    let teams: Vec<NodeId> = (0..TEAMS).map(|i| node(&mut store, "Team", vec![("name", text(format!("team-{i}")))])).collect();
    let packages: Vec<NodeId> =
        (0..PACKAGES).map(|i| node(&mut store, "Package", vec![("name", text(format!("pkg-{i}")))])).collect();
    let hosts: Vec<NodeId> = (0..HOSTS)
        .map(|h| {
            let props = vec![("name", text(format!("host-{h}"))), ("disk", int(disk(h))), ("region", text(region(h).into()))];
            node(&mut store, "Host", props)
        })
        .collect();
    let services: Vec<NodeId> = (0..SERVICES)
        .map(|i| {
            let props = vec![
                ("name", text(svc(i))),
                ("tier", int(tier(i))),
                ("language", text("rust".into())),
                ("repository", text(format!("git.example/{}", svc(i)))),
            ];
            node(&mut store, "Service", props)
        })
        .collect();
    let mut edges = Vec::new();
    for i in 0..SERVICES {
        edges.push((teams[team(i)], services[i], "OWNS"));
        edges.push((services[i], packages[i % PACKAGES], "USES"));
        edges.push((services[i], hosts[host(i)], "RUNS_ON"));
        edges.extend(depends[i].iter().map(|d| (services[i], services[*d], "DEPENDS_ON")));
    }
    for n in 0..INCIDENTS {
        let summary = format!("{} seen in production", SYMPTOMS[n % SYMPTOMS.len()]);
        let incident = node(&mut store, "Incident", vec![("name", text(format!("inc-{n}"))), ("summary", text(summary))]);
        edges.push((incident, services[incident_service(n)], "AFFECTS"));
    }
    for (from, to, kind) in edges {
        store.create_edge(from, to, kind).unwrap();
    }
    let engine = QueryEngine::new();
    engine.execute_mut("CREATE FULLTEXT INDEX incidents FOR (i:Incident) ON (i.summary)", &mut store, "default").unwrap();
    (World { depends }, store, engine)
}

/// One session, and what its calls have cost.
struct Client<'a> {
    server: McpServer,
    session: Session,
    store: &'a GraphStore,
    engine: &'a QueryEngine,
    /// Tokens of each call and its answer.
    turns: Vec<usize>,
}

impl<'a> Client<'a> {
    fn new(store: &'a GraphStore, engine: &'a QueryEngine) -> Self {
        let server = McpServer::new(McpConfig { tool_mode: Some(ToolMode::Progressive), ..McpConfig::default() });
        Client { server, session: Session::persistent(), store, engine, turns: Vec::new() }
    }

    fn calls(&self) -> usize {
        self.turns.len()
    }

    fn tokens(&self) -> usize {
        self.turns.iter().sum()
    }

    /// What the model reads over the conversation: a turn for each call and
    /// one to answer from, each with the tool list and all before it.
    fn conversation(&self, tool_list: usize) -> usize {
        (0..=self.turns.len()).map(|n| tool_list + self.turns[..n].iter().sum::<usize>()).sum()
    }

    fn call(&mut self, name: &str, args: J) -> J {
        let params = json!({"name": name, "arguments": args});
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params});
        let reply = self.server.handle_in(&msg, &mut self.session, self.store, self.engine).reply.unwrap();
        assert_eq!(reply["result"]["isError"], false, "{params}: {reply}");
        // The answer comes as text and as structured content; a client shows
        // its model one of them.
        let answer = reply["result"]["structuredContent"].clone();
        self.turns.push(estimated_tokens(&params) + estimated_tokens(&answer));
        answer
    }

    /// Every row of an answer, reading the rest of a cut one page by page.
    fn all(&mut self, name: &str, args: J) -> Vec<J> {
        let answer = self.call(name, args);
        let mut rows = answer["rows"].as_array().unwrap().clone();
        let total = answer["row_count"].as_u64().unwrap() as usize;
        while rows.len() < total {
            // The largest page there is: the fewest turns.
            let uri = format!("{}?offset={}&limit=100", answer["resource_uri"].as_str().unwrap(), rows.len());
            let page = self.call("samyama_read_resource", json!({"uri": uri}));
            let more = page["rows"].as_array().unwrap();
            assert!(!more.is_empty(), "a page with no rows: {page}");
            rows.extend(more.iter().cloned());
        }
        rows
    }

    fn query(&mut self, cypher: &str, params: J) -> Vec<J> {
        self.all("graph_query_readonly", json!({"cypher": cypher, "params": params}))
    }

    fn id_of(&mut self, label: &str, name: &str) -> J {
        self.all("graph_lookup_entity", json!({"label": label, "key": "name", "value": name}))[0]["n"]["_id"].clone()
    }
}

fn column(rows: &[J], name: &str) -> J {
    rows.iter().map(|r| r[name].clone()).collect()
}

fn names(rows: &[J]) -> Vec<String> {
    rows.iter().map(|r| r["name"].as_str().unwrap().to_string()).collect()
}

/// A question: the plan's steps, the same steps as separate calls, the truth.
struct Task<'a> {
    question: String,
    plan: J,
    separate: Box<dyn Fn(&mut Client) -> Vec<String> + 'a>,
    truth: Vec<String>,
}

fn named(services: impl IntoIterator<Item = usize>, limit: usize) -> Vec<String> {
    let mut v: Vec<String> = services.into_iter().map(svc).collect();
    v.sort();
    v.dedup();
    v.truncate(limit);
    v
}

fn tasks<'a>(w: &'a World, rank: &'a BTreeMap<usize, f64>) -> Vec<Task<'a>> {
    let mut tasks = Vec::new();
    let project = json!({"op": "project", "columns": ["node.name AS name"], "order_by": "name", "limit": 5});

    for p in 0..5 {
        let uses: BTreeSet<usize> = (0..SERVICES).filter(|i| i % PACKAGES == p).collect();
        let hit = (0..SERVICES).filter(|i| !uses.contains(i) && tier(*i) == 1 && w.depends[*i].iter().any(|d| uses.contains(d)));
        tasks.push(Task {
            question: format!("tier-1 services that depend on one using pkg-{p}"),
            truth: named(hit, 5),
            plan: json!([
                {"op": "lookup_entity", "label": "Package", "key": "name", "value": format!("pkg-{p}")},
                {"op": "traverse", "start_id": "$step_1", "edge_types": ["USES"], "direction": "in"},
                {"op": "traverse", "start_id": "$step_2", "edge_types": ["DEPENDS_ON"], "direction": "in"},
                {"op": "filter", "where": [{"column": "node.tier", "op": "=", "value": 1}]},
                project,
            ]),
            separate: Box::new(move |c| {
                let id = c.id_of("Package", &format!("pkg-{p}"));
                let uses = c.query("MATCH (s)-[:USES]->(p) WHERE id(p) = $id RETURN id(s) AS id", json!({"id": id}));
                let up = c.query(
                    "MATCH (s)-[:DEPENDS_ON]->(d) WHERE id(d) IN $ids AND NOT id(s) IN $ids RETURN DISTINCT id(s) AS id",
                    json!({"ids": column(&uses, "id")}),
                );
                names(&c.query(
                    "MATCH (s) WHERE id(s) IN $ids AND s.tier = 1 RETURN s.name AS name ORDER BY name LIMIT 5",
                    json!({"ids": column(&up, "id")}),
                ))
            }),
        });
    }

    for t in 0..5 {
        let owned: BTreeSet<usize> = (0..SERVICES).filter(|i| team(*i) == t).collect();
        let deps: BTreeSet<usize> = owned.iter().flat_map(|i| w.depends[*i].clone()).filter(|d| !owned.contains(d)).collect();
        let mut by_rank: Vec<usize> = deps.into_iter().collect();
        by_rank.sort_by(|a, b| rank[b].total_cmp(&rank[a]).then(a.cmp(b)));
        tasks.push(Task {
            question: format!("the most central service team-{t} depends on"),
            truth: named(by_rank.into_iter().take(1), 1),
            plan: json!([
                {"op": "lookup_entity", "label": "Team", "key": "name", "value": format!("team-{t}")},
                {"op": "traverse", "start_id": "$step_1", "edge_types": ["OWNS"]},
                {"op": "traverse", "start_id": "$step_2", "edge_types": ["DEPENDS_ON"]},
                {"op": "run_algorithm", "algorithm": "algo.pageRank"},
                {"op": "filter", "where": [{"column": "node", "op": "in", "value": "$step_3"}]},
                {"op": "project", "columns": ["node.name AS name"], "limit": 1},
            ]),
            separate: Box::new(move |c| {
                let id = c.id_of("Team", &format!("team-{t}"));
                let owned = c.query("MATCH (t)-[:OWNS]->(s) WHERE id(t) = $id RETURN id(s) AS id", json!({"id": id}));
                let deps = c.query(
                    "MATCH (s)-[:DEPENDS_ON]->(d) WHERE id(s) IN $ids AND NOT id(d) IN $ids RETURN DISTINCT id(d) AS id",
                    json!({"ids": column(&owned, "id")}),
                );
                // Ranked and filtered in one query: cheaper than paging the
                // whole ranking out of graph_run_algorithm.
                names(&c.query(
                    "CALL algo.pageRank() YIELD node, score WITH node, score WHERE id(node) IN $ids \
                     RETURN node.name AS name ORDER BY score DESC LIMIT 1",
                    json!({"ids": column(&deps, "id")}),
                ))
            }),
        });
    }

    for (k, word) in SYMPTOMS.iter().enumerate() {
        let hit = (0..INCIDENTS).filter(|n| n % SYMPTOMS.len() == k).map(incident_service).filter(|i| region(host(*i)) == "eu");
        tasks.push(Task {
            question: format!("services in eu with a {word} incident"),
            truth: named(hit, 5),
            plan: json!([
                {"op": "vector_search", "fulltext_index": "incidents", "query_text": word, "k": 100},
                {"op": "traverse", "start_id": "$step_1", "edge_types": ["AFFECTS"]},
                {"op": "cypher_read", "cypher": "MATCH (node)-[:RUNS_ON]->(h) WHERE id(node) IN $ids RETURN node, h",
                 "params": {"ids": "$step_2"}},
                {"op": "filter", "where": [{"column": "h.region", "op": "=", "value": "eu"}]},
                project,
            ]),
            separate: Box::new(move |c| {
                let found = c.all("graph_hybrid_search", json!({"fulltext_index": "incidents", "query_text": word, "k": 100}));
                let ids: J = found.iter().map(|r| r["node"]["_id"].clone()).collect();
                let hit = c.query("MATCH (i)-[:AFFECTS]->(s) WHERE id(i) IN $ids RETURN DISTINCT id(s) AS id", json!({"ids": ids}));
                let on = c.query(
                    "MATCH (s)-[:RUNS_ON]->(h) WHERE id(s) IN $ids RETURN id(s) AS id, h.region AS region",
                    json!({"ids": column(&hit, "id")}),
                );
                let eu: Vec<J> = on.into_iter().filter(|r| r["region"] == "eu").collect();
                names(&c.query(
                    "MATCH (s) WHERE id(s) IN $ids RETURN s.name AS name ORDER BY name LIMIT 5",
                    json!({"ids": column(&eu, "id")}),
                ))
            }),
        });
    }

    for t in 5..10 {
        let other = (t + 1) % TEAMS;
        let needs = |t: usize| -> BTreeSet<usize> {
            let owned: BTreeSet<usize> = (0..SERVICES).filter(|i| team(*i) == t).collect();
            owned.iter().flat_map(|i| w.depends[*i].clone()).filter(|d| !owned.contains(d)).collect()
        };
        tasks.push(Task {
            question: format!("services both team-{t} and team-{other} depend on"),
            truth: named(needs(t).intersection(&needs(other)).copied(), 5),
            plan: json!([
                {"op": "lookup_entity", "label": "Team", "key": "name", "value": format!("team-{t}")},
                {"op": "traverse", "start_id": "$step_1", "edge_types": ["OWNS"]},
                {"op": "traverse", "start_id": "$step_2", "edge_types": ["DEPENDS_ON"]},
                {"op": "lookup_entity", "label": "Team", "key": "name", "value": format!("team-{other}")},
                {"op": "traverse", "start_id": "$step_4", "edge_types": ["OWNS"]},
                {"op": "traverse", "start_id": "$step_5", "edge_types": ["DEPENDS_ON"]},
                {"op": "filter", "where": [{"column": "node", "op": "in", "value": "$step_3"}]},
                project,
            ]),
            separate: Box::new(move |c| {
                let needs = |c: &mut Client, t: usize| {
                    let id = c.id_of("Team", &format!("team-{t}"));
                    let owned = c.query("MATCH (t)-[:OWNS]->(s) WHERE id(t) = $id RETURN id(s) AS id", json!({"id": id}));
                    c.query(
                        "MATCH (s)-[:DEPENDS_ON]->(d) WHERE id(s) IN $ids AND NOT id(d) IN $ids RETURN DISTINCT id(d) AS id",
                        json!({"ids": column(&owned, "id")}),
                    )
                };
                let (a, b) = (needs(c, t), needs(c, other));
                let both: Vec<J> = b.into_iter().filter(|r| a.contains(r)).collect();
                names(&c.query(
                    "MATCH (s) WHERE id(s) IN $ids RETURN s.name AS name ORDER BY name LIMIT 5",
                    json!({"ids": column(&both, "id")}),
                ))
            }),
        });
    }

    for full in [70, 75, 80, 85, 90] {
        let at_risk: BTreeSet<usize> = (0..SERVICES).filter(|i| disk(host(*i)) >= full).collect();
        let hit = (0..SERVICES).filter(|i| !at_risk.contains(i) && tier(*i) <= 2 && w.depends[*i].iter().any(|d| at_risk.contains(d)));
        tasks.push(Task {
            question: format!("tier 1-2 services that depend on one whose host disk is {full}% full"),
            truth: named(hit, 5),
            plan: json!([
                {"op": "cypher_read", "cypher": "MATCH (h:Host) WHERE h.disk >= $full RETURN h", "params": {"full": full}},
                {"op": "traverse", "start_id": "$step_1", "edge_types": ["RUNS_ON"], "direction": "in"},
                {"op": "traverse", "start_id": "$step_2", "edge_types": ["DEPENDS_ON"], "direction": "in"},
                {"op": "filter", "where": [{"column": "node.tier", "op": "<=", "value": 2}]},
                project,
            ]),
            separate: Box::new(move |c| {
                let hosts = c.query("MATCH (h:Host) WHERE h.disk >= $full RETURN id(h) AS id", json!({"full": full}));
                let on = c.query("MATCH (s)-[:RUNS_ON]->(h) WHERE id(h) IN $ids RETURN id(s) AS id", json!({"ids": column(&hosts, "id")}));
                let up = c.query(
                    "MATCH (s)-[:DEPENDS_ON]->(d) WHERE id(d) IN $ids AND NOT id(s) IN $ids RETURN DISTINCT id(s) AS id",
                    json!({"ids": column(&on, "id")}),
                );
                names(&c.query(
                    "MATCH (s) WHERE id(s) IN $ids AND s.tier <= 2 RETURN s.name AS name ORDER BY name LIMIT 5",
                    json!({"ids": column(&up, "id")}),
                ))
            }),
        });
    }
    tasks
}

#[test]
fn a_plan_answers_25_chained_questions_for_at_least_60_percent_fewer_tokens() {
    let (w, store, engine) = world();
    // The engine's own ranking: what is checked is that both arms pick from it
    // correctly, not PageRank itself, which has tests of its own.
    let ranked = engine
        .execute("CALL algo.pageRank() YIELD node, score RETURN node.name AS name, score", &store)
        .unwrap();
    let rank: BTreeMap<usize, f64> = ranked
        .records
        .iter()
        .filter_map(|r| {
            let name = r.get("name")?.as_property()?.as_string()?.strip_prefix("svc-")?.parse().ok()?;
            Some((name, r.get("score")?.as_property()?.as_float()?))
        })
        .collect();
    assert_eq!(rank.len(), SERVICES);

    let tasks = tasks(&w, &rank);
    assert_eq!(tasks.len(), 25);
    let tools = {
        let c = Client::new(&store, &engine);
        let msg = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
        let r = c.server.handle_in(&msg, &mut Session::default(), &store, &engine).reply.unwrap();
        r["result"]["tools"].as_array().unwrap().clone()
    };
    let list = estimated_tokens(&json!(tools));
    let without: Vec<&J> = tools.iter().filter(|t| t["name"] != "graph_execute_plan").collect();
    assert_eq!(without.len(), tools.len() - 1);
    let list_without = estimated_tokens(&json!(without));
    let schema = list - list_without;

    // Each pair is separate calls, then the plan.
    let (mut once, mut whole, mut calls, mut seconds) = ([0, 0], [0, 0], [0, 0], [0.0, 0.0]);
    for t in &tasks {
        assert!(t.plan.as_array().unwrap().len() >= 4, "{}: fewer than four operations", t.question);
        assert!(!t.truth.is_empty(), "{}: no answer to find", t.question);

        let mut c = Client::new(&store, &engine);
        let at = Instant::now();
        assert_eq!((t.separate)(&mut c), t.truth, "separate calls: {}", t.question);
        seconds[0] += at.elapsed().as_secs_f64();
        assert!(c.calls() >= 4, "{}: {} calls", t.question, c.calls());

        let mut p = Client::new(&store, &engine);
        let at = Instant::now();
        let answer = p.call("graph_execute_plan", json!({"steps": t.plan}));
        seconds[1] += at.elapsed().as_secs_f64();
        assert_eq!(names(answer["rows"].as_array().unwrap()), t.truth, "one plan: {}", t.question);

        eprintln!("{:>5} -> {:>4} tokens, {:>2} -> 1 calls  {}", c.tokens(), p.tokens(), c.calls(), t.question);
        for (side, (client, list)) in [(&c, list_without), (&p, list)].into_iter().enumerate() {
            once[side] += client.tokens();
            whole[side] += client.conversation(list);
            calls[side] += client.calls();
        }
    }
    let saved = |[separate, plan]: [usize; 2]| 100.0 * (1.0 - plan as f64 / separate as f64);
    eprintln!("25 questions, {} calls -> {}, server time {:.0} ms -> {:.0} ms", calls[0], calls[1], seconds[0] * 1e3, seconds[1] * 1e3);
    eprintln!("  calls and answers:    {} -> {} tokens, {:.1}% fewer", once[0], once[1], saved(once));
    eprintln!("  whole conversation:   {} -> {} tokens, {:.1}% fewer", whole[0], whole[1], saved(whole));
    let one_sided = [once[0], once[1] + schema * tasks.len()];
    eprintln!("  schema on one side:   {} -> {} tokens, {:.1}% fewer", one_sided[0], one_sided[1], saved(one_sided));
    for (what, pair) in [("calls and answers", once), ("whole conversation", whole)] {
        assert!(saved(pair) >= 60.0, "{what}: #2220 asks for at least 60%; got {:.1}%", saved(pair));
    }
}
