//! Several named graphs behind one MCP server (#2523).
//!
//! Each graph has its own store, catalogue and session state; [`Graphs`] reads
//! which one a message is for and passes it on. A tool or prompt says so in
//! its `graph` argument, a resource in its URI (`samyama://{graph}/...`).
//!
//! `graph` is **required** once there is more than one. Falling back to a
//! first graph would answer a question about one from another, and the answer
//! would look right.
//!
//! With one graph none of this shows: no tool has a `graph` argument, and
//! every message goes to the one server as it came.

use std::collections::BTreeSet;
use std::io::{BufRead, Write};

use serde_json::{json, Value as J};

use super::resources::SCHEME;
use super::{rpc_result, tool_result, McpConfig, McpServer, Outcome, Session, ToolError, ToolMode, INVALID_PARAMS, READ_RESOURCE};
use crate::graph::GraphStore;
use crate::query::QueryEngine;
use crate::snapshot::verify::QueryCatalog;

/// The longest graph name.
pub const MAX_GRAPH_NAME_CHARS: usize = 64;

/// Whether `name` can name a graph: it goes into a URI and a tool's schema.
pub fn valid_name(name: &str) -> bool {
    (1..=MAX_GRAPH_NAME_CHARS).contains(&name.len())
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && name.bytes().any(|b| b.is_ascii_alphanumeric())
}

/// A graph to serve.
pub struct Graph {
    pub name: String,
    pub store: GraphStore,
    /// Its question catalogue, when it has one.
    pub catalog: Option<QueryCatalog>,
}

/// The graphs one process serves.
pub struct Graphs {
    served: Vec<(McpServer, GraphStore)>,
}

/// One client's session: its state with each graph.
pub struct GraphSessions(Vec<Session>);

impl Graphs {
    /// Serve `graphs`, in this order, with `config`'s limits. Its `graph`,
    /// `graphs` and `catalog` are set here for each.
    pub fn new(config: McpConfig, graphs: Vec<Graph>) -> Result<Graphs, String> {
        let names: Vec<String> = graphs.iter().map(|g| g.name.clone()).collect();
        if names.is_empty() {
            return Err("there is no graph to serve".into());
        }
        let mut seen = BTreeSet::new();
        for name in &names {
            if !valid_name(name) {
                return Err(format!(
                    "{name:?} cannot name a graph; use up to {MAX_GRAPH_NAME_CHARS} letters, digits, '_', '-' and '.'"
                ));
            }
            if !seen.insert(name) {
                return Err(format!("two graphs are named {name:?}"));
            }
        }
        let mut config = config;
        if names.len() > 1 {
            // A tool per label belongs to one graph: beside another graph's
            // tools of the same name it would say nothing of whose it is.
            match config.tool_mode {
                Some(ToolMode::Eager) => {
                    return Err("eager lists a tool for each of one graph's labels; with several graphs use progressive or lazy".into())
                }
                mode => config.tool_mode = Some(mode.unwrap_or(ToolMode::Progressive)),
            }
        }
        let served = graphs
            .into_iter()
            .map(|g| {
                let config = McpConfig { graph: g.name, graphs: names.clone(), catalog: g.catalog, ..config.clone() };
                (McpServer::new(config), g.store)
            })
            .collect();
        Ok(Graphs { served })
    }

    /// Each graph's name, store and tool mode.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &GraphStore, ToolMode)> {
        self.served.iter().map(|(server, store)| {
            let mode = server.config.tool_mode.unwrap_or_else(|| super::auto_mode(store));
            (server.config.graph.as_str(), store, mode)
        })
    }

    /// A session that lasts across messages.
    pub fn session(&self) -> GraphSessions {
        GraphSessions(self.served.iter().map(|_| Session::persistent()).collect())
    }

    /// One line of JSON-RPC, answered within `session`.
    pub fn handle_text(&self, text: &str, session: &mut GraphSessions, engine: &QueryEngine) -> Outcome {
        match serde_json::from_str::<J>(text) {
            Ok(msg) if self.served.len() > 1 => self.route(msg, session, engine),
            // Not JSON is the server's to say.
            _ => self.served[0].0.handle_text_in(text, &mut session.0[0], &self.served[0].1, engine),
        }
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.served.iter().position(|(s, _)| s.config.graph == name)
    }

    /// The graph a `samyama://` URI names, if this server has it.
    fn of_uri(&self, uri: &J) -> Option<usize> {
        let name = uri.as_str()?.strip_prefix(SCHEME)?.split(['/', '?']).next()?;
        self.position(name)
    }

    /// The graph named by `arguments.graph`, which is taken out: the server
    /// for that graph has no such argument.
    fn take_graph(&self, msg: &mut J) -> Result<usize, String> {
        let graph = msg.pointer_mut("/params/arguments").and_then(J::as_object_mut).and_then(|a| a.remove("graph"));
        let names: Vec<&str> = self.iter().map(|(name, ..)| name).collect();
        let names = names.join(", ");
        match graph {
            None => Err(format!("graph is required: this server has several, {names}")),
            Some(g) => {
                g.as_str().and_then(|g| self.position(g)).ok_or_else(|| format!("no graph {g}; there are {names}"))
            }
        }
    }

    fn route(&self, mut msg: J, session: &mut GraphSessions, engine: &QueryEngine) -> Outcome {
        let to = |i: usize, msg: &J, session: &mut GraphSessions| {
            let (server, store) = &self.served[i];
            server.handle_in(msg, &mut session.0[i], store, engine)
        };
        // A notification, or not a valid request: the same whoever hears it.
        let request = msg["jsonrpc"] == "2.0" && msg.get("id").is_some();
        let (true, Some(method)) = (request, msg["method"].as_str().map(str::to_string)) else {
            return to(0, &msg, session);
        };
        let id = msg["id"].clone();
        let reply = |reply: J| Outcome { reply: Some(reply), notifications: Vec::new() };
        match method.as_str() {
            "tools/list" => {
                // What was found with any graph is listed for all: they are
                // the same tools. Not `Session::absorb`, which would also move
                // one graph's result cursors to another's session.
                let active = session.0.iter().flat_map(|s| s.active.iter().cloned()).collect();
                let mut all = Session { active, ..Session::default() };
                let mut listed = BTreeSet::new();
                let mut tools = Vec::new();
                for (server, store) in &self.served {
                    let mode = server.session_mode(&mut all, store);
                    for t in server.listed_tools(mode, &all, store) {
                        // A tool only some graphs have (a catalogue's) still
                        // appears once.
                        if listed.insert(t["name"].to_string()) {
                            tools.push(t);
                        }
                    }
                }
                reply(rpc_result(id, json!({"tools": tools})))
            }
            "tools/call" => {
                let found = |s: &GraphSessions| -> BTreeSet<String> {
                    s.0.iter().flat_map(|s| s.active_tools().map(str::to_string)).collect()
                };
                let i = if msg["params"]["name"] == READ_RESOURCE {
                    // Its URI says which; an unknown one is refused by name.
                    self.of_uri(&msg["params"]["arguments"]["uri"]).unwrap_or(0)
                } else {
                    match self.take_graph(&mut msg) {
                        Ok(i) => i,
                        Err(why) => return reply(rpc_result(id, tool_result(Err(ToolError(why))))),
                    }
                };
                let before = found(session);
                let mut outcome = to(i, &msg, session);
                if found(session) == before {
                    // New to this graph's session, not to the client's list.
                    outcome.notifications.retain(|n| n["method"] != "notifications/tools/list_changed");
                }
                outcome
            }
            "resources/list" | "resources/templates/list" => {
                let key = if method == "resources/list" { "resources" } else { "resourceTemplates" };
                let mut all = Vec::new();
                for i in 0..self.served.len() {
                    let mut r = to(i, &msg, session).reply.unwrap_or_default();
                    if let J::Array(items) = r["result"][key].take() {
                        all.extend(items);
                    }
                }
                reply(rpc_result(id, json!({key: all})))
            }
            "resources/read" | "resources/subscribe" | "resources/unsubscribe" => {
                let i = self.of_uri(&msg["params"]["uri"]).unwrap_or(0);
                to(i, &msg, session)
            }
            "prompts/get" => match self.take_graph(&mut msg) {
                Ok(i) => to(i, &msg, session),
                Err(why) => reply(super::rpc_error(id, INVALID_PARAMS, why)),
            },
            _ => to(0, &msg, session),
        }
    }

    /// Serve over stdio: one JSON-RPC message per line in, one per line out,
    /// as one session, until the input ends.
    pub fn serve_stdio(&self, engine: &QueryEngine, input: impl BufRead, mut output: impl Write) -> std::io::Result<()> {
        let mut session = self.session();
        super::serve_lines(input, &mut output, |line| self.handle_text(line, &mut session, engine))
    }
}

#[cfg(test)]
#[path = "graphs_tests.rs"]
mod tests;
