//! Edge to hub: a store-and-forward outbox that ships an edge node's local
//! incidents to a central hub, and catches up when the WAN comes back (#2217,
//! part 2, the upstream half).
//!
//! ```text
//! samyama --data-dir ./edge-data --cdc-retention 1000000   # the edge server
//! cargo run --example edge_hub_sync -- examples/edge_hub_sync.yaml
//! ```
//!
//! ```yaml
//! edge: http://127.0.0.1:8080        # this gateway's Samyama
//! hub: https://hub.example:8080      # the central Samyama
//! origin: plant-7                    # unique per edge node
//! state: /var/lib/samyama/outbox.json
//! labels: [Incident, Anomaly, AgentAction]
//! reference_keys:                    # how the hub finds reference nodes
//!   Asset: id
//! ```
//!
//! **What it ships.** The outbox reads the edge's change feed
//! (`GET /api/cdc/events`, #2025) and ships the changes to nodes created with
//! one of `labels`, and to relationships between such a node and either
//! another one or a reference node. Everything else (raw telemetry, local
//! scratch data) stays on the edge. A reference node is one of the hub's own,
//! pushed down in a reference snapshot: the hub finds it by the property
//! `reference_keys` names for its label, so `(:Incident)-[:ON]->(:Asset)`
//! arrives on the hub attached to the hub's `Asset`.
//!
//! **How the hub knows a node.** Every node and relationship the outbox
//! creates on the hub carries `_sync_id`, `<origin>:<epoch>:n<id>` (or `e<id>`
//! for a relationship), where `id` is the edge's local id and `epoch` moves
//! on when the edge's graph is dropped, so a reused id is a new node.
//!
//! **Exactly once, on the hub's side.** Each change is one write, sent with an
//! `Idempotency-Key` of `<origin>.<offset>` (#2176). A write the hub already
//! committed is answered from its record instead of running again, however
//! many times the outbox resends it. Every write is also idempotent on its
//! own (`MERGE` on `_sync_id`, `SET`, `DELETE` of what matches), so a resend
//! after the hub's key retention has passed still adds nothing.
//!
//! **Store and forward.** The outbox keeps its cursor in `state`. It ships a
//! page of whole transactions (a page never ends inside one), then writes the
//! cursor once for the page: one small file write per page, replaced
//! atomically (`.tmp`, fsync, rename), not one per change, to spare the
//! edge's flash. While the hub is unreachable or answers 5xx/429, it retries
//! the same page with backoff and the cursor does not move; the changes wait
//! in the edge's change feed, which is durable. A crash anywhere resends the
//! page from the saved cursor, and the keys absorb the repeats.
//!
//! **When it stops.** It exits non-zero rather than skip a change: when the
//! hub refuses one (a 4xx other than 429), and when the feed no longer holds
//! the cursor's next event (410: `--cdc-retention` was too small for the
//! outage). Size the retention for the longest disconnection expected.
//!
//! What is not here: shipping a node that gains a shipped label after it was
//! created (it is decided at creation); window roll-ups (ship them by writing
//! them as nodes with a shipped label); batching several changes into one hub
//! request; a resync from a snapshot after a 410; and the hub's own changes
//! going down, which reference snapshots carry (`replace_key`).
//!
//! Environment: `EDGE_TOKEN` and `HUB_TOKEN` (bearer tokens).

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// This gateway's Samyama, which must run with `--cdc-retention`.
    pub edge: String,
    /// The central Samyama the changes go to.
    pub hub: String,
    /// Names this edge node on the hub; letters, digits, `-` and `_`.
    pub origin: String,
    /// Where the cursor is kept.
    pub state: PathBuf,
    /// Labels whose nodes are shipped.
    pub labels: Vec<String>,
    /// Label of a reference node to the property the hub finds it by.
    #[serde(default)]
    pub reference_keys: BTreeMap<String, String>,
    /// Events read from the feed per request, 1 to 1000.
    #[serde(default = "default_page")]
    pub page: u32,
    /// Seconds a read of the feed waits for a new change, 0 to 30.
    #[serde(default = "default_wait")]
    pub wait_secs: u32,
}

fn default_page() -> u32 {
    500
}

fn default_wait() -> u32 {
    30
}

impl Config {
    pub fn parse(yaml: &str) -> Result<Self, String> {
        let config: Config = serde_yaml::from_str(yaml).map_err(|e| e.to_string())?;
        config.check()?;
        Ok(config)
    }

    fn check(&self) -> Result<(), String> {
        if self.origin.is_empty()
            || self.origin.len() > 64
            || !self
                .origin
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(format!(
                "origin `{}` must be 1 to 64 letters, digits, `-` or `_`",
                self.origin
            ));
        }
        if self.labels.is_empty() {
            return Err("no labels: nothing would be shipped".into());
        }
        if !(1..=1000).contains(&self.page) {
            return Err(format!("page {} is not between 1 and 1000", self.page));
        }
        if self.wait_secs > 30 {
            return Err(format!("wait_secs {} is more than 30", self.wait_secs));
        }
        for url in [&self.edge, &self.hub] {
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(format!("`{url}` is not an http:// or https:// address"));
            }
        }
        Ok(())
    }

    fn ships(&self, label: &str) -> bool {
        self.labels.iter().any(|l| l == label)
    }
}

/// What the outbox has shipped, saved after every page.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct State {
    pub origin: String,
    /// The offset of the last change shipped.
    pub cursor: u64,
    /// Moves on when the edge's graph is dropped.
    pub epoch: u64,
    /// Shipped nodes by local id, with their labels.
    pub nodes: BTreeMap<u64, Vec<String>>,
    /// Shipped relationships by local id, with their type.
    pub edges: BTreeMap<u64, String>,
}

impl State {
    /// The saved state, or a new one if there is none yet. A file that cannot
    /// be read, or that another origin wrote, is an error, not a fresh start.
    pub fn load(path: &Path, origin: &str) -> Result<Self, String> {
        let text = match std::fs::read(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(State {
                    origin: origin.to_string(),
                    ..State::default()
                })
            }
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let state: State =
            serde_json::from_slice(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        if state.origin != origin {
            return Err(format!(
                "{} belongs to origin `{}`, not `{origin}`",
                path.display(),
                state.origin
            ));
        }
        Ok(state)
    }

    /// Replaces the file whole: a crash leaves the old state or the new one.
    pub fn save(&self, path: &Path) -> Result<(), String> {
        let tmp = path.with_extension("tmp");
        let at = |e: std::io::Error| format!("{}: {e}", tmp.display());
        let bytes = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        let mut file = std::fs::File::create(&tmp).map_err(at)?;
        file.write_all(&bytes).map_err(at)?;
        file.sync_all().map_err(at)?;
        drop(file);
        std::fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))?;
        // The rename itself, on file systems that need the directory synced.
        if let Some(dir) = path.parent() {
            if let Ok(dir) = std::fs::File::open(dir) {
                let _ = dir.sync_all();
            }
        }
        Ok(())
    }

    fn sync_id(&self, origin: &str, kind: char, id: u64) -> String {
        format!("{origin}:{}:{kind}{id}", self.epoch)
    }
}

/// A reference node as the hub finds it: `(:label {key: value})`.
#[derive(Debug, Clone, PartialEq)]
pub struct Reference {
    pub label: String,
    pub key: String,
    pub value: Value,
}

/// One write on the hub.
#[derive(Debug, Clone, PartialEq)]
pub struct Statement {
    pub cypher: String,
    pub params: Map<String, Value>,
}

/// A name as a Cypher identifier, whatever characters it has.
pub fn ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `(var:Label {_sync_id: $param})` for a shipped node, by the first of its
/// labels that is shipped (any label narrows the hub's search).
fn node_pattern(config: &Config, labels: &[String], var: &str, param: &str) -> String {
    let label = labels
        .iter()
        .find(|l| config.ships(l))
        .or_else(|| labels.first());
    match label {
        Some(l) => format!("({var}:{} {{_sync_id: ${param}}})", ident(l)),
        None => format!("({var} {{_sync_id: ${param}}})"),
    }
}

fn statement(cypher: String, params: impl IntoIterator<Item = (&'static str, Value)>) -> Statement {
    Statement {
        cypher,
        params: params
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    }
}

/// The hub write for one change event, if it is shipped, updating `state` to
/// what the hub will hold after it. `references` holds the reference nodes an
/// `edge_created` event's endpoints are, where they are not shipped nodes.
pub fn plan(
    state: &mut State,
    config: &Config,
    event: &Value,
    references: &HashMap<u64, Reference>,
) -> Option<Statement> {
    let origin = config.origin.as_str();
    let id = event["id"].as_u64();
    let strings = |v: &Value| -> Vec<String> {
        v.as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    match event["op"].as_str()? {
        "node_created" => {
            let id = id?;
            let labels = strings(&event["labels"]);
            if !labels.iter().any(|l| config.ships(l)) {
                return None;
            }
            let mut cypher = format!(
                "MERGE {} SET n += $props",
                node_pattern(config, &labels, "n", "sid")
            );
            for label in &labels {
                cypher.push_str(&format!(" SET n:{}", ident(label)));
            }
            let sid = state.sync_id(origin, 'n', id);
            state.nodes.insert(id, labels);
            Some(statement(
                cypher,
                [("sid", json!(sid)), ("props", event["properties"].clone())],
            ))
        }
        "node_deleted" => {
            let id = id?;
            let labels = state.nodes.remove(&id)?;
            Some(statement(
                format!(
                    "MATCH {} DETACH DELETE n",
                    node_pattern(config, &labels, "n", "sid")
                ),
                [("sid", json!(state.sync_id(origin, 'n', id)))],
            ))
        }
        op @ ("label_added" | "label_removed") => {
            let id = id?;
            let label = event["label"].as_str()?.to_string();
            let labels = state.nodes.get_mut(&id)?;
            let pattern = node_pattern(config, labels, "n", "sid");
            let cypher = if op == "label_added" {
                if !labels.contains(&label) {
                    labels.push(label.clone());
                }
                format!("MATCH {pattern} SET n:{}", ident(&label))
            } else {
                labels.retain(|l| *l != label);
                format!("MATCH {pattern} REMOVE n:{}", ident(&label))
            };
            Some(statement(
                cypher,
                [("sid", json!(state.sync_id(origin, 'n', id)))],
            ))
        }
        op @ ("property_set" | "property_removed") => {
            let id = id?;
            let key = ident(event["key"].as_str()?);
            let (pattern, sid, var) = match event["entity"].as_str()? {
                "node" => (
                    node_pattern(config, state.nodes.get(&id)?, "x", "sid"),
                    state.sync_id(origin, 'n', id),
                    "x",
                ),
                "edge" => (
                    format!(
                        "()-[x:{} {{_sync_id: $sid}}]->()",
                        ident(state.edges.get(&id)?)
                    ),
                    state.sync_id(origin, 'e', id),
                    "x",
                ),
                _ => return None,
            };
            Some(if op == "property_set" {
                statement(
                    format!("MATCH {pattern} SET {var}.{key} = $value"),
                    [("sid", json!(sid)), ("value", event["value"].clone())],
                )
            } else {
                statement(
                    format!("MATCH {pattern} REMOVE {var}.{key}"),
                    [("sid", json!(sid))],
                )
            })
        }
        "edge_created" => {
            let id = id?;
            let kind = event["type"].as_str()?.to_string();
            let ends = [
                ("a", event["source"].as_u64()?),
                ("b", event["target"].as_u64()?),
            ];
            if !ends.iter().any(|(_, n)| state.nodes.contains_key(n)) {
                return None;
            }
            let mut patterns = Vec::new();
            let mut params = vec![
                ("sid", json!(state.sync_id(origin, 'e', id))),
                ("props", event["properties"].clone()),
            ];
            for (var, node) in ends {
                if let Some(labels) = state.nodes.get(&node) {
                    patterns.push(node_pattern(config, labels, var, var));
                    params.push((var, json!(state.sync_id(origin, 'n', node))));
                } else {
                    let r = references.get(&node)?;
                    patterns.push(format!(
                        "({var}:{} {{{}: ${var}}})",
                        ident(&r.label),
                        ident(&r.key)
                    ));
                    params.push((var, r.value.clone()));
                }
            }
            let cypher = format!(
                "MATCH {}, {} MERGE (a)-[r:{} {{_sync_id: $sid}}]->(b) SET r += $props RETURN count(r) AS n",
                patterns[0],
                patterns[1],
                ident(&kind)
            );
            state.edges.insert(id, kind);
            Some(statement(cypher, params))
        }
        "edge_deleted" => {
            let id = id?;
            let kind = state.edges.remove(&id)?;
            Some(statement(
                format!(
                    "MATCH ()-[r:{} {{_sync_id: $sid}}]->() DELETE r",
                    ident(&kind)
                ),
                [("sid", json!(state.sync_id(origin, 'e', id)))],
            ))
        }
        "graph_dropped" => {
            // The hub keeps what was shipped; the edge's ids start again, so
            // they name new nodes from here.
            state.epoch += 1;
            state.nodes.clear();
            state.edges.clear();
            None
        }
        _ => None,
    }
}

/// Why a step did not finish.
#[derive(Debug, Clone, PartialEq)]
pub enum SyncError {
    /// The edge or the hub cannot be reached, or answered 5xx/429: the same
    /// page is tried again.
    Retry(String),
    /// Going on would lose a change.
    Halt(String),
}

struct Peer {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
}

impl Peer {
    fn new(base: &str, token: Option<String>) -> Self {
        Peer {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()
                .expect("an HTTP client"),
            base: base.trim_end_matches('/').to_string(),
            token,
        }
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<(u16, Value), String> {
        let request = match &self.token {
            Some(t) => request.bearer_auth(t),
            None => request,
        };
        let response = request.send().await.map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let body = response.bytes().await.map_err(|e| e.to_string())?;
        Ok((status, serde_json::from_slice(&body).unwrap_or(Value::Null)))
    }

    async fn get(&self, path: &str) -> Result<(u16, Value), String> {
        self.send(self.http.get(format!("{}{path}", self.base)))
            .await
    }

    async fn query(
        &self,
        cypher: &str,
        params: &Map<String, Value>,
        key: Option<&str>,
    ) -> Result<(u16, Value), String> {
        let mut request = self
            .http
            .post(format!("{}/api/query", self.base))
            .json(&json!({ "query": cypher, "params": params }));
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        self.send(request).await
    }
}

fn retryable(status: u16) -> bool {
    status == 429 || status >= 500
}

pub struct Outbox {
    config: Config,
    edge: Peer,
    hub: Peer,
    state: State,
}

impl Outbox {
    pub fn open(
        config: Config,
        edge_token: Option<String>,
        hub_token: Option<String>,
    ) -> Result<Self, String> {
        config.check()?;
        let state = State::load(&config.state, &config.origin)?;
        Ok(Outbox {
            edge: Peer::new(&config.edge, edge_token),
            hub: Peer::new(&config.hub, hub_token),
            config,
            state,
        })
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    /// Whole transactions after the cursor, at least one page's worth unless
    /// the feed has fewer; empty when there is nothing new.
    async fn fetch(&self) -> Result<Vec<Value>, SyncError> {
        let mut batch: Vec<Value> = Vec::new();
        let mut after = self.state.cursor;
        loop {
            // Wait for news only when there is nothing in hand.
            let wait = if batch.is_empty() {
                self.config.wait_secs
            } else {
                0
            };
            let path = format!(
                "/api/cdc/events?after={after}&limit={}&wait={wait}",
                self.config.page
            );
            let (status, body) = self
                .edge
                .get(&path)
                .await
                .map_err(|e| SyncError::Retry(format!("edge: {e}")))?;
            match status {
                200 => {}
                410 => {
                    return Err(SyncError::Halt(format!(
                        "the edge's change feed no longer holds the changes after offset \
                         {after} (oldest held: {}): they were trimmed before they were shipped. \
                         Raise --cdc-retention; the hub needs a resync for this origin",
                        body["oldest"]
                    )))
                }
                404 => {
                    return Err(SyncError::Halt(
                        "the edge's change feed is off: start it with --cdc-retention".into(),
                    ))
                }
                s if retryable(s) => return Err(SyncError::Retry(format!("edge: {s}: {body}"))),
                s => return Err(SyncError::Halt(format!("edge: {s}: {body}"))),
            }
            let page = body["events"].as_array().cloned().unwrap_or_default();
            let Some(last) = page.last().and_then(|e| e["offset"].as_u64()) else {
                return Ok(Vec::new());
            };
            after = last;
            let more = body["more"].as_bool().unwrap_or(false);
            batch.extend(page);
            // A page may end inside a transaction: keep reading until one
            // ends, and ship only whole ones.
            if let Some(end) = batch.iter().rposition(|e| e["commit"] == json!(true)) {
                batch.truncate(end + 1);
                return Ok(batch);
            }
            if !more {
                return Ok(Vec::new());
            }
        }
    }

    /// The reference node local node `id` is, if it has a keyed label.
    async fn reference(&self, id: u64) -> Result<Option<Reference>, SyncError> {
        let ask = |cypher: String| async move {
            let params: Map<String, Value> = [("id".to_string(), json!(id))].into_iter().collect();
            match self.edge.query(&cypher, &params, None).await {
                Ok((200, body)) => Ok(body["records"][0][0].clone()),
                Ok((s, body)) if retryable(s) => {
                    Err(SyncError::Retry(format!("edge: {s}: {body}")))
                }
                Ok((s, body)) => Err(SyncError::Halt(format!("edge: {s}: {body}"))),
                Err(e) => Err(SyncError::Retry(format!("edge: {e}"))),
            }
        };
        let labels = ask("MATCH (n) WHERE id(n) = $id RETURN labels(n)".into()).await?;
        let keyed = labels.as_array().into_iter().flatten().find_map(|l| {
            let l = l.as_str()?;
            Some((l.to_string(), self.config.reference_keys.get(l)?.clone()))
        });
        let Some((label, key)) = keyed else {
            return Ok(None);
        };
        let value = ask(format!(
            "MATCH (n) WHERE id(n) = $id RETURN n.{}",
            ident(&key)
        ))
        .await?;
        Ok((!value.is_null()).then_some(Reference { label, key, value }))
    }

    async fn ship(&self, offset: u64, statement: &Statement) -> Result<(), SyncError> {
        let key = format!("{}.{offset}", self.config.origin);
        let (status, body) = self
            .hub
            .query(&statement.cypher, &statement.params, Some(&key))
            .await
            .map_err(|e| SyncError::Retry(format!("hub: {e}")))?;
        match status {
            200..=299 => {
                if statement.cypher.ends_with("AS n") && body["records"][0][0] == json!(0) {
                    eprintln!(
                        "edge_hub_sync: offset {offset}: the hub has no node at one end of \
                         this relationship; it was not created there"
                    );
                }
                Ok(())
            }
            s if retryable(s) => Err(SyncError::Retry(format!("hub: {s}: {body}"))),
            s => Err(SyncError::Halt(format!(
                "the hub refused the change at offset {offset} ({s}): {body}"
            ))),
        }
    }

    /// Ships the next whole transactions and saves the cursor past them.
    /// Returns how many events were read; 0 when there was nothing new.
    pub async fn step(&mut self) -> Result<usize, SyncError> {
        let events = self.fetch().await?;
        let Some(last) = events.last().and_then(|e| e["offset"].as_u64()) else {
            return Ok(0);
        };
        // Worked on a copy: a page that does not finish leaves the saved
        // state as it was, and is shipped again from the start.
        let mut next = self.state.clone();
        for event in &events {
            let Some(offset) = event["offset"].as_u64() else {
                continue;
            };
            let mut references = HashMap::new();
            if event["op"] == json!("edge_created") {
                for end in ["source", "target"] {
                    let Some(node) = event[end].as_u64() else {
                        continue;
                    };
                    if !next.nodes.contains_key(&node) {
                        if let Some(r) = self.reference(node).await? {
                            references.insert(node, r);
                        }
                    }
                }
            }
            if let Some(statement) = plan(&mut next, &self.config, event, &references) {
                self.ship(offset, &statement).await?;
            }
        }
        next.cursor = last;
        next.save(&self.config.state).map_err(SyncError::Retry)?;
        self.state = next;
        Ok(events.len())
    }

    /// Ships until stopped; returns only when going on would lose a change.
    pub async fn run(&mut self) -> String {
        let mut wait = Duration::from_millis(500);
        loop {
            match self.step().await {
                Ok(_) => wait = Duration::from_millis(500),
                Err(SyncError::Retry(why)) => {
                    eprintln!(
                        "edge_hub_sync: {why}; cursor {}, retrying in {wait:?}",
                        self.state.cursor
                    );
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_secs(30));
                }
                Err(SyncError::Halt(why)) => return why,
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let Some(path) = std::env::args().nth(1) else {
        eprintln!("usage: edge_hub_sync <config.yaml>");
        std::process::exit(64);
    };
    let config = std::fs::read_to_string(&path)
        .map_err(|e| format!("{path}: {e}"))
        .and_then(|text| Config::parse(&text).map_err(|e| format!("{path}: {e}")))
        .unwrap_or_else(|e| {
            eprintln!("edge_hub_sync: {e}");
            std::process::exit(64);
        });
    let mut outbox = Outbox::open(
        config,
        std::env::var("EDGE_TOKEN").ok(),
        std::env::var("HUB_TOKEN").ok(),
    )
    .unwrap_or_else(|e| {
        eprintln!("edge_hub_sync: {e}");
        std::process::exit(64);
    });
    let why = outbox.run().await;
    eprintln!("edge_hub_sync: stopped: {why}");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Request, State as AxumState};
    use axum::middleware::Next;
    use axum::response::{IntoResponse, Response};
    use samyama::graph::GraphStore;
    use samyama::http::server::HttpServer;
    use samyama::persistence::PersistenceManager;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::RwLock;

    fn config(edge: &str, hub: &str, state: &Path) -> Config {
        Config {
            edge: edge.to_string(),
            hub: hub.to_string(),
            origin: "plant-7".to_string(),
            state: state.to_path_buf(),
            labels: vec!["Incident".into(), "Anomaly".into()],
            reference_keys: [("Asset".to_string(), "id".to_string())].into(),
            page: 2,
            wait_secs: 0,
        }
    }

    fn offline_config() -> Config {
        config("http://edge", "http://hub", Path::new("unused.json"))
    }

    #[test]
    fn the_shipped_sample_config_parses() {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/edge_hub_sync.yaml"
        ))
        .unwrap();
        let config = Config::parse(&text).unwrap();
        assert!(config.ships("Incident"));
        assert_eq!(config.reference_keys["Asset"], "id");
    }

    #[test]
    fn a_config_it_cannot_use_is_refused() {
        let base = "edge: http://e\nhub: http://h\nstate: s.json\n";
        for (rest, why) in [
            ("origin: a b\nlabels: [X]\n", "origin"),
            ("origin: a\nlabels: []\n", "no labels"),
            ("origin: a\nlabels: [X]\npage: 0\n", "page"),
            ("origin: a\nlabels: [X]\nwait_secs: 60\n", "wait_secs"),
            ("origin: a\nlabels: [X]\nextra: 1\n", "unknown field"),
        ] {
            let err = Config::parse(&format!("{base}{rest}")).unwrap_err();
            assert!(err.contains(why), "{rest} => {err}");
        }
        let err = Config::parse("edge: e:1\nhub: http://h\nstate: s\norigin: a\nlabels: [X]\n")
            .unwrap_err();
        assert!(err.contains("http://"), "{err}");
    }

    #[test]
    fn only_changes_to_shipped_nodes_are_planned() {
        let config = offline_config();
        let mut state = State::default();
        let none = HashMap::new();
        let reading =
            json!({"op": "node_created", "id": 1, "labels": ["Reading"], "properties": {"v": 1}});
        assert_eq!(plan(&mut state, &config, &reading, &none), None);
        let set = json!({"op": "property_set", "entity": "node", "id": 1, "key": "v", "value": 2});
        assert_eq!(plan(&mut state, &config, &set, &none), None);
        let gone = json!({"op": "node_deleted", "id": 1, "labels": ["Reading"], "properties": {}});
        assert_eq!(plan(&mut state, &config, &gone, &none), None);
        assert!(state.nodes.is_empty());

        let incident = json!({"op": "node_created", "id": 2, "labels": ["Incident", "Open"], "properties": {"code": "x"}});
        let s = plan(&mut state, &config, &incident, &none).unwrap();
        assert_eq!(
            s.cypher,
            "MERGE (n:`Incident` {_sync_id: $sid}) SET n += $props SET n:`Incident` SET n:`Open`"
        );
        assert_eq!(s.params["sid"], json!("plant-7:0:n2"));
        assert_eq!(s.params["props"], json!({"code": "x"}));
        assert_eq!(state.nodes[&2], vec!["Incident", "Open"]);

        // An edge between two nodes that are not shipped stays on the edge.
        let local = json!({"op": "edge_created", "id": 9, "type": "EMITTED", "source": 1, "target": 3, "properties": {}});
        assert_eq!(plan(&mut state, &config, &local, &none), None);
    }

    #[test]
    fn a_relationship_to_a_reference_node_finds_it_by_its_key() {
        let config = offline_config();
        let mut state = State::default();
        let none = HashMap::new();
        let incident =
            json!({"op": "node_created", "id": 2, "labels": ["Incident"], "properties": {}});
        plan(&mut state, &config, &incident, &none).unwrap();
        let on = json!({"op": "edge_created", "id": 5, "type": "ON", "source": 2, "target": 7, "properties": {"sev": 2}});
        // Not a reference node either: not shipped, and not remembered.
        assert_eq!(plan(&mut state, &config, &on, &none), None);
        assert!(state.edges.is_empty());

        let asset = Reference {
            label: "Asset".into(),
            key: "id".into(),
            value: json!("pump-1"),
        };
        let s = plan(&mut state, &config, &on, &[(7, asset)].into()).unwrap();
        assert_eq!(
            s.cypher,
            "MATCH (a:`Incident` {_sync_id: $a}), (b:`Asset` {`id`: $b}) \
             MERGE (a)-[r:`ON` {_sync_id: $sid}]->(b) SET r += $props RETURN count(r) AS n"
        );
        assert_eq!(s.params["a"], json!("plant-7:0:n2"));
        assert_eq!(s.params["b"], json!("pump-1"));
        assert_eq!(s.params["sid"], json!("plant-7:0:e5"));

        let sev =
            json!({"op": "property_set", "entity": "edge", "id": 5, "key": "sev", "value": 3});
        let s = plan(&mut state, &config, &sev, &none).unwrap();
        assert_eq!(
            s.cypher,
            "MATCH ()-[x:`ON` {_sync_id: $sid}]->() SET x.`sev` = $value"
        );
        let cut = json!({"op": "edge_deleted", "id": 5, "type": "ON", "source": 2, "target": 7, "properties": {}});
        let s = plan(&mut state, &config, &cut, &none).unwrap();
        assert_eq!(s.cypher, "MATCH ()-[r:`ON` {_sync_id: $sid}]->() DELETE r");
        assert!(state.edges.is_empty());
    }

    #[test]
    fn names_are_escaped_and_a_dropped_graph_starts_a_new_epoch() {
        let mut config = offline_config();
        config.labels = vec!["In`cident".into()];
        let mut state = State::default();
        let none = HashMap::new();
        let n = json!({"op": "node_created", "id": 1, "labels": ["In`cident"], "properties": {}});
        plan(&mut state, &config, &n, &none).unwrap();
        let k =
            json!({"op": "property_removed", "entity": "node", "id": 1, "key": "a`b", "old": 1});
        let s = plan(&mut state, &config, &k, &none).unwrap();
        assert_eq!(
            s.cypher,
            "MATCH (x:`In``cident` {_sync_id: $sid}) REMOVE x.`a``b`"
        );

        assert_eq!(
            plan(&mut state, &config, &json!({"op": "graph_dropped"}), &none),
            None
        );
        assert_eq!(state.epoch, 1);
        assert!(state.nodes.is_empty());
        let s = plan(&mut state, &config, &n, &none).unwrap();
        assert_eq!(s.params["sid"], json!("plant-7:1:n1"));
    }

    #[test]
    fn the_state_is_saved_whole_and_belongs_to_one_origin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("outbox.json");
        let fresh = State::load(&path, "plant-7").unwrap();
        assert_eq!(fresh.cursor, 0);
        let mut state = fresh.clone();
        state.cursor = 41;
        state.nodes.insert(3, vec!["Incident".into()]);
        state.save(&path).unwrap();
        assert!(!path.with_extension("tmp").exists());
        assert_eq!(State::load(&path, "plant-7").unwrap(), state);
        let err = State::load(&path, "plant-8").unwrap_err();
        assert!(err.contains("plant-7"), "{err}");
        std::fs::write(&path, b"{not json").unwrap();
        assert!(State::load(&path, "plant-7").is_err());
    }

    async fn serve(app: axum::Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://127.0.0.1:{port}")
    }

    /// An edge server with its change feed on.
    async fn edge(dir: &Path, retention: u64) -> String {
        let pm = Arc::new(PersistenceManager::new(dir).unwrap());
        pm.set_cdc_retention(retention);
        let app = HttpServer::new(Arc::new(RwLock::new(GraphStore::new())), 0)
            .with_persistence(pm)
            .router();
        serve(app).await
    }

    async fn down_gate(
        AxumState(down): AxumState<Arc<AtomicBool>>,
        request: Request,
        next: Next,
    ) -> Response {
        if down.load(Ordering::SeqCst) {
            return (axum::http::StatusCode::SERVICE_UNAVAILABLE, "WAN down").into_response();
        }
        next.run(request).await
    }

    /// A hub whose link can be cut: while `down` is set it answers 503.
    async fn hub(down: Arc<AtomicBool>) -> (String, Arc<RwLock<GraphStore>>) {
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let app = HttpServer::new(store.clone(), 0)
            .router()
            .layer(axum::middleware::from_fn_with_state(down, down_gate));
        (serve(app).await, store)
    }

    async fn write(url: &str, cypher: &str) {
        let (status, body) = Peer::new(url, None)
            .query(cypher, &Map::new(), None)
            .await
            .unwrap();
        assert_eq!(status, 200, "{cypher}: {body}");
    }

    async fn read(url: &str, cypher: &str) -> Value {
        let (status, body) = Peer::new(url, None)
            .query(cypher, &Map::new(), None)
            .await
            .unwrap();
        assert_eq!(status, 200, "{cypher}: {body}");
        body["records"].clone()
    }

    async fn count(store: &RwLock<GraphStore>, label: &str) -> usize {
        store.read().await.get_nodes_by_label(&label.into()).len()
    }

    /// Steps until the feed has nothing new.
    async fn drain(outbox: &mut Outbox) {
        for _ in 0..200 {
            if outbox.step().await.unwrap() == 0 {
                return;
            }
        }
        panic!("the outbox did not catch up");
    }

    async fn hub_view(hub: &str, store: &RwLock<GraphStore>) -> Value {
        json!({
            "incidents": count(store, "Incident").await,
            "open": count(store, "Open").await,
            "anomalies": count(store, "Anomaly").await,
            "readings": count(store, "Reading").await,
            "assets": count(store, "Asset").await,
            "links": read(hub, "MATCH (i:Incident)-[r:ON]->(a:Asset) RETURN i.code, i.n, r.sev, a.id").await,
        })
    }

    #[tokio::test]
    async fn incidents_written_while_the_hub_is_away_arrive_once_when_it_is_back() {
        let dir = tempfile::tempdir().unwrap();
        let edge = edge(&dir.path().join("edge"), 10_000).await;
        let down = Arc::new(AtomicBool::new(false));
        let (hub, hub_store) = hub(down.clone()).await;

        // The reference data both sides hold, as a reference snapshot leaves it.
        write(&hub, "CREATE (:Asset {id: 'pump-1'})").await;
        write(&edge, "CREATE (:Asset {id: 'pump-1'})").await;

        down.store(true, Ordering::SeqCst);
        write(&edge, "CREATE (:Reading {v: 1}), (:Reading {v: 2})").await;
        write(
            &edge,
            "MATCH (a:Asset {id: 'pump-1'}) CREATE (:Incident {code: 'overheat', n: 1})-[:ON {sev: 2}]->(a)",
        )
        .await;
        write(
            &edge,
            "MATCH (i:Incident {code: 'overheat'}) SET i.n = 2, i:Open",
        )
        .await;
        write(&edge, "MATCH ()-[r:ON]->() SET r.sev = 3").await;
        write(&edge, "CREATE (:Anomaly {k: 'drop'})").await;
        write(&edge, "MATCH (x:Anomaly) DELETE x").await;
        write(&edge, "CREATE (:Incident {code: 'leak', n: 1})").await;

        let state = dir.path().join("outbox.json");
        let mut outbox = Outbox::open(config(&edge, &hub, &state), None, None).unwrap();
        // Changes that ship nothing (the asset, the readings) pass; the first
        // incident is held, and stays held while the hub is away.
        let mut held = None;
        for _ in 0..20 {
            match outbox.step().await {
                Ok(_) => assert!(held.is_none(), "a step passed a change the hub never took"),
                Err(SyncError::Retry(why)) => {
                    assert!(why.contains("503"), "{why}");
                    let cursor = outbox.state().cursor;
                    assert_eq!(*held.get_or_insert(cursor), cursor);
                }
                Err(SyncError::Halt(why)) => panic!("halted while the hub is away: {why}"),
            }
        }
        assert!(held.is_some(), "the hub's absence was never noticed");
        assert!(
            outbox.state().nodes.is_empty(),
            "no incident counts as shipped"
        );
        assert_eq!(count(&hub_store, "Incident").await, 0);

        down.store(false, Ordering::SeqCst);
        drain(&mut outbox).await;
        let expected = json!({
            "incidents": 2, "open": 1, "anomalies": 0, "readings": 0, "assets": 1,
            "links": [["overheat", 2, 3, "pump-1"]],
        });
        assert_eq!(hub_view(&hub, &hub_store).await, expected);
        let shipped = outbox.state().clone();
        assert!(shipped.cursor > 0);

        // A restart resumes from the saved cursor with nothing left to do.
        let mut restarted = Outbox::open(config(&edge, &hub, &state), None, None).unwrap();
        assert_eq!(restarted.state(), &shipped);
        assert_eq!(restarted.step().await.unwrap(), 0);

        // A crash that lost the cursor sends everything again: the hub keeps
        // one copy.
        std::fs::remove_file(&state).unwrap();
        let mut replay = Outbox::open(config(&edge, &hub, &state), None, None).unwrap();
        drain(&mut replay).await;
        assert_eq!(replay.state().cursor, shipped.cursor);
        assert_eq!(hub_view(&hub, &hub_store).await, expected);

        // New changes after the catch-up follow.
        write(&edge, "MATCH (i:Incident {code: 'leak'}) DETACH DELETE i").await;
        drain(&mut replay).await;
        assert_eq!(count(&hub_store, "Incident").await, 1);
    }

    #[tokio::test]
    async fn changes_trimmed_before_they_were_shipped_stop_the_outbox() {
        let dir = tempfile::tempdir().unwrap();
        let edge = edge(&dir.path().join("edge"), 2).await;
        let (hub, _) = hub(Arc::new(AtomicBool::new(false))).await;
        for i in 0..5 {
            write(&edge, &format!("CREATE (:Incident {{n: {i}}})")).await;
        }
        let state = dir.path().join("outbox.json");
        let mut outbox = Outbox::open(config(&edge, &hub, &state), None, None).unwrap();
        match outbox.step().await {
            Err(SyncError::Halt(why)) => assert!(why.contains("--cdc-retention"), "{why}"),
            other => panic!("expected a halt, got {other:?}"),
        }
        assert!(
            !state.exists(),
            "no cursor is saved past changes never shipped"
        );
    }

    #[tokio::test]
    async fn a_change_the_hub_refuses_stops_the_outbox_without_moving_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let edge = edge(&dir.path().join("edge"), 1000).await;
        let (hub, _) = hub(Arc::new(AtomicBool::new(false))).await;
        write(&edge, "CREATE (:Incident {n: 1})").await;
        let state = dir.path().join("outbox.json");
        // The hub already used this origin's key for another request.
        let (status, _) = Peer::new(&hub, None)
            .query("CREATE (:Other)", &Map::new(), Some("plant-7.1"))
            .await
            .unwrap();
        assert_eq!(status, 200);
        let mut outbox = Outbox::open(config(&edge, &hub, &state), None, None).unwrap();
        match outbox.step().await {
            Err(SyncError::Halt(why)) => assert!(why.contains("offset 1"), "{why}"),
            other => panic!("expected a halt, got {other:?}"),
        }
        assert_eq!(outbox.state().cursor, 0);
    }
}
