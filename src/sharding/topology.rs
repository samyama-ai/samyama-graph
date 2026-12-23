//! The tenant-sharding topology a server is started with, and how a client
//! sees it (PERF-13, #1661).
//!
//! [`Router`] and [`Proxy`](super::Proxy) forward a RESP `GRAPH.*` command
//! whose key names a tenant routed to another node. Until this module they
//! were reachable only from tests: `main` never built them, so no flag, no
//! HTTP path and no procedure could reach them, and the CH-SCALE-02 probe
//! found nothing. This is the start-up half and the read half of that surface:
//!
//! * `--shard-node-id <id>`, `--shard-peers <id>=<host:port>,...` and
//!   `--shard-routes <tenant>=<id>,...` (or `SAMYAMA_SHARD_NODE_ID`,
//!   `SAMYAMA_SHARD_PEERS`, `SAMYAMA_SHARD_ROUTES`) start a node of a
//!   tenant-sharded deployment. A peer address is that node's **RESP** port.
//! * `GET /api/cluster` and `CALL db.shards()` report it, and report a server
//!   started without them as `standalone`.
//!
//! What this is not, said here and in every answer so no client has to infer
//! it: there is **no replication**. A tenant lives on exactly one node; the
//! others forward its RESP commands there. Raft membership exists as
//! scaffolding in `crate::raft` and is not started. HTTP requests are not
//! forwarded -- a tenant routed elsewhere is answered from this node's own
//! (empty) copy over HTTP.
//!
//! The cluster-shaped flags a user might guess (`--cluster`, `--join`,
//! `--peer`, `--raft-peers`, `--shard`) are refused rather than ignored. The
//! server used to start with any of them and answer normally, which reads as
//! a cluster mode working when the flag was never parsed.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde_json::{json, Value};

use super::Router;
use crate::raft::{ClusterConfig, RaftNodeId};

/// Flags this module reads, with the environment variable each falls back to.
pub const NODE_ID_FLAG: (&str, &str) = ("--shard-node-id", "SAMYAMA_SHARD_NODE_ID");
pub const PEERS_FLAG: (&str, &str) = ("--shard-peers", "SAMYAMA_SHARD_PEERS");
pub const ROUTES_FLAG: (&str, &str) = ("--shard-routes", "SAMYAMA_SHARD_ROUTES");

/// Flags that look like a cluster mode and are not one. Refused at start-up.
pub const REFUSED_CLUSTER_FLAGS: &[&str] =
    &["--cluster", "--join", "--peer", "--raft-peers", "--shard"];

/// Stated in every description of the topology, standalone or not.
pub const REPLICATION: &str = "none";

/// One node's tenant-sharding configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardTopology {
    /// This node's id; one of `nodes`.
    pub node_id: RaftNodeId,
    /// Every node's RESP address, by id, this node included.
    pub nodes: BTreeMap<RaftNodeId, String>,
    /// Tenant -> the node that holds it. A tenant not listed is served here.
    pub routes: BTreeMap<String, RaftNodeId>,
}

/// One tenant's placement, as `db.shards()` yields it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRow {
    pub tenant: String,
    pub node_id: RaftNodeId,
    pub address: String,
    pub local: bool,
}

fn value_of(
    args: &[String],
    (flag, var): (&str, &str),
    env: &impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, String> {
    if let Some(i) = args.iter().position(|a| a == flag) {
        return match args.get(i + 1) {
            Some(v) if !v.starts_with("--") => Ok(Some(v.clone())),
            _ => Err(format!("error: {flag} requires a value")),
        };
    }
    Ok(env(var).filter(|v| !v.trim().is_empty()))
}

fn parse_id(raw: &str, what: &str) -> Result<RaftNodeId, String> {
    raw.trim().parse::<RaftNodeId>().map_err(|_| {
        format!("error: {what} expects a node id (a non-negative integer), got {raw:?}")
    })
}

/// `k=v,k=v` pairs, refusing an empty or repeated key.
fn pairs<'a>(raw: &'a str, flag: &str) -> Result<Vec<(&'a str, &'a str)>, String> {
    let mut out: Vec<(&str, &str)> = Vec::new();
    for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some((k, v)) = item.split_once('=') else {
            return Err(format!(
                "error: {flag} expects `key=value` items, got {item:?}"
            ));
        };
        let (k, v) = (k.trim(), v.trim());
        if k.is_empty() || v.is_empty() {
            return Err(format!(
                "error: {flag} has an empty key or value in {item:?}"
            ));
        }
        if out.iter().any(|(seen, _)| *seen == k) {
            return Err(format!("error: {flag} names {k:?} twice"));
        }
        out.push((k, v));
    }
    Ok(out)
}

fn check_address(addr: &str, flag: &str) -> Result<(), String> {
    match addr.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.parse::<u16>().is_ok() => Ok(()),
        _ => Err(format!(
            "error: {flag} expects `<id>=<host>:<port>` with the node's RESP port, got {addr:?}"
        )),
    }
}

impl ShardTopology {
    /// The topology named by `args` (falling back to `env`), `Ok(None)` when
    /// none of the shard flags is given, or the reason the server must not
    /// start.
    pub fn from_args(
        args: &[String],
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, String> {
        if let Some(flag) = args
            .iter()
            .find(|a| REFUSED_CLUSTER_FLAGS.contains(&a.as_str()))
        {
            return Err(format!(
                "error: {flag} is not a flag of this server. There is no cluster mode: \
                 Raft replication is not implemented. Tenant sharding is started with \
                 {} <id> {} <id>=<host:port>,... [{} <tenant>=<id>,...]",
                NODE_ID_FLAG.0, PEERS_FLAG.0, ROUTES_FLAG.0
            ));
        }
        let node_id = value_of(args, NODE_ID_FLAG, &env)?;
        let peers = value_of(args, PEERS_FLAG, &env)?;
        let routes = value_of(args, ROUTES_FLAG, &env)?;
        let (node_id, peers) = match (node_id, peers, routes.as_ref()) {
            (None, None, None) => return Ok(None),
            (Some(id), Some(peers), _) => (id, peers),
            _ => {
                return Err(format!(
                    "error: tenant sharding needs both {} and {}",
                    NODE_ID_FLAG.0, PEERS_FLAG.0
                ))
            }
        };
        let node_id = parse_id(&node_id, NODE_ID_FLAG.0)?;

        let mut nodes = BTreeMap::new();
        for (id, addr) in pairs(&peers, PEERS_FLAG.0)? {
            check_address(addr, PEERS_FLAG.0)?;
            nodes.insert(parse_id(id, PEERS_FLAG.0)?, addr.to_string());
        }
        if !nodes.contains_key(&node_id) {
            return Err(format!(
                "error: {} {node_id} is not one of the nodes in {}",
                NODE_ID_FLAG.0, PEERS_FLAG.0
            ));
        }

        let mut route_map = BTreeMap::new();
        if let Some(routes) = routes {
            for (tenant, id) in pairs(&routes, ROUTES_FLAG.0)? {
                let id = parse_id(id, ROUTES_FLAG.0)?;
                if !nodes.contains_key(&id) {
                    return Err(format!(
                        "error: {} sends {tenant:?} to node {id}, which is not in {}",
                        ROUTES_FLAG.0, PEERS_FLAG.0
                    ));
                }
                route_map.insert(tenant.to_string(), id);
            }
        }
        Ok(Some(Self {
            node_id,
            nodes,
            routes: route_map,
        }))
    }

    /// The router the RESP server forwards with.
    pub fn router(&self) -> Router {
        let router = Router::new(self.node_id);
        for (tenant, id) in &self.routes {
            router.update_route(tenant.clone(), *id);
        }
        router
    }

    /// The membership the RESP server resolves a node id to an address with.
    /// Every node is a voter and the replication factor is 1, because nothing
    /// is replicated.
    pub fn cluster_config(&self) -> ClusterConfig {
        let mut config = ClusterConfig::new("tenant-shards".to_string(), 1);
        for (id, addr) in &self.nodes {
            config.add_node(*id, addr.clone(), true);
        }
        config
    }

    /// Each routed tenant's placement, in tenant order.
    pub fn rows(&self) -> Vec<ShardRow> {
        self.routes
            .iter()
            .map(|(tenant, id)| ShardRow {
                tenant: tenant.clone(),
                node_id: *id,
                address: self.nodes.get(id).cloned().unwrap_or_default(),
                local: *id == self.node_id,
            })
            .collect()
    }
}

/// What `GET /api/cluster` answers for `topology` (`None`: standalone).
pub fn describe(topology: Option<&ShardTopology>) -> Value {
    let Some(t) = topology else {
        return json!({
            "mode": "standalone",
            "node_id": null,
            "nodes": [],
            "routes": [],
            "replication": REPLICATION,
            "forwarded_protocols": [],
            "note": "One node, every tenant served here. Start with --shard-node-id and \
                     --shard-peers to route tenants between nodes. There is no replication \
                     and no Raft membership.",
        });
    };
    let nodes: Vec<Value> = t
        .nodes
        .iter()
        .map(|(id, addr)| {
            let tenants: Vec<&str> = t
                .routes
                .iter()
                .filter(|(_, n)| *n == id)
                .map(|(tenant, _)| tenant.as_str())
                .collect();
            json!({
                "id": id,
                "resp_address": addr,
                "local": *id == t.node_id,
                "tenants": tenants,
            })
        })
        .collect();
    let routes: Vec<Value> = t
        .rows()
        .into_iter()
        .map(|r| {
            json!({
                "tenant": r.tenant,
                "node_id": r.node_id,
                "resp_address": r.address,
                "local": r.local,
            })
        })
        .collect();
    json!({
        "mode": "tenant-sharded",
        "node_id": t.node_id,
        "nodes": nodes,
        "routes": routes,
        "unrouted_tenants": "served by this node",
        "replication": REPLICATION,
        "forwarded_protocols": ["resp"],
        "note": "A routed tenant lives on one node; RESP GRAPH.* commands for it are \
                 forwarded there. HTTP requests are not forwarded. There is no replication: \
                 a node that is down takes its tenants with it.",
    })
}

static INSTALLED: OnceLock<ShardTopology> = OnceLock::new();

/// Record the topology the server started with. Called once, by `main`.
pub fn install(topology: ShardTopology) -> Result<(), ShardTopology> {
    INSTALLED.set(topology)
}

/// The topology the server started with, or `None` for a standalone server.
pub fn installed() -> Option<&'static ShardTopology> {
    INSTALLED.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        std::iter::once("samyama")
            .chain(s.split_whitespace())
            .map(String::from)
            .collect()
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn three_nodes() -> ShardTopology {
        ShardTopology::from_args(
            &args(
                "--shard-node-id 1 --shard-peers 1=10.0.0.1:6379,2=10.0.0.2:6379,3=10.0.0.3:6379 \
                 --shard-routes acme=2,globex=3,local=1",
            ),
            no_env,
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn no_shard_flag_is_standalone() {
        assert_eq!(
            ShardTopology::from_args(&args("--port 6379"), no_env),
            Ok(None)
        );
    }

    #[test]
    fn the_flags_build_the_topology() {
        let t = three_nodes();
        assert_eq!(t.node_id, 1);
        assert_eq!(t.nodes.len(), 3);
        assert_eq!(t.nodes[&2], "10.0.0.2:6379");
        assert_eq!(t.routes["acme"], 2);
        assert_eq!(t.routes["local"], 1);
    }

    #[test]
    fn the_environment_stands_in_for_a_missing_flag() {
        let env = |k: &str| match k {
            "SAMYAMA_SHARD_NODE_ID" => Some("2".to_string()),
            "SAMYAMA_SHARD_PEERS" => Some("1=a:1,2=b:2".to_string()),
            _ => None,
        };
        let t = ShardTopology::from_args(&args(""), env).unwrap().unwrap();
        assert_eq!(t.node_id, 2);
        assert!(t.routes.is_empty());
        // A flag wins over the variable.
        let t = ShardTopology::from_args(&args("--shard-node-id 1"), env)
            .unwrap()
            .unwrap();
        assert_eq!(t.node_id, 1);
    }

    #[test]
    fn a_guessed_cluster_flag_is_refused_not_ignored() {
        for flag in REFUSED_CLUSTER_FLAGS {
            let err = ShardTopology::from_args(&args(&format!("{flag} 0")), no_env).unwrap_err();
            assert!(err.contains("not a flag"), "{flag}: {err}");
            assert!(err.contains("--shard-node-id"), "{flag}: {err}");
        }
    }

    #[test]
    fn an_incomplete_or_inconsistent_topology_is_refused() {
        for bad in [
            "--shard-node-id 1",
            "--shard-peers 1=a:1",
            "--shard-routes t=1",
            "--shard-node-id 1 --shard-peers",
            "--shard-node-id x --shard-peers 1=a:1",
            "--shard-node-id 3 --shard-peers 1=a:1,2=b:2",
            "--shard-node-id 1 --shard-peers 1=a:1,1=b:2",
            "--shard-node-id 1 --shard-peers 1=nohost",
            "--shard-node-id 1 --shard-peers 1=a:99999",
            "--shard-node-id 1 --shard-peers 1=a:1 --shard-routes t=2",
            "--shard-node-id 1 --shard-peers 1=a:1 --shard-routes t=1,t=1",
            "--shard-node-id 1 --shard-peers 1=a:1 --shard-routes t",
        ] {
            assert!(
                ShardTopology::from_args(&args(bad), no_env).is_err(),
                "accepted: {bad}"
            );
        }
    }

    #[test]
    fn the_router_and_membership_agree_with_the_topology() {
        use crate::sharding::RouteResult;
        let t = three_nodes();
        let router = t.router();
        assert_eq!(router.route("acme"), Some(RouteResult::Remote(2)));
        assert_eq!(router.route("local"), Some(RouteResult::Local));
        assert_eq!(router.route("unrouted"), None);
        let config = t.cluster_config();
        assert!(config.validate().is_ok());
        assert_eq!(config.nodes.len(), 3);
        assert_eq!(config.replication_factor, 1);
    }

    #[test]
    fn rows_name_each_routed_tenant_and_where_it_lives() {
        let rows = three_nodes().rows();
        let names: Vec<&str> = rows.iter().map(|r| r.tenant.as_str()).collect();
        assert_eq!(names, ["acme", "globex", "local"]);
        assert_eq!(rows[0].address, "10.0.0.2:6379");
        assert!(!rows[0].local);
        assert!(rows[2].local);
    }

    #[test]
    fn the_description_says_standalone_and_never_claims_replication() {
        let standalone = describe(None);
        assert_eq!(standalone["mode"], "standalone");
        assert_eq!(standalone["replication"], "none");
        assert_eq!(standalone["nodes"].as_array().unwrap().len(), 0);

        let sharded = describe(Some(&three_nodes()));
        assert_eq!(sharded["mode"], "tenant-sharded");
        assert_eq!(sharded["replication"], "none");
        assert_eq!(sharded["node_id"], 1);
        assert_eq!(sharded["nodes"].as_array().unwrap().len(), 3);
        assert_eq!(sharded["nodes"][1]["tenants"], json!(["acme"]));
        assert_eq!(sharded["routes"].as_array().unwrap().len(), 3);
        assert_eq!(sharded["forwarded_protocols"], json!(["resp"]));
    }
}
