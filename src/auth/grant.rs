//! Offline-verifiable, attenuable capability grants for agents (#2216;
//! REL-08, AI-11, AI-12).
//!
//! A credential line in the auth file says *who* is calling and gives one of
//! three roles. That is too coarse for an agent: a `Write` credential handed to
//! an agent so it can add `:Finding` nodes also lets it run
//! `MATCH (n) DETACH DELETE n`. A grant says *what* a caller may do, for how
//! long, and how much of it.
//!
//! # Token
//!
//! ```text
//! sg1.<base64url(JSON {"b": [block, ...], "p": <hex proof seed>})>
//! block = {"c": <caveats JSON text>, "k": <hex Ed25519 public key>, "s": <hex signature>}
//! ```
//!
//! The first block is signed with the server's grant key. Every block names a
//! fresh *next* public key, and the next block is signed with its private half.
//! The token carries the private half of the last one as its proof.
//!
//! - **Verification is offline.** The server checks the chain against its own
//!   public key; there is no lookup and no network call.
//! - **Anyone holding a token can attenuate it offline**: append a block signed
//!   with the proof, name a new next key, and hand over the new proof. The old
//!   proof is not in the new token, so the receiver cannot remove the block it
//!   was given.
//! - **Attenuation only narrows.** Every block's caveats are checked on every
//!   statement and each one must allow it, so a later block can forbid more but
//!   never allow anything an earlier one did not.
//! - **Tampering fails.** Each signature covers the block's index, the previous
//!   block's signature, the caveat bytes exactly as sent and the next key, so a
//!   changed caveat, a reordered or spliced block, or a dropped block fails.
//!
//! Caveats are parsed with `deny_unknown_fields`. A verifier that skipped a
//! caveat it did not know would run the statement with less restriction than
//! the issuer wrote, so an unknown caveat makes the token invalid instead.
//!
//! # Revocation and budgets
//!
//! Every block has an id: the first 16 bytes of the SHA-256 of its signature,
//! in hex. The first block's id is the grant id. Revoking an id refuses every
//! token that contains that block -- the grant id stops the grant and all its
//! attenuations; an attenuated block's id stops only that branch.
//!
//! Budgets (`max_queries`, `max_mutations`) are counted per block in the
//! [`GrantRegistry`], so a sub-agent's budget is its own while every statement
//! it runs still counts against its parent's. Both checks run on every
//! statement, so a revocation or an exhausted budget refuses the very next one,
//! including on a RESP connection that authenticated earlier.

use crate::query::ast::{
    Clause, DeleteClause, EdgePattern, Expression, ForeachBody, ForeachClause, MergeClause,
    NodePattern, OrderByClause, Pattern, Query, RemoveItem, SetOp, WithClause,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// What every grant token starts with, so a bearer value can be told apart
/// from a machine token without trying both.
pub const TOKEN_PREFIX: &str = "sg1.";

/// Separates these signatures from any other use of the same key.
const DOMAIN: &[u8] = b"samyama-grant-v1\0";

/// Bounds the work an unauthenticated caller can make the verifier do.
const MAX_BLOCKS: usize = 16;
const MAX_TOKEN_BYTES: usize = 32 * 1024;

/// One thing a grant may let its holder do.
///
/// `None` in a list position means "any". A grant with no `ops` caveat at all
/// restricts no operation, so the server requires one on the first block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    /// Reading patterns: `MATCH`, `OPTIONAL MATCH`, `MERGE`'s match, `EXISTS`.
    Read,
    /// `CREATE`/`MERGE` of a node. Every label of the new node must be listed.
    CreateNode {
        #[serde(default)]
        labels: Option<Vec<String>>,
    },
    /// `CREATE`/`MERGE` of a relationship of one of these types.
    CreateEdge {
        #[serde(default)]
        types: Option<Vec<String>>,
    },
    /// `SET`/`REMOVE` of a property on a node or relationship the statement
    /// matched with one of these labels (or types), for one of these keys.
    SetProperty {
        #[serde(default)]
        labels: Option<Vec<String>>,
        #[serde(default)]
        keys: Option<Vec<String>>,
    },
    /// `SET n:L` / `REMOVE n:L` for these labels.
    SetLabel {
        #[serde(default)]
        labels: Option<Vec<String>>,
    },
    /// `DELETE` and `DETACH DELETE`.
    Delete,
    /// `CALL` of exactly these procedures.
    CallProcedure { names: Vec<String> },
    /// Index, constraint and projection DDL, `SHOW ...` and `ANALYZE`.
    Schema,
    /// `LOAD CSV` / `LOAD PARQUET` from the server's import directory.
    Load,
}

/// The restrictions one block places on its holder.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Caveats {
    /// Expiry, in Unix seconds. Required on the first block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exp: Option<u64>,
    /// Not valid before this time, in Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nbf: Option<u64>,
    /// The graphs this grant may address. Required on the first block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenants: Option<Vec<String>>,
    /// The operations allowed. Required on the first block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ops: Option<Vec<Op>>,
    /// Labels a statement may name when it reads, creates or changes a node.
    ///
    /// Checked against the labels the statement names, not against every label
    /// a matched node carries: `MATCH (f:Finding)` returns a node that is also
    /// `:Secret`. Hiding such a node needs the executor's help.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_labels: Option<Vec<String>>,
    /// Labels a statement may not name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny_labels: Vec<String>,
    /// Confine writes to this MVCC branch. Branch-scoped writes do not exist
    /// yet (#2093), so a grant carrying this may read but not write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mvcc_branch: Option<String>,
    /// Statements, of any kind, this block allows in total.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queries: Option<u64>,
    /// Writing statements this block allows in total.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mutations: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireBlock {
    c: String,
    k: String,
    s: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireToken {
    b: Vec<WireBlock>,
    p: String,
}

/// A block whose signature has been checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedBlock {
    /// What revokes this block, and what its budget is counted under.
    pub id: String,
    pub caveats: Caveats,
}

/// A freshly minted grant.
#[derive(Clone, Debug)]
pub struct MintedGrant {
    pub id: String,
    pub token: String,
}

// ----------------------------------------------------------------------------
// Signing and the chain.
// ----------------------------------------------------------------------------

/// Ed25519. The network side's, like the grants themselves: a build without the
/// `server` feature signs nothing and, more to the point, accepts nothing.
#[cfg(feature = "server")]
mod ed25519 {
    use ring::signature::{Ed25519KeyPair, KeyPair, UnparsedPublicKey, ED25519};

    fn keypair(seed: &[u8; 32]) -> Result<Ed25519KeyPair, String> {
        Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| "invalid Ed25519 seed".to_string())
    }

    pub fn public_key(seed: &[u8; 32]) -> Result<[u8; 32], String> {
        let mut out = [0u8; 32];
        out.copy_from_slice(keypair(seed)?.public_key().as_ref());
        Ok(out)
    }

    pub fn sign(seed: &[u8; 32], message: &[u8]) -> Result<Vec<u8>, String> {
        Ok(keypair(seed)?.sign(message).as_ref().to_vec())
    }

    pub fn verifies(signer: &[u8], message: &[u8], sig: &[u8]) -> bool {
        UnparsedPublicKey::new(&ED25519, signer).verify(message, sig).is_ok()
    }
}

#[cfg(not(feature = "server"))]
mod ed25519 {
    const ABSENT: &str = "capability grants are not in this build: it was compiled without the `server` feature";

    pub fn public_key(_seed: &[u8; 32]) -> Result<[u8; 32], String> {
        Err(ABSENT.to_string())
    }

    pub fn sign(_seed: &[u8; 32], _message: &[u8]) -> Result<Vec<u8>, String> {
        Err(ABSENT.to_string())
    }

    pub fn verifies(_signer: &[u8], _message: &[u8], _sig: &[u8]) -> bool {
        false
    }
}

/// The public half of the key `seed` makes.
pub fn public_key(seed: &[u8; 32]) -> Result<[u8; 32], String> {
    ed25519::public_key(seed)
}

fn fresh_seed() -> Result<[u8; 32], String> {
    let mut seed = [0u8; 32];
    crate::snapshot::encryption::os_random(&mut seed)?;
    Ok(seed)
}

/// What block `index` signs: its position, the chain so far, its caveats
/// exactly as sent, and the key the next block must be signed with.
fn signed_message(index: usize, prev_sig: &[u8], caveats: &[u8], next_key: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(DOMAIN.len() + 8 + prev_sig.len() + 8 + caveats.len() + 32);
    m.extend_from_slice(DOMAIN);
    m.extend_from_slice(&(index as u64).to_be_bytes());
    m.extend_from_slice(prev_sig);
    m.extend_from_slice(&(caveats.len() as u64).to_be_bytes());
    m.extend_from_slice(caveats);
    m.extend_from_slice(next_key);
    m
}

fn block_id(sig: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex(&Sha256::digest(sig)[..16])
}

fn sign_block(
    signer: &[u8; 32],
    index: usize,
    prev_sig: &[u8],
    caveats: &Caveats,
) -> Result<(WireBlock, [u8; 32], String), String> {
    let text = serde_json::to_string(caveats).map_err(|e| e.to_string())?;
    let next_seed = fresh_seed()?;
    let next_pub = public_key(&next_seed)?;
    let sig = ed25519::sign(signer, &signed_message(index, prev_sig, text.as_bytes(), &next_pub))?;
    let id = block_id(sig.as_ref());
    Ok((
        WireBlock {
            c: text,
            k: hex(&next_pub),
            s: hex(sig.as_ref()),
        },
        next_seed,
        id,
    ))
}

fn encode(token: &WireToken) -> Result<String, String> {
    let json = serde_json::to_vec(token).map_err(|e| e.to_string())?;
    Ok(format!("{TOKEN_PREFIX}{}", b64url_encode(&json)))
}

fn decode(token: &str) -> Result<WireToken, String> {
    if token.len() > MAX_TOKEN_BYTES {
        return Err("grant token is too long".into());
    }
    let body = token
        .strip_prefix(TOKEN_PREFIX)
        .ok_or_else(|| format!("not a grant token (no `{TOKEN_PREFIX}` prefix)"))?;
    let json = b64url_decode(body).ok_or("grant token is not base64url")?;
    let t: WireToken =
        serde_json::from_slice(&json).map_err(|e| format!("grant token is malformed: {e}"))?;
    if t.b.is_empty() || t.b.len() > MAX_BLOCKS {
        return Err(format!("a grant token holds 1 to {MAX_BLOCKS} blocks"));
    }
    Ok(t)
}

/// Check every signature in `token` against `root`, the server's public key,
/// and return the blocks in order.
///
/// Expiry, revocation and the statement itself are checked per statement by
/// [`GrantSession::authorize`], not here: a token verified once at `AUTH` has
/// to stop working when it expires, not when the connection closes.
pub fn verify(root: &[u8; 32], token: &str) -> Result<Vec<VerifiedBlock>, String> {
    let t = decode(token)?;
    let mut signer: Vec<u8> = root.to_vec();
    let mut prev_sig: Vec<u8> = Vec::new();
    let mut out = Vec::with_capacity(t.b.len());
    for (i, b) in t.b.iter().enumerate() {
        let next_key = unhex(&b.k)
            .filter(|k| k.len() == 32)
            .ok_or("bad key in grant")?;
        let sig = unhex(&b.s)
            .filter(|s| s.len() == 64)
            .ok_or("bad signature in grant")?;
        if !ed25519::verifies(&signer, &signed_message(i, &prev_sig, b.c.as_bytes(), &next_key), &sig) {
            return Err(format!("grant block {i} does not verify"));
        }
        let caveats: Caveats = serde_json::from_str(&b.c).map_err(|e| {
            format!("grant block {i} has caveats this server does not understand: {e}")
        })?;
        out.push(VerifiedBlock {
            id: block_id(&sig),
            caveats,
        });
        signer = next_key;
        prev_sig = sig;
    }
    // The proof: whoever presents the token holds the private half of the last
    // block's next key. Without this check a holder could drop the blocks it
    // was given and present the shorter, wider token above them.
    let proof: [u8; 32] = unhex(&t.p)
        .and_then(|p| p.try_into().ok())
        .ok_or("bad proof in grant")?;
    if public_key(&proof)?.as_slice() != signer.as_slice() {
        return Err("grant proof does not match its last block".into());
    }
    if let Some(first) = out.first() {
        first.caveats.check_root()?;
    }
    Ok(out)
}

/// Narrow `token` by appending `caveats`, without contacting the server.
///
/// Returns the new token and the new block's id, which revokes this branch
/// alone. The signatures already in `token` are not checked -- that needs the
/// server's public key -- but the proof is, so a token that could not be
/// presented cannot be extended either.
pub fn attenuate(token: &str, caveats: &Caveats) -> Result<(String, String), String> {
    let mut t = decode(token)?;
    if t.b.len() >= MAX_BLOCKS {
        return Err(format!("a grant token holds at most {MAX_BLOCKS} blocks"));
    }
    let proof: [u8; 32] = unhex(&t.p)
        .and_then(|p| p.try_into().ok())
        .ok_or("bad proof in grant")?;
    let last = t.b.last().expect("decode rejects an empty chain");
    if unhex(&last.k).as_deref() != Some(public_key(&proof)?.as_slice()) {
        return Err("grant proof does not match its last block".into());
    }
    let prev_sig = unhex(&last.s).ok_or("bad signature in grant")?;
    let (block, next_seed, id) = sign_block(&proof, t.b.len(), &prev_sig, caveats)?;
    t.b.push(block);
    t.p = hex(&next_seed);
    Ok((encode(&t)?, id))
}

impl Caveats {
    /// What the first block must say: when it ends, where it applies and what
    /// it allows. A grant missing any of them would be wider than anyone meant.
    fn check_root(&self) -> Result<(), String> {
        if self.exp.is_none() {
            return Err("a grant must carry `exp`".into());
        }
        if self.tenants.as_ref().is_none_or(Vec::is_empty) {
            return Err("a grant must name its `tenants`".into());
        }
        if self.ops.is_none() {
            return Err("a grant must list its `ops`".into());
        }
        Ok(())
    }

    fn label_bounded(&self) -> bool {
        self.allow_labels.is_some() || !self.deny_labels.is_empty()
    }

    fn label_ok(&self, l: &str) -> bool {
        self.allow_labels
            .as_ref()
            .is_none_or(|a| a.iter().any(|x| x == l))
            && !self.deny_labels.iter().any(|x| x == l)
    }

    /// Whether this block allows a statement with requirements `r` on `graph`.
    pub fn permits(&self, graph: &str, r: &Requirements) -> Result<(), String> {
        if let Some(t) = &self.tenants {
            if !t.iter().any(|x| x == graph) {
                return Err(format!("grant does not cover graph '{graph}'"));
            }
        }
        if let Some(ops) = &self.ops {
            check_ops(ops, r)?;
        }
        if self.label_bounded() {
            self.check_labels(r)?;
        }
        if r.is_write && !r.names_a_write() {
            return Err("grant cannot tell what this statement writes".into());
        }
        if self.mvcc_branch.is_some() && r.is_write {
            return Err(
                "grant confines writes to an MVCC branch, and branch writes are not \
                        available yet; the statement was not run"
                    .into(),
            );
        }
        Ok(())
    }

    fn check_labels(&self, r: &Requirements) -> Result<(), String> {
        if r.read_unconfined {
            return Err(
                "grant is limited to certain labels, and the statement reads a node \
                        without a label (or along a variable-length path)"
                    .into(),
            );
        }
        if !r.procedures.is_empty() || r.schema {
            return Err(
                "grant is limited to certain labels, and a procedure or schema \
                        statement can read past that limit"
                    .into(),
            );
        }
        for labels in &r.read_nodes {
            if !labels.iter().any(|l| self.label_ok(l))
                || labels.iter().any(|l| self.deny_labels.contains(l))
            {
                return Err(format!("grant does not allow reading {}", show(labels)));
            }
        }
        for labels in &r.create_nodes {
            if labels.is_empty() || !labels.iter().all(|l| self.label_ok(l)) {
                return Err(format!("grant does not allow creating {}", show(labels)));
            }
        }
        for target in &r.touched {
            match target {
                None => {
                    return Err(
                        "grant is limited to certain labels, and the statement changes \
                                an entity whose label it cannot see"
                            .into(),
                    )
                }
                Some(labels) => {
                    if !labels.iter().any(|l| self.label_ok(l))
                        || labels.iter().any(|l| self.deny_labels.contains(l))
                    {
                        return Err(format!("grant does not allow changing {}", show(labels)));
                    }
                }
            }
        }
        for l in &r.set_labels {
            if !self.label_ok(l) {
                return Err(format!("grant does not allow the label :{l}"));
            }
        }
        Ok(())
    }
}

fn show<'a>(labels: impl IntoIterator<Item = &'a String>) -> String {
    let v: Vec<String> = labels.into_iter().map(|l| format!(":{l}")).collect();
    if v.is_empty() {
        "an unlabelled node".to_string()
    } else {
        format!("a node {}", v.join(""))
    }
}

/// `allowed` covers every one of `needed`, and there is at least one.
fn covers(allowed: &Option<Vec<String>>, needed: &[String]) -> bool {
    match allowed {
        None => true,
        Some(a) => !needed.is_empty() && needed.iter().all(|n| a.contains(n)),
    }
}

fn check_ops(ops: &[Op], r: &Requirements) -> Result<(), String> {
    if r.reads && !ops.contains(&Op::Read) {
        return Err("grant does not allow reads".into());
    }
    for labels in &r.create_nodes {
        let v: Vec<String> = labels.iter().cloned().collect();
        if !ops
            .iter()
            .any(|o| matches!(o, Op::CreateNode { labels } if covers(labels, &v)))
        {
            return Err(format!("grant does not allow creating {}", show(labels)));
        }
    }
    for t in &r.create_edges {
        let v = [t.clone()];
        if !ops
            .iter()
            .any(|o| matches!(o, Op::CreateEdge { types } if covers(types, &v)))
        {
            return Err(format!("grant does not allow creating a :{t} relationship"));
        }
    }
    for (target, key) in &r.set_props {
        let ok = ops.iter().any(|o| match o {
            Op::SetProperty { labels, keys } => {
                let labels_ok = match (labels, target) {
                    (None, _) => true,
                    (Some(a), Some(t)) => t.iter().any(|l| a.contains(l)),
                    (Some(_), None) => false,
                };
                let keys_ok = match (keys, key) {
                    (None, _) => true,
                    (Some(a), Some(k)) => a.contains(k),
                    (Some(_), None) => false,
                };
                labels_ok && keys_ok
            }
            _ => false,
        });
        if !ok {
            let what = key
                .as_deref()
                .map_or("every property".to_string(), |k| format!("property '{k}'"));
            let on = target.as_ref().map_or(
                "an entity whose label the statement does not name".to_string(),
                show,
            );
            return Err(format!("grant does not allow setting {what} on {on}"));
        }
    }
    for l in &r.set_labels {
        let v = [l.clone()];
        if !ops
            .iter()
            .any(|o| matches!(o, Op::SetLabel { labels } if covers(labels, &v)))
        {
            return Err(format!(
                "grant does not allow setting or removing the label :{l}"
            ));
        }
    }
    if r.delete && !ops.contains(&Op::Delete) {
        return Err("grant does not allow DELETE".into());
    }
    for p in &r.procedures {
        if !ops
            .iter()
            .any(|o| matches!(o, Op::CallProcedure { names } if names.contains(p)))
        {
            return Err(format!("grant does not allow CALL {p}"));
        }
    }
    if r.schema && !ops.contains(&Op::Schema) {
        return Err("grant does not allow schema statements".into());
    }
    if r.load && !ops.contains(&Op::Load) {
        return Err("grant does not allow LOAD".into());
    }
    Ok(())
}

// ----------------------------------------------------------------------------
// What a statement needs.
// ----------------------------------------------------------------------------

/// What a parsed statement does, in the terms caveats are written in.
///
/// Worked out from the AST before anything runs. Where the AST does not say --
/// a variable bound by `WITH` or `UNWIND`, a node with no label -- the answer
/// is "unknown", and every caveat that needs to know refuses it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Requirements {
    /// The statement has a reading pattern.
    pub reads: bool,
    /// The labels of each node a reading pattern names.
    pub read_nodes: Vec<BTreeSet<String>>,
    /// A reading pattern has an unlabelled node or a variable-length edge, so
    /// what it reads cannot be bounded by label.
    pub read_unconfined: bool,
    /// The labels of each node the statement may create.
    pub create_nodes: Vec<BTreeSet<String>>,
    /// The types of relationships it may create (`""` for an untyped one).
    pub create_edges: BTreeSet<String>,
    /// `(labels of the target, key)` for each property set or removed. A target
    /// of `None` is one whose labels the statement does not name; a key of
    /// `None` is a whole-map `SET n = {...}` / `SET n += {...}`.
    pub set_props: Vec<(Option<BTreeSet<String>>, Option<String>)>,
    /// Labels set or removed.
    pub set_labels: BTreeSet<String>,
    /// The labels of every entity changed or deleted, for label caveats.
    pub touched: Vec<Option<BTreeSet<String>>>,
    pub delete: bool,
    pub procedures: BTreeSet<String>,
    pub schema: bool,
    pub load: bool,
    pub is_write: bool,
}

impl Requirements {
    /// Whether the walk found something the statement writes. The engine's
    /// own classification can call a statement a write for a reason the walk
    /// does not know -- a clause added after it was written -- and a grant
    /// refuses such a statement rather than run a write it has not checked.
    fn names_a_write(&self) -> bool {
        !self.create_nodes.is_empty()
            || !self.create_edges.is_empty()
            || !self.set_props.is_empty()
            || !self.set_labels.is_empty()
            || self.delete
            || self.schema
            || self.load
            || !self.procedures.is_empty()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Read,
    Create,
    Merge,
}

/// Everything in a statement that matters to a grant, gathered in one walk.
///
/// Both of the AST's shapes are walked -- the by-kind fields and the ordered
/// `clauses` -- because a query may be recorded in either, and a check that
/// read one of them is how a clause would go unseen. Seeing a clause twice
/// changes nothing: the checks are about which clauses exist.
#[derive(Default)]
struct Walk<'a> {
    patterns: Vec<(Role, &'a Pattern)>,
    set_ops: Vec<&'a SetOp>,
    removes: Vec<&'a RemoveItem>,
    deletes: Vec<&'a DeleteClause>,
    procedures: BTreeSet<String>,
    bound: HashSet<String>,
    schema: bool,
    load: bool,
}

impl<'a> Walk<'a> {
    fn query(&mut self, q: &'a Query) {
        for m in &q.match_clauses {
            self.pattern(Role::Read, &m.pattern);
        }
        if let Some(w) = &q.where_clause {
            self.expr(&w.predicate);
        }
        if let Some(r) = &q.return_clause {
            for i in &r.items {
                self.expr(&i.expression);
            }
        }
        if let Some(c) = &q.create_clause {
            self.pattern(Role::Create, &c.pattern);
        }
        if let Some(o) = &q.order_by {
            self.order(o);
        }
        for e in q.deferred_skip.iter().chain(&q.deferred_limit) {
            self.expr(e);
        }
        if let Some(c) = &q.call_clause {
            self.call(
                &c.procedure_name,
                &c.arguments,
                c.yield_items
                    .iter()
                    .map(|y| y.alias.as_ref().unwrap_or(&y.name)),
            );
        }
        if let Some(s) = &q.call_subquery {
            self.query(s);
        }
        if let Some(c) = &q.correlated_call {
            self.query(&c.body);
        }
        if let Some(d) = &q.delete_clause {
            self.delete(d);
        }
        for s in &q.set_clauses {
            self.set_ops.extend(&s.ops);
            self.set_exprs(&s.ops);
        }
        for r in &q.remove_clauses {
            self.removes.extend(&r.items);
        }
        if let Some(w) = &q.with_clause {
            self.with(w);
        }
        for u in q
            .unwind_clause
            .iter()
            .chain(&q.extra_unwind_clauses)
            .chain(&q.post_with_unwind_clauses)
        {
            self.expr(&u.expression);
            self.bound.insert(u.variable.clone());
        }
        if let Some(l) = &q.load_csv_clause {
            self.load = true;
            self.expr(&l.source);
            self.bound.insert(l.variable.clone());
        }
        if let Some(l) = &q.load_parquet_clause {
            self.load = true;
            self.expr(&l.source);
            self.bound.insert(l.variable.clone());
        }
        if let Some(m) = &q.merge_clause {
            self.merge(m);
        }
        if let Some(f) = &q.foreach_clause {
            self.foreach(f);
        }
        for (u, _) in &q.union_queries {
            self.query(u);
        }
        if let Some(w) = &q.post_with_where_clause {
            self.expr(&w.predicate);
        }
        for (w, u, ms, wh) in &q.extra_with_stages {
            self.with(w);
            if let Some(u) = u {
                self.expr(&u.expression);
                self.bound.insert(u.variable.clone());
            }
            for m in ms {
                self.pattern(Role::Read, &m.pattern);
            }
            if let Some(wh) = wh {
                self.expr(&wh.predicate);
            }
        }
        for (p, e) in &q.optional_where {
            self.pattern(Role::Read, p);
            self.expr(e);
        }
        if q.create_vector_index_clause.is_some()
            || q.create_fulltext_index_clause.is_some()
            || q.drop_fulltext_index_clause.is_some()
            || q.point_index_ddl.is_some()
            || q.create_index_clause.is_some()
            || q.drop_index_clause.is_some()
            || q.create_constraint_clause.is_some()
            || q.create_hierarchy_index_clause.is_some()
            || q.drop_hierarchy_index.is_some()
            || q.rebuild_hierarchy_index.is_some()
            || q.show_hierarchy_indexes
            || q.create_structure_index_clause.is_some()
            || q.drop_structure_index.is_some()
            || q.rebuild_structure_index.is_some()
            || q.show_structure_indexes
            || q.graph_projection_ddl.is_some()
            || q.show_indexes
            || q.show_constraints
            || q.analyze
        {
            self.schema = true;
        }
        for c in &q.clauses {
            self.clause(c);
        }
    }

    fn clause(&mut self, c: &'a Clause) {
        match c {
            Clause::Match(m) => self.pattern(Role::Read, &m.pattern),
            Clause::Where(w) => self.expr(&w.predicate),
            Clause::Unwind(u) => {
                self.expr(&u.expression);
                self.bound.insert(u.variable.clone());
            }
            Clause::LoadCsv(l) => {
                self.load = true;
                self.expr(&l.source);
                self.bound.insert(l.variable.clone());
            }
            Clause::LoadParquet(l) => {
                self.load = true;
                self.expr(&l.source);
                self.bound.insert(l.variable.clone());
            }
            Clause::With(w) => self.with(w),
            Clause::Create(c) => self.pattern(Role::Create, &c.pattern),
            Clause::Merge(m) => self.merge(m),
            Clause::Set(s) => {
                self.set_ops.extend(&s.ops);
                self.set_exprs(&s.ops);
            }
            Clause::Remove(r) => self.removes.extend(&r.items),
            Clause::Delete(d) => self.delete(d),
            Clause::Foreach(f) => self.foreach(f),
            Clause::Call(c) => self.call(
                &c.procedure_name,
                &c.arguments,
                c.yield_items
                    .iter()
                    .map(|y| y.alias.as_ref().unwrap_or(&y.name)),
            ),
            Clause::Return(r) => {
                for i in &r.items {
                    self.expr(&i.expression);
                }
            }
        }
    }

    fn pattern(&mut self, role: Role, p: &'a Pattern) {
        self.patterns.push((role, p));
        for path in &p.paths {
            for n in std::iter::once(&path.start).chain(path.segments.iter().map(|s| &s.node)) {
                if let Some(es) = &n.property_exprs {
                    for e in es.values() {
                        self.expr(e);
                    }
                }
            }
            for s in &path.segments {
                if let Some(es) = &s.edge.property_exprs {
                    for e in es.values() {
                        self.expr(e);
                    }
                }
            }
        }
    }

    fn call<'b>(
        &mut self,
        name: &str,
        args: &'a [Expression],
        yields: impl Iterator<Item = &'b String>,
    ) {
        self.procedures.insert(name.to_string());
        for a in args {
            self.expr(a);
        }
        self.bound.extend(yields.cloned());
    }

    fn with(&mut self, w: &'a WithClause) {
        for i in &w.items {
            self.expr(&i.expression);
            if let Some(a) = &i.alias {
                self.bound.insert(a.clone());
            }
        }
        if let Some(wh) = &w.where_clause {
            self.expr(&wh.predicate);
        }
        if let Some(o) = &w.order_by {
            self.order(o);
        }
        for e in w.deferred_skip.iter().chain(&w.deferred_limit) {
            self.expr(e);
        }
    }

    fn order(&mut self, o: &'a OrderByClause) {
        for i in &o.items {
            self.expr(&i.expression);
        }
    }

    fn delete(&mut self, d: &'a DeleteClause) {
        self.deletes.push(d);
        for e in &d.expressions {
            self.expr(e);
        }
    }

    fn merge(&mut self, m: &'a MergeClause) {
        self.pattern(Role::Merge, &m.pattern);
        self.set_ops.extend(m.on_create.iter().chain(&m.on_match));
        self.set_exprs(&m.on_create);
        self.set_exprs(&m.on_match);
    }

    fn foreach(&mut self, f: &'a ForeachClause) {
        self.expr(&f.expression);
        self.bound.insert(f.variable.clone());
        for b in &f.body {
            match b {
                ForeachBody::Set(s) => {
                    self.set_ops.extend(&s.ops);
                    self.set_exprs(&s.ops);
                }
                ForeachBody::Remove(r) => self.removes.extend(&r.items),
                ForeachBody::Delete(d) => self.delete(d),
                ForeachBody::Create(c) => self.pattern(Role::Create, &c.pattern),
                ForeachBody::Merge(m) => self.merge(m),
                ForeachBody::Foreach(f) => self.foreach(f),
            }
        }
    }

    fn set_exprs(&mut self, ops: &'a [SetOp]) {
        for op in ops {
            match op {
                SetOp::Property(i) => self.expr(&i.value),
                SetOp::Entity(i) => self.expr(&i.value),
                SetOp::Labels(_) => {}
            }
        }
    }

    fn expr(&mut self, e: &'a Expression) {
        match e {
            Expression::Property { .. }
            | Expression::Literal(_)
            | Expression::Variable(_)
            | Expression::PathVariable(_)
            | Expression::Parameter(_) => {}
            Expression::Binary { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            Expression::Unary { expr, .. } => self.expr(expr),
            Expression::Function { args, .. } => {
                for a in args {
                    self.expr(a);
                }
            }
            Expression::Case {
                operand,
                when_clauses,
                else_result,
            } => {
                if let Some(o) = operand {
                    self.expr(o);
                }
                for (w, t) in when_clauses {
                    self.expr(w);
                    self.expr(t);
                }
                if let Some(e) = else_result {
                    self.expr(e);
                }
            }
            Expression::Index { expr, index } => {
                self.expr(expr);
                self.expr(index);
            }
            Expression::ListSlice { expr, start, end } => {
                self.expr(expr);
                for x in start.iter().chain(end) {
                    self.expr(x);
                }
            }
            Expression::ExistsSubquery {
                pattern,
                where_clause,
                body,
                ..
            } => {
                self.pattern(Role::Read, pattern);
                if let Some(w) = where_clause {
                    self.expr(&w.predicate);
                }
                if let Some(b) = body {
                    self.query(b);
                }
            }
            Expression::ListComprehension {
                list_expr,
                filter,
                map_expr,
                ..
            } => {
                self.expr(list_expr);
                if let Some(f) = filter {
                    self.expr(f);
                }
                self.expr(map_expr);
            }
            Expression::PredicateFunction {
                list_expr,
                predicate,
                ..
            } => {
                self.expr(list_expr);
                self.expr(predicate);
            }
            Expression::Reduce {
                init,
                list_expr,
                expression,
                ..
            } => {
                self.expr(init);
                self.expr(list_expr);
                self.expr(expression);
            }
            Expression::PatternComprehension {
                pattern,
                filter,
                projection,
            } => {
                self.pattern(Role::Read, pattern);
                if let Some(f) = filter {
                    self.expr(f);
                }
                self.expr(projection);
            }
            Expression::ListExpr(items) => {
                for i in items {
                    self.expr(i);
                }
            }
            Expression::MapExpr(items) => {
                for (_, i) in items {
                    self.expr(i);
                }
            }
        }
    }
}

/// Label and type names as plain strings, as caveats hold them.
fn names<T: std::fmt::Display>(xs: &[T]) -> Vec<String> {
    xs.iter().map(ToString::to_string).collect()
}

/// What `q` needs a grant to allow.
pub fn requirements<'q>(q: &'q Query) -> Requirements {
    let mut w = Walk::default();
    w.query(q);

    // The labels (or types) each variable is declared with anywhere in the
    // statement. A variable is one entity across the statement, so every
    // label it is declared with is one it has.
    let mut var_labels: HashMap<&str, BTreeSet<String>> = HashMap::new();
    for (role, p) in &w.patterns {
        for path in &p.paths {
            if let Some(v) = &path.path_variable {
                w.bound.insert(v.clone());
            }
            let mut note = |v: &'q Option<String>, labels: Vec<String>, bind: bool| {
                if let Some(v) = v {
                    var_labels.entry(v.as_str()).or_default().extend(labels);
                    if bind {
                        w.bound.insert(v.clone());
                    }
                }
            };
            let read = *role != Role::Create;
            note(&path.start.variable, names(&path.start.labels), read);
            for s in &path.segments {
                note(&s.edge.variable, names(&s.edge.types), read);
                note(&s.node.variable, names(&s.node.labels), read);
            }
        }
    }
    let labels_of = |v: &str| var_labels.get(v).filter(|l| !l.is_empty()).cloned();

    let mut r = Requirements {
        is_write: q.is_write(),
        ..Default::default()
    };

    // A node pattern that only refers to a node the statement already has, as
    // `(a)` does in `MATCH (a:X) CREATE (a)-[:R]->(:Y)`.
    let is_reference = |n: &NodePattern| {
        n.labels.is_empty()
            && n.properties.as_ref().is_none_or(HashMap::is_empty)
            && n.property_exprs.as_ref().is_none_or(HashMap::is_empty)
            && n.variable
                .as_deref()
                .is_some_and(|v| w.bound.contains(v) || labels_of(v).is_some())
    };
    let effective = |n: &NodePattern| -> Option<BTreeSet<String>> {
        if !n.labels.is_empty() {
            return Some(names(&n.labels).into_iter().collect());
        }
        n.variable.as_deref().and_then(labels_of)
    };

    for (role, p) in &w.patterns {
        for path in &p.paths {
            let nodes: Vec<&NodePattern> = std::iter::once(&path.start)
                .chain(path.segments.iter().map(|s| &s.node))
                .collect();
            let edges: Vec<&EdgePattern> = path.segments.iter().map(|s| &s.edge).collect();
            if *role != Role::Create {
                r.reads = true;
                for n in &nodes {
                    match effective(n) {
                        Some(l) => r.read_nodes.push(l),
                        None => r.read_unconfined = true,
                    }
                }
                if edges.iter().any(|e| e.length.is_some()) {
                    r.read_unconfined = true;
                }
            }
            if *role != Role::Read {
                for n in &nodes {
                    if !is_reference(n) {
                        r.create_nodes.push(names(&n.labels).into_iter().collect());
                    }
                }
                for e in &edges {
                    let is_bound_ref = e.types.is_empty()
                        && e.variable.as_deref().is_some_and(|v| w.bound.contains(v));
                    if !is_bound_ref {
                        if e.types.is_empty() {
                            r.create_edges.insert(String::new());
                        }
                        r.create_edges.extend(names(&e.types));
                    }
                }
            }
        }
    }

    for op in &w.set_ops {
        match op {
            SetOp::Property(i) => {
                let t = labels_of(&i.variable);
                r.touched.push(t.clone());
                r.set_props.push((t, Some(i.property.clone())));
            }
            SetOp::Entity(i) => {
                let t = labels_of(&i.variable);
                r.touched.push(t.clone());
                r.set_props.push((t, None));
            }
            SetOp::Labels(i) => {
                r.touched.push(labels_of(&i.variable));
                r.set_labels.extend(names(&i.labels));
            }
        }
    }
    for item in &w.removes {
        match item {
            RemoveItem::Property { variable, property } => {
                let t = labels_of(variable);
                r.touched.push(t.clone());
                r.set_props.push((t, Some(property.clone())));
            }
            RemoveItem::Label { variable, label } => {
                r.touched.push(labels_of(variable));
                r.set_labels.insert(label.to_string());
            }
        }
    }
    for d in &w.deletes {
        r.delete = true;
        for e in &d.expressions {
            r.touched.push(match e {
                Expression::Variable(v) => labels_of(v),
                _ => None,
            });
        }
    }
    r.procedures = w.procedures;
    r.schema = w.schema;
    r.load = w.load;
    r
}

// ----------------------------------------------------------------------------
// Server side: the key, revocation and budgets.
// ----------------------------------------------------------------------------

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub queries: u64,
    pub mutations: u64,
}

/// Revoked block ids and per-block usage.
///
/// Revocations are kept in a file when one is configured, because a grant
/// revoked before a restart and still unexpired after it would otherwise come
/// back. Usage is in memory: a restart resets every budget.
#[derive(Default)]
pub struct GrantRegistry {
    revoked: RwLock<HashSet<String>>,
    usage: Mutex<HashMap<String, Usage>>,
    log: Option<PathBuf>,
}

impl std::fmt::Debug for GrantRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrantRegistry")
            .field("log", &self.log)
            .finish_non_exhaustive()
    }
}

/// Whether `id` has the form of a grant (block) id.
pub fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

impl GrantRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry that records revocations in `path`, loading any already
    /// there. A line that is not an id is an error, not a skipped line: a
    /// skipped line is a revocation that silently stopped applying.
    pub fn with_revocation_log(path: &Path) -> Result<Self, String> {
        let mut revoked = HashSet::new();
        match std::fs::read_to_string(path) {
            Ok(text) => {
                for (n, line) in text.lines().enumerate() {
                    let line = line.trim();
                    if line.is_empty() || line.starts_with('#') {
                        continue;
                    }
                    if !valid_id(line) {
                        return Err(format!("{}:{}: not a grant id", path.display(), n + 1));
                    }
                    revoked.insert(line.to_ascii_lowercase());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
        }
        Ok(Self {
            revoked: RwLock::new(revoked),
            usage: Mutex::default(),
            log: Some(path.to_path_buf()),
        })
    }

    /// Revoke the block `id` and every token holding it. Returns whether it
    /// was newly revoked. The file is written before the in-memory set, so a
    /// revocation that was reported is one that survives a restart.
    pub fn revoke(&self, id: &str) -> Result<bool, String> {
        let id = id.trim().to_ascii_lowercase();
        if !valid_id(&id) {
            return Err("a grant id is 32 hexadecimal characters".into());
        }
        if self.is_revoked(&id) {
            return Ok(false);
        }
        if let Some(path) = &self.log {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| format!("cannot open {}: {e}", path.display()))?;
            writeln!(f, "{id}")
                .and_then(|()| f.sync_data())
                .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        }
        Ok(self
            .revoked
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id))
    }

    pub fn is_revoked(&self, id: &str) -> bool {
        self.revoked
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(id)
    }

    pub fn usage(&self, id: &str) -> Usage {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .copied()
            .unwrap_or_default()
    }

    /// Count one statement against every block that sets a budget, or refuse it
    /// and count nothing. All-or-nothing under one lock, so two statements
    /// racing for a budget's last unit cannot both have it.
    fn charge(&self, blocks: &[VerifiedBlock], is_write: bool) -> Result<(), String> {
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        for b in blocks {
            let u = usage.get(&b.id).copied().unwrap_or_default();
            if b.caveats.max_queries.is_some_and(|m| u.queries >= m) {
                return Err(format!(
                    "grant {} has used its {} statements",
                    b.id, u.queries
                ));
            }
            if is_write && b.caveats.max_mutations.is_some_and(|m| u.mutations >= m) {
                return Err(format!(
                    "grant {} has used its {} writes",
                    b.id, u.mutations
                ));
            }
        }
        for b in blocks {
            if b.caveats.max_queries.is_none() && b.caveats.max_mutations.is_none() {
                continue;
            }
            let u = usage.entry(b.id.clone()).or_default();
            u.queries += 1;
            if is_write {
                u.mutations += 1;
            }
        }
        Ok(())
    }
}

/// The server's grant key and registry.
pub struct GrantAuthority {
    seed: [u8; 32],
    public: [u8; 32],
    registry: Arc<GrantRegistry>,
}

impl std::fmt::Debug for GrantAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrantAuthority")
            .field("public", &hex(&self.public))
            .finish_non_exhaustive()
    }
}

impl GrantAuthority {
    pub fn new(seed: [u8; 32], registry: GrantRegistry) -> Result<Self, String> {
        Ok(Self {
            public: public_key(&seed)?,
            seed,
            registry: Arc::new(registry),
        })
    }

    pub fn public_key(&self) -> [u8; 32] {
        self.public
    }

    pub fn registry(&self) -> &Arc<GrantRegistry> {
        &self.registry
    }

    /// Sign a new grant. The first block must say when it expires, which
    /// graphs it covers and what it allows, and must not already be expired.
    ///
    /// `issuer_tenant` is the tenant the minting credential is bound to, if
    /// any. A grant can only narrow its issuer, so it may name no other graph.
    pub fn mint(
        &self,
        issuer_tenant: Option<&str>,
        caveats: &Caveats,
    ) -> Result<MintedGrant, String> {
        caveats.check_root()?;
        if let (Some(t), Some(ts)) = (issuer_tenant, &caveats.tenants) {
            if let Some(other) = ts.iter().find(|x| *x != t) {
                return Err(format!(
                    "the issuing credential is bound to tenant '{t}' and cannot grant '{other}'"
                ));
            }
        }
        if caveats.exp.is_some_and(|e| e <= now_secs()) {
            return Err("`exp` is in the past".into());
        }
        let (block, next_seed, id) = sign_block(&self.seed, 0, &[], caveats)?;
        let token = encode(&WireToken {
            b: vec![block],
            p: hex(&next_seed),
        })?;
        Ok(MintedGrant { id, token })
    }

    /// Verify `token` and open a session for it. Expired or revoked grants are
    /// refused here as well as per statement, so `AUTH` with one fails.
    pub fn open(&self, token: &str) -> Result<GrantSession, String> {
        let blocks = verify(&self.public, token)?;
        let session = GrantSession {
            blocks,
            registry: Arc::clone(&self.registry),
        };
        session.live(now_secs())?;
        Ok(session)
    }
}

/// A verified grant, as held by an authenticated connection or request.
pub struct GrantSession {
    blocks: Vec<VerifiedBlock>,
    registry: Arc<GrantRegistry>,
}

/// Names the grant, never the token.
impl std::fmt::Debug for GrantSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrantSession")
            .field("ids", &self.ids())
            .finish()
    }
}

impl GrantSession {
    /// The block ids, first (the grant id) to last.
    pub fn ids(&self) -> Vec<&str> {
        self.blocks.iter().map(|b| b.id.as_str()).collect()
    }

    pub fn blocks(&self) -> &[VerifiedBlock] {
        &self.blocks
    }

    /// The name an audit entry records: the grant id, and the id of the
    /// attenuation that was presented if it was not the grant itself.
    pub fn subject(&self) -> String {
        let first = &self.blocks[0].id;
        match self.blocks.last() {
            Some(last) if self.blocks.len() > 1 => format!("grant:{first}/{}", last.id),
            _ => format!("grant:{first}"),
        }
    }

    /// Whether any block could allow a write. A grant that cannot write is
    /// given the Read role, so the coarse checks refuse its writes too.
    pub fn may_write(&self) -> bool {
        self.blocks.iter().all(|b| {
            b.caveats
                .ops
                .as_ref()
                .is_none_or(|ops| ops.iter().any(|o| !matches!(o, Op::Read)))
        })
    }

    fn live(&self, now: u64) -> Result<(), String> {
        for b in &self.blocks {
            if self.registry.is_revoked(&b.id) {
                return Err(format!("grant {} has been revoked", b.id));
            }
            if b.caveats.exp.is_some_and(|e| now >= e) {
                return Err(format!("grant {} has expired", b.id));
            }
            if b.caveats.nbf.is_some_and(|n| now < n) {
                return Err(format!("grant {} is not valid yet", b.id));
            }
        }
        Ok(())
    }

    /// Whether this grant may run `q` on `graph` now. Counts it against every
    /// budget if so; a refused statement counts against none.
    pub fn authorize(&self, graph: &str, q: &Query) -> Result<(), String> {
        self.authorize_at(graph, q, now_secs())
    }

    fn authorize_at(&self, graph: &str, q: &Query, now: u64) -> Result<(), String> {
        self.live(now)?;
        let r = requirements(q);
        for b in &self.blocks {
            b.caveats.permits(graph, &r)?;
        }
        self.registry.charge(&self.blocks, r.is_write)
    }
}

static AUTHORITY: OnceLock<Arc<GrantAuthority>> = OnceLock::new();

/// The authority the listener tests share: the slot is process-wide and can
/// be filled once, so every test that needs one gets this one.
#[cfg(test)]
pub(crate) fn test_authority() -> &'static Arc<GrantAuthority> {
    AUTHORITY.get_or_init(|| {
        Arc::new(GrantAuthority::new([42u8; 32], GrantRegistry::new()).expect("test key"))
    })
}

/// Make `authority` the one the listeners verify grants against. Set once at
/// start-up; a second call is refused rather than swapping keys under live
/// sessions.
pub fn install(authority: Arc<GrantAuthority>) -> Result<(), String> {
    AUTHORITY
        .set(authority)
        .map_err(|_| "a grant authority is already installed".to_string())
}

/// The installed authority, if grants are configured.
pub fn authority() -> Option<&'static Arc<GrantAuthority>> {
    AUTHORITY.get()
}

pub fn now_secs() -> u64 {
    crate::clock::SystemTime::now()
        .duration_since(crate::clock::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// ----------------------------------------------------------------------------
// Encoding.
// ----------------------------------------------------------------------------

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| s.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()))
        .collect()
}

const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64url_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |acc, (i, b)| acc | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(B64URL[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

fn b64url_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut acc: u32 = 0;
    let mut bits = 0u32;
    for b in s.bytes() {
        let v = B64URL.iter().position(|&c| c == b)? as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    // Leftover bits must be zero padding; anything else is a second encoding
    // of the same bytes.
    if bits >= 6 || acc & ((1 << bits) - 1) != 0 {
        return None;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: [u8; 32] = [7u8; 32];
    const FAR: u64 = 4_102_444_800; // 2100-01-01

    fn parse(q: &str) -> Query {
        crate::query::parser::parse_query(q).expect("parses")
    }

    fn authority() -> GrantAuthority {
        GrantAuthority::new(SEED, GrantRegistry::new()).unwrap()
    }

    fn finding_writer() -> Caveats {
        Caveats {
            exp: Some(FAR),
            tenants: Some(vec!["sec".into()]),
            ops: Some(vec![Op::CreateNode {
                labels: Some(vec!["Finding".into()]),
            }]),
            ..Default::default()
        }
    }

    fn session(a: &GrantAuthority, token: &str) -> GrantSession {
        a.open(token).expect("opens")
    }

    #[test]
    fn base64url_round_trips_every_length() {
        for n in 0..40u8 {
            let data: Vec<u8> = (0..n).map(|i| i.wrapping_mul(37)).collect();
            assert_eq!(
                b64url_decode(&b64url_encode(&data)).unwrap(),
                data,
                "length {n}"
            );
        }
        assert!(b64url_decode("A").is_none(), "a lone sextet is not a byte");
        assert!(
            b64url_decode("AB").is_none(),
            "non-zero padding bits are refused"
        );
        assert!(
            b64url_decode("a+b/").is_none(),
            "standard alphabet is not base64url"
        );
    }

    #[test]
    fn a_minted_grant_verifies_and_names_its_id() {
        let a = authority();
        let g = a.mint(None, &finding_writer()).unwrap();
        assert!(g.token.starts_with(TOKEN_PREFIX));
        let blocks = verify(&a.public_key(), &g.token).unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].id, g.id);
        assert_eq!(blocks[0].caveats, finding_writer());
        assert_eq!(session(&a, &g.token).subject(), format!("grant:{}", g.id));
    }

    #[test]
    fn mint_requires_exp_tenants_and_ops() {
        let a = authority();
        for c in [
            Caveats {
                exp: None,
                ..finding_writer()
            },
            Caveats {
                tenants: None,
                ..finding_writer()
            },
            Caveats {
                tenants: Some(vec![]),
                ..finding_writer()
            },
            Caveats {
                ops: None,
                ..finding_writer()
            },
            Caveats {
                exp: Some(1),
                ..finding_writer()
            },
        ] {
            assert!(a.mint(None, &c).is_err(), "{c:?} was minted");
        }
    }

    #[test]
    fn another_servers_key_does_not_verify() {
        let g = authority().mint(None, &finding_writer()).unwrap();
        let other = public_key(&[9u8; 32]).unwrap();
        assert!(verify(&other, &g.token).is_err());
    }

    #[test]
    fn tampering_with_any_caveat_fails_verification() {
        let a = authority();
        let g = a.mint(None, &finding_writer()).unwrap();
        let mut wire = decode(&g.token).unwrap();
        wire.b[0].c = wire.b[0].c.replace("Finding", "Person");
        let forged = encode(&wire).unwrap();
        let err = verify(&a.public_key(), &forged).unwrap_err();
        assert!(err.contains("does not verify"), "{err}");

        // The same for an attenuated block.
        let (t2, _) = attenuate(
            &g.token,
            &Caveats {
                max_queries: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let mut wire = decode(&t2).unwrap();
        wire.b[1].c = wire.b[1].c.replace("1", "1000");
        assert!(verify(&a.public_key(), &encode(&wire).unwrap()).is_err());
    }

    #[test]
    fn dropping_an_attenuation_fails_the_proof() {
        let a = authority();
        let g = a.mint(None, &finding_writer()).unwrap();
        let (narrow, _) = attenuate(
            &g.token,
            &Caveats {
                max_queries: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let mut wire = decode(&narrow).unwrap();
        wire.b.pop();
        let err = verify(&a.public_key(), &encode(&wire).unwrap()).unwrap_err();
        assert!(err.contains("proof"), "{err}");
    }

    #[test]
    fn splicing_a_block_from_another_grant_fails() {
        let a = authority();
        let g1 = a.mint(None, &finding_writer()).unwrap();
        let g2 = a
            .mint(
                None,
                &Caveats {
                    ops: Some(vec![Op::Read, Op::Delete]),
                    ..finding_writer()
                },
            )
            .unwrap();
        let (t1, _) = attenuate(&g1.token, &Caveats::default()).unwrap();
        let mut w1 = decode(&t1).unwrap();
        let w2 = decode(&g2.token).unwrap();
        // Put grant 2's root under grant 1's attenuation.
        w1.b[0] = WireBlock {
            c: w2.b[0].c.clone(),
            k: w2.b[0].k.clone(),
            s: w2.b[0].s.clone(),
        };
        assert!(verify(&a.public_key(), &encode(&w1).unwrap()).is_err());
    }

    #[test]
    fn an_unknown_caveat_makes_the_token_invalid() {
        let a = authority();
        // Signed correctly, but with a caveat this server does not know.
        let mut wire = decode(&a.mint(None, &finding_writer()).unwrap().token).unwrap();
        let text = r#"{"exp":4102444800,"tenants":["sec"],"ops":["read"],"max_llm_tokens":5}"#;
        let next_seed = [3u8; 32];
        let next_pub = public_key(&next_seed).unwrap();
        let sig = ed25519::sign(&SEED, &signed_message(0, &[], text.as_bytes(), &next_pub)).unwrap();
        wire.b[0] = WireBlock {
            c: text.into(),
            k: hex(&next_pub),
            s: hex(sig.as_ref()),
        };
        wire.p = hex(&next_seed);
        let err = verify(&a.public_key(), &encode(&wire).unwrap()).unwrap_err();
        assert!(err.contains("does not understand"), "{err}");
    }

    #[test]
    fn a_finding_writer_creates_findings_and_nothing_else() {
        let a = authority();
        let s = session(&a, &a.mint(None, &finding_writer()).unwrap().token);
        assert!(s
            .authorize("sec", &parse("CREATE (f:Finding {sev: 3})"))
            .is_ok());
        assert!(s
            .authorize("sec", &parse("CREATE (f:Finding) RETURN f"))
            .is_ok());

        for (q, why) in [
            ("MATCH (n) DETACH DELETE n", "reads"),
            ("MATCH (f:Finding) DELETE f", "reads"),
            ("CREATE (p:Person)", "creating"),
            ("CREATE (f:Finding:Admin)", "creating"),
            ("CREATE (x)", "creating"),
            ("MATCH (p:Person) SET p.name = 'x'", "reads"),
            ("CREATE (a:Finding)-[:LINKS]->(b:Finding)", "relationship"),
            ("CALL db.labels()", "CALL"),
            ("CREATE INDEX ON :Finding(sev)", "schema"),
        ] {
            let err = s.authorize("sec", &parse(q)).unwrap_err();
            assert!(err.contains(why), "{q}: {err}");
        }
        let err = s
            .authorize("other", &parse("CREATE (f:Finding)"))
            .unwrap_err();
        assert!(err.contains("does not cover graph"), "{err}");
    }

    #[test]
    fn set_property_is_bounded_by_label_and_key() {
        let a = authority();
        let c = Caveats {
            ops: Some(vec![
                Op::Read,
                Op::SetProperty {
                    labels: Some(vec!["Finding".into()]),
                    keys: Some(vec!["status".into()]),
                },
            ]),
            ..finding_writer()
        };
        let s = session(&a, &a.mint(None, &c).unwrap().token);
        assert!(s
            .authorize("sec", &parse("MATCH (f:Finding) SET f.status = 'closed'"))
            .is_ok());
        assert!(s
            .authorize("sec", &parse("MATCH (f:Finding) REMOVE f.status"))
            .is_ok());
        for q in [
            "MATCH (f:Finding) SET f.owner = 'x'",
            "MATCH (p:Person) SET p.status = 'x'",
            "MATCH (f:Finding) SET f = {status: 'x'}",
            "MATCH (f:Finding) WITH f AS g SET g.status = 'x'",
            "MATCH (f:Finding) SET f:Closed",
            "MATCH (f:Finding) DELETE f",
        ] {
            assert!(s.authorize("sec", &parse(q)).is_err(), "{q} was allowed");
        }
    }

    #[test]
    fn a_relationship_to_a_matched_node_creates_only_the_new_end() {
        let a = authority();
        let c = Caveats {
            ops: Some(vec![
                Op::Read,
                Op::CreateNode {
                    labels: Some(vec!["Finding".into()]),
                },
                Op::CreateEdge {
                    types: Some(vec!["ABOUT".into()]),
                },
            ]),
            ..finding_writer()
        };
        let s = session(&a, &a.mint(None, &c).unwrap().token);
        assert!(s
            .authorize(
                "sec",
                &parse("MATCH (h:Host {name: 'h1'}) CREATE (h)<-[:ABOUT]-(f:Finding)")
            )
            .is_ok());
        assert!(s
            .authorize(
                "sec",
                &parse("MATCH (h:Host) CREATE (h)-[:OWNS]->(f:Finding)")
            )
            .is_err());
    }

    #[test]
    fn label_bounds_refuse_reads_they_cannot_confine() {
        let a = authority();
        let c = Caveats {
            ops: Some(vec![Op::Read]),
            allow_labels: Some(vec!["Finding".into(), "Host".into()]),
            deny_labels: vec!["Secret".into()],
            ..finding_writer()
        };
        let s = session(&a, &a.mint(None, &c).unwrap().token);
        assert!(s
            .authorize(
                "sec",
                &parse("MATCH (f:Finding)-[:ABOUT]->(h:Host) RETURN f, h")
            )
            .is_ok());
        for q in [
            "MATCH (n) RETURN n",
            "MATCH (f:Finding)-[:ABOUT]->(x) RETURN x",
            "MATCH (f:Finding)-[*1..3]->(h:Host) RETURN h",
            "MATCH (p:Person) RETURN p",
            "MATCH (s:Secret:Finding) RETURN s",
            "MATCH (f:Finding) WHERE EXISTS { MATCH (f)--(:Person) } RETURN f",
            "MATCH (f:Finding) RETURN [(f)--(p:Person) | p.name]",
        ] {
            assert!(s.authorize("sec", &parse(q)).is_err(), "{q} was allowed");
        }
    }

    #[test]
    fn attenuation_only_narrows() {
        let a = authority();
        let wide = Caveats {
            ops: Some(vec![Op::Read, Op::CreateNode { labels: None }, Op::Delete]),
            ..finding_writer()
        };
        let g = a.mint(None, &wide).unwrap();
        let root = session(&a, &g.token);
        assert!(root
            .authorize("sec", &parse("MATCH (n:Finding) DELETE n"))
            .is_ok());

        let (narrow, narrow_id) = attenuate(
            &g.token,
            &Caveats {
                ops: Some(vec![Op::CreateNode {
                    labels: Some(vec!["Finding".into()]),
                }]),
                ..Default::default()
            },
        )
        .unwrap();
        let s = session(&a, &narrow);
        assert_eq!(s.ids(), vec![g.id.as_str(), narrow_id.as_str()]);
        assert!(s.authorize("sec", &parse("CREATE (:Finding)")).is_ok());
        assert!(s
            .authorize("sec", &parse("MATCH (n:Finding) DELETE n"))
            .is_err());

        // A block that tries to widen cannot: the root still applies.
        let (wider, _) = attenuate(
            &g.token,
            &Caveats {
                tenants: Some(vec!["sec".into(), "prod".into()]),
                ops: None,
                ..Default::default()
            },
        )
        .unwrap();
        let s = session(&a, &wider);
        assert!(s.authorize("prod", &parse("CREATE (:Finding)")).is_err());
    }

    #[test]
    fn a_read_only_grant_has_no_write_role() {
        let a = authority();
        let ro = Caveats {
            ops: Some(vec![Op::Read]),
            ..finding_writer()
        };
        assert!(!session(&a, &a.mint(None, &ro).unwrap().token).may_write());
        assert!(session(&a, &a.mint(None, &finding_writer()).unwrap().token).may_write());
        let (narrowed, _) = attenuate(
            &a.mint(None, &finding_writer()).unwrap().token,
            &Caveats {
                ops: Some(vec![Op::Read]),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!session(&a, &narrowed).may_write());
    }

    #[test]
    fn exceeding_max_mutations_refuses_the_next_write_and_not_reads() {
        let a = authority();
        let c = Caveats {
            ops: Some(vec![
                Op::Read,
                Op::CreateNode {
                    labels: Some(vec!["Finding".into()]),
                },
            ]),
            max_mutations: Some(2),
            ..finding_writer()
        };
        let g = a.mint(None, &c).unwrap();
        let s = session(&a, &g.token);
        let write = parse("CREATE (:Finding)");
        assert!(s.authorize("sec", &write).is_ok());
        assert!(s.authorize("sec", &write).is_ok());
        let err = s.authorize("sec", &write).unwrap_err();
        assert!(err.contains("writes"), "{err}");
        assert!(s
            .authorize("sec", &parse("MATCH (f:Finding) RETURN f"))
            .is_ok());
        assert_eq!(
            a.registry().usage(&g.id),
            Usage {
                queries: 3,
                mutations: 2
            }
        );
    }

    #[test]
    fn a_refused_statement_counts_against_no_budget() {
        let a = authority();
        let c = Caveats {
            max_queries: Some(1),
            ..finding_writer()
        };
        let g = a.mint(None, &c).unwrap();
        let s = session(&a, &g.token);
        assert!(s.authorize("sec", &parse("MATCH (n) DELETE n")).is_err());
        assert_eq!(a.registry().usage(&g.id), Usage::default());
        assert!(s.authorize("sec", &parse("CREATE (:Finding)")).is_ok());
        assert!(s.authorize("sec", &parse("CREATE (:Finding)")).is_err());
    }

    #[test]
    fn a_sub_agent_budget_is_its_own_and_counts_against_the_parent() {
        let a = authority();
        let g = a
            .mint(
                None,
                &Caveats {
                    max_queries: Some(3),
                    ..finding_writer()
                },
            )
            .unwrap();
        let (child, child_id) = attenuate(
            &g.token,
            &Caveats {
                max_queries: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let parent = session(&a, &g.token);
        let child = session(&a, &child);
        let q = parse("CREATE (:Finding)");
        assert!(child.authorize("sec", &q).is_ok());
        assert!(
            child.authorize("sec", &q).is_err(),
            "the child's own budget"
        );
        assert_eq!(a.registry().usage(&child_id).queries, 1);
        assert_eq!(
            a.registry().usage(&g.id).queries,
            1,
            "the parent was charged too"
        );
        assert!(parent.authorize("sec", &q).is_ok());
        assert!(parent.authorize("sec", &q).is_ok());
        assert!(parent.authorize("sec", &q).is_err());
    }

    #[test]
    fn revocation_refuses_the_next_statement_of_an_open_session() {
        let a = authority();
        let g = a.mint(None, &finding_writer()).unwrap();
        let (child, child_id) = attenuate(&g.token, &Caveats::default()).unwrap();
        let parent = session(&a, &g.token);
        let child = session(&a, &child);
        let q = parse("CREATE (:Finding)");

        assert!(a.registry().revoke(&child_id).unwrap());
        assert!(!a.registry().revoke(&child_id).unwrap(), "already revoked");
        assert!(child.authorize("sec", &q).unwrap_err().contains("revoked"));
        assert!(
            parent.authorize("sec", &q).is_ok(),
            "revoking a branch leaves the parent"
        );

        a.registry().revoke(&g.id).unwrap();
        assert!(parent.authorize("sec", &q).is_err());
        assert!(a.open(&g.token).is_err(), "AUTH with a revoked grant fails");
        assert!(a.registry().revoke("not-an-id").is_err());
    }

    #[test]
    fn revocations_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("revoked");
        let id = "0123456789abcdef0123456789abcdef";
        GrantRegistry::with_revocation_log(&path)
            .unwrap()
            .revoke(id)
            .unwrap();
        assert!(GrantRegistry::with_revocation_log(&path)
            .unwrap()
            .is_revoked(id));
        std::fs::write(&path, "garbage\n").unwrap();
        assert!(GrantRegistry::with_revocation_log(&path).is_err());
    }

    #[test]
    fn an_expired_grant_is_refused_per_statement() {
        let a = authority();
        let g = a
            .mint(
                None,
                &Caveats {
                    exp: Some(now_secs() + 60),
                    ..finding_writer()
                },
            )
            .unwrap();
        let s = session(&a, &g.token);
        let q = parse("CREATE (:Finding)");
        assert!(s.authorize_at("sec", &q, now_secs()).is_ok());
        let err = s.authorize_at("sec", &q, now_secs() + 61).unwrap_err();
        assert!(err.contains("expired"), "{err}");

        // A child may expire sooner than its parent, never later.
        let (child, _) = attenuate(
            &g.token,
            &Caveats {
                exp: Some(now_secs() + 10),
                ..Default::default()
            },
        )
        .unwrap();
        let child = session(&a, &child);
        assert!(child.authorize_at("sec", &q, now_secs() + 11).is_err());
    }

    #[test]
    fn a_branch_confined_grant_reads_but_does_not_write() {
        let a = authority();
        let c = Caveats {
            ops: Some(vec![Op::Read, Op::CreateNode { labels: None }]),
            mvcc_branch: Some("proposal-1".into()),
            ..finding_writer()
        };
        let s = session(&a, &a.mint(None, &c).unwrap().token);
        assert!(s
            .authorize("sec", &parse("MATCH (f:Finding) RETURN f"))
            .is_ok());
        let err = s.authorize("sec", &parse("CREATE (:Finding)")).unwrap_err();
        assert!(err.contains("branch"), "{err}");
    }

    #[test]
    fn requirements_see_writes_in_foreach_union_and_subqueries() {
        let r = requirements(&parse(
            "UNWIND [1,2] AS x FOREACH (i IN [x] | CREATE (:Finding {i: i}))",
        ));
        assert_eq!(
            r.create_nodes,
            vec![BTreeSet::from(["Finding".to_string()])]
        );
        let r = requirements(&parse(
            "MATCH (a:A) RETURN a UNION MATCH (b:B) RETURN b AS a",
        ));
        assert!(r.read_nodes.contains(&BTreeSet::from(["B".to_string()])));
        let r = requirements(&parse("MATCH (n:A) DETACH DELETE n"));
        assert!(r.delete && r.is_write);
        assert_eq!(r.touched, vec![Some(BTreeSet::from(["A".to_string()]))]);
        let r = requirements(&parse("MERGE (n:Finding {id: 1}) ON CREATE SET n.seen = 1"));
        assert!(r.reads);
        assert_eq!(r.create_nodes.len(), 1);
        assert_eq!(
            r.set_props,
            vec![(
                Some(BTreeSet::from(["Finding".to_string()])),
                Some("seen".to_string())
            )]
        );
    }

    #[test]
    fn caveats_parse_the_documented_json() {
        let c: Caveats = serde_json::from_str(
            r#"{"exp": 1, "tenants": ["sec"],
                "ops": ["read", {"create_node": {"labels": ["Finding"]}},
                        {"set_property": {"labels": ["Finding"], "keys": ["status"]}},
                        {"call_procedure": {"names": ["db.labels"]}}, "delete"],
                "deny_labels": ["Secret"], "max_mutations": 5}"#,
        )
        .unwrap();
        assert_eq!(c.ops.as_ref().unwrap().len(), 5);
        assert!(serde_json::from_str::<Caveats>(r#"{"ops": ["drop_everything"]}"#).is_err());
        assert!(
            serde_json::from_str::<Caveats>(r#"{"ops": [{"create_node": {"lables": []}}]}"#)
                .is_err()
        );
    }

    #[test]
    fn debug_never_prints_the_token_or_the_key() {
        let a = authority();
        let g = a.mint(None, &finding_writer()).unwrap();
        let s = format!("{:?} {:?}", session(&a, &g.token), a);
        assert!(!s.contains(&g.token[4..20]));
        assert!(!s.contains(&hex(&SEED)));
    }

    #[test]
    fn a_grant_is_refused_before_its_not_before_time() {
        let a = authority();
        let start = now_secs() + 60;
        let g = a
            .mint(
                None,
                &Caveats {
                    nbf: Some(start),
                    ..finding_writer()
                },
            )
            .unwrap();
        // Verifies, but may not be used yet.
        assert!(verify(&a.public_key(), &g.token).is_ok());
        let err = a.open(&g.token).unwrap_err();
        assert!(err.contains("not valid yet"), "{err}");
        let s = GrantSession {
            blocks: verify(&a.public_key(), &g.token).unwrap(),
            registry: Arc::clone(a.registry()),
        };
        let q = parse("CREATE (:Finding)");
        assert!(s.authorize_at("sec", &q, start - 1).is_err());
        assert!(s.authorize_at("sec", &q, start).is_ok());
    }

    #[test]
    fn a_tenant_bound_issuer_cannot_grant_another_tenant() {
        let a = authority();
        assert!(a.mint(Some("sec"), &finding_writer()).is_ok());
        let err = a
            .mint(
                Some("sec"),
                &Caveats {
                    tenants: Some(vec!["sec".into(), "prod".into()]),
                    ..finding_writer()
                },
            )
            .unwrap_err();
        assert!(err.contains("'prod'"), "{err}");
        assert!(a.mint(Some("prod"), &finding_writer()).is_err());
    }

    #[test]
    fn a_write_the_walk_cannot_name_is_refused() {
        let c = Caveats {
            ops: Some(vec![Op::Read, Op::Delete, Op::Schema]),
            ..finding_writer()
        };
        let unseen = Requirements {
            is_write: true,
            ..Default::default()
        };
        let err = c.permits("sec", &unseen).unwrap_err();
        assert!(err.contains("cannot tell"), "{err}");
        let seen = Requirements {
            is_write: true,
            delete: true,
            ..Default::default()
        };
        assert!(c.permits("sec", &seen).is_ok());
    }
}
