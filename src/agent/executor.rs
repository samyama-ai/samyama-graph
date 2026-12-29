//! Plan executor — runs a `ToolPlan` against registered `Tool`s, writing
//! one `(:AgentQuestion)-[:USED_TOOL]->(:AgentTool)` edge per call with timing and
//! cost telemetry. The same Question node is reused across runs sharing
//! the same prompt (qid = sha256(prompt) prefix).
//!
//! The telemetry is written through [`PersistedWriter`], under the tenant the
//! executor was built for, as one transaction per run (#2241). It used to be
//! written straight into the `GraphStore`, which never reached disk on its own
//! and could be saved later by an unrelated write, under that write's tenant.

use super::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
use crate::agent::planner::{PlanRunResult, ToolCall, ToolCallRecord, ToolPlan};
use crate::agent::{AgentError, AgentResult, Tool};
use crate::graph::{GraphStore, Label, NodeId, PropertyMap, PropertyValue};
use crate::persistence::PersistedWriter;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

/// Owns the registered tools + a writer for telemetry.
pub struct PlanExecutor {
    tools: HashMap<String, Arc<dyn Tool>>,
    writer: PersistedWriter,
    /// Whose telemetry this is: the tenant its rows persist under.
    tenant: String,
}

impl PlanExecutor {
    pub fn new(
        tools: HashMap<String, Arc<dyn Tool>>,
        writer: PersistedWriter,
        tenant: impl Into<String>,
    ) -> Self {
        Self { tools, writer, tenant: tenant.into() }
    }

    /// Stable identifier for a question — sha256 prefix, hex-encoded.
    pub fn question_id(prompt: &str) -> String {
        let digest = Sha256::digest(prompt.as_bytes());
        hex_prefix(&digest, 16)
    }

    /// Execute a plan. Each parallel group runs concurrently; groups
    /// run sequentially. After execution, telemetry edges are written
    /// in plan order as one persisted write; if that write does not reach
    /// disk, the run is reported as an error.
    pub async fn execute(
        &self,
        prompt: &str,
        plan: &ToolPlan,
    ) -> AgentResult<PlanRunResult> {
        self.execute_traced(prompt, plan).await.map(|(result, _)| result)
    }

    /// [`Self::execute`], also returning the run's trace id: the id its
    /// `USED_TOOL` edges carry, by which [`Self::record_outcome`] finds them
    /// when the answer is judged (#2131).
    pub async fn execute_traced(
        &self,
        prompt: &str,
        plan: &ToolPlan,
    ) -> AgentResult<(PlanRunResult, String)> {
        let qid = Self::question_id(prompt);
        let trace_id = uuid::Uuid::new_v4().simple().to_string();
        let groups = plan.parallel_groups();
        let mut records: Vec<Option<ToolCallRecord>> = vec![None; plan.calls.len()];

        let t0 = Instant::now();
        for group in &groups {
            // Run group concurrently. Each future returns (idx, ToolCallRecord).
            let mut futures = Vec::with_capacity(group.len());
            for &idx in group {
                let call = plan.calls[idx].clone();
                let tool = self.tools.get(&call.tool).cloned();
                futures.push(async move {
                    let rec = run_one(idx, call, tool).await;
                    (idx, rec)
                });
            }
            let results = futures::future::join_all(futures).await;
            for (idx, rec) in results {
                records[idx] = Some(rec);
            }
        }
        let total_latency_ms = t0.elapsed().as_millis() as u64;

        let records: Vec<ToolCallRecord> = records
            .into_iter()
            .map(|r| r.expect("every slot populated by join_all"))
            .collect();
        let total_token_cost: u64 = records.iter().map(|r| r.token_cost).sum();

        // One write for the whole run: it persists, or rolls back, as a unit.
        let now_ms = chrono::Utc::now().timestamp_millis();
        let tenant = self.tenant.as_str();
        self.writer
            .write(tenant, |store| write_telemetry(store, tenant, &qid, &trace_id, prompt, &records, now_ms))
            .await
            .map_err(|e| AgentError::ExecutionError(format!("telemetry was not recorded: {e}")))?;

        Ok((
            PlanRunResult {
                question_id: qid,
                records,
                total_latency_ms,
                total_token_cost,
            },
            trace_id,
        ))
    }

    /// Write a judged run's verified reward onto its telemetry, as one
    /// persisted write under the executor's tenant (#2131). See
    /// [`crate::agent::optimizer`].
    pub async fn record_outcome(
        &self,
        outcome: &crate::agent::optimizer::Outcome,
    ) -> AgentResult<crate::agent::optimizer::OutcomeRecorded> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        self.writer
            .write(&self.tenant, |store| crate::agent::optimizer::record_outcome_in(store, outcome, now_ms))
            .await
            .map_err(|e| AgentError::ExecutionError(format!("outcome was not recorded: {e}")))
    }
}

async fn run_one(
    _idx: usize,
    call: ToolCall,
    tool: Option<Arc<dyn Tool>>,
) -> ToolCallRecord {
    let started = Instant::now();
    let args = call.args.clone();
    let (result, error, hit_rate) = match tool {
        None => (
            None,
            Some(format!("tool '{}' not registered", call.tool)),
            0.0,
        ),
        Some(t) => match t.execute(args.clone()).await {
            Ok(v) => {
                let h = score_hit_rate(&v);
                (Some(v), None, h)
            }
            Err(e) => (None, Some(e.to_string()), 0.0),
        },
    };
    let latency_ms = started.elapsed().as_millis() as u64;
    let token_cost = estimate_tokens(&args, result.as_ref());
    ToolCallRecord {
        tool: call.tool,
        args,
        latency_ms,
        token_cost,
        hit_rate,
        result,
        error,
    }
}

/// Heuristic 0..1 score: 1.0 for non-empty Ok, 0.5 for empty Ok, 0.0 for
/// errors. A guess made when the call returns; once the run's answer is
/// judged, [`PlanExecutor::record_outcome`] writes the verified reward
/// beside it, and `optimizer::learned_hit_rate` ranks tools by that (#2131).
fn score_hit_rate(v: &serde_json::Value) -> f64 {
    use serde_json::Value;
    match v {
        Value::Null => 0.0,
        Value::Bool(_) | Value::Number(_) => 1.0,
        Value::String(s) => if s.is_empty() { 0.5 } else { 1.0 },
        Value::Array(a) => if a.is_empty() { 0.5 } else { 1.0 },
        Value::Object(o) => {
            // Common shape: {"records": [...], ...} — empty records = miss.
            if let Some(Value::Array(records)) = o.get("records") {
                return if records.is_empty() { 0.5 } else { 1.0 };
            }
            if o.is_empty() { 0.5 } else { 1.0 }
        }
    }
}

/// Coarse byte→token estimate (4 bytes/token is industry rule of thumb
/// for English text; close enough for telemetry).
fn estimate_tokens(args: &serde_json::Value, result: Option<&serde_json::Value>) -> u64 {
    let mut bytes = serde_json::to_vec(args).map(|v| v.len()).unwrap_or(0);
    if let Some(r) = result {
        bytes += serde_json::to_vec(r).map(|v| v.len()).unwrap_or(0);
    }
    ((bytes as f64) / 4.0).ceil() as u64
}

/// The rows one run adds. Runs inside [`PersistedWriter::write`], so it uses
/// only journalled writes and admits each node before creating it. Also how
/// an external agent's trace is recorded (`agent.memory.ingest_trace`,
/// #2133), so its telemetry has the shape the engine's own runs have.
pub(crate) fn write_telemetry(
    store: &mut GraphStore,
    tenant: &str,
    qid: &str,
    trace_id: &str,
    prompt: &str,
    records: &[ToolCallRecord],
    now_ms: i64,
) -> Result<(), String> {
    // Find-or-create the question's node by qid. `AgentQuestion`, not
    // `Question`: a domain graph has questions of its own, and telemetry is
    // agent memory, which export and publishing must tell apart (#2242).
    let q_node = match find_node_by_property(store, AGENT_QUESTION, "qid", qid) {
        Some(nid) => nid,
        None => create_node(
            store,
            tenant,
            AGENT_QUESTION,
            &[("qid", qid), ("text", prompt)],
        )?,
    };

    // Find-or-create one tool node per distinct tool referenced.
    let mut tool_nodes: HashMap<String, NodeId> = HashMap::new();
    for rec in records {
        if tool_nodes.contains_key(&rec.tool) { continue; }
        let nid = match find_node_by_property(store, AGENT_TOOL, "tid", &rec.tool) {
            Some(nid) => nid,
            None => create_node(store, tenant, AGENT_TOOL, &[("tid", rec.tool.as_str())])?,
        };
        tool_nodes.insert(rec.tool.clone(), nid);
    }

    // Append one USED_TOOL edge per call, in plan order.
    for (slot, rec) in records.iter().enumerate() {
        let tnode = tool_nodes[&rec.tool];
        let mut props = PropertyMap::new();
        props.insert("latency_ms".into(), PropertyValue::Integer(rec.latency_ms as i64));
        props.insert("token_cost".into(), PropertyValue::Integer(rec.token_cost as i64));
        props.insert("hit_rate".into(), PropertyValue::Float(rec.hit_rate));
        props.insert("slot".into(), PropertyValue::Integer(slot as i64));
        props.insert("ts_ms".into(), PropertyValue::Integer(now_ms));
        // Which run this call belongs to, for the outcome (#2131).
        props.insert(crate::agent::optimizer::TRACE_ID.into(), PropertyValue::String(trace_id.to_string()));
        if let Some(err) = &rec.error {
            props.insert("error".into(), PropertyValue::String(err.clone()));
        }
        store
            .create_edge_with_properties(q_node, tnode, "USED_TOOL", props)
            .map_err(|e| format!("create_edge: {e}"))?;
    }

    Ok(())
}

/// A node with string properties, admitted against the tenant's quota first:
/// `create_node*` cannot refuse, so the check is the caller's.
fn create_node(
    store: &mut GraphStore,
    tenant: &str,
    label: &str,
    properties: &[(&str, &str)],
) -> Result<NodeId, String> {
    store.admit_node().map_err(|e| format!("create_node: {e}"))?;
    let properties: PropertyMap = properties
        .iter()
        .map(|(k, v)| (k.to_string(), PropertyValue::String(v.to_string())))
        .collect();
    store
        .try_create_node_with_properties(tenant, vec![Label::new(label)], properties)
        .map_err(|e| format!("create_node: {e}"))
}

fn find_node_by_property(
    store: &GraphStore,
    label: &str,
    key: &str,
    value: &str,
) -> Option<NodeId> {
    let lbl = Label::new(label);
    for node in store.get_nodes_by_label(&lbl) {
        if let Some(PropertyValue::String(s)) = store.node_property(node.id, key) {
            if s == value { return Some(node.id); }
        }
    }
    None
}

fn hex_prefix(bytes: &[u8], n_chars: usize) -> String {
    let mut s = String::with_capacity(n_chars);
    for b in bytes {
        if s.len() >= n_chars { break; }
        s.push_str(&format!("{:02x}", b));
    }
    s.truncate(n_chars);
    s
}

// ── Subgraph-Inclusion Lattice & Deterministic Termination Guard (#2588) ────

/// Verified evidence accumulated across multi-step agentic graph querying,
/// ordered by component-wise subset inclusion `(V_t, E_t, F_t)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubgraphCoverage {
    /// Verified `NodeId` values witnessed in tool responses.
    pub nodes: BTreeSet<u64>,
    /// Verified `EdgeId` values witnessed in tool responses.
    pub edges: BTreeSet<u64>,
    /// Verified canonical scalar/row facts witnessed when projections return
    /// properties without raw `node_id`/`edge_id` envelopes.
    pub facts: BTreeSet<String>,
}

impl SubgraphCoverage {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Total number of verified elements `|V| + |E| + |F|`.
    pub fn cardinality(&self) -> usize {
        self.nodes.len() + self.edges.len() + self.facts.len()
    }

    /// Lattice partial order `other <= self` (`V_other <= V_self && E_other <= E_self && F_other <= F_self`).
    pub fn includes(&self, other: &Self) -> bool {
        other.nodes.is_subset(&self.nodes)
            && other.edges.is_subset(&self.edges)
            && other.facts.is_subset(&self.facts)
    }

    /// Strict lattice progression `prev < self`.
    pub fn strictly_expands(&self, prev: &Self) -> bool {
        self.includes(prev) && self.cardinality() > prev.cardinality()
    }

    /// Least upper bound (join) `(V_a U V_b, E_a U E_b, F_a U F_b)`.
    pub fn join(&self, other: &Self) -> Self {
        Self {
            nodes: self.nodes.union(&other.nodes).copied().collect(),
            edges: self.edges.union(&other.edges).copied().collect(),
            facts: self.facts.union(&other.facts).cloned().collect(),
        }
    }

    /// Extract verified node IDs, edge IDs, path elements, and canonical row
    /// facts from a structured tool output payload.
    pub fn from_tool_value(value: &serde_json::Value) -> Self {
        let mut cov = Self::empty();
        Self::collect_json(value, &mut cov, true);
        cov
    }

    fn collect_json(v: &serde_json::Value, cov: &mut Self, top_level: bool) {
        use serde_json::Value;
        match v {
            Value::Object(map) => {
                if let Some(nid) = map.get("node_id").and_then(Value::as_u64) {
                    cov.nodes.insert(nid);
                }
                if let Some(eid) = map.get("edge_id").and_then(Value::as_u64) {
                    cov.edges.insert(eid);
                }
                if let Some(Value::Array(ns)) = map.get("nodes") {
                    for n in ns {
                        if let Some(nid) = n.as_u64() {
                            cov.nodes.insert(nid);
                        } else {
                            Self::collect_json(n, cov, false);
                        }
                    }
                }
                if let Some(Value::Array(es)) = map.get("edges") {
                    for e in es {
                        if let Some(eid) = e.as_u64() {
                            cov.edges.insert(eid);
                        } else {
                            Self::collect_json(e, cov, false);
                        }
                    }
                }
                if top_level {
                    if let Some(Value::Array(records)) = map.get("records") {
                        for row in records {
                            let before = cov.nodes.len() + cov.edges.len();
                            Self::collect_json(row, cov, false);
                            let after = cov.nodes.len() + cov.edges.len();
                            // If a row projected pure scalar properties (no node_id/edge_id)
                            // and is non-null, record its canonical JSON serialization as a fact.
                            if after == before && !row_is_all_null(row) {
                                if let Ok(canon) = serde_json::to_string(row) {
                                    cov.facts.insert(canon);
                                }
                            }
                        }
                        return;
                    }
                }
                for (k, child) in map {
                    if k != "node_id"
                        && k != "edge_id"
                        && k != "nodes"
                        && k != "edges"
                        && k != "headers"
                        && k != "repair_witness"
                    {
                        Self::collect_json(child, cov, false);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    Self::collect_json(item, cov, false);
                }
            }
            _ => {}
        }
    }
}

fn row_is_all_null(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Null => true,
        serde_json::Value::Array(a) => a.is_empty() || a.iter().all(row_is_all_null),
        _ => false,
    }
}

/// Violation logged when an agent step proposes an evidence state that retracts
/// previously verified nodes, edges, or facts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonotonicityViolation {
    pub step: usize,
    pub missing_nodes: Vec<u64>,
    pub missing_edges: Vec<u64>,
    pub missing_facts: Vec<String>,
}

/// Configuration for bounded, monotonic multi-step agentic execution (#2588).
#[derive(Clone, Copy, Debug)]
pub struct MonotonicLoopConfig {
    /// Safety upper bound on iterations (`0` runs nothing and ends as `MaxStepsReached`).
    pub max_steps: usize,
    /// Decidable maximum number of sub-queries / tool calls allowed in a single step.
    pub max_step_fanout: usize,
    /// When `true`, any proposal that retracts previously verified bindings halts
    /// immediately with [`TerminationReason::MonotonicityViolation`]; when `false`,
    /// the violation is logged, the retraction is ignored, and the step's tool
    /// results are checked for strict expansion.
    pub halt_on_violation: bool,
}

impl Default for MonotonicLoopConfig {
    fn default() -> Self {
        Self {
            max_steps: 12,
            max_step_fanout: 4,
            halt_on_violation: true,
        }
    }
}

/// Why a monotonic multi-step agentic loop halted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum TerminationReason {
    /// Agent marked the task complete after monotonic progression.
    GoalSatisfied,
    /// Every tool call of the step answered and none added a verified element
    /// (`\perp` fixed point).
    LatticeFixedPointBottom,
    /// The step added nothing, but `failed` of its `requested` tool calls
    /// returned an error, so whether more evidence exists is unknown.
    ToolCallsFailed {
        failed: usize,
        requested: usize,
    },
    /// Step attempted to discard previously verified subgraph bindings.
    MonotonicityViolation,
    /// Step requested more sub-queries than `max_step_fanout` permits.
    StepFanoutExceeded {
        requested: usize,
        max_fanout: usize,
    },
    /// Reached `max_steps` while strictly expanding on every step.
    MaxStepsReached,
}

/// Formal completeness and monotonicity certificate emitted on loop termination.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatticeCompletenessAnnotation {
    pub steps_executed: usize,
    pub verified_node_count: usize,
    pub verified_edge_count: usize,
    pub verified_fact_count: usize,
    /// `true` when termination occurred at `\perp` because no new verified
    /// evidence could be added (`LatticeFixedPointBottom`).
    pub terminated_at_bottom: bool,
    /// `true` when `coverage_0 < coverage_1 < ... < coverage_k` held across all
    /// accepted transitions.
    pub monotonic_chain_verified: bool,
    pub violations: Vec<MonotonicityViolation>,
}

/// One step proposed by an iterative agent controller.
#[derive(Clone, Debug)]
pub struct MonotonicStepProposal {
    /// Sub-queries / tool calls to run in this step (subject to `max_step_fanout`).
    pub calls: Vec<ToolCall>,
    /// Optional agent-proposed evidence state; checked for superset inclusion
    /// against accumulated verified coverage. It is never added to that
    /// coverage: only tool results are.
    pub proposed_coverage: Option<SubgraphCoverage>,
    /// Set `true` when the controller already has sufficient verified evidence.
    pub done: bool,
}

/// Full outcome of a monotonic multi-step agentic run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MonotonicLoopOutcome {
    pub question_id: String,
    pub termination: TerminationReason,
    pub annotation: LatticeCompletenessAnnotation,
    pub coverage: SubgraphCoverage,
    /// Coverage cardinality after each accepted step (`strictly increasing`).
    pub step_cardinalities: Vec<usize>,
    pub records: Vec<ToolCallRecord>,
    pub total_latency_ms: u64,
    pub total_token_cost: u64,
}

/// Check whether `proposed` preserves every verified binding in `previous`,
/// returning a structured [`MonotonicityViolation`] if any element was dropped.
pub fn detect_monotonicity_violation(
    step: usize,
    previous: &SubgraphCoverage,
    proposed: &SubgraphCoverage,
) -> Option<MonotonicityViolation> {
    if proposed.includes(previous) {
        return None;
    }
    Some(MonotonicityViolation {
        step,
        missing_nodes: previous.nodes.difference(&proposed.nodes).copied().collect(),
        missing_edges: previous.edges.difference(&proposed.edges).copied().collect(),
        missing_facts: previous.facts.difference(&proposed.facts).cloned().collect(),
    })
}

impl PlanExecutor {
    /// Execute a static [`ToolPlan`] while enforcing a strict per-group fan-out
    /// ceiling (`max_step_fanout`). Any parallel group exceeding `max_step_fanout`
    /// is refused before execution (#2588).
    pub async fn execute_with_fanout_bound(
        &self,
        prompt: &str,
        plan: &ToolPlan,
        max_step_fanout: usize,
    ) -> AgentResult<PlanRunResult> {
        if max_step_fanout == 0 {
            return Err(AgentError::ConfigError(
                "max_step_fanout must be >= 1".to_string(),
            ));
        }
        for (group_idx, group) in plan.parallel_groups().iter().enumerate() {
            if group.len() > max_step_fanout {
                return Err(AgentError::ExecutionError(format!(
                    "parallel step group #{group_idx} fan-out {} exceeds max_step_fanout {max_step_fanout}",
                    group.len()
                )));
            }
        }
        self.execute(prompt, plan).await
    }

    /// Execute an iterative multi-step agent loop over the subgraph-inclusion
    /// lattice `(V_t, E_t, F_t)` (#2588):
    ///
    /// 1. Enforces `proposal.calls.len() <= config.max_step_fanout` per step.
    /// 2. Detects and logs any non-monotonic retraction in `proposal.proposed_coverage`.
    /// 3. Requires every step to **strictly expand** verified subgraph coverage
    ///    (`|C_t| > |C_{t-1}|` with `C_{t-1} <= C_t`), terminating deterministically
    ///    at `\perp` ([`TerminationReason::LatticeFixedPointBottom`]) as soon as a
    ///    step adds no new verified evidence. If a tool call of that step failed,
    ///    the reason is [`TerminationReason::ToolCallsFailed`] instead.
    pub async fn execute_monotonic_loop<F, Fut>(
        &self,
        prompt: &str,
        config: &MonotonicLoopConfig,
        mut next_step: F,
    ) -> AgentResult<MonotonicLoopOutcome>
    where
        F: FnMut(usize, &SubgraphCoverage, &[ToolCallRecord]) -> Fut,
        Fut: Future<Output = AgentResult<MonotonicStepProposal>>,
    {
        if config.max_step_fanout == 0 {
            return Err(AgentError::ConfigError(
                "MonotonicLoopConfig::max_step_fanout must be >= 1".to_string(),
            ));
        }

        let qid = Self::question_id(prompt);
        // Its own trace id, as the plan-run path makes one at the top of
        // `run`: `write_telemetry` stamps it on every row the run writes, and
        // two runs of the same prompt must not share one.
        let trace_id = uuid::Uuid::new_v4().simple().to_string();
        let t0 = Instant::now();
        let mut coverage = SubgraphCoverage::empty();
        let mut all_records: Vec<ToolCallRecord> = Vec::new();
        let mut violations: Vec<MonotonicityViolation> = Vec::new();
        let mut step_cardinalities: Vec<usize> = Vec::new();
        let mut steps_executed = 0usize;
        let mut termination = TerminationReason::MaxStepsReached;

        for step in 1..=config.max_steps {
            let proposal = next_step(step, &coverage, &all_records).await?;

            if let Some(ref proposed_cov) = proposal.proposed_coverage {
                if let Some(v) = detect_monotonicity_violation(step, &coverage, proposed_cov) {
                    tracing::warn!(
                        step = v.step,
                        missing_nodes = ?v.missing_nodes,
                        missing_edges = ?v.missing_edges,
                        missing_facts = v.missing_facts.len(),
                        "agent step violated subgraph-inclusion monotonicity"
                    );
                    violations.push(v);
                    if config.halt_on_violation {
                        termination = TerminationReason::MonotonicityViolation;
                        break;
                    }
                }
            }

            if proposal.done {
                termination = TerminationReason::GoalSatisfied;
                break;
            }

            if proposal.calls.len() > config.max_step_fanout {
                termination = TerminationReason::StepFanoutExceeded {
                    requested: proposal.calls.len(),
                    max_fanout: config.max_step_fanout,
                };
                break;
            }

            if proposal.calls.is_empty() {
                termination = TerminationReason::LatticeFixedPointBottom;
                break;
            }

            // Execute this step's bounded fan-out concurrently.
            let mut futures = Vec::with_capacity(proposal.calls.len());
            for (idx, call) in proposal.calls.into_iter().enumerate() {
                let tool = self.tools.get(&call.tool).cloned();
                futures.push(async move { run_one(idx, call, tool).await });
            }
            let step_records = futures::future::join_all(futures).await;
            steps_executed += 1;

            let mut step_delta = SubgraphCoverage::empty();
            let requested = step_records.len();
            let failed = step_records.iter().filter(|r| r.error.is_some()).count();
            for rec in &step_records {
                if let Some(ref val) = rec.result {
                    step_delta = step_delta.join(&SubgraphCoverage::from_tool_value(val));
                }
            }
            all_records.extend(step_records);

            let candidate_next = coverage.join(&step_delta);

            if !candidate_next.strictly_expands(&coverage) {
                termination = if failed > 0 {
                    TerminationReason::ToolCallsFailed { failed, requested }
                } else {
                    TerminationReason::LatticeFixedPointBottom
                };
                break;
            }

            coverage = candidate_next;
            step_cardinalities.push(coverage.cardinality());
        }

        let total_latency_ms = t0.elapsed().as_millis() as u64;
        let total_token_cost: u64 = all_records.iter().map(|r| r.token_cost).sum();

        if !all_records.is_empty() {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let tenant = self.tenant.as_str();
            // One loop is one run: a fresh trace id, as `execute` gives its own.
            let trace_id = uuid::Uuid::new_v4().simple().to_string();
            self.writer
                .write(tenant, |store| {
                    write_telemetry(store, tenant, &qid, &trace_id, prompt, &all_records, now_ms)
                })
                .await
                .map_err(|e| {
                    AgentError::ExecutionError(format!("telemetry was not recorded: {e}"))
                })?;
        }

        let monotonic_chain_verified =
            step_cardinalities.windows(2).all(|w| w[0] < w[1]);
        let terminated_at_bottom =
            matches!(termination, TerminationReason::LatticeFixedPointBottom);

        let annotation = LatticeCompletenessAnnotation {
            steps_executed,
            verified_node_count: coverage.nodes.len(),
            verified_edge_count: coverage.edges.len(),
            verified_fact_count: coverage.facts.len(),
            terminated_at_bottom,
            monotonic_chain_verified,
            violations,
        };

        Ok(MonotonicLoopOutcome {
            question_id: qid,
            termination,
            annotation,
            coverage,
            step_cardinalities,
            records: all_records,
            total_latency_ms,
            total_token_cost,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::RwLock;

    #[test]
    fn question_id_is_stable() {
        let a = PlanExecutor::question_id("hello");
        let b = PlanExecutor::question_id("hello");
        assert_eq!(a, b);
        assert_ne!(a, PlanExecutor::question_id("world"));
        assert_eq!(a.len(), 16);
    }

    #[test]
    fn hit_rate_heuristic_distinguishes_outcomes() {
        assert_eq!(score_hit_rate(&json!(null)), 0.0);
        assert_eq!(score_hit_rate(&json!([])), 0.5);
        assert_eq!(score_hit_rate(&json!([1, 2, 3])), 1.0);
        assert_eq!(score_hit_rate(&json!({"records": []})), 0.5);
        assert_eq!(score_hit_rate(&json!({"records": [["x"]]})), 1.0);
    }

    #[test]
    fn token_estimate_is_proportional_to_payload() {
        let small = estimate_tokens(&json!({"q": "x"}), Some(&json!("y")));
        let large = estimate_tokens(
            &json!({"q": "x".repeat(400)}),
            Some(&json!("y".repeat(400))),
        );
        assert!(large > small * 10, "expected large>>small, got {small} vs {large}");
    }

    #[test]
    fn hit_rate_scores_scalars_strings_and_plain_objects() {
        assert_eq!(score_hit_rate(&json!(true)), 1.0);
        assert_eq!(score_hit_rate(&json!(0)), 1.0);
        assert_eq!(score_hit_rate(&json!("")), 0.5);
        assert_eq!(score_hit_rate(&json!("x")), 1.0);
        assert_eq!(score_hit_rate(&json!({})), 0.5);
        assert_eq!(score_hit_rate(&json!({"a": 1})), 1.0);
        // A non-array `records` field is not the records shape.
        assert_eq!(score_hit_rate(&json!({"records": 3})), 1.0);
    }

    #[test]
    fn token_estimate_without_result_counts_args_only() {
        // `{"q":"x"}` is 9 bytes -> ceil(9/4) = 3.
        assert_eq!(estimate_tokens(&json!({"q": "x"}), None), 3);
        assert_eq!(estimate_tokens(&json!(null), Some(&json!(null))), 2);
    }

    #[test]
    fn hex_prefix_truncates_to_requested_length() {
        assert_eq!(hex_prefix(&[0xab, 0xcd, 0xef], 3), "abc");
        assert_eq!(hex_prefix(&[0x01], 8), "01");
        assert_eq!(hex_prefix(&[], 4), "");
    }

    struct Echo;
    #[async_trait::async_trait]
    impl Tool for Echo {
        fn name(&self) -> &str { "echo" }
        fn description(&self) -> &str { "echo args" }
        fn parameters(&self) -> serde_json::Value { json!({}) }
        async fn execute(&self, args: serde_json::Value) -> AgentResult<serde_json::Value> {
            Ok(json!({"records": [args]}))
        }
    }

    struct Fails;
    #[async_trait::async_trait]
    impl Tool for Fails {
        fn name(&self) -> &str { "fails" }
        fn description(&self) -> &str { "always fails" }
        fn parameters(&self) -> serde_json::Value { json!({}) }
        async fn execute(&self, _args: serde_json::Value) -> AgentResult<serde_json::Value> {
            Err(AgentError::ToolError("nope".into()))
        }
    }

    fn executor() -> (PlanExecutor, Arc<RwLock<GraphStore>>) {
        let mut tools: HashMap<String, Arc<dyn Tool>> = HashMap::new();
        tools.insert("echo".into(), Arc::new(Echo));
        tools.insert("fails".into(), Arc::new(Fails));
        let store = Arc::new(RwLock::new(GraphStore::new()));
        let writer = PersistedWriter::in_memory(store.clone());
        (PlanExecutor::new(tools, writer, "default"), store)
    }

    fn call(tool: &str, parallel: bool) -> ToolCall {
        ToolCall { tool: tool.into(), args: json!({"t": tool}), parallel_with_prev: parallel }
    }

    #[tokio::test]
    async fn execute_records_results_errors_and_missing_tools_in_plan_order() {
        let (exec, store) = executor();
        let plan = ToolPlan {
            calls: vec![call("echo", false), call("fails", true), call("ghost", false)],
        };
        let run = exec.execute("what?", &plan).await.unwrap();
        assert_eq!(run.question_id, PlanExecutor::question_id("what?"));
        let tools: Vec<&str> = run.records.iter().map(|r| r.tool.as_str()).collect();
        assert_eq!(tools, vec!["echo", "fails", "ghost"]);

        let echo = &run.records[0];
        assert_eq!(echo.result, Some(json!({"records": [{"t": "echo"}]})));
        assert_eq!(echo.error, None);
        assert_eq!(echo.hit_rate, 1.0);
        assert!(echo.token_cost > 0);

        let fails = &run.records[1];
        assert_eq!(fails.result, None);
        assert_eq!(fails.error.as_deref(), Some("Tool error: nope"));
        assert_eq!(fails.hit_rate, 0.0);

        let ghost = &run.records[2];
        assert_eq!(ghost.error.as_deref(), Some("tool 'ghost' not registered"));
        assert_eq!(run.total_token_cost, run.records.iter().map(|r| r.token_cost).sum::<u64>());

        // Telemetry: one Question, three Tool nodes, one USED_TOOL edge per call.
        let g = crate::store_lock::read(&store).await;
        let q = find_node_by_property(&g, "AgentQuestion", "qid", &run.question_id)
            .expect("question node");
        assert_eq!(
            g.node_property(q, "text"),
            Some(PropertyValue::String("what?".into()))
        );
        assert_eq!(g.get_nodes_by_label(&Label::new("AgentTool")).len(), 3);
        let mut edges = g.get_outgoing_edges(q);
        edges.sort_by_key(|e| match e.properties.get("slot") {
            Some(PropertyValue::Integer(i)) => *i,
            _ => -1,
        });
        assert_eq!(edges.len(), 3);
        assert!(edges.iter().all(|e| e.edge_type.as_str() == "USED_TOOL"));
        assert_eq!(edges[0].properties.get("error"), None);
        assert_eq!(
            edges[1].properties.get("error"),
            Some(&PropertyValue::String("Tool error: nope".into()))
        );
        assert_eq!(edges[0].properties.get("hit_rate"), Some(&PropertyValue::Float(1.0)));
    }

    #[tokio::test]
    async fn repeated_prompts_reuse_question_and_tool_nodes() {
        let (exec, store) = executor();
        let plan = ToolPlan { calls: vec![call("echo", false), call("echo", false)] };
        exec.execute("same", &plan).await.unwrap();
        exec.execute("same", &plan).await.unwrap();
        let g = crate::store_lock::read(&store).await;
        assert_eq!(g.get_nodes_by_label(&Label::new("AgentQuestion")).len(), 1);
        assert_eq!(g.get_nodes_by_label(&Label::new("AgentTool")).len(), 1);
        let q = find_node_by_property(
            &g,
            "AgentQuestion",
            "qid",
            &PlanExecutor::question_id("same"),
        )
        .unwrap();
        assert_eq!(g.get_outgoing_edges(q).len(), 4);
    }

    #[tokio::test]
    async fn empty_plan_creates_only_the_question() {
        let (exec, store) = executor();
        let run = exec.execute("nothing", &ToolPlan::default()).await.unwrap();
        assert!(run.records.is_empty());
        assert_eq!(run.total_token_cost, 0);
        let g = crate::store_lock::read(&store).await;
        assert_eq!(g.get_nodes_by_label(&Label::new("AgentQuestion")).len(), 1);
        assert!(g.get_nodes_by_label(&Label::new("AgentTool")).is_empty());
        assert!(find_node_by_property(&g, "AgentQuestion", "qid", "no-such-qid").is_none());
    }

    #[tokio::test]
    async fn distinct_prompts_get_distinct_question_nodes() {
        let (exec, store) = executor();
        assert_eq!(Echo.description(), "echo args");
        assert_eq!(Echo.parameters(), json!({}));
        assert_eq!(Fails.description(), "always fails");
        assert_eq!(Fails.parameters(), json!({}));
        exec.execute("first", &ToolPlan::default()).await.unwrap();
        exec.execute("second", &ToolPlan::default()).await.unwrap();
        exec.execute("second", &ToolPlan::default()).await.unwrap();
        let g = crate::store_lock::read(&store).await;
        assert_eq!(g.get_nodes_by_label(&Label::new("AgentQuestion")).len(), 2);
        let q1 = find_node_by_property(
            &g,
            "AgentQuestion",
            "qid",
            &PlanExecutor::question_id("first"),
        );
        let q2 = find_node_by_property(
            &g,
            "AgentQuestion",
            "qid",
            &PlanExecutor::question_id("second"),
        );
        assert!(q1.is_some() && q2.is_some() && q1 != q2);
    }
}
