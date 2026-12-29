//! The teleprompter (#2131, Samyama Smriti Phase 3), part 1: outcomes.
//!
//! [`crate::agent::executor::PlanExecutor`] writes one
//! `(:AgentQuestion)-[:USED_TOOL]->(:AgentTool)` edge per tool call, with a
//! `hit_rate` that is a **guess** made when the call returned: 1 for a
//! non-empty answer, 0.5 for an empty one, 0 for an error. Nothing read the
//! record back, so the guess never met what actually happened.
//!
//! This closes that loop. Each run's edges carry a `trace_id`; when the run's
//! answer is judged -- by environment verification (`SamyamaEnv::verify`,
//! #2095), the verify-or-refuse gate (#2098), answer synthesis, or a person --
//! [`record_outcome_in`] writes the verified reward onto that run's edges.
//! [`learned_hit_rate`] is then the mean of real rewards for a tool, and the
//! guess is only what is known before any outcome arrives.
//!
//! ## What is written
//!
//! On each `USED_TOOL` edge of the run:
//!
//! | property | value |
//! |---|---|
//! | `reward` | the verified reward (0 to 1) if the call was used in the answer, else 0 |
//! | `used` | whether the call was used in the answer |
//! | `reward_source` | `verifier`, `verify_or_refuse`, `synthesis` or `human` |
//! | `rewarded_at` | epoch milliseconds |
//! | `attested` | true once a **person** has judged the run (spec §8) |
//!
//! A later outcome for the same run replaces the reward: the latest judgement
//! stands. Attestation is not withdrawn by a later automatic one: once a
//! person has looked, the run stays attested.
//!
//! Only a run a person attested can later become a *verified demonstration*
//! (spec §8): a passing check alone is not enough.

use std::collections::BTreeMap;

use crate::agent::memory_labels::{AGENT_QUESTION, AGENT_TOOL};
use crate::graph::{EdgeId, GraphStore, Label, NodeId, PropertyValue};

/// The relationship the executor writes per tool call.
pub const USED_TOOL: &str = "USED_TOOL";
/// The property naming the run an edge belongs to.
pub const TRACE_ID: &str = "trace_id";

/// Who judged a run's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewardSource {
    /// Deterministic environment verification (`SamyamaEnv::verify`, #2095).
    Verifier,
    /// The verify-or-refuse gate (`ai.rag.verify_or_refuse`, #2098).
    VerifyOrRefuse,
    /// Downstream answer synthesis.
    Synthesis,
    /// A person. The only source that attests a run (spec §8).
    Human,
}

impl RewardSource {
    pub const NAMES: [&'static str; 4] = ["verifier", "verify_or_refuse", "synthesis", "human"];

    pub fn name(self) -> &'static str {
        match self {
            Self::Verifier => "verifier",
            Self::VerifyOrRefuse => "verify_or_refuse",
            Self::Synthesis => "synthesis",
            Self::Human => "human",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "verifier" => Some(Self::Verifier),
            "verify_or_refuse" => Some(Self::VerifyOrRefuse),
            "synthesis" => Some(Self::Synthesis),
            "human" => Some(Self::Human),
            _ => None,
        }
    }
}

/// A judgement of one run.
#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    /// The run's question, `PlanExecutor::question_id(prompt)`.
    pub question_id: String,
    /// The run, as `PlanExecutor::execute_traced` returned it.
    pub trace_id: String,
    /// How good the answer was, 0 to 1.
    pub reward: f64,
    /// The plan slots whose results the answer used; `None` for all of them.
    pub used_slots: Option<Vec<usize>>,
    pub source: RewardSource,
}

impl Outcome {
    /// A judgement by environment verification (`SamyamaEnv::verify`, #2095):
    /// the verifier's reward for the run's answer, source `verifier`.
    pub fn verified(
        question_id: impl Into<String>,
        trace_id: impl Into<String>,
        reward: f64,
        used_slots: Option<Vec<usize>>,
    ) -> Self {
        Self {
            question_id: question_id.into(),
            trace_id: trace_id.into(),
            reward,
            used_slots,
            source: RewardSource::Verifier,
        }
    }
}

/// What [`record_outcome_in`] wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutcomeRecorded {
    /// Calls rewarded as used.
    pub used: usize,
    /// Calls the answer did not use, rewarded 0.
    pub unused: usize,
    /// Whether the run is attested after this outcome.
    pub attested: bool,
}

/// The question node with `qid`, if any.
pub fn question_node(store: &GraphStore, qid: &str) -> Option<NodeId> {
    store
        .get_nodes_by_label(&Label::new(AGENT_QUESTION))
        .into_iter()
        .find(|n| matches!(store.node_property(n.id, "qid"), Some(PropertyValue::String(s)) if s == qid))
        .map(|n| n.id)
}

/// `(slot, edge)` for each call of one run, in slot order.
pub fn run_edges(store: &GraphStore, question: NodeId, trace_id: &str) -> Vec<(usize, EdgeId)> {
    let mut edges: Vec<(usize, EdgeId)> = store
        .get_outgoing_edges(question)
        .into_iter()
        .filter(|e| e.edge_type.as_str() == USED_TOOL)
        .filter(|e| matches!(e.properties.get(TRACE_ID), Some(PropertyValue::String(t)) if t == trace_id))
        .map(|e| {
            let slot = match e.properties.get("slot") {
                Some(PropertyValue::Integer(s)) => *s as usize,
                _ => usize::MAX,
            };
            (slot, e.id)
        })
        .collect();
    edges.sort();
    edges
}

/// Write `outcome` onto its run's `USED_TOOL` edges, inside a transaction the
/// caller holds (`CALL agent.optimizer.record_outcome`, or a
/// `PersistedWriter::write` body). `now` is the write's time.
///
/// Refused, before anything is written: a reward outside 0..=1, an unknown
/// question or run, and a used slot the run does not have.
pub fn record_outcome_in(store: &mut GraphStore, outcome: &Outcome, now: i64) -> Result<OutcomeRecorded, String> {
    if !(outcome.reward.is_finite() && (0.0..=1.0).contains(&outcome.reward)) {
        return Err(format!("reward must be between 0 and 1, got {}", outcome.reward));
    }
    let question = question_node(store, &outcome.question_id)
        .ok_or_else(|| format!("no question with id {:?}", outcome.question_id))?;
    let edges = run_edges(store, question, &outcome.trace_id);
    if edges.is_empty() {
        return Err(format!(
            "question {:?} has no run with trace id {:?}",
            outcome.question_id, outcome.trace_id
        ));
    }
    if let Some(slots) = &outcome.used_slots {
        let known: Vec<usize> = edges.iter().map(|(s, _)| *s).collect();
        if let Some(bad) = slots.iter().find(|s| !known.contains(s)) {
            return Err(format!(
                "used slot {bad} is not in run {:?}, which has slots {known:?}",
                outcome.trace_id
            ));
        }
    }
    let was_attested = edges.iter().any(|(_, e)| {
        store
            .get_edge(*e)
            .is_some_and(|edge| edge.properties.get("attested") == Some(&PropertyValue::Boolean(true)))
    });
    let attested = was_attested || outcome.source == RewardSource::Human;
    let (mut used, mut unused) = (0, 0);
    for (slot, edge) in edges {
        let is_used = outcome.used_slots.as_ref().is_none_or(|s| s.contains(&slot));
        let reward = if is_used { outcome.reward } else { 0.0 };
        if is_used {
            used += 1;
        } else {
            unused += 1;
        }
        for (key, value) in [
            ("reward", PropertyValue::Float(reward)),
            ("used", PropertyValue::Boolean(is_used)),
            ("reward_source", PropertyValue::String(outcome.source.name().to_string())),
            ("rewarded_at", PropertyValue::Integer(now)),
            ("attested", PropertyValue::Boolean(attested)),
        ] {
            store.set_edge_property(edge, key, value).map_err(|e| e.to_string())?;
        }
    }
    Ok(OutcomeRecorded { used, unused, attested })
}

/// One tool's record.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolStats {
    pub tool: String,
    pub calls: usize,
    /// Calls whose run has an outcome.
    pub rewarded: usize,
    /// Mean verified reward over `rewarded`; `None` before any outcome.
    pub learned_hit_rate: Option<f64>,
    /// Mean of the executor's guesses over every call.
    pub heuristic_hit_rate: Option<f64>,
}

impl ToolStats {
    /// The learned rate where there is one, else the guess: what to rank the
    /// tool by.
    pub fn hit_rate(&self) -> Option<f64> {
        self.learned_hit_rate.or(self.heuristic_hit_rate)
    }
}

fn mean(v: &[f64]) -> Option<f64> {
    (!v.is_empty()).then(|| v.iter().sum::<f64>() / v.len() as f64)
}

/// Every tool's record, by tool id.
pub fn tool_stats(store: &GraphStore) -> Vec<ToolStats> {
    let mut by_tool: BTreeMap<String, (usize, Vec<f64>, Vec<f64>)> = BTreeMap::new();
    for tool in store.get_nodes_by_label(&Label::new(AGENT_TOOL)) {
        let Some(PropertyValue::String(tid)) = store.node_property(tool.id, "tid") else {
            continue;
        };
        let entry = by_tool.entry(tid.clone()).or_default();
        for e in store.get_incoming_edges(tool.id) {
            if e.edge_type.as_str() != USED_TOOL {
                continue;
            }
            entry.0 += 1;
            if let Some(PropertyValue::Float(h)) = e.properties.get("hit_rate") {
                entry.2.push(*h);
            }
            if let Some(PropertyValue::Float(r)) = e.properties.get("reward") {
                entry.1.push(*r);
            }
        }
    }
    by_tool
        .into_iter()
        .map(|(tool, (calls, rewards, guesses))| ToolStats {
            tool,
            calls,
            rewarded: rewards.len(),
            learned_hit_rate: mean(&rewards),
            heuristic_hit_rate: mean(&guesses),
        })
        .collect()
}

/// The mean verified reward of `tool`'s calls; `None` before any outcome.
pub fn learned_hit_rate(store: &GraphStore, tool: &str) -> Option<f64> {
    tool_stats(store).into_iter().find(|t| t.tool == tool)?.learned_hit_rate
}

// ------------------------------------------------- demonstration selection --
//
// Part 2 of #2131: given a new question, pick the past runs worth showing
// the model as examples. A candidate is one run (a question and a trace),
// eligible when a person attested it (spec §8) and its reward is at least
// `min_reward`. The set is chosen greedily by
//
//   gain(e | D) = α·sim(q, e) + β·reward(e) − γ·tokens(e)/max_tokens
//               + λ·|tools(e) ∩ scope(q) \ covered(D)|
//
// The coverage term is submodular -- a second example covering the same
// tools adds less -- so the set favours examples that together show more of
// what the question can use, not k copies of the closest one.

/// One past run offered as an example.
#[derive(Clone, Debug, PartialEq)]
pub struct Demonstration {
    pub question_id: String,
    pub trace_id: String,
    /// The question's text.
    pub question: String,
    /// The tools it called, in plan order.
    pub tools: Vec<String>,
    pub reward: f64,
    pub token_cost: u64,
    pub attested: bool,
    /// Word cosine similarity to the query, 0 to 1.
    pub similarity: f64,
    /// What it added to the set when it was chosen.
    pub gain: f64,
}

/// The weights of the selection objective; the defaults weigh relevance and
/// reward equally, cost and coverage less.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SelectionWeights {
    pub similarity: f64,
    pub reward: f64,
    pub token_cost: f64,
    pub coverage: f64,
}

impl Default for SelectionWeights {
    fn default() -> Self {
        Self { similarity: 1.0, reward: 1.0, token_cost: 0.25, coverage: 0.5 }
    }
}

/// What to select for.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectQuery {
    pub text: String,
    /// The tools the new question can use; coverage counts these.
    pub tools_in_scope: Vec<String>,
    pub k: usize,
    pub min_reward: f64,
    /// Only runs a person attested (spec §8). On by default; off only to
    /// inspect what would be chosen before anyone has attested.
    pub require_attested: bool,
    pub weights: SelectionWeights,
}

impl Default for SelectQuery {
    fn default() -> Self {
        Self {
            text: String::new(),
            tools_in_scope: Vec::new(),
            k: 3,
            min_reward: 0.7,
            require_attested: true,
            weights: SelectionWeights::default(),
        }
    }
}

/// The most examples one selection returns.
pub const MAX_DEMOS: usize = 50;

/// One call of a run, as `judged_runs` gathers it.
struct RunCall {
    slot: i64,
    tool: NodeId,
    /// The verified reward when the answer used the call.
    reward: Option<f64>,
    tokens: i64,
    attested: bool,
}

/// Every judged run: its question, tools, reward (the best of its used
/// calls' rewards, as the outcome gave every used call the same one), token
/// cost and attestation. Runs with no outcome are not candidates. In
/// ascending question id, then trace id.
///
/// This is what a selection pays for after every write (`select_demos` keeps
/// the result until then), so it walks the `USED_TOOL` edges by type rather
/// than every question's adjacency, reads the six values a call needs from
/// their columns rather than materialising each edge, and reads a tool's and
/// a question's names once each.
pub fn judged_runs(store: &GraphStore) -> Vec<Demonstration> {
    let questions: std::collections::HashSet<NodeId> =
        store.get_nodes_by_label(&Label::new(AGENT_QUESTION)).into_iter().map(|n| n.id).collect();
    if questions.is_empty() {
        return Vec::new();
    }
    let columns = &store.edge_columns;
    let [trace_col, slot_col, tokens_col, reward_col, used_col, attested_col] =
        [TRACE_ID, "slot", "token_cost", "reward", "used", "attested"].map(|k| (k, columns.get_column(k)));
    // A column's value, or the row map's on an edge whose value is not in a
    // column; `edge_property` is the reference for that order.
    let prop = |eid: EdgeId, (key, col): (&str, Option<&crate::graph::storage::Column>)| {
        match col.map(|c| c.get(eid.as_u64() as usize)) {
            Some(v) if !v.is_null() => Some(v),
            _ => store.edge_property(eid, key),
        }
    };
    let mut runs: BTreeMap<(NodeId, String), Vec<RunCall>> = BTreeMap::new();
    for eid in store.edge_ids_by_type(&crate::graph::EdgeType::new(USED_TOOL)) {
        let Some((question, tool)) = store.get_edge_endpoints(eid) else { continue };
        if !questions.contains(&question) {
            continue;
        }
        let Some(PropertyValue::String(trace)) = prop(eid, trace_col) else {
            continue;
        };
        let int = |c| match prop(eid, c) {
            Some(PropertyValue::Integer(i)) => i,
            _ => 0,
        };
        let reward = match (prop(eid, reward_col), prop(eid, used_col)) {
            (Some(PropertyValue::Float(r)), Some(PropertyValue::Boolean(true))) => Some(r),
            _ => None,
        };
        let attested = prop(eid, attested_col) == Some(PropertyValue::Boolean(true));
        runs.entry((question, trace)).or_default().push(RunCall {
            slot: int(slot_col),
            tool,
            reward,
            tokens: int(tokens_col),
            attested,
        });
    }
    let mut tool_names: std::collections::HashMap<NodeId, Option<String>> = std::collections::HashMap::new();
    let mut texts: Option<(NodeId, String, String)> = None;
    let mut out = Vec::new();
    for ((question, trace_id), mut calls) in runs {
        if !calls.iter().any(|c| c.reward.is_some()) {
            continue;
        }
        calls.sort_by_key(|c| c.slot);
        let mut tools = Vec::with_capacity(calls.len());
        for c in &calls {
            let name = tool_names.entry(c.tool).or_insert_with(|| match store.node_property(c.tool, "tid") {
                Some(PropertyValue::String(t)) => Some(t),
                _ => None,
            });
            // A call to a node with no tool name is not a call.
            if let Some(name) = name {
                tools.push(name.clone());
            }
        }
        if !texts.as_ref().is_some_and(|(q, _, _)| *q == question) {
            let text = |k: &str| match store.node_property(question, k) {
                Some(PropertyValue::String(s)) => s,
                _ => String::new(),
            };
            texts = Some((question, text("qid"), text("text")));
        }
        let (_, qid, text) = texts.as_ref().expect("set above");
        let named: Vec<&RunCall> = calls.iter().filter(|c| tool_names[&c.tool].is_some()).collect();
        if !named.iter().any(|c| c.reward.is_some()) {
            continue;
        }
        out.push(Demonstration {
            question_id: qid.clone(),
            trace_id,
            question: text.clone(),
            tools,
            reward: named.iter().filter_map(|c| c.reward).fold(0.0, f64::max),
            token_cost: named.iter().map(|c| c.tokens.max(0) as u64).sum(),
            attested: named.iter().any(|c| c.attested),
            similarity: 0.0,
            gain: 0.0,
        });
    }
    out
}

/// A text's words -- split at every character that is not a letter or
/// digit, lower-cased -- counted: the
/// counts of the words `id_of` numbers, by number, and the norm of all of
/// them, numbered or not.
fn word_counts(text: &str, id_of: &mut dyn FnMut(&str) -> Option<u32>) -> (Vec<(u32, f64)>, f64) {
    let mut ids: Vec<u32> = Vec::new();
    let mut unknown: Vec<String> = Vec::new();
    let mut lower = String::new();
    for w in text.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()) {
        lower.clear();
        if w.bytes().all(|b| b.is_ascii() && !b.is_ascii_uppercase()) {
            lower.push_str(w);
        } else {
            lower.push_str(&w.to_lowercase());
        }
        match id_of(&lower) {
            Some(id) => ids.push(id),
            None => unknown.push(lower.clone()),
        }
    }
    let count = |sorted: &mut dyn Iterator<Item = u32>| {
        let mut counts: Vec<(u32, f64)> = Vec::new();
        for id in sorted {
            match counts.last_mut() {
                Some((last, c)) if *last == id => *c += 1.0,
                _ => counts.push((id, 1.0)),
            }
        }
        counts
    };
    ids.sort_unstable();
    let counts = count(&mut ids.into_iter());
    // Words with no number still count towards the norm.
    unknown.sort_unstable();
    let mut extra = 0.0;
    let mut i = 0;
    while i < unknown.len() {
        let n = unknown[i..].iter().take_while(|w| **w == unknown[i]).count();
        extra += (n * n) as f64;
        i += n;
    }
    // Counts are whole numbers, so these sums are exact in any order.
    let norm = (counts.iter().map(|(_, c)| c * c).sum::<f64>() + extra).sqrt();
    (counts, norm)
}

/// Judged runs prepared to be selected from many times: each question split
/// into words once, a word-to-run index for similarity, and each run's tools
/// as small numbers.
///
/// Selecting returns exactly what scoring every run against the query word by
/// word would. Word counts are whole numbers, so every dot product and norm
/// is an exact sum, whatever order it is added in; the one difference is that
/// a run sharing no word with the query has similarity 0 where the word-by-word
/// sum gave -0.0, which ranked it below a run with an empty question.
#[derive(Debug, Default)]
pub struct DemoPool {
    runs: Vec<Demonstration>,
    /// Each run's word-count norm.
    norms: Vec<f64>,
    /// Word -> number.
    vocab: std::collections::HashMap<String, u32>,
    /// By word number: (run, count), runs ascending.
    postings: Vec<Vec<(u32, f64)>>,
    /// Tool name -> number.
    tool_ids: std::collections::HashMap<String, u32>,
    /// Each run's distinct tools, as numbers.
    run_tools: Vec<Vec<u32>>,
}

impl DemoPool {
    pub fn new(runs: Vec<Demonstration>) -> Self {
        let mut pool = DemoPool { norms: Vec::with_capacity(runs.len()), ..DemoPool::default() };
        for (i, d) in runs.iter().enumerate() {
            let vocab = &mut pool.vocab;
            let (counts, norm) = word_counts(&d.question, &mut |w| {
                Some(match vocab.get(w) {
                    Some(&id) => id,
                    None => {
                        let id = vocab.len() as u32;
                        vocab.insert(w.to_string(), id);
                        id
                    }
                })
            });
            pool.norms.push(norm);
            if pool.postings.len() < pool.vocab.len() {
                pool.postings.resize_with(pool.vocab.len(), Vec::new);
            }
            for (w, c) in counts {
                pool.postings[w as usize].push((i as u32, c));
            }
            let mut tools: Vec<u32> = d
                .tools
                .iter()
                .map(|t| match pool.tool_ids.get(t) {
                    Some(&id) => id,
                    None => {
                        let id = pool.tool_ids.len() as u32;
                        pool.tool_ids.insert(t.clone(), id);
                        id
                    }
                })
                .collect();
            tools.sort_unstable();
            tools.dedup();
            pool.run_tools.push(tools);
        }
        pool.runs = runs;
        pool
    }

    /// The judged runs of `store`, prepared once per change of its data.
    pub fn of(store: &GraphStore) -> std::sync::Arc<DemoPool> {
        store.derived(|s| DemoPool::new(judged_runs(s)))
    }

    pub fn runs(&self) -> &[Demonstration] {
        &self.runs
    }

    pub fn len(&self) -> usize {
        self.runs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// The word cosine similarity of every run to `text`.
    fn similarities(&self, text: &str) -> Vec<f64> {
        let (q, nq) = word_counts(text, &mut |w| self.vocab.get(w).copied());
        let mut dot = vec![0.0f64; self.runs.len()];
        for (w, x) in q {
            for &(i, c) in &self.postings[w as usize] {
                dot[i as usize] += x * c;
            }
        }
        dot.iter()
            .zip(&self.norms)
            .map(|(d, nd)| if nq == 0.0 || *nd == 0.0 { 0.0 } else { d / (nq * nd) })
            .collect()
    }

    /// The `query.k` runs `eligible` admits that best serve as examples, in
    /// the order chosen. See the section comment for the objective; ties go
    /// to the more similar run, then to the smaller ids.
    pub fn select(&self, query: &SelectQuery, eligible: impl Fn(&Demonstration) -> bool) -> Vec<Demonstration> {
        let w = query.weights;
        let candidates: Vec<usize> = (0..self.runs.len()).filter(|&i| eligible(&self.runs[i])).collect();
        if candidates.is_empty() {
            return Vec::new();
        }
        let sim = self.similarities(&query.text);
        let max_tokens = candidates.iter().map(|&i| self.runs[i].token_cost).max().unwrap_or(0).max(1) as f64;
        let mut in_scope = vec![false; self.tool_ids.len()];
        for t in &query.tools_in_scope {
            if let Some(&id) = self.tool_ids.get(t) {
                in_scope[id as usize] = true;
            }
        }
        let fixed: Vec<f64> = candidates
            .iter()
            .map(|&i| {
                let d = &self.runs[i];
                w.similarity * sim[i] + w.reward * d.reward - w.token_cost * d.token_cost as f64 / max_tokens
            })
            .collect();
        let mut covered = vec![false; self.tool_ids.len()];
        let mut taken = vec![false; candidates.len()];
        let mut chosen = Vec::new();
        while chosen.len() < query.k.min(candidates.len()) {
            let mut best: Option<(usize, f64)> = None;
            for (slot, &i) in candidates.iter().enumerate() {
                if taken[slot] {
                    continue;
                }
                let new_coverage = self.run_tools[i]
                    .iter()
                    .filter(|&&t| in_scope[t as usize] && !covered[t as usize])
                    .count() as f64;
                let g = fixed[slot] + w.coverage * new_coverage;
                let better = match best {
                    None => true,
                    Some((b, bg)) => {
                        let (x, y) = (&self.runs[i], &self.runs[candidates[b]]);
                        // Lazily: the ids are compared only on a tie.
                        g.total_cmp(&bg)
                            .then_with(|| sim[i].total_cmp(&sim[candidates[b]]))
                            .then_with(|| y.question_id.cmp(&x.question_id))
                            .then_with(|| y.trace_id.cmp(&x.trace_id))
                            .is_gt()
                    }
                };
                if better {
                    best = Some((slot, g));
                }
            }
            let (slot, g) = best.expect("a candidate is left");
            taken[slot] = true;
            let i = candidates[slot];
            for &t in &self.run_tools[i] {
                if in_scope[t as usize] {
                    covered[t as usize] = true;
                }
            }
            let mut d = self.runs[i].clone();
            d.similarity = sim[i];
            d.gain = g;
            chosen.push(d);
        }
        chosen
    }
}

/// The `k` past runs that best serve as examples for `query`, in the order
/// chosen (best first). See the section comment for the objective.
///
/// The runs are prepared once and kept until the graph's data changes
/// ([`DemoPool::of`]): a selection after a write pays one scan of the agent
/// memory, and one with no write between pays only the scoring.
pub fn select_demos(store: &GraphStore, query: &SelectQuery) -> Result<Vec<Demonstration>, String> {
    if query.text.trim().is_empty() {
        return Err("the query text is empty".into());
    }
    if query.k == 0 || query.k > MAX_DEMOS {
        return Err(format!("k must be 1 to {MAX_DEMOS}, got {}", query.k));
    }
    if !(0.0..=1.0).contains(&query.min_reward) {
        return Err(format!("min_reward must be between 0 and 1, got {}", query.min_reward));
    }
    let w = query.weights;
    if [w.similarity, w.reward, w.token_cost, w.coverage].iter().any(|x| !x.is_finite() || *x < 0.0) {
        return Err("weights must be finite and not negative".into());
    }
    Ok(DemoPool::of(store).select(query, |d| d.reward >= query.min_reward && (d.attested || !query.require_attested)))
}

// ---------------------------------------------------------------- compile --
//
// Part 3 of #2131: `CALL agent.optimizer.compile`. Judged, attested runs are
// split into a training and a validation slice (by a hash of the run, so the
// split is the same on every call). Each candidate configuration -- a choice
// of selection weights and of k -- picks examples from the training slice
// for every validation question, and an [`Evaluator`] scores what those
// examples would lead to. The baseline is no examples at all. The best
// candidate within the token budget is kept as a `:PromptVersion` node.
//
// The default evaluator, [`PlanMatch`], needs no model: it predicts the
// validation question's tool plan from its examples (each example's plan,
// weighted by its gain) and scores 1 when that is the plan that was attested,
// so a lift is measured, not asserted. A model-backed evaluator replaces it
// by implementing [`Evaluator`].
//
// Evaluation reads and does not write, so it needs no checkpoint; the one
// write is the winning `:PromptVersion` and its `USES_DEMO` edges.

/// The label a compiled configuration is kept under. Not a memory label: a
/// prompt version is what a replay needs, so it is exported with the graph
/// (spec §8). Its examples are copied onto it (`demo_questions`,
/// `demo_tools`), since the runs they came from are agent memory and are
/// left out of exports by default (#2242).
pub const PROMPT_VERSION: &str = "PromptVersion";
/// `(:PromptVersion)-[:USES_DEMO {trace_id}]->(:AgentQuestion)`.
pub const USES_DEMO: &str = "USES_DEMO";

/// Scores what a set of examples would lead to for one validation run.
pub trait Evaluator {
    /// 0 to 1: how good the answer to `validation` would be, given `demos`
    /// (empty for the baseline) and `train` (the whole training slice).
    fn score(&self, validation: &Demonstration, demos: &[Demonstration], train: &[Demonstration]) -> f64;
}

/// Predict the plan from the examples, and score whether it is the attested
/// one. With no examples, the training slice's most common plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanMatch;

impl PlanMatch {
    /// The plan the examples point at: each example's tools, weighted by its
    /// gain (at least a small positive weight), ties to the first chosen.
    pub fn predict(demos: &[Demonstration], train: &[Demonstration]) -> Vec<String> {
        let mut votes: Vec<(Vec<String>, f64, usize)> = Vec::new();
        let source: Vec<(&Demonstration, f64)> = if demos.is_empty() {
            train.iter().map(|d| (d, 1.0)).collect()
        } else {
            demos.iter().map(|d| (d, d.gain.max(1e-6))).collect()
        };
        for (order, (d, w)) in source.into_iter().enumerate() {
            match votes.iter_mut().find(|v| v.0 == d.tools) {
                Some(v) => v.1 += w,
                None => votes.push((d.tools.clone(), w, order)),
            }
        }
        votes
            .into_iter()
            .max_by(|a, b| a.1.total_cmp(&b.1).then(b.2.cmp(&a.2)))
            .map(|v| v.0)
            .unwrap_or_default()
    }
}

impl Evaluator for PlanMatch {
    fn score(&self, validation: &Demonstration, demos: &[Demonstration], train: &[Demonstration]) -> f64 {
        f64::from(u8::from(Self::predict(demos, train) == validation.tools))
    }
}

/// What to compile.
#[derive(Clone, Debug, PartialEq)]
pub struct CompileParams {
    /// The signature the prompt is for (`SignatureSpec::id`).
    pub signature_id: String,
    /// The instruction kept with the version; `None` keeps none.
    pub instruction: Option<String>,
    /// The share of runs held out for validation, in (0, 1).
    pub val_fraction: f64,
    /// The most example tokens a candidate may add per question, on average.
    pub budget_tokens: Option<u64>,
    pub min_reward: f64,
    /// The largest k tried.
    pub k_max: usize,
}

impl Default for CompileParams {
    fn default() -> Self {
        Self {
            signature_id: String::new(),
            instruction: None,
            val_fraction: 0.25,
            budget_tokens: None,
            min_reward: 0.7,
            k_max: 5,
        }
    }
}

/// What [`compile_in`] found and kept.
#[derive(Clone, Debug, PartialEq)]
pub struct Compiled {
    pub prompt_version: NodeId,
    pub version_hash: String,
    /// True when an identical version already existed and was kept.
    pub reused: bool,
    pub baseline_score: f64,
    pub compiled_score: f64,
    /// Mean example tokens per validation question: 0 for the baseline.
    pub mean_tokens: f64,
    pub k: usize,
    pub weights: SelectionWeights,
    pub train_runs: usize,
    pub val_runs: usize,
    pub candidates_tried: usize,
}

/// Where a run falls: a hash of its question, as a fraction of the range.
/// By question and not by run, so the split is the same on every call (a
/// run's trace id is random) and every run of one question lands in the same
/// slice: a question validated against its own earlier run would measure
/// recall of that run, not what the examples teach.
fn split_point(d: &Demonstration) -> f64 {
    use sha2::{Digest, Sha256};
    let h = Sha256::digest(d.question_id.as_bytes());
    let n = u64::from_be_bytes(h[..8].try_into().expect("8 bytes"));
    n as f64 / u64::MAX as f64
}

/// The selection weights tried, besides k.
fn weight_grid() -> Vec<SelectionWeights> {
    let mut grid = Vec::new();
    for reward in [0.0, 1.0] {
        for token_cost in [0.0, 0.25, 1.0] {
            for coverage in [0.0, 0.5] {
                grid.push(SelectionWeights { similarity: 1.0, reward, token_cost, coverage });
            }
        }
    }
    grid
}

/// One configuration's score and mean example tokens over the validation
/// slice, and the examples it used.
fn evaluate(
    evaluator: &dyn Evaluator,
    train: &DemoPool,
    val: &[Demonstration],
    scope: &[String],
    weights: SelectionWeights,
    k: usize,
) -> (f64, f64, Vec<Demonstration>) {
    let (mut score, mut tokens, mut used) = (0.0, 0.0, Vec::new());
    for v in val {
        let demos = if k == 0 {
            Vec::new()
        } else {
            let q = SelectQuery {
                text: v.question.clone(),
                tools_in_scope: scope.to_vec(),
                k,
                min_reward: 0.0,
                require_attested: false,
                weights,
            };
            train.select(&q, |_| true)
        };
        score += evaluator.score(v, &demos, train.runs());
        tokens += demos.iter().map(|d| d.token_cost as f64).sum::<f64>();
        used.extend(demos);
    }
    let n = val.len().max(1) as f64;
    (score / n, tokens / n, used)
}

/// What compiling found, worked out without writing anything: the winning
/// configuration, its examples, and the scores that chose it.
/// [`compile_in`] keeps it as a `:PromptVersion`; the MCP server's
/// `agent_optimizer_compile` tool returns it as a preview, since its tools
/// do not write (#2131).
#[derive(Clone, Debug, PartialEq)]
pub struct CompilePlan {
    pub version_hash: String,
    pub baseline_score: f64,
    pub compiled_score: f64,
    /// Mean example tokens per validation question: 0 for the baseline.
    pub mean_tokens: f64,
    pub k: usize,
    pub weights: SelectionWeights,
    pub train_runs: usize,
    pub val_runs: usize,
    pub candidates_tried: usize,
    /// The examples the winner used, once each, in first-use order.
    pub demos: Vec<Demonstration>,
}

/// Work out what [`compile_in`] would keep, reading the graph only.
pub fn compile_plan(store: &GraphStore, params: &CompileParams, evaluator: &dyn Evaluator) -> Result<CompilePlan, String> {
    if params.signature_id.trim().is_empty() {
        return Err("signature_id is empty".into());
    }
    if !(params.val_fraction > 0.0 && params.val_fraction < 1.0) {
        return Err(format!("val_fraction must be between 0 and 1, got {}", params.val_fraction));
    }
    if !(0.0..=1.0).contains(&params.min_reward) {
        return Err(format!("min_reward must be between 0 and 1, got {}", params.min_reward));
    }
    if params.k_max == 0 || params.k_max > MAX_DEMOS {
        return Err(format!("k_max must be 1 to {MAX_DEMOS}, got {}", params.k_max));
    }
    let eligible: Vec<Demonstration> = judged_runs(store)
        .into_iter()
        .filter(|d| d.attested && d.reward >= params.min_reward)
        .collect();
    let (val, train): (Vec<Demonstration>, Vec<Demonstration>) =
        eligible.into_iter().partition(|d| split_point(d) < params.val_fraction);
    if train.is_empty() || val.is_empty() {
        return Err(format!(
            "need attested runs with reward at least {} in both slices; have {} to train on and {} to validate \
             (record human outcomes with agent.optimizer.record_outcome first)",
            params.min_reward,
            train.len(),
            val.len()
        ));
    }
    let mut scope: Vec<String> = train.iter().flat_map(|d| d.tools.iter().cloned()).collect();
    scope.sort();
    scope.dedup();
    let (train_runs, val_runs) = (train.len(), val.len());
    let train = DemoPool::new(train);

    let (baseline_score, _, _) = evaluate(evaluator, &train, &val, &scope, SelectionWeights::default(), 0);
    let mut best: Option<(f64, f64, usize, SelectionWeights, Vec<Demonstration>)> = None;
    let mut tried = 0;
    for k in 1..=params.k_max {
        for weights in weight_grid() {
            tried += 1;
            let (score, tokens, used) = evaluate(evaluator, &train, &val, &scope, weights, k);
            if params.budget_tokens.is_some_and(|b| tokens > b as f64) {
                continue;
            }
            let better = match &best {
                None => true,
                Some((s, t, _, _, _)) => score > *s + 1e-12 || ((score - *s).abs() <= 1e-12 && tokens < *t - 1e-9),
            };
            if better {
                best = Some((score, tokens, k, weights, used));
            }
        }
    }
    let Some((compiled_score, mean_tokens, k, weights, used)) = best else {
        return Err(format!(
            "no candidate fits budget_tokens {}; raise it or lower k_max",
            params.budget_tokens.unwrap_or(0)
        ));
    };

    // The examples the winner used, once each, in first-use order.
    let mut demos: Vec<Demonstration> = Vec::new();
    for d in used {
        if !demos.iter().any(|x| x.question_id == d.question_id && x.trace_id == d.trace_id) {
            demos.push(d);
        }
    }
    let version_hash = {
        use sha2::{Digest, Sha256};
        let key = format!(
            "{}|{}|{}|{:?}|{}",
            params.signature_id,
            params.instruction.as_deref().unwrap_or(""),
            k,
            weights,
            demos.iter().map(|d| format!("{}/{}", d.question_id, d.trace_id)).collect::<Vec<_>>().join(",")
        );
        let h = Sha256::digest(key.as_bytes());
        h.iter().take(8).map(|b| format!("{b:02x}")).collect::<String>()
    };
    Ok(CompilePlan {
        version_hash,
        baseline_score,
        compiled_score,
        mean_tokens,
        k,
        weights,
        train_runs,
        val_runs,
        candidates_tried: tried,
        demos,
    })
}

/// Compile and keep a `:PromptVersion` for `params.signature_id`, inside a
/// transaction the caller holds (`CALL agent.optimizer.compile`, or a
/// `PersistedWriter::write` body). `now` is the write's time.
pub fn compile_in(
    store: &mut GraphStore,
    tenant: &str,
    params: &CompileParams,
    evaluator: &dyn Evaluator,
    now: i64,
) -> Result<Compiled, String> {
    let CompilePlan {
        version_hash,
        baseline_score,
        compiled_score,
        mean_tokens,
        k,
        weights,
        train_runs,
        val_runs,
        candidates_tried: tried,
        demos,
    } = compile_plan(store, params, evaluator)?;
    let existing = store.get_nodes_by_label(&Label::new(PROMPT_VERSION)).into_iter().find(|n| {
        matches!(store.node_property(n.id, "version_hash"), Some(PropertyValue::String(h)) if h == version_hash)
            && matches!(store.node_property(n.id, "signature_id"), Some(PropertyValue::String(s)) if s == params.signature_id)
    });
    let compiled = |prompt_version, reused| Compiled {
        prompt_version,
        version_hash: version_hash.clone(),
        reused,
        baseline_score,
        compiled_score,
        mean_tokens,
        k,
        weights,
        train_runs,
        val_runs,
        candidates_tried: tried,
    };
    if let Some(n) = existing {
        return Ok(compiled(n.id, true));
    }

    let text = |s: &str| PropertyValue::String(s.to_string());
    let mut props = crate::graph::PropertyMap::new();
    props.insert("signature_id".into(), text(&params.signature_id));
    props.insert("version_hash".into(), text(&version_hash));
    if let Some(i) = &params.instruction {
        props.insert("instruction".into(), text(i));
    }
    props.insert("val_score".into(), PropertyValue::Float(compiled_score));
    props.insert("baseline_score".into(), PropertyValue::Float(baseline_score));
    props.insert("mean_tokens".into(), PropertyValue::Float(mean_tokens));
    props.insert("k".into(), PropertyValue::Integer(k as i64));
    for (key, v) in [
        ("w_similarity", weights.similarity),
        ("w_reward", weights.reward),
        ("w_token_cost", weights.token_cost),
        ("w_coverage", weights.coverage),
    ] {
        props.insert(key.into(), PropertyValue::Float(v));
    }
    props.insert("train_runs".into(), PropertyValue::Integer(train_runs as i64));
    props.insert("val_runs".into(), PropertyValue::Integer(val_runs as i64));
    props.insert("created_at".into(), PropertyValue::Integer(now));
    props.insert("demo_questions".into(), PropertyValue::Array(demos.iter().map(|d| text(&d.question)).collect()));
    props.insert(
        "demo_tools".into(),
        PropertyValue::Array(demos.iter().map(|d| text(&d.tools.join(","))).collect()),
    );
    store.admit_node().map_err(|e| e.to_string())?;
    let pv = store
        .try_create_node_with_properties(tenant, vec![Label::new(PROMPT_VERSION)], props)
        .map_err(|e| e.to_string())?;
    for d in &demos {
        let Some(q) = question_node(store, &d.question_id) else { continue };
        let mut e = crate::graph::PropertyMap::new();
        e.insert(TRACE_ID.into(), text(&d.trace_id));
        store.create_edge_with_properties(pv, q, USES_DEMO, e).map_err(|e| e.to_string())?;
    }
    Ok(compiled(pv, false))
}

/// The examples a compiled version gives `question`, as the signature runner
/// takes them (`SignatureSpec::demos`): its selection weights and k over the
/// attested runs, each as `{"question"} -> {"tools"}`.
pub fn demos_for(
    store: &GraphStore,
    prompt_version: NodeId,
    question: &str,
    min_reward: f64,
) -> Result<Vec<crate::agent::signature::Demonstration>, String> {
    let num = |k: &str| match store.node_property(prompt_version, k) {
        Some(PropertyValue::Float(f)) => Ok(f),
        Some(PropertyValue::Integer(i)) => Ok(i as f64),
        _ => Err(format!("node {} is not a prompt version (no `{k}`)", prompt_version.as_u64())),
    };
    let weights = SelectionWeights {
        similarity: num("w_similarity")?,
        reward: num("w_reward")?,
        token_cost: num("w_token_cost")?,
        coverage: num("w_coverage")?,
    };
    let query = SelectQuery {
        text: question.to_string(),
        tools_in_scope: Vec::new(),
        k: num("k")? as usize,
        min_reward,
        require_attested: true,
        weights,
    };
    Ok(select_demos(store, &query)?
        .into_iter()
        .map(|d| crate::agent::signature::Demonstration {
            input: serde_json::json!({ "question": d.question }),
            output: serde_json::json!({ "tools": d.tools }),
        })
        .collect())
}
