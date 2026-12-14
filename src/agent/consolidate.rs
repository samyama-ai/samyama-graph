//! Sleep-phase consolidation of agent memory (#2132, Samyama Smriti Phase 4,
//! spec §10): episodic memory distilled into semantic facts and procedural
//! rules, with provenance back to the episodes and a logical undo.
//!
//! ## What a run does
//!
//! 1. **Selects** the tenant's eligible episodes: hot, not yet consolidated,
//!    in scope (sessions, namespace), at least `min_age_ms` old, oldest
//!    first, at most [`ConsolidationPolicy::max_episodes`].
//! 2. **Validates facts.** For each active `AgentFact` those episodes
//!    support, it counts the **independent sources** among all of its
//!    supporting episodes -- distinct sessions by default, or agents or
//!    users ([`SourceKey`]) -- not the repeats. A fact with at least
//!    [`ConsolidationPolicy::min_sources`] is promoted: it gets
//!    `source_count`, `confidence = 1 - (1 - c)^sources` (the base
//!    confidence `c` applied once per independent source, never per repeat),
//!    `last_verified` and `promoted_at`. A fact one source repeats any number
//!    of times is never promoted.
//! 3. **Mines procedural rules.** Episodes that recorded a tool trajectory
//!    and a reward are grouped by namespace, tool sequence and target kinds
//!    (the kinds or labels of what they mention). A group of at least
//!    [`ConsolidationPolicy::min_support`] episodes whose mean reward is at
//!    least [`ConsolidationPolicy::min_reward`] becomes an
//!    `AgentProceduralRule {rule_id, intent_pattern, tool_plan, support_count,
//!    mean_reward, mean_latency_ms, status: 'candidate', verified_uses: 0}`
//!    with `DISTILLED_FROM` edges to every episode it came from. The rule id is
//!    a hash of the group's key, so a later run adds its episodes to the same
//!    rule instead of writing a second one. A new rule starts on probation
//!    (`candidate`), as the spec's validation policy asks.
//! 4. **Marks episodes consolidated.** An episode is consolidated when what
//!    it carried now lives in validated semantic memory: every active fact it
//!    supports is promoted, its trajectory (if it recorded one) is in a rule,
//!    and it carried at least one of the two. It gets `consolidated_at` and
//!    `consolidation_run`. Default `recall` then neither scores it nor expands
//!    into it, but still reports it as provenance; nothing is deleted.
//!
//! Every derived node traces back to its episodes: a rule through
//! `DISTILLED_FROM`, a fact through the `SUPPORTED_BY` edges `remember`
//! wrote.
//!
//! ## The seam with memory lifetime (#2244)
//!
//! `consolidated_at` is the property the retention pass of #2244 reads: an
//! expired episode with it is no longer kept alive only because it is the
//! last support of a fact, since the fact now carries `source_count` and its
//! promotion. This module does **not** set `tier = 'archived'`: in #2244 that
//! tier means the payload has moved to `agent_memory/archive/`, which is that
//! module's job. Hiding consolidated episodes from default recall is done
//! here, on `consolidated_at`, so that it does not depend on archiving.
//!
//! ## Atomicity, undo and recovery
//!
//! A run is **one transaction** of at most [`CHUNK_ROWS`] rows: the plan is
//! cut down, oldest episodes first, until it fits, and what is left over is
//! reported as `remaining_episodes` for the next run. The run's record, an
//! `AgentConsolidationRun` node, is written in the same transaction as the
//! changes, so a run is on disk whole or not at all: a process killed during
//! a run leaves nothing to recover, and no run is ever found half-done at
//! start-up. Through [`consolidate`] the candidates are found under the
//! store's read lock and the write runs through [`PersistedWriter`] under a
//! short write lock, where every input episode is checked again and any that
//! changed in between is skipped. `CALL agent.memory.consolidate` runs the
//! same steps inside the statement's transaction.
//!
//! A dry run plans and writes nothing.
//!
//! Undo is **logical**, so it works after a restart from durable data alone:
//! the run record holds the value every property it changed had before
//! (`restores`), and every node and edge it created carries its run id.
//! [`undo_in`] deletes what the run created, puts the old values back, and
//! marks the record `undone`. Only a tenant's latest run that is not undone
//! can be undone, so that one undo never puts back a value a later run
//! relied on.
//!
//! ## Determinism
//!
//! Nothing here calls a model. The intent pattern of a rule comes from a
//! [`Summariser`]; the default, [`CommonWords`], keeps the words every task
//! of the group shares. An LLM summariser can implement the trait.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use sha2::{Digest, Sha256};

use crate::agent::smriti::{labels, STATUS_ACTIVE};
use crate::graph::{EdgeType, GraphStore, Label, NodeId, PropertyMap, PropertyValue};
use crate::persistence::PersistedWriter;

/// The `schema` of a run record.
pub const RUN_SCHEMA: &str = "samyama.consolidation_run/v1";
/// The most rows one run writes: nodes changed or created, and edges
/// created.
pub const CHUNK_ROWS: usize = 10_000;
/// The property naming the run that created a node or edge, or that
/// consolidated an episode.
pub const RUN_PROPERTY: &str = "consolidation_run";
/// When an episode was consolidated, epoch milliseconds.
pub const CONSOLIDATED_AT: &str = "consolidated_at";
/// A rule's status while it is on probation.
pub const STATUS_CANDIDATE: &str = "candidate";
/// A run record's status once its transaction has committed.
pub const RUN_COMMITTED: &str = "committed";
/// A run record's status once the run has been undone.
pub const RUN_UNDONE: &str = "undone";
/// The tenant a memory node without a `tenant` stamp belongs to, as in #2244.
const UNSTAMPED_TENANT: &str = "default";
/// One day, milliseconds.
const DAY_MS: i64 = 86_400_000;

/// What makes two supporting episodes independent sources.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SourceKey {
    /// Different sessions.
    #[default]
    Session,
    /// Different agents (`agent_id`); an episode without one counts as its
    /// session.
    Agent,
    /// Different users (`user_id`); an episode without one counts as its
    /// session.
    User,
}

impl SourceKey {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "session" => Some(Self::Session),
            "agent" => Some(Self::Agent),
            "user" => Some(Self::User),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Agent => "agent",
            Self::User => "user",
        }
    }

    fn of(self, store: &GraphStore, episode: NodeId) -> Option<String> {
        let own = match self {
            Self::Session => None,
            Self::Agent => string_property(store, episode, "agent_id"),
            Self::User => string_property(store, episode, "user_id"),
        };
        own.map(|v| format!("{}:{v}", self.name())).or_else(|| {
            string_property(store, episode, "session_id").map(|s| format!("session:{s}"))
        })
    }
}

/// The validation policy's settings (spec §10). The defaults are the spec's
/// starting values.
#[derive(Clone, Debug, PartialEq)]
pub struct ConsolidationPolicy {
    /// Independent sources a fact needs to be promoted.
    pub min_sources: usize,
    /// Episodes a trajectory needs to become a rule.
    pub min_support: usize,
    /// Mean reward a trajectory needs to become a rule.
    pub min_reward: f64,
    /// The most episodes one run considers.
    pub max_episodes: usize,
    /// Episodes younger than this (by `observed_at`) are left for later.
    pub min_age_ms: i64,
    /// A fact's confidence when it was remembered without one.
    pub default_confidence: f64,
    /// How fast confidence decays without re-verification; see
    /// [`decayed_confidence`].
    pub half_life_ms: i64,
    pub independent_by: SourceKey,
}

impl Default for ConsolidationPolicy {
    fn default() -> Self {
        Self {
            min_sources: 3,
            min_support: 3,
            min_reward: 0.7,
            max_episodes: 5_000,
            min_age_ms: 0,
            default_confidence: 0.5,
            half_life_ms: 30 * DAY_MS,
            independent_by: SourceKey::Session,
        }
    }
}

impl ConsolidationPolicy {
    fn validate(&self) -> Result<(), String> {
        if self.min_sources == 0 {
            return Err("min_sources must be at least 1".into());
        }
        if self.min_support == 0 {
            return Err("min_support must be at least 1".into());
        }
        if !(0.0..=1.0).contains(&self.min_reward) {
            return Err("min_reward must be between 0 and 1".into());
        }
        if self.max_episodes == 0 {
            return Err("max_episodes must be at least 1".into());
        }
        if self.min_age_ms < 0 {
            return Err("min_age_ms must not be negative".into());
        }
        if !(0.0..=1.0).contains(&self.default_confidence) {
            return Err("default_confidence must be between 0 and 1".into());
        }
        if self.half_life_ms <= 0 {
            return Err("half_life_ms must be positive".into());
        }
        Ok(())
    }
}

/// Which episodes a run looks at, and how.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConsolidateParams {
    /// Only these sessions; `None` is every session.
    pub sessions: Option<Vec<String>>,
    /// Only this namespace; `None` is every namespace.
    pub namespace: Option<String>,
    pub policy: ConsolidationPolicy,
    /// Plan and report, write nothing.
    pub dry_run: bool,
}

/// Names the intent a group of episodes shared. Behind a trait so that a
/// model can do it; the default is deterministic.
pub trait Summariser {
    /// The intent of episodes that asked `tasks` and called `tools`, in
    /// order. `tasks` may be empty.
    fn intent_pattern(&self, tasks: &[String], tools: &[String]) -> String;
}

/// The words every task shares, in the order the first task has them; the
/// tool sequence when the tasks share none or there are none.
#[derive(Clone, Copy, Debug, Default)]
pub struct CommonWords;

impl Summariser for CommonWords {
    fn intent_pattern(&self, tasks: &[String], tools: &[String]) -> String {
        let words = |t: &str| -> Vec<String> {
            t.split(|c: char| !c.is_alphanumeric())
                .filter(|w| !w.is_empty())
                .map(str::to_lowercase)
                .collect()
        };
        if let Some((first, rest)) = tasks.split_first() {
            let others: Vec<HashSet<String>> = rest
                .iter()
                .map(|t| words(t).into_iter().collect())
                .collect();
            let mut seen = HashSet::new();
            let common: Vec<String> = words(first)
                .into_iter()
                .filter(|w| others.iter().all(|o| o.contains(w)))
                .filter(|w| seen.insert(w.clone()))
                .collect();
            if !common.is_empty() {
                return common.join(" ");
            }
        }
        tools.join(" -> ")
    }
}

/// A fact the run promotes or re-counts.
#[derive(Clone, Debug, PartialEq)]
pub struct FactPromotion {
    pub fact: NodeId,
    /// Independent sources among all of its supporting episodes.
    pub sources: usize,
    pub base_confidence: f64,
    /// `1 - (1 - base_confidence)^sources`.
    pub confidence: f64,
    /// Not promoted by an earlier run.
    pub new: bool,
}

/// A rule the run creates, or adds episodes to.
#[derive(Clone, Debug, PartialEq)]
pub struct RulePlan {
    pub rule_id: String,
    /// The rule already in the graph with this id.
    pub existing: Option<NodeId>,
    pub namespace: Option<String>,
    pub intent_pattern: String,
    pub tools: Vec<String>,
    pub targets: Vec<String>,
    /// Episodes to link this run.
    pub episodes: Vec<NodeId>,
    /// Over every episode the rule is distilled from, these included.
    pub support_count: usize,
    pub mean_reward: f64,
    pub mean_latency_ms: Option<f64>,
}

/// What a run would write. Read-only to build.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Plan {
    /// Episodes to mark consolidated, with the `last_used` each had when
    /// planned, to see at write time whether it changed.
    pub episodes: Vec<(NodeId, Option<i64>)>,
    pub facts: Vec<FactPromotion>,
    pub rules: Vec<RulePlan>,
    /// Eligible episodes left for a later run by the episode or row limit.
    pub remaining_episodes: usize,
}

impl Plan {
    /// The rows the plan writes: changed and created nodes, created edges,
    /// and the run record.
    pub fn rows(&self) -> usize {
        let links: usize = self.rules.iter().map(|r| r.episodes.len()).sum();
        self.episodes.len() + self.facts.len() + self.rules.len() + links + 1
    }
}

/// What a run did, or for a dry run would do.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Outcome {
    /// Empty for a dry run.
    pub run_id: String,
    pub dry_run: bool,
    pub consolidated_episodes: usize,
    /// Facts promoted for the first time.
    pub new_semantic_facts: usize,
    /// Facts promoted before whose source count changed.
    pub updated_semantic_facts: usize,
    pub new_procedural_rules: usize,
    /// Existing rules that gained episodes.
    pub updated_procedural_rules: usize,
    pub remaining_episodes: usize,
    /// Input episodes that changed between planning and writing and were
    /// left out.
    pub skipped_changed: usize,
}

/// What an undo did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Undone {
    pub run_id: String,
    pub deleted_rules: usize,
    pub deleted_edges: usize,
    pub restored_properties: usize,
}

/// A fact's confidence after `now - last_verified` without re-verification:
/// halved every `half_life_ms`. Never more than `confidence`.
pub fn decayed_confidence(confidence: f64, last_verified: i64, now: i64, half_life_ms: i64) -> f64 {
    if half_life_ms <= 0 {
        return confidence;
    }
    let age = now.saturating_sub(last_verified).max(0) as f64;
    confidence * 0.5f64.powf(age / half_life_ms as f64)
}

// ------------------------------------------------------------------ plan --

/// Plan a run for `tenant` at `now`, reading only. `exclude` are episodes to
/// leave out (those that changed since an earlier plan).
pub fn plan_in(
    store: &GraphStore,
    tenant: &str,
    params: &ConsolidateParams,
    now: i64,
    summariser: &dyn Summariser,
    exclude: &HashSet<NodeId>,
) -> Result<Plan, String> {
    params.policy.validate()?;
    let eligible = eligible_episodes(store, tenant, params, now, exclude);
    let mut take = eligible.len().min(params.policy.max_episodes);
    loop {
        let mut plan = plan_for(store, tenant, params, &eligible[..take], summariser);
        plan.remaining_episodes = eligible.len() - take;
        let rows = plan.rows();
        if rows <= CHUNK_ROWS || take <= 1 {
            return Ok(plan);
        }
        // Shrink in proportion, and by one at least, until the run fits.
        take = (take * CHUNK_ROWS / rows).min(take - 1).max(1);
    }
}

/// The tenant's eligible episodes, oldest first.
fn eligible_episodes(
    store: &GraphStore,
    tenant: &str,
    params: &ConsolidateParams,
    now: i64,
    exclude: &HashSet<NodeId>,
) -> Vec<NodeId> {
    let Some(ids) = store.nodes_with_label(&Label::new(labels::EPISODE)) else {
        return Vec::new();
    };
    let newest = now.saturating_sub(params.policy.min_age_ms);
    let mut out: Vec<(i64, NodeId)> = ids
        .iter()
        .copied()
        .filter(|id| !exclude.contains(id))
        .filter(|&id| node_tenant(store, id) == tenant)
        .filter(|&id| is_hot(store, id) && store.node_property(id, CONSOLIDATED_AT).is_none())
        .filter(|&id| {
            params.sessions.as_ref().is_none_or(|sessions| {
                string_property(store, id, "session_id").is_some_and(|s| sessions.contains(&s))
            })
        })
        .filter(|&id| {
            params
                .namespace
                .as_ref()
                .is_none_or(|ns| string_property(store, id, "namespace").as_ref() == Some(ns))
        })
        .filter_map(|id| {
            let at = int_property(store, id, "observed_at")
                .or_else(|| int_property(store, id, "created_at"))
                .unwrap_or(i64::MIN);
            (at <= newest).then_some((at, id))
        })
        .collect();
    out.sort_unstable();
    out.into_iter().map(|(_, id)| id).collect()
}

fn plan_for(
    store: &GraphStore,
    tenant: &str,
    params: &ConsolidateParams,
    episodes: &[NodeId],
    summariser: &dyn Summariser,
) -> Plan {
    let policy = &params.policy;

    // Facts: every active fact a selected episode supports.
    let mut facts: BTreeMap<NodeId, FactPromotion> = BTreeMap::new();
    let mut promoted: HashSet<NodeId> = HashSet::new();
    let mut episode_facts: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
    for &episode in episodes {
        let supported = active_facts_supported_by(store, episode);
        for &fact in &supported {
            if facts.contains_key(&fact) || promoted.contains(&fact) {
                continue;
            }
            let sources: BTreeSet<String> = supporting_episodes(store, fact)
                .into_iter()
                .filter_map(|e| policy.independent_by.of(store, e))
                .collect();
            if sources.len() < policy.min_sources {
                continue;
            }
            promoted.insert(fact);
            let previous = int_property(store, fact, "source_count");
            let already = store.node_property(fact, "promoted_at").is_some();
            if already && previous == Some(sources.len() as i64) {
                continue;
            }
            let base = float_property(store, fact, "base_confidence")
                .or_else(|| float_property(store, fact, "confidence"))
                .unwrap_or(policy.default_confidence)
                .clamp(0.0, 1.0);
            let confidence = 1.0 - (1.0 - base).powi(sources.len() as i32);
            facts.insert(
                fact,
                FactPromotion {
                    fact,
                    sources: sources.len(),
                    base_confidence: base,
                    confidence,
                    new: !already,
                },
            );
        }
        episode_facts.insert(episode, supported);
    }

    // Rules: trajectories grouped by namespace, tools and target kinds.
    type Key = (Option<String>, Vec<String>, Vec<String>);
    let mut groups: BTreeMap<Key, Vec<NodeId>> = BTreeMap::new();
    for &episode in episodes {
        let tools = string_list(store, episode, "tools");
        if tools.is_empty() || float_property(store, episode, "reward").is_none() {
            continue;
        }
        let key = (
            string_property(store, episode, "namespace"),
            tools,
            target_kinds(store, episode),
        );
        groups.entry(key).or_default().push(episode);
    }
    let mut rules = Vec::new();
    let mut in_rule: HashSet<NodeId> = HashSet::new();
    for ((namespace, tools, targets), new_episodes) in groups {
        let rule_id = rule_id(tenant, namespace.as_deref(), &tools, &targets);
        let existing = find_rule(store, tenant, &rule_id);
        let linked: Vec<NodeId> = existing
            .map(|rule| distilled_from(store, rule))
            .unwrap_or_default();
        let mut all = linked.clone();
        all.extend(new_episodes.iter().copied());
        all.sort_unstable();
        all.dedup();
        let rewards: Vec<f64> = all
            .iter()
            .filter_map(|&e| float_property(store, e, "reward"))
            .collect();
        let mean_reward = mean(&rewards).unwrap_or(0.0);
        if all.len() < policy.min_support || mean_reward < policy.min_reward {
            continue;
        }
        let latencies: Vec<f64> = all
            .iter()
            .filter_map(|&e| float_property(store, e, "latency_ms"))
            .collect();
        let tasks: Vec<String> = all
            .iter()
            .filter_map(|&e| string_property(store, e, "task"))
            .collect();
        in_rule.extend(new_episodes.iter().copied());
        // An episode an earlier run linked but could not retire -- a fact
        // it supports was not promoted yet -- is not linked twice.
        let to_link: Vec<NodeId> = new_episodes
            .into_iter()
            .filter(|e| linked.binary_search(e).is_err())
            .collect();
        if to_link.is_empty() {
            continue;
        }
        rules.push(RulePlan {
            rule_id,
            existing,
            namespace,
            intent_pattern: summariser.intent_pattern(&tasks, &tools),
            tools,
            targets,
            episodes: to_link,
            support_count: all.len(),
            mean_reward,
            mean_latency_ms: mean(&latencies),
        });
    }

    // Episodes whose knowledge now lives in validated semantic memory.
    let mut consolidated = Vec::new();
    for &episode in episodes {
        let supported = &episode_facts[&episode];
        let facts_ok = supported.iter().all(|f| promoted.contains(f));
        let has_tools = !string_list(store, episode, "tools").is_empty();
        let rule_ok = !has_tools || in_rule.contains(&episode);
        let carries = !supported.is_empty() || has_tools;
        if carries && facts_ok && rule_ok {
            consolidated.push((episode, int_property(store, episode, "last_used")));
        }
    }

    Plan {
        episodes: consolidated,
        facts: facts.into_values().collect(),
        rules,
        remaining_episodes: 0,
    }
}

// ----------------------------------------------------------------- apply --

/// A new run id: `c-<YYYYMMDD-HHMM>-<8 hex>`.
pub fn new_run_id(now: i64) -> String {
    let stamp = chrono::DateTime::from_timestamp_millis(now)
        .map(|t| t.format("%Y%m%d-%H%M").to_string())
        .unwrap_or_else(|| "00000000-0000".into());
    let random = uuid::Uuid::new_v4().simple().to_string();
    format!("c-{stamp}-{}", &random[..8])
}

/// Plan and write a run for `tenant` at `now`, inside a transaction the
/// caller holds: `CALL agent.memory.consolidate`, or a
/// [`PersistedWriter::write`] body.
pub fn consolidate_in(
    store: &mut GraphStore,
    tenant: &str,
    params: &ConsolidateParams,
    now: i64,
    run_id: &str,
    summariser: &dyn Summariser,
) -> Result<Outcome, String> {
    let plan = plan_in(store, tenant, params, now, summariser, &HashSet::new())?;
    if params.dry_run {
        return Ok(outcome(&plan, String::new(), true, 0));
    }
    apply_in(store, tenant, params, &plan, now, run_id, 0)
}

/// Consolidate `tenant`'s memory through `writer`: the candidates are found
/// under the read lock, and the run is written as one persisted transaction,
/// where episodes that changed since are left out.
pub async fn consolidate(
    writer: &PersistedWriter,
    tenant: &str,
    params: &ConsolidateParams,
    now: i64,
) -> Result<Outcome, String> {
    let summariser = CommonWords;
    let plan = {
        let store = writer.store().read().await;
        plan_in(&store, tenant, params, now, &summariser, &HashSet::new())?
    };
    if params.dry_run {
        return Ok(outcome(&plan, String::new(), true, 0));
    }
    let run_id = new_run_id(now);
    writer
        .write(tenant, |store| {
            let changed: HashSet<NodeId> = plan
                .episodes
                .iter()
                .filter(|(id, last_used)| {
                    !store.has_node(*id)
                        || !is_hot(store, *id)
                        || store.node_property(*id, CONSOLIDATED_AT).is_some()
                        || int_property(store, *id, "last_used") != *last_used
                })
                .map(|(id, _)| *id)
                .collect();
            if changed.is_empty() {
                apply_in(store, tenant, params, &plan, now, &run_id, 0)
            } else {
                let plan = plan_in(store, tenant, params, now, &summariser, &changed)?;
                apply_in(store, tenant, params, &plan, now, &run_id, changed.len())
            }
        })
        .await
        .map_err(|e| e.to_string())
}

fn outcome(plan: &Plan, run_id: String, dry_run: bool, skipped_changed: usize) -> Outcome {
    Outcome {
        run_id,
        dry_run,
        consolidated_episodes: plan.episodes.len(),
        new_semantic_facts: plan.facts.iter().filter(|f| f.new).count(),
        updated_semantic_facts: plan.facts.iter().filter(|f| !f.new).count(),
        new_procedural_rules: plan.rules.iter().filter(|r| r.existing.is_none()).count(),
        updated_procedural_rules: plan.rules.iter().filter(|r| r.existing.is_some()).count(),
        remaining_episodes: plan.remaining_episodes,
        skipped_changed,
    }
}

/// Records the value each changed property had before the run, for undo.
struct Changes<'a> {
    store: &'a mut GraphStore,
    tenant: &'a str,
    restores: Vec<serde_json::Value>,
}

impl Changes<'_> {
    fn set(&mut self, id: NodeId, key: &str, value: PropertyValue) -> Result<(), String> {
        let old = self.store.node_property(id, key);
        self.restores.push(serde_json::json!({
            "node": id.as_u64(),
            "key": key,
            "old": old,
        }));
        self.store
            .set_node_property(self.tenant, id, key, value)
            .map_err(|e| format!("could not set `{key}` on node {id}: {e}"))
    }
}

fn apply_in(
    store: &mut GraphStore,
    tenant: &str,
    params: &ConsolidateParams,
    plan: &Plan,
    now: i64,
    run_id: &str,
    skipped_changed: usize,
) -> Result<Outcome, String> {
    if run_id.trim().is_empty() {
        return Err("run_id must not be empty".into());
    }
    if find_run(store, tenant, run_id).is_some() {
        return Err(format!("run `{run_id}` already exists"));
    }
    let stamp = |s: &str| PropertyValue::String(s.to_owned());
    let mut changes = Changes {
        store,
        tenant,
        restores: Vec::new(),
    };

    for f in &plan.facts {
        if changes
            .store
            .node_property(f.fact, "base_confidence")
            .is_none()
        {
            changes.set(
                f.fact,
                "base_confidence",
                PropertyValue::Float(f.base_confidence),
            )?;
        }
        changes.set(f.fact, "confidence", PropertyValue::Float(f.confidence))?;
        changes.set(
            f.fact,
            "source_count",
            PropertyValue::Integer(f.sources as i64),
        )?;
        changes.set(f.fact, "last_verified", PropertyValue::Integer(now))?;
        if f.new {
            changes.set(f.fact, "promoted_at", PropertyValue::Integer(now))?;
        }
    }

    for rule in &plan.rules {
        let tool_plan = serde_json::json!({ "tools": rule.tools, "targets": rule.targets });
        let mut aggregates = vec![
            (
                "support_count",
                PropertyValue::Integer(rule.support_count as i64),
            ),
            ("mean_reward", PropertyValue::Float(rule.mean_reward)),
            ("intent_pattern", stamp(&rule.intent_pattern)),
            ("last_used", PropertyValue::Integer(now)),
        ];
        if let Some(latency) = rule.mean_latency_ms {
            aggregates.push(("mean_latency_ms", PropertyValue::Float(latency)));
        }
        let id = match rule.existing {
            Some(id) => {
                for (key, value) in aggregates {
                    changes.set(id, key, value)?;
                }
                id
            }
            None => {
                let mut fields: Vec<(&str, PropertyValue)> = vec![
                    ("tenant", stamp(tenant)),
                    ("rule_id", stamp(&rule.rule_id)),
                    ("tool_plan", stamp(&tool_plan.to_string())),
                    ("status", stamp(STATUS_CANDIDATE)),
                    ("verified_uses", PropertyValue::Integer(0)),
                    ("tier", stamp("hot")),
                    ("created_at", PropertyValue::Integer(now)),
                    (RUN_PROPERTY, stamp(run_id)),
                ];
                if let Some(ns) = &rule.namespace {
                    fields.push(("namespace", stamp(ns)));
                }
                fields.extend(aggregates);
                create_node(changes.store, tenant, labels::PROCEDURAL_RULE, fields)?
            }
        };
        for &episode in &rule.episodes {
            let properties: PropertyMap = [(RUN_PROPERTY.to_string(), stamp(run_id))].into();
            changes
                .store
                .create_edge_with_properties(
                    id,
                    episode,
                    EdgeType::new(labels::DISTILLED_FROM),
                    properties,
                )
                .map_err(|e| format!("could not link rule to episode {episode}: {e}"))?;
        }
    }

    for &(episode, _) in &plan.episodes {
        changes.set(episode, CONSOLIDATED_AT, PropertyValue::Integer(now))?;
        changes.set(episode, RUN_PROPERTY, stamp(run_id))?;
    }

    let done = outcome(plan, run_id.to_owned(), false, skipped_changed);
    let policy = &params.policy;
    let record_params = serde_json::json!({
        "scope": { "sessions": params.sessions, "namespace": params.namespace },
        "min_sources": policy.min_sources,
        "min_support": policy.min_support,
        "min_reward": policy.min_reward,
        "max_episodes": policy.max_episodes,
        "min_age_ms": policy.min_age_ms,
        "independent_by": policy.independent_by.name(),
        "dry_run": false,
    });
    let counts = serde_json::json!({
        "episodes_consolidated": done.consolidated_episodes,
        "facts_promoted": done.new_semantic_facts,
        "facts_updated": done.updated_semantic_facts,
        "rules_created": done.new_procedural_rules,
        "rules_updated": done.updated_procedural_rules,
        "episodes_remaining": done.remaining_episodes,
        "episodes_skipped_changed": done.skipped_changed,
    });
    let restores = serde_json::Value::Array(std::mem::take(&mut changes.restores));
    create_node(
        changes.store,
        tenant,
        labels::CONSOLIDATION_RUN,
        vec![
            ("schema", stamp(RUN_SCHEMA)),
            ("run_id", stamp(run_id)),
            ("tenant", stamp(tenant)),
            ("status", stamp(RUN_COMMITTED)),
            ("started_at", PropertyValue::Integer(now)),
            ("finished_at", PropertyValue::Integer(now)),
            ("params", stamp(&record_params.to_string())),
            ("counts", stamp(&counts.to_string())),
            ("restores", stamp(&restores.to_string())),
        ],
    )?;
    Ok(done)
}

// ------------------------------------------------------------------ undo --

/// Undo `tenant`'s run `run_id` inside a transaction the caller holds: delete
/// the rules and edges it created, put back every property it changed, and
/// mark its record `undone`. Works from the graph alone, so after a restart
/// too. Only the tenant's latest run that is not undone can be undone.
pub fn undo_in(
    store: &mut GraphStore,
    tenant: &str,
    run_id: &str,
    now: i64,
) -> Result<Undone, String> {
    let Some(record) = find_run(store, tenant, run_id) else {
        return Err(format!(
            "no consolidation run `{run_id}` for tenant `{tenant}`"
        ));
    };
    if string_property(store, record, "status").as_deref() == Some(RUN_UNDONE) {
        return Err(format!("run `{run_id}` is already undone"));
    }
    let later = runs(store, tenant)
        .into_iter()
        .skip_while(|&r| r != record)
        .skip(1)
        .filter(|&r| string_property(store, r, "status").as_deref() != Some(RUN_UNDONE))
        .filter_map(|r| string_property(store, r, "run_id"))
        .next();
    if let Some(later) = later {
        return Err(format!(
            "run `{later}` came after `{run_id}` and is not undone; undo it first"
        ));
    }
    let restores: Vec<serde_json::Value> = string_property(store, record, "restores")
        .and_then(|s| serde_json::from_str(&s).ok())
        .ok_or_else(|| format!("run `{run_id}` has an unreadable restore list"))?;

    let mut out = Undone {
        run_id: run_id.to_owned(),
        ..Undone::default()
    };
    // Edges it created: every DISTILLED_FROM it tagged, to new and old rules.
    let tagged = |store: &GraphStore, edge| {
        matches!(store.edge_property(edge, RUN_PROPERTY),
                 Some(PropertyValue::String(r)) if r == run_id)
    };
    let edges: Vec<_> = store
        .get_edges_by_type(&EdgeType::new(labels::DISTILLED_FROM))
        .into_iter()
        .map(|e| e.id)
        .filter(|&e| tagged(store, e))
        .collect();
    for edge in edges {
        store
            .delete_edge(edge)
            .map_err(|e| format!("could not delete edge {edge}: {e}"))?;
        out.deleted_edges += 1;
    }
    // Nodes it created.
    let mut created: Vec<NodeId> = store
        .nodes_with_label(&Label::new(labels::PROCEDURAL_RULE))
        .map(|ids| ids.iter().copied().collect())
        .unwrap_or_default();
    created.retain(|&id| string_property(store, id, RUN_PROPERTY).as_deref() == Some(run_id));
    created.sort_unstable();
    for id in created {
        store
            .delete_node(tenant, id)
            .map_err(|e| format!("could not delete rule {id}: {e}"))?;
        out.deleted_rules += 1;
    }
    // Properties it changed, last change first.
    for entry in restores.iter().rev() {
        let node = entry
            .get("node")
            .and_then(serde_json::Value::as_u64)
            .map(NodeId::new)
            .ok_or_else(|| format!("run `{run_id}` has a restore without a node"))?;
        let key = entry
            .get("key")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("run `{run_id}` has a restore without a key"))?;
        let old: Option<PropertyValue> = match entry.get("old") {
            None | Some(serde_json::Value::Null) => None,
            Some(v) => Some(
                serde_json::from_value(v.clone())
                    .map_err(|e| format!("run `{run_id}`: unreadable old value: {e}"))?,
            ),
        };
        if !store.has_node(node) {
            // Deleted since, by retention or by hand: nothing to put back.
            continue;
        }
        store
            .set_node_property(tenant, node, key, old.unwrap_or(PropertyValue::Null))
            .map_err(|e| format!("could not restore `{key}` on node {node}: {e}"))?;
        out.restored_properties += 1;
    }
    for (key, value) in [
        ("status", PropertyValue::String(RUN_UNDONE.into())),
        ("undone_at", PropertyValue::Integer(now)),
    ] {
        store
            .set_node_property(tenant, record, key, value)
            .map_err(|e| format!("could not mark run `{run_id}` undone: {e}"))?;
    }
    Ok(out)
}

/// [`undo_in`] as one persisted transaction.
pub async fn undo(
    writer: &PersistedWriter,
    tenant: &str,
    run_id: &str,
    now: i64,
) -> Result<Undone, String> {
    writer
        .write(tenant, |store| undo_in(store, tenant, run_id, now))
        .await
        .map_err(|e| e.to_string())
}

/// `tenant`'s run records, oldest first.
pub fn runs(store: &GraphStore, tenant: &str) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = store
        .nodes_with_label(&Label::new(labels::CONSOLIDATION_RUN))
        .map(|ids| ids.iter().copied().collect())
        .unwrap_or_default();
    out.retain(|&id| node_tenant(store, id) == tenant);
    out.sort_unstable_by_key(|&id| (int_property(store, id, "started_at"), id));
    out
}

fn find_run(store: &GraphStore, tenant: &str, run_id: &str) -> Option<NodeId> {
    runs(store, tenant)
        .into_iter()
        .find(|&id| string_property(store, id, "run_id").as_deref() == Some(run_id))
}

// --------------------------------------------------------------- helpers --

fn create_node(
    store: &mut GraphStore,
    tenant: &str,
    label: &str,
    fields: Vec<(&str, PropertyValue)>,
) -> Result<NodeId, String> {
    store
        .admit_node()
        .map_err(|e| format!("could not store {label}: {e}"))?;
    let id = store.create_node(label);
    for (key, value) in fields {
        store
            .set_node_property(tenant, id, key, value)
            .map_err(|e| format!("could not store {label} field `{key}`: {e}"))?;
    }
    Ok(id)
}

/// The rule id of a group: a hash of tenant, namespace, tools and targets.
fn rule_id(tenant: &str, namespace: Option<&str>, tools: &[String], targets: &[String]) -> String {
    let key = serde_json::json!([tenant, namespace, tools, targets]).to_string();
    let digest = Sha256::digest(key.as_bytes());
    let hex: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("rule-{hex}")
}

fn find_rule(store: &GraphStore, tenant: &str, rule_id: &str) -> Option<NodeId> {
    store
        .nodes_with_label(&Label::new(labels::PROCEDURAL_RULE))?
        .iter()
        .copied()
        .filter(|&id| node_tenant(store, id) == tenant)
        .filter(|&id| string_property(store, id, "rule_id").as_deref() == Some(rule_id))
        .min()
}

fn distilled_from(store: &GraphStore, rule: NodeId) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = store
        .get_outgoing_edge_targets_owned(rule)
        .into_iter()
        .filter(|(_, _, _, t)| t.as_str() == labels::DISTILLED_FROM)
        .map(|(_, _, target, _)| target)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The kinds of what an episode mentions: an `AgentEntity`'s `kind`, a
/// domain node's labels. Sorted and distinct.
fn target_kinds(store: &GraphStore, episode: NodeId) -> Vec<String> {
    let mut kinds = BTreeSet::new();
    for (_, _, target, t) in store.get_outgoing_edge_targets_owned(episode) {
        if t.as_str() != labels::MENTIONS {
            continue;
        }
        let Some(node) = store.get_node(target) else {
            continue;
        };
        if node.labels.iter().any(|l| l.as_str() == labels::ENTITY) {
            if let Some(kind) = string_property(store, target, "kind") {
                kinds.insert(kind);
            }
        } else {
            kinds.extend(node.labels.iter().map(|l| l.as_str().to_owned()));
        }
    }
    kinds.into_iter().collect()
}

fn active_facts_supported_by(store: &GraphStore, episode: NodeId) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = store
        .get_incoming_edge_sources_owned(episode)
        .into_iter()
        .filter(|(_, fact, _, t)| {
            t.as_str() == labels::SUPPORTED_BY
                && has_label(store, *fact, labels::FACT)
                && string_property(store, *fact, "status").as_deref() == Some(STATUS_ACTIVE)
        })
        .map(|(_, fact, _, _)| fact)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

fn supporting_episodes(store: &GraphStore, fact: NodeId) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = store
        .get_outgoing_edge_targets_owned(fact)
        .into_iter()
        .filter(|(_, _, target, t)| {
            t.as_str() == labels::SUPPORTED_BY && has_label(store, *target, labels::EPISODE)
        })
        .map(|(_, _, target, _)| target)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

fn mean(values: &[f64]) -> Option<f64> {
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

/// Whose memory a node is: its `tenant` stamp, or `default` without one.
fn node_tenant(store: &GraphStore, id: NodeId) -> String {
    string_property(store, id, "tenant").unwrap_or_else(|| UNSTAMPED_TENANT.to_owned())
}

/// Hot: `tier` is `hot` or absent. An archived episode's payload has moved
/// out (#2244), so it is not read again here.
fn is_hot(store: &GraphStore, id: NodeId) -> bool {
    string_property(store, id, "tier").is_none_or(|t| t == "hot")
}

fn has_label(store: &GraphStore, id: NodeId, label: &str) -> bool {
    store
        .get_node(id)
        .is_some_and(|n| n.labels.iter().any(|l| l.as_str() == label))
}

fn string_property(store: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::String(s)) => Some(s),
        _ => None,
    }
}

fn int_property(store: &GraphStore, id: NodeId, key: &str) -> Option<i64> {
    match store.node_property(id, key) {
        Some(PropertyValue::Integer(n)) => Some(n),
        _ => None,
    }
}

fn float_property(store: &GraphStore, id: NodeId, key: &str) -> Option<f64> {
    match store.node_property(id, key) {
        Some(PropertyValue::Float(f)) => Some(f),
        Some(PropertyValue::Integer(n)) => Some(n as f64),
        _ => None,
    }
}

fn string_list(store: &GraphStore, id: NodeId, key: &str) -> Vec<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::Array(items)) => items
            .into_iter()
            .filter_map(|v| match v {
                PropertyValue::String(s) => Some(s),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::smriti::{self, EpisodeInput, RecallQuery, RelationInput, RememberInput};

    const TENANT: &str = UNSTAMPED_TENANT;
    const NOW: i64 = 1_800_000_000_000;

    fn episode(session: &str, content: &str) -> EpisodeInput {
        EpisodeInput {
            session_id: session.into(),
            content: content.into(),
            observed_at: Some(NOW - 10_000),
            ..EpisodeInput::default()
        }
    }

    /// `session` says the patient is allergic to penicillin.
    fn allergy(s: &mut GraphStore, session: &str) -> NodeId {
        let input = RememberInput {
            episode: episode(session, "The patient is allergic to penicillin"),
            relations: vec![RelationInput {
                subject: "patient".into(),
                relation: "allergic_to".into(),
                object: "penicillin".into(),
                confidence: Some(0.6),
                ..RelationInput::default()
            }],
            ..RememberInput::default()
        };
        smriti::remember_in(s, TENANT, &input, NOW - 10_000)
            .unwrap()
            .episode_id
    }

    /// `session` ran `tools` for `task` and scored `reward`.
    fn trajectory(s: &mut GraphStore, session: &str, task: &str, reward: f64) -> NodeId {
        let mut e = episode(session, task);
        e.task = Some(task.into());
        e.tools = vec!["search".into(), "summarise".into()];
        e.reward = Some(reward);
        e.latency_ms = Some(100.0);
        smriti::remember_in(
            s,
            TENANT,
            &RememberInput {
                episode: e,
                ..RememberInput::default()
            },
            NOW - 10_000,
        )
        .unwrap()
        .episode_id
    }

    fn params() -> ConsolidateParams {
        ConsolidateParams::default()
    }

    fn run(s: &mut GraphStore, params: &ConsolidateParams, run_id: &str) -> Outcome {
        consolidate_in(s, TENANT, params, NOW, run_id, &CommonWords).unwrap()
    }

    fn fact_of(s: &GraphStore) -> NodeId {
        let facts = s.nodes_with_label(&Label::new(labels::FACT)).unwrap();
        assert_eq!(facts.len(), 1);
        *facts.iter().next().unwrap()
    }

    fn rules(s: &GraphStore) -> Vec<NodeId> {
        s.nodes_with_label(&Label::new(labels::PROCEDURAL_RULE))
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Every node's properties, by id: what undo has to put back.
    fn snapshot(s: &GraphStore) -> BTreeMap<u64, BTreeMap<String, String>> {
        s.all_nodes()
            .into_iter()
            .map(|n| {
                let props = n
                    .properties
                    .iter()
                    .map(|(k, v)| (k.to_string(), format!("{v:?}")))
                    .collect();
                (n.id.as_u64(), props)
            })
            .collect()
    }

    #[test]
    fn one_session_repeating_a_fact_is_not_independent_support() {
        let mut s = GraphStore::new();
        for _ in 0..5 {
            allergy(&mut s, "session-1");
        }
        let fact = fact_of(&s);
        let done = run(&mut s, &params(), "run-1");
        assert_eq!(done.new_semantic_facts, 0);
        assert_eq!(done.consolidated_episodes, 0);
        assert!(s.node_property(fact, "promoted_at").is_none());
    }

    #[test]
    fn three_sessions_promote_the_fact_and_retire_its_episodes() {
        let mut s = GraphStore::new();
        let episodes: Vec<NodeId> = ["s1", "s2", "s3"]
            .iter()
            .map(|session| allergy(&mut s, session))
            .collect();
        let fact = fact_of(&s);
        let done = run(&mut s, &params(), "run-1");
        assert_eq!(done.new_semantic_facts, 1);
        assert_eq!(done.consolidated_episodes, 3);
        assert_eq!(int_property(&s, fact, "source_count"), Some(3));
        let confidence = float_property(&s, fact, "confidence").unwrap();
        assert!(
            (confidence - (1.0 - 0.4f64.powi(3))).abs() < 1e-9,
            "{confidence}"
        );
        assert_eq!(float_property(&s, fact, "base_confidence"), Some(0.6));
        for e in episodes {
            assert_eq!(int_property(&s, e, CONSOLIDATED_AT), Some(NOW));
            assert_eq!(
                string_property(&s, e, RUN_PROPERTY).as_deref(),
                Some("run-1")
            );
        }

        // Nothing new: a second run changes nothing.
        let again = run(&mut s, &params(), "run-2");
        assert_eq!(again.consolidated_episodes, 0);
        assert_eq!(again.new_semantic_facts + again.updated_semantic_facts, 0);
    }

    #[test]
    fn independence_by_agent_counts_agents_not_sessions() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            allergy(&mut s, session);
        }
        let mut p = params();
        p.policy.independent_by = SourceKey::Agent;
        // No episode names an agent, so each falls back to its session.
        assert_eq!(run(&mut s, &p, "r").new_semantic_facts, 1);
    }

    #[test]
    fn trajectories_become_a_rule_with_provenance() {
        let mut s = GraphStore::new();
        let episodes: Vec<NodeId> = [
            ("s1", "find the latest trial results"),
            ("s2", "find trial results for aspirin"),
            ("s3", "find recent trial results"),
        ]
        .iter()
        .map(|(session, task)| trajectory(&mut s, session, task, 0.9))
        .collect();
        let done = run(&mut s, &params(), "run-1");
        assert_eq!(done.new_procedural_rules, 1);
        assert_eq!(done.consolidated_episodes, 3);
        let rule = rules(&s)[0];
        assert_eq!(
            string_property(&s, rule, "intent_pattern").as_deref(),
            Some("find trial results")
        );
        assert_eq!(
            string_property(&s, rule, "status").as_deref(),
            Some(STATUS_CANDIDATE)
        );
        assert_eq!(int_property(&s, rule, "support_count"), Some(3));
        assert_eq!(int_property(&s, rule, "verified_uses"), Some(0));
        let mut linked = distilled_from(&s, rule);
        linked.sort_unstable();
        let mut expected = episodes.clone();
        expected.sort_unstable();
        assert_eq!(linked, expected);
    }

    #[test]
    fn a_rule_needs_support_and_reward() {
        let mut s = GraphStore::new();
        trajectory(&mut s, "s1", "a", 0.9);
        trajectory(&mut s, "s2", "a", 0.9);
        assert_eq!(run(&mut s, &params(), "r1").new_procedural_rules, 0);

        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            trajectory(&mut s, session, "a", 0.2);
        }
        let done = run(&mut s, &params(), "r1");
        assert_eq!(done.new_procedural_rules, 0);
        assert_eq!(done.consolidated_episodes, 0);
        assert!(rules(&s).is_empty());
    }

    #[test]
    fn a_dry_run_writes_nothing() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            allergy(&mut s, session);
            trajectory(&mut s, session, "find trial results", 0.9);
        }
        let before = snapshot(&s);
        let edges = s.edge_count();
        let mut p = params();
        p.dry_run = true;
        let planned = run(&mut s, &p, "unused");
        assert!(planned.dry_run);
        assert_eq!(planned.new_semantic_facts, 1);
        assert_eq!(planned.new_procedural_rules, 1);
        assert_eq!(planned.consolidated_episodes, 6);
        assert_eq!(snapshot(&s), before);
        assert_eq!(s.edge_count(), edges);
        assert!(runs(&s, TENANT).is_empty());
    }

    #[test]
    fn undo_puts_back_exactly_what_was_there() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            allergy(&mut s, session);
            trajectory(&mut s, session, "find trial results", 0.9);
        }
        let before = snapshot(&s);
        let edges = s.edge_count();
        let done = run(&mut s, &params(), "run-1");
        assert_eq!(done.new_procedural_rules, 1);

        let undone = undo_in(&mut s, TENANT, "run-1", NOW + 1).unwrap();
        assert_eq!(undone.deleted_rules, 1);
        assert_eq!(undone.deleted_edges, 3);
        assert!(rules(&s).is_empty());
        assert_eq!(s.edge_count(), edges);
        // Only the run's own record is left, marked undone.
        let mut after = snapshot(&s);
        let record = find_run(&s, TENANT, "run-1").unwrap();
        assert_eq!(
            string_property(&s, record, "status").as_deref(),
            Some(RUN_UNDONE)
        );
        after.remove(&record.as_u64());
        assert_eq!(after, before);

        // Undone twice: refused. And the episodes consolidate again.
        assert!(undo_in(&mut s, TENANT, "run-1", NOW + 2).is_err());
        assert_eq!(run(&mut s, &params(), "run-2").consolidated_episodes, 6);
    }

    #[test]
    fn a_later_run_reuses_the_rule_and_blocks_undoing_an_earlier_one() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            trajectory(&mut s, session, "find trial results", 0.9);
        }
        run(&mut s, &params(), "run-1");
        let rule = rules(&s)[0];
        let fourth = trajectory(&mut s, "s4", "find trial results", 0.8);
        let done = run(&mut s, &params(), "run-2");
        assert_eq!(done.new_procedural_rules, 0);
        assert_eq!(done.updated_procedural_rules, 1);
        assert_eq!(rules(&s), vec![rule]);
        assert_eq!(int_property(&s, rule, "support_count"), Some(4));
        assert!(distilled_from(&s, rule).contains(&fourth));

        let err = undo_in(&mut s, TENANT, "run-1", NOW + 1).unwrap_err();
        assert!(err.contains("run-2"), "{err}");
        undo_in(&mut s, TENANT, "run-2", NOW + 1).unwrap();
        assert_eq!(int_property(&s, rule, "support_count"), Some(3));
        assert!(!distilled_from(&s, rule).contains(&fourth));
        undo_in(&mut s, TENANT, "run-1", NOW + 2).unwrap();
        assert!(rules(&s).is_empty());
    }

    #[test]
    fn recall_leaves_consolidated_episodes_out_unless_asked() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            allergy(&mut s, session);
        }
        let query = RecallQuery {
            text: Some("allergic penicillin".into()),
            k: 50,
            max_hops: 0,
            ..RecallQuery::default()
        };
        let episodic = |s: &GraphStore, q: &RecallQuery| {
            smriti::recall(s, q)
                .unwrap()
                .into_iter()
                .filter(|r| has_label(s, r.node_id, labels::EPISODE))
                .count()
        };
        assert_eq!(episodic(&s, &query), 3);
        run(&mut s, &params(), "run-1");
        assert_eq!(episodic(&s, &query), 0);
        // The fact is still recalled, and still names its episodes.
        let fact = fact_of(&s);
        let found = smriti::recall(&s, &query).unwrap();
        let hit = found.iter().find(|r| r.node_id == fact).unwrap();
        assert!(hit.provenance_episode.is_some());
        let all = RecallQuery {
            include_consolidated: true,
            ..query
        };
        assert_eq!(episodic(&s, &all), 3);
    }

    #[test]
    fn other_tenants_are_not_touched() {
        let mut s = GraphStore::new();
        for session in ["s1", "s2", "s3"] {
            allergy(&mut s, session);
        }
        let before = snapshot(&s);
        let done = consolidate_in(&mut s, "tenant-b", &params(), NOW, "r", &CommonWords).unwrap();
        assert_eq!(done.consolidated_episodes, 0);
        // Only the empty run's own record was written.
        assert_eq!(s.node_count(), before.len() + 1);
    }

    #[test]
    fn common_words_and_decay() {
        let tasks = vec!["Find the trial".to_string(), "find a trial now".to_string()];
        assert_eq!(CommonWords.intent_pattern(&tasks, &[]), "find trial");
        let tools = vec!["a".to_string(), "b".to_string()];
        assert_eq!(CommonWords.intent_pattern(&[], &tools), "a -> b");
        assert_eq!(decayed_confidence(0.8, 0, 0, DAY_MS), 0.8);
        assert!((decayed_confidence(0.8, 0, 30 * DAY_MS, 30 * DAY_MS) - 0.4).abs() < 1e-12);
        assert_eq!(decayed_confidence(0.8, 0, 99, 0), 0.8);
    }

    #[test]
    fn bad_policy_is_refused() {
        let mut s = GraphStore::new();
        let mut p = params();
        p.policy.min_reward = 2.0;
        assert!(consolidate_in(&mut s, TENANT, &p, NOW, "r", &CommonWords).is_err());
        assert_eq!(s.node_count(), 0);
    }
}
