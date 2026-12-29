//! Execution-trace-guided empty-result and budget-cliff NLQ query repair (#2588).
//!
//! Static parse/validation repair handles queries that fail to compile. When a
//! syntactically and schema-valid query executes and returns `0` rows (or trips
//! a row-budget ceiling), a plain retry does not tell the model *which* physical
//! operator collapsed the stream from `N > 0` to `0`.
//!
//! This module feeds [`RepairWitness`] diagnostics back into regeneration. An
//! empty answer classified [`EmptyClassification::CorrectEmpty`] is returned as
//! it is, without a model call. How much this helps a real model is unmeasured.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::graph::GraphStore;
use crate::nlq::client::TokenUsage;
use crate::nlq::{NLQError, NLQPipeline, NLQResult};
use crate::query::ast::{BinaryOp, Clause, Direction, Expression, MatchClause, Query};
use crate::query::executor::profile::{EmptyClassification, RepairWitness, WitnessKind};
use crate::query::executor::RecordBatch;
use crate::query::QueryEngine;

/// Configuration for execution-trace-guided NLQ repair.
#[derive(Clone, Copy, Debug)]
pub struct TraceRepairConfig {
    /// Maximum regeneration attempts after the initial execution (`default = 2`).
    pub max_repair_attempts: usize,
}

impl Default for TraceRepairConfig {
    fn default() -> Self {
        Self {
            max_repair_attempts: 2,
        }
    }
}

/// Telemetry for one execution / regeneration step.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceRepairStep {
    pub attempt: usize,
    pub cypher: String,
    pub row_count: Option<usize>,
    pub error: Option<String>,
    pub witness: Option<RepairWitness>,
    pub constraint_violation: Option<String>,
}

/// Outcome of executing an NLQ translation with trace-guided repair.
#[derive(Clone, Debug)]
pub struct TraceRepairOutcome {
    pub final_cypher: String,
    pub batch: RecordBatch,
    /// Total execution attempts used (`1` when initial query succeeded or was `CorrectEmpty`).
    pub attempts: usize,
    /// `true` when a `0`-row or budget-cliff query was repaired to a valid answer.
    pub repaired: bool,
    /// Classification of the initial empty/budget witness, if one occurred.
    pub initial_classification: Option<EmptyClassification>,
    pub trace: Vec<TraceRepairStep>,
    pub usage: TokenUsage,
    pub llm_latency: Duration,
}

fn add_usage(acc: &mut TokenUsage, next: &TokenUsage) {
    acc.prompt_tokens = match (acc.prompt_tokens, next.prompt_tokens) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    acc.completion_tokens = match (acc.completion_tokens, next.completion_tokens) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    acc.total_tokens = match (acc.total_tokens, next.total_tokens) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
}

/// Check whether a candidate repaired `Query` repeats a banned dead orientation
/// or leaves an unjoined multi-component `CartesianProduct` after a budget cliff.
pub fn candidate_violates_witness(query: &Query, witness: &RepairWitness) -> Option<String> {
    let mut var_labels: BTreeMap<String, String> = BTreeMap::new();
    let mut directed_edges: Vec<(Option<String>, String, Option<String>)> = Vec::new();
    let mut components: Vec<BTreeSet<String>> = Vec::new();

    let mut inspect_match = |mc: &MatchClause| {
        for path in &mc.pattern.paths {
            let mut path_vars: BTreeSet<String> = BTreeSet::new();
            if let Some(v) = &path.start.variable {
                path_vars.insert(v.clone());
                if let Some(l) = path.start.labels.first() {
                    var_labels.entry(v.clone()).or_insert_with(|| l.as_str().to_string());
                }
            }
            let mut prev_lbl = path
                .start
                .variable
                .as_ref()
                .and_then(|v| var_labels.get(v).cloned())
                .or_else(|| path.start.labels.first().map(|l| l.as_str().to_string()));

            for seg in &path.segments {
                if let Some(v) = &seg.node.variable {
                    path_vars.insert(v.clone());
                    if let Some(l) = seg.node.labels.first() {
                        var_labels.entry(v.clone()).or_insert_with(|| l.as_str().to_string());
                    }
                }
                let next_lbl = seg
                    .node
                    .variable
                    .as_ref()
                    .and_then(|v| var_labels.get(v).cloned())
                    .or_else(|| seg.node.labels.first().map(|l| l.as_str().to_string()));

                for et in &seg.edge.types {
                    match seg.edge.direction {
                        Direction::Outgoing => {
                            directed_edges.push((
                                prev_lbl.clone(),
                                et.as_str().to_string(),
                                next_lbl.clone(),
                            ));
                        }
                        Direction::Incoming => {
                            directed_edges.push((
                                next_lbl.clone(),
                                et.as_str().to_string(),
                                prev_lbl.clone(),
                            ));
                        }
                        Direction::Both => {}
                    }
                }
                prev_lbl = next_lbl;
            }
            if !path_vars.is_empty() {
                components.push(path_vars);
            }
        }
    };

    if query.needs_clause_pipeline {
        for c in &query.clauses {
            if let Clause::Match(mc) = c {
                inspect_match(mc);
            }
        }
    } else {
        for mc in &query.match_clauses {
            inspect_match(mc);
        }
    }

    // 1. Check banned dead `(src_label, edge_type, dst_label)` orientations.
    for (s_opt, et, d_opt) in &directed_edges {
        if let (Some(s), Some(d)) = (s_opt, d_opt) {
            if witness
                .banned_orientations
                .iter()
                .any(|(bs, bt, bd)| bs == s && bt == et && bd == d)
            {
                return Some(format!(
                    "candidate repeats banned dead orientation (:{s})-[:{et}]->(:{d})"
                ));
            }
        }
    }

    // 2. If the failure was a CartesianProduct budget cliff, ensure multiple
    //    pattern components are connected either by shared variables or a WHERE equality join.
    if matches!(witness.kind, WitnessKind::BudgetCliff { .. })
        && witness.cliff_operator == "CartesianProduct"
        && components.len() > 1
    {
        // Merge components sharing variables or joined via `a.k = b.k` in WHERE.
        let mut join_pairs: Vec<(String, String)> = Vec::new();
        fn collect_var_joins(e: &Expression, out: &mut Vec<(String, String)>) {
            match e {
                Expression::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } => {
                    let lvar = match &**left {
                        Expression::Variable(v) => Some(v.clone()),
                        Expression::Property { variable, .. } => Some(variable.clone()),
                        _ => None,
                    };
                    let rvar = match &**right {
                        Expression::Variable(v) => Some(v.clone()),
                        Expression::Property { variable, .. } => Some(variable.clone()),
                        _ => None,
                    };
                    if let (Some(lv), Some(rv)) = (lvar, rvar) {
                        if lv != rv {
                            out.push((lv, rv));
                        }
                    }
                }
                Expression::Binary { left, right, .. } => {
                    collect_var_joins(left, out);
                    collect_var_joins(right, out);
                }
                _ => {}
            }
        }
        if let Some(wc) = &query.where_clause {
            collect_var_joins(&wc.predicate, &mut join_pairs);
        }
        if query.needs_clause_pipeline {
            for c in &query.clauses {
                if let Clause::Where(wc) = c {
                    collect_var_joins(&wc.predicate, &mut join_pairs);
                }
            }
        }

        let mut merged = components;
        loop {
            let mut did_merge = false;
            'outer: for i in 0..merged.len() {
                for j in (i + 1)..merged.len() {
                    let shares_var = !merged[i].is_disjoint(&merged[j]);
                    let joined_in_where = join_pairs.iter().any(|(u, v)| {
                        (merged[i].contains(u) && merged[j].contains(v))
                            || (merged[i].contains(v) && merged[j].contains(u))
                    });
                    if shares_var || joined_in_where {
                        let right = merged.remove(j);
                        merged[i].extend(right);
                        did_merge = true;
                        break 'outer;
                    }
                }
            }
            if !did_merge {
                break;
            }
        }
        if merged.len() > 1 {
            return Some(
                "candidate still contains disconnected MATCH components (CartesianProduct)"
                    .to_string(),
            );
        }
    }

    None
}

/// Format a structured feedback-constrained regeneration prompt from a [`RepairWitness`].
pub fn build_trace_repair_prompt(
    question: &str,
    schema_summary: &str,
    failed_cypher: &str,
    witness: &RepairWitness,
    prior_violation: Option<&str>,
    want_json: bool,
) -> String {
    let mut diag = String::new();
    match &witness.kind {
        WitnessKind::ZeroRowLeaf => {
            diag.push_str(&format!(
                "- Execution returned 0 rows at leaf operator `{}` (`{}`).\n",
                witness.cliff_operator, witness.cliff_details
            ));
        }
        WitnessKind::ZeroRowCliff => {
            let upstream = witness
                .child_rows
                .iter()
                .map(|(op, rows)| format!("{op}={rows} rows"))
                .collect::<Vec<_>>()
                .join(", ");
            diag.push_str(&format!(
                "- Execution collapsed from [{upstream}] to 0 rows at `{}` (`{}`).\n",
                witness.cliff_operator, witness.cliff_details
            ));
        }
        WitnessKind::BudgetCliff { cliff } => {
            diag.push_str(&format!(
                "- Execution aborted on row budget ceiling ({} rows > limit {}) at `{}`.\n\
                 - Connect all MATCH patterns through explicit relationship hops or shared variables; do NOT leave disconnected comma-separated node scans.\n",
                cliff.produced_rows, cliff.budget_limit, cliff.operator
            ));
        }
    }

    if !witness.banned_orientations.is_empty() {
        let banned = witness
            .banned_orientations
            .iter()
            .map(|(s, t, d)| format!("(:{s})-[:{t}]->(:{d})"))
            .collect::<Vec<_>>()
            .join(", ");
        diag.push_str(&format!(
            "- BANNED DEAD EDGE ORIENTATIONS (0 edges exist in this direction — DO NOT repeat): {banned}\n"
        ));
    }

    for eh in &witness.edge_hints {
        if !eh.live_orientations.is_empty() {
            let live = eh
                .live_orientations
                .iter()
                .map(|(s, t, d)| format!("(:{s})-[:{t}]->(:{d})"))
                .collect::<Vec<_>>()
                .join(", ");
            diag.push_str(&format!(
                "- VERIFIED LIVE ORIENTATIONS in store for `{}`: {live}\n",
                eh.edge_type
            ));
        }
        if !eh.two_hop_bridges.is_empty() {
            diag.push_str(&format!(
                "- VERIFIED 2-HOP BRIDGES connecting those labels: {}\n",
                eh.two_hop_bridges.join("; ")
            ));
        }
    }

    for ph in &witness.property_hints {
        let target = match &ph.label {
            Some(l) => format!(":{l}.{}", ph.property),
            None => ph.property.clone(),
        };
        diag.push_str(&format!(
            "- Exact string filter `{target} = '{}'` matched 0 rows, but live near-matches exist: [{}]. \
               Relax exact equality to `toLower(n.{}) CONTAINS '{}'` (or match the exact canonical value shown).\n",
            ph.queried_value,
            ph.sample_matches.join(", "),
            ph.property,
            ph.queried_value.to_lowercase()
        ));
    }

    for (missing_lbl, near_lbls) in &witness.label_hints {
        diag.push_str(&format!(
            "- Label `:{missing_lbl}` has 0 nodes; use verified store label(s): {}\n",
            near_lbls
                .iter()
                .map(|l| format!(":{l}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    if let Some(v) = prior_violation {
        diag.push_str(&format!("- PREVIOUS REPAIR REJECTED: {v}\n"));
    }

    let output_rule = if want_json {
        "- Return ONLY a JSON object `{\"cypher\": \"...\"}` containing the repaired read-only Cypher query."
    } else {
        "- Return ONLY the repaired read-only Cypher query, no markdown, no explanations."
    };

    format!(
        "You are repairing a read-only Cypher query using execution-trace witness diagnostics.\n\n\
         Schema:\n{schema_summary}\n\n\
         Question: \"{question}\"\n\
         Previous Cypher: {failed_cypher}\n\n\
         Execution-Trace Witness:\n{diag}\n\
         Constraints:\n\
         - Never repeat any BANNED DEAD EDGE ORIENTATION.\n\
         - Preserve every entity and filter asked in the Question; never drop filters to fabricate rows.\n\
         {output_rule}"
    )
}

impl NLQPipeline {
    /// Translate `question` to read-only Cypher, execute it under trace/budget
    /// monitoring, and run feedback-constrained regeneration when a recoverable
    /// `0`-row or budget-cliff witness is observed (#2588).
    pub async fn translate_and_execute_with_trace_repair(
        &self,
        question: &str,
        schema_summary: &str,
        engine: &QueryEngine,
        store: &tokio::sync::RwLock<GraphStore>,
        config: &TraceRepairConfig,
    ) -> NLQResult<TraceRepairOutcome> {
        let initial = self.translate(question, schema_summary).await?;
        let mut outcome = self
            .repair_executed_query(
                question,
                schema_summary,
                &initial.cypher,
                engine,
                store,
                config,
            )
            .await?;
        add_usage(&mut outcome.usage, &initial.usage);
        outcome.llm_latency = outcome.llm_latency.saturating_add(initial.llm_latency);
        Ok(outcome)
    }

    /// Execute `initial_cypher` against `store` with [`RepairWitness`] extraction
    /// and perform up to `config.max_repair_attempts` feedback-constrained repairs
    /// if and only if the witness is classified as [`EmptyClassification::RecoverableFormulation`].
    ///
    /// Takes the lock, not a store reference: it is read-locked for each
    /// execution and free during model calls, so attempts may see different data.
    pub async fn repair_executed_query(
        &self,
        question: &str,
        schema_summary: &str,
        initial_cypher: &str,
        engine: &QueryEngine,
        store: &tokio::sync::RwLock<GraphStore>,
        config: &TraceRepairConfig,
    ) -> NLQResult<TraceRepairOutcome> {
        if !self.is_safe_query(initial_cypher) {
            return Err(NLQError::ValidationError(
                "Initial query contains write operations or failed to parse".to_string(),
            ));
        }

        let mut current_cypher = initial_cypher.to_string();
        let mut trace = Vec::new();
        let mut total_usage = TokenUsage::default();
        let mut total_latency = Duration::ZERO;
        let mut initial_classification = None;
        let mut last_batch = RecordBatch {
            records: Vec::new(),
            columns: Vec::new(),
            plan_hash: None,
        };

        let max_execs = config.max_repair_attempts.saturating_add(1);
        let mut prior_violation: Option<String> = None;

        for attempt in 1..=max_execs {
            // The guard lives only for the execution: the model call below can
            // take as long as the client timeout, and writers must not wait on it.
            let (row_count, err_msg, witness) = {
                let guard = crate::store_lock::read(store).await;
                match engine.execute_with_repair_witness(&current_cypher, &guard) {
                    Ok((batch, witness)) => {
                        let n = batch.records.len();
                        last_batch = batch;
                        (Some(n), None, witness)
                    }
                    Err((err, witness)) => (None, Some(err.to_string()), witness),
                }
            };

            if attempt == 1 {
                initial_classification = witness.as_ref().map(|w| w.classification);
            }

            trace.push(TraceRepairStep {
                attempt,
                cypher: current_cypher.clone(),
                row_count,
                error: err_msg.clone(),
                witness: witness.clone(),
                constraint_violation: prior_violation.take(),
            });

            // Non-empty execution succeeded!
            if let Some(n) = row_count {
                if n > 0 {
                    return Ok(TraceRepairOutcome {
                        final_cypher: current_cypher,
                        batch: last_batch,
                        attempts: attempt,
                        repaired: attempt > 1,
                        initial_classification,
                        trace,
                        usage: total_usage,
                        llm_latency: total_latency,
                    });
                }
            }

            // Decide whether to repair:
            // - On `CorrectEmpty`, keep the empty answer and do not call the model.
            // - If we exhausted `max_repair_attempts`, stop.
            let Some(ref w) = witness else {
                break;
            };
            if !w.is_recoverable() || attempt >= max_execs {
                break;
            }

            // Generate a witness-constrained candidate query.
            let prompt = build_trace_repair_prompt(
                question,
                schema_summary,
                &current_cypher,
                w,
                None,
                false,
            );
            let completion = self.client.complete(&prompt).await?;
            add_usage(&mut total_usage, &completion.usage);
            total_latency = total_latency.saturating_add(completion.latency);
            let candidate = Self::extract_cypher(&completion.text);

            match crate::query::parse_query(&candidate) {
                Ok(parsed) if !parsed.is_write() => {
                    if let Some(violation) = candidate_violates_witness(&parsed, w) {
                        // One immediate re-prompt naming the violated witness constraint if budget remains,
                        // else record the violation and stop without executing the banned query.
                        if attempt + 1 <= max_execs {
                            let retry_prompt = build_trace_repair_prompt(
                                question,
                                schema_summary,
                                &candidate,
                                w,
                                Some(&violation),
                                false,
                            );
                            let retry_comp = self.client.complete(&retry_prompt).await?;
                            add_usage(&mut total_usage, &retry_comp.usage);
                            total_latency = total_latency.saturating_add(retry_comp.latency);
                            let second_cand = Self::extract_cypher(&retry_comp.text);
                            if let Ok(parsed2) = crate::query::parse_query(&second_cand) {
                                if !parsed2.is_write()
                                    && candidate_violates_witness(&parsed2, w).is_none()
                                {
                                    current_cypher = second_cand;
                                    prior_violation = Some(violation);
                                    continue;
                                }
                            }
                        }
                        trace.push(TraceRepairStep {
                            attempt: attempt + 1,
                            cypher: candidate,
                            row_count: None,
                            error: None,
                            witness: None,
                            constraint_violation: Some(violation),
                        });
                        break;
                    }
                    current_cypher = candidate;
                }
                _ => {
                    trace.push(TraceRepairStep {
                        attempt: attempt + 1,
                        cypher: candidate,
                        row_count: None,
                        error: Some("regenerated candidate failed read-only validation".to_string()),
                        witness: None,
                        constraint_violation: None,
                    });
                    break;
                }
            }
        }

        if last_batch.records.is_empty() {
            if let Some(err) = trace.last().and_then(|s| s.error.clone()) {
                return Err(NLQError::ValidationError(err));
            }
        }

        Ok(TraceRepairOutcome {
            final_cypher: current_cypher,
            batch: last_batch,
            attempts: trace.len(),
            repaired: false,
            initial_classification,
            trace,
            usage: total_usage,
            llm_latency: total_latency,
        })
    }
}
