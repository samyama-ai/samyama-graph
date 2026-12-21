//! `compile_context`: one call that returns what an external agent should
//! know before it answers (#2133, Samyama Smriti Phase 5).
//!
//! An agent that is not run by this engine (Claude Code, LangGraph, a
//! microservice) asks with its own keys, a question and a token budget, and
//! gets back Markdown to put in its prompt:
//!
//! 1. **Facts** that match the question and are active now;
//! 2. **Procedures**: rules consolidation distilled (#2132) that match it;
//! 3. **Recent conversation**: the caller's own session, newest first,
//!    whether or not it matches, because recent turns are context.
//!
//! Everything is read through the reader's [`MemoryScope`], so another
//! agent's private memory never reaches the context (the acceptance test of
//! #2133). Each line carries the id of the memory node it came from, and the
//! ids are returned separately, so an answer built on the context can cite
//! them (AI-08 provenance).
//!
//! **Tokens are estimated, not counted**: four characters to a token, rounded
//! up. That is close for English with the common tokenizers and is not exact
//! for any of them; a caller with a tight hard limit should leave headroom.
//! The section order is the priority order: when the budget runs out, recent
//! conversation is cut first, then procedures, and facts last.

use crate::agent::smriti::{self, labels, memory_text, session_episodes, MemoryScope, RecallQuery};
use crate::graph::{GraphStore, Label, NodeId};

/// Characters per token for the estimate.
pub const CHARS_PER_TOKEN: usize = 4;
/// The most episodes of the session a context carries.
pub const MAX_RECENT: usize = 20;

/// What to compile.
#[derive(Clone, Debug, PartialEq)]
pub struct ContextQuery {
    /// Who is asking. At least one key must be set: an unscoped context
    /// would hand any caller everyone's memory.
    pub scope: MemoryScope,
    pub text: String,
    pub token_budget: usize,
}

/// The compiled context.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CompiledContext {
    pub markdown: String,
    pub facts_used: Vec<NodeId>,
    pub rules_used: Vec<NodeId>,
    pub episodes_used: Vec<NodeId>,
    /// The estimate of `markdown`'s length in tokens.
    pub token_count: usize,
    /// Memory that matched but did not fit the budget.
    pub left_out: usize,
}

/// Tokens in `text`, estimated: four characters to a token, rounded up.
pub fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(CHARS_PER_TOKEN)
}

/// Compile the context for `query`. See the module documentation.
pub fn compile_context(
    store: &GraphStore,
    query: &ContextQuery,
) -> Result<CompiledContext, String> {
    let scope = &query.scope;
    if [
        &scope.agent_id,
        &scope.session_id,
        &scope.user_id,
        &scope.namespace,
    ]
    .iter()
    .all(|k| k.as_deref().is_none_or(|v| v.trim().is_empty()))
    {
        return Err(
            "scope must name the caller: at least one of agent_id, session_id, \
                    user_id or namespace"
                .into(),
        );
    }
    if query.token_budget == 0 {
        return Err("token_budget must be at least 1".into());
    }

    // Facts and rules that match the question, best first. A question with
    // no words matches nothing, and the context is then the conversation.
    let (mut facts, mut rules) = (Vec::new(), Vec::new());
    if !query.text.trim().is_empty() {
        let matches = smriti::recall(
            store,
            &RecallQuery {
                text: Some(query.text.clone()),
                k: smriti::MAX_K,
                max_hops: 1,
                scope: Some(scope.clone()),
                ..RecallQuery::default()
            },
        )?;
        for hit in matches {
            if has(store, hit.node_id, labels::FACT) {
                facts.push(hit.node_id);
            } else if has(store, hit.node_id, labels::PROCEDURAL_RULE) {
                rules.push(hit.node_id);
            }
        }
    }
    let recent: Vec<NodeId> = scope
        .session_id
        .as_deref()
        .map(|session| session_episodes(store, scope, session))
        .unwrap_or_default()
        .into_iter()
        .take(MAX_RECENT)
        .map(|(id, _)| id)
        .collect();

    let mut out = CompiledContext::default();
    let mut body = String::new();
    let sections: [(&str, &Vec<NodeId>, usize); 3] = [
        ("Facts", &facts, 0),
        ("Procedures", &rules, 1),
        ("Recent conversation", &recent, 2),
    ];
    for (title, ids, slot) in sections {
        let heading = format!("## {title}\n");
        let mut wrote_heading = false;
        for &id in ids {
            let line = format!(
                "- {} (memory:{})\n",
                memory_text(store, id).trim(),
                id.as_u64()
            );
            let added = if wrote_heading {
                line.clone()
            } else {
                format!("{heading}{line}")
            };
            if estimate_tokens(&body) + estimate_tokens(&added) > query.token_budget {
                out.left_out += 1;
                continue;
            }
            body.push_str(&added);
            wrote_heading = true;
            match slot {
                0 => out.facts_used.push(id),
                1 => out.rules_used.push(id),
                _ => out.episodes_used.push(id),
            }
        }
        if wrote_heading {
            body.push('\n');
        }
    }
    out.markdown = body.trim_end().to_owned();
    out.token_count = estimate_tokens(&out.markdown);
    Ok(out)
}

fn has(store: &GraphStore, id: NodeId, label: &str) -> bool {
    store
        .get_node(id)
        .is_some_and(|n| n.labels.contains(&Label::new(label)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_estimate_rounds_up_and_counts_characters_not_bytes() {
        assert_eq!(estimate_tokens(""), 0);
        assert_eq!(estimate_tokens("abcd"), 1);
        assert_eq!(estimate_tokens("abcde"), 2);
        assert_eq!(estimate_tokens("éééé"), 1);
    }

    #[test]
    fn an_unscoped_context_is_refused() {
        let store = GraphStore::new();
        let query = ContextQuery {
            scope: MemoryScope::default(),
            text: "anything".into(),
            token_budget: 100,
        };
        assert!(compile_context(&store, &query)
            .unwrap_err()
            .contains("scope"));
    }
}
