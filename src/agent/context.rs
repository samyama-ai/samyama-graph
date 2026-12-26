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

    use crate::agent::smriti::{remember_in, EpisodeInput, RelationInput, RememberInput};

    fn note(store: &mut GraphStore, session: &str, agent: &str, at: i64, text: &str) -> NodeId {
        let input = RememberInput {
            episode: EpisodeInput {
                session_id: session.into(),
                content: format!("episode {text}"),
                agent_id: Some(agent.into()),
                observed_at: Some(at),
                ..EpisodeInput::default()
            },
            relations: vec![RelationInput {
                subject: "Orion".into(),
                relation: "note".into(),
                object: text.into(),
                ..RelationInput::default()
            }],
            ..RememberInput::default()
        };
        remember_in(store, "t", &input, at).unwrap().episode_id
    }

    fn ask(agent: &str, session: &str, text: &str, budget: usize) -> ContextQuery {
        ContextQuery {
            scope: MemoryScope {
                agent_id: Some(agent.into()),
                session_id: Some(session.into()),
                ..MemoryScope::default()
            },
            text: text.into(),
            token_budget: budget,
        }
    }

    #[test]
    fn the_session_is_read_newest_first_through_the_readers_scope() {
        let mut store = GraphStore::new();
        let old = note(&mut store, "s1", "a", 1_000, "first");
        let new = note(&mut store, "s1", "a", 2_000, "second");
        note(&mut store, "s2", "a", 3_000, "elsewhere");
        note(&mut store, "s1", "b", 4_000, "private to b");
        let scope = ask("a", "s1", "", 1).scope;
        let got: Vec<NodeId> = session_episodes(&store, &scope, "s1")
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(got, vec![new, old]);
        assert_eq!(memory_text(&store, new), "episode second");
    }

    #[test]
    fn facts_come_first_and_the_conversation_last() {
        let mut store = GraphStore::new();
        let ep = note(&mut store, "s1", "a", 1_000, "launch friday");
        note(&mut store, "s9", "b", 2_000, "launch secret");
        let out = compile_context(&store, &ask("a", "s1", "launch", 1_000)).unwrap();
        assert_eq!(out.facts_used.len(), 1, "{}", out.markdown);
        assert!(out.rules_used.is_empty());
        assert_eq!(out.episodes_used, vec![ep]);
        assert_eq!(out.left_out, 0);
        assert!(!out.markdown.contains("secret"), "{}", out.markdown);
        let facts = out.markdown.find("## Facts").unwrap();
        let recent = out.markdown.find("## Recent conversation").unwrap();
        assert!(facts < recent);
        assert!(out.markdown.contains("launch friday"));
        assert_eq!(out.token_count, estimate_tokens(&out.markdown));
    }

    #[test]
    fn a_blank_question_gives_only_the_conversation() {
        let mut store = GraphStore::new();
        let ep = note(&mut store, "s1", "a", 1_000, "launch friday");
        let out = compile_context(&store, &ask("a", "s1", "  ", 1_000)).unwrap();
        assert!(out.facts_used.is_empty());
        assert_eq!(out.episodes_used, vec![ep]);
    }

    #[test]
    fn more_than_ten_matches_all_reach_the_context() {
        let mut store = GraphStore::new();
        for i in 0..12 {
            note(
                &mut store,
                "s1",
                "a",
                1_000 + i,
                &format!("launch item {i}"),
            );
        }
        let out = compile_context(&store, &ask("a", "s9", "launch", 100_000)).unwrap();
        assert_eq!(out.facts_used.len(), 12);
    }

    #[test]
    fn what_does_not_fit_the_budget_is_counted_not_written() {
        let mut store = GraphStore::new();
        for i in 0..3 {
            note(
                &mut store,
                "s1",
                "a",
                1_000 + i,
                &format!("launch item {i}"),
            );
        }
        let all = compile_context(&store, &ask("a", "s1", "launch", 100_000)).unwrap();
        assert_eq!(all.left_out, 0);
        // Room for the facts (and the blank line after them), not one turn more.
        let facts = compile_context(&store, &ask("a", "s9", "launch", 100_000)).unwrap();
        let budget = facts.token_count + 1;
        let cut = compile_context(&store, &ask("a", "s1", "launch", budget)).unwrap();
        assert!(cut.left_out > 0);
        assert!(cut.token_count <= budget, "{} > {budget}", cut.token_count);
        let used = cut.facts_used.len() + cut.episodes_used.len();
        assert_eq!(used + cut.left_out, 6);
        // Facts outrank the conversation: the cut falls on the conversation.
        assert_eq!(cut.facts_used.len(), 3, "{}", cut.markdown);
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
