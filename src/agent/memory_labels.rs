//! The labels that are agent memory, defined once (#2242, Smriti Phase 0).
//!
//! Agent memory lives in the same tenant as the domain data (Smriti spec §6),
//! so everything that must treat it differently -- snapshot export (v2 and v3
//! `.sgsnap`, GraphML, the CSV directory), the publish gates (`samyama
//! pii-scan`, `samyama catalog-gate --snapshot`), the memory procedures and
//! snapshots, and the `/metrics` page -- needs to know which nodes are memory.
//! [`MEMORY_LABELS`] is the one list they all read; a label added here is left
//! out of export and refused at publish everywhere at once.
//!
//! Memory is recognised **by label, never by guess**. The plan executor's
//! telemetry used to be written as `Question` and `Tool`, which are ordinary
//! domain labels too: a quiz graph has questions, a tooling graph has tools.
//! Filtering on those would have removed real data, so the telemetry now
//! writes `AgentQuestion` and `AgentTool`, and only the names below are memory.
//! A domain `Question` node is untouched by all of this, including one written
//! as telemetry by an older build: nothing here relabels stored data, because
//! a telemetry `Question` cannot be told from a domain one by its label alone.
//!
//! What is in memory can be personal: user conversations, agent decisions and
//! their free-text rationale. That is why it stays out of a default export and
//! out of anything published.

use std::collections::HashSet;

use super::smriti::labels as smriti;
use crate::graph::{GraphStore, Label, Node, NodeId};

/// A recorded agent decision (`src/agent/memory.rs`, #2099).
pub const AGENT_DECISION: &str = "AgentDecision";
/// A question the plan executor ran (formerly `Question`).
pub const AGENT_QUESTION: &str = "AgentQuestion";
/// A tool the plan executor called (formerly `Tool`).
pub const AGENT_TOOL: &str = "AgentTool";
/// Extraction telemetry `graphrag-rs` writes: one extraction attempt.
pub const EXTRACTION_ATTEMPT: &str = "ExtractionAttempt";
/// Extraction telemetry: the source an extraction read.
pub const EXTRACTION_SOURCE: &str = "ExtractionSource";
/// Extraction telemetry: a verified extraction kept as a demonstration.
pub const VERIFIED_EXTRACTION_DEMO: &str = "VerifiedExtractionDemo";
/// A LangGraph checkpoint the Python `SamyamaCheckpointSaver` keeps (#2134):
/// an agent's whole state at one step, which can hold a user's conversation.
pub const AGENT_CHECKPOINT: &str = "AgentCheckpoint";
/// A pending write of a LangGraph checkpoint (#2134).
pub const AGENT_CHECKPOINT_WRITE: &str = "AgentCheckpointWrite";

/// Every label that marks a node as agent memory.
///
/// The Smriti labels are named where Smriti writes them
/// ([`crate::agent::smriti::labels`]) and listed here, so the strings exist
/// once and the list stays the one place that says what memory is.
pub const MEMORY_LABELS: &[&str] = &[
    AGENT_DECISION,
    AGENT_QUESTION,
    AGENT_TOOL,
    smriti::EPISODE,
    smriti::FACT,
    smriti::ENTITY,
    smriti::PROCEDURAL_RULE,
    smriti::CONSOLIDATION_RUN,
    EXTRACTION_ATTEMPT,
    EXTRACTION_SOURCE,
    VERIFIED_EXTRACTION_DEMO,
    AGENT_CHECKPOINT,
    AGENT_CHECKPOINT_WRITE,
];

/// Is `label` one of the memory labels? Exact and case-sensitive, as labels
/// are: `agentquestion` is not `AgentQuestion`.
pub fn is_memory_label(label: &str) -> bool {
    MEMORY_LABELS.contains(&label)
}

/// Is `node` agent memory? True when **any** of its labels is a memory label,
/// so a node that is also given a domain label is still memory.
pub fn is_memory_node(node: &Node) -> bool {
    node.labels.iter().any(|l| is_memory_label(l.as_str()))
}

/// The ids of every memory node in `store`, read from the label index.
pub fn memory_node_ids(store: &GraphStore) -> HashSet<NodeId> {
    MEMORY_LABELS
        .iter()
        .filter_map(|l| store.nodes_with_label(&Label::new(*l)))
        .flat_map(|ids| ids.iter())
        .collect()
}

/// Memory nodes in `store`, per memory label, in list order; labels with none
/// are left out. A node with two memory labels is counted under each.
pub fn memory_node_counts(store: &GraphStore) -> Vec<(&'static str, usize)> {
    MEMORY_LABELS
        .iter()
        .filter_map(|l| {
            let n = store
                .nodes_with_label(&Label::new(*l))
                .map_or(0, |ids| ids.len());
            (n > 0).then_some((*l, n))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_list_holds_the_agent_smriti_and_extraction_labels_and_no_domain_ones() {
        for label in [
            "AgentDecision",
            "AgentQuestion",
            "AgentTool",
            "AgentEpisode",
            "AgentFact",
            "AgentEntity",
            "AgentProceduralRule",
            "AgentConsolidationRun",
            "ExtractionAttempt",
            "ExtractionSource",
            "VerifiedExtractionDemo",
        ] {
            assert!(is_memory_label(label), "{label}");
        }
        // The old telemetry names are domain labels: never memory.
        for label in [
            "Question",
            "Tool",
            "Decision",
            "Episode",
            "agentquestion",
            "Person",
            "",
        ] {
            assert!(!is_memory_label(label), "{label}");
        }
        let mut sorted = MEMORY_LABELS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), MEMORY_LABELS.len(), "a label is listed twice");
    }

    /// Every label a memory writer uses is in the one list, so nothing a
    /// writer adds can reach an export unnoticed.
    #[test]
    fn every_label_a_memory_writer_uses_is_in_the_list() {
        for label in smriti::ALL.iter().chain([
            &smriti::CONSOLIDATION_RUN,
            &crate::agent::memory::DECISION_LABEL,
        ]) {
            assert!(
                is_memory_label(label),
                "{label} is written as memory and not listed"
            );
        }
        let snapshotted: Vec<&str> = crate::agent::lifetime::memory_labels().collect();
        assert_eq!(
            snapshotted, MEMORY_LABELS,
            "memory snapshots read another list"
        );
    }

    #[test]
    fn a_node_is_memory_when_any_label_is() {
        let mut store = GraphStore::new();
        let domain = store.create_node("Question");
        let memory = store.create_node("AgentQuestion");
        let both =
            store.create_node_with_labels([Label::new("Person"), Label::new("AgentDecision")]);
        let get = |id| store.get_node(id).unwrap();
        assert!(!is_memory_node(get(domain)));
        assert!(is_memory_node(get(memory)));
        assert!(
            is_memory_node(get(both)),
            "a domain label does not hide a memory one"
        );
        let ids = memory_node_ids(&store);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&memory) && ids.contains(&both) && !ids.contains(&domain));
        assert_eq!(
            memory_node_counts(&store),
            vec![("AgentDecision", 1), ("AgentQuestion", 1)]
        );
    }

    #[test]
    fn an_empty_store_has_no_memory() {
        assert!(memory_node_ids(&GraphStore::new()).is_empty());
        assert!(memory_node_counts(&GraphStore::new()).is_empty());
    }
}
