//! `ingest`: raw conversation turns in, memory out (#2133, Samyama Smriti
//! Phase 5).
//!
//! `agent.memory.remember` (#2099) expects its caller to have extracted the
//! entities and relations already. An external agent only has its messages
//! (`[{role, content, timestamp}]`), so the gateway extracts them: one
//! structured LLM call through the signature runner (#2130), whose output is
//! checked against a schema and repaired at most twice, and then the same
//! `remember` an internal caller uses, so facts are superseded, scoped and
//! persisted exactly as theirs are.
//!
//! The model call happens **before** the write and outside the store's lock:
//! extraction is the slow part, and a statement transaction cannot wait on a
//! network call. That is why ingest is an HTTP route (`POST
//! /api/memory/messages`) and not a Cypher procedure; Cypher callers that have
//! already extracted use `remember`.
//!
//! What is not here: the asynchronous queue of the design (`mode = "async"`,
//! `agent_memory/queue/`, #2244), coreference against existing entities beyond
//! `remember`'s own name matching, and a per-tenant ingest rate limit. Each
//! request is one synchronous extraction and one transaction.

use serde::{Deserialize, Serialize};

use crate::agent::signature::{SignatureRunner, SignatureSpec};
use crate::agent::smriti::{
    EntityInput, EpisodeInput, MemoryScope, RelationInput, RememberInput, Visibility,
};
use crate::nlq::client::NLQClient;

/// The most messages one request may carry: the extraction is one prompt.
pub const MAX_MESSAGES: usize = 200;

/// One conversation turn, as an external agent has it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub role: String,
    pub content: String,
    /// Epoch milliseconds.
    #[serde(default)]
    pub timestamp: Option<i64>,
}

/// What the model extracted.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Extraction {
    #[serde(default)]
    pub entities: Vec<ExtractedEntity>,
    #[serde(default)]
    pub relations: Vec<ExtractedRelation>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExtractedEntity {
    pub name: String,
    #[serde(default)]
    pub kind: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExtractedRelation {
    pub subject: String,
    pub relation: String,
    pub object: String,
    #[serde(default)]
    pub single_valued: bool,
}

/// The signature the extraction runs under. The mock provider answers it with
/// a fixed extraction, so the route can be tested without a model.
pub fn extraction_signature() -> SignatureSpec {
    SignatureSpec {
        id: "smriti.memory_extract.v1",
        instruction: "Read the conversation and extract what is worth remembering about the \
            user, the task and the world: the entities it names (people, products, projects, \
            places) and the facts that hold between them, as subject-relation-object triples. \
            Use short snake_case relations such as prefers, works_on, located_in. Mark a \
            relation single_valued when a new value replaces the old one (a city someone lives \
            in), not when several can hold (projects someone works on). Extract only what the \
            conversation states; return empty arrays when it states nothing lasting."
            .into(),
        input_schema: serde_json::json!({
            "type": "object", "required": ["conversation"],
            "properties": {"conversation": {"type": "string"}}
        }),
        output_schema: serde_json::json!({
            "type": "object", "required": ["entities", "relations"],
            "properties": {
                "entities": {"type": "array", "items": {
                    "type": "object", "required": ["name"],
                    "properties": {"name": {"type": "string"}, "kind": {"type": "string"}}}},
                "relations": {"type": "array", "items": {
                    "type": "object", "required": ["subject", "relation", "object"],
                    "properties": {
                        "subject": {"type": "string"}, "relation": {"type": "string"},
                        "object": {"type": "string"}, "single_valued": {"type": "boolean"}}}}
            }
        }),
        demos: vec![],
        invariants: vec![],
    }
}

/// The conversation as one text, "role: content" per line, in order.
pub fn transcript(messages: &[Message]) -> String {
    messages
        .iter()
        .map(|m| format!("{}: {}", m.role.trim(), m.content.trim()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Check the request before any model is called.
pub fn validate(scope: &MemoryScope, messages: &[Message]) -> Result<(), String> {
    if scope
        .session_id
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
    {
        return Err("scope.session_id is required: ingested memory belongs to a session".into());
    }
    if messages.is_empty() {
        return Err("messages must not be empty".into());
    }
    if messages.len() > MAX_MESSAGES {
        return Err(format!(
            "at most {MAX_MESSAGES} messages per request, got {}",
            messages.len()
        ));
    }
    if messages.iter().any(|m| m.content.trim().is_empty()) {
        return Err("a message's content must not be empty".into());
    }
    Ok(())
}

/// Ask `client` what the conversation says.
pub async fn extract(client: &NLQClient, messages: &[Message]) -> Result<Extraction, String> {
    let outcome = SignatureRunner::default()
        .invoke_without_store::<_, Extraction>(
            client,
            &extraction_signature(),
            &serde_json::json!({ "conversation": transcript(messages) }),
        )
        .await
        .map_err(|e| format!("extraction failed: {e}"))?;
    Ok(outcome.output)
}

/// The `remember` an ingest becomes: the transcript as the episode, observed
/// at its last message's time, with what was extracted. Blank names and
/// relations the model returned are dropped rather than written.
pub fn remember_input(
    scope: &MemoryScope,
    visibility: Option<Visibility>,
    messages: &[Message],
    extraction: Extraction,
) -> RememberInput {
    let clean = |s: &str| s.trim().to_owned();
    let entities = extraction
        .entities
        .into_iter()
        .filter(|e| !e.name.trim().is_empty())
        .map(|e| EntityInput {
            name: clean(&e.name),
            kind: e.kind.map(|k| clean(&k)).filter(|k| !k.is_empty()),
            node_id: None,
        })
        .collect();
    let relations = extraction
        .relations
        .into_iter()
        .filter(|r| {
            [&r.subject, &r.relation, &r.object]
                .iter()
                .all(|v| !v.trim().is_empty())
        })
        .map(|r| RelationInput {
            subject: clean(&r.subject),
            relation: clean(&r.relation),
            object: clean(&r.object),
            single_valued: r.single_valued,
            ..RelationInput::default()
        })
        .collect();
    RememberInput {
        episode: EpisodeInput {
            session_id: scope.session_id.clone().unwrap_or_default(),
            content: transcript(messages),
            agent_id: scope.agent_id.clone(),
            user_id: scope.user_id.clone(),
            namespace: scope.namespace.clone(),
            visibility,
            observed_at: messages.iter().filter_map(|m| m.timestamp).max(),
            ..EpisodeInput::default()
        },
        entities,
        relations,
        embedding: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> MemoryScope {
        MemoryScope {
            session_id: Some("s1".into()),
            agent_id: Some("a1".into()),
            ..MemoryScope::default()
        }
    }

    fn says(role: &str, content: &str, at: i64) -> Message {
        Message {
            role: role.into(),
            content: content.into(),
            timestamp: Some(at),
        }
    }

    #[test]
    fn a_request_without_a_session_or_messages_is_refused_before_any_model_call() {
        assert!(validate(&MemoryScope::default(), &[says("user", "hi", 1)]).is_err());
        assert!(validate(&scope(), &[]).is_err());
        assert!(validate(&scope(), &[says("user", "  ", 1)]).is_err());
        let many = vec![says("user", "x", 1); MAX_MESSAGES + 1];
        assert!(validate(&scope(), &many).unwrap_err().contains("at most"));
        assert!(validate(&scope(), &[says("user", "hi", 1)]).is_ok());
    }

    #[test]
    fn the_extraction_becomes_one_remember_in_the_callers_scope() {
        let messages = [
            says("user", "I moved to Pune", 10),
            says("assistant", "Noted", 20),
        ];
        let extraction = Extraction {
            entities: vec![
                ExtractedEntity {
                    name: " Pune ".into(),
                    kind: Some("city".into()),
                },
                ExtractedEntity {
                    name: "  ".into(),
                    kind: None,
                },
            ],
            relations: vec![
                ExtractedRelation {
                    subject: "user".into(),
                    relation: "lives_in".into(),
                    object: "Pune".into(),
                    single_valued: true,
                },
                ExtractedRelation {
                    subject: "user".into(),
                    relation: " ".into(),
                    object: "x".into(),
                    single_valued: false,
                },
            ],
        };
        let input = remember_input(&scope(), Some(Visibility::User), &messages, extraction);
        assert_eq!(input.episode.session_id, "s1");
        assert_eq!(input.episode.agent_id.as_deref(), Some("a1"));
        assert_eq!(input.episode.visibility, Some(Visibility::User));
        assert_eq!(
            input.episode.observed_at,
            Some(20),
            "the last message's time"
        );
        assert_eq!(
            input.episode.content,
            "user: I moved to Pune\nassistant: Noted"
        );
        assert_eq!(input.entities.len(), 1, "a blank entity is dropped");
        assert_eq!(input.entities[0].name, "Pune");
        assert_eq!(input.relations.len(), 1, "a blank relation is dropped");
        assert!(input.relations[0].single_valued);
    }
}
