//! Extraction telemetry: the durable record of what an extraction tried, what
//! it read, and which results a person has attested (#2130, Samyama Smriti
//! Phase 2).
//!
//! ## What is stored
//!
//! ```text
//! (:ExtractionSource {uri, current_version})
//! (:ExtractionAttempt {attempt_id, run_id, signature_id, contract_hash,
//!                      source_uri, source_version, chunk_id, attempt, status,
//!                      terminal, provider, model, elapsed_ms, ...})
//!     -[:EXTRACTED]->(:Entity)
//! (:VerifiedExtractionDemo {demo_id, signature_id, contract_hash,
//!                           input_json, output_json, verified, verified_by})
//! ```
//!
//! ## Why the engine owns this
//!
//! Consolidation, the teleprompter (#2131), the memory label list, export
//! exclusion and the publish gate all key off these labels, so the engine
//! defines them rather than the extractor that fills them (#2130, point 1).
//! The field names here are **not new**: they are the vocabulary the extractor
//! already writes, adopted as the engine's own so that one label does not mean
//! two things. An extractor that assembled this Cypher by hand calls
//! [`record`], or `CALL agent.extraction.record`, instead.
//!
//! ## An attempt is identified, not counted
//!
//! `attempt_id` is the identity: recording the same id twice updates that
//! attempt rather than adding another, because a retry of the *write* is not a
//! retry of the *extraction*. `attempt` is which try within a run it was, from
//! 1, and `run_id` groups the tries of one document.
//!
//! ## A source's current version is declared, not inferred
//!
//! [`record_source`] says what the current version of a source is.
//! [`record`] deliberately does **not** touch it: an attempt may name an older
//! version, and that difference is what later marks its result stale. Making
//! the attempt declare the version current would erase the staleness it exists
//! to reveal.
//!
//! ## Verification is not inferred either
//!
//! A recorded attempt starts `verified: false` and `document_eligible: false`.
//! Neither is raised by this module: an attestation is a person's, made
//! against the exact input and output that were inspected, and arrives with
//! the demonstration path. **One deliberate difference from the extractor this
//! vocabulary comes from**: re-recording an attempt that already exists leaves
//! `verified` and `document_eligible` as they are, where the extractor's own
//! write resets both to false. A write must not silently un-attest a result
//! someone has signed off.
//!
//! ## Writes
//!
//! [`record`] and [`record_source`] write through [`PersistedWriter`] as one
//! transaction for a named tenant (#2241), the path `agent.memory.remember`
//! takes (#2099). The `_in` forms are the same bodies for a caller that
//! already holds the store, which is how the Cypher procedures run them.

use serde_json::Value;

use crate::graph::{EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::persistence::PersistedWriter;

/// The labels and relationship types this module writes. Each label is also
/// in the shared memory label list (#2242), which names these constants.
pub mod labels {
    /// One extraction attempt: one try of one signature over one chunk.
    pub const ATTEMPT: &str = "ExtractionAttempt";
    /// Something an extraction reads, and the version of it that is current.
    pub const SOURCE: &str = "ExtractionSource";
    /// An attested extraction, kept to demonstrate the task (#2131).
    pub const DEMO: &str = "VerifiedExtractionDemo";

    /// `(:ExtractionAttempt)-[:EXTRACTED]->(:Entity)`: what the attempt put in
    /// the graph. A source is named by the attempt's `source_uri`, not by an
    /// edge, because an attempt records the version it read even when no
    /// source node declares that version any more.
    pub const EXTRACTED: &str = "EXTRACTED";
}

/// The `status` of an attempt that produced valid output. The only status a
/// result can be attested from.
pub const STATUS_SUCCESS: &str = "success";

/// One try of one signature over one chunk of one source.
///
/// Every field is the name the extractor already writes. `Option` means the
/// provider did not report it, which is not the same as zero: an attempt whose
/// token count is unknown must not read as a free one.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Attempt {
    /// Identity. Recording the same id again updates that attempt.
    pub attempt_id: String,
    /// Groups the attempts of one document.
    pub run_id: String,
    /// The [`crate::agent::signature::SignatureSpec`] that ran, by its `id`.
    pub signature_id: String,
    /// Pins the schema contract the output was judged against.
    pub contract_hash: String,
    pub prompt_hash: String,
    pub request_hash: String,
    /// Which runner produced the request.
    pub signature_backend: String,
    /// RFC 3339.
    pub started_at: String,
    pub source_uri: String,
    pub source_version: String,
    pub chunk_id: String,
    pub page_start: Option<i64>,
    pub page_end: Option<i64>,
    /// Which try within the run, from 1.
    pub attempt: i64,
    /// [`STATUS_SUCCESS`], or how it failed.
    pub status: String,
    pub http_status: Option<i64>,
    /// Whether the runner gave up after this try.
    pub terminal: bool,
    pub elapsed_ms: i64,
    pub provider: String,
    /// What was asked for, which a provider may silently not give.
    pub requested_model: Option<String>,
    /// What answered.
    pub model: Option<String>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    /// How the output was constrained: schema-decoded, or free text.
    pub generation_mode: String,
    /// Identifies the exact input, so an attestation can be checked against
    /// it rather than against a description of it.
    pub input_hash: String,
    pub output_hash: Option<String>,
    /// The structured diagnostics fed back to the model, as
    /// [`crate::agent::signature::RepairFeedback`] serialises them.
    pub feedback: Value,
}

/// What one [`record`] wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recorded {
    pub attempt_id: NodeId,
    /// False when the call updated an attempt already stored.
    pub created: bool,
}

/// Record one extraction attempt for `tenant`, as one persisted transaction
/// (#2241). A failure anywhere -- a bad input, a quota, a write that does not
/// reach disk -- leaves nothing behind and is an error.
pub async fn record(
    writer: &PersistedWriter,
    tenant: &str,
    attempt: Attempt,
) -> Result<Recorded, String> {
    let now = crate::agent::smriti::now_millis();
    writer
        .write(tenant, |store| record_in(store, tenant, &attempt, now))
        .await
        .map_err(|error| error.to_string())
}

/// Declare `version` the current version of the source at `uri`, for `tenant`.
pub async fn record_source(
    writer: &PersistedWriter,
    tenant: &str,
    uri: String,
    version: String,
) -> Result<NodeId, String> {
    let now = crate::agent::smriti::now_millis();
    writer
        .write(tenant, |store| {
            record_source_in(store, tenant, &uri, &version, now)
        })
        .await
        .map_err(|error| error.to_string())
}

/// The writes of [`record`], for a caller that already holds the store inside
/// a transaction. `now` is the write's time.
///
/// Inputs are checked before anything is written; a failure after that is
/// undone by the enclosing transaction.
pub fn record_in(
    store: &mut GraphStore,
    tenant: &str,
    attempt: &Attempt,
    now: i64,
) -> Result<Recorded, String> {
    validate(attempt)?;

    let mut fields: Vec<(&str, PropertyValue)> = vec![
        ("attempt_id", text(&attempt.attempt_id)),
        ("run_id", text(&attempt.run_id)),
        ("signature_id", text(&attempt.signature_id)),
        ("contract_hash", text(&attempt.contract_hash)),
        ("prompt_hash", text(&attempt.prompt_hash)),
        ("request_hash", text(&attempt.request_hash)),
        ("signature_backend", text(&attempt.signature_backend)),
        ("started_at", text(&attempt.started_at)),
        ("source_uri", text(&attempt.source_uri)),
        ("source_version", text(&attempt.source_version)),
        ("chunk_id", text(&attempt.chunk_id)),
        ("attempt", PropertyValue::Integer(attempt.attempt)),
        ("status", text(&attempt.status)),
        ("terminal", PropertyValue::Boolean(attempt.terminal)),
        ("elapsed_ms", PropertyValue::Integer(attempt.elapsed_ms)),
        ("provider", text(&attempt.provider)),
        ("generation_mode", text(&attempt.generation_mode)),
        ("input_hash", text(&attempt.input_hash)),
        ("feedback", text(&attempt.feedback.to_string())),
    ];
    for (key, value) in [
        ("page_start", attempt.page_start),
        ("page_end", attempt.page_end),
        ("http_status", attempt.http_status),
        ("input_tokens", attempt.input_tokens),
        ("output_tokens", attempt.output_tokens),
    ] {
        if let Some(value) = value {
            fields.push((key, PropertyValue::Integer(value)));
        }
    }
    for (key, value) in [
        ("requested_model", &attempt.requested_model),
        ("model", &attempt.model),
        ("output_hash", &attempt.output_hash),
    ] {
        if let Some(value) = value {
            fields.push((key, text(value)));
        }
    }
    // `tenant` because every tenant's memory shares one in-memory store:
    // without it a per-tenant snapshot, archive or retention pass (#2244)
    // could not tell whose telemetry a node is.
    fields.push(("tenant", text(tenant)));
    fields.push(("tier", PropertyValue::String("hot".into())));
    fields.push(("last_used", PropertyValue::Integer(now)));

    match find_attempt(store, &attempt.attempt_id) {
        Some(id) => {
            // `verified` and `document_eligible` are left as they are: see the
            // module note. `created_at` keeps saying when it was first seen.
            set_all(store, tenant, id, labels::ATTEMPT, fields)?;
            Ok(Recorded {
                attempt_id: id,
                created: false,
            })
        }
        None => {
            fields.push(("created_at", PropertyValue::Integer(now)));
            fields.push(("verified", PropertyValue::Boolean(false)));
            fields.push(("document_eligible", PropertyValue::Boolean(false)));
            store
                .admit_node()
                .map_err(|e| format!("could not store {}: {e}", labels::ATTEMPT))?;
            let id = store.create_node(labels::ATTEMPT);
            set_all(store, tenant, id, labels::ATTEMPT, fields)?;
            Ok(Recorded {
                attempt_id: id,
                created: true,
            })
        }
    }
}

/// The write of [`record_source`], for a caller already holding the store.
pub fn record_source_in(
    store: &mut GraphStore,
    tenant: &str,
    uri: &str,
    version: &str,
    now: i64,
) -> Result<NodeId, String> {
    if uri.trim().is_empty() {
        return Err("an extraction source needs a uri".into());
    }
    if version.trim().is_empty() {
        return Err(format!("the source at `{}` needs a version", uri.trim()));
    }
    let fields = vec![
        ("uri", text(uri)),
        ("current_version", text(version)),
        ("tenant", text(tenant)),
        ("tier", PropertyValue::String("hot".into())),
        ("last_used", PropertyValue::Integer(now)),
    ];
    match find_source(store, uri) {
        Some(id) => {
            set_all(store, tenant, id, labels::SOURCE, fields)?;
            Ok(id)
        }
        None => {
            store
                .admit_node()
                .map_err(|e| format!("could not store {}: {e}", labels::SOURCE))?;
            let id = store.create_node(labels::SOURCE);
            let mut fields = fields;
            fields.push(("created_at", PropertyValue::Integer(now)));
            set_all(store, tenant, id, labels::SOURCE, fields)?;
            Ok(id)
        }
    }
}

/// Record that `attempt_id` put `entity` in the graph, as
/// `(:ExtractionAttempt)-[:EXTRACTED]->(entity)`. Repeating it adds no second
/// edge, so re-recording a chunk does not multiply the provenance.
pub fn link_extracted_in(
    store: &mut GraphStore,
    attempt_id: &str,
    entity: NodeId,
) -> Result<(), String> {
    let attempt = find_attempt(store, attempt_id)
        .ok_or_else(|| format!("no extraction attempt `{attempt_id}` to link"))?;
    let linked = store
        .get_outgoing_edge_targets_owned(attempt)
        .into_iter()
        .any(|(_, _, target, edge_type)| {
            target == entity && edge_type.as_str() == labels::EXTRACTED
        });
    if linked {
        return Ok(());
    }
    store
        .create_edge(attempt, entity, EdgeType::new(labels::EXTRACTED))
        .map_err(|e| format!("could not link what attempt `{attempt_id}` extracted: {e}"))?;
    Ok(())
}

/// The current version of the source at `uri`, if one is declared.
pub fn current_version(store: &GraphStore, uri: &str) -> Option<String> {
    string_property(store, find_source(store, uri)?, "current_version")
}

fn validate(attempt: &Attempt) -> Result<(), String> {
    for (name, value) in [
        ("attempt_id", &attempt.attempt_id),
        ("signature_id", &attempt.signature_id),
        ("source_uri", &attempt.source_uri),
        ("source_version", &attempt.source_version),
        ("status", &attempt.status),
    ] {
        if value.trim().is_empty() {
            return Err(format!("an extraction attempt needs a {name}"));
        }
    }
    if attempt.attempt < 1 {
        return Err(format!(
            "attempt {} is not a try number; they count from 1",
            attempt.attempt
        ));
    }
    if let (Some(start), Some(end)) = (attempt.page_start, attempt.page_end) {
        if start > end {
            return Err(format!("pages {start} to {end} run backwards"));
        }
    }
    if attempt.elapsed_ms < 0 {
        return Err(format!("elapsed_ms {} is negative", attempt.elapsed_ms));
    }
    Ok(())
}

fn text(value: &str) -> PropertyValue {
    PropertyValue::String(value.trim().to_owned())
}

fn set_all(
    store: &mut GraphStore,
    tenant: &str,
    id: NodeId,
    label: &str,
    fields: Vec<(&str, PropertyValue)>,
) -> Result<(), String> {
    for (key, value) in fields {
        store
            .set_node_property(tenant, id, key, value)
            .map_err(|e| format!("could not store {label} field `{key}`: {e}"))?;
    }
    Ok(())
}

/// The attempt with this id.
///
/// Reads the whole label, as the rest of agent memory does: the telemetry of
/// one tenant is small beside its domain graph, and a property index here
/// would be a second thing to keep right.
fn find_attempt(store: &GraphStore, attempt_id: &str) -> Option<NodeId> {
    by_property(store, labels::ATTEMPT, "attempt_id", attempt_id.trim())
}

fn find_source(store: &GraphStore, uri: &str) -> Option<NodeId> {
    by_property(store, labels::SOURCE, "uri", uri.trim())
}

/// The lowest-id node with this label and property value, so a graph that
/// somehow holds two answers the same way twice.
fn by_property(store: &GraphStore, label: &str, key: &str, value: &str) -> Option<NodeId> {
    store
        .nodes_with_label(&Label::new(label))?
        .iter()
        .filter(|&id| string_property(store, id, key).as_deref() == Some(value))
        .min()
}

fn string_property(store: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match store.node_property(id, key) {
        Some(PropertyValue::String(s)) => Some(s),
        _ => None,
    }
}
