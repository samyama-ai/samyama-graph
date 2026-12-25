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
//! ## Verification is not inferred
//!
//! A recorded attempt starts `verified: false` and `document_eligible: false`,
//! and nothing in [`record`] raises either. An attestation is a person's, made
//! against the exact input and output that were inspected -- not a reward
//! inferred from JSON being well formed or arithmetic reconciling.
//! [`verify`] is that attestation, and it refuses unless all of:
//!
//! - the attempt exists, and only one attempt has that id;
//! - its `status` is [`STATUS_SUCCESS`] and `document_eligible` is true, so a
//!   partial or unreconciled extraction cannot become a demonstration;
//! - the given input and output **are** the ones recorded, by their hashes;
//! - the source version the attempt read is still the current one;
//! - `verified_by` names someone.
//!
//! **One deliberate difference from the extractor this vocabulary comes
//! from**: re-recording an attempt that already exists leaves `verified` and
//! `document_eligible` as they are, where the extractor's own write resets
//! both to false. A write must not silently un-attest a result someone has
//! signed off.
//!
//! ## Why the hash is taken over the bytes given
//!
//! [`verify`] hashes the JSON text it is handed, rather than parsing it and
//! serialising it again. Two serialisers agreeing on key order is a
//! coincidence to depend on, not a contract, and re-serialising would make an
//! attestation fail -- or worse, pass against different bytes than the ones
//! inspected. The text is still parsed, so an unusable demonstration cannot be
//! stored; it is just never the thing that is hashed.
//!
//! ## Revoking
//!
//! A demonstration carries `verified`. Setting it false retires the
//! demonstration without deleting the record of it, and [`verify`] refuses to
//! revive one: a revoked result needs a fresh extraction and a fresh review,
//! not a second signature on the old one. [`verified_demos`] passes over it.
//!
//! ## Writes
//!
//! [`record`] and [`record_source`] write through [`PersistedWriter`] as one
//! transaction for a named tenant (#2241), the path `agent.memory.remember`
//! takes (#2099). The `_in` forms are the same bodies for a caller that
//! already holds the store, which is how the Cypher procedures run them.

use serde_json::Value;
use sha2::{Digest, Sha256};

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
    /// `(:VerifiedExtractionDemo)-[:DEMONSTRATES]->(:ExtractionAttempt)`: the
    /// attempt an attestation was made against.
    pub const DEMONSTRATES: &str = "DEMONSTRATES";
}

/// The `status` of an attempt that produced valid output. The only status a
/// result can be attested from.
pub const STATUS_SUCCESS: &str = "success";

/// The reward an attested demonstration carries. An attestation is a person
/// saying the result is right, which is not a score: there is no partial
/// credit to record, so it is the same for every one of them.
pub const ATTESTED_REWARD: f64 = 1.0;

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

/// An attested demonstration, as [`verified_demos`] returns it.
#[derive(Clone, Debug, PartialEq)]
pub struct VerifiedDemo {
    /// Identity: the attempt and the input it was attested against.
    pub demo_id: String,
    pub signature_id: String,
    pub contract_hash: String,
    pub source_uri: String,
    pub source_version: String,
    /// The exact bytes inspected, parsed.
    pub input: Value,
    pub output: Value,
    /// Who attested it. Never empty: one without a verifier is not returned.
    pub verified_by: String,
}

/// What one [`verify`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attested {
    pub demo_id: String,
    pub demo: NodeId,
    /// False when this attestation confirmed one already stored.
    pub created: bool,
}

/// Attest the result of attempt `attempt_id` for `tenant`, as one persisted
/// transaction (#2241).
pub async fn verify(
    writer: &PersistedWriter,
    tenant: &str,
    attempt_id: String,
    input_json: String,
    output_json: String,
    verified_by: String,
) -> Result<Attested, String> {
    let now = crate::agent::smriti::now_millis();
    writer
        .write(tenant, |store| {
            verify_in(
                store,
                tenant,
                &attempt_id,
                &input_json,
                &output_json,
                &verified_by,
                now,
            )
        })
        .await
        .map_err(|error| error.to_string())
}

/// The writes of [`verify`], for a caller that already holds the store inside
/// a transaction. `now` is the write's time.
///
/// `input_json` and `output_json` are the extraction's input and output as
/// JSON text -- the exact text, because that is what the recorded hashes are
/// over. Every check runs before anything is written.
#[allow(clippy::too_many_arguments)]
pub fn verify_in(
    store: &mut GraphStore,
    tenant: &str,
    attempt_id: &str,
    input_json: &str,
    output_json: &str,
    verified_by: &str,
    now: i64,
) -> Result<Attested, String> {
    if verified_by.trim().is_empty() {
        return Err("verified_by must name the person who attested this".into());
    }
    // Parsed to refuse a demonstration nothing could read back, but never
    // re-serialised: see the module note on hashing.
    serde_json::from_str::<Value>(input_json)
        .map_err(|e| format!("the attested input is not JSON: {e}"))?;
    serde_json::from_str::<Value>(output_json)
        .map_err(|e| format!("the attested output is not JSON: {e}"))?;

    let attempt = find_attempt(store, attempt_id)
        .ok_or_else(|| format!("no extraction attempt `{attempt_id}` to attest"))?;
    let field = |key: &str| string_property(store, attempt, key);

    // Only a successful, reconciled extraction can be attested: a reward is
    // not inferred from the output merely being well formed.
    if field("status").as_deref() != Some(STATUS_SUCCESS) {
        return Err(format!(
            "attempt `{attempt_id}` has status `{}`, and only a {STATUS_SUCCESS} extraction can be attested",
            field("status").unwrap_or_default()
        ));
    }
    if bool_property(store, attempt, "document_eligible") != Some(true) {
        return Err(format!(
            "attempt `{attempt_id}` is not a clean complete-document extraction, so its result cannot be attested"
        ));
    }

    // The bytes inspected must be the bytes recorded.
    let input_hash = sha256_hex(input_json.as_bytes());
    let output_hash = sha256_hex(output_json.as_bytes());
    if field("input_hash").as_deref() != Some(input_hash.as_str()) {
        return Err(format!(
            "the attested input is not the input attempt `{attempt_id}` recorded"
        ));
    }
    if field("output_hash").as_deref() != Some(output_hash.as_str()) {
        return Err(format!(
            "the attested output is not the output attempt `{attempt_id}` recorded"
        ));
    }

    // A result read from a superseded version of its source is not a
    // demonstration of the current one.
    let source_uri = field("source_uri").unwrap_or_default();
    let source_version = field("source_version").unwrap_or_default();
    match current_version(store, &source_uri) {
        Some(current) if current == source_version => {}
        Some(current) => {
            return Err(format!(
                "attempt `{attempt_id}` read version `{source_version}` of `{source_uri}`, which is now at `{current}`"
            ))
        }
        None => {
            return Err(format!(
                "no version of `{source_uri}` is declared, so attempt `{attempt_id}` cannot be checked against the current one"
            ))
        }
    }

    // Identity: this attempt, attested against this input.
    let demo_id = sha256_hex(format!("{attempt_id}:{input_hash}").as_bytes());
    let existing = by_property(store, labels::DEMO, "demo_id", &demo_id);
    if let Some(demo) = existing {
        if bool_property(store, demo, "verified") != Some(true) {
            return Err(format!(
                "demonstration `{demo_id}` was revoked; a new extraction and an independent review are required"
            ));
        }
        if string_property(store, demo, "input_json").as_deref() != Some(input_json)
            || string_property(store, demo, "output_json").as_deref() != Some(output_json)
        {
            return Err(format!(
                "demonstration `{demo_id}` holds different text than the extraction being attested"
            ));
        }
        store
            .set_node_property(tenant, demo, "last_used", PropertyValue::Integer(now))
            .map_err(|e| format!("could not touch demonstration: {e}"))?;
        mark_verified(store, tenant, attempt)?;
        return Ok(Attested {
            demo_id,
            demo,
            created: false,
        });
    }

    let fields = vec![
        ("demo_id", text(&demo_id)),
        (
            "signature_id",
            text(&field("signature_id").unwrap_or_default()),
        ),
        (
            "contract_hash",
            text(&field("contract_hash").unwrap_or_default()),
        ),
        ("source_uri", text(&source_uri)),
        ("source_version", text(&source_version)),
        // Stored as given, so the text and its hash never disagree.
        ("input_json", PropertyValue::String(input_json.to_owned())),
        ("output_json", PropertyValue::String(output_json.to_owned())),
        ("verified", PropertyValue::Boolean(true)),
        ("verified_by", text(verified_by)),
        ("verified_at", PropertyValue::Integer(now)),
        ("reward", PropertyValue::Float(ATTESTED_REWARD)),
        ("tenant", text(tenant)),
        ("tier", PropertyValue::String("hot".into())),
        ("created_at", PropertyValue::Integer(now)),
        ("last_used", PropertyValue::Integer(now)),
    ];
    store
        .admit_node()
        .map_err(|e| format!("could not store {}: {e}", labels::DEMO))?;
    let demo = store.create_node(labels::DEMO);
    set_all(store, tenant, demo, labels::DEMO, fields)?;
    store
        .create_edge(demo, attempt, EdgeType::new(labels::DEMONSTRATES))
        .map_err(|e| format!("could not link the attested attempt: {e}"))?;
    mark_verified(store, tenant, attempt)?;
    Ok(Attested {
        demo_id,
        demo,
        created: true,
    })
}

/// The demonstrations that may be shown for `signature_id` under
/// `contract_hash`, oldest first.
///
/// Eligibility only, never ranking: a demonstration is returned when it is
/// attested, names its verifier, and was read from the version of its source
/// that is current. Which of them to show, in what order, and within what
/// budget is the Graph Teleprompter's decision (#2131) -- this is the pool it
/// chooses from. Oldest first by `demo_id` order of creation, so a caller
/// taking a prefix takes the same one twice.
///
/// A demonstration whose stored text no longer parses is left out rather than
/// failing the read: one unreadable row should not deny a signature every
/// demonstration it has.
pub fn verified_demos(
    store: &GraphStore,
    signature_id: &str,
    contract_hash: &str,
) -> Vec<VerifiedDemo> {
    let Some(ids) = store.nodes_with_label(&Label::new(labels::DEMO)) else {
        return Vec::new();
    };
    let mut ids: Vec<NodeId> = ids.iter().collect();
    ids.sort_unstable();
    ids.iter()
        .filter_map(|&id| {
            let read = |key: &str| string_property(store, id, key);
            if read("signature_id").as_deref() != Some(signature_id)
                || read("contract_hash").as_deref() != Some(contract_hash)
                || bool_property(store, id, "verified") != Some(true)
            {
                return None;
            }
            let verified_by = read("verified_by")?;
            if verified_by.trim().is_empty() {
                return None;
            }
            let source_uri = read("source_uri")?;
            let source_version = read("source_version")?;
            if current_version(store, &source_uri).as_deref() != Some(source_version.as_str()) {
                return None;
            }
            Some(VerifiedDemo {
                demo_id: read("demo_id")?,
                signature_id: signature_id.to_owned(),
                contract_hash: contract_hash.to_owned(),
                source_uri,
                source_version,
                input: serde_json::from_str(&read("input_json")?).ok()?,
                output: serde_json::from_str(&read("output_json")?).ok()?,
                verified_by,
            })
        })
        .collect()
}

/// The demonstrations of [`verified_demos`] as the runner holds them, ready
/// for a [`crate::agent::signature::SignatureSpec`]'s `demos`.
pub fn demos_for_signature(
    store: &GraphStore,
    signature_id: &str,
    contract_hash: &str,
) -> Vec<crate::agent::signature::Demonstration> {
    verified_demos(store, signature_id, contract_hash)
        .into_iter()
        .map(|d| crate::agent::signature::Demonstration {
            input: d.input,
            output: d.output,
        })
        .collect()
}

fn mark_verified(store: &mut GraphStore, tenant: &str, attempt: NodeId) -> Result<(), String> {
    store
        .set_node_property(tenant, attempt, "verified", PropertyValue::Boolean(true))
        .map_err(|e| format!("could not mark the attempt attested: {e}"))
}

/// Lowercase hex of the SHA-256 of `bytes`, the form the recorded hashes take.
fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn bool_property(store: &GraphStore, id: NodeId, key: &str) -> Option<bool> {
    match store.node_property(id, key) {
        Some(PropertyValue::Boolean(b)) => Some(b),
        _ => None,
    }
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
