//! Three-Stage Neuro-Symbolic Property-Graph Schema Induction with Ontology Alignment
//! and Minimum-Description-Length (MDL) Pruning (AI-19, #2594).
//!
//! Purely neural / open-IE extraction from unstructured corpora (biomedical literature,
//! industrial `AssetOpsBench` maintenance logs, cybersecurity advisories) causes unbounded
//! schema proliferation: synonymous labels and singleton attribute-like relation phrases
//! grow linearly with corpus volume, degrading `GraphCatalog` cardinality statistics,
//! SGAF `Label:key` deduplication, and typed MCP tool generation. Conversely, rigid
//! closed-world schemas silently drop genuinely novel domain concepts.
//!
//! ## Three-Stage Pipeline
//!
//! 1. **Stage 1 — Candidate Tuple Extraction with Provenance Spans**:
//!    Extracts `(entity_mention, candidate_label, relation_phrase, target_mention, candidate_target_label)`
//!    tuples carrying retrievable [`ProvenanceSpan`] metadata compatible with [`crate::provenance`].
//! 2. **Stage 2 — Symbolic Upper-Ontology Alignment**:
//!    Aligns candidate labels and relation phrases against an optional [`UpperOntology`]
//!    (loaded from OWL/SKOS Turtle or a live `HierarchyIndex`) using hybrid lexical +
//!    subword-embedding cosine similarity + transitive subsumption `(domain, range)`
//!    consistency checks, while retaining high-support unaligned clusters as novel concepts.
//! 3. **Stage 3 — Minimum-Description-Length (MDL) Schema Pruning & Attribute Reification**:
//!    Minimizes two-part Rissanen encoding cost $L(S) + L(G \mid S)$ in bits by greedily
//!    merging near-synonymous induced types when $\Delta L < 0$ and reifying low-support
//!    functional attribute-like edge phrases into typed node properties.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};

use crate::agent::enrich::GENERATED_PROPERTY;
use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::provenance::{
    Redistributable, LICENSE, REDISTRIBUTABLE, RETRIEVED_AT, SOURCE_URI, SOURCE_VERSION,
};
use crate::schema_doc::Schema;

/// Dimensionality of deterministic character-trigram signed random-projection embeddings.
const SUBWORD_EMBED_DIM: usize = 64;

/// Provenance span of one extracted candidate mention/relation tuple, compatible with `src/provenance.rs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceSpan {
    pub doc_id: String,
    pub source_uri: String,
    pub source_version: String,
    pub retrieved_at: String,
    pub license: Option<String>,
    pub redistributable: Redistributable,
    pub char_start: usize,
    pub char_end: usize,
    pub evidence_quote: String,
}

impl Default for ProvenanceSpan {
    fn default() -> Self {
        Self {
            doc_id: "doc-0".to_string(),
            source_uri: "urn:samyama:corpus:inline".to_string(),
            source_version: "v1".to_string(),
            retrieved_at: "2026-12-26T00:00:00Z".to_string(),
            license: Some("CC-BY-4.0".to_string()),
            redistributable: Redistributable::Yes,
            char_start: 0,
            char_end: 0,
            evidence_quote: String::new(),
        }
    }
}

/// Stage-1 candidate entity-relation tuple extracted from unstructured or semi-structured text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateTuple {
    pub entity_mention: String,
    pub candidate_label: String,
    pub relation_phrase: String,
    pub target_mention: String,
    pub candidate_target_label: String,
    pub confidence: f64,
    pub span: ProvenanceSpan,
}

/// Raw document input for deterministic Stage-1 pattern/clause candidate extraction.
#[derive(Debug, Clone)]
pub struct CorpusDocument {
    pub doc_id: String,
    pub source_uri: String,
    pub source_version: String,
    pub license: Option<String>,
    pub text: String,
}

/// Stage-1 deterministic extractor for bracket-typed or `Subject (Type) --[relation]--> Object (Type)`
/// semi-structured extractions and open-IE output lines.
pub fn extract_candidates_from_documents(docs: &[CorpusDocument]) -> Vec<CandidateTuple> {
    let mut out = Vec::new();
    for doc in docs {
        let mut offset = 0usize;
        for raw_line in doc.text.split('\n') {
            let line_len = raw_line.len();
            let trimmed = raw_line.trim();
            // Parse structured extraction lines of form:
            // `EntityMention [CandidateLabel] --RelationPhrase--> TargetMention [TargetLabel]`
            if let Some((lhs, rhs_full)) = trimmed.split_once("--") {
                if let Some((rel, rhs)) = rhs_full.split_once("-->") {
                    if let (Some((e_name, e_lbl)), Some((t_name, t_lbl))) =
                        (parse_typed_mention(lhs.trim()), parse_typed_mention(rhs.trim()))
                    {
                        out.push(CandidateTuple {
                            entity_mention: e_name,
                            candidate_label: e_lbl,
                            relation_phrase: rel.trim().to_string(),
                            target_mention: t_name,
                            candidate_target_label: t_lbl,
                            confidence: 0.85,
                            span: ProvenanceSpan {
                                doc_id: doc.doc_id.clone(),
                                source_uri: doc.source_uri.clone(),
                                source_version: doc.source_version.clone(),
                                retrieved_at: "2026-12-26T00:00:00Z".to_string(),
                                license: doc.license.clone(),
                                redistributable: if doc.license.is_some() {
                                    Redistributable::Yes
                                } else {
                                    Redistributable::Unknown
                                },
                                char_start: offset,
                                char_end: offset + line_len,
                                evidence_quote: trimmed.chars().take(240).collect(),
                            },
                        });
                    }
                }
            }
            offset += line_len + 1;
        }
    }
    out
}

fn parse_typed_mention(s: &str) -> Option<(String, String)> {
    let open = s.rfind('[')?;
    let close = s.rfind(']')?;
    if close <= open + 1 {
        return None;
    }
    let mention = s[..open].trim().to_string();
    let label = s[open + 1..close].trim().to_string();
    if mention.is_empty() || label.is_empty() {
        return None;
    }
    Some((mention, label))
}

// ---------------------------------------------------------------------------
// Stage 2: Symbolic Upper-Ontology Representation & Hybrid Alignment
// ---------------------------------------------------------------------------

/// One concept class in an [`UpperOntology`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OntologyClass {
    pub canonical_label: String,
    pub parent: Option<String>,
    pub synonyms: Vec<String>,
    pub embedding: Option<Vec<f32>>,
}

/// One typed object/datatype relation in an [`UpperOntology`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OntologyRelation {
    pub canonical_type: String,
    pub domain: Option<String>,
    pub range: Option<String>,
    pub synonyms: Vec<String>,
    pub embedding: Option<Vec<f32>>,
}

/// Symbolic upper ontology (OWL / RDFS / SKOS / OEH `HierarchyIndex`) used to ground induced types.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpperOntology {
    pub classes: BTreeMap<String, OntologyClass>,
    pub relations: BTreeMap<String, OntologyRelation>,
}

impl UpperOntology {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_class(
        &mut self,
        canonical_label: impl Into<String>,
        parent: Option<&str>,
        synonyms: &[&str],
    ) {
        let name = canonical_label.into();
        self.classes.insert(
            name.clone(),
            OntologyClass {
                canonical_label: name,
                parent: parent.map(str::to_string),
                synonyms: synonyms.iter().map(|s| (*s).to_string()).collect(),
                embedding: None,
            },
        );
    }

    pub fn add_relation(
        &mut self,
        canonical_type: impl Into<String>,
        domain: Option<&str>,
        range: Option<&str>,
        synonyms: &[&str],
    ) {
        let name = canonical_type.into();
        self.relations.insert(
            name.clone(),
            OntologyRelation {
                canonical_type: name,
                domain: domain.map(str::to_string),
                range: range.map(str::to_string),
                synonyms: synonyms.iter().map(|s| (*s).to_string()).collect(),
                embedding: None,
            },
        );
    }

    /// Parse a compact OWL / RDFS / SKOS Turtle ontology snippet (`rdfs:subClassOf`, `skos:broader`,
    /// `skos:altLabel`, `rdfs:domain`, `rdfs:range`, `owl:ObjectProperty`, `owl:Class`).
    pub fn from_turtle(ttl: &str) -> Self {
        let mut ont = Self::new();
        for raw_stmt in ttl.split('.') {
            let line = raw_stmt
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty() && !l.starts_with('@') && !l.starts_with('#'))
                .collect::<Vec<_>>()
                .join(" ");
            if line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 3 {
                continue;
            }
            let subj = local_curie_name(parts[0]);
            if subj.is_empty() {
                continue;
            }
            // Handle `;`-separated predicate-object clauses on one subject
            let rest = line[parts[0].len()..].trim();
            for clause in rest.split(';') {
                let c = clause.trim();
                if c.is_empty() {
                    continue;
                }
                if let Some((pred, obj_raw)) = split_first_token(c) {
                    let p = local_curie_name(pred);
                    let obj_clean = obj_raw.trim().trim_matches('"');
                    match p.as_str() {
                        "type" | "a" => {
                            let kind = local_curie_name(obj_clean);
                            if kind == "Class" || kind == "Concept" {
                                ont.classes.entry(subj.clone()).or_insert_with(|| OntologyClass {
                                    canonical_label: subj.clone(),
                                    parent: None,
                                    synonyms: Vec::new(),
                                    embedding: None,
                                });
                            } else if kind == "ObjectProperty" || kind == "Property" {
                                ont.relations
                                    .entry(subj.clone())
                                    .or_insert_with(|| OntologyRelation {
                                        canonical_type: subj.clone(),
                                        domain: None,
                                        range: None,
                                        synonyms: Vec::new(),
                                        embedding: None,
                                    });
                            }
                        }
                        "subClassOf" | "broader" => {
                            let parent = local_curie_name(obj_clean);
                            let entry = ont.classes.entry(subj.clone()).or_insert_with(|| {
                                OntologyClass {
                                    canonical_label: subj.clone(),
                                    parent: None,
                                    synonyms: Vec::new(),
                                    embedding: None,
                                }
                            });
                            entry.parent = Some(parent.clone());
                            ont.classes.entry(parent.clone()).or_insert_with(|| OntologyClass {
                                canonical_label: parent,
                                parent: None,
                                synonyms: Vec::new(),
                                embedding: None,
                            });
                        }
                        "altLabel" | "synonym" => {
                            for syn in obj_raw.split(',') {
                                let s = syn.trim().trim_matches('"').trim();
                                if !s.is_empty() {
                                    if let Some(rel) = ont.relations.get_mut(&subj) {
                                        rel.synonyms.push(s.to_string());
                                    } else {
                                        ont.classes
                                            .entry(subj.clone())
                                            .or_insert_with(|| OntologyClass {
                                                canonical_label: subj.clone(),
                                                parent: None,
                                                synonyms: Vec::new(),
                                                embedding: None,
                                            })
                                            .synonyms
                                            .push(s.to_string());
                                    }
                                }
                            }
                        }
                        "domain" => {
                            let dom = local_curie_name(obj_clean);
                            ont.relations
                                .entry(subj.clone())
                                .or_insert_with(|| OntologyRelation {
                                    canonical_type: subj.clone(),
                                    domain: None,
                                    range: None,
                                    synonyms: Vec::new(),
                                    embedding: None,
                                })
                                .domain = Some(dom);
                        }
                        "range" => {
                            let rng = local_curie_name(obj_clean);
                            ont.relations
                                .entry(subj.clone())
                                .or_insert_with(|| OntologyRelation {
                                    canonical_type: subj.clone(),
                                    domain: None,
                                    range: None,
                                    synonyms: Vec::new(),
                                    embedding: None,
                                })
                                .range = Some(rng);
                        }
                        _ => {}
                    }
                }
            }
        }
        ont
    }

    /// Build an [`UpperOntology`] from taxonomy nodes stored inside a live [`GraphStore`]
    /// connected by `IS_A` / `SUBCLASS_OF` / `BROADER` edges (integrating with `HierarchyIndex`).
    pub fn from_store_hierarchy(
        store: &GraphStore,
        concept_label: &str,
        name_property: &str,
        isa_edge_type: &str,
    ) -> Self {
        let mut ont = Self::new();
        let lbl = crate::graph::Label::new(concept_label);
        for node in store.get_nodes_by_label(&lbl) {
            let Some(PropertyValue::String(name)) = store.node_property(node.id, name_property)
            else {
                continue;
            };
            let mut parent = None;
            for edge in store.get_outgoing_edges(node.id) {
                if edge.edge_type.as_str() == isa_edge_type {
                    if let Some(PropertyValue::String(p_name)) =
                        store.node_property(edge.target, name_property)
                    {
                        parent = Some(p_name);
                        break;
                    }
                }
            }
            let syns = match store.node_property(node.id, "synonyms") {
                Some(PropertyValue::Array(arr)) => arr
                    .into_iter()
                    .filter_map(|v| match v {
                        PropertyValue::String(s) => Some(s),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            };
            ont.classes.insert(
                name.clone(),
                OntologyClass {
                    canonical_label: name,
                    parent,
                    synonyms: syns,
                    embedding: None,
                },
            );
        }
        ont
    }

    /// Transitive reflexive subsumption check: returns `true` iff `child == ancestor`
    /// or `child` is a subclass of `ancestor` (cycle-safe).
    pub fn subsumes(&self, child: &str, ancestor: &str) -> bool {
        if child.eq_ignore_ascii_case(ancestor) {
            return true;
        }
        let mut curr = child;
        let mut seen = HashSet::new();
        while seen.insert(curr) {
            let Some(cls) = self.classes.get(curr) else {
                return false;
            };
            let Some(parent) = cls.parent.as_deref() else {
                return false;
            };
            if parent.eq_ignore_ascii_case(ancestor) {
                return true;
            }
            curr = parent;
        }
        false
    }

    /// Lowest common ancestor (LCA) in the class hierarchy, if one exists.
    pub fn lowest_common_ancestor(&self, a: &str, b: &str) -> Option<String> {
        let mut ancestors_a = Vec::new();
        let mut curr = a;
        let mut seen = HashSet::new();
        while seen.insert(curr) {
            ancestors_a.push(curr.to_string());
            match self.classes.get(curr).and_then(|c| c.parent.as_deref()) {
                Some(p) => curr = p,
                None => break,
            }
        }
        let mut curr_b = b;
        let mut seen_b = HashSet::new();
        while seen_b.insert(curr_b) {
            if let Some(hit) = ancestors_a.iter().find(|x| x.eq_ignore_ascii_case(curr_b)) {
                return Some(hit.clone());
            }
            match self.classes.get(curr_b).and_then(|c| c.parent.as_deref()) {
                Some(p) => curr_b = p,
                None => break,
            }
        }
        None
    }
}

fn split_first_token(s: &str) -> Option<(&str, &str)> {
    let idx = s.find(char::is_whitespace)?;
    Some((&s[..idx], s[idx..].trim()))
}

fn local_curie_name(token: &str) -> String {
    let t = token.trim().trim_matches(|c| c == '<' || c == '>' || c == ',' || c == ';');
    if let Some((_, rhs)) = t.rsplit_once('#') {
        return rhs.to_string();
    }
    if let Some((_, rhs)) = t.rsplit_once('/') {
        return rhs.to_string();
    }
    if let Some((_, rhs)) = t.rsplit_once(':') {
        return rhs.to_string();
    }
    t.to_string()
}

// ---------------------------------------------------------------------------
// Lexical + Subword Embedding Similarity Primitives
// ---------------------------------------------------------------------------

/// Split `CamelCase`, `snake_case`, and `kebab-case` identifiers into normalized stems.
pub fn split_identifier_tokens(raw: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let chars: Vec<char> = raw.chars().collect();
    for (i, &ch) in chars.iter().enumerate() {
        if !ch.is_alphanumeric() {
            if !current.is_empty() {
                tokens.push(light_stem(&current.to_lowercase()));
                current.clear();
            }
            continue;
        }
        let boundary = i > 0
            && ch.is_uppercase()
            && (chars[i - 1].is_lowercase()
                || (i + 1 < chars.len() && chars[i + 1].is_lowercase() && chars[i - 1].is_uppercase()));
        if boundary && !current.is_empty() {
            tokens.push(light_stem(&current.to_lowercase()));
            current.clear();
        }
        current.push(ch);
    }
    if !current.is_empty() {
        tokens.push(light_stem(&current.to_lowercase()));
    }
    tokens
}

fn light_stem(w: &str) -> String {
    for (suf, rep) in [
        ("alities", "al"),
        ("ibility", "ible"),
        ("izations", "ize"),
        ("ization", "ize"),
        ("abilities", "able"),
        ("ability", "able"),
        ("ments", "ment"),
        ("nesses", "ness"),
        ("ologies", "ology"),
        ("opathies", "opathy"),
        ("ies", "y"),
        ("ing", ""),
        ("ed", ""),
        ("es", ""),
        ("s", ""),
    ] {
        if let Some(stem) = w.strip_suffix(suf) {
            if stem.len() >= 3 {
                return format!("{stem}{rep}");
            }
        }
    }
    w.to_string()
}

/// Deterministic 64-D signed character-3-gram / token-stem random-projection unit vector.
pub fn subword_embedding(text: &str) -> [f32; SUBWORD_EMBED_DIM] {
    let mut vec = [0.0_f32; SUBWORD_EMBED_DIM];
    let toks = split_identifier_tokens(text);
    let joined = format!("^{}$", toks.join("_"));
    let bytes = joined.as_bytes();
    // Token-level features (higher weight)
    for tok in &toks {
        let h = fnv1a_64(tok.as_bytes());
        let idx = (h as usize) % SUBWORD_EMBED_DIM;
        let sign = if (h >> 63) == 0 { 1.0 } else { -1.0 };
        vec[idx] += 2.0 * sign;
    }
    // Character 3-gram features
    if bytes.len() >= 3 {
        for win in bytes.windows(3) {
            let h = fnv1a_64(win);
            let idx = (h as usize) % SUBWORD_EMBED_DIM;
            let sign = if (h >> 63) == 0 { 1.0 } else { -1.0 };
            vec[idx] += sign;
        }
    }
    let norm = vec.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 1e-6 {
        for x in &mut vec {
            *x /= norm;
        }
    }
    vec
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn cosine_slice(a: &[f32], b: &[f32]) -> f64 {
    let n = a.len().min(b.len());
    if n == 0 {
        return 0.0;
    }
    let mut dot = 0.0_f64;
    let mut na = 0.0_f64;
    let mut nb = 0.0_f64;
    for i in 0..n {
        let x = f64::from(a[i]);
        let y = f64::from(b[i]);
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    if na <= 1e-12 || nb <= 1e-12 {
        0.0
    } else {
        (dot / (na.sqrt() * nb.sqrt())).clamp(0.0, 1.0)
    }
}

/// Hybrid lexical + token-stem overlap + subword/external embedding similarity in `[0.0, 1.0]`.
pub fn hybrid_concept_similarity(
    a: &str,
    a_emb: Option<&[f32]>,
    b: &str,
    b_emb: Option<&[f32]>,
) -> f64 {
    if a.eq_ignore_ascii_case(b) {
        return 1.0;
    }
    let ta: HashSet<String> = split_identifier_tokens(a).into_iter().collect();
    let tb: HashSet<String> = split_identifier_tokens(b).into_iter().collect();
    let jaccard = if ta.is_empty() || tb.is_empty() {
        0.0
    } else {
        let inter = ta.intersection(&tb).count() as f64;
        let union = ta.union(&tb).count() as f64;
        // Also reward head-noun containment (e.g. "SmallMoleculeDrug" -> "Drug", "CentrifugalChiller" -> "Chiller")
        let containment = inter / (ta.len().min(tb.len()) as f64);
        0.55 * (inter / union) + 0.45 * containment
    };

    let emb_sim = match (a_emb, b_emb) {
        (Some(ea), Some(eb)) => cosine_slice(ea, eb),
        _ => {
            let sa = subword_embedding(a);
            let sb = subword_embedding(b);
            cosine_slice(&sa, &sb)
        }
    };

    (0.65 * jaccard + 0.35 * emb_sim).clamp(0.0, 1.0)
}

fn canonicalize_pascal_case(raw: &str) -> String {
    let toks = split_identifier_tokens(raw);
    if toks.is_empty() {
        return "Entity".to_string();
    }
    // Keep original surface PascalCase if already clean single/compound alphanumeric identifier
    if raw.chars().all(|c| c.is_ascii_alphanumeric())
        && raw.chars().next().is_some_and(|c| c.is_ascii_uppercase())
    {
        return raw.to_string();
    }
    toks.into_iter()
        .map(|t| {
            let mut c = t.chars();
            match c.next() {
                Some(first) => first.to_uppercase().collect::<String>() + c.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn canonicalize_screaming_snake(raw: &str) -> String {
    let toks: Vec<String> = raw
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_uppercase())
        .collect();
    if toks.is_empty() {
        "RELATED_TO".to_string()
    } else {
        toks.join("_")
    }
}

fn canonicalize_snake_property(raw: &str) -> String {
    let toks: Vec<String> = raw
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .filter(|s| !matches!(s.as_str(), "has" | "with" | "of" | "is" | "recorded" | "logged"))
        .collect();
    if toks.is_empty() {
        "attribute_value".to_string()
    } else {
        toks.join("_")
    }
}

// ---------------------------------------------------------------------------
// Pipeline Modes, Configuration & Alignment Records
// ---------------------------------------------------------------------------

/// Ablation / execution mode for the schema induction pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InductionMode {
    /// Stage 1 only: raw neural / open-IE candidate surface labels & relation phrases (unbounded proliferation).
    UnconstrainedNeural,
    /// Stages 1 + 2: Symbolic upper-ontology alignment without MDL pruning or attribute reification.
    OntologyAlignedOnly,
    /// Full Stages 1 + 2 + 3: Symbolic upper-ontology alignment + Minimum-Description-Length pruning & reification.
    NeuroSymbolicMdl,
}

/// Hyperparameters controlling Stage-2 ontology alignment and Stage-3 MDL pruning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaInductionConfig {
    pub mode: InductionMode,
    /// Minimum hybrid similarity `[0, 1]` required to snap a candidate type to an `UpperOntology` concept.
    pub ontology_alignment_threshold: f64,
    /// Minimum similarity `[0, 1]` for Stage-3 MDL agglomerative merging of two unaligned/sibling types.
    pub mdl_merge_similarity_threshold: f64,
    /// Encoding header cost (in bits) per distinct node label in the schema dictionary $L(S)$.
    pub mdl_label_cost_bits: f64,
    /// Encoding header cost (in bits) per distinct `(L_src, T, L_tgt)` edge triple in $L(S)$.
    pub mdl_triple_cost_bits: f64,
    /// Encoding header cost (in bits) per reified node property key in $L(S)$.
    pub mdl_property_cost_bits: f64,
    /// Per-instance semantic distortion multiplier (bits) when merging dissimilar surface clusters.
    pub mdl_distortion_weight_bits: f64,
    /// Maximum instance support below which functional attribute-like edges are evaluated for MDL property reification.
    pub reify_max_support: usize,
}

impl Default for SchemaInductionConfig {
    fn default() -> Self {
        Self {
            mode: InductionMode::NeuroSymbolicMdl,
            ontology_alignment_threshold: 0.42,
            mdl_merge_similarity_threshold: 0.45,
            mdl_label_cost_bits: 52.0,
            mdl_triple_cost_bits: 68.0,
            mdl_property_cost_bits: 20.0,
            mdl_distortion_weight_bits: 14.0,
            reify_max_support: 3,
        }
    }
}

/// How a raw candidate label or relation phrase was resolved by Stages 2 & 3.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlignmentDecision {
    pub raw_candidate: String,
    pub canonical_target: String,
    pub stage: &'static str,
    pub similarity_score: f64,
    pub support: usize,
}

/// Summary of nodes, edges, and reified properties written into [`GraphStore`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestSummary {
    pub nodes_created: usize,
    pub edges_created: usize,
    pub properties_reified: usize,
}

/// Complete deterministic output of the Neuro-Symbolic Schema Induction pipeline.
#[derive(Debug, Clone)]
pub struct InducedSchemaReport {
    pub schema_doc: Schema,
    pub label_alignments: BTreeMap<String, AlignmentDecision>,
    pub relation_alignments: BTreeMap<String, AlignmentDecision>,
    /// Raw relation phrases reified into `(canonical_source_label, property_key)` by Stage-3 MDL.
    pub reified_relations: BTreeMap<String, (String, String)>,
    pub novel_labels_retained: BTreeSet<String>,
    pub novel_relations_retained: BTreeSet<String>,
    pub mdl_bits_before: f64,
    pub mdl_bits_after: f64,
}

fn align_label_to_ontology(
    raw_label: &str,
    ontology: Option<&UpperOntology>,
    threshold: f64,
) -> (String, f64, bool) {
    let Some(ont) = ontology.filter(|o| !o.classes.is_empty()) else {
        return (canonicalize_pascal_case(raw_label), 0.0, false);
    };
    let mut best_name = String::new();
    let mut best_score = 0.0_f64;
    for cls in ont.classes.values() {
        let mut s = hybrid_concept_similarity(
            raw_label,
            None,
            &cls.canonical_label,
            cls.embedding.as_deref(),
        );
        for syn in &cls.synonyms {
            s = s.max(hybrid_concept_similarity(
                raw_label,
                None,
                syn,
                cls.embedding.as_deref(),
            ));
        }
        if s > best_score {
            best_score = s;
            best_name = cls.canonical_label.clone();
        }
    }
    if best_score >= threshold && !best_name.is_empty() {
        (best_name, best_score, true)
    } else {
        (canonicalize_pascal_case(raw_label), best_score, false)
    }
}

fn align_relation_to_ontology(
    raw_rel: &str,
    src_label: &str,
    tgt_label: &str,
    ontology: Option<&UpperOntology>,
    threshold: f64,
) -> (String, f64, bool) {
    let Some(ont) = ontology.filter(|o| !o.relations.is_empty()) else {
        return (canonicalize_screaming_snake(raw_rel), 0.0, false);
    };
    let mut best_name = String::new();
    let mut best_score = 0.0_f64;
    for rel in ont.relations.values() {
        let mut lex = hybrid_concept_similarity(
            raw_rel,
            None,
            &rel.canonical_type,
            rel.embedding.as_deref(),
        );
        for syn in &rel.synonyms {
            lex = lex.max(hybrid_concept_similarity(
                raw_rel,
                None,
                syn,
                rel.embedding.as_deref(),
            ));
        }
        // Symbolic domain/range subsumption consistency bonus or violation penalty!
        let dom_ok = rel
            .domain
            .as_deref()
            .is_none_or(|d| ont.subsumes(src_label, d) || ont.subsumes(d, src_label));
        let rng_ok = rel
            .range
            .as_deref()
            .is_none_or(|r| ont.subsumes(tgt_label, r) || ont.subsumes(r, tgt_label));

        let score = match (dom_ok, rng_ok) {
            (true, true) => (lex + 0.14).min(1.0),
            (true, false) | (false, true) => lex * 0.75,
            (false, false) => lex * 0.45,
        };
        if score > best_score {
            best_score = score;
            best_name = rel.canonical_type.clone();
        }
    }
    if best_score >= threshold && !best_name.is_empty() {
        (best_name, best_score, true)
    } else {
        (canonicalize_screaming_snake(raw_rel), best_score, false)
    }
}

fn looks_attribute_like(target_label: &str, target_mentions: &[&str]) -> bool {
    let lower_lbl = target_label.to_lowercase();
    let attr_keywords = [
        "value", "number", "code", "id", "score", "date", "time", "timestamp", "metric",
        "measurement", "reading", "version", "rev", "hash", "literal", "amount", "rate",
        "concentration", "ic50", "serial", "unit", "status",
    ];
    if attr_keywords.iter().any(|k| lower_lbl.contains(k)) {
        return true;
    }
    if target_mentions.is_empty() {
        return false;
    }
    let numeric_or_code = target_mentions
        .iter()
        .filter(|m| {
            let digits = m.chars().filter(|c| c.is_ascii_digit()).count();
            digits * 3 >= m.len().max(1)
        })
        .count();
    numeric_or_code * 2 >= target_mentions.len()
}

/// Compute two-part Minimum-Description-Length $L(S) + L(G \mid S)$ in bits.
pub fn compute_mdl_bits(
    num_labels: usize,
    num_triples: usize,
    num_reified_props: usize,
    entity_instances: usize,
    edge_instances: usize,
    reified_instances: usize,
    distortion_bits: f64,
    cfg: &SchemaInductionConfig,
) -> f64 {
    let l_schema = (num_labels as f64) * cfg.mdl_label_cost_bits
        + (num_triples as f64) * cfg.mdl_triple_cost_bits
        + (num_reified_props as f64) * cfg.mdl_property_cost_bits;

    let label_code_bits = ((num_labels.max(1) as f64).log2()).max(1.0);
    let triple_code_bits = ((num_triples.max(1) as f64).log2()).max(1.0);
    let vertex_id_bits = ((entity_instances.max(2) as f64).log2()).max(1.0);

    let l_data = (entity_instances as f64) * label_code_bits
        + (edge_instances as f64) * (triple_code_bits + 2.0 * vertex_id_bits)
        + (reified_instances as f64) * (vertex_id_bits + 4.0)
        + distortion_bits;

    l_schema + l_data
}

/// Execute the 3-stage Neuro-Symbolic Schema Induction pipeline over `tuples`.
pub fn induce_schema(
    tuples: &[CandidateTuple],
    ontology: Option<&UpperOntology>,
    config: &SchemaInductionConfig,
) -> InducedSchemaReport {
    let mut raw_label_support: BTreeMap<String, usize> = BTreeMap::new();
    let mut raw_rel_support: BTreeMap<String, usize> = BTreeMap::new();
    for t in tuples {
        *raw_label_support.entry(t.candidate_label.clone()).or_insert(0) += 1;
        *raw_label_support
            .entry(t.candidate_target_label.clone())
            .or_insert(0) += 1;
        *raw_rel_support.entry(t.relation_phrase.clone()).or_insert(0) += 1;
    }

    let mut label_alignments: BTreeMap<String, AlignmentDecision> = BTreeMap::new();
    let mut novel_labels: BTreeSet<String> = BTreeSet::new();

    // Stage 1 / Stage 2: Label resolution
    for (raw_lbl, &support) in &raw_label_support {
        match config.mode {
            InductionMode::UnconstrainedNeural => {
                let canon = canonicalize_pascal_case(raw_lbl);
                label_alignments.insert(
                    raw_lbl.clone(),
                    AlignmentDecision {
                        raw_candidate: raw_lbl.clone(),
                        canonical_target: canon,
                        stage: "stage1-neural-surface",
                        similarity_score: 1.0,
                        support,
                    },
                );
            }
            InductionMode::OntologyAlignedOnly | InductionMode::NeuroSymbolicMdl => {
                let (aligned, score, matched_ont) =
                    align_label_to_ontology(raw_lbl, ontology, config.ontology_alignment_threshold);
                if !matched_ont {
                    novel_labels.insert(aligned.clone());
                }
                label_alignments.insert(
                    raw_lbl.clone(),
                    AlignmentDecision {
                        raw_candidate: raw_lbl.clone(),
                        canonical_target: aligned,
                        stage: if matched_ont {
                            "stage2-ontology-aligned"
                        } else {
                            "stage2-novel-candidate"
                        },
                        similarity_score: score,
                        support,
                    },
                );
            }
        }
    }

    // Stage 1 / Stage 2: Relation resolution (using aligned endpoint labels for domain/range consistency!)
    let mut rel_endpoints: BTreeMap<String, (String, String)> = BTreeMap::new();
    for t in tuples {
        let sl = label_alignments
            .get(&t.candidate_label)
            .map(|a| a.canonical_target.clone())
            .unwrap_or_else(|| canonicalize_pascal_case(&t.candidate_label));
        let tl = label_alignments
            .get(&t.candidate_target_label)
            .map(|a| a.canonical_target.clone())
            .unwrap_or_else(|| canonicalize_pascal_case(&t.candidate_target_label));
        rel_endpoints.entry(t.relation_phrase.clone()).or_insert((sl, tl));
    }

    let mut relation_alignments: BTreeMap<String, AlignmentDecision> = BTreeMap::new();
    let mut novel_relations: BTreeSet<String> = BTreeSet::new();
    for (raw_rel, &support) in &raw_rel_support {
        match config.mode {
            InductionMode::UnconstrainedNeural => {
                let canon = canonicalize_screaming_snake(raw_rel);
                relation_alignments.insert(
                    raw_rel.clone(),
                    AlignmentDecision {
                        raw_candidate: raw_rel.clone(),
                        canonical_target: canon,
                        stage: "stage1-neural-surface",
                        similarity_score: 1.0,
                        support,
                    },
                );
            }
            InductionMode::OntologyAlignedOnly | InductionMode::NeuroSymbolicMdl => {
                let (sl, tl) = rel_endpoints
                    .get(raw_rel)
                    .cloned()
                    .unwrap_or_else(|| ("Entity".to_string(), "Entity".to_string()));
                let (aligned, score, matched_ont) = align_relation_to_ontology(
                    raw_rel,
                    &sl,
                    &tl,
                    ontology,
                    config.ontology_alignment_threshold,
                );
                if !matched_ont {
                    novel_relations.insert(aligned.clone());
                }
                relation_alignments.insert(
                    raw_rel.clone(),
                    AlignmentDecision {
                        raw_candidate: raw_rel.clone(),
                        canonical_target: aligned,
                        stage: if matched_ont {
                            "stage2-ontology-aligned"
                        } else {
                            "stage2-novel-candidate"
                        },
                        similarity_score: score,
                        support,
                    },
                );
            }
        }
    }

    // Measure Stage-1/2 pre-MDL bits
    let pre_labels: BTreeSet<String> = label_alignments
        .values()
        .map(|a| a.canonical_target.clone())
        .collect();
    let pre_triples: BTreeSet<(String, String, String)> = tuples
        .iter()
        .map(|t| {
            (
                label_alignments[&t.candidate_label].canonical_target.clone(),
                relation_alignments[&t.relation_phrase].canonical_target.clone(),
                label_alignments[&t.candidate_target_label]
                    .canonical_target
                    .clone(),
            )
        })
        .collect();
    let pre_entities: BTreeSet<(String, String)> = tuples
        .iter()
        .flat_map(|t| {
            [
                (
                    label_alignments[&t.candidate_label].canonical_target.clone(),
                    t.entity_mention.to_lowercase(),
                ),
                (
                    label_alignments[&t.candidate_target_label]
                        .canonical_target
                        .clone(),
                    t.target_mention.to_lowercase(),
                ),
            ]
        })
        .collect();

    let mdl_bits_before = compute_mdl_bits(
        pre_labels.len(),
        pre_triples.len(),
        0,
        pre_entities.len(),
        tuples.len(),
        0,
        0.0,
        config,
    );

    let mut reified_relations: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut accumulated_distortion = 0.0_f64;

    // Stage 3: Minimum-Description-Length (MDL) Schema Pruning & Attribute Reification
    if config.mode == InductionMode::NeuroSymbolicMdl {
        // 3a. Reify low-support attribute-like relations into typed properties when ΔL < 0
        for (raw_rel, &support) in &raw_rel_support {
            let dec = &relation_alignments[raw_rel];
            if dec.stage == "stage2-ontology-aligned" || support > config.reify_max_support {
                continue;
            }
            let matching_tuples: Vec<&CandidateTuple> = tuples
                .iter()
                .filter(|t| &t.relation_phrase == raw_rel)
                .collect();
            let tgt_mentions: Vec<&str> = matching_tuples
                .iter()
                .map(|t| t.target_mention.as_str())
                .collect();
            let Some(first_t) = matching_tuples.first() else {
                continue;
            };
            let src_canon = label_alignments[&first_t.candidate_label]
                .canonical_target
                .clone();
            let tgt_canon = label_alignments[&first_t.candidate_target_label]
                .canonical_target
                .clone();
            let tgt_is_ont = ontology.is_some_and(|o| o.classes.contains_key(&tgt_canon));

            if !tgt_is_ont
                && (looks_attribute_like(&tgt_canon, &tgt_mentions) || support == 1)
            {
                // ΔL of reifying 1 triple + singleton target instances into 1 property key:
                let saved_bits = config.mdl_triple_cost_bits - config.mdl_property_cost_bits;
                if saved_bits > 0.0 {
                    let prop_key = canonicalize_snake_property(raw_rel);
                    reified_relations.insert(raw_rel.clone(), (src_canon, prop_key));
                    novel_relations.remove(&dec.canonical_target);
                }
            }
        }

        // 3b. Greedy agglomerative MDL merging of near-duplicate novel labels
        let mut active_label_support: BTreeMap<String, usize> = BTreeMap::new();
        for t in tuples {
            if reified_relations.contains_key(&t.relation_phrase) {
                let sc = &label_alignments[&t.candidate_label].canonical_target;
                *active_label_support.entry(sc.clone()).or_insert(0) += 1;
            } else {
                let sc = &label_alignments[&t.candidate_label].canonical_target;
                let tc = &label_alignments[&t.candidate_target_label].canonical_target;
                *active_label_support.entry(sc.clone()).or_insert(0) += 1;
                *active_label_support.entry(tc.clone()).or_insert(0) += 1;
            }
        }

        let ont_classes: HashSet<String> = ontology
            .map(|o| o.classes.keys().cloned().collect())
            .unwrap_or_default();

        let mut label_remap: HashMap<String, String> = HashMap::new();
        let mut current_labels: Vec<String> = active_label_support.keys().cloned().collect();
        current_labels.sort();

        for i in 0..current_labels.len() {
            let cand = &current_labels[i];
            if ont_classes.contains(cand) {
                continue;
            }
            let cand_sup = active_label_support.get(cand).copied().unwrap_or(1);
            // Find closest higher-or-equal support target label (preferring ontology classes)
            let mut best_target: Option<(String, f64)> = None;
            for target in &current_labels {
                if target == cand || label_remap.contains_key(target) {
                    continue;
                }
                let tgt_sup = active_label_support.get(target).copied().unwrap_or(1);
                if !ont_classes.contains(target) && (tgt_sup < cand_sup || (tgt_sup == cand_sup && target > cand)) {
                    continue;
                }
                let sim = hybrid_concept_similarity(cand, None, target, None);
                if sim >= config.mdl_merge_similarity_threshold
                    && best_target.as_ref().is_none_or(|(_, bs)| sim > *bs)
                {
                    best_target = Some((target.clone(), sim));
                }
            }
            if let Some((tgt, sim)) = best_target {
                let distortion = (cand_sup as f64) * (1.0 - sim) * config.mdl_distortion_weight_bits;
                if distortion < config.mdl_label_cost_bits {
                    label_remap.insert(cand.clone(), tgt);
                    accumulated_distortion += distortion;
                }
            }
        }

        for dec in label_alignments.values_mut() {
            if let Some(mapped) = label_remap.get(&dec.canonical_target) {
                novel_labels.remove(&dec.canonical_target);
                dec.canonical_target = mapped.clone();
                dec.stage = "stage3-mdl-merged";
            }
        }

        // 3c. Greedy agglomerative MDL merging of near-duplicate novel relations sharing `(src, tgt)`
        let mut active_rel_groups: BTreeMap<(String, String, String), usize> = BTreeMap::new();
        for t in tuples {
            if reified_relations.contains_key(&t.relation_phrase) {
                continue;
            }
            let sc = label_alignments[&t.candidate_label].canonical_target.clone();
            let rc = relation_alignments[&t.relation_phrase]
                .canonical_target
                .clone();
            let tc = label_alignments[&t.candidate_target_label]
                .canonical_target
                .clone();
            *active_rel_groups.entry((sc, rc, tc)).or_insert(0) += 1;
        }

        let ont_rels: HashSet<String> = ontology
            .map(|o| o.relations.keys().cloned().collect())
            .unwrap_or_default();
        let triples_vec: Vec<((String, String, String), usize)> =
            active_rel_groups.into_iter().collect();
        let mut rel_remap: HashMap<String, String> = HashMap::new();

        for ((sc, rc, tc), sup) in &triples_vec {
            if ont_rels.contains(rc) {
                continue;
            }
            let mut best_r: Option<(String, f64)> = None;
            for ((osc, orc, otc), osup) in &triples_vec {
                if orc == rc || osc != sc || otc != tc || rel_remap.contains_key(orc) {
                    continue;
                }
                if !ont_rels.contains(orc) && (osup < sup || (osup == sup && orc > rc)) {
                    continue;
                }
                let sim = hybrid_concept_similarity(rc, None, orc, None);
                if sim >= config.mdl_merge_similarity_threshold
                    && best_r.as_ref().is_none_or(|(_, bs)| sim > *bs)
                {
                    best_r = Some((orc.clone(), sim));
                }
            }
            if let Some((target_rel, sim)) = best_r {
                let distortion = (*sup as f64) * (1.0 - sim) * config.mdl_distortion_weight_bits;
                if distortion < config.mdl_triple_cost_bits {
                    rel_remap.insert(rc.clone(), target_rel);
                    accumulated_distortion += distortion;
                }
            }
        }

        for dec in relation_alignments.values_mut() {
            if let Some(mapped) = rel_remap.get(&dec.canonical_target) {
                novel_relations.remove(&dec.canonical_target);
                dec.canonical_target = mapped.clone();
                dec.stage = "stage3-mdl-merged";
            }
        }
    }

    // Materialize deterministic `crate::schema_doc::Schema`
    let mut schema = Schema::default();
    let mut distinct_entities_by_label: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut edge_count = 0u64;
    let mut reified_instances = 0usize;

    for t in tuples {
        let src_lbl = label_alignments[&t.candidate_label].canonical_target.clone();
        distinct_entities_by_label
            .entry(src_lbl.clone())
            .or_default()
            .insert(t.entity_mention.trim().to_lowercase());
        let props = schema.properties.entry(src_lbl.clone()).or_default();
        props.insert("name".to_string());
        props.insert(SOURCE_URI.to_string());

        if let Some((_, prop_key)) = reified_relations.get(&t.relation_phrase) {
            props.insert(prop_key.clone());
            reified_instances += 1;
            continue;
        }

        let tgt_lbl = label_alignments[&t.candidate_target_label]
            .canonical_target
            .clone();
        let rel_ty = relation_alignments[&t.relation_phrase]
            .canonical_target
            .clone();
        distinct_entities_by_label
            .entry(tgt_lbl.clone())
            .or_default()
            .insert(t.target_mention.trim().to_lowercase());
        let tgt_props = schema.properties.entry(tgt_lbl.clone()).or_default();
        tgt_props.insert("name".to_string());
        tgt_props.insert(SOURCE_URI.to_string());

        *schema.edge_types.entry(rel_ty.clone()).or_insert(0) += 1;
        *schema
            .triples
            .entry((src_lbl, rel_ty, tgt_lbl))
            .or_insert(0) += 1;
        edge_count += 1;
    }

    let mut total_nodes = 0u64;
    for (lbl, ents) in &distinct_entities_by_label {
        let c = ents.len() as u64;
        if c > 0 {
            schema.labels.insert(lbl.clone(), c);
            total_nodes += c;
        }
    }
    schema.nodes = total_nodes;
    schema.edges = edge_count;

    // Clean up any novel_labels that no longer appear after reification
    novel_labels.retain(|l| schema.labels.contains_key(l));
    novel_relations.retain(|r| schema.edge_types.contains_key(r));

    let mdl_bits_after = compute_mdl_bits(
        schema.labels.len(),
        schema.triples.len(),
        reified_relations.len(),
        total_nodes as usize,
        edge_count as usize,
        reified_instances,
        accumulated_distortion,
        config,
    );

    InducedSchemaReport {
        schema_doc: schema,
        label_alignments,
        relation_alignments,
        reified_relations,
        novel_labels_retained: novel_labels,
        novel_relations_retained: novel_relations,
        mdl_bits_before,
        mdl_bits_after,
    }
}

impl InducedSchemaReport {
    /// Deterministically ingest `tuples` into `store` under the induced canonical schema,
    /// deduplicating entities by SGAF `(CanonicalLabel, normalized_name)` and attaching
    /// full `src/provenance.rs` + `TRUST-05` `_generated` metadata.
    pub fn ingest_into_store(
        &self,
        tuples: &[CandidateTuple],
        store: &mut GraphStore,
        tenant: &str,
    ) -> Result<IngestSummary, String> {
        let mut entity_map: HashMap<(String, String), NodeId> = HashMap::new();
        let mut summary = IngestSummary::default();

        let ensure_node = |store: &mut GraphStore,
                           entity_map: &mut HashMap<(String, String), NodeId>,
                           summary: &mut IngestSummary,
                           canonical_label: &str,
                           mention: &str,
                           span: &ProvenanceSpan|
         -> Result<NodeId, String> {
            let norm_key = mention.trim().to_lowercase();
            if let Some(&existing) = entity_map.get(&(canonical_label.to_string(), norm_key.clone()))
            {
                return Ok(existing);
            }
            let nid = store.create_node(canonical_label);
            store
                .set_node_property(
                    tenant,
                    nid,
                    "name",
                    PropertyValue::String(mention.trim().to_string()),
                )
                .map_err(|e| e.to_string())?;
            store
                .set_node_property(
                    tenant,
                    nid,
                    SOURCE_URI,
                    PropertyValue::String(span.source_uri.clone()),
                )
                .map_err(|e| e.to_string())?;
            store
                .set_node_property(
                    tenant,
                    nid,
                    SOURCE_VERSION,
                    PropertyValue::String(span.source_version.clone()),
                )
                .map_err(|e| e.to_string())?;
            store
                .set_node_property(
                    tenant,
                    nid,
                    RETRIEVED_AT,
                    PropertyValue::String(span.retrieved_at.clone()),
                )
                .map_err(|e| e.to_string())?;
            if let Some(lic) = &span.license {
                store
                    .set_node_property(
                        tenant,
                        nid,
                        LICENSE,
                        PropertyValue::String(lic.clone()),
                    )
                    .map_err(|e| e.to_string())?;
            }
            if let Some(b) = match span.redistributable {
                Redistributable::Yes => Some(true),
                Redistributable::No => Some(false),
                Redistributable::Unknown => None,
            } {
                store
                    .set_node_property(tenant, nid, REDISTRIBUTABLE, PropertyValue::Boolean(b))
                    .map_err(|e| e.to_string())?;
            }
            let mut gen_map = HashMap::new();
            gen_map.insert("created".to_string(), PropertyValue::Boolean(true));
            gen_map.insert(
                "pipeline".to_string(),
                PropertyValue::String("ai-19-neuro-symbolic-schema-induction".to_string()),
            );
            store
                .set_node_property(tenant, nid, GENERATED_PROPERTY, PropertyValue::Map(gen_map))
                .map_err(|e| e.to_string())?;

            entity_map.insert((canonical_label.to_string(), norm_key), nid);
            summary.nodes_created += 1;
            Ok(nid)
        };

        for t in tuples {
            let Some(src_dec) = self.label_alignments.get(&t.candidate_label) else {
                continue;
            };
            let src_id = ensure_node(
                store,
                &mut entity_map,
                &mut summary,
                &src_dec.canonical_target,
                &t.entity_mention,
                &t.span,
            )?;

            if let Some((_, prop_key)) = self.reified_relations.get(&t.relation_phrase) {
                store
                    .set_node_property(
                        tenant,
                        src_id,
                        prop_key,
                        PropertyValue::String(t.target_mention.trim().to_string()),
                    )
                    .map_err(|e| e.to_string())?;
                summary.properties_reified += 1;
                continue;
            }

            let Some(tgt_dec) = self.label_alignments.get(&t.candidate_target_label) else {
                continue;
            };
            let Some(rel_dec) = self.relation_alignments.get(&t.relation_phrase) else {
                continue;
            };
            let tgt_id = ensure_node(
                store,
                &mut entity_map,
                &mut summary,
                &tgt_dec.canonical_target,
                &t.target_mention,
                &t.span,
            )?;
            let eid = store
                .create_edge(src_id, tgt_id, rel_dec.canonical_target.as_str())
                .map_err(|e| e.to_string())?;
            store
                .set_edge_property(
                    eid,
                    SOURCE_URI,
                    PropertyValue::String(t.span.source_uri.clone()),
                )
                .map_err(|e| e.to_string())?;
            summary.edges_created += 1;
        }

        Ok(summary)
    }

    /// Generate bounded, deterministic typed MCP tool specifications (`JSON Schema`)
    /// from the MDL-pruned [`Schema`].
    pub fn generate_typed_mcp_tools(&self) -> Vec<JsonValue> {
        let mut tools = Vec::new();
        for (label, props) in &self.schema_doc.labels {
            let prop_list: Vec<String> = self
                .schema_doc
                .properties
                .get(label)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default();
            tools.push(json!({
                "name": format!("find_{}", label.to_lowercase()),
                "description": format!("Lookup :{} entities ({} indexed instances) by typed properties", label, props),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "select_properties": {
                            "type": "array",
                            "items": { "type": "string", "enum": prop_list }
                        },
                        "limit": { "type": "integer", "default": 25 }
                    }
                }
            }));
        }
        for (src, edge, tgt) in self.schema_doc.triples.keys() {
            tools.push(json!({
                "name": format!(
                    "traverse_{}_{}_to_{}",
                    src.to_lowercase(),
                    edge.to_lowercase(),
                    tgt.to_lowercase()
                ),
                "description": format!("Traverse (:{} )-[:{}]->(:{}) relationships", src, edge, tgt),
                "inputSchema": {
                    "type": "object",
                    "required": ["source_name"],
                    "properties": {
                        "source_name": { "type": "string" },
                        "limit": { "type": "integer", "default": 50 }
                    }
                }
            }));
        }
        tools
    }
}

// ---------------------------------------------------------------------------
// Schema-Induction Precision / Recall / F1 & Proliferation Evaluator (#2594)
// ---------------------------------------------------------------------------

/// Quantitative comparison of an induced [`Schema`] against a gold curated domain schema.
#[derive(Debug, Clone, Copy)]
pub struct SchemaF1Metrics {
    pub label_precision: f64,
    pub label_recall: f64,
    pub label_f1: f64,
    pub triple_precision: f64,
    pub triple_recall: f64,
    pub triple_f1: f64,
    pub combined_f1: f64,
    pub distinct_type_count: usize,
}

pub fn evaluate_against_gold_schema(
    induced: &Schema,
    gold_labels: &BTreeSet<String>,
    gold_triples: &BTreeSet<(String, String, String)>,
) -> SchemaF1Metrics {
    let ind_labels: BTreeSet<String> = induced.labels.keys().cloned().collect();
    let ind_triples: BTreeSet<(String, String, String)> = induced.triples.keys().cloned().collect();

    let (lp, lr, lf1) = set_prf(&ind_labels, gold_labels);
    let (tp, tr, tf1) = set_prf(&ind_triples, gold_triples);

    SchemaF1Metrics {
        label_precision: lp,
        label_recall: lr,
        label_f1: lf1,
        triple_precision: tp,
        triple_recall: tr,
        triple_f1: tf1,
        combined_f1: 0.5 * (lf1 + tf1),
        distinct_type_count: ind_labels.len() + induced.edge_types.len(),
    }
}

fn set_prf<T: Ord>(predicted: &BTreeSet<T>, gold: &BTreeSet<T>) -> (f64, f64, f64) {
    if predicted.is_empty() && gold.is_empty() {
        return (1.0, 1.0, 1.0);
    }
    if predicted.is_empty() || gold.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let tp = predicted.intersection(gold).count() as f64;
    let p = tp / (predicted.len() as f64);
    let r = tp / (gold.len() as f64);
    let f1 = if p + r <= 1e-12 {
        0.0
    } else {
        2.0 * p * r / (p + r)
    };
    (p, r, f1)
}
