//! Cross-vocabulary entity resolution (#318).
//!
//! Dedup elsewhere is exact match on an identifier key after trimming and
//! lower-casing. That is right for curated identifiers and cannot join two
//! sources that *name* one thing differently: OMOP says `Type 2 diabetes
//! mellitus` with a SNOMED code, a trial says `Diabetes Mellitus, Type 2` or
//! `T2DM`, PubMed files it under a MeSH heading.
//!
//! This module resolves such mentions against a set of target entities in
//! three steps, cheapest and most certain first, and stops at the first step
//! that says anything:
//!
//! 1. **Codes.** A mention's codes are looked up in a [`CrosswalkTable`] of
//!    `exactMatch` mappings between vocabularies (SNOMED, MeSH, MONDO, UMLS
//!    ...). Exact matches are transitive, so SNOMED → UMLS → MeSH is walked
//!    without anyone writing SNOMED → MeSH down. Broader, narrower and related
//!    mappings are kept in the table but never merge concepts: "a kind of"
//!    is not "the same as", and chaining it would collapse a hierarchy.
//! 2. **Normalized names.** Case, punctuation and word order removed, so
//!    `Diabetes Mellitus, Type 2` meets `type 2 diabetes mellitus`.
//! 3. **Embeddings** for the free-text tail. Target names are put in a vector
//!    index and the mention's nearest targets are the candidates. A clear
//!    winner — above a threshold, and ahead of the runner-up by a margin — is
//!    accepted; a close call goes to review rather than being guessed.
//!
//! # Materialize, don't inline
//!
//! The output is a [`ResolutionTable`]: one row per decision, with the score,
//! the method that made it, its evidence, the crosswalk version and the
//! embedding model. It is written as TSV so that it can be versioned and
//! reviewed, read back after review, and joined deterministically by
//! [`materialize`]. Nothing here calls a model at import time, and nothing
//! calls the network: an [`Embedder`] is a trait, and the two in this module
//! are offline — vectors computed elsewhere ([`PrecomputedEmbedder`]) and a
//! character n-gram hash ([`NgramHashEmbedder`]) that needs no model at all.
//!
//! Rows marked [`LinkStatus::NeedsReview`] are where an LLM adjudicator (or a
//! person) comes in; that step is not part of this module.

use crate::graph::{GraphStore, NodeId, PropertyValue};
use crate::vector::{DistanceMetric, VectorIndex};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::hash::Hash;

/// A crosswalk or resolution table could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    /// 1-based line number in the input.
    pub line: usize,
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}: {}", self.line, self.message)
    }
}

impl std::error::Error for ParseError {}

// ---------------------------------------------------------------------------
// Codes
// ---------------------------------------------------------------------------

/// A code in a named vocabulary, such as `SNOMED:44054006` or `MESH:D003924`.
///
/// Both halves are trimmed and upper-cased, and a value that repeats its own
/// system as a prefix (`MONDO:0005148` given as the value for system `MONDO`)
/// loses it. Upper-casing is safe for the vocabularies this is meant for —
/// SNOMED, MeSH, MONDO, UMLS, RxNorm, LOINC, ICD, DOID, OMIM, EFO — whose
/// identifiers do not distinguish case.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Code {
    pub system: String,
    pub value: String,
}

impl Code {
    pub fn new(system: &str, value: &str) -> Self {
        let system = system.trim().to_uppercase();
        let mut value = value.trim().to_uppercase();
        let prefix = format!("{}:", system);
        if let Some(rest) = value.strip_prefix(&prefix) {
            value = rest.trim().to_string();
        }
        Code { system, value }
    }

    /// Parse a compact form, `SYSTEM:value`. The split is at the first colon,
    /// so a value that itself contains colons survives.
    pub fn parse(s: &str) -> Option<Self> {
        let (system, value) = s.split_once(':')?;
        if system.trim().is_empty() || value.trim().is_empty() {
            return None;
        }
        Some(Code::new(system, value))
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.system, self.value)
    }
}

// ---------------------------------------------------------------------------
// Equivalence classes
// ---------------------------------------------------------------------------

/// Union-find whose representative is the smallest member, so the canonical
/// name of a class does not depend on the order the pairs were added in.
#[derive(Debug, Clone)]
struct Classes<T> {
    index: HashMap<T, usize>,
    parent: Vec<usize>,
    size: Vec<usize>,
    /// Smallest member, kept at each root.
    least: Vec<T>,
}

impl<T> Default for Classes<T> {
    fn default() -> Self {
        Classes {
            index: HashMap::new(),
            parent: Vec::new(),
            size: Vec::new(),
            least: Vec::new(),
        }
    }
}

impl<T: Clone + Eq + Hash + Ord> Classes<T> {
    fn intern(&mut self, t: &T) -> usize {
        if let Some(&i) = self.index.get(t) {
            return i;
        }
        let i = self.parent.len();
        self.index.insert(t.clone(), i);
        self.parent.push(i);
        self.size.push(1);
        self.least.push(t.clone());
        i
    }

    // Union by size keeps the trees shallow enough that a `&self` find
    // without path compression stays logarithmic.
    fn root(&self, mut i: usize) -> usize {
        while self.parent[i] != i {
            i = self.parent[i];
        }
        i
    }

    fn union(&mut self, a: &T, b: &T) {
        let (ia, ib) = (self.intern(a), self.intern(b));
        let (mut ra, mut rb) = (self.root(ia), self.root(ib));
        if ra == rb {
            return;
        }
        if self.size[ra] < self.size[rb] {
            std::mem::swap(&mut ra, &mut rb);
        }
        self.parent[rb] = ra;
        self.size[ra] += self.size[rb];
        if self.least[rb] < self.least[ra] {
            self.least[ra] = self.least[rb].clone();
        }
    }

    fn canonical(&self, t: &T) -> Option<&T> {
        let i = *self.index.get(t)?;
        Some(&self.least[self.root(i)])
    }
}

/// Labels that name the same kind of thing in different sources, such as
/// PubMed's `MeSHTerm` and Clinical Trials' `MeSHDescriptor`.
///
/// Used by the [`Resolver`] to keep a mention from resolving to a target of an
/// unrelated kind. A label nobody declared is equivalent only to itself.
#[derive(Debug, Clone, Default)]
pub struct LabelEquivalence {
    classes: Classes<String>,
}

impl LabelEquivalence {
    pub fn new() -> Self {
        Self::default()
    }

    /// Declare `a` and `b` the same kind. Transitive.
    pub fn add(&mut self, a: &str, b: &str) -> &mut Self {
        self.classes.union(&a.to_string(), &b.to_string());
        self
    }

    /// The name the class of `label` is known by: its smallest member, or
    /// `label` itself if it was never declared.
    pub fn canonical<'a>(&'a self, label: &'a str) -> &'a str {
        self.classes
            .canonical(&label.to_string())
            .map(String::as_str)
            .unwrap_or(label)
    }

    pub fn same(&self, a: &str, b: &str) -> bool {
        a == b || self.canonical(a) == self.canonical(b)
    }
}

// ---------------------------------------------------------------------------
// The crosswalk
// ---------------------------------------------------------------------------

/// How two codes relate, in SKOS terms. Only [`Exact`](Self::Exact) merges
/// concepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum MappingPredicate {
    Exact,
    Close,
    Broad,
    Narrow,
    Related,
}

impl MappingPredicate {
    pub fn as_str(self) -> &'static str {
        match self {
            MappingPredicate::Exact => "skos:exactMatch",
            MappingPredicate::Close => "skos:closeMatch",
            MappingPredicate::Broad => "skos:broadMatch",
            MappingPredicate::Narrow => "skos:narrowMatch",
            MappingPredicate::Related => "skos:relatedMatch",
        }
    }

    /// Accepts the SKOS CURIE or the bare word (`exact`, `exactMatch`).
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        let s = s.strip_prefix("skos:").unwrap_or(s).to_ascii_lowercase();
        let s = s.strip_suffix("match").unwrap_or(&s);
        match s {
            "exact" => Some(MappingPredicate::Exact),
            "close" => Some(MappingPredicate::Close),
            "broad" => Some(MappingPredicate::Broad),
            "narrow" => Some(MappingPredicate::Narrow),
            "related" => Some(MappingPredicate::Related),
            _ => None,
        }
    }
}

/// One row of a crosswalk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    pub subject: Code,
    pub predicate: MappingPredicate,
    pub object: Code,
    /// Where the mapping came from (`UMLS 2025AA MRCONSO`, `MONDO xref`).
    pub source: String,
}

/// A versioned set of mappings between vocabularies.
///
/// The version is required and travels onto every link resolved through the
/// table, so a link can always be traced back to the crosswalk that made it.
#[derive(Debug, Clone)]
pub struct CrosswalkTable {
    version: String,
    mappings: Vec<Mapping>,
    concepts: Classes<Code>,
}

impl CrosswalkTable {
    pub fn new(version: impl Into<String>) -> Self {
        CrosswalkTable {
            version: version.into(),
            mappings: Vec::new(),
            concepts: Classes::default(),
        }
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn mappings(&self) -> &[Mapping] {
        &self.mappings
    }

    pub fn add(&mut self, mapping: Mapping) {
        if mapping.predicate == MappingPredicate::Exact {
            self.concepts.union(&mapping.subject, &mapping.object);
        }
        self.mappings.push(mapping);
    }

    /// Add an `exactMatch` between two codes.
    pub fn add_exact(&mut self, a: Code, b: Code, source: &str) {
        self.add(Mapping {
            subject: a,
            predicate: MappingPredicate::Exact,
            object: b,
            source: source.to_string(),
        });
    }

    /// The code that stands for the concept `code` belongs to. A code the
    /// table has never seen stands for itself.
    pub fn concept(&self, code: &Code) -> Code {
        self.concepts
            .canonical(code)
            .cloned()
            .unwrap_or_else(|| code.clone())
    }

    /// Whether two codes name one concept, through any chain of `exactMatch`.
    pub fn same_concept(&self, a: &Code, b: &Code) -> bool {
        a == b || self.concept(a) == self.concept(b)
    }

    /// Read a TSV in the shape of an SSSOM table: a header naming at least
    /// `subject_id`, `predicate_id` and `object_id`, optionally
    /// `mapping_justification` or `source`. Lines starting with `#` are
    /// comments. Codes are written `SYSTEM:value`.
    pub fn from_tsv(version: impl Into<String>, input: &str) -> Result<Self, ParseError> {
        let mut table = CrosswalkTable::new(version);
        let mut columns: Option<(usize, usize, usize, Option<usize>)> = None;
        for (n, raw) in input.lines().enumerate() {
            let line = n + 1;
            if raw.trim().is_empty() || raw.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = raw.split('\t').collect();
            let Some((s, p, o, src)) = columns else {
                let find = |name: &str| fields.iter().position(|f| f.trim() == name);
                let need = |name: &str| {
                    find(name).ok_or_else(|| ParseError {
                        line,
                        message: format!("header has no `{}` column", name),
                    })
                };
                columns = Some((
                    need("subject_id")?,
                    need("predicate_id")?,
                    need("object_id")?,
                    find("mapping_justification").or_else(|| find("source")),
                ));
                continue;
            };
            let field = |i: usize| fields.get(i).map(|f| f.trim()).unwrap_or("");
            let code = |i: usize| {
                Code::parse(field(i)).ok_or_else(|| ParseError {
                    line,
                    message: format!("`{}` is not a SYSTEM:value code", field(i)),
                })
            };
            let predicate = MappingPredicate::parse(field(p)).ok_or_else(|| ParseError {
                line,
                message: format!("unknown predicate `{}`", field(p)),
            })?;
            table.add(Mapping {
                subject: code(s)?,
                predicate,
                object: code(o)?,
                source: src.map(field).unwrap_or("").to_string(),
            });
        }
        Ok(table)
    }

    /// Write the table in the form [`from_tsv`](Self::from_tsv) reads.
    pub fn to_tsv(&self) -> String {
        let mut out = format!(
            "# crosswalk_version: {}\nsubject_id\tpredicate_id\tobject_id\tmapping_justification\n",
            escape(&self.version)
        );
        for m in &self.mappings {
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\n",
                m.subject,
                m.predicate.as_str(),
                m.object,
                escape(&m.source)
            ));
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Names and embeddings
// ---------------------------------------------------------------------------

/// Lower-case, drop punctuation, sort the words.
///
/// Word order is dropped because vocabularies invert headings (`Diabetes
/// Mellitus, Type 2`); it can join two names that differ only in order, and a
/// match made this way is labelled [`MatchMethod::NormalizedName`] so that it
/// can be told apart from a code match.
pub fn normalize_name(name: &str) -> String {
    let lowered = name.to_lowercase();
    let mut words: Vec<&str> = lowered
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect();
    words.sort_unstable();
    words.join(" ")
}

/// Turns text into a vector. Implementations must be deterministic for a
/// given `model_id`, because the model id is recorded on every link the
/// vectors decide and a re-run must reproduce them.
pub trait Embedder {
    /// Recorded on each embedding-decided link.
    fn model_id(&self) -> &str;
    /// `None` when there is no vector for `text`; the mention is then left
    /// unresolved rather than guessed.
    fn embed(&self, text: &str) -> Option<Vec<f32>>;
}

/// Vectors computed elsewhere — by an embedding service in a batch job, say —
/// and looked up by text. Keys are compared after [`normalize_name`].
#[derive(Debug, Clone)]
pub struct PrecomputedEmbedder {
    model_id: String,
    vectors: HashMap<String, Vec<f32>>,
}

impl PrecomputedEmbedder {
    pub fn new(model_id: impl Into<String>) -> Self {
        PrecomputedEmbedder {
            model_id: model_id.into(),
            vectors: HashMap::new(),
        }
    }

    pub fn insert(&mut self, text: &str, vector: Vec<f32>) -> &mut Self {
        self.vectors.insert(normalize_name(text), vector);
        self
    }
}

impl Embedder for PrecomputedEmbedder {
    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn embed(&self, text: &str) -> Option<Vec<f32>> {
        self.vectors.get(&normalize_name(text)).cloned()
    }
}

/// Character trigrams of the normalized name, hashed into `dims` buckets and
/// scaled to unit length. No model and no network: a lexical baseline that
/// catches spelling variants (`diabetes mellitus type ii`) but not synonyms
/// or acronyms (`T2DM`), which need a real embedding model.
#[derive(Debug, Clone)]
pub struct NgramHashEmbedder {
    dims: usize,
    model_id: String,
}

impl NgramHashEmbedder {
    pub fn new(dims: usize) -> Self {
        let dims = dims.max(1);
        NgramHashEmbedder {
            dims,
            model_id: format!("ngram-hash-3/{}", dims),
        }
    }
}

impl Embedder for NgramHashEmbedder {
    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn embed(&self, text: &str) -> Option<Vec<f32>> {
        let norm = normalize_name(text);
        if norm.is_empty() {
            return None;
        }
        let padded: Vec<char> = format!("  {} ", norm).chars().collect();
        let mut v = vec![0f32; self.dims];
        for gram in padded.windows(3) {
            // FNV-1a: stable across builds and platforms, unlike `DefaultHasher`.
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for c in gram {
                for b in (*c as u32).to_le_bytes() {
                    h ^= b as u64;
                    h = h.wrapping_mul(0x0000_0100_0000_01b3);
                }
            }
            v[(h % self.dims as u64) as usize] += 1.0;
        }
        let norm2: f32 = v.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm2 > 0.0 {
            for x in &mut v {
                *x /= norm2;
            }
        }
        Some(v)
    }
}

// ---------------------------------------------------------------------------
// Resolution
// ---------------------------------------------------------------------------

/// An entity mentions resolve to.
#[derive(Debug, Clone, Default)]
pub struct Target {
    /// Stable identifier, written into the resolution table.
    pub id: String,
    pub label: String,
    /// Preferred name first, then synonyms.
    pub names: Vec<String>,
    pub codes: Vec<Code>,
}

/// A record to resolve: a condition string from a trial, a drug name from
/// FAERS, a coded row from OMOP.
#[derive(Debug, Clone, Default)]
pub struct Mention {
    pub id: String,
    pub label: String,
    pub text: String,
    pub codes: Vec<Code>,
}

/// Which step made a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum MatchMethod {
    /// The mention and the target carry the same code.
    SharedCode,
    /// Their codes differ but the crosswalk says they name one concept.
    Crosswalk,
    /// Their names are equal after [`normalize_name`].
    NormalizedName,
    /// Nearest in embedding space.
    Embedding,
}

impl MatchMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            MatchMethod::SharedCode => "shared_code",
            MatchMethod::Crosswalk => "crosswalk",
            MatchMethod::NormalizedName => "normalized_name",
            MatchMethod::Embedding => "embedding",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "shared_code" => Some(MatchMethod::SharedCode),
            "crosswalk" => Some(MatchMethod::Crosswalk),
            "normalized_name" => Some(MatchMethod::NormalizedName),
            "embedding" => Some(MatchMethod::Embedding),
            _ => None,
        }
    }

    /// Whether the method is deterministic given the crosswalk alone.
    pub fn is_deterministic(self) -> bool {
        !matches!(self, MatchMethod::Embedding)
    }
}

/// What became of a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LinkStatus {
    /// Will be materialized.
    Accepted,
    /// One of several candidates, or a single one below the accept bar.
    /// Waits for an adjudicator.
    NeedsReview,
    /// A reviewer said no. Kept so that the decision is not made again.
    Rejected,
    /// No candidate at all. `target_id` is empty.
    Unresolved,
}

impl LinkStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            LinkStatus::Accepted => "accepted",
            LinkStatus::NeedsReview => "needs_review",
            LinkStatus::Rejected => "rejected",
            LinkStatus::Unresolved => "unresolved",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "accepted" => Some(LinkStatus::Accepted),
            "needs_review" => Some(LinkStatus::NeedsReview),
            "rejected" => Some(LinkStatus::Rejected),
            "unresolved" => Some(LinkStatus::Unresolved),
            _ => None,
        }
    }
}

/// One row of a resolution table.
#[derive(Debug, Clone, PartialEq)]
pub struct Link {
    pub mention_id: String,
    /// Empty for an unresolved mention.
    pub target_id: String,
    pub status: LinkStatus,
    pub method: Option<MatchMethod>,
    /// 1.0 for a deterministic match, cosine similarity for an embedding one.
    pub score: f64,
    /// What the decision rested on, for a reviewer.
    pub evidence: String,
    pub crosswalk_version: String,
    /// The embedder's model id, for an embedding-decided row.
    pub model: Option<String>,
}

/// Thresholds for the embedding step. Cosine similarity throughout.
#[derive(Debug, Clone)]
pub struct ResolverConfig {
    /// A best candidate at or above this, and ahead of the runner-up by at
    /// least `min_margin`, is accepted.
    pub accept_threshold: f64,
    pub min_margin: f64,
    /// Candidates at or above this, short of acceptance, go to review.
    /// Below it the mention is unresolved.
    pub review_threshold: f64,
    /// How many candidates a review row lists.
    pub top_k: usize,
    /// Up to this many target names the search is exact; above it the HNSW
    /// graph is searched. Exact is cheap at that size and makes small
    /// crosswalks reproducible to the last digit.
    pub exact_below: usize,
}

impl Default for ResolverConfig {
    fn default() -> Self {
        ResolverConfig {
            accept_threshold: 0.92,
            min_margin: 0.05,
            review_threshold: 0.75,
            top_k: 3,
            exact_below: 4096,
        }
    }
}

/// Resolves mentions against a fixed set of targets.
pub struct Resolver<'a> {
    targets: Vec<Target>,
    crosswalk: &'a CrosswalkTable,
    labels: Option<LabelEquivalence>,
    embedder: Option<&'a dyn Embedder>,
    config: ResolverConfig,
    /// Concept → targets carrying a code of it.
    by_concept: BTreeMap<Code, BTreeSet<usize>>,
    /// Normalized name → targets.
    by_name: BTreeMap<String, BTreeSet<usize>>,
    /// One entry per embedded target name: the target it belongs to.
    vector_owner: Vec<usize>,
    index: Option<VectorIndex>,
}

impl<'a> Resolver<'a> {
    /// Index `targets` for resolution. With an `embedder`, every target name
    /// it can embed goes into a cosine vector index; names it cannot embed
    /// are skipped. All target vectors must have one dimension.
    pub fn new(
        targets: Vec<Target>,
        crosswalk: &'a CrosswalkTable,
        embedder: Option<&'a dyn Embedder>,
        config: ResolverConfig,
    ) -> Result<Self, String> {
        let mut by_concept: BTreeMap<Code, BTreeSet<usize>> = BTreeMap::new();
        let mut by_name: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        let mut vector_owner = Vec::new();
        let mut index: Option<VectorIndex> = None;
        for (i, t) in targets.iter().enumerate() {
            for c in &t.codes {
                by_concept
                    .entry(crosswalk.concept(c))
                    .or_default()
                    .insert(i);
            }
            for name in &t.names {
                let norm = normalize_name(name);
                if !norm.is_empty() {
                    by_name.entry(norm).or_default().insert(i);
                }
                let Some(embedder) = embedder else { continue };
                let Some(v) = embedder.embed(name) else {
                    continue;
                };
                let idx =
                    index.get_or_insert_with(|| VectorIndex::new(v.len(), DistanceMetric::Cosine));
                idx.add(NodeId::new(vector_owner.len() as u64), &v)
                    .map_err(|e| format!("target `{}` name `{}`: {}", t.id, name, e))?;
                vector_owner.push(i);
            }
        }
        Ok(Resolver {
            targets,
            crosswalk,
            labels: None,
            embedder,
            config,
            by_concept,
            by_name,
            vector_owner,
            index,
        })
    }

    /// Only resolve a mention to a target whose label is equivalent to its
    /// own. Without this, labels are not compared.
    pub fn with_labels(mut self, labels: LabelEquivalence) -> Self {
        self.labels = Some(labels);
        self
    }

    fn label_ok(&self, mention: &Mention, target: usize) -> bool {
        match &self.labels {
            None => true,
            Some(eq) => eq.same(&mention.label, &self.targets[target].label),
        }
    }

    fn row(&self, mention: &Mention, target: usize, status: LinkStatus) -> Link {
        Link {
            mention_id: mention.id.clone(),
            target_id: self.targets[target].id.clone(),
            status,
            method: None,
            score: 1.0,
            evidence: String::new(),
            crosswalk_version: self.crosswalk.version().to_string(),
            model: None,
        }
    }

    /// One accepted row, or review rows for every candidate.
    fn decide(&self, mention: &Mention, hits: BTreeMap<usize, (MatchMethod, String)>) -> Vec<Link> {
        let status = if hits.len() == 1 {
            LinkStatus::Accepted
        } else {
            LinkStatus::NeedsReview
        };
        hits.into_iter()
            .map(|(t, (method, evidence))| Link {
                method: Some(method),
                evidence,
                ..self.row(mention, t, status)
            })
            .collect()
    }

    fn by_codes(&self, mention: &Mention) -> BTreeMap<usize, (MatchMethod, String)> {
        let mut hits: BTreeMap<usize, (MatchMethod, String)> = BTreeMap::new();
        for mc in &mention.codes {
            let concept = self.crosswalk.concept(mc);
            let Some(targets) = self.by_concept.get(&concept) else {
                continue;
            };
            for &t in targets {
                if !self.label_ok(mention, t) {
                    continue;
                }
                // Prefer the target code equal to the mention's, then the
                // smallest, so the evidence is the same on every run.
                let mut same: Vec<&Code> = self.targets[t]
                    .codes
                    .iter()
                    .filter(|c| self.crosswalk.concept(c) == concept)
                    .collect();
                same.sort();
                let (method, evidence) = if same.contains(&mc) {
                    (MatchMethod::SharedCode, mc.to_string())
                } else {
                    let tc = same.first().map(|c| c.to_string()).unwrap_or_default();
                    (
                        MatchMethod::Crosswalk,
                        format!("{} = {} (concept {})", mc, tc, concept),
                    )
                };
                // A shared code is stronger evidence than a crosswalk hop;
                // keep it if both apply.
                match hits.get(&t) {
                    Some((MatchMethod::SharedCode, _)) => {}
                    _ => {
                        hits.insert(t, (method, evidence));
                    }
                }
            }
        }
        hits
    }

    fn by_name(&self, mention: &Mention) -> BTreeMap<usize, (MatchMethod, String)> {
        let norm = normalize_name(&mention.text);
        let mut hits = BTreeMap::new();
        if let Some(targets) = self.by_name.get(&norm) {
            for &t in targets {
                if self.label_ok(mention, t) {
                    hits.insert(t, (MatchMethod::NormalizedName, format!("name `{}`", norm)));
                }
            }
        }
        hits
    }

    fn by_embedding(&self, mention: &Mention) -> Vec<Link> {
        let (Some(embedder), Some(index)) = (self.embedder, &self.index) else {
            return Vec::new();
        };
        let Some(q) = embedder.embed(&mention.text) else {
            return Vec::new();
        };
        if q.len() != index.dimensions() {
            return Vec::new();
        }
        // A target has one vector per name, so ask for enough rows that
        // `top_k` distinct targets survive the fold below.
        let n = self.vector_owner.len();
        let want = (self.config.top_k.max(2) * 4).min(n);
        let keep = |id: NodeId| self.label_ok(mention, self.vector_owner[id.as_u64() as usize]);
        let found = if n <= self.config.exact_below {
            index.search_exact_where(&q, want, &keep)
        } else {
            index.search_inline_where(&q, want, None, &keep)
        };
        let Ok(found) = found else { return Vec::new() };

        // Best similarity per target.
        let mut best: BTreeMap<usize, f64> = BTreeMap::new();
        for (id, distance) in found {
            let t = self.vector_owner[id.as_u64() as usize];
            let sim = 1.0 - distance as f64;
            let e = best.entry(t).or_insert(f64::MIN);
            if sim > *e {
                *e = sim;
            }
        }
        let mut ranked: Vec<(usize, f64)> = best.into_iter().collect();
        // Highest first; ties by target id, so the order is reproducible.
        ranked.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| self.targets[a.0].id.cmp(&self.targets[b.0].id))
        });
        let Some(&(top, top_score)) = ranked.first() else {
            return Vec::new();
        };
        let runner_up = ranked.get(1).map(|r| r.1).unwrap_or(f64::MIN);
        let margin = top_score - runner_up;
        let model = Some(embedder.model_id().to_string());
        let link = |t: usize, score: f64, status: LinkStatus| Link {
            method: Some(MatchMethod::Embedding),
            score,
            evidence: format!(
                "cosine {:.4} to `{}`, margin {:.4}",
                score,
                self.targets[t]
                    .names
                    .first()
                    .map(String::as_str)
                    .unwrap_or(""),
                if t == top { margin } else { score - top_score }
            ),
            model: model.clone(),
            ..self.row(mention, t, status)
        };

        if top_score >= self.config.accept_threshold && margin >= self.config.min_margin {
            return vec![link(top, top_score, LinkStatus::Accepted)];
        }
        ranked
            .into_iter()
            .take(self.config.top_k)
            .filter(|&(_, s)| s >= self.config.review_threshold)
            .map(|(t, s)| link(t, s, LinkStatus::NeedsReview))
            .collect()
    }

    /// Resolve one mention: codes, then names, then embeddings. Always
    /// returns at least one row; an [`LinkStatus::Unresolved`] row when
    /// nothing matched.
    pub fn resolve(&self, mention: &Mention) -> Vec<Link> {
        let hits = self.by_codes(mention);
        if !hits.is_empty() {
            return self.decide(mention, hits);
        }
        let hits = self.by_name(mention);
        if !hits.is_empty() {
            return self.decide(mention, hits);
        }
        let rows = self.by_embedding(mention);
        if !rows.is_empty() {
            return rows;
        }
        vec![Link {
            mention_id: mention.id.clone(),
            target_id: String::new(),
            status: LinkStatus::Unresolved,
            method: None,
            score: 0.0,
            evidence: String::new(),
            crosswalk_version: self.crosswalk.version().to_string(),
            model: None,
        }]
    }

    /// Resolve every mention into one table, in the order given.
    pub fn resolve_all(&self, mentions: &[Mention]) -> ResolutionTable {
        ResolutionTable {
            rows: mentions.iter().flat_map(|m| self.resolve(m)).collect(),
        }
    }
}

// ---------------------------------------------------------------------------
// The materialized table
// ---------------------------------------------------------------------------

const RESOLUTION_HEADER: &str =
    "mention_id\ttarget_id\tstatus\tmethod\tscore\tevidence\tcrosswalk_version\tmodel";

/// The reviewable output of a resolution run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResolutionTable {
    pub rows: Vec<Link>,
}

/// Counts by status, for a run report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResolutionSummary {
    /// Distinct mentions in the table.
    pub mentions: usize,
    pub accepted: usize,
    /// Mentions with at least one row waiting for review.
    pub needs_review: usize,
    pub unresolved: usize,
}

impl ResolutionTable {
    pub fn accepted(&self) -> impl Iterator<Item = &Link> {
        self.rows
            .iter()
            .filter(|r| r.status == LinkStatus::Accepted)
    }

    pub fn summary(&self) -> ResolutionSummary {
        let mut by_mention: BTreeMap<&str, BTreeSet<LinkStatus>> = BTreeMap::new();
        for r in &self.rows {
            by_mention
                .entry(&r.mention_id)
                .or_default()
                .insert(r.status);
        }
        let mut s = ResolutionSummary {
            mentions: by_mention.len(),
            ..Default::default()
        };
        for statuses in by_mention.values() {
            if statuses.contains(&LinkStatus::Accepted) {
                s.accepted += 1;
            } else if statuses.contains(&LinkStatus::NeedsReview) {
                s.needs_review += 1;
            } else if statuses.contains(&LinkStatus::Unresolved) {
                s.unresolved += 1;
            }
        }
        s
    }

    pub fn to_tsv(&self) -> String {
        let mut out = String::from(RESOLUTION_HEADER);
        out.push('\n');
        for r in &self.rows {
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\t{:.6}\t{}\t{}\t{}\n",
                escape(&r.mention_id),
                escape(&r.target_id),
                r.status.as_str(),
                r.method.map(MatchMethod::as_str).unwrap_or(""),
                r.score,
                escape(&r.evidence),
                escape(&r.crosswalk_version),
                escape(r.model.as_deref().unwrap_or("")),
            ));
        }
        out
    }

    /// Read a table written by [`to_tsv`](Self::to_tsv), typically after a
    /// reviewer has changed `needs_review` rows to `accepted` or `rejected`.
    pub fn from_tsv(input: &str) -> Result<Self, ParseError> {
        let mut rows = Vec::new();
        let mut header_seen = false;
        for (n, raw) in input.lines().enumerate() {
            let line = n + 1;
            if raw.trim().is_empty() || raw.starts_with('#') {
                continue;
            }
            if !header_seen {
                if raw.trim_end() != RESOLUTION_HEADER {
                    return Err(ParseError {
                        line,
                        message: format!("expected header `{}`", RESOLUTION_HEADER),
                    });
                }
                header_seen = true;
                continue;
            }
            let f: Vec<&str> = raw.split('\t').collect();
            if f.len() != 8 {
                return Err(ParseError {
                    line,
                    message: format!("expected 8 fields, found {}", f.len()),
                });
            }
            let err = |message: String| ParseError { line, message };
            let status =
                LinkStatus::parse(f[2]).ok_or_else(|| err(format!("unknown status `{}`", f[2])))?;
            let method = if f[3].trim().is_empty() {
                None
            } else {
                Some(
                    MatchMethod::parse(f[3])
                        .ok_or_else(|| err(format!("unknown method `{}`", f[3])))?,
                )
            };
            let score: f64 = f[4]
                .trim()
                .parse()
                .map_err(|_| err(format!("score `{}` is not a number", f[4])))?;
            let model = unescape(f[7]);
            rows.push(Link {
                mention_id: unescape(f[0]),
                target_id: unescape(f[1]),
                status,
                method,
                score,
                evidence: unescape(f[5]),
                crosswalk_version: unescape(f[6]),
                model: if model.is_empty() { None } else { Some(model) },
            });
        }
        Ok(ResolutionTable { rows })
    }
}

fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// The edge type [`materialize`] writes by default.
pub const RESOLVES_TO: &str = "RESOLVES_TO";

/// What [`materialize`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    pub edges: usize,
    /// Accepted rows naming a mention or target the graph does not have.
    pub missing_endpoints: usize,
}

/// Write each accepted row as an edge from the mention's node to the target's.
///
/// `node_for` maps a table identifier to a node; it is the caller's because
/// the identifier scheme is theirs. The edge carries `match_score`,
/// `match_method`, `match_evidence`, `crosswalk_version`, `embedding_model`
/// when there is one, and the crosswalk version again as
/// [`provenance::SOURCE_VERSION`](crate::provenance::SOURCE_VERSION) — with
/// `source_uri`, when given, as `__source_uri` — so the link answers the
/// same provenance questions a node does.
pub fn materialize(
    store: &mut GraphStore,
    table: &ResolutionTable,
    node_for: &dyn Fn(&str) -> Option<NodeId>,
    edge_type: &str,
    source_uri: Option<&str>,
) -> Result<MaterializeReport, crate::graph::GraphError> {
    let mut report = MaterializeReport::default();
    for row in table.accepted() {
        let (Some(from), Some(to)) = (node_for(&row.mention_id), node_for(&row.target_id)) else {
            report.missing_endpoints += 1;
            continue;
        };
        let e = store.create_edge(from, to, edge_type)?;
        store.set_edge_property(e, "match_score", PropertyValue::Float(row.score))?;
        if let Some(m) = row.method {
            store.set_edge_property(e, "match_method", m.as_str())?;
        }
        store.set_edge_property(e, "match_evidence", row.evidence.as_str())?;
        store.set_edge_property(e, "crosswalk_version", row.crosswalk_version.as_str())?;
        store.set_edge_property(
            e,
            crate::provenance::SOURCE_VERSION,
            row.crosswalk_version.as_str(),
        )?;
        if let Some(model) = &row.model {
            store.set_edge_property(e, "embedding_model", model.as_str())?;
        }
        if let Some(uri) = source_uri {
            store.set_edge_property(e, crate::provenance::SOURCE_URI, uri)?;
        }
        report.edges += 1;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(s: &str) -> Code {
        Code::parse(s).unwrap()
    }

    fn target(id: &str, label: &str, names: &[&str], codes: &[&str]) -> Target {
        Target {
            id: id.into(),
            label: label.into(),
            names: names.iter().map(|s| s.to_string()).collect(),
            codes: codes.iter().map(|s| c(s)).collect(),
        }
    }

    fn mention(id: &str, label: &str, text: &str, codes: &[&str]) -> Mention {
        Mention {
            id: id.into(),
            label: label.into(),
            text: text.into(),
            codes: codes.iter().map(|s| c(s)).collect(),
        }
    }

    /// SNOMED -> UMLS -> MeSH, and UMLS -> MONDO: no SNOMED -> MeSH row.
    fn diabetes_crosswalk() -> CrosswalkTable {
        let mut x = CrosswalkTable::new("test-xw-1");
        x.add_exact(c("SNOMED:44054006"), c("UMLS:C0011860"), "umls");
        x.add_exact(c("UMLS:C0011860"), c("MESH:D003924"), "umls");
        x.add_exact(c("MONDO:0005148"), c("UMLS:C0011860"), "mondo xref");
        x.add(Mapping {
            subject: c("MESH:D003924"),
            predicate: MappingPredicate::Broad,
            object: c("MESH:D003920"),
            source: "mesh tree".into(),
        });
        x.add_exact(c("SNOMED:38341003"), c("MESH:D006973"), "umls");
        x
    }

    fn disease_targets() -> Vec<Target> {
        vec![
            target(
                "mondo:t2d",
                "Disease",
                &["Type 2 diabetes mellitus"],
                &["MONDO:0005148"],
            ),
            target(
                "mesh:dm",
                "Disease",
                &["Diabetes Mellitus"],
                &["MESH:D003920"],
            ),
            target("mesh:htn", "Disease", &["Hypertension"], &["MESH:D006973"]),
        ]
    }

    #[test]
    fn code_normalization() {
        assert_eq!(Code::new(" mondo ", "MONDO:0005148"), c("MONDO:0005148"));
        assert_eq!(c("mesh:d003924"), c("MESH:D003924"));
        assert_eq!(c("UMLS:C0011860").to_string(), "UMLS:C0011860");
        assert!(Code::parse("nocolon").is_none());
        assert!(Code::parse("X:").is_none());
    }

    #[test]
    fn exact_matches_are_transitive_and_order_free() {
        let x = diabetes_crosswalk();
        assert!(x.same_concept(&c("SNOMED:44054006"), &c("MESH:D003924")));
        assert!(x.same_concept(&c("SNOMED:44054006"), &c("MONDO:0005148")));
        // The representative is the smallest member, whatever the order.
        assert_eq!(x.concept(&c("SNOMED:44054006")), c("MESH:D003924"));
        let mut y = CrosswalkTable::new("v");
        y.add_exact(c("MONDO:0005148"), c("UMLS:C0011860"), "");
        y.add_exact(c("UMLS:C0011860"), c("MESH:D003924"), "");
        y.add_exact(c("SNOMED:44054006"), c("UMLS:C0011860"), "");
        assert_eq!(
            y.concept(&c("MONDO:0005148")),
            x.concept(&c("MONDO:0005148"))
        );
    }

    #[test]
    fn broad_mappings_do_not_merge_concepts() {
        let x = diabetes_crosswalk();
        assert!(!x.same_concept(&c("MESH:D003924"), &c("MESH:D003920")));
        // An unknown code is its own concept.
        assert_eq!(x.concept(&c("ICD10:E11")), c("ICD10:E11"));
    }

    #[test]
    fn crosswalk_tsv_round_trip() {
        let x = diabetes_crosswalk();
        let tsv = x.to_tsv();
        let y = CrosswalkTable::from_tsv("test-xw-1", &tsv).unwrap();
        assert_eq!(y.mappings(), x.mappings());
        assert!(y.same_concept(&c("SNOMED:44054006"), &c("MONDO:0005148")));
    }

    #[test]
    fn crosswalk_tsv_errors_name_the_line() {
        let bad = "subject_id\tpredicate_id\tobject_id\nSNOMED:1\tskos:sameish\tMESH:D1\n";
        let e = CrosswalkTable::from_tsv("v", bad).unwrap_err();
        assert_eq!(e.line, 2);
        let no_header = "subject\tpredicate_id\tobject_id\n";
        assert!(CrosswalkTable::from_tsv("v", no_header).is_err());
    }

    #[test]
    fn predicate_parsing() {
        assert_eq!(
            MappingPredicate::parse("skos:exactMatch"),
            Some(MappingPredicate::Exact)
        );
        assert_eq!(
            MappingPredicate::parse("exact"),
            Some(MappingPredicate::Exact)
        );
        assert_eq!(
            MappingPredicate::parse("broadMatch"),
            Some(MappingPredicate::Broad)
        );
        assert_eq!(MappingPredicate::parse("owl:sameAs"), None);
    }

    #[test]
    fn label_equivalence() {
        let mut l = LabelEquivalence::new();
        l.add("MeSHTerm", "MeSHDescriptor")
            .add("ChemblTarget", "Protein");
        assert!(l.same("MeSHTerm", "MeSHDescriptor"));
        assert!(!l.same("MeSHTerm", "Protein"));
        assert_eq!(l.canonical("MeSHTerm"), "MeSHDescriptor");
        assert_eq!(l.canonical("Undeclared"), "Undeclared");
    }

    #[test]
    fn normalized_names_ignore_case_punctuation_and_order() {
        assert_eq!(
            normalize_name("Diabetes Mellitus, Type 2"),
            normalize_name("type 2 diabetes mellitus")
        );
        assert_ne!(
            normalize_name("Type 1 diabetes"),
            normalize_name("Type 2 diabetes")
        );
    }

    #[test]
    fn coded_mention_resolves_through_the_crosswalk() {
        let x = diabetes_crosswalk();
        let r = Resolver::new(disease_targets(), &x, None, ResolverConfig::default()).unwrap();
        // OMOP row: SNOMED only. The target carries MONDO only.
        let rows = r.resolve(&mention(
            "omop:1",
            "Condition",
            "T2DM",
            &["SNOMED:44054006"],
        ));
        assert_eq!(rows.len(), 1);
        let l = &rows[0];
        assert_eq!(l.target_id, "mondo:t2d");
        assert_eq!(l.status, LinkStatus::Accepted);
        assert_eq!(l.method, Some(MatchMethod::Crosswalk));
        assert_eq!(l.score, 1.0);
        assert_eq!(l.crosswalk_version, "test-xw-1");
        assert!(l.evidence.contains("SNOMED:44054006"), "{}", l.evidence);
        assert!(l.evidence.contains("MONDO:0005148"), "{}", l.evidence);
        assert_eq!(l.model, None);

        let rows = r.resolve(&mention("m:2", "Condition", "", &["MESH:D006973"]));
        assert_eq!(rows[0].target_id, "mesh:htn");
        assert_eq!(rows[0].method, Some(MatchMethod::SharedCode));
    }

    #[test]
    fn a_narrower_code_does_not_resolve_to_the_broader_target() {
        // MeSH D003924 is broader-mapped to D003920; it must not land on the
        // generic "Diabetes Mellitus" target.
        let x = diabetes_crosswalk();
        let r = Resolver::new(disease_targets(), &x, None, ResolverConfig::default()).unwrap();
        let rows = r.resolve(&mention("pm:1", "MeSHTerm", "", &["MESH:D003924"]));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].target_id, "mondo:t2d");
    }

    #[test]
    fn two_targets_on_one_concept_go_to_review() {
        let x = diabetes_crosswalk();
        let mut targets = disease_targets();
        targets.push(target("dup:t2d", "Disease", &["T2D"], &["MESH:D003924"]));
        let r = Resolver::new(targets, &x, None, ResolverConfig::default()).unwrap();
        let rows = r.resolve(&mention("m", "Condition", "", &["SNOMED:44054006"]));
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|l| l.status == LinkStatus::NeedsReview));
        let ids: BTreeSet<&str> = rows.iter().map(|l| l.target_id.as_str()).collect();
        assert_eq!(ids, ["dup:t2d", "mondo:t2d"].into_iter().collect());
    }

    #[test]
    fn uncoded_mention_matches_a_reordered_name() {
        let x = diabetes_crosswalk();
        let r = Resolver::new(disease_targets(), &x, None, ResolverConfig::default()).unwrap();
        let rows = r.resolve(&mention(
            "aact:9",
            "Condition",
            "Diabetes Mellitus, Type 2",
            &[],
        ));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].target_id, "mondo:t2d");
        assert_eq!(rows[0].method, Some(MatchMethod::NormalizedName));
        assert_eq!(rows[0].status, LinkStatus::Accepted);
    }

    #[test]
    fn label_filter_restricts_candidates() {
        let x = diabetes_crosswalk();
        let mut labels = LabelEquivalence::new();
        labels.add("Condition", "Disease");
        let r = Resolver::new(disease_targets(), &x, None, ResolverConfig::default())
            .unwrap()
            .with_labels(labels);
        let ok = r.resolve(&mention("a", "Condition", "Hypertension", &[]));
        assert_eq!(ok[0].status, LinkStatus::Accepted);
        let blocked = r.resolve(&mention("b", "Drug", "Hypertension", &[]));
        assert_eq!(blocked[0].status, LinkStatus::Unresolved);
    }

    /// Hand-placed vectors: the semantic layer's decisions are then known
    /// exactly, without a model.
    fn toy_embedder() -> PrecomputedEmbedder {
        let mut e = PrecomputedEmbedder::new("toy-3d");
        e.insert("Type 2 diabetes mellitus", vec![1.0, 0.0, 0.0])
            .insert("Diabetes Mellitus", vec![0.6, 0.0, 0.8])
            .insert("Hypertension", vec![0.0, 1.0, 0.0])
            // cos 0.9945 to T2D, 0.596 to DM, 0.105 to HTN
            .insert("T2DM", vec![0.95, 0.1, 0.0])
            // cos 0.707 to both T2D and HTN
            .insert("cardiometabolic disease", vec![0.7, 0.7, 0.0])
            // cos 0 to T2D and HTN, 0 to DM along y; orthogonal to all but DM
            .insert("femur fracture", vec![0.0, 0.0, -1.0]);
        e
    }

    fn semantic_config() -> ResolverConfig {
        ResolverConfig {
            accept_threshold: 0.9,
            min_margin: 0.05,
            review_threshold: 0.5,
            top_k: 3,
            exact_below: 4096,
        }
    }

    #[test]
    fn free_text_resolves_by_embedding_with_score_and_model() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        let rows = r.resolve(&mention("aact:3", "Condition", "T2DM", &[]));
        assert_eq!(rows.len(), 1);
        let l = &rows[0];
        assert_eq!(l.target_id, "mondo:t2d");
        assert_eq!(l.status, LinkStatus::Accepted);
        assert_eq!(l.method, Some(MatchMethod::Embedding));
        let expected = 0.95 / (0.95f64 * 0.95 + 0.01).sqrt();
        assert!((l.score - expected).abs() < 1e-4, "score {}", l.score);
        assert_eq!(l.model.as_deref(), Some("toy-3d"));
        assert_eq!(l.crosswalk_version, "test-xw-1");
    }

    #[test]
    fn a_close_call_goes_to_review_not_to_a_guess() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        let rows = r.resolve(&mention("m", "Condition", "cardiometabolic disease", &[]));
        // T2D and HTN tie at 0.707; DM is at 0.42, below the review bar.
        assert_eq!(rows.len(), 2, "{:?}", rows);
        assert!(rows.iter().all(|l| l.status == LinkStatus::NeedsReview));
        // Tie broken by target id.
        assert_eq!(rows[0].target_id, "mesh:htn");
        assert_eq!(rows[1].target_id, "mondo:t2d");
    }

    #[test]
    fn nothing_close_is_unresolved() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        let rows = r.resolve(&mention("m", "Condition", "femur fracture", &[]));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, LinkStatus::Unresolved);
        assert!(rows[0].target_id.is_empty());
        // And a mention the embedder has no vector for.
        let rows = r.resolve(&mention("n", "Condition", "never embedded", &[]));
        assert_eq!(rows[0].status, LinkStatus::Unresolved);
    }

    #[test]
    fn deterministic_steps_win_over_embeddings() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        // "T2DM" alone would resolve by embedding; with a code it must not.
        let rows = r.resolve(&mention("m", "Condition", "T2DM", &["MESH:D006973"]));
        assert_eq!(rows[0].target_id, "mesh:htn");
        assert_eq!(rows[0].method, Some(MatchMethod::SharedCode));
    }

    #[test]
    fn ngram_embedder_is_deterministic_unit_and_lexical() {
        let e = NgramHashEmbedder::new(512);
        let a = e.embed("Type 2 diabetes mellitus").unwrap();
        assert_eq!(a, e.embed("Type 2 diabetes mellitus").unwrap());
        let norm: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5);
        // Same normalized name, same vector.
        assert_eq!(a, e.embed("Diabetes Mellitus, Type 2").unwrap());
        let cos = |x: &[f32], y: &[f32]| x.iter().zip(y).map(|(p, q)| p * q).sum::<f32>();
        let variant = e.embed("diabetes mellitus type ii").unwrap();
        let other = e.embed("essential hypertension").unwrap();
        assert!(cos(&a, &variant) > cos(&a, &other));
        assert!(e.embed("  ,, ").is_none());
        assert_eq!(e.model_id(), "ngram-hash-3/512");
    }

    #[test]
    fn resolution_table_round_trips_and_reviews_apply() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        let mentions = vec![
            mention("a", "Condition", "", &["SNOMED:44054006"]),
            mention("b", "Condition", "T2DM", &[]),
            mention("c", "Condition", "cardiometabolic disease", &[]),
            mention("d\tweird", "Condition", "femur fracture", &[]),
        ];
        let table = r.resolve_all(&mentions);
        assert_eq!(
            table.summary(),
            ResolutionSummary {
                mentions: 4,
                accepted: 2,
                needs_review: 1,
                unresolved: 1
            }
        );
        let tsv = table.to_tsv();
        let back = ResolutionTable::from_tsv(&tsv).unwrap();
        assert_eq!(back.rows.len(), table.rows.len());
        for (x, y) in back.rows.iter().zip(&table.rows) {
            assert_eq!(x.mention_id, y.mention_id);
            assert_eq!(x.target_id, y.target_id);
            assert_eq!(x.status, y.status);
            assert_eq!(x.method, y.method);
            assert_eq!(x.model, y.model);
            assert!((x.score - y.score).abs() < 1e-6);
        }
        // A reviewer accepts one review row and rejects the other.
        let reviewed = tsv
            .lines()
            .map(|l| {
                if l.starts_with("c\tmondo:t2d\tneeds_review") {
                    l.replacen("needs_review", "accepted", 1)
                } else if l.starts_with("c\tmesh:htn\tneeds_review") {
                    l.replacen("needs_review", "rejected", 1)
                } else {
                    l.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let after = ResolutionTable::from_tsv(&reviewed).unwrap();
        assert_eq!(after.summary().accepted, 3);
        assert_eq!(after.summary().needs_review, 0);
    }

    #[test]
    fn resolution_tsv_rejects_bad_rows() {
        let bad = format!("{}\na\tb\tmaybe\t\t1.0\t\tv\t\n", RESOLUTION_HEADER);
        assert_eq!(ResolutionTable::from_tsv(&bad).unwrap_err().line, 2);
        assert!(ResolutionTable::from_tsv("not\ta\theader\n").is_err());
    }

    #[test]
    fn escape_round_trip() {
        for s in ["plain", "tab\there", "nl\nx", "back\\slash", "trail\\"] {
            assert_eq!(unescape(&escape(s)), s);
        }
    }

    #[test]
    fn materialize_writes_accepted_links_with_provenance() {
        let x = diabetes_crosswalk();
        let e = toy_embedder();
        let r = Resolver::new(disease_targets(), &x, Some(&e), semantic_config()).unwrap();
        let table = r.resolve_all(&[
            mention("omop:1", "Condition", "", &["SNOMED:44054006"]),
            mention("aact:2", "Condition", "T2DM", &[]),
            mention("aact:3", "Condition", "cardiometabolic disease", &[]),
            mention("ghost", "Condition", "Hypertension", &[]),
        ]);

        let mut store = GraphStore::new();
        let mut ids: HashMap<String, NodeId> = HashMap::new();
        for id in [
            "omop:1",
            "aact:2",
            "aact:3",
            "mondo:t2d",
            "mesh:dm",
            "mesh:htn",
        ] {
            ids.insert(id.to_string(), store.create_node("Entity"));
        }
        let report = materialize(
            &mut store,
            &table,
            &|k| ids.get(k).copied(),
            RESOLVES_TO,
            Some("s3://example/crosswalk.tsv"),
        )
        .unwrap();
        // omop:1 and aact:2 accepted; aact:3 is in review; ghost has no node.
        assert_eq!(
            report,
            MaterializeReport {
                edges: 2,
                missing_endpoints: 1
            }
        );

        let out = store.get_outgoing_edges(ids["aact:2"]);
        assert_eq!(out.len(), 1);
        let edge = &out[0];
        assert_eq!(edge.edge_type.as_str(), RESOLVES_TO);
        assert_eq!(edge.target, ids["mondo:t2d"]);
        let props = store.edge_properties_merged(edge.id);
        let p = |k: &str| props.get(k).cloned();
        assert_eq!(
            p("match_method"),
            Some(PropertyValue::String("embedding".into()))
        );
        assert_eq!(
            p("embedding_model"),
            Some(PropertyValue::String("toy-3d".into()))
        );
        assert_eq!(
            p("crosswalk_version"),
            Some(PropertyValue::String("test-xw-1".into()))
        );
        assert_eq!(
            p(crate::provenance::SOURCE_VERSION),
            Some(PropertyValue::String("test-xw-1".into()))
        );
        assert_eq!(
            p(crate::provenance::SOURCE_URI),
            Some(PropertyValue::String("s3://example/crosswalk.tsv".into()))
        );
        match p("match_score") {
            Some(PropertyValue::Float(s)) => assert!(s > 0.99 && s <= 1.0, "{}", s),
            other => panic!("match_score {:?}", other),
        }

        assert!(store.get_outgoing_edges(ids["aact:3"]).is_empty());
        let coded = store.get_outgoing_edges(ids["omop:1"]);
        assert_eq!(
            store.edge_property(coded[0].id, "match_method"),
            Some(PropertyValue::String("crosswalk".into()))
        );
    }
}
