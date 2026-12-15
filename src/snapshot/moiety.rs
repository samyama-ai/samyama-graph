//! Tier-B active-moiety normalizer and Tier-C candidate linker (ADR-019 v2
//! Phase 3, #2475).
//!
//! Some real knowledge graphs carry entity names as uncoded free text: FAERS
//! `:Drug.name` holds strings such as `"# CIPROFLOXACIN HCL 500MG TAB)"`, and
//! ClinicalTrials.gov `:Intervention.name` and `:Condition.name` are prose.
//! Fuzzy node merging on such strings collapses distinct things; ignoring them
//! leaves the nodes disconnected. This module offers the two governed tiers in
//! between.
//!
//! # Tier B: deterministic lexical normalization
//!
//! [`normalize_product_name`] upper-cases a product string, drops punctuation,
//! strengths (`500MG`, `0.5%`, `10 MG/ML`), and dose forms and routes (`TAB`,
//! `ORAL`, `INJ`, `EYE DROPS`), and expands common salt abbreviations (`HCL` to
//! `HYDROCHLORIDE`). [`MoietyLexicon`] then looks the result up in an exact
//! synonym table, read from the public-domain FDA GSRS / UNII `UNII_Names`
//! download, and follows the substance's `ACTIVE MOIETY` relationship, so that
//! `CIPROFLOXACIN HYDROCHLORIDE` resolves to the moiety `CIPROFLOXACIN`.
//!
//! The **degree-1 guard** is the point of the tier: a string resolves only if
//! every substance it names has the *same single* active moiety. A string that
//! names two moieties is reported as ambiguous and left alone, never guessed.
//! [`link_active_moieties`] then emits
//! `(:Formulation)-[:HAS_ACTIVE_MOIETY {match_tier: "B_lexical_exact"}]->(:Drug)`
//! rather than merging nodes, so the source record and its original string
//! survive and the link can be retracted by deleting edges.
//!
//! # Tier C: candidate links, never merges
//!
//! For composite or ambiguous prose, [`link_candidates`] runs HNSW k-NN from
//! each source node's embedding into a target label's vector index, optionally
//! blocked by the graph (a candidate must share a 1-hop neighbour with the
//! source). Every result is written as an edge such as
//! `(:Condition)-[:MAPS_TO_CONCEPT {score, method, _generated}]->(:Disease)`.
//! `_generated` is the TRUST-05 marker used by agentic enrichment
//! (`crate::agent::enrich::GENERATED_PROPERTY`), so
//! `WHERE r._generated IS NULL` keeps a deterministic query free of every
//! candidate link while an exploratory query can traverse those above a score.
//! Tier C never collapses nodes.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::agent::enrich::GENERATED_PROPERTY;
use crate::graph::{EdgeType, GraphError, GraphStore, Label, NodeId, PropertyValue};

/// `match_tier` written on a Tier-B edge.
pub const MATCH_TIER_B: &str = "B_lexical_exact";
/// `match_tier` written on a Tier-C edge.
pub const MATCH_TIER_C: &str = "C_candidate";
/// Default Tier-B edge type.
pub const HAS_ACTIVE_MOIETY: &str = "HAS_ACTIVE_MOIETY";
/// Default Tier-C edge type.
pub const MAPS_TO_CONCEPT: &str = "MAPS_TO_CONCEPT";

const TENANT: &str = "default";

/// Units of strength. Dropped wherever they appear as a token, and as the
/// suffix of a number (`500MG`).
const UNITS: &[&str] = &[
    "MG",
    "MCG",
    "UG",
    "G",
    "GM",
    "GR",
    "KG",
    "NG",
    "ML",
    "L",
    "DL",
    "%",
    "IU",
    "UNIT",
    "UNITS",
    "U",
    "MEQ",
    "MMOL",
    "MOL",
    "MCL",
    "MICROGRAM",
    "MICROGRAMS",
    "MILLIGRAM",
    "MILLIGRAMS",
    "GRAM",
    "GRAMS",
    "MILLILITER",
    "MILLILITERS",
    "MILLILITRE",
    "MILLILITRES",
    "HR",
    "H",
    "DAY",
    "ACT",
    "DOSE",
    "DOSES",
    "PUFF",
    "PUFFS",
    "W/V",
    "W/W",
    "V/V",
];

/// Dose forms, routes, release modifiers and packaging words.
const FORMS: &[&str] = &[
    "TAB",
    "TABS",
    "TABLET",
    "TABLETS",
    "CAP",
    "CAPS",
    "CAPSULE",
    "CAPSULES",
    "INJ",
    "INJECTION",
    "INJECTABLE",
    "ORAL",
    "SOLUTION",
    "SOLN",
    "SOL",
    "SUSP",
    "SUSPENSION",
    "CREAM",
    "OINTMENT",
    "OINT",
    "GEL",
    "EYE",
    "EAR",
    "DROPS",
    "DROP",
    "OPHTHALMIC",
    "OPHTH",
    "OTIC",
    "SYRUP",
    "PATCH",
    "TRANSDERMAL",
    "SPRAY",
    "NASAL",
    "TOPICAL",
    "IV",
    "IM",
    "SC",
    "SQ",
    "PO",
    "SUBCUTANEOUS",
    "INTRAVENOUS",
    "INTRAMUSCULAR",
    "FILM",
    "COATED",
    "FC",
    "EC",
    "ENTERIC",
    "EXTENDED",
    "DELAYED",
    "MODIFIED",
    "RELEASE",
    "ER",
    "XR",
    "XL",
    "SR",
    "CR",
    "DR",
    "LA",
    "ODT",
    "ELIXIR",
    "POWDER",
    "FOR",
    "LOTION",
    "INHALER",
    "INHALATION",
    "INHAL",
    "AEROSOL",
    "NEBULIZER",
    "SUPPOSITORY",
    "SUPPOSITORIES",
    "VIAL",
    "VIALS",
    "AMPULE",
    "AMPOULE",
    "PEN",
    "PREFILLED",
    "SYRINGE",
    "CHEWABLE",
    "DISPERSIBLE",
    "EFFERVESCENT",
    "LIQUID",
    "EMULSION",
    "KIT",
    "CONCENTRATE",
    "INFUSION",
    "GRANULES",
    "SACHET",
    "LOZENGE",
    "VAGINAL",
    "RECTAL",
    "SUBLINGUAL",
    "BUCCAL",
    "ORALLY",
    "DISINTEGRATING",
    "STRIP",
    "WAFER",
    "SHAMPOO",
    "FOAM",
    "SOLUBLE",
    "BOTTLE",
    "PACK",
    "BLISTER",
    "USP",
    "BP",
    "EP",
    "PH",
];

/// Abbreviations of salt and ester words, expanded to the names the UNII
/// synonym table uses.
const SALT_ABBREVIATIONS: &[(&str, &str)] = &[
    ("HCL", "HYDROCHLORIDE"),
    ("HCI", "HYDROCHLORIDE"),
    ("HBR", "HYDROBROMIDE"),
    ("NA", "SODIUM"),
    ("K", "POTASSIUM"),
    ("CA", "CALCIUM"),
    ("MG", "MAGNESIUM"),
    ("SO4", "SULFATE"),
    ("PO4", "PHOSPHATE"),
];

/// Counter-ion, ester and hydrate words. Stripped only as a fallback, and only
/// when a non-salt word remains and the remainder is itself an exact synonym.
const SALT_WORDS: &[&str] = &[
    "HYDROCHLORIDE",
    "DIHYDROCHLORIDE",
    "HYDROBROMIDE",
    "SODIUM",
    "DISODIUM",
    "POTASSIUM",
    "CALCIUM",
    "MAGNESIUM",
    "SULFATE",
    "SULPHATE",
    "BISULFATE",
    "PHOSPHATE",
    "DIPHOSPHATE",
    "ACETATE",
    "MALEATE",
    "FUMARATE",
    "HEMIFUMARATE",
    "TARTRATE",
    "BITARTRATE",
    "CITRATE",
    "SUCCINATE",
    "MESYLATE",
    "MESILATE",
    "BESYLATE",
    "BESILATE",
    "TOSYLATE",
    "NITRATE",
    "BROMIDE",
    "CHLORIDE",
    "IODIDE",
    "LACTATE",
    "GLUCONATE",
    "STEARATE",
    "PROPIONATE",
    "DIPROPIONATE",
    "VALERATE",
    "BUTYRATE",
    "HYCLATE",
    "OLAMINE",
    "TROMETHAMINE",
    "MEGLUMINE",
    "HYDRATE",
    "MONOHYDRATE",
    "DIHYDRATE",
    "TRIHYDRATE",
    "SESQUIHYDRATE",
    "HEMIHYDRATE",
    "ANHYDROUS",
    "SALT",
    "BASE",
    "FREE",
];

/// Upper-case `raw`, turn punctuation into spaces and collapse whitespace.
/// This is the form lexicon keys are stored in; no word is dropped.
pub fn clean_name(raw: &str) -> String {
    let mapped: String = raw
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '%' | '.' | '/' | '-' | '\'' | ',' | '+') {
                c.to_ascii_uppercase()
            } else {
                ' '
            }
        })
        .collect();
    mapped
        .split_whitespace()
        .filter_map(|t| {
            let t = t.trim_matches(|c: char| matches!(c, '.' | ',' | '-' | '/' | '\'' | '+'));
            (!t.is_empty()).then_some(t)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Is `t` a number, or a number followed by units (`500MG`, `0.5%`,
/// `10MG/ML`, `5MG/5ML`)?
fn is_strength(t: &str) -> bool {
    let first = t.chars().next();
    if !first.is_some_and(|c| c.is_ascii_digit() || c == '.') {
        return false;
    }
    // Every '/'-separated part must be a number with an optional unit suffix.
    t.split('/').all(|part| {
        let digits_end = part
            .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == ','))
            .unwrap_or(part.len());
        let (num, unit) = part.split_at(digits_end);
        (num.is_empty() || num.chars().any(|c| c.is_ascii_digit()))
            && (unit.is_empty() || UNITS.contains(&unit))
            && !(num.is_empty() && unit.is_empty())
    })
}

fn is_unit(t: &str) -> bool {
    UNITS.contains(&t)
        || (t.contains('/')
            && t.split('/')
                .all(|p| p.is_empty() || UNITS.contains(&p) || is_strength(p)))
}

/// The Tier-B normal form of a product string: [`clean_name`], then strengths,
/// units, dose forms and routes dropped and salt abbreviations expanded.
///
/// `"# CIPROFLOXACIN HCL 500MG TAB)"` becomes `"CIPROFLOXACIN HYDROCHLORIDE"`.
pub fn normalize_product_name(raw: &str) -> String {
    let cleaned = clean_name(raw);
    let tokens: Vec<&str> = cleaned.split(' ').filter(|t| !t.is_empty()).collect();
    let mut out: Vec<&str> = Vec::with_capacity(tokens.len());
    for (i, t) in tokens.iter().enumerate() {
        if is_strength(t) || FORMS.contains(t) {
            continue;
        }
        // A unit is dropped as a strength; but `MG` and `K` stand for salts
        // when they do not follow a number.
        let after_number = i > 0 && is_strength(tokens[i - 1]);
        if is_unit(t) && (after_number || !SALT_ABBREVIATIONS.iter().any(|(a, _)| a == t)) {
            continue;
        }
        if let Some((_, full)) = SALT_ABBREVIATIONS.iter().find(|(a, _)| a == t) {
            out.push(full);
            continue;
        }
        out.push(t);
    }
    out.join(" ")
}

/// `name` with every salt, ester and hydrate word removed, or `None` when
/// nothing would be removed or nothing would remain.
fn strip_salts(name: &str) -> Option<String> {
    let kept: Vec<&str> = name
        .split(' ')
        .filter(|t| !SALT_WORDS.contains(t))
        .collect();
    let total = name.split(' ').count();
    (!kept.is_empty() && kept.len() < total).then(|| kept.join(" "))
}

/// How a string resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    /// One active moiety. `method` is `"synonym"` when the normal form was an
    /// exact synonym, `"salt_stripped"` when only its salt-free remainder was.
    Unique {
        normalized: String,
        moiety: String,
        method: &'static str,
    },
    /// The string names substances with more than one active moiety. Not linked.
    Ambiguous {
        normalized: String,
        moieties: Vec<String>,
    },
    /// No exact synonym.
    Unmatched { normalized: String },
}

/// Exact synonym table and active-moiety relation, from FDA GSRS / UNII.
#[derive(Debug, Clone, Default)]
pub struct MoietyLexicon {
    /// [`clean_name`] of a synonym -> the UNIIs it names.
    names: HashMap<String, BTreeSet<String>>,
    /// UNII -> its active moiety UNIIs. A UNII with no entry is its own moiety.
    moiety_of: HashMap<String, BTreeSet<String>>,
    /// UNII -> display (preferred) name.
    display: HashMap<String, String>,
    /// Release of the UNII data, written on every Tier-B edge.
    pub version: String,
}

/// Header cell in a comparable form: upper case, spaces and dashes as `_`.
fn header_key(h: &str) -> String {
    h.trim()
        .trim_start_matches('\u{feff}')
        .to_uppercase()
        .replace([' ', '-'], "_")
}

fn column(headers: &[String], names: &[&str]) -> Option<usize> {
    headers.iter().position(|h| names.contains(&h.as_str()))
}

impl MoietyLexicon {
    pub fn new(version: impl Into<String>) -> Self {
        Self {
            version: version.into(),
            ..Self::default()
        }
    }

    /// Record that `name` is a synonym of substance `unii`.
    pub fn add_synonym(&mut self, name: &str, unii: &str) {
        let key = clean_name(name);
        let unii = unii.trim().to_uppercase();
        if key.is_empty() || unii.is_empty() {
            return;
        }
        self.names.entry(key).or_default().insert(unii);
    }

    /// Record that `moiety` is an active moiety of substance `unii`.
    pub fn add_active_moiety(&mut self, unii: &str, moiety: &str) {
        let (unii, moiety) = (unii.trim().to_uppercase(), moiety.trim().to_uppercase());
        if unii.is_empty() || moiety.is_empty() {
            return;
        }
        self.moiety_of.entry(unii).or_default().insert(moiety);
    }

    /// Record the preferred name of `unii`.
    pub fn set_display_name(&mut self, unii: &str, name: &str) {
        self.display
            .insert(unii.trim().to_uppercase(), name.trim().to_string());
    }

    /// The preferred name of `unii`, if the synonym table gave one.
    pub fn display_name(&self, unii: &str) -> Option<&str> {
        self.display.get(unii).map(String::as_str)
    }

    /// Read the GSRS `UNII_Names` download: tab-separated, with a header row
    /// naming at least `Name` and `UNII` (`Display Name` is used if present).
    /// Returns the number of synonym rows read.
    pub fn read_unii_names(&mut self, tsv: &str) -> Result<usize, String> {
        let mut lines = tsv.lines();
        let headers: Vec<String> = lines
            .next()
            .ok_or("UNII names file is empty")?
            .split('\t')
            .map(header_key)
            .collect();
        let name = column(&headers, &["NAME"]).ok_or("UNII names file has no `Name` column")?;
        let unii = column(&headers, &["UNII"]).ok_or("UNII names file has no `UNII` column")?;
        let display = column(&headers, &["DISPLAY_NAME", "PT"]);
        let mut n = 0;
        for (i, line) in lines.enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let cells: Vec<&str> = line.split('\t').collect();
            let (Some(nm), Some(u)) = (cells.get(name), cells.get(unii)) else {
                return Err(format!("UNII names line {}: too few columns", i + 2));
            };
            self.add_synonym(nm, u);
            if let Some(d) = display
                .and_then(|d| cells.get(d))
                .filter(|d| !d.trim().is_empty())
            {
                self.set_display_name(u, d);
                self.add_synonym(d, u);
            }
            n += 1;
        }
        Ok(n)
    }

    /// Read an active-moiety relation extracted from the GSRS full dump:
    /// tab-separated, with a header naming `UNII` and `Active Moiety UNII`
    /// (or `ACTIVE_MOIETY_UNII`). Returns the number of rows read.
    pub fn read_active_moieties(&mut self, tsv: &str) -> Result<usize, String> {
        let mut lines = tsv.lines();
        let headers: Vec<String> = lines
            .next()
            .ok_or("active moiety file is empty")?
            .split('\t')
            .map(header_key)
            .collect();
        let unii = column(&headers, &["UNII", "SUBSTANCE_UNII"])
            .ok_or("active moiety file has no `UNII` column")?;
        let moiety = column(&headers, &["ACTIVE_MOIETY_UNII", "ACTIVE_MOIETY"])
            .ok_or("active moiety file has no `Active Moiety UNII` column")?;
        let mut n = 0;
        for (i, line) in lines.enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let cells: Vec<&str> = line.split('\t').collect();
            let (Some(u), Some(m)) = (cells.get(unii), cells.get(moiety)) else {
                return Err(format!("active moiety line {}: too few columns", i + 2));
            };
            self.add_active_moiety(u, m);
            n += 1;
        }
        Ok(n)
    }

    /// The active moieties of the substances an exact synonym names, or `None`
    /// if `key` is not a synonym.
    fn moieties(&self, key: &str) -> Option<BTreeSet<String>> {
        let uniis = self.names.get(key)?;
        let mut out = BTreeSet::new();
        for u in uniis {
            match self.moiety_of.get(u) {
                Some(ms) => out.extend(ms.iter().cloned()),
                None => {
                    out.insert(u.clone());
                }
            }
        }
        Some(out)
    }

    /// Resolve a free-text product string to a single active moiety, under the
    /// degree-1 guard.
    ///
    /// The cleaned string is tried first, so that a synonym that itself holds a
    /// form word is still found; then its Tier-B normal form; then, as a last
    /// resort, the normal form without salt words. The first of these that is
    /// an exact synonym decides: one moiety resolves, more are ambiguous.
    pub fn resolve(&self, raw: &str) -> Resolution {
        let normalized = normalize_product_name(raw);
        let mut tries: Vec<(String, &'static str)> = vec![(clean_name(raw), "synonym")];
        if !normalized.is_empty() {
            tries.push((normalized.clone(), "synonym"));
        }
        if let Some(stripped) = strip_salts(&normalized) {
            tries.push((stripped, "salt_stripped"));
        }
        for (key, method) in tries {
            let Some(ms) = self.moieties(&key) else {
                continue;
            };
            if ms.len() == 1 {
                return Resolution::Unique {
                    normalized: key,
                    moiety: ms.into_iter().next().unwrap_or_default(),
                    method,
                };
            }
            return Resolution::Ambiguous {
                normalized: key,
                moieties: ms.into_iter().collect(),
            };
        }
        Resolution::Unmatched { normalized }
    }
}

fn property_text(v: &PropertyValue) -> Option<String> {
    match v {
        PropertyValue::String(s) => Some(s.clone()),
        PropertyValue::Integer(i) => Some(i.to_string()),
        _ => None,
    }
}

fn sorted_ids(store: &GraphStore, label: &str) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = store
        .nodes_with_label(&Label::new(label))
        .map(|s| s.iter().collect())
        .unwrap_or_default();
    ids.sort();
    ids
}

/// Where Tier-B links go.
#[derive(Debug, Clone)]
pub struct MoietyLinkSpec {
    /// Label of the nodes carrying free text, e.g. `Drug` in FAERS.
    pub source_label: String,
    /// Property holding the free text, e.g. `name`.
    pub source_key: String,
    /// Label of the canonical moiety nodes, e.g. `Substance`.
    pub target_label: String,
    /// Property of the target holding its UNII, e.g. `unii`.
    pub target_key: String,
    /// Edge type, [`HAS_ACTIVE_MOIETY`] by default.
    pub edge_type: String,
    /// Create a target node (with `target_key` and `name`) for a resolved
    /// moiety that has none, instead of counting it as `no_target`.
    pub create_missing_targets: bool,
}

impl MoietyLinkSpec {
    pub fn new(source_label: &str, source_key: &str, target_label: &str, target_key: &str) -> Self {
        Self {
            source_label: source_label.into(),
            source_key: source_key.into(),
            target_label: target_label.into(),
            target_key: target_key.into(),
            edge_type: HAS_ACTIVE_MOIETY.into(),
            create_missing_targets: false,
        }
    }
}

/// What [`link_active_moieties`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MoietyLinkReport {
    /// Source nodes read (those with a text value).
    pub sources: usize,
    /// Edges created.
    pub linked: usize,
    /// Of those, resolved only after salt stripping.
    pub salt_stripped: usize,
    /// Edges skipped because one of the type already joined the pair.
    pub existing: usize,
    /// Strings naming more than one active moiety: refused by the guard.
    pub ambiguous: usize,
    /// Strings with no exact synonym.
    pub unmatched: usize,
    /// Resolved moieties with no target node (and `create_missing_targets` off).
    pub no_target: usize,
    /// Resolved moieties matching more than one target node: refused.
    pub multiple_targets: usize,
    /// Target nodes created.
    pub targets_created: usize,
    /// Unresolved normal forms by frequency, for curating the lexicon.
    pub top_unmatched: BTreeMap<String, usize>,
}

/// Link each `source_label` node whose text resolves to exactly one active
/// moiety to the one `target_label` node carrying that UNII. Nodes are never
/// merged. Deterministic, and idempotent: a rerun creates nothing new.
pub fn link_active_moieties(
    store: &mut GraphStore,
    lexicon: &MoietyLexicon,
    spec: &MoietyLinkSpec,
) -> Result<MoietyLinkReport, GraphError> {
    let mut report = MoietyLinkReport::default();
    let mut targets: HashMap<String, Vec<NodeId>> = HashMap::new();
    for id in sorted_ids(store, &spec.target_label) {
        if let Some(u) = store
            .node_property(id, &spec.target_key)
            .as_ref()
            .and_then(property_text)
        {
            targets.entry(u.trim().to_uppercase()).or_default().push(id);
        }
    }
    let et = EdgeType::new(spec.edge_type.as_str());
    for id in sorted_ids(store, &spec.source_label) {
        let Some(text) = store
            .node_property(id, &spec.source_key)
            .as_ref()
            .and_then(property_text)
        else {
            continue;
        };
        report.sources += 1;
        let (normalized, moiety, method) = match lexicon.resolve(&text) {
            Resolution::Unique {
                normalized,
                moiety,
                method,
            } => (normalized, moiety, method),
            Resolution::Ambiguous { .. } => {
                report.ambiguous += 1;
                continue;
            }
            Resolution::Unmatched { normalized } => {
                report.unmatched += 1;
                *report.top_unmatched.entry(normalized).or_default() += 1;
                continue;
            }
        };
        let target = match targets.get(&moiety).map(Vec::as_slice) {
            Some([one]) => *one,
            Some([]) | None => {
                if !spec.create_missing_targets {
                    report.no_target += 1;
                    continue;
                }
                let t = store.create_node(Label::new(spec.target_label.as_str()));
                store.set_node_property(TENANT, t, spec.target_key.as_str(), moiety.as_str())?;
                if let Some(name) = lexicon.display_name(&moiety) {
                    store.set_node_property(TENANT, t, "name", name)?;
                }
                targets.insert(moiety.clone(), vec![t]);
                report.targets_created += 1;
                t
            }
            Some(_) => {
                report.multiple_targets += 1;
                continue;
            }
        };
        if target == id {
            continue;
        }
        if !store.edges_between(id, target, Some(&et)).is_empty() {
            report.existing += 1;
            continue;
        }
        let e = store.create_edge(id, target, et.clone())?;
        store.set_edge_property(e, "match_tier", MATCH_TIER_B)?;
        store.set_edge_property(e, "match_method", method)?;
        store.set_edge_property(e, "normalized_name", normalized.as_str())?;
        store.set_edge_property(e, "active_moiety_unii", moiety.as_str())?;
        store.set_edge_property(e, "lexicon_version", lexicon.version.as_str())?;
        store.set_edge_property(
            e,
            crate::provenance::SOURCE_VERSION,
            lexicon.version.as_str(),
        )?;
        report.linked += 1;
        if method == "salt_stripped" {
            report.salt_stripped += 1;
        }
    }
    Ok(report)
}

/// Where Tier-C candidate links go.
#[derive(Debug, Clone)]
pub struct CandidateLinkSpec {
    /// Label of the nodes to link, e.g. `Condition`.
    pub source_label: String,
    /// Property holding each source node's embedding.
    pub source_vector_key: String,
    /// Label carrying the vector index to search, e.g. `Disease`.
    pub target_label: String,
    /// Property the target vector index is on.
    pub target_vector_key: String,
    /// Edge type, [`MAPS_TO_CONCEPT`] by default.
    pub edge_type: String,
    /// Nearest neighbours to consider per source.
    pub k: usize,
    /// Similarity score (the index metric's, in [0, 1] for cosine) a candidate
    /// must reach to be written.
    pub min_score: f64,
    /// Written as the edge's `method`, e.g. the embedding model.
    pub method: String,
    /// Keep a candidate only if it shares a 1-hop neighbour with the source.
    pub block_by_neighbourhood: bool,
    /// Skip a source that already has an outgoing edge of this type, e.g. the
    /// Tier-B edge type, so Tier C covers only what Tier B could not.
    pub skip_if_linked_by: Option<String>,
}

impl CandidateLinkSpec {
    pub fn new(
        source_label: &str,
        source_vector_key: &str,
        target_label: &str,
        target_vector_key: &str,
    ) -> Self {
        Self {
            source_label: source_label.into(),
            source_vector_key: source_vector_key.into(),
            target_label: target_label.into(),
            target_vector_key: target_vector_key.into(),
            edge_type: MAPS_TO_CONCEPT.into(),
            k: 3,
            min_score: 0.8,
            method: "hnsw_knn".into(),
            block_by_neighbourhood: false,
            skip_if_linked_by: None,
        }
    }
}

/// What [`link_candidates`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CandidateLinkReport {
    /// Source nodes with an embedding.
    pub sources: usize,
    /// Sources skipped because `skip_if_linked_by` already linked them.
    pub skipped_linked: usize,
    /// Candidate edges created.
    pub linked: usize,
    /// Edges skipped because one of the type already joined the pair.
    pub existing: usize,
    /// Neighbours dropped for scoring below `min_score`.
    pub below_threshold: usize,
    /// Neighbours dropped by neighbourhood blocking.
    pub blocked: usize,
}

fn neighbours(store: &GraphStore, id: NodeId) -> HashSet<NodeId> {
    let mut out: HashSet<NodeId> = store
        .get_outgoing_edge_targets(id)
        .into_iter()
        .map(|(_, _, t, _)| t)
        .collect();
    out.extend(
        store
            .get_incoming_edge_sources(id)
            .into_iter()
            .map(|(_, s, _, _)| s),
    );
    out.remove(&id);
    out
}

fn vector_of(v: &PropertyValue) -> Option<Vec<f32>> {
    match v {
        PropertyValue::Vector(v) => Some(v.clone()),
        PropertyValue::Array(a) => a
            .iter()
            .map(|x| match x {
                PropertyValue::Float(f) => Some(*f as f32),
                PropertyValue::Integer(i) => Some(*i as f32),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

/// The `_generated` marker of a model-made edge, in the shape agentic
/// enrichment writes it (TRUST-05).
fn generated_marker() -> PropertyValue {
    let mut m: HashMap<String, PropertyValue> = HashMap::new();
    m.insert("created".into(), PropertyValue::Boolean(true));
    m.insert("properties".into(), PropertyValue::Array(Vec::new()));
    PropertyValue::Map(Box::new(m))
}

/// Write Tier-C candidate edges from each `source_label` node to its nearest
/// `target_label` nodes by embedding. Every edge carries `score`, `method`,
/// `match_tier` and the `_generated` marker; no node is merged or changed.
/// Deterministic for a given index, and idempotent.
pub fn link_candidates(
    store: &mut GraphStore,
    spec: &CandidateLinkSpec,
) -> Result<CandidateLinkReport, String> {
    let metric = store
        .vector_index
        .metric(&spec.target_label, &spec.target_vector_key)
        .ok_or_else(|| {
            format!(
                "no vector index on :{}({})",
                spec.target_label, spec.target_vector_key
            )
        })?;
    let et = EdgeType::new(spec.edge_type.as_str());
    let skip = spec.skip_if_linked_by.as_deref().map(EdgeType::new);
    let mut report = CandidateLinkReport::default();
    // (from, to, score)
    let mut planned: Vec<(NodeId, NodeId, f64)> = Vec::new();
    for id in sorted_ids(store, &spec.source_label) {
        let Some(v) = store
            .node_property(id, &spec.source_vector_key)
            .as_ref()
            .and_then(vector_of)
        else {
            continue;
        };
        report.sources += 1;
        if let Some(skip) = &skip {
            if store
                .get_outgoing_edge_targets(id)
                .iter()
                .any(|(_, _, _, t)| t == skip)
            {
                report.skipped_linked += 1;
                continue;
            }
        }
        let hits = store
            .vector_search(&spec.target_label, &spec.target_vector_key, &v, spec.k + 1)
            .map_err(|e| e.to_string())?;
        let mine = spec.block_by_neighbourhood.then(|| neighbours(store, id));
        let mut taken = 0;
        for (target, distance) in hits {
            if target == id || taken == spec.k {
                continue;
            }
            taken += 1;
            let score = metric.score(distance);
            if score < spec.min_score {
                report.below_threshold += 1;
                continue;
            }
            if let Some(mine) = &mine {
                if neighbours(store, target).is_disjoint(mine) {
                    report.blocked += 1;
                    continue;
                }
            }
            planned.push((id, target, score));
        }
    }
    for (from, to, score) in planned {
        if !store.edges_between(from, to, Some(&et)).is_empty() {
            report.existing += 1;
            continue;
        }
        let e = store
            .create_edge(from, to, et.clone())
            .map_err(|e| e.to_string())?;
        let set = |store: &mut GraphStore, k: &str, v: PropertyValue| {
            store.set_edge_property(e, k, v).map_err(|e| e.to_string())
        };
        set(store, "score", PropertyValue::Float(score))?;
        set(store, "method", PropertyValue::String(spec.method.clone()))?;
        set(
            store,
            "match_tier",
            PropertyValue::String(MATCH_TIER_C.into()),
        )?;
        set(store, GENERATED_PROPERTY, generated_marker())?;
        report.linked += 1;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::DistanceMetric;

    // Synthetic UNIIs: the codes are placeholders, not real FDA identifiers.
    const NAMES: &str = "Name\tTYPE\tUNII\tDisplay Name\n\
        CIPROFLOXACIN\tcn\tTESTCIPRO1\tCIPROFLOXACIN\n\
        CIPRO\tbn\tTESTCIPRO1\tCIPROFLOXACIN\n\
        CIPROFLOXACIN HYDROCHLORIDE\tcn\tTESTCIPHCL\tCIPROFLOXACIN HYDROCHLORIDE\n\
        METFORMIN\tcn\tTESTMETF01\tMETFORMIN\n\
        METFORMIN HYDROCHLORIDE\tcn\tTESTMETHCL\tMETFORMIN HYDROCHLORIDE\n\
        TIMOLOL\tcn\tTESTTIMO01\tTIMOLOL\n\
        COMBO\tbn\tTESTMETHCL\tMETFORMIN HYDROCHLORIDE\n\
        COMBO\tbn\tTESTTIMO01\tTIMOLOL\n\
        SODIUM CHLORIDE\tcn\tTESTNACL01\tSODIUM CHLORIDE\n";

    const MOIETIES: &str = "UNII\tActive Moiety UNII\n\
        TESTCIPHCL\tTESTCIPRO1\n\
        TESTMETHCL\tTESTMETF01\n";

    fn lexicon() -> MoietyLexicon {
        let mut l = MoietyLexicon::new("unii-test-2026-12");
        assert_eq!(l.read_unii_names(NAMES).unwrap(), 9);
        assert_eq!(l.read_active_moieties(MOIETIES).unwrap(), 2);
        l
    }

    fn unique(r: Resolution) -> (String, &'static str) {
        match r {
            Resolution::Unique { moiety, method, .. } => (moiety, method),
            other => panic!("expected a unique moiety, got {other:?}"),
        }
    }

    #[test]
    fn faers_strings_lose_punctuation_strengths_and_forms() {
        assert_eq!(
            normalize_product_name("# CIPROFLOXACIN HCL 500MG TAB)"),
            "CIPROFLOXACIN HYDROCHLORIDE"
        );
        assert_eq!(normalize_product_name("CIPROFLOXACIN."), "CIPROFLOXACIN");
        assert_eq!(normalize_product_name("Timolol 0.5% eye drops"), "TIMOLOL");
        assert_eq!(
            normalize_product_name("metformin 500 mg oral tablet, film coated"),
            "METFORMIN"
        );
        assert_eq!(
            normalize_product_name("Ceftriaxone 1 G/10 ML INJ"),
            "CEFTRIAXONE"
        );
        assert_eq!(
            normalize_product_name("LEVOTHYROXINE NA 25MCG"),
            "LEVOTHYROXINE SODIUM"
        );
        // A name with a digit that is not a strength keeps it.
        assert_eq!(normalize_product_name("5-FLUOROURACIL"), "5-FLUOROURACIL");
    }

    #[test]
    fn a_salt_form_resolves_to_its_active_moiety() {
        let l = lexicon();
        assert_eq!(
            unique(l.resolve("# CIPROFLOXACIN HCL 500MG TAB)")),
            ("TESTCIPRO1".into(), "synonym")
        );
        assert_eq!(unique(l.resolve("Cipro")), ("TESTCIPRO1".into(), "synonym"));
        assert_eq!(
            unique(l.resolve("CIPROFLOXACIN.")),
            ("TESTCIPRO1".into(), "synonym")
        );
        assert_eq!(
            unique(l.resolve("TIMOLOL 0.5% EYE DROPS")),
            ("TESTTIMO01".into(), "synonym")
        );
    }

    #[test]
    fn a_salt_absent_from_the_lexicon_resolves_by_stripping() {
        let l = lexicon();
        assert_eq!(
            unique(l.resolve("TIMOLOL MALEATE 0.25%")),
            ("TESTTIMO01".into(), "salt_stripped")
        );
    }

    #[test]
    fn the_degree_one_guard_refuses_a_string_naming_two_moieties() {
        let l = lexicon();
        match l.resolve("COMBO TAB") {
            Resolution::Ambiguous { moieties, .. } => {
                assert_eq!(
                    moieties,
                    vec!["TESTMETF01".to_string(), "TESTTIMO01".to_string()]
                )
            }
            other => panic!("expected ambiguous, got {other:?}"),
        }
    }

    #[test]
    fn a_salt_name_is_never_stripped_to_nothing_or_to_a_counter_ion() {
        let l = lexicon();
        assert_eq!(
            unique(l.resolve("SODIUM CHLORIDE 0.9% INJ")),
            ("TESTNACL01".into(), "synonym")
        );
        assert!(matches!(
            l.resolve("POTASSIUM CHLORIDE"),
            Resolution::Unmatched { .. }
        ));
        assert!(matches!(
            l.resolve("ASPIRIN 81MG"),
            Resolution::Unmatched { .. }
        ));
    }

    fn faers_graph() -> (GraphStore, Vec<NodeId>, NodeId) {
        let mut s = GraphStore::new();
        let mut ids = Vec::new();
        for name in [
            "# CIPROFLOXACIN HCL 500MG TAB)",
            "CIPRO",
            "COMBO",
            "UNKNOWN DRUG X",
            "METFORMIN HCL 850 MG",
        ] {
            let id = s.create_node(Label::new("Drug"));
            s.set_node_property(TENANT, id, "name", name).unwrap();
            ids.push(id);
        }
        let cipro = s.create_node(Label::new("Substance"));
        s.set_node_property(TENANT, cipro, "unii", "TESTCIPRO1")
            .unwrap();
        (s, ids, cipro)
    }

    #[test]
    fn tier_b_links_without_merging_and_is_idempotent() {
        let l = lexicon();
        let (mut s, ids, cipro) = faers_graph();
        let spec = MoietyLinkSpec::new("Drug", "name", "Substance", "unii");
        let before = s.node_count();
        let r = link_active_moieties(&mut s, &l, &spec).unwrap();
        assert_eq!(r.sources, 5);
        assert_eq!(r.linked, 2);
        assert_eq!(r.ambiguous, 1);
        assert_eq!(r.unmatched, 1);
        assert_eq!(r.no_target, 1, "metformin has no Substance node");
        assert_eq!(s.node_count(), before, "no node is merged or created");
        let et = EdgeType::new(HAS_ACTIVE_MOIETY);
        for &d in &ids[..2] {
            let e = s.edges_between(d, cipro, Some(&et));
            assert_eq!(e.len(), 1);
            let edge = s.get_edge(e[0]).unwrap();
            assert_eq!(
                edge.get_property("match_tier"),
                Some(&PropertyValue::String(MATCH_TIER_B.into()))
            );
            assert_eq!(
                edge.get_property("active_moiety_unii"),
                Some(&PropertyValue::String("TESTCIPRO1".into()))
            );
        }
        assert!(s.edges_between(ids[2], cipro, Some(&et)).is_empty());

        let again = link_active_moieties(&mut s, &l, &spec).unwrap();
        assert_eq!(again.linked, 0);
        assert_eq!(again.existing, 2);
    }

    #[test]
    fn tier_b_can_create_the_missing_moiety_node() {
        let l = lexicon();
        let (mut s, ids, _) = faers_graph();
        let mut spec = MoietyLinkSpec::new("Drug", "name", "Substance", "unii");
        spec.create_missing_targets = true;
        let r = link_active_moieties(&mut s, &l, &spec).unwrap();
        assert_eq!(r.targets_created, 1);
        assert_eq!(r.linked, 3);
        let out = s.get_outgoing_edge_targets(ids[4]);
        assert_eq!(out.len(), 1);
        let t = out[0].2;
        assert_eq!(
            s.node_property(t, "unii"),
            Some(PropertyValue::String("TESTMETF01".into()))
        );
        assert_eq!(
            s.node_property(t, "name"),
            Some(PropertyValue::String("METFORMIN".into()))
        );
    }

    #[test]
    fn tier_b_refuses_a_moiety_held_by_two_target_nodes() {
        let l = lexicon();
        let (mut s, _, _) = faers_graph();
        let dup = s.create_node(Label::new("Substance"));
        s.set_node_property(TENANT, dup, "unii", "TESTCIPRO1")
            .unwrap();
        let r = link_active_moieties(
            &mut s,
            &l,
            &MoietyLinkSpec::new("Drug", "name", "Substance", "unii"),
        )
        .unwrap();
        assert_eq!(r.linked, 0);
        assert_eq!(r.multiple_targets, 2);
    }

    fn concept_graph() -> (GraphStore, NodeId, NodeId, NodeId, NodeId) {
        let mut s = GraphStore::new();
        s.create_vector_index("Disease", "emb", 2, DistanceMetric::Cosine)
            .unwrap();
        let mk = |s: &mut GraphStore, label: &str, v: [f32; 2]| {
            let id = s.create_node(Label::new(label));
            s.set_node_property(TENANT, id, "emb", PropertyValue::Vector(v.to_vec()))
                .unwrap();
            id
        };
        let renal = mk(&mut s, "Disease", [1.0, 0.0]);
        let cardiac = mk(&mut s, "Disease", [0.0, 1.0]);
        let cond = mk(&mut s, "Condition", [0.99, 0.05]);
        let trial = s.create_node(Label::new("Trial"));
        (s, renal, cardiac, cond, trial)
    }

    #[test]
    fn tier_c_writes_generated_edges_and_never_merges() {
        let (mut s, renal, cardiac, cond, _) = concept_graph();
        let mut spec = CandidateLinkSpec::new("Condition", "emb", "Disease", "emb");
        spec.k = 2;
        spec.min_score = 0.9;
        spec.method = "test-embedding".into();
        let before = s.node_count();
        let r = link_candidates(&mut s, &spec).unwrap();
        assert_eq!(r.sources, 1);
        assert_eq!(r.linked, 1);
        assert_eq!(r.below_threshold, 1, "the cardiac concept scores too low");
        assert_eq!(s.node_count(), before);
        let et = EdgeType::new(MAPS_TO_CONCEPT);
        assert!(s.edges_between(cond, cardiac, Some(&et)).is_empty());
        let e = s.edges_between(cond, renal, Some(&et));
        assert_eq!(e.len(), 1);
        let edge = s.get_edge(e[0]).unwrap();
        assert!(edge.get_property(GENERATED_PROPERTY).is_some());
        assert_eq!(
            edge.get_property("match_tier"),
            Some(&PropertyValue::String(MATCH_TIER_C.into()))
        );
        assert!(matches!(edge.get_property("score"), Some(PropertyValue::Float(x)) if *x >= 0.9));

        let again = link_candidates(&mut s, &spec).unwrap();
        assert_eq!(again.linked, 0);
        assert_eq!(again.existing, 1);
    }

    #[test]
    fn tier_c_edges_are_excluded_by_one_predicate() {
        use crate::query::QueryEngine;
        let (mut s, _, _, cond, _) = concept_graph();
        let other = s.create_node(Label::new("Disease"));
        s.create_edge(cond, other, EdgeType::new(MAPS_TO_CONCEPT))
            .unwrap();
        link_candidates(
            &mut s,
            &CandidateLinkSpec::new("Condition", "emb", "Disease", "emb"),
        )
        .unwrap();
        let count =
            |s: &GraphStore, q: &str| QueryEngine::new().execute(q, s).unwrap().records.len();
        assert_eq!(
            count(&s, "MATCH (:Condition)-[r:MAPS_TO_CONCEPT]->(d) RETURN d"),
            2
        );
        assert_eq!(
            count(
                &s,
                "MATCH (:Condition)-[r:MAPS_TO_CONCEPT]->(d) WHERE r._generated IS NULL RETURN d"
            ),
            1,
            "only the curated edge survives the exclusion"
        );
    }

    #[test]
    fn tier_c_neighbourhood_blocking_and_tier_b_skip() {
        let (mut s, renal, _, cond, trial) = concept_graph();
        let mut spec = CandidateLinkSpec::new("Condition", "emb", "Disease", "emb");
        spec.min_score = 0.9;
        spec.block_by_neighbourhood = true;
        let r = link_candidates(&mut s, &spec).unwrap();
        assert_eq!((r.linked, r.blocked), (0, 1), "no shared neighbour yet");

        s.create_edge(trial, cond, EdgeType::new("STUDIES"))
            .unwrap();
        s.create_edge(trial, renal, EdgeType::new("STUDIES"))
            .unwrap();
        let r = link_candidates(&mut s, &spec).unwrap();
        assert_eq!(r.linked, 1);

        let mut skip = CandidateLinkSpec::new("Condition", "emb", "Disease", "emb");
        skip.skip_if_linked_by = Some(MAPS_TO_CONCEPT.into());
        let r = link_candidates(&mut s, &skip).unwrap();
        assert_eq!((r.skipped_linked, r.linked), (1, 0));
    }

    #[test]
    fn tier_c_needs_a_target_index() {
        let mut s = GraphStore::new();
        let err = link_candidates(&mut s, &CandidateLinkSpec::new("A", "v", "B", "v")).unwrap_err();
        assert!(err.contains("no vector index"), "{err}");
    }
}
