//! `eval.verifyClaim`: does the graph support a claim, contradict it, or
//! say nothing about it? (EVAL-07, #1731)
//!
//! ```cypher
//! CALL eval.verifyClaim(
//!   {subject: {label: 'Person', name: 'Alice'},
//!    predicate: 'WORKS_AT',
//!    object: {label: 'Company', name: 'Acme'}},
//!   {functional: true}
//! )
//! YIELD verdict, confidence, evidence, counterEvidence, reason
//! ```
//!
//! # A claim
//!
//! A claim is a map. `subject` names one node: an optional `label` and the
//! properties it holds, at least one. The rest of the map says what is
//! claimed about it, in one of two shapes:
//!
//! | shape | claimed |
//! |---|---|
//! | `predicate: 'T', object: {...}` | the subject has a `:T` relationship to the object node |
//! | `property: 'p', value: v` | the subject's `p` is `v` |
//!
//! The first argument is one claim, or a list of them for one row each, in
//! the order given.
//!
//! # The verdict
//!
//! | `verdict` | when |
//! |---|---|
//! | `support` | the graph holds the claim: a `:T` path from subject to object, or `p` equal to `v` |
//! | `contradiction` | the graph holds something the claim cannot be true beside |
//! | `unknown` | neither, or both with the same weight, or the claim names no node or several |
//!
//! What contradicts a relationship claim is the caller's to say, because a
//! property graph does not record it. In the second argument, a map:
//!
//! | option | default | |
//! |---|---|---|
//! | `functional` | `false` | `:T` has one object per subject, so a `:T` relationship from the subject to another node contradicts the claim |
//! | `contradictedBy` | `[]` | relationship types that deny `:T`: a `:NOT_T` relationship from subject to object contradicts the claim |
//! | `maxHops` | `1` | a `:T` path of up to this many relationships supports the claim (for a transitive `:T` such as `PART_OF`), 1 to 10 |
//! | `confidenceProperty` | `'confidence'` | the relationship property holding how far each relationship is to be believed |
//!
//! The graph is read as open-world: no `:T` relationship is not evidence that
//! there is none, so a claim nothing touches is `unknown`, not a
//! `contradiction`. A property holds one value, so a different value of `p`
//! contradicts a property claim without any option.
//!
//! # Confidence
//!
//! Each relationship counts with its `confidenceProperty`, a number from 0
//! to 1; a relationship without one counts as 1. A path is believed as far as
//! all of its relationships are, so its confidence is their product. The
//! strongest path for the claim gives `s`, and the strongest relationship
//! against it `c`, each 0 when there is none. Read as independent, the claim
//! holds with `s(1 - c)` and fails with `c(1 - s)`; the larger is the verdict,
//! and its value the `confidence`. With nothing against it a claim is
//! supported with `s`; with evidence both ways at the same weight it is
//! `unknown`. A property claim is decided with confidence 1. `unknown` has
//! confidence 0.
//!
//! # What a row is
//!
//! | yield | |
//! |---|---|
//! | `claim` | the claim, as given |
//! | `verdict` | `support`, `contradiction` or `unknown` |
//! | `confidence` | a float from 0 to 1 |
//! | `evidence` | the path the verdict rests on: for `support` the strongest `:T` path, for `contradiction` the relationship against it, for a property claim the subject alone; null when there is none. For `unknown`, what would have supported it |
//! | `counterEvidence` | the strongest evidence the other way, or null |
//! | `reason` | the verdict in a sentence, naming the nodes and relationships |
//!
//! # Deterministic
//!
//! The same graph, claim and options give the same row. Among paths of the
//! same confidence the shorter wins, and then the one whose relationship ids
//! come first; among relationships against a claim, the strongest, then the
//! lowest id. Nothing is sampled and nothing is learned.

use std::collections::{BTreeMap, HashMap};

use crate::graph::{EdgeId, EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::query::executor::operator::{cypher_ordering, OperatorDescription, PhysicalOperator};
use crate::query::executor::{ExecutionError, ExecutionResult, Record, Value};

/// The procedure's name.
pub const NAME: &str = "eval.verifyClaim";

/// The columns, in the order a call without `YIELD` binds them.
pub const COLUMNS: [&str; 6] = [
    "claim",
    "verdict",
    "confidence",
    "evidence",
    "counterEvidence",
    "reason",
];

/// The keys a claim accepts.
pub const CLAIM_KEYS: [&str; 5] = ["subject", "predicate", "object", "property", "value"];

/// The keys the options accept.
pub const OPTION_KEYS: [&str; 4] = [
    "functional",
    "contradictedBy",
    "maxHops",
    "confidenceProperty",
];

/// The longest path `maxHops` allows.
pub const MAX_HOPS: usize = 10;

/// What the graph says about a claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Support,
    Contradiction,
    Unknown,
}

impl Verdict {
    /// The name `verdict` carries.
    pub fn as_str(self) -> &'static str {
        match self {
            Verdict::Support => "support",
            Verdict::Contradiction => "contradiction",
            Verdict::Unknown => "unknown",
        }
    }
}

/// The node a claim names: an optional label and the properties it holds.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeSpec {
    pub label: Option<String>,
    /// Sorted by key, so the node is described the same way every time.
    pub properties: Vec<(String, PropertyValue)>,
}

/// What a claim says about its subject.
#[derive(Debug, Clone, PartialEq)]
pub enum Assertion {
    /// The subject has a `:predicate` relationship to `object`.
    Related { predicate: String, object: NodeSpec },
    /// The subject's `property` is `value`.
    Holds {
        property: String,
        value: PropertyValue,
    },
}

/// One claim, read from its map.
#[derive(Debug, Clone, PartialEq)]
pub struct Claim {
    pub subject: NodeSpec,
    pub assertion: Assertion,
    /// The map as given, for the `claim` column.
    pub given: PropertyValue,
}

/// How to read relationship claims.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    pub functional: bool,
    pub contradicted_by: Vec<String>,
    pub max_hops: usize,
    pub confidence_property: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            functional: false,
            contradicted_by: Vec::new(),
            max_hops: 1,
            confidence_property: "confidence".to_string(),
        }
    }
}

/// A path through the graph, and how far it is believed.
#[derive(Debug, Clone, PartialEq)]
pub struct Evidence {
    pub nodes: Vec<NodeId>,
    pub edges: Vec<EdgeId>,
    pub confidence: f64,
}

/// The verdict on one claim.
#[derive(Debug, Clone, PartialEq)]
pub struct Finding {
    pub verdict: Verdict,
    pub confidence: f64,
    pub evidence: Option<Evidence>,
    pub counter: Option<Evidence>,
    pub reason: String,
}

fn bad(message: impl Into<String>) -> ExecutionError {
    ExecutionError::bad_argument(format!("{NAME}: {}", message.into()))
}

/// A value as a reader would write it.
fn describe(v: &PropertyValue) -> String {
    match v {
        PropertyValue::String(s) => format!("'{s}'"),
        PropertyValue::Null => "null".to_string(),
        other => format!("{other}"),
    }
}

fn refuse_unknown_keys(
    what: &str,
    map: &HashMap<String, PropertyValue>,
    keys: &[&str],
) -> ExecutionResult<()> {
    let mut unknown: Vec<&String> = map.keys().filter(|k| !keys.contains(&k.as_str())).collect();
    unknown.sort();
    if let Some(k) = unknown.first() {
        let hint = match crate::query::suggest::closest(k, keys.iter().copied()) {
            Some(near) => format!("Did you mean `{near}`? "),
            None => String::new(),
        };
        return Err(bad(format!(
            "{what} has no `{k}`. {hint}Its keys are {}.",
            keys.join(", ")
        )));
    }
    Ok(())
}

fn name_of(key: &str, v: &PropertyValue) -> ExecutionResult<String> {
    match v {
        PropertyValue::String(s) if !s.is_empty() => Ok(s.clone()),
        other => Err(bad(format!(
            "`{key}` takes a name; got {}",
            describe(other)
        ))),
    }
}

impl NodeSpec {
    fn from_value(key: &str, v: &PropertyValue) -> ExecutionResult<Self> {
        let PropertyValue::Map(m) = v else {
            return Err(bad(format!(
                "`{key}` takes a map naming one node, e.g. `{{label: 'Person', name: 'Alice'}}`; got {}",
                describe(v)
            )));
        };
        let label = m.get("label").map(|l| name_of("label", l)).transpose()?;
        let mut properties = Vec::new();
        for (k, value) in m.iter() {
            if k == "label" {
                continue;
            }
            if matches!(value, PropertyValue::Null) {
                return Err(bad(format!(
                    "`{key}`'s `{k}` is null, and null matches no node"
                )));
            }
            properties.push((k.clone(), value.clone()));
        }
        if properties.is_empty() {
            return Err(bad(format!(
                "`{key}` needs at least one property to find its node by, e.g. `{{label: 'Person', name: 'Alice'}}`"
            )));
        }
        properties.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(Self { label, properties })
    }

    /// `(:Person {name: 'Alice'})`.
    fn describe(&self) -> String {
        let props: Vec<String> = self
            .properties
            .iter()
            .map(|(k, v)| format!("{k}: {}", describe(v)))
            .collect();
        match &self.label {
            Some(l) => format!("(:{l} {{{}}})", props.join(", ")),
            None => format!("({{{}}})", props.join(", ")),
        }
    }

    /// The nodes that carry the label and hold every property, in id order.
    fn matches(&self, store: &GraphStore) -> Vec<NodeId> {
        let candidates = match &self.label {
            Some(l) => store.get_nodes_by_label(&Label::new(l.as_str())),
            None => store.all_nodes(),
        };
        let mut ids: Vec<NodeId> = candidates
            .into_iter()
            .filter(|n| {
                self.properties.iter().all(|(k, want)| {
                    store.node_property(n.id, k).is_some_and(|have| {
                        cypher_ordering(&have, want) == Some(std::cmp::Ordering::Equal)
                    })
                })
            })
            .map(|n| n.id)
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }
}

impl Claim {
    /// The claim in `v`, or why it cannot be read.
    pub fn from_value(v: &PropertyValue) -> ExecutionResult<Self> {
        let PropertyValue::Map(m) = v else {
            return Err(bad(format!(
                "a claim is a map, e.g. `{{subject: {{name: 'Alice'}}, predicate: 'WORKS_AT', object: {{name: 'Acme'}}}}`; got {}",
                describe(v)
            )));
        };
        refuse_unknown_keys("a claim", m, &CLAIM_KEYS)?;
        let present = |k: &str| m.get(k).filter(|v| !matches!(v, PropertyValue::Null));
        let subject = match present("subject") {
            Some(s) => NodeSpec::from_value("subject", s)?,
            None => return Err(bad("a claim needs a `subject`")),
        };
        let relation = (present("predicate"), present("object"));
        let property = (present("property"), present("value"));
        let assertion = match (relation, property) {
            ((Some(p), Some(o)), (None, None)) => Assertion::Related {
                predicate: name_of("predicate", p)?,
                object: NodeSpec::from_value("object", o)?,
            },
            ((None, None), (Some(p), Some(value))) => Assertion::Holds {
                property: name_of("property", p)?,
                value: value.clone(),
            },
            ((None, None), (None, None)) => {
                return Err(bad(
                    "a claim needs `predicate` and `object`, or `property` and `value`",
                ))
            }
            ((Some(_), Some(_)), _) | (_, (Some(_), Some(_))) => {
                return Err(bad(
                    "a claim is about a relationship (`predicate`, `object`) or a property (`property`, `value`), not both",
                ))
            }
            _ => {
                return Err(bad(
                    "`predicate` goes with `object`, and `property` with `value`; one of a pair is missing",
                ))
            }
        };
        Ok(Self {
            subject,
            assertion,
            given: v.clone(),
        })
    }

    /// One claim or a list of them.
    pub fn many_from_value(v: &PropertyValue) -> ExecutionResult<Vec<Self>> {
        match v {
            PropertyValue::Array(items) => items.iter().map(Self::from_value).collect(),
            one => Ok(vec![Self::from_value(one)?]),
        }
    }
}

impl Options {
    /// The options in `v`; `Null` is the defaults.
    pub fn from_value(v: &PropertyValue) -> ExecutionResult<Self> {
        let m = match v {
            PropertyValue::Null => return Ok(Self::default()),
            PropertyValue::Map(m) => m,
            other => {
                return Err(bad(format!(
                    "the options are a map, e.g. `{{functional: true}}`; got {}",
                    describe(other)
                )))
            }
        };
        refuse_unknown_keys("the options", m, &OPTION_KEYS)?;
        let mut options = Self::default();
        for (key, value) in m.iter() {
            if matches!(value, PropertyValue::Null) {
                continue;
            }
            match key.as_str() {
                "functional" => match value {
                    PropertyValue::Boolean(b) => options.functional = *b,
                    other => {
                        return Err(bad(format!(
                            "`functional` is true or false; got {}",
                            describe(other)
                        )))
                    }
                },
                "contradictedBy" => match value {
                    PropertyValue::Array(items) => {
                        options.contradicted_by = items
                            .iter()
                            .map(|t| name_of("contradictedBy", t))
                            .collect::<ExecutionResult<_>>()?
                    }
                    other => {
                        return Err(bad(format!(
                            "`contradictedBy` takes a list of relationship types, e.g. `['NOT_WORKS_AT']`; got {}",
                            describe(other)
                        )))
                    }
                },
                "maxHops" => match value {
                    PropertyValue::Integer(h) if (1..=MAX_HOPS as i64).contains(h) => {
                        options.max_hops = *h as usize
                    }
                    other => {
                        return Err(bad(format!(
                            "`maxHops` is an integer from 1 to {MAX_HOPS}; got {}",
                            describe(other)
                        )))
                    }
                },
                "confidenceProperty" => {
                    options.confidence_property = name_of("confidenceProperty", value)?
                }
                _ => unreachable!("keys are checked against OPTION_KEYS"),
            }
        }
        Ok(options)
    }
}

/// How far one relationship is believed: its confidence property, or 1.
fn edge_confidence(store: &GraphStore, edge: EdgeId, key: &str) -> ExecutionResult<f64> {
    let c = match store.edge_property(edge, key) {
        None | Some(PropertyValue::Null) => return Ok(1.0),
        Some(PropertyValue::Integer(i)) => i as f64,
        Some(PropertyValue::Float(f)) => f,
        Some(other) => {
            return Err(bad(format!(
                "relationship {} has `{key}` = {}; a confidence is a number from 0 to 1",
                edge.as_u64(),
                describe(&other)
            )))
        }
    };
    if !(0.0..=1.0).contains(&c) {
        return Err(bad(format!(
            "relationship {} has `{key}` = {c}; a confidence is a number from 0 to 1",
            edge.as_u64()
        )));
    }
    Ok(c)
}

/// Whether `a` is the better evidence: more believed, then shorter, then
/// lower relationship ids.
fn better(a: &Evidence, b: Option<&Evidence>) -> bool {
    let Some(b) = b else { return true };
    match a.confidence.partial_cmp(&b.confidence) {
        Some(std::cmp::Ordering::Greater) => true,
        Some(std::cmp::Ordering::Less) => false,
        _ => (a.edges.len(), &a.edges) < (b.edges.len(), &b.edges),
    }
}

/// `from`'s outgoing relationships of `rel`, in id order.
fn out_edges(store: &GraphStore, from: NodeId, rel: &EdgeType) -> Vec<(EdgeId, NodeId)> {
    let mut out: Vec<(EdgeId, NodeId)> = store
        .get_outgoing_edges(from)
        .into_iter()
        .filter(|e| &e.edge_type == rel)
        .map(|e| (e.id, e.target))
        .collect();
    out.sort();
    out
}

/// The best `:rel` path from `from` to `to` of at most `max_hops`
/// relationships, visiting no node twice.
fn best_path(
    store: &GraphStore,
    from: NodeId,
    to: NodeId,
    rel: &EdgeType,
    max_hops: usize,
    key: &str,
) -> ExecutionResult<Option<Evidence>> {
    if from == to {
        // A node's claim about itself rests on a relationship to itself.
        let mut best: Option<Evidence> = None;
        for (e, target) in out_edges(store, from, rel) {
            if target == from {
                let cand = Evidence {
                    nodes: vec![from, from],
                    edges: vec![e],
                    confidence: edge_confidence(store, e, key)?,
                };
                if better(&cand, best.as_ref()) {
                    best = Some(cand);
                }
            }
        }
        return Ok(best);
    }
    // Layer by layer: the best path to each node found so far. A confidence
    // never rises along a path, so a node's best path extends a best path.
    let mut best: BTreeMap<NodeId, Evidence> = BTreeMap::new();
    let mut frontier: BTreeMap<NodeId, Evidence> = BTreeMap::new();
    frontier.insert(
        from,
        Evidence {
            nodes: vec![from],
            edges: vec![],
            confidence: 1.0,
        },
    );
    for _ in 0..max_hops {
        let mut next: BTreeMap<NodeId, Evidence> = BTreeMap::new();
        for (v, path) in &frontier {
            if *v == to {
                continue; // a path does not run on past what it was looking for
            }
            for (e, target) in out_edges(store, *v, rel) {
                if path.nodes.contains(&target) {
                    continue;
                }
                let mut cand = path.clone();
                cand.nodes.push(target);
                cand.edges.push(e);
                cand.confidence *= edge_confidence(store, e, key)?;
                if better(&cand, best.get(&target)) {
                    best.insert(target, cand.clone());
                    next.insert(target, cand);
                }
            }
        }
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    Ok(best.remove(&to))
}

/// The strongest relationship against `subject -[:predicate]-> object`.
fn strongest_against(
    store: &GraphStore,
    subject: NodeId,
    predicate: &str,
    object: NodeId,
    options: &Options,
) -> ExecutionResult<Option<(Evidence, String)>> {
    let mut best: Option<(Evidence, String)> = None;
    let mut consider = |e: EdgeId, target: NodeId, why: String| -> ExecutionResult<()> {
        let cand = Evidence {
            nodes: vec![subject, target],
            edges: vec![e],
            confidence: edge_confidence(store, e, &options.confidence_property)?,
        };
        if better(&cand, best.as_ref().map(|(b, _)| b)) {
            best = Some((cand, why));
        }
        Ok(())
    };
    for denial in &options.contradicted_by {
        for (e, target) in out_edges(store, subject, &EdgeType::new(denial.as_str())) {
            if target == object {
                consider(
                    e,
                    target,
                    format!(
                        "relationship {} is a `:{denial}` from node {} to node {}, which denies `:{predicate}`",
                        e.as_u64(),
                        subject.as_u64(),
                        object.as_u64()
                    ),
                )?;
            }
        }
    }
    if options.functional {
        for (e, target) in out_edges(store, subject, &EdgeType::new(predicate)) {
            if target != object {
                consider(
                    e,
                    target,
                    format!(
                        "relationship {} is a `:{predicate}` from node {} to node {}, and `:{predicate}` has one object",
                        e.as_u64(),
                        subject.as_u64(),
                        target.as_u64()
                    ),
                )?;
            }
        }
    }
    Ok(best)
}

/// Exactly one node for `spec`, or why the claim is `unknown` without one.
fn one_node(store: &GraphStore, role: &str, spec: &NodeSpec) -> Result<NodeId, String> {
    let ids = spec.matches(store);
    match ids.as_slice() {
        [one] => Ok(*one),
        [] => Err(format!("no node matches the {role} {}", spec.describe())),
        many => {
            let shown: Vec<String> = many
                .iter()
                .take(10)
                .map(|n| n.as_u64().to_string())
                .collect();
            let more = match many.len().saturating_sub(10) {
                0 => String::new(),
                n => format!(" and {n} more"),
            };
            Err(format!(
                "the {role} {} matches {} nodes ({}{more}); a claim names one",
                spec.describe(),
                many.len(),
                shown.join(", ")
            ))
        }
    }
}

fn unknown(reason: String) -> Finding {
    Finding {
        verdict: Verdict::Unknown,
        confidence: 0.0,
        evidence: None,
        counter: None,
        reason,
    }
}

fn hops(n: usize) -> String {
    if n == 1 {
        "1 relationship".to_string()
    } else {
        format!("{n} relationships")
    }
}

/// The verdict on one claim.
pub fn verify(store: &GraphStore, claim: &Claim, options: &Options) -> ExecutionResult<Finding> {
    let subject = match one_node(store, "subject", &claim.subject) {
        Ok(s) => s,
        Err(why) => return Ok(unknown(why)),
    };
    match &claim.assertion {
        Assertion::Holds { property, value } => {
            let at_subject = Evidence {
                nodes: vec![subject],
                edges: vec![],
                confidence: 1.0,
            };
            let s = subject.as_u64();
            Ok(match store.node_property(subject, property) {
                None | Some(PropertyValue::Null) => {
                    unknown(format!("node {s} has no `{property}`"))
                }
                Some(held) => match cypher_ordering(&held, value) {
                    Some(std::cmp::Ordering::Equal) => Finding {
                        verdict: Verdict::Support,
                        confidence: 1.0,
                        evidence: Some(at_subject),
                        counter: None,
                        reason: format!("node {s} has `{property}` = {}", describe(&held)),
                    },
                    Some(_) => Finding {
                        verdict: Verdict::Contradiction,
                        confidence: 1.0,
                        evidence: Some(at_subject),
                        counter: None,
                        reason: format!(
                            "node {s} has `{property}` = {}, not {}",
                            describe(&held),
                            describe(value)
                        ),
                    },
                    None => unknown(format!(
                        "node {s} has `{property}` = {}, which cannot be compared with {}",
                        describe(&held),
                        describe(value)
                    )),
                },
            })
        }
        Assertion::Related { predicate, object } => {
            let object = match one_node(store, "object", object) {
                Ok(o) => o,
                Err(why) => return Ok(unknown(why)),
            };
            let (s, o) = (subject.as_u64(), object.as_u64());
            let rel = EdgeType::new(predicate.as_str());
            let key = options.confidence_property.as_str();
            let support = best_path(store, subject, object, &rel, options.max_hops, key)?;
            let against = strongest_against(store, subject, predicate, object, options)?;

            let sc = support.as_ref().map_or(0.0, |e| e.confidence);
            let cc = against.as_ref().map_or(0.0, |(e, _)| e.confidence);
            let holds = sc * (1.0 - cc);
            let fails = cc * (1.0 - sc);
            let for_it = support.as_ref().map(|e| {
                format!(
                    "a `:{predicate}` path of {} from node {s} to node {o} holds it with confidence {}",
                    hops(e.edges.len()),
                    e.confidence
                )
            });
            let against_it = against
                .as_ref()
                .map(|(e, why)| format!("{why}, with confidence {}", e.confidence));
            let against_ev = against.map(|(e, _)| e);

            Ok(if support.is_none() && against_ev.is_none() {
                let within = if options.max_hops == 1 {
                    String::new()
                } else {
                    format!(" within {} relationships", options.max_hops)
                };
                unknown(format!(
                    "no `:{predicate}` path from node {s} to node {o}{within}, and nothing against it"
                ))
            } else if holds > fails {
                Finding {
                    verdict: Verdict::Support,
                    confidence: holds,
                    reason: match &against_it {
                        Some(a) => {
                            format!("{}; against it, {a}", for_it.clone().unwrap_or_default())
                        }
                        None => for_it.clone().unwrap_or_default(),
                    },
                    evidence: support,
                    counter: against_ev,
                }
            } else if fails > holds {
                Finding {
                    verdict: Verdict::Contradiction,
                    confidence: fails,
                    reason: match &for_it {
                        Some(f) => {
                            format!("{}; for it, {f}", against_it.clone().unwrap_or_default())
                        }
                        None => against_it.clone().unwrap_or_default(),
                    },
                    evidence: against_ev,
                    counter: support,
                }
            } else {
                Finding {
                    verdict: Verdict::Unknown,
                    confidence: 0.0,
                    reason: format!(
                        "the graph holds it and denies it with the same weight: {}; {}",
                        for_it.unwrap_or_default(),
                        against_it.unwrap_or_default()
                    ),
                    evidence: support,
                    counter: against_ev,
                }
            })
        }
    }
}

fn path_value(e: &Option<Evidence>) -> Value {
    match e {
        Some(e) => Value::Path {
            nodes: e.nodes.clone(),
            edges: e.edges.clone(),
        },
        None => Value::Property(PropertyValue::Null),
    }
}

/// `CALL eval.verifyClaim(claims, options)`.
pub struct VerifyClaimOperator {
    claims: Vec<Claim>,
    options: Options,
    yields: Vec<(&'static str, String)>,
    next: usize,
}

impl VerifyClaimOperator {
    /// `yields` are `(name, alias)`; none yields every column under its own name.
    pub fn new(
        claims: Vec<Claim>,
        options: Options,
        yields: &[(String, Option<String>)],
    ) -> ExecutionResult<Self> {
        let yields = if yields.is_empty() {
            COLUMNS.iter().map(|c| (*c, c.to_string())).collect()
        } else {
            yields
                .iter()
                .map(
                    |(name, alias)| match COLUMNS.iter().find(|c| **c == name.as_str()) {
                        Some(c) => Ok((*c, alias.clone().unwrap_or_else(|| name.clone()))),
                        None => Err(bad(format!(
                            "yields {}; there is no `{name}`",
                            COLUMNS.join(", ")
                        ))),
                    },
                )
                .collect::<ExecutionResult<Vec<_>>>()?
        };
        Ok(Self {
            claims,
            options,
            yields,
            next: 0,
        })
    }
}

impl PhysicalOperator for VerifyClaimOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        let Some(claim) = self.claims.get(self.next) else {
            return Ok(None);
        };
        self.next += 1;
        let f = verify(store, claim, &self.options)?;
        let mut record = Record::new();
        for (column, var) in &self.yields {
            let value = match *column {
                "claim" => Value::Property(claim.given.clone()),
                "verdict" => Value::Property(PropertyValue::String(f.verdict.as_str().to_string())),
                "confidence" => Value::Property(PropertyValue::Float(f.confidence)),
                "evidence" => path_value(&f.evidence),
                "counterEvidence" => path_value(&f.counter),
                "reason" => Value::Property(PropertyValue::String(f.reason.clone())),
                _ => unreachable!("yields are checked against COLUMNS"),
            };
            record.bind(var.clone(), value);
        }
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.next = 0;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "VerifyClaim".to_string(),
            details: NAME.to_string(),
            children: Vec::new(),
        }
    }
}
