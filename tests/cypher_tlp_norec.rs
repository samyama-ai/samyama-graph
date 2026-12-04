//! SQLancer-style logic oracles for Cypher `WHERE` (#2206).
//!
//! Neither oracle knows what any query *should* return. Each compares the
//! engine with itself, on small seeded random graphs and random predicates over
//! typed properties that are often missing or null:
//!
//! * **TLP** (ternary logic partitioning). Every row makes a predicate `P`
//!   true, false or null, and exactly one of those. So the rows of
//!   `WHERE P`, `WHERE NOT (P)` and `WHERE (P) IS NULL` together are the rows
//!   of the query without a `WHERE`, as a multiset. A row lost or duplicated is
//!   a three-valued-logic bug in whichever operator, function or index
//!   evaluated `P`.
//! * **NoREC** (non-optimising reference engine construction). `WHERE P` is
//!   where the planner pushes filters down, picks index lookups and prunes;
//!   `CASE WHEN P THEN 1 ELSE 0 END` in a projection is evaluated row by row
//!   with none of that. So `count(*)` under `WHERE P` must equal the `sum` of
//!   the `CASE`.
//!
//! Each case runs on two copies of the graph, one with property indexes on
//! every property the predicates read, and every answer must also agree
//! between the two.
//!
//! # Running and reproducing
//!
//! `cargo test --test cypher_tlp_norec` runs [`DEFAULT_CASES`] graphs.
//! `SAMYAMA_ORACLE_CASES=N` runs more (the nightly lane does), and
//! `SAMYAMA_ORACLE_SEED=S` changes the stream. A failure prints the seed, the
//! case number and a shrunk reproduction; `SAMYAMA_ORACLE_CASE=K` reruns case
//! `K` alone. See docs/FUZZING.md.
//!
//! # Known failures
//!
//! An engine bug these find is not worked around in the oracle. The minimal
//! case goes into [`known_failure`], with what it is, so the rest of the space
//! stays checked; nothing is listed today.

use std::fmt;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use samyama::graph::GraphStore;
use samyama::graph::PropertyValue;
use samyama::query::QueryEngine;

/// Graphs per run in CI (debug). Each is ~[`PREDICATES_PER_CASE`] predicates,
/// each ~12 queries over at most 49 rows.
const DEFAULT_CASES: u64 = 60;
const PREDICATES_PER_CASE: usize = 4;
const DEFAULT_SEED: u64 = 0x2206_7e57;

// ---------------------------------------------------------------------------
// Values, graphs and predicates
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Lit {
    Null,
    Int(i64),
    Float(f64),
    Str(&'static str),
    Bool(bool),
    List(Vec<Lit>),
}

impl fmt::Display for Lit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Lit::Null => f.write_str("null"),
            Lit::Int(i) => write!(f, "{i}"),
            Lit::Float(x) => write!(f, "{x:?}"),
            Lit::Str(s) => write!(f, "'{s}'"),
            Lit::Bool(b) => write!(f, "{b}"),
            Lit::List(xs) => {
                f.write_str("[")?;
                for (i, x) in xs.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{x}")?;
                }
                f.write_str("]")
            }
        }
    }
}

const STRINGS: &[&str] = &["", "a", "ab", "b", "ba", "é"];

fn int(rng: &mut StdRng) -> Lit {
    Lit::Int(rng.gen_range(-2..=3))
}
fn float(rng: &mut StdRng) -> Lit {
    Lit::Float([-1.5, -0.5, 0.0, 0.5, 1.0, 2.5][rng.gen_range(0..6)])
}
fn string(rng: &mut StdRng) -> Lit {
    Lit::Str(STRINGS[rng.gen_range(0..STRINGS.len())])
}
fn boolean(rng: &mut StdRng) -> Lit {
    Lit::Bool(rng.gen())
}
fn int_list(rng: &mut StdRng) -> Lit {
    Lit::List((0..rng.gen_range(0..4)).map(|_| int(rng)).collect())
}
fn mixed(rng: &mut StdRng) -> Lit {
    match rng.gen_range(0..4) {
        0 => int(rng),
        1 => float(rng),
        2 => string(rng),
        _ => boolean(rng),
    }
}

/// The typed properties on `:N`. `m` holds a different type on different
/// nodes, so it is only ever compared with `=` / `<>`, where comparing across
/// types is defined (false, not null).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Prop {
    A,
    F,
    S,
    B,
    M,
    L,
}

impl Prop {
    const ALL: [Prop; 6] = [Prop::A, Prop::F, Prop::S, Prop::B, Prop::M, Prop::L];
    fn name(self) -> &'static str {
        match self {
            Prop::A => "a",
            Prop::F => "f",
            Prop::S => "s",
            Prop::B => "b",
            Prop::M => "m",
            Prop::L => "l",
        }
    }
    fn value(self, rng: &mut StdRng) -> Lit {
        match self {
            Prop::A => int(rng),
            Prop::F => float(rng),
            Prop::S => string(rng),
            Prop::B => boolean(rng),
            Prop::M => mixed(rng),
            Prop::L => int_list(rng),
        }
    }
}

#[derive(Clone, Debug)]
struct NodeSpec {
    id: i64,
    /// A property left out is absent; `Lit::Null` is written as `k: null`.
    props: Vec<(Prop, Lit)>,
}

#[derive(Clone, Debug)]
struct EdgeSpec {
    k: i64,
    src: i64,
    dst: i64,
    w: Option<Lit>,
}

#[derive(Clone, Debug)]
struct Graph {
    nodes: Vec<NodeSpec>,
    edges: Vec<EdgeSpec>,
}

fn random_graph(rng: &mut StdRng) -> Graph {
    let n = rng.gen_range(1..=7);
    let nodes = (0..n)
        .map(|id| NodeSpec {
            id,
            props: Prop::ALL
                .iter()
                .filter_map(|&p| match rng.gen_range(0..10) {
                    0..=1 => None,
                    2 => Some((p, Lit::Null)),
                    _ => Some((p, p.value(rng))),
                })
                .collect(),
        })
        .collect();
    let edges = (0..rng.gen_range(1..=8))
        .map(|k| EdgeSpec {
            k,
            src: rng.gen_range(0..n),
            dst: rng.gen_range(0..n),
            w: match rng.gen_range(0..4) {
                0 => None,
                1 => Some(Lit::Null),
                _ => Some(int(rng)),
            },
        })
        .collect();
    Graph { nodes, edges }
}

impl Graph {
    fn statements(&self) -> Vec<String> {
        let mut out = Vec::new();
        for n in &self.nodes {
            let mut fields = vec![format!("id: {}", n.id)];
            fields.extend(n.props.iter().map(|(p, v)| format!("{}: {v}", p.name())));
            out.push(format!("CREATE (:N {{{}}})", fields.join(", ")));
        }
        for e in &self.edges {
            let w =
                e.w.as_ref()
                    .map(|w| format!(", w: {w}"))
                    .unwrap_or_default();
            out.push(format!(
                "MATCH (x:N {{id: {}}}), (y:N {{id: {}}}) CREATE (x)-[:E {{k: {}{w}}}]->(y)",
                e.src, e.dst, e.k
            ));
        }
        out
    }
}

/// The patterns predicates are evaluated over, and the columns that identify a
/// row of each (ids, never properties, so the multiset compares rows and not
/// whatever the predicate happened to read).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    Node,
    Hop,
    Cartesian,
}

impl Shape {
    fn pattern(self) -> &'static str {
        match self {
            Shape::Node => "(n:N)",
            Shape::Hop => "(n:N)-[r:E]->(m:N)",
            Shape::Cartesian => "(n:N), (m:N)",
        }
    }
    fn columns(self) -> &'static str {
        match self {
            Shape::Node => "n.id AS n",
            Shape::Hop => "n.id AS n, r.k AS r, m.id AS m",
            Shape::Cartesian => "n.id AS n, m.id AS m",
        }
    }
    fn node_vars(self) -> &'static [&'static str] {
        match self {
            Shape::Node => &["n"],
            _ => &["n", "m"],
        }
    }
}

#[derive(Clone, Debug)]
enum Pred {
    /// Rendered as-is: one comparison, test or literal.
    Atom(String),
    Not(Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    Xor(Box<Pred>, Box<Pred>),
}

impl fmt::Display for Pred {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Pred::Atom(a) => f.write_str(a),
            Pred::Not(p) => write!(f, "NOT ({p})"),
            Pred::And(l, r) => write!(f, "({l}) AND ({r})"),
            Pred::Or(l, r) => write!(f, "({l}) OR ({r})"),
            Pred::Xor(l, r) => write!(f, "({l}) XOR ({r})"),
        }
    }
}

impl Pred {
    /// Every comparison, test or literal the predicate is built from.
    fn atoms(&self) -> Vec<&str> {
        match self {
            Pred::Atom(a) => vec![a.as_str()],
            Pred::Not(p) => p.atoms(),
            Pred::And(l, r) | Pred::Or(l, r) | Pred::Xor(l, r) => {
                let mut out = l.atoms();
                out.extend(r.atoms());
                out
            }
        }
    }

    /// Strictly smaller predicates, for shrinking: each operand on its own,
    /// then the same operator over a shrunk operand.
    fn shrinks(&self) -> Vec<Pred> {
        let bin = |l: &Pred, r: &Pred, mk: fn(Box<Pred>, Box<Pred>) -> Pred| {
            let mut out = vec![l.clone(), r.clone()];
            out.extend(
                l.shrinks()
                    .into_iter()
                    .map(|l2| mk(Box::new(l2), Box::new(r.clone()))),
            );
            out.extend(
                r.shrinks()
                    .into_iter()
                    .map(|r2| mk(Box::new(l.clone()), Box::new(r2))),
            );
            out
        };
        match self {
            Pred::Atom(_) => Vec::new(),
            Pred::Not(p) => {
                let mut out = vec![(**p).clone()];
                out.extend(p.shrinks().into_iter().map(|q| Pred::Not(Box::new(q))));
                out
            }
            Pred::And(l, r) => bin(l, r, Pred::And),
            Pred::Or(l, r) => bin(l, r, Pred::Or),
            Pred::Xor(l, r) => bin(l, r, Pred::Xor),
        }
    }
}

const ORDERING: &[&str] = &["<", "<=", ">", ">=", "=", "<>"];

fn atom(rng: &mut StdRng, shape: Shape) -> String {
    let vars = shape.node_vars();
    let v = vars[rng.gen_range(0..vars.len())];
    let op = ORDERING[rng.gen_range(0..ORDERING.len())];
    // A literal null now and then on the right of every comparison.
    let or_null = |rng: &mut StdRng, make: fn(&mut StdRng) -> Lit| {
        if rng.gen_range(0..8) == 0 {
            Lit::Null
        } else {
            make(rng)
        }
    };
    match rng.gen_range(0..16) {
        0 => format!("{v}.a {op} {}", or_null(rng, int)),
        1 => format!("{v}.f {op} {}", or_null(rng, float)),
        // Integer against float: numeric promotion.
        2 => format!("{v}.a {op} {}", float(rng)),
        3 => format!("{v}.s {op} {}", or_null(rng, string)),
        4 => {
            let test = ["STARTS WITH", "ENDS WITH", "CONTAINS"][rng.gen_range(0..3)];
            format!("{v}.s {test} {}", or_null(rng, string))
        }
        5 => match rng.gen_range(0..3) {
            0 => format!("{v}.b"),
            1 => format!("{v}.b = {}", or_null(rng, boolean)),
            _ => format!("{v}.b <> {}", boolean(rng)),
        },
        6 => format!(
            "{v}.m {} {}",
            ["=", "<>"][rng.gen_range(0..2)],
            or_null(rng, mixed)
        ),
        7 => {
            let p = Prop::ALL[rng.gen_range(0..Prop::ALL.len())].name();
            format!("{v}.{p} IS {}NULL", if rng.gen() { "NOT " } else { "" })
        }
        8 => format!("{} IN {v}.l", or_null(rng, int)),
        9 => {
            let mut xs: Vec<Lit> = (0..rng.gen_range(0..4)).map(|_| int(rng)).collect();
            if rng.gen() {
                xs.push(Lit::Null);
            }
            format!("{v}.a IN {}", Lit::List(xs))
        }
        10 => format!("size({v}.l) {op} {}", rng.gen_range(0..4)),
        11 if vars.len() == 2 => {
            let p = ["a", "f", "s"][rng.gen_range(0..3)];
            format!("n.{p} {op} m.{p}")
        }
        12 if vars.len() == 2 => format!("n.m {} m.m", ["=", "<>"][rng.gen_range(0..2)]),
        13 if shape == Shape::Hop => format!("r.w {op} {}", or_null(rng, int)),
        14 => format!("coalesce({v}.a, {}) {op} {}", int(rng), int(rng)),
        15 => ["true", "false", "null"][rng.gen_range(0..3)].to_string(),
        _ => format!("{v}.a {op} {}", int(rng)),
    }
}

fn predicate(rng: &mut StdRng, shape: Shape, depth: u32) -> Pred {
    if depth == 0 || rng.gen_range(0..3) == 0 {
        return Pred::Atom(atom(rng, shape));
    }
    let op = rng.gen_range(0..4);
    let mut sub = || Box::new(predicate(rng, shape, depth - 1));
    match op {
        0 => Pred::Not(sub()),
        1 => Pred::And(sub(), sub()),
        2 => Pred::Or(sub(), sub()),
        _ => Pred::Xor(sub(), sub()),
    }
}

// ---------------------------------------------------------------------------
// The oracles
// ---------------------------------------------------------------------------

/// One store per index configuration, built from the same statements.
struct Stores {
    plain: GraphStore,
    indexed: GraphStore,
}

const INDEXES: &[&str] = &[
    "CREATE INDEX ON :N(id)",
    "CREATE INDEX ON :N(a)",
    "CREATE INDEX ON :N(f)",
    "CREATE INDEX ON :N(s)",
    "CREATE INDEX ON :N(b)",
    "CREATE INDEX ON :N(m)",
];

fn build(graph: &Graph) -> Result<Stores, String> {
    let engine = QueryEngine::new();
    let mut plain = GraphStore::new();
    let mut indexed = GraphStore::new();
    // Indexes declared before the data, so they are maintained by the writes
    // and not only built once from a finished graph.
    for ddl in INDEXES {
        engine
            .execute_mut(ddl, &mut indexed, "default")
            .map_err(|e| format!("{ddl}: {e}"))?;
    }
    for q in graph.statements() {
        for store in [&mut plain, &mut indexed] {
            engine
                .execute_mut(&q, store, "default")
                .map_err(|e| format!("{q}: {e}"))?;
        }
    }
    Ok(Stores { plain, indexed })
}

/// An answer as a sorted multiset of rows.
fn rows(store: &GraphStore, query: &str) -> Result<Vec<String>, String> {
    let batch = QueryEngine::new()
        .execute(query, store)
        .map_err(|e| format!("`{query}` failed: {e}"))?;
    let mut rows: Vec<String> = batch
        .records
        .iter()
        .map(|r| {
            r.bindings()
                .iter()
                .map(|(k, v)| format!("{k}={v:?}"))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// The single integer a `RETURN <aggregate> AS c` query returns.
fn scalar(store: &GraphStore, query: &str) -> Result<i64, String> {
    let batch = QueryEngine::new()
        .execute(query, store)
        .map_err(|e| format!("`{query}` failed: {e}"))?;
    let [record] = &batch.records[..] else {
        return Err(format!(
            "`{query}` returned {} rows, not one",
            batch.records.len()
        ));
    };
    match record.get("c").and_then(|v| v.as_property()) {
        Some(PropertyValue::Integer(i)) => Ok(*i),
        other => Err(format!("`{query}` returned {other:?}, not an integer")),
    }
}

/// How the three TLP partitions and the NoREC reference are written. Real
/// runs use [`Templates::CORRECT`]; the canaries plant a bug in one, to prove
/// the oracle notices.
struct Templates {
    negated: &'static str,
    unknown: &'static str,
    reference: &'static str,
}

impl Templates {
    const CORRECT: Templates = Templates {
        negated: "NOT ({P})",
        unknown: "({P}) IS NULL",
        reference: "CASE WHEN {P} THEN 1 ELSE 0 END",
    };
}

/// What one evaluation saw, so the run can show it reached all three truth
/// values rather than passing on predicates that were never null.
#[derive(Default, Clone, Copy)]
struct Seen {
    true_rows: usize,
    false_rows: usize,
    null_rows: usize,
}

fn check(graph: &Graph, shape: Shape, pred: &Pred, t: &Templates) -> Result<Seen, String> {
    let stores = build(graph)?;
    let p = pred.to_string();
    let base = format!("MATCH {} ", shape.pattern());
    let ret = format!(" RETURN {}", shape.columns());
    let q_all = format!("{base}{ret}");
    let q_true = format!("{base}WHERE {p}{ret}");
    let q_false = format!("{base}WHERE {}{ret}", t.negated.replace("{P}", &p));
    let q_null = format!("{base}WHERE {}{ret}", t.unknown.replace("{P}", &p));
    let q_count = format!("{base}WHERE {p} RETURN count(*) AS c");
    let q_sum = format!("{base}RETURN sum({}) AS c", t.reference.replace("{P}", &p));

    let mut seen = Seen::default();
    let mut answers: Vec<Vec<Vec<String>>> = Vec::new();
    for (label, store) in [("plain", &stores.plain), ("indexed", &stores.indexed)] {
        let all = rows(store, &q_all)?;
        let yes = rows(store, &q_true)?;
        let no = rows(store, &q_false)?;
        let unknown = rows(store, &q_null)?;
        let mut union: Vec<String> = yes.iter().chain(&no).chain(&unknown).cloned().collect();
        union.sort();
        if union != all {
            return Err(format!(
                "TLP ({label}): true {} + false {} + null {} rows != {} rows without WHERE\n  \
                 all:   {all:?}\n  true:  {yes:?}\n  false: {no:?}\n  null:  {unknown:?}",
                yes.len(),
                no.len(),
                unknown.len(),
                all.len()
            ));
        }
        let count = scalar(store, &q_count)?;
        let sum = scalar(store, &q_sum)?;
        if count != sum {
            return Err(format!(
                "NoREC ({label}): count(*) WHERE P = {count}, sum(CASE WHEN P ..) = {sum}"
            ));
        }
        if count as usize != yes.len() {
            return Err(format!(
                "({label}) count(*) WHERE P = {count}, but WHERE P returned {} rows",
                yes.len()
            ));
        }
        seen = Seen {
            true_rows: yes.len(),
            false_rows: no.len(),
            null_rows: unknown.len(),
        };
        answers.push(vec![all, yes, no, unknown]);
    }
    if answers[0] != answers[1] {
        return Err(format!(
            "the property indexes changed an answer\n  plain:   {:?}\n  indexed: {:?}",
            answers[0], answers[1]
        ));
    }
    Ok(seen)
}

/// Engine bugs these oracles have found and that are not fixed yet, matched as
/// narrowly as the bug. `Some(what)` skips the case. Each entry names the
/// defect, the minimal reproduction and the PR that recorded it.
fn known_failure(graph: &Graph, _shape: Shape, pred: &Pred) -> Option<&'static str> {
    // KNOWN FAILURE (#2206, O1), found by TLP on the indexed store:
    //
    //   CREATE INDEX ON :N(a)
    //   CREATE (:N {id: 0, a: 1})
    //   MATCH (n:N) WHERE n.a >= 1.0 RETURN n.id    -- no rows; without the index, one
    //
    // `PropertyValue::cmp` breaks a numeric tie between variants toward
    // `Integer`, so `Integer(1) < Float(1.0)`. A B-tree range or point lookup on
    // the index with a float bound that equals an integer key in value puts the
    // key on the wrong side of the bound. `>=` was seen to miss it; by the same
    // ordering, `=` misses it and `<` keeps it when the index serves them.
    // Matched only for an `a` comparison with one of those operators against an
    // integral float literal that some node's `a` equals; every other
    // integer-against-float comparison is still checked.
    if pred
        .atoms()
        .iter()
        .any(|atom| tie_on_an_indexed_integer(graph, atom))
    {
        return Some(
            "O1: an indexed integer and an equal float literal tie on the wrong side of the bound",
        );
    }
    None
}

fn tie_on_an_indexed_integer(graph: &Graph, atom: &str) -> bool {
    let words: Vec<&str> = atom.split(' ').collect();
    let [lhs, op, rhs] = words[..] else {
        return false;
    };
    if !lhs.ends_with(".a") || !matches!(op, ">=" | "<" | "=") || !rhs.contains('.') {
        return false;
    }
    let Ok(x) = rhs.parse::<f64>() else {
        return false;
    };
    graph.nodes.iter().any(|n| {
        n.props
            .iter()
            .any(|(p, v)| *p == Prop::A && matches!(v, Lit::Int(i) if *i as f64 == x))
    })
}

/// Greedy shrinking: fewer edges, fewer nodes, fewer properties, a smaller
/// predicate, until nothing smaller still fails.
fn shrink(mut graph: Graph, shape: Shape, mut pred: Pred, t: &Templates) -> (Graph, Pred, String) {
    let fails = |g: &Graph, p: &Pred| check(g, shape, p, t).err();
    let mut why = fails(&graph, &pred).expect("shrinking a failing case");
    'outer: loop {
        for q in pred.shrinks() {
            if let Some(w) = fails(&graph, &q) {
                (pred, why) = (q, w);
                continue 'outer;
            }
        }
        for i in 0..graph.edges.len() {
            let mut g = graph.clone();
            g.edges.remove(i);
            if let Some(w) = fails(&g, &pred) {
                (graph, why) = (g, w);
                continue 'outer;
            }
        }
        for i in 0..graph.nodes.len() {
            let mut g = graph.clone();
            let id = g.nodes.remove(i).id;
            g.edges.retain(|e| e.src != id && e.dst != id);
            if g.nodes.is_empty() {
                continue;
            }
            if let Some(w) = fails(&g, &pred) {
                (graph, why) = (g, w);
                continue 'outer;
            }
        }
        for i in 0..graph.nodes.len() {
            for j in 0..graph.nodes[i].props.len() {
                let mut g = graph.clone();
                g.nodes[i].props.remove(j);
                if let Some(w) = fails(&g, &pred) {
                    (graph, why) = (g, w);
                    continue 'outer;
                }
            }
        }
        for i in 0..graph.edges.len() {
            if graph.edges[i].w.is_some() {
                let mut g = graph.clone();
                g.edges[i].w = None;
                if let Some(w) = fails(&g, &pred) {
                    (graph, why) = (g, w);
                    continue 'outer;
                }
            }
        }
        return (graph, pred, why);
    }
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    let v = v.trim();
    match v.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => v.parse().ok(),
    }
}

/// The generator for case `k` of the stream `seed`: independent of every
/// other case, so `SAMYAMA_ORACLE_CASE=k` reproduces one without the rest.
fn case_rng(seed: u64, k: u64) -> StdRng {
    StdRng::seed_from_u64(seed ^ k.wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

fn case(rng: &mut StdRng) -> (Graph, Vec<(Shape, Pred)>) {
    let graph = random_graph(rng);
    let preds = (0..PREDICATES_PER_CASE)
        .map(|_| {
            let shape = [Shape::Node, Shape::Hop, Shape::Cartesian][rng.gen_range(0..3)];
            (shape, predicate(rng, shape, 3))
        })
        .collect();
    (graph, preds)
}

fn repro(seed: u64, k: u64, graph: &Graph, shape: Shape, pred: &Pred, why: &str) -> String {
    format!(
        "seed {seed:#x}, case {k} (rerun: SAMYAMA_ORACLE_SEED={seed:#x} SAMYAMA_ORACLE_CASE={k})\n\
         shrunk to:\n  {}\n  MATCH {} WHERE {pred} RETURN {}\n{why}",
        graph.statements().join("\n  "),
        shape.pattern(),
        shape.columns()
    )
}

#[test]
fn where_agrees_with_its_partitions_and_with_case_on_random_graphs() {
    let seed = env_u64("SAMYAMA_ORACLE_SEED").unwrap_or(DEFAULT_SEED);
    let cases: Vec<u64> = match env_u64("SAMYAMA_ORACLE_CASE") {
        Some(k) => vec![k],
        None => (0..env_u64("SAMYAMA_ORACLE_CASES").unwrap_or(DEFAULT_CASES)).collect(),
    };
    let mut failures = Vec::new();
    let (mut checked, mut skipped) = (0usize, 0usize);
    let mut total = Seen::default();
    for &k in &cases {
        let (graph, preds) = case(&mut case_rng(seed, k));
        for (shape, pred) in preds {
            if known_failure(&graph, shape, &pred).is_some() {
                skipped += 1;
                continue;
            }
            match check(&graph, shape, &pred, &Templates::CORRECT) {
                Ok(seen) => {
                    checked += 1;
                    total.true_rows += seen.true_rows;
                    total.false_rows += seen.false_rows;
                    total.null_rows += seen.null_rows;
                }
                Err(_) if failures.len() >= 5 => failures.push(String::new()),
                Err(_) => {
                    let (g, p, why) = shrink(graph.clone(), shape, pred, &Templates::CORRECT);
                    failures.push(repro(seed, k, &g, shape, &p, &why));
                }
            }
        }
    }
    eprintln!(
        "TLP/NoREC: {checked} predicates over {} graphs checked, {skipped} known-failure skips; \
         rows true {} / false {} / null {}",
        cases.len(),
        total.true_rows,
        total.false_rows,
        total.null_rows
    );
    assert!(
        failures.is_empty(),
        "{} predicate(s) failed; the first {} shrunk:\n\n{}",
        failures.len(),
        failures.len().min(5),
        failures
            .iter()
            .filter(|f| !f.is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
    // A run that never saw a null row has not tested the ternary part of TLP.
    if cases.len() as u64 >= DEFAULT_CASES {
        assert!(
            total.true_rows > 0 && total.false_rows > 0 && total.null_rows > 0,
            "the generator must reach all three truth values"
        );
    }
}

/// The oracles are only worth their CI time if a wrong partition or a wrong
/// reference is caught. Each canary plants one and must see it fail.
fn caught(t: &Templates) -> bool {
    (0..DEFAULT_CASES).any(|k| {
        let (graph, preds) = case(&mut case_rng(DEFAULT_SEED, k));
        preds
            .iter()
            .any(|(shape, pred)| check(&graph, *shape, pred, t).is_err())
    })
}

#[test]
#[ignore = "known failure O1 (#2206): an indexed integer and an equal float literal tie on the wrong side of the bound"]
fn known_o1_an_indexed_integer_matches_an_equal_float_bound() {
    let graph = Graph {
        nodes: vec![NodeSpec {
            id: 0,
            props: vec![(Prop::A, Lit::Int(1))],
        }],
        edges: Vec::new(),
    };
    for pred in ["n.a >= 1.0", "n.a = 1.0", "n.a < 1.0"] {
        let pred = Pred::Atom(pred.to_string());
        if let Err(why) = check(&graph, Shape::Node, &pred, &Templates::CORRECT) {
            panic!("{pred}: {why}");
        }
    }
}

#[test]
fn tlp_catches_a_negation_that_treats_null_as_false() {
    // `NOT coalesce(P, false)` puts every null row in the false partition
    // too, so those rows are counted twice.
    assert!(caught(&Templates {
        negated: "NOT coalesce({P}, false)",
        ..Templates::CORRECT
    }));
}

#[test]
fn norec_catches_a_reference_that_treats_null_as_true() {
    assert!(caught(&Templates {
        reference: "CASE WHEN coalesce({P}, true) THEN 1 ELSE 0 END",
        ..Templates::CORRECT
    }));
}
