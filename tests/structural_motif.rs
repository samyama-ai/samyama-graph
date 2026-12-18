//! `algo.structural.motif` from Cypher (#2037 part 4): placements of a small
//! pattern of positioned nodes, by the distances between them.
//!
//! Every answer here is checked against a brute-force search over all
//! placements, written in the test, and again after turning and moving the
//! whole structure: only distances are compared, so the matches must not
//! change (SE(3) invariance).

use std::collections::{BTreeSet, HashMap};

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::QueryEngine;

fn run(s: &mut GraphStore, q: &str) {
    QueryEngine::new().execute_mut(q, s, "default").unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// One row: the placed node ids and the pattern's distances.
type Row = (Vec<i64>, Vec<f64>);

fn motif(s: &GraphStore, config: &str) -> Result<Vec<Row>, String> {
    let q = format!("CALL algo.structural.motif({config}) YIELD nodes, distances RETURN nodes, distances");
    let batch = QueryEngine::new().execute(&q, s).map_err(|e| e.to_string())?;
    let list = |v: Option<&PropertyValue>| match v {
        Some(PropertyValue::Array(a)) => a.clone(),
        other => panic!("not a list: {other:?}"),
    };
    Ok(batch
        .records
        .iter()
        .map(|r| {
            let get = |k: &str| r.get(k).and_then(|v| v.as_property()).cloned();
            let nodes = list(get("nodes").as_ref()).iter().map(|x| x.as_integer().unwrap()).collect();
            let distances = list(get("distances").as_ref()).iter().map(|x| x.as_float().unwrap()).collect();
            (nodes, distances)
        })
        .collect())
}

/// xorshift: the same numbers on every run and platform.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % 1_000_000) as f64 / 1_000_000.0
    }
}

const NAMES: [&str; 4] = ["HIS", "ASP", "SER", "GLY"];

/// `n` residues scattered in a `side`-unit box, named round-robin from
/// [`NAMES`], each joined by `BOND` to the next.
fn residues(n: usize, side: f64, seed: u64) -> (Vec<&'static str>, Vec<[f64; 3]>) {
    let mut rng = Rng(seed);
    let names = (0..n).map(|i| NAMES[i % NAMES.len()]).collect();
    let pos = (0..n).map(|_| [rng.next() * side, rng.next() * side, rng.next() * side]).collect();
    (names, pos)
}

/// A store of those residues under structure `pdb`; node `i` is residue `i`.
fn protein(names: &[&str], pos: &[[f64; 3]]) -> (GraphStore, Vec<NodeId>) {
    let mut s = GraphStore::new();
    let ids: Vec<NodeId> = names
        .iter()
        .zip(pos)
        .map(|(name, p)| {
            let id = s.create_node("Residue");
            s.set_node_property("default", id, "name", *name).unwrap();
            for (k, v) in ["x", "y", "z"].iter().zip(p) {
                s.set_node_property("default", id, *k, *v).unwrap();
            }
            id
        })
        .collect();
    for w in ids.windows(2) {
        s.create_edge(w[0], w[1], "BOND").unwrap();
    }
    run(&mut s, "CREATE STRUCTURE INDEX pdb ON :Residue(x, y, z) METRIC euclidean");
    (s, ids)
}

fn dist(a: [f64; 3], b: [f64; 3]) -> f64 {
    (0..3).map(|i| (a[i] - b[i]).powi(2)).sum::<f64>().sqrt()
}

/// A rotation (from a unit quaternion) and a translation, applied to `p`.
fn turn_and_move(pos: &[[f64; 3]], seed: u64) -> Vec<[f64; 3]> {
    let mut rng = Rng(seed);
    let mut q = [rng.next() - 0.5, rng.next() - 0.5, rng.next() - 0.5, rng.next() - 0.5];
    let norm = q.iter().map(|x| x * x).sum::<f64>().sqrt();
    q.iter_mut().for_each(|x| *x /= norm);
    let [w, x, y, z] = q;
    let r = [
        [1.0 - 2.0 * (y * y + z * z), 2.0 * (x * y - w * z), 2.0 * (x * z + w * y)],
        [2.0 * (x * y + w * z), 1.0 - 2.0 * (x * x + z * z), 2.0 * (y * z - w * x)],
        [2.0 * (x * z - w * y), 2.0 * (y * z + w * x), 1.0 - 2.0 * (x * x + y * y)],
    ];
    let t = [137.0, -42.5, 9.25];
    pos.iter()
        .map(|p| {
            let mut o = [0.0; 3];
            for i in 0..3 {
                o[i] = (0..3).map(|j| r[i][j] * p[j]).sum::<f64>() + t[i];
            }
            o
        })
        .collect()
}

/// The catalytic-triad pattern: HIS-ASP and HIS-SER within 4 to 7 units,
/// ASP-SER within 5 to 9.
const TRIAD: &str = "nodes: [{label: 'Residue', name: 'HIS'}, {name: 'ASP'}, {name: 'SER'}], \
                     distances: [[0, 1, 4.0, 7.0], [0, 2, 4.0, 7.0], [1, 2, 5.0, 9.0]]";
const TRIAD_NAMES: [&str; 3] = ["HIS", "ASP", "SER"];
const TRIAD_BOUNDS: [(usize, usize, f64, f64); 3] = [(0, 1, 4.0, 7.0), (0, 2, 4.0, 7.0), (1, 2, 5.0, 9.0)];

/// Every placement of the triad, by trying all of them.
fn brute_force(names: &[&str], pos: &[[f64; 3]], bonded: Option<(usize, usize)>) -> BTreeSet<Vec<usize>> {
    let of = |want: &str| -> Vec<usize> { (0..names.len()).filter(|&i| names[i] == want).collect() };
    let mut out = BTreeSet::new();
    for &a in &of(TRIAD_NAMES[0]) {
        for &b in &of(TRIAD_NAMES[1]) {
            for &c in &of(TRIAD_NAMES[2]) {
                let m = [a, b, c];
                let fits = TRIAD_BOUNDS.iter().all(|&(i, j, lo, hi)| {
                    let d = dist(pos[m[i]], pos[m[j]]);
                    d >= lo && d <= hi
                });
                // Residues are bonded to their sequence neighbours only.
                let joined = bonded.is_none_or(|(i, j)| m[i].abs_diff(m[j]) == 1);
                if fits && joined {
                    out.insert(m.to_vec());
                }
            }
        }
    }
    out
}

fn as_residues(rows: &[Row], ids: &[NodeId]) -> BTreeSet<Vec<usize>> {
    let at: HashMap<i64, usize> = ids.iter().enumerate().map(|(i, id)| (id.as_u64() as i64, i)).collect();
    rows.iter().map(|(n, _)| n.iter().map(|id| at[id]).collect()).collect()
}

#[test]
fn every_triad_the_brute_force_finds_and_no_other() {
    let (names, pos) = residues(240, 30.0, 7);
    let (s, ids) = protein(&names, &pos);
    let rows = motif(&s, &format!("{{{TRIAD}}}")).unwrap();
    let expected = brute_force(&names, &pos, None);
    assert!(expected.len() >= 20, "the fixture should hold many triads, has {}", expected.len());
    assert_eq!(as_residues(&rows, &ids), expected);
    assert_eq!(rows.len(), expected.len(), "a placement was returned twice");
    // Each row's distances are those of its placement, in pattern order.
    for (nodes, distances) in &rows {
        let at: Vec<usize> = nodes.iter().map(|id| ids.iter().position(|x| x.as_u64() as i64 == *id).unwrap()).collect();
        for (k, &(i, j, lo, hi)) in TRIAD_BOUNDS.iter().enumerate() {
            let d = dist(pos[at[i]], pos[at[j]]);
            assert!((distances[k] - d).abs() < 1e-9, "{distances:?} vs {d}");
            assert!(d >= lo && d <= hi);
        }
    }
}

#[test]
fn turning_and_moving_the_structure_changes_no_match() {
    let (names, pos) = residues(240, 30.0, 11);
    let (s, ids) = protein(&names, &pos);
    let before = motif(&s, &format!("{{{TRIAD}}}")).unwrap();
    for seed in [3, 5, 99] {
        let moved = turn_and_move(&pos, seed);
        assert!(dist(moved[0], pos[0]) > 1.0, "the structure did move");
        let (s2, ids2) = protein(&names, &moved);
        let after = motif(&s2, &format!("{{{TRIAD}}}")).unwrap();
        assert_eq!(as_residues(&after, &ids2), as_residues(&before, &ids), "seed {seed}");
        let d = |rows: &[Row]| -> Vec<Vec<f64>> { rows.iter().map(|r| r.1.clone()).collect() };
        for (x, y) in d(&before).iter().flatten().zip(d(&after).iter().flatten()) {
            assert!((x - y).abs() < 1e-9, "seed {seed}: {x} vs {y}");
        }
    }
}

#[test]
fn an_edge_in_the_pattern_keeps_only_placements_a_relationship_joins() {
    let (names, pos) = residues(240, 30.0, 7);
    let (s, ids) = protein(&names, &pos);
    let all = brute_force(&names, &pos, None);
    let bonded = brute_force(&names, &pos, Some((0, 1)));
    assert!(bonded.len() < all.len(), "the edge should narrow the fixture's matches");
    for edges in ["[[0, 1]]", "[[1, 0, 'BOND']]"] {
        let rows = motif(&s, &format!("{{{TRIAD}, edges: {edges}}}")).unwrap();
        assert_eq!(as_residues(&rows, &ids), bonded, "{edges}");
    }
    let none = motif(&s, &format!("{{{TRIAD}, edges: [[0, 1, 'NO_SUCH']]}}")).unwrap();
    assert!(none.is_empty(), "{none:?}");
}

#[test]
fn limit_caps_the_rows_and_the_same_call_gives_the_same_rows() {
    let (names, pos) = residues(240, 30.0, 7);
    let (s, _) = protein(&names, &pos);
    let all = motif(&s, &format!("{{{TRIAD}}}")).unwrap();
    let five = motif(&s, &format!("{{{TRIAD}, limit: 5}}")).unwrap();
    assert_eq!(five.len(), 5);
    assert_eq!(five[..], all[..5], "the first five of the full answer");
    assert_eq!(motif(&s, &format!("{{{TRIAD}}}")).unwrap(), all, "the same order on every call");
}

#[test]
fn the_bounds_prune_the_search_instead_of_filtering_every_placement() {
    // 3,000 residues of one name: 3,000^3 = 2.7e10 ordered triples, far past
    // the 10M placements the search may test. Tight bounds must keep it to
    // the few residues near each one.
    let mut rng = Rng(5);
    let pos: Vec<[f64; 3]> = (0..3000).map(|_| [rng.next() * 30.0, rng.next() * 30.0, rng.next() * 30.0]).collect();
    let names = vec!["GLY"; pos.len()];
    let (s, ids) = protein(&names, &pos);
    let q = "{nodes: ['Residue', 'Residue', 'Residue'], distances: [[0, 1, 0.0, 1.5], [1, 2, 0.0, 1.5], [0, 2, 0.0, 1.5]], limit: 1000000}";
    let rows = motif(&s, q).unwrap();
    let mut expected = BTreeSet::new();
    for a in 0..pos.len() {
        for b in 0..pos.len() {
            if a == b || dist(pos[a], pos[b]) > 1.5 {
                continue;
            }
            for c in 0..pos.len() {
                if c != a && c != b && dist(pos[a], pos[c]) <= 1.5 && dist(pos[b], pos[c]) <= 1.5 {
                    expected.insert(vec![a, b, c]);
                }
            }
        }
    }
    assert!(!expected.is_empty());
    assert_eq!(as_residues(&rows, &ids), expected);
}

#[test]
fn on_map_positions_distances_are_metres() {
    let mut s = GraphStore::new();
    // Three towers: 0-1 about 500 m apart, 1-2 about 5 km.
    for (lat, lon) in [(12.0, 77.0), (12.0045, 77.0), (12.0495, 77.0)] {
        let id = s.create_node("Tower");
        s.set_node_property("default", id, "lat", lat).unwrap();
        s.set_node_property("default", id, "lon", lon).unwrap();
    }
    run(&mut s, "CREATE STRUCTURE INDEX towers ON :Tower(lat, lon)");
    let near = motif(&s, "{nodes: ['Tower', 'Tower'], distances: [[0, 1, 400, 600]]}").unwrap();
    assert_eq!(near.len(), 2, "the 500 m pair, in both orders: {near:?}");
    assert!((near[0].1[0] - 500.4).abs() < 1.0, "not metres: {near:?}");
    let far = motif(&s, "{nodes: ['Tower', 'Tower'], distances: [[0, 1, 4900, 5100]]}").unwrap();
    assert_eq!(far.len(), 2, "{far:?}");
}

#[test]
fn a_node_without_a_position_is_never_placed() {
    let (names, pos) = residues(40, 10.0, 7);
    let (mut s, _) = protein(&names, &pos);
    run(&mut s, "CREATE (:Residue {name: 'HIS'})");
    let all = motif(&s, "{nodes: ['Residue', 'Residue'], distances: [[0, 1, 0.0, 100.0]], limit: 100000}").unwrap();
    assert_eq!(all.len(), 40 * 39, "every ordered pair of the 40 positioned residues");
}

#[test]
fn bad_patterns_are_refused_with_the_reason() {
    let (names, pos) = residues(20, 10.0, 7);
    let (s, _) = protein(&names, &pos);
    for (config, says) in [
        ("{distances: [[0, 1, 1.0, 2.0]]}", "give `nodes`"),
        ("{nodes: ['Residue', 'Residue']}", "give `distances`"),
        ("{nodes: ['Residue'], distances: []}", "2 to 8 entries"),
        ("{nodes: ['R','R','R','R','R','R','R','R','R'], distances: [[0, 1, 1.0, 2.0]]}", "2 to 8 entries"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 2, 1.0, 2.0]]}", "has only 2"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 0, 1.0, 2.0]]}", "to itself"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 3.0, 2.0]]}", "min <= max"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, -1.0, 2.0]]}", "min <= max"),
        ("{nodes: ['Residue', 'Residue', 'Residue'], distances: [[0, 1, 1.0, 2.0]]}", "node 2 has no distance"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 1.0]]}", "[a, b, min, max]"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 'near', 2.0]]}", "must be a number"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 1.0, 2.0]], edges: [[0]]}", "[a, b] or [a, b, 'TYPE']"),
        ("{nodes: [7, 'Residue'], distances: [[0, 1, 1.0, 2.0]]}", "a label or a map"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 1.0, 2.0]], limit: 0}", "positive integer"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 1.0, 2.0]], radius: 3}", "radius"),
        ("{nodes: ['Residue', 'Residue'], distances: [[0, 1, 1.0, 2.0]], structure: 'nope'}", "no structure named"),
    ] {
        let e = motif(&s, config).expect_err(config);
        assert!(e.contains(says), "{config}: {e}");
    }
}

#[test]
fn a_pattern_whose_nodes_match_nothing_has_no_rows() {
    let (names, pos) = residues(20, 10.0, 7);
    let (s, _) = protein(&names, &pos);
    let rows = motif(&s, "{nodes: [{name: 'TRP'}, 'Residue'], distances: [[0, 1, 0.0, 50.0]]}").unwrap();
    assert!(rows.is_empty());
}
