//! Structure-aware path algorithms: graphs whose nodes have positions (#2037).
//!
//! A `STRUCTURE INDEX` (or an auto-detected convention) says that a label's
//! nodes sit in a space -- 3D coordinates, or latitude and longitude. Two
//! questions use that space as well as the relationships:
//!
//! * [`astar`]: the shortest path between two nodes, guided by the straight
//!   line to the target. The same answer as an unguided search, from fewer
//!   expanded nodes; both counts are reported, so the saving is measured, not
//!   claimed.
//! * [`stress`]: pairs that are close in space but far apart in the graph --
//!   the stretch of the shortest path through the graph against the straight
//!   line. A protein folding contact, a missing fiber link, a detour.
//! * [`motif`]: every placement of a small pattern -- nodes, the distances
//!   between them, and optionally relationships -- in the graph's space. Only
//!   distances are compared, so a match does not depend on how the structure
//!   is turned or moved (SE(3)-invariant): a catalytic triad found in one
//!   protein is found in any other, whatever its orientation.
//!
//! **Both walk only nodes with a position under the structure.** The guide is
//! a lower bound only where every step has a length; a node with no position
//! could be a shortcut the bound cannot see, and the path would no longer be
//! guaranteed shortest. So a relationship is walkable when both its ends are
//! positioned, and answers are about that subgraph.
//!
//! Distances are the structure's own: Euclidean in its units for 3D, the
//! great-circle distance in metres (with elevation) for geographic positions.
//! Hierarchy and space-time structures have no such distance and are refused.

use std::collections::{HashMap, HashSet};

use samyama_graph_algorithms::{
    guided_shortest_path, spatial_louvain, GraphView, SpatialCommunities,
};

use crate::graph::{EdgeType, GraphStore, Label, NodeId, PropertyValue};
use crate::index::point::EARTH_RADIUS_M;
use crate::index::structure::{ManifoldSpec, SgiIndex, StructuralConvention};

/// What [`astar`] minimises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathCost {
    /// Fewest relationships. Guided by the straight-line distance divided by
    /// the longest relationship: no relationship covers more, so no path can
    /// take fewer hops than that.
    Hops,
    /// Shortest total length, each relationship as long as the straight line
    /// between its ends. Guided by the straight-line distance to the target.
    Length,
}

impl PathCost {
    pub const NAMES: [&'static str; 2] = ["hops", "length"];

    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "hops" => Some(Self::Hops),
            "length" => Some(Self::Length),
            _ => None,
        }
    }
}

/// The most close pairs [`stress`] will examine. Each costs a path search; a
/// radius that finds more than this is almost always a radius in the wrong
/// unit.
pub const MAX_STRESS_PAIRS: usize = 100_000;

/// A structure with a distance, and the positions of its nodes.
pub struct Structure {
    pub convention: StructuralConvention,
    sgi: SgiIndex,
}

impl Structure {
    /// The structure named `name`, or the only one with a distance when no
    /// name is given.
    pub fn resolve(store: &GraphStore, name: Option<&str>) -> Result<Self, String> {
        let all = store.structure_registry.effective_conventions(store);
        let measurable = |c: &&StructuralConvention| {
            matches!(
                c.manifold,
                ManifoldSpec::Euclidean3d { .. } | ManifoldSpec::GeoSpherical { .. }
            )
        };
        let convention = match name {
            Some(n) => {
                let c = all.iter().find(|c| c.name == n).ok_or_else(|| {
                    let names: Vec<&str> = all.iter().map(|c| c.name.as_str()).collect();
                    format!(
                        "no structure named `{n}`; this graph has: {}",
                        list_or_none(&names)
                    )
                })?;
                if !measurable(&c) {
                    return Err(format!(
                        "structure `{n}` is a {} structure, which has no distance; these \
                         algorithms need 3D or geographic positions",
                        kind(c)
                    ));
                }
                c.clone()
            }
            None => {
                let usable: Vec<&StructuralConvention> = all.iter().filter(measurable).collect();
                match usable.as_slice() {
                    [one] => (*one).clone(),
                    [] => {
                        return Err(
                            "this graph has no 3D or geographic structure; declare one with \
                                    CREATE STRUCTURE INDEX name ON :Label(x, y, z)"
                                .to_string(),
                        )
                    }
                    many => {
                        let names: Vec<&str> = many.iter().map(|c| c.name.as_str()).collect();
                        return Err(format!(
                            "this graph has several structures; name one with `structure`: {}",
                            names.join(", ")
                        ));
                    }
                }
            }
        };
        let sgi = SgiIndex::build(store, convention.clone());
        Ok(Self { convention, sgi })
    }

    /// Straight-line distance between two positioned nodes.
    pub fn distance(&self, a: NodeId, b: NodeId) -> Option<f64> {
        self.sgi.manifold_distance(a, b)
    }

    /// Every positioned node and a point in a space where straight-line
    /// distance never exceeds the structure's distance -- the coordinates
    /// themselves in 3D, Earth-centred metres for geographic positions (a
    /// chord is never longer than its arc). Used to find close pairs.
    fn spatial_points(&self) -> Vec<(NodeId, [f64; 3])> {
        let geo = matches!(self.convention.manifold, ManifoldSpec::GeoSpherical { .. });
        self.sgi
            .points
            .iter()
            .map(|p| {
                if !geo {
                    return (p.node_id, p.coords);
                }
                let [lon, lat, alt] = p.coords;
                let (lat, lon) = (lat.to_radians(), lon.to_radians());
                let r = EARTH_RADIUS_M + alt;
                (
                    p.node_id,
                    [
                        r * lat.cos() * lon.cos(),
                        r * lat.cos() * lon.sin(),
                        r * lat.sin(),
                    ],
                )
            })
            .collect()
    }

    /// The radius the structure was declared with, if any.
    pub fn contact_radius(&self) -> Option<f64> {
        match &self.convention.manifold {
            ManifoldSpec::Euclidean3d { contact_radius, .. } => *contact_radius,
            ManifoldSpec::GeoSpherical {
                contact_radius_m, ..
            } => *contact_radius_m,
            _ => None,
        }
    }
}

fn list_or_none(names: &[&str]) -> String {
    if names.is_empty() {
        "none".to_string()
    } else {
        names.join(", ")
    }
}

fn kind(c: &StructuralConvention) -> &'static str {
    match c.manifold {
        ManifoldSpec::Euclidean3d { .. } => "3D",
        ManifoldSpec::GeoSpherical { .. } => "geographic",
        ManifoldSpec::HierarchyPoset { .. } => "hierarchy",
        ManifoldSpec::CausalSpacetime { .. } => "space-time",
        ManifoldSpec::Spatiotemporal4d { .. } => "4D spatiotemporal",
    }
}

/// Node ids of a view, by dense index.
fn id_at(view: &GraphView, i: usize) -> NodeId {
    NodeId::new(view.index_to_node[i])
}

/// The answer of [`astar`].
#[derive(Debug, Clone, PartialEq)]
pub struct GuidedRoute {
    pub path: Vec<NodeId>,
    pub hops: usize,
    /// Total straight-line length of the path's relationships.
    pub length: f64,
    /// Straight-line distance from source to target.
    pub direct: f64,
    /// `length / direct`; `None` when source and target coincide.
    pub stretch: Option<f64>,
    /// Nodes the guided search expanded.
    pub expanded: usize,
    /// Nodes the same search expanded with no guide.
    pub expanded_unguided: usize,
}

/// The shortest path from `source` to `target` by `cost`, over the
/// positioned nodes of `view`, or `Ok(None)` when none joins them.
pub fn astar(
    structure: &Structure,
    view: &GraphView,
    source: NodeId,
    target: NodeId,
    cost: PathCost,
    undirected: bool,
) -> Result<Option<GuidedRoute>, String> {
    let index = |id: NodeId, which: &str| -> Result<usize, String> {
        let i = view
            .node_to_index
            .get(&id.as_u64())
            .copied()
            .ok_or_else(|| {
                format!(
                    "the {which} node {} is not in the graph searched",
                    id.as_u64()
                )
            })?;
        structure.distance(id, id).ok_or_else(|| {
            format!(
                "the {which} node {} has no position under structure `{}`",
                id.as_u64(),
                structure.convention.name
            )
        })?;
        Ok(i)
    };
    let (s, t) = (index(source, "source")?, index(target, "target")?);
    let length = |u: usize, w: usize| structure.distance(id_at(view, u), id_at(view, w));
    let to_target = |w: usize| structure.distance(id_at(view, w), target).unwrap_or(0.0);
    let route = match cost {
        PathCost::Length => {
            let guided = guided_shortest_path(view, s, t, undirected, length, to_target);
            let blind = guided_shortest_path(view, s, t, undirected, length, |_| 0.0);
            guided.zip(blind)
        }
        PathCost::Hops => {
            let hop = |u: usize, w: usize| length(u, w).map(|_| 1.0);
            let longest = (0..view.node_count)
                .flat_map(|u| view.successors(u).iter().map(move |&w| (u, w)))
                .filter_map(|(u, w)| length(u, w))
                .fold(0.0, f64::max);
            let bound = |w: usize| {
                if longest > 0.0 {
                    to_target(w) / longest
                } else {
                    0.0
                }
            };
            let guided = guided_shortest_path(view, s, t, undirected, hop, bound);
            let blind = guided_shortest_path(view, s, t, undirected, hop, |_| 0.0);
            guided.zip(blind)
        }
    };
    let Some((found, blind)) = route else {
        return Ok(None);
    };
    let direct = structure.distance(source, target).unwrap_or(0.0);
    let length: f64 = found
        .path
        .windows(2)
        .filter_map(|p| length(p[0], p[1]))
        .sum();
    Ok(Some(GuidedRoute {
        hops: found.path.len() - 1,
        path: found.path.iter().map(|&i| id_at(view, i)).collect(),
        length,
        direct,
        stretch: (direct > 0.0).then(|| length / direct),
        expanded: found.expanded,
        expanded_unguided: blind.expanded,
    }))
}

/// Two nodes close in space, and how far apart the graph keeps them.
#[derive(Debug, Clone, PartialEq)]
pub struct StressPair {
    /// The smaller node id first.
    pub a: NodeId,
    pub b: NodeId,
    /// Straight-line distance.
    pub distance: f64,
    /// Length of the shortest path through the graph; `None` when none joins
    /// them.
    pub path_length: Option<f64>,
    /// Relationships on that path.
    pub hops: Option<usize>,
    /// `path_length / distance`, at least 1; `None` when unreachable.
    pub stretch: Option<f64>,
}

/// Every pair of positioned nodes within `radius` of each other that no
/// relationship joins directly, with the stretch of the shortest path
/// between them; unreachable pairs first, then the highest stretch.
///
/// Read undirected: closeness in space is symmetric, and a path either way
/// counts. Coincident nodes are skipped -- the straight line has no length
/// to divide by.
pub fn stress(
    structure: &Structure,
    view: &GraphView,
    radius: f64,
) -> Result<Vec<StressPair>, String> {
    if !(radius > 0.0 && radius.is_finite()) {
        return Err(format!(
            "`radius` must be a positive distance, got {radius}"
        ));
    }
    let points: Vec<(NodeId, [f64; 3])> = structure
        .spatial_points()
        .into_iter()
        .filter(|(id, _)| view.node_to_index.contains_key(&id.as_u64()))
        .collect();
    let cell = |p: [f64; 3]| -> [i64; 3] { p.map(|c| (c / radius).floor() as i64) };
    let mut grid: HashMap<[i64; 3], Vec<usize>> = HashMap::new();
    for (i, &(_, p)) in points.iter().enumerate() {
        grid.entry(cell(p)).or_default().push(i);
    }
    let joined: HashSet<(usize, usize)> = (0..view.node_count)
        .flat_map(|u| {
            view.successors(u)
                .iter()
                .map(move |&w| (u.min(w), u.max(w)))
        })
        .collect();

    let mut close = Vec::new();
    for (i, &(a, pa)) in points.iter().enumerate() {
        let [cx, cy, cz] = cell(pa);
        for dx in -1..=1 {
            for dy in -1..=1 {
                for dz in -1..=1 {
                    let Some(bucket) = grid.get(&[cx + dx, cy + dy, cz + dz]) else {
                        continue;
                    };
                    for &j in bucket.iter().filter(|&&j| j > i) {
                        let b = points[j].0;
                        let Some(d) = structure.distance(a, b) else {
                            continue;
                        };
                        let (ia, ib) = (
                            view.node_to_index[&a.as_u64()],
                            view.node_to_index[&b.as_u64()],
                        );
                        if d > 0.0 && d <= radius && !joined.contains(&(ia.min(ib), ia.max(ib))) {
                            close.push((a.min(b), a.max(b), d));
                            if close.len() > MAX_STRESS_PAIRS {
                                return Err(format!(
                                    "more than {MAX_STRESS_PAIRS} pairs lie within {radius} of each \
                                     other; use a smaller `radius` (in the structure's units: \
                                     metres for geographic positions)"
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    let length = |u: usize, w: usize| structure.distance(id_at(view, u), id_at(view, w));
    let mut out: Vec<StressPair> = close
        .into_iter()
        .map(|(a, b, distance)| {
            let (s, t) = (
                view.node_to_index[&a.as_u64()],
                view.node_to_index[&b.as_u64()],
            );
            let to_b = |w: usize| structure.distance(id_at(view, w), b).unwrap_or(0.0);
            let found = guided_shortest_path(view, s, t, true, length, to_b);
            StressPair {
                a,
                b,
                distance,
                path_length: found.as_ref().map(|f| f.cost),
                hops: found.as_ref().map(|f| f.path.len() - 1),
                stretch: found.map(|f| f.cost / distance),
            }
        })
        .collect();
    out.sort_by(|x, y| {
        let rank = |p: &StressPair| p.stretch.unwrap_or(f64::INFINITY);
        rank(y)
            .total_cmp(&rank(x))
            .then(x.a.cmp(&y.a))
            .then(x.b.cmp(&y.b))
    });
    Ok(out)
}

/// `view` cut down to its positioned nodes, in the same order, with the node
/// id of each new index. Relationships to an unpositioned node are dropped
/// with it.
fn positioned_subview(structure: &Structure, view: &GraphView) -> (GraphView, Vec<NodeId>) {
    let keep: Vec<usize> = (0..view.node_count)
        .filter(|&i| structure.distance(id_at(view, i), id_at(view, i)).is_some())
        .collect();
    let mut new_index = vec![usize::MAX; view.node_count];
    for (k, &i) in keep.iter().enumerate() {
        new_index[i] = k;
    }
    let n = keep.len();
    let (mut out, mut inc) = (vec![Vec::new(); n], vec![Vec::new(); n]);
    for (k, &i) in keep.iter().enumerate() {
        for &j in view.successors(i) {
            if new_index[j] != usize::MAX {
                out[k].push(new_index[j]);
                inc[new_index[j]].push(k);
            }
        }
    }
    let ids: Vec<NodeId> = keep.iter().map(|&i| id_at(view, i)).collect();
    let raw: Vec<u64> = ids.iter().map(|id| id.as_u64()).collect();
    let index = raw.iter().enumerate().map(|(k, &id)| (id, k)).collect();
    (
        GraphView::from_adjacency_list(n, raw, index, out, inc, None),
        ids,
    )
}

/// Each positioned node with its community, and the partition's spatial
/// modularity (`None` with no relationships).
pub type SpatialGrouping = (Vec<(NodeId, usize)>, Option<f64>);

/// Communities of the positioned nodes of `view` against the spatial null
/// model (`samyama_graph_algorithms::spatial_louvain`): groups more
/// connected than their distances explain. Returns each node with its
/// community, and the partition's spatial modularity.
pub fn spatial_communities(
    structure: &Structure,
    view: &GraphView,
    bins: usize,
) -> Result<SpatialGrouping, String> {
    let (sub, ids) = positioned_subview(structure, view);
    let distance = |i: usize, j: usize| structure.distance(ids[i], ids[j]).unwrap_or(0.0);
    let SpatialCommunities {
        community,
        modularity,
        ..
    } = spatial_louvain(&sub, distance, bins).map_err(|e| e.to_string())?;
    Ok((ids.into_iter().zip(community).collect(), modularity))
}


/// The most nodes a [`motif`] pattern may have. A match is a placement of
/// every node, so the work grows with the candidates' product; past a handful
/// a pattern is a subgraph, not a motif.
pub const MAX_MOTIF_NODES: usize = 8;

/// The most candidate placements [`motif`] will test before refusing the
/// pattern as too loose. Distance bounds normally keep the search to a few
/// candidates per step; this stops a pattern whose bounds do not.
pub const MAX_MOTIF_STEPS: usize = 10_000_000;

/// One node of a [`motif`] pattern: a label, property values, or both.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MotifNode {
    pub label: Option<String>,
    pub properties: Vec<(String, PropertyValue)>,
}

/// `nodes[a]` and `nodes[b]` lie between `min` and `max` apart, inclusive.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MotifDistance {
    pub a: usize,
    pub b: usize,
    pub min: f64,
    pub max: f64,
}

/// A relationship, either way and of `edge_type` when given, joins
/// `nodes[a]` and `nodes[b]`.
#[derive(Debug, Clone, PartialEq)]
pub struct MotifEdge {
    pub a: usize,
    pub b: usize,
    pub edge_type: Option<String>,
}

/// A pattern for [`motif`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MotifPattern {
    pub nodes: Vec<MotifNode>,
    pub distances: Vec<MotifDistance>,
    pub edges: Vec<MotifEdge>,
}

/// One placement of a pattern.
#[derive(Debug, Clone, PartialEq)]
pub struct MotifMatch {
    /// The node placed at each pattern node, in pattern order.
    pub nodes: Vec<NodeId>,
    /// The distance of each of the pattern's `distances`, in its order.
    pub distances: Vec<f64>,
}

impl MotifPattern {
    /// Refuse a pattern that cannot be searched: no nodes or too many, an
    /// index out of range, a bound that is not a distance, or a node no
    /// distance ties to the others (it could be anywhere, so every
    /// combination would be a match).
    fn check(&self) -> Result<(), String> {
        let n = self.nodes.len();
        if !(2..=MAX_MOTIF_NODES).contains(&n) {
            return Err(format!(
                "`nodes` must have 2 to {MAX_MOTIF_NODES} entries, got {n}"
            ));
        }
        let in_range = |i: usize, what: &str| -> Result<(), String> {
            if i < n {
                Ok(())
            } else {
                Err(format!(
                    "{what} names node {i}, but `nodes` has only {n} (numbered from 0)"
                ))
            }
        };
        for d in &self.distances {
            in_range(d.a, "a distance")?;
            in_range(d.b, "a distance")?;
            if d.a == d.b {
                return Err(format!("a distance joins node {} to itself", d.a));
            }
            if !(d.min.is_finite() && d.max.is_finite() && d.min >= 0.0 && d.min <= d.max && d.max > 0.0) {
                return Err(format!(
                    "the distance between nodes {} and {} must be 0 <= min <= max with max > 0, \
                     got [{}, {}]",
                    d.a, d.b, d.min, d.max
                ));
            }
        }
        for e in &self.edges {
            in_range(e.a, "an edge")?;
            in_range(e.b, "an edge")?;
            if e.a == e.b {
                return Err(format!("an edge joins node {} to itself", e.a));
            }
        }
        // Connected through distances: from node 0, every node is reached.
        let mut seen = vec![false; n];
        let mut stack = vec![0];
        seen[0] = true;
        while let Some(u) = stack.pop() {
            for d in &self.distances {
                for (x, y) in [(d.a, d.b), (d.b, d.a)] {
                    if x == u && !seen[y] {
                        seen[y] = true;
                        stack.push(y);
                    }
                }
            }
        }
        if let Some(loose) = seen.iter().position(|s| !s) {
            return Err(format!(
                "node {loose} has no distance tying it to the others; give every node a \
                 distance to at least one other, or every combination would match"
            ));
        }
        Ok(())
    }
}

/// Whether the positioned node `id` fits `want`.
fn fits(store: &GraphStore, id: NodeId, want: &MotifNode) -> bool {
    let Some(node) = store.node_materialized(id) else {
        return false;
    };
    if let Some(l) = &want.label {
        if !node.has_label(&Label::new(l)) {
            return false;
        }
    }
    want.properties
        .iter()
        .all(|(k, v)| node.get_property(k) == Some(v))
}

/// Every placement of `pattern` among the positioned nodes of `structure`,
/// in a fixed order, at most `limit` of them; and whether the search stopped
/// at `limit` with more to find.
///
/// The pattern's nodes are placed one at a time. The first goes on each of
/// its candidates; each later one is looked for only within its tightest
/// distance bound of a node already placed, on a grid of the positions, so
/// the bounds prune the search rather than filter its output. Different
/// pattern nodes always get different graph nodes. Two pattern nodes that ask
/// for the same thing give each match in both orders: a match is a placement,
/// and the two placements are different answers.
pub fn motif(
    structure: &Structure,
    store: &GraphStore,
    pattern: &MotifPattern,
    limit: usize,
) -> Result<(Vec<MotifMatch>, bool), String> {
    pattern.check()?;
    let n = pattern.nodes.len();
    let points: HashMap<NodeId, [f64; 3]> = structure.spatial_points().into_iter().collect();
    let mut ordered_ids: Vec<NodeId> = points.keys().copied().collect();
    ordered_ids.sort();
    let candidates: Vec<HashSet<NodeId>> = pattern
        .nodes
        .iter()
        .map(|want| ordered_ids.iter().copied().filter(|&id| fits(store, id, want)).collect())
        .collect();
    if candidates.iter().any(HashSet::is_empty) {
        return Ok((Vec::new(), false));
    }

    // Placement order: the node with fewest candidates first, then always a
    // node tied by a distance to one already placed, fewest candidates first.
    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    let first = (0..n).min_by_key(|&i| (candidates[i].len(), i)).expect("n >= 2");
    order.push(first);
    placed[first] = true;
    while order.len() < n {
        let next = (0..n)
            .filter(|&i| !placed[i])
            .filter(|&i| {
                pattern.distances.iter().any(|d| {
                    (d.a == i && placed[d.b]) || (d.b == i && placed[d.a])
                })
            })
            .min_by_key(|&i| (candidates[i].len(), i))
            .expect("checked: connected through distances");
        order.push(next);
        placed[next] = true;
    }

    // A grid as fine as the tightest bound; a looser bound reads more cells.
    // Straight lines between grid points are never longer than the
    // structure's distance (`spatial_points`), so no match is missed; each
    // candidate is then measured exactly.
    let cell_size = pattern
        .distances
        .iter()
        .map(|d| d.max)
        .fold(f64::INFINITY, f64::min);
    let cell = |p: [f64; 3]| -> [i64; 3] { p.map(|c| (c / cell_size).floor() as i64) };
    let mut grid: HashMap<[i64; 3], Vec<NodeId>> = HashMap::new();
    for &id in &ordered_ids {
        grid.entry(cell(points[&id])).or_default().push(id);
    }

    let edge_types: Vec<Option<EdgeType>> = pattern
        .edges
        .iter()
        .map(|e| e.edge_type.as_deref().map(EdgeType::new))
        .collect();
    let joined = |a: NodeId, b: NodeId, ty: &Option<EdgeType>| {
        !store.edges_between(a, b, ty.as_ref()).is_empty()
            || !store.edges_between(b, a, ty.as_ref()).is_empty()
    };

    let mut search = Search {
        structure,
        pattern,
        order: &order,
        candidates: &candidates,
        points: &points,
        grid: &grid,
        cell_size,
        edge_types: &edge_types,
        joined: &joined,
        placement: vec![None; n],
        found: Vec::new(),
        limit,
        steps: 0,
        more: false,
    };
    search.place(0)?;
    let more = search.more;
    Ok((search.found, more))
}

struct Search<'a, J: Fn(NodeId, NodeId, &Option<EdgeType>) -> bool> {
    structure: &'a Structure,
    pattern: &'a MotifPattern,
    order: &'a [usize],
    candidates: &'a [HashSet<NodeId>],
    points: &'a HashMap<NodeId, [f64; 3]>,
    grid: &'a HashMap<[i64; 3], Vec<NodeId>>,
    cell_size: f64,
    edge_types: &'a [Option<EdgeType>],
    joined: &'a J,
    placement: Vec<Option<NodeId>>,
    found: Vec<MotifMatch>,
    limit: usize,
    steps: usize,
    more: bool,
}

impl<J: Fn(NodeId, NodeId, &Option<EdgeType>) -> bool> Search<'_, J> {
    /// Place `order[depth..]`; `Ok(true)` once the search should stop.
    fn place(&mut self, depth: usize) -> Result<bool, String> {
        if depth == self.order.len() {
            if self.found.len() == self.limit {
                self.more = true;
                return Ok(true);
            }
            let nodes: Vec<NodeId> = self.placement.iter().map(|p| p.expect("all placed")).collect();
            let distances = self
                .pattern
                .distances
                .iter()
                .map(|d| self.structure.distance(nodes[d.a], nodes[d.b]).unwrap_or(f64::NAN))
                .collect();
            self.found.push(MotifMatch { nodes, distances });
            return Ok(false);
        }
        let slot = self.order[depth];
        for id in self.options(slot) {
            self.steps += 1;
            if self.steps > MAX_MOTIF_STEPS {
                return Err(format!(
                    "the pattern is too loose: more than {MAX_MOTIF_STEPS} placements tested; \
                     tighten its distances or narrow its nodes"
                ));
            }
            if self.placement.contains(&Some(id)) || !self.consistent(slot, id) {
                continue;
            }
            self.placement[slot] = Some(id);
            let stop = self.place(depth + 1)?;
            self.placement[slot] = None;
            if stop {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Candidates for `slot`, in node id order: all of them for the first
    /// node placed, else those near a placed node by the tightest bound
    /// between them.
    fn options(&self, slot: usize) -> Vec<NodeId> {
        let anchor = self
            .pattern
            .distances
            .iter()
            .filter_map(|d| {
                let other = if d.a == slot { d.b } else if d.b == slot { d.a } else { return None };
                self.placement[other].map(|id| (id, d.max))
            })
            .min_by(|x, y| x.1.total_cmp(&y.1));
        let mut out: Vec<NodeId> = match anchor {
            None => self.candidates[slot].iter().copied().collect(),
            Some((near, max)) => {
                let p = self.points[&near];
                let reach = (max / self.cell_size).ceil() as i64;
                let [cx, cy, cz] = p.map(|c| (c / self.cell_size).floor() as i64);
                let mut v = Vec::new();
                for dx in -reach..=reach {
                    for dy in -reach..=reach {
                        for dz in -reach..=reach {
                            if let Some(bucket) = self.grid.get(&[cx + dx, cy + dy, cz + dz]) {
                                v.extend(bucket.iter().copied().filter(|id| self.candidates[slot].contains(id)));
                            }
                        }
                    }
                }
                v
            }
        };
        out.sort();
        out
    }

    /// Whether `id` at `slot` keeps every bound and edge with the nodes
    /// already placed.
    fn consistent(&self, slot: usize, id: NodeId) -> bool {
        let other = |a: usize, b: usize| -> Option<NodeId> {
            let o = if a == slot { b } else if b == slot { a } else { return None };
            self.placement[o]
        };
        let distances_hold = self.pattern.distances.iter().all(|d| match other(d.a, d.b) {
            None => true,
            Some(placed) => self
                .structure
                .distance(id, placed)
                .is_some_and(|dist| dist >= d.min && dist <= d.max),
        });
        distances_hold
            && self.pattern.edges.iter().zip(self.edge_types).all(|(e, ty)| match other(e.a, e.b) {
                None => true,
                Some(placed) => (self.joined)(id, placed, ty),
            })
    }
}
