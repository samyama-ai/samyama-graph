//! Pathfinding algorithms
//!
//! BFS and Dijkstra. Counted towards ALGO-01 (algorithms callable from Cypher).

use super::common::{GraphView, NodeId};
use std::collections::{HashMap, BinaryHeap};

use crate::frontier::{self, Direction, Visit};
use std::cmp::Ordering;

/// Result of a pathfinding algorithm
#[derive(Debug, Clone)]
pub struct PathResult {
    pub source: NodeId,
    pub target: NodeId,
    pub path: Vec<NodeId>,
    pub cost: f64,
}

/// Breadth-First Search (Unweighted Shortest Path, directed outgoing edges)
pub fn bfs(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
) -> Option<PathResult> {
    bfs_with_direction(view, source, target, false)
}

/// Breadth-First Search with configurable direction (`undirected = true` walks
/// both outgoing and incoming edges, #53).
pub fn bfs_with_direction(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
    undirected: bool,
) -> Option<PathResult> {
    let source_idx = *view.node_to_index.get(&source)?;
    let target_idx = *view.node_to_index.get(&target)?;
    let path_of = |path: Vec<NodeId>| PathResult { source, target, cost: (path.len() - 1) as f64, path };
    if source_idx == target_idx {
        return Some(path_of(vec![source]));
    }

    let dir = Direction::undirected_if(undirected);

    // Each node's parent is the node that reached it first; the walk stops
    // the moment the target is reached.
    let mut parent = vec![usize::MAX; view.node_count];
    let mut bfs = frontier::Bfs::new(view.node_count);
    let found = bfs.walk(&[source_idx], |u, _| frontier::neighbours(view, u, dir), |e| {
        if e.discovered {
            parent[e.to] = e.from;
        }
        if e.discovered && e.to == target_idx {
            Visit::Stop
        } else {
            Visit::Continue
        }
    });
    if !found {
        return None;
    }
    let mut path = vec![view.index_to_node[target_idx]];
    let mut at = target_idx;
    while at != source_idx {
        at = parent[at];
        path.push(view.index_to_node[at]);
    }
    path.reverse();
    Some(path_of(path))
}

/// State for Dijkstra priority queue
#[derive(Copy, Clone, PartialEq)]
struct State {
    cost: f64,
    node_idx: usize,
}

impl Eq for State {}

impl Ord for State {
    fn cmp(&self, other: &Self) -> Ordering {
        // Compare costs reversed for min-heap
        other.cost.partial_cmp(&self.cost).unwrap_or(Ordering::Equal)
    }
}

impl PartialOrd for State {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Dijkstra's Algorithm (Weighted Shortest Path)
///
/// Uses edge weights from GraphView if available, otherwise assumes 1.0.
///
/// **A negative weight is skipped, not rejected.** Dijkstra is only correct on
/// non-negative weights, and this drops such an edge and carries on — so the
/// path returned is the shortest path in a graph without those edges, with
/// nothing in the result to say so. The Cypher surfaces refuse a negative
/// weight and name `algo.bellmanFord`, which handles them and detects a
/// negative cycle; a caller reaching this function directly is now refused
/// too, rather than getting the skip (samyama-graph#1303).
/// A graph carried a negative weight into an algorithm that cannot take one.
///
/// Dijkstra and A* are correct only on non-negative weights. Skipping the
/// offending edge is not a repair: it answers about a *different* graph -- the
/// one without those edges -- and nothing in the result says so. A refusal is
/// an answer; a silently different graph is not (samyama-graph#1303).
#[derive(Debug, Clone, PartialEq)]
pub struct NegativeWeight {
    /// The first negative weight found, for the message.
    pub weight: f64,
}

impl std::fmt::Display for NegativeWeight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "edge weight {} is negative; dijkstra and aStar are correct only on \
             non-negative weights. Use bellmanFord, which handles them and detects \
             a negative cycle reachable from the source",
            self.weight
        )
    }
}

impl std::error::Error for NegativeWeight {}

pub fn dijkstra(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
) -> Result<Option<PathResult>, NegativeWeight> {
    dijkstra_with_direction(view, source, target, false)
}

/// Dijkstra's Algorithm with configurable direction (`undirected = true` allows
/// traversing stored edges in both directions with their stored weights, #53).
pub fn dijkstra_with_direction(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
    undirected: bool,
) -> Result<Option<PathResult>, NegativeWeight> {
    // One scan of the weight array per call, not a test per edge: "can this
    // algorithm run on this graph" is a question about the graph, and asking
    // it per edge is how the old code ended up dropping edges one at a time.
    //
    // `Ok(None)` stays "no path exists". That is a different fact from "this
    // algorithm cannot answer", and it now has a different shape.
    if let Some(w) = view.first_negative_weight() {
        return Err(NegativeWeight { weight: w });
    }
    Ok(dijkstra_non_negative(view, source, target, undirected))
}

fn dijkstra_non_negative(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
    undirected: bool,
) -> Option<PathResult> {
    let source_idx = *view.node_to_index.get(&source)?;
    let target_idx = *view.node_to_index.get(&target)?;

    // When undirected, collect reverse `(source_idx, weight)` pairs once from
    // `out_targets` / `weights` so incoming edges carry their exact weights.
    let reverse_edges: Option<Vec<Vec<(usize, f64)>>> = if undirected {
        let mut rev = vec![Vec::new(); view.node_count];
        for u in 0..view.node_count {
            let succs = view.successors(u);
            let ws = view.weights(u);
            for (i, &v) in succs.iter().enumerate() {
                let w = ws.map_or(1.0, |slice| slice[i]);
                rev[v].push((u, w));
            }
        }
        Some(rev)
    } else {
        None
    };

    let mut dist = HashMap::new();
    let mut parent = HashMap::new();
    let mut heap = BinaryHeap::new();

    dist.insert(source_idx, 0.0);
    heap.push(State { cost: 0.0, node_idx: source_idx });

    while let Some(State { cost, node_idx }) = heap.pop() {
        if node_idx == target_idx {
            // Reconstruct path
            let mut path = Vec::new();
            let mut curr = Some(target_idx);
            while let Some(idx) = curr {
                path.push(view.index_to_node[idx]);
                curr = parent.get(&idx).cloned().flatten();
            }
            path.reverse();
            return Some(PathResult {
                source,
                target,
                path,
                cost,
            });
        }

        if cost > *dist.get(&node_idx).unwrap_or(&f64::INFINITY) {
            continue;
        }

        let edges = view.successors(node_idx);
        let weights = view.weights(node_idx);

        for (i, &next_idx) in edges.iter().enumerate() {
            let weight = if let Some(w) = weights {
                w[i]
            } else {
                1.0
            };

            if weight < 0.0 { continue; }

            let next_cost = cost + weight;

            if next_cost < *dist.get(&next_idx).unwrap_or(&f64::INFINITY) {
                dist.insert(next_idx, next_cost);
                parent.insert(next_idx, Some(node_idx));
                heap.push(State { cost: next_cost, node_idx: next_idx });
            }
        }

        if let Some(ref rev) = reverse_edges {
            for &(prev_idx, weight) in &rev[node_idx] {
                if weight < 0.0 { continue; }
                let next_cost = cost + weight;
                if next_cost < *dist.get(&prev_idx).unwrap_or(&f64::INFINITY) {
                    dist.insert(prev_idx, next_cost);
                    parent.insert(prev_idx, Some(node_idx));
                    heap.push(State { cost: next_cost, node_idx: prev_idx });
                }
            }
        }
    }

    None
}

/// BFS that returns ALL shortest paths between source and target
pub fn bfs_all_shortest_paths(
    view: &GraphView,
    source: NodeId,
    target: NodeId,
) -> Vec<PathResult> {
    let source_idx = match view.node_to_index.get(&source) {
        Some(&idx) => idx,
        None => return vec![],
    };
    let target_idx = match view.node_to_index.get(&target) {
        Some(&idx) => idx,
        None => return vec![],
    };

    if source_idx == target_idx {
        return vec![PathResult {
            source,
            target,
            path: vec![source],
            cost: 0.0,
        }];
    }

    // Every parent at the shortest distance. Nodes at or beyond the target's
    // distance are not expanded: nothing past it can be on a shortest path.
    let mut parents: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut distance: HashMap<usize, usize> = HashMap::new();
    let target_distance: std::cell::Cell<Option<usize>> = std::cell::Cell::new(None);
    let mut bfs = frontier::Bfs::new(view.node_count);
    bfs.walk(
        &[source_idx],
        |u, depth| {
            let expand = target_distance.get().is_none_or(|td| depth < td);
            frontier::neighbours(view, u, Direction::Out).filter(move |_| expand)
        },
        |e| {
            if e.discovered {
                parents.insert(e.to, vec![e.from]);
                if e.to == target_idx {
                    target_distance.set(Some(e.to_depth));
                }
            } else if e.is_shortest() {
                // Same distance: another parent.
                parents.entry(e.to).or_default().push(e.from);
            }
            Visit::Continue
        },
    );
    for &v in bfs.reached() {
        distance.insert(v, bfs.depth(v).expect("a reached node has a depth"));
    }

    // If target not reached, return empty
    if !distance.contains_key(&target_idx) {
        return vec![];
    }

    // Reconstruct all paths from target back to source
    let mut all_paths = Vec::new();
    let mut stack: Vec<(usize, Vec<usize>)> = vec![(target_idx, vec![target_idx])];

    while let Some((node, partial_path)) = stack.pop() {
        if node == source_idx {
            let mut path: Vec<NodeId> = partial_path.iter()
                .rev()
                .map(|&idx| view.index_to_node[idx])
                .collect();
            all_paths.push(PathResult {
                source,
                target,
                cost: (path.len() - 1) as f64,
                path,
            });
            continue;
        }

        if let Some(parent_list) = parents.get(&node) {
            for &parent in parent_list {
                let mut new_path = partial_path.clone();
                new_path.push(parent);
                stack.push((parent, new_path));
            }
        }
    }

    all_paths
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use crate::common::GraphView;

    #[test]
    fn test_bfs() {
        // 1->2->3
        let index_to_node = vec![1, 2, 3];
        let mut node_to_index = HashMap::new();
        node_to_index.insert(1, 0);
        node_to_index.insert(2, 1);
        node_to_index.insert(3, 2);

        let mut outgoing = vec![vec![]; 3];
        outgoing[0].push(1);
        outgoing[1].push(2);

        let view = GraphView::from_adjacency_list(
            3,
            index_to_node,
            node_to_index,
            outgoing,
            vec![vec![]; 3],
            None,
        );

        let result = bfs(&view, 1, 3).unwrap();
        assert_eq!(result.path, vec![1, 2, 3]);
        assert_eq!(result.cost, 2.0);
    }

    #[test]
    fn test_dijkstra() {
        // 1->2 (10.0), 2->3 (5.0), 1->3 (50.0)
        let index_to_node = vec![1, 2, 3];
        let mut node_to_index = HashMap::new();
        node_to_index.insert(1, 0);
        node_to_index.insert(2, 1);
        node_to_index.insert(3, 2);

        let mut outgoing = vec![vec![]; 3];
        let mut weights = vec![vec![]; 3];

        outgoing[0].push(1); weights[0].push(10.0);
        outgoing[0].push(2); weights[0].push(50.0); // Direct 1->3
        outgoing[1].push(2); weights[1].push(5.0);

        let view = GraphView::from_adjacency_list(
            3,
            index_to_node,
            node_to_index,
            outgoing,
            vec![vec![]; 3],
            Some(weights),
        );

        let result = dijkstra(&view, 1, 3).expect("no negative weights").unwrap();
        assert_eq!(result.path, vec![1, 2, 3]);
        assert_eq!(result.cost, 15.0);
    }

    #[test]
    fn test_bfs_all_shortest_paths() {
        // Diamond: 1->2, 1->3, 2->4, 3->4
        let index_to_node = vec![1, 2, 3, 4];
        let mut node_to_index = HashMap::new();
        node_to_index.insert(1, 0);
        node_to_index.insert(2, 1);
        node_to_index.insert(3, 2);
        node_to_index.insert(4, 3);

        let mut outgoing = vec![vec![]; 4];
        outgoing[0] = vec![1, 2]; // 1->2, 1->3
        outgoing[1] = vec![3];    // 2->4
        outgoing[2] = vec![3];    // 3->4

        let view = GraphView::from_adjacency_list(
            4,
            index_to_node,
            node_to_index,
            outgoing,
            vec![vec![]; 4],
            None,
        );

        let results = bfs_all_shortest_paths(&view, 1, 4);
        assert_eq!(results.len(), 2, "Should find 2 shortest paths in diamond graph");
        for r in &results {
            assert_eq!(r.cost, 2.0);
            assert_eq!(r.path.len(), 3);
            assert_eq!(r.path[0], 1);
            assert_eq!(r.path[2], 4);
        }
    }

    #[test]
    fn test_bfs_all_shortest_paths_no_path() {
        let index_to_node = vec![1, 2];
        let mut node_to_index = HashMap::new();
        node_to_index.insert(1, 0);
        node_to_index.insert(2, 1);

        let view = GraphView::from_adjacency_list(
            2,
            index_to_node,
            node_to_index,
            vec![vec![], vec![]],
            vec![vec![], vec![]],
            None,
        );

        let results = bfs_all_shortest_paths(&view, 1, 2);
        assert!(results.is_empty());
    }
}