//! OEH — the Order-Embedded Hierarchy index (ADR-035).
//!
//! One structure that answers **subsumption** *and* **index-resident monoid roll-up** over
//! a subsumption poset, choosing its encoding from a cheap structural probe:
//!
//! - **tree → nested-set**: a DFS `[tin, tout]` interval per node. Subsumption is 2-D
//!   interval containment (two integer comparisons). The descendants of `y` are the
//!   *contiguous* rank range `[tin[y], tout[y]]`, so a roll-up is a range query — a Fenwick
//!   difference in O(log n) for SUM, a sparse-table fold in O(1) for MIN/MAX, and a
//!   subtraction of two integers for COUNT. 2 ints/node.
//! - **low-width DAG → chain decomposition**: each node gets `(chain, pos)`;
//!   `reach[v][c]` is the minimum position on chain `c` reachable from `v`. Descendants on
//!   a chain are the contiguous *suffix* from that position, and because the chains
//!   partition the node set, folding per-chain suffixes visits every descendant exactly
//!   once — **exact and double-count-free** on multi-parent DAGs.
//! - **high-width DAG → declined**: above a `max(64, 8·√n)` chain-width cap the index
//!   refuses to build and says why. A 2-hop index is the right substrate there; see the
//!   honest-scope section of ADR-035.
//!
//! The roll-up being *index-resident* — read out of the structure rather than computed by
//! an engine aggregation the index merely filters — is the property that turns O(subtree)
//! into O(log n), and is what distinguishes this from an index-assisted hierarchy index.

use std::collections::{BTreeMap, HashMap};
use serde::{Deserialize, Serialize};

use crate::graph::types::NodeId;

use super::monoid::{Fenwick, RollupOp, RollupValue, SegmentTree};
use super::poset::{HierarchyError, HierarchyResult, Poset};

/// Server-computed structural and visual analytic cues for one node in an `OEH` hierarchy
/// (`#2035`).
///
/// Turns `OehIndex`'s internal order embedding (`NestedSet` `[tin, tout]` intervals or
/// `Chain` `(chain_id, pos)` fibers) and index-resident roll-up tables into deterministic
/// 3D Cone-Tree coordinates (`x, y, z`), non-WebGL 2.5D Isometric projection coordinates
/// (`iso_x, iso_y, depth_norm, opacity`), and 1D `[tin_norm, tout_norm]` containment
/// intervals for Sunburst / Icicle lenses — with zero client-side force simulation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HierarchyNodeCue {
    /// Graph `NodeId`.
    pub id: u64,
    /// Primary parent `NodeId` in the poset (`None` for roots).
    pub parent_id: Option<u64>,
    /// Number of parents in the covering relation (`> 1` for poly-hierarchical DAG nodes).
    pub parent_count: usize,
    /// Topological depth from roots (`0` at roots).
    pub depth: u32,
    /// Pre-order rank (`tin`) in `NestedSet`/`NearTree` mode, or chain id in `Chain` mode.
    pub tin: u32,
    /// Subtree end rank (`tout`) in `NestedSet`/`NearTree` mode, or chain position in `Chain` mode.
    pub tout: u32,
    /// Normalized interval start in `[0.0, 1.0]` for Sunburst / Icicle rendering.
    pub tin_norm: f64,
    /// Normalized interval end in `[0.0, 1.0]` for Sunburst / Icicle rendering.
    pub tout_norm: f64,
    /// Deterministic 3D Cone-Tree / Cylinder X coordinate in `[-1.0, 1.0]`.
    pub x: f64,
    /// Deterministic 3D Cone-Tree / Cylinder Y coordinate in `[-1.0, 1.0]`.
    pub y: f64,
    /// Deterministic 3D Cone-Tree / Cylinder Z coordinate (elevation by depth).
    pub z: f64,
    /// Non-WebGL 2.5D isometric projected X coordinate.
    pub iso_x: f64,
    /// Non-WebGL 2.5D isometric projected Y coordinate.
    pub iso_y: f64,
    /// Normalized camera depth in `[0.0, 1.0]` (`0.0` = frontmost, `1.0` = backmost) for painter's-algorithm Z-sorting.
    pub depth_norm: f64,
    /// Suggested depth-fog opacity in `[0.3, 1.0]` for non-WebGL 2D canvas rendering.
    pub opacity: f64,
    /// Authoritative whole-hierarchy descendant count (including self) from `OehIndex`.
    pub descendant_count: usize,
    /// Authoritative index-resident roll-up values (`sum`, `min`, `max`, `count`).
    pub rollups: BTreeMap<String, serde_json::Value>,
}

/// Which encoding the structural probe selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// Nested-set interval labeling — trees and forests.
    NestedSet,
    /// Jagadish chain decomposition — low-width DAGs.
    Chain,
    /// Nested-set over a spanning forest, with the residual multi-parent edges kept as an
    /// exception list — for posets that are *nearly* trees.
    NearTree,
}

impl Encoding {
    /// Name as it appears in `SHOW HIERARCHY INDEXES` and `EXPLAIN`.
    pub fn name(&self) -> &'static str {
        match self {
            Encoding::NestedSet => "nested-set",
            Encoding::Chain => "chain",
            Encoding::NearTree => "near-tree",
        }
    }
}

/// The verdict of the structural probe, before any encoding work happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// Every node has at most one parent.
    Tree,
    /// Multi-parent, but few enough extra parents to carry as exceptions over a spanning
    /// forest. Cheaper and far smaller than chain decomposition when it applies.
    NearTree { exceptions: usize },
    /// Multi-parent, but chain width is within the cap.
    LowWidthDag { width: usize },
    /// Chain width exceeds the cap — defer to a 2-hop index.
    HighWidthDag { width: usize, cap: usize },
}

/// The width cap: chain-mode space is O(n·width), so capping width at ~8·√n keeps the
/// index at ~O(n^1.5). Small posets get a floor of 64 so that toy hierarchies and unit
/// tests are never declined for being small.
/// How many extra parent edges may be carried as exceptions over a spanning forest.
///
/// The test that matters is a **ratio**, not an absolute count. What distinguishes a
/// near-tree from a genuine poly-hierarchy is what fraction of the poset breaks the tree
/// property, and the two populations separate cleanly on real data:
///
/// | Poset | nodes | extra parents | share |
/// |---|---:|---:|---:|
/// | GeoNames (administrative) | 544,093 | 6,540 | **1.2%** |
/// | Gene Ontology | 38,092 | 24,135 | 63% |
/// | HPO | 19,836 | 13,979 | 70% |
///
/// So 5% admits real geography with an order of magnitude to spare while excluding
/// ontologies that are poly-hierarchical by design — those belong on chain decomposition
/// or a 2-hop index, and pretending otherwise would trade a correct decline for a slow
/// index.
///
/// An absolute ceiling caps the worst-case scan on a subsumption miss regardless of how
/// large the poset gets. An earlier version of this used `max(4096, √n)`, which had the
/// floor doing all the work and quietly swallowed Gene Ontology — the ratio is the part
/// that carries the meaning.
pub fn exception_cap_for(n: usize) -> usize {
    std::cmp::min(n / 20, 100_000)
}

pub fn width_cap_for(n: usize) -> usize {
    std::cmp::max(64, (8.0 * (n as f64).sqrt()) as usize)
}

#[derive(Debug, Clone)]
enum EncodingData {
    NestedSet {
        /// `tin[i]` = DFS pre-order rank of dense node `i`.
        tin: Vec<u32>,
        /// `tout[i]` = maximum rank in the subtree of `i`.
        tout: Vec<u32>,
        /// `inv[rank]` = dense node index at that rank.
        inv: Vec<u32>,
    },
    NearTree {
        /// Nested-set labels over the spanning forest.
        tin: Vec<u32>,
        tout: Vec<u32>,
        inv: Vec<u32>,
        /// Residual `(child, parent)` edges not in the spanning forest, sorted by
        /// `tin[child]` so the stabbing scan is cache-friendly.
        exceptions: Vec<(u32, u32)>,
    },
    Chain {
        /// `chain_of[i]` = `(chain id, position on that chain)`.
        chain_of: Vec<(u32, u32)>,
        /// The chains themselves, as dense node indices in order.
        chains: Vec<Vec<u32>>,
        /// `reach[i]` = sorted `(chain id, min reachable position)` pairs.
        reach: Vec<Vec<(u32, u32)>>,
    },
}

/// Roll-up structures for one monoid, in whichever encoding the index uses.
#[derive(Debug, Clone)]
enum RollupData {
    /// Range structure over nested-set ranks.
    Fenwick(Fenwick),
    /// Range structure over nested-set ranks for a non-invertible monoid.
    Sparse(SegmentTree),
    /// Per-chain suffix folds.
    ChainSuffix(Vec<Vec<RollupValue>>),
    /// No range structure — fold the materialized descendant set (near-tree).
    FoldSet,
}

/// The OEH index over one subsumption poset.
#[derive(Debug, Clone)]
pub struct OehIndex {
    poset: Poset,
    encoding: Encoding,
    data: EncodingData,
    /// Per-dense-index measure, as declared.
    measure: Option<Vec<Option<RollupValue>>>,
    /// Built range structures, keyed by monoid.
    rollups: HashMap<RollupOp, RollupData>,
    /// Chain width, when the chain encoding was selected.
    width: Option<usize>,
}

impl OehIndex {
    /// Run the structural probe without building anything.
    ///
    /// Cheap for the tree verdict (one pass over parent lists). For the DAG verdicts it
    /// runs the chain decomposition, which is O(n + m) — the expensive part of chain mode
    /// is the reachability fold, and that is exactly what we avoid paying before knowing
    /// whether the poset is in regime.
    pub fn probe(poset: &Poset) -> Probe {
        if poset.is_tree() {
            return Probe::Tree;
        }
        // A poset that is a tree apart from a handful of extra parent edges belongs on
        // nested-set with those edges carried aside, not on chain decomposition — whose
        // width on such a shape approaches the leaf count and is unaffordable. This is the
        // GeoNames case: 98.7% single-parent, yet declined outright before this branch
        // existed (#371).
        let extra = poset.extra_parent_count();
        if extra <= exception_cap_for(poset.n()) {
            return Probe::NearTree { exceptions: extra };
        }
        let chains = Self::decompose_chains(poset);
        let width = chains.len();
        let cap = width_cap_for(poset.n());
        if width > cap && poset.n() > 100 {
            Probe::HighWidthDag { width, cap }
        } else {
            Probe::LowWidthDag { width }
        }
    }

    /// Build the index, selecting the encoding from the probe.
    ///
    /// Returns [`HierarchyError::WidthTooHigh`] when the poset is out of regime. That is a
    /// supported outcome: the caller reports the diagnostic and the planner keeps using
    /// variable-length expansion.
    pub fn build(poset: Poset) -> HierarchyResult<Self> {
        match Self::probe(&poset) {
            Probe::Tree => Self::build_nested_set(poset),
            Probe::NearTree { .. } => Self::build_near_tree(poset),
            Probe::LowWidthDag { .. } => Self::build_chain(poset),
            Probe::HighWidthDag { width, cap } => Err(HierarchyError::WidthTooHigh {
                width,
                cap,
                nodes: poset.n(),
            }),
        }
    }

    /// Build with a forced encoding, bypassing the probe and the width cap.
    ///
    /// Used by tests and by the benchmark harness to measure the declined regime on
    /// purpose. `NestedSet` on a non-tree is rejected — that one is not a policy choice
    /// but an impossibility.
    pub fn build_forced(poset: Poset, encoding: Encoding) -> HierarchyResult<Self> {
        match encoding {
            Encoding::NestedSet if !poset.is_tree() => Err(HierarchyError::NotATree),
            Encoding::NestedSet => Self::build_nested_set(poset),
            Encoding::NearTree => Self::build_near_tree(poset),
            Encoding::Chain => Self::build_chain(poset),
        }
    }

    // ---- nested-set --------------------------------------------------------

    fn build_nested_set(poset: Poset) -> HierarchyResult<Self> {
        let n = poset.n();
        let mut tin = vec![0u32; n];
        let mut tout = vec![0u32; n];
        let mut inv = vec![0u32; n];
        let mut counter: u32 = 0;

        // Iterative DFS. NCBI Taxonomy and calendar hierarchies are deep enough that a
        // recursive walk risks a stack overflow on a default 2 MiB thread stack.
        for root in poset.roots() {
            tin[root as usize] = counter;
            inv[counter as usize] = root;
            counter += 1;
            let mut stack: Vec<(u32, usize)> = vec![(root, 0)];
            while let Some(&mut (node, ref mut next_child)) = stack.last_mut() {
                let kids = poset.children(node);
                if *next_child < kids.len() {
                    let c = kids[*next_child];
                    *next_child += 1;
                    tin[c as usize] = counter;
                    inv[counter as usize] = c;
                    counter += 1;
                    stack.push((c, 0));
                } else {
                    tout[node as usize] = counter - 1;
                    stack.pop();
                }
            }
        }

        debug_assert_eq!(counter as usize, n, "every node gets exactly one rank");
        Ok(OehIndex {
            poset,
            encoding: Encoding::NestedSet,
            data: EncodingData::NestedSet { tin, tout, inv },
            measure: None,
            rollups: HashMap::new(),
            width: None,
        })
    }

    // ---- near-tree: spanning forest + exceptions ---------------------------

    /// Nested-set over a spanning forest, with every parent edge the forest did not take
    /// kept as an explicit exception.
    ///
    /// Each node keeps its **first** parent as its forest parent; the rest become
    /// exceptions. Subsumption is then the interval test *or* a path through an exception,
    /// which keeps the common case at two integer comparisons and pays only on a miss.
    fn build_near_tree(poset: Poset) -> HierarchyResult<Self> {
        let n = poset.n();
        let mut exceptions: Vec<(u32, u32)> = Vec::new();
        // children restricted to the spanning forest, so the DFS below walks a tree
        let mut forest_children: Vec<Vec<u32>> = vec![Vec::new(); n];
        for c in 0..n as u32 {
            let parents = poset.parents(c);
            if let Some(&first) = parents.first() {
                forest_children[first as usize].push(c);
                for &p in &parents[1..] {
                    exceptions.push((c, p));
                }
            }
        }

        let mut tin = vec![0u32; n];
        let mut tout = vec![0u32; n];
        let mut inv = vec![0u32; n];
        let mut counter: u32 = 0;
        for root in (0..n as u32).filter(|&i| poset.parents(i).is_empty()) {
            tin[root as usize] = counter;
            inv[counter as usize] = root;
            counter += 1;
            let mut stack: Vec<(u32, usize)> = vec![(root, 0)];
            while let Some(&mut (node, ref mut next_child)) = stack.last_mut() {
                let kids = &forest_children[node as usize];
                if *next_child < kids.len() {
                    let c = kids[*next_child];
                    *next_child += 1;
                    tin[c as usize] = counter;
                    inv[counter as usize] = c;
                    counter += 1;
                    stack.push((c, 0));
                } else {
                    tout[node as usize] = counter - 1;
                    stack.pop();
                }
            }
        }
        debug_assert_eq!(counter as usize, n, "the spanning forest must cover every node");

        exceptions.sort_unstable_by_key(|&(c, _)| tin[c as usize]);
        Ok(OehIndex {
            poset,
            encoding: Encoding::NearTree,
            data: EncodingData::NearTree {
                tin,
                tout,
                inv,
                exceptions,
            },
            measure: None,
            rollups: HashMap::new(),
            width: None,
        })
    }

    // ---- chain decomposition ----------------------------------------------

    /// Greedy path partition in parent-before-child order.
    fn decompose_chains(poset: &Poset) -> Vec<Vec<u32>> {
        let n = poset.n();
        let mut used = vec![false; n];
        let mut chains: Vec<Vec<u32>> = Vec::new();
        for u in poset.topo_down() {
            if used[u as usize] {
                continue;
            }
            let mut chain = Vec::new();
            let mut t = Some(u);
            while let Some(v) = t {
                if used[v as usize] {
                    break;
                }
                used[v as usize] = true;
                chain.push(v);
                t = poset
                    .children(v)
                    .iter()
                    .copied()
                    .find(|&c| !used[c as usize]);
            }
            chains.push(chain);
        }
        chains
    }

    fn build_chain(poset: Poset) -> HierarchyResult<Self> {
        let n = poset.n();
        let chains = Self::decompose_chains(&poset);
        let width = chains.len();

        let mut chain_of = vec![(0u32, 0u32); n];
        for (cid, chain) in chains.iter().enumerate() {
            for (pos, &v) in chain.iter().enumerate() {
                chain_of[v as usize] = (cid as u32, pos as u32);
            }
        }

        // reach[v][c] = min position on chain c reachable from v (v included).
        // Folded children-before-parents, so a node's children are complete when it is
        // visited. This is the O(n·width) part, which is why the cap is checked first.
        let mut reach_maps: Vec<HashMap<u32, u32>> = vec![HashMap::new(); n];
        for &v in poset.topo_up() {
            let (cid, pos) = chain_of[v as usize];
            let mut acc: HashMap<u32, u32> = HashMap::new();
            acc.insert(cid, pos);
            for &c in poset.children(v) {
                for (&cc, &mp) in reach_maps[c as usize].iter() {
                    acc.entry(cc)
                        .and_modify(|e| *e = (*e).min(mp))
                        .or_insert(mp);
                }
            }
            reach_maps[v as usize] = acc;
        }

        // Compact each map into a sorted vector: smaller, cache-friendlier, and a chain
        // probe becomes a binary search over a contiguous slice.
        let reach: Vec<Vec<(u32, u32)>> = reach_maps
            .into_iter()
            .map(|m| {
                let mut v: Vec<(u32, u32)> = m.into_iter().collect();
                v.sort_unstable_by_key(|&(c, _)| c);
                v
            })
            .collect();

        Ok(OehIndex {
            poset,
            encoding: Encoding::Chain,
            data: EncodingData::Chain {
                chain_of,
                chains,
                reach,
            },
            measure: None,
            rollups: HashMap::new(),
            width: Some(width),
        })
    }

    // ---- accessors ---------------------------------------------------------

    /// The underlying poset.
    pub fn poset(&self) -> &Poset {
        &self.poset
    }

    /// Which encoding was selected.
    pub fn encoding(&self) -> Encoding {
        self.encoding
    }

    /// Chain width, if the chain encoding was selected.
    pub fn width(&self) -> Option<usize> {
        self.width
    }

    /// Apply a covering-edge insertion when the current embedding can absorb it locally.
    ///
    /// This intentionally declines new children, cycle-forming edges, and chain edges
    /// that would invalidate the existing topological order. A newly introduced parent
    /// can be appended without renumbering the existing dense indices. Callers mark the
    /// entry stale on `false`, preserving the rebuild fallback for unsupported mutations.
    pub(crate) fn insert_covering_edge(&mut self, child: NodeId, parent: NodeId) -> bool {
        self.insert_covering_edge_with_measure(child, parent, None)
    }

    /// As [`Self::insert_covering_edge`], with the declared measure for a new parent node.
    pub(crate) fn insert_covering_edge_with_measure(
        &mut self,
        child: NodeId,
        parent: NodeId,
        new_parent_measure: Option<RollupValue>,
    ) -> bool {
        let Some(c) = self.poset.idx(child) else {
            return false;
        };
        let Some(p) = self.poset.idx(parent) else {
            return self.insert_new_parent_edge(c, parent, new_parent_measure);
        };
        if self.poset.parents(c).contains(&p) {
            return true;
        }
        if self.subsumes(p, c) {
            return false;
        }
        if self
            .poset
            .topo_rank(c)
            .zip(self.poset.topo_rank(p))
            .is_none_or(|(child_rank, parent_rank)| child_rank >= parent_rank)
        {
            return false;
        }
        if matches!(self.encoding, Encoding::NestedSet | Encoding::NearTree) {
            let exceptions = match &self.data {
                EncodingData::NestedSet { .. } => 0,
                EncodingData::NearTree { exceptions, .. } => exceptions.len(),
                EncodingData::Chain { .. } => unreachable!(),
            };
            if exceptions + 1 > exception_cap_for(self.poset.n()) {
                return false;
            }
        }

        // Keep this set before inserting the edge: it is exactly the nodes whose
        // descendant fibers can gain reachability through `parent`.
        let affected = self.ancestors_including(p);
        self.poset.add_edge(c, p);
        match self.encoding {
            Encoding::NestedSet => {
                let data = std::mem::replace(
                    &mut self.data,
                    EncodingData::NestedSet {
                        tin: Vec::new(),
                        tout: Vec::new(),
                        inv: Vec::new(),
                    },
                );
                let EncodingData::NestedSet { tin, tout, inv } = data else {
                    unreachable!("encoding and representation agree")
                };
                let mut exceptions = vec![(c, p)];
                exceptions.sort_unstable_by_key(|&(child, _)| tin[child as usize]);
                self.data = EncodingData::NearTree {
                    tin,
                    tout,
                    inv,
                    exceptions,
                };
                self.encoding = Encoding::NearTree;
                // Nested-set range structures no longer describe descendant sets once
                // an exception edge is present. Near-tree roll-ups fold the exact
                // descendant set, so switch every registered monoid to that path too.
                for rollup in self.rollups.values_mut() {
                    *rollup = RollupData::FoldSet;
                }
            }
            Encoding::NearTree => {
                let EncodingData::NearTree { tin, exceptions, .. } = &mut self.data else {
                    unreachable!("encoding and representation agree")
                };
                exceptions.push((c, p));
                exceptions.sort_unstable_by_key(|&(child, _)| tin[child as usize]);
            }
            Encoding::Chain => self.recompute_chain_reach(&affected),
        }
        true
    }

    /// Append a new maximal node and connect an existing child to it. This covers the
    /// common hierarchy-growth case where a new category/root is introduced above
    /// existing terms. New children need to be inserted earlier in topological order and
    /// still use the stale/rebuild path.
    fn insert_new_parent_edge(
        &mut self,
        child: u32,
        parent_id: NodeId,
        new_parent_measure: Option<RollupValue>,
    ) -> bool {
        let new_n = self.poset.n() + 1;
        match self.encoding {
            Encoding::NestedSet | Encoding::NearTree => {
                let exception_count = match &self.data {
                    EncodingData::NestedSet { .. } => 0,
                    EncodingData::NearTree { exceptions, .. } => exceptions.len(),
                    EncodingData::Chain { .. } => unreachable!(),
                };
                if exception_count + 1 > exception_cap_for(new_n) {
                    return false;
                }
            }
            Encoding::Chain => {
                let width = match &self.data {
                    EncodingData::Chain { chains, .. } => chains.len() + 1,
                    _ => unreachable!(),
                };
                if width > width_cap_for(new_n) && new_n > 100 {
                    return false;
                }
            }
        }

        let Some(parent) = self.poset.add_maximal_node(parent_id) else {
            return false;
        };
        assert!(self.poset.add_edge(child, parent));

        if let Some(measure) = self.measure.as_mut() {
            measure.push(new_parent_measure);
        }

        match self.encoding {
            Encoding::NestedSet => {
                let data = std::mem::replace(
                    &mut self.data,
                    EncodingData::NestedSet {
                        tin: Vec::new(),
                        tout: Vec::new(),
                        inv: Vec::new(),
                    },
                );
                let EncodingData::NestedSet {
                    mut tin,
                    mut tout,
                    mut inv,
                } = data
                else {
                    unreachable!("encoding and representation agree")
                };
                let rank = (new_n - 1) as u32;
                tin.push(rank);
                tout.push(rank);
                inv.push(parent);
                let mut exceptions = vec![(child, parent)];
                exceptions.sort_unstable_by_key(|&(node, _)| tin[node as usize]);
                self.data = EncodingData::NearTree {
                    tin,
                    tout,
                    inv,
                    exceptions,
                };
                self.encoding = Encoding::NearTree;
                for rollup in self.rollups.values_mut() {
                    *rollup = RollupData::FoldSet;
                }
            }
            Encoding::NearTree => {
                let EncodingData::NearTree {
                    tin,
                    tout,
                    inv,
                    exceptions,
                } = &mut self.data
                else {
                    unreachable!("encoding and representation agree")
                };
                let rank = (new_n - 1) as u32;
                tin.push(rank);
                tout.push(rank);
                inv.push(parent);
                exceptions.push((child, parent));
                exceptions.sort_unstable_by_key(|&(node, _)| tin[node as usize]);
            }
            Encoding::Chain => {
                let EncodingData::Chain {
                    chain_of,
                    chains,
                    reach,
                } = &mut self.data
                else {
                    unreachable!("encoding and representation agree")
                };
                let chain = chains.len() as u32;
                chain_of.push((chain, 0));
                chains.push(vec![parent]);
                reach.push(vec![(chain, 0)]);
                self.width = Some(chains.len());
                for (op, rollup) in &mut self.rollups {
                    if let RollupData::ChainSuffix(suffixes) = rollup {
                        let value = new_parent_measure.unwrap_or(op.identity());
                        suffixes.push(vec![value, op.identity()]);
                    }
                }
                let affected = std::collections::HashSet::from([parent]);
                self.recompute_chain_reach(&affected);
            }
        }
        true
    }

    /// Apply a covering-edge deletion when it is represented as a near-tree exception or
    /// the index uses chain reachability. Tree-forest edge removal needs a relabel and is
    /// deliberately left to the rebuild path.
    pub(crate) fn remove_covering_edge(&mut self, child: NodeId, parent: NodeId) -> bool {
        let (Some(c), Some(p)) = (self.poset.idx(child), self.poset.idx(parent)) else {
            return false;
        };
        if !self.poset.parents(c).contains(&p) {
            return true;
        }
        // The graph-to-poset builder excludes isolated nodes. Removing the final
        // covering edge changes the indexed node set, which the current embeddings
        // cannot remove locally; leave the old index untouched and use the safe stale
        // fallback instead.
        let child_becomes_isolated = self.poset.parents(c).len() + self.poset.children(c).len() == 1;
        let parent_becomes_isolated = self.poset.parents(p).len() + self.poset.children(p).len() == 1;
        if child_becomes_isolated || parent_becomes_isolated {
            return false;
        }
        let is_exception = match &self.data {
            EncodingData::NearTree { exceptions, .. } => exceptions.contains(&(c, p)),
            _ => false,
        };
        if let EncodingData::Chain { chain_of, .. } = &self.data {
            let (child_chain, child_pos) = chain_of[c as usize];
            let (parent_chain, parent_pos) = chain_of[p as usize];
            if child_chain == parent_chain && parent_pos + 1 == child_pos {
                // Removing a path edge can make two nodes in the fixed chain
                // decomposition incomparable; this embedding cannot be patched locally.
                return false;
            }
        }
        if self.encoding != Encoding::Chain && !is_exception {
            return false;
        }
        let affected = self.ancestors_including(p);
        if is_exception {
            if let EncodingData::NearTree { exceptions, .. } = &mut self.data {
                exceptions.retain(|&edge| edge != (c, p));
            }
        }
        self.poset.remove_edge(c, p);
        if self.encoding == Encoding::Chain {
            self.recompute_chain_reach(&affected);
        }
        true
    }

    fn ancestors_including(&self, start: u32) -> std::collections::HashSet<u32> {
        let mut found = std::collections::HashSet::new();
        let mut stack = vec![start];
        while let Some(node) = stack.pop() {
            if found.insert(node) {
                stack.extend_from_slice(self.poset.parents(node));
            }
        }
        found
    }

    /// Recompute only the upward closure affected by one chain edge. Kahn ordering over
    /// that induced subgraph keeps the work proportional to affected ancestors and their
    /// covering edges rather than the whole hierarchy.
    fn recompute_chain_reach(&mut self, affected: &std::collections::HashSet<u32>) {
        let EncodingData::Chain {
            chain_of,
            reach,
            ..
        } = &mut self.data
        else {
            return;
        };
        let mut pending: HashMap<u32, usize> = affected
            .iter()
            .map(|&node| {
                (
                    node,
                    self.poset
                        .children(node)
                        .iter()
                        .filter(|child| affected.contains(child))
                        .count(),
                )
            })
            .collect();
        let mut ready: Vec<u32> = pending
            .iter()
            .filter_map(|(&node, &count)| (count == 0).then_some(node))
            .collect();
        while let Some(node) = ready.pop() {
            let (own_chain, own_pos) = chain_of[node as usize];
            let mut merged = HashMap::new();
            merged.insert(own_chain, own_pos);
            for &child in self.poset.children(node) {
                for &(chain, pos) in &reach[child as usize] {
                    merged
                        .entry(chain)
                        .and_modify(|old: &mut u32| *old = (*old).min(pos))
                        .or_insert(pos);
                }
            }
            let mut row: Vec<_> = merged.into_iter().collect();
            row.sort_unstable_by_key(|&(chain, _)| chain);
            reach[node as usize] = row;
            for &parent in self.poset.parents(node) {
                if let Some(count) = pending.get_mut(&parent) {
                    *count -= 1;
                    if *count == 0 {
                        ready.push(parent);
                    }
                }
            }
            pending.remove(&node);
        }
        debug_assert!(pending.is_empty(), "affected closure must remain acyclic");
    }

    /// Is every node under `root` reachable from it by exactly one path?
    ///
    /// This is the question that decides whether a `-[:T*0..]->` rewrite is
    /// answer-preserving (#1343). A variable-length pattern yields one row per
    /// **path**; this index answers a set question and cannot tell the two
    /// apart. Where a node under `root` has two parents that are themselves
    /// under `root`, it contributes twice to the traversal and once to the
    /// index, and the rewrite would silently change the number.
    ///
    /// Asked per pinned root rather than per index, on purpose. A near-tree
    /// with three exception edges among 100,000 nodes is still a tree almost
    /// everywhere, and testing `poset.is_tree()` would have switched the
    /// rewrite off for every real ontology to protect the handful of subtrees
    /// that need it — the index would have been correct and useless.
    ///
    /// Costs one subsumption probe per parent of each multi-parent node, so
    /// nothing at all on a tree.
    pub fn subtree_has_one_path_per_node(&self, root: u32) -> bool {
        self.poset.multi_parent_nodes().into_iter().all(|m| {
            if m == root || !self.subsumes(m, root) {
                // Outside the pinned subtree: its extra parents cannot produce
                // an extra path to this root.
                return true;
            }
            self.poset
                .parents_of(m)
                .iter()
                .filter(|&&p| self.subsumes(p, root))
                .count()
                <= 1
        })
    }

    // ---- subsumption -------------------------------------------------------

    /// `x ⊑ y`? Dense indices. Reflexive.
    pub fn subsumes(&self, x: u32, y: u32) -> bool {
        match &self.data {
            EncodingData::NestedSet { tin, tout, .. } => {
                tin[y as usize] <= tin[x as usize] && tout[x as usize] <= tout[y as usize]
            }
            EncodingData::NearTree {
                tin,
                tout,
                exceptions,
                ..
            } => {
                // Fast path: the spanning forest already answers it.
                if tin[y as usize] <= tin[x as usize] && tout[x as usize] <= tout[y as usize] {
                    return true;
                }
                // Otherwise the path must leave the forest through at least one exception
                // edge (c, p): x reaches c inside the forest, and p reaches y — possibly
                // through further exceptions, hence the recursion. `seen` bounds it, since
                // the poset is acyclic but the search can revisit an exception parent.
                fn via_exception(
                    tin: &[u32],
                    tout: &[u32],
                    exceptions: &[(u32, u32)],
                    x: u32,
                    y: u32,
                    seen: &mut Vec<u32>,
                ) -> bool {
                    for &(c, p) in exceptions {
                        // x ⊑ c in the forest?
                        if !(tin[c as usize] <= tin[x as usize]
                            && tout[x as usize] <= tout[c as usize])
                        {
                            continue;
                        }
                        if tin[y as usize] <= tin[p as usize]
                            && tout[p as usize] <= tout[y as usize]
                        {
                            return true;
                        }
                        if seen.contains(&p) {
                            continue;
                        }
                        seen.push(p);
                        if via_exception(tin, tout, exceptions, p, y, seen) {
                            return true;
                        }
                    }
                    false
                }
                let mut seen = Vec::new();
                via_exception(tin, tout, exceptions, x, y, &mut seen)
            }
            EncodingData::Chain {
                chain_of, reach, ..
            } => {
                let (cid, pos) = chain_of[x as usize];
                let ry = &reach[y as usize];
                match ry.binary_search_by_key(&cid, |&(c, _)| c) {
                    Ok(i) => ry[i].1 <= pos,
                    Err(_) => false,
                }
            }
        }
    }

    /// `x ⊑ y` by graph node id. Returns `None` if either node is outside the hierarchy —
    /// which is a different answer from `false` and the planner must not conflate them.
    pub fn subsumes_ids(
        &self,
        x: crate::graph::types::NodeId,
        y: crate::graph::types::NodeId,
    ) -> Option<bool> {
        let (xi, yi) = (self.poset.idx(x)?, self.poset.idx(y)?);
        Some(self.subsumes(xi, yi))
    }

    // ---- descendants -------------------------------------------------------

    /// Enumerate `{y} ∪ descendants(y)` from the index, without touching adjacency lists.
    ///
    /// In nested-set mode this is a contiguous slice of the rank→node inverse. In chain
    /// mode it is one suffix per reachable chain; because chains partition the nodes,
    /// the result contains no duplicates.
    pub fn descendants(&self, y: u32) -> Vec<u32> {
        match &self.data {
            EncodingData::NestedSet { tin, tout, inv } => {
                let (lo, hi) = (tin[y as usize] as usize, tout[y as usize] as usize);
                inv[lo..=hi].to_vec()
            }
            EncodingData::NearTree { tin, tout, inv, exceptions } => {
                // The forest subtree, plus the subtree of every exception child whose
                // parent is reachable from y. Collected through a set because the two can
                // overlap — a node may sit under y both in the forest and through an
                // exception, and counting it twice is the failure mode this whole design
                // guards against.
                let mut seen: std::collections::HashSet<u32> = std::collections::HashSet::new();
                let mut frontier = vec![y];
                while let Some(cur) = frontier.pop() {
                    let (lo, hi) = (tin[cur as usize] as usize, tout[cur as usize] as usize);
                    for &d in &inv[lo..=hi] {
                        seen.insert(d);
                    }
                    for &(c, p) in exceptions {
                        // p under cur in the forest ⇒ everything under c is under y too
                        if tin[cur as usize] <= tin[p as usize]
                            && tout[p as usize] <= tout[cur as usize]
                            && !seen.contains(&c)
                        {
                            frontier.push(c);
                        }
                    }
                }
                let mut out: Vec<u32> = seen.into_iter().collect();
                out.sort_unstable();
                out
            }
            EncodingData::Chain { chains, reach, .. } => {
                let mut out = Vec::new();
                for &(cid, mp) in &reach[y as usize] {
                    out.extend_from_slice(&chains[cid as usize][mp as usize..]);
                }
                out
            }
        }
    }

    /// Size of `{y} ∪ descendants(y)`, answered structurally — no measure needed.
    ///
    /// COUNT never requires a declared measure: in nested-set mode it is a subtraction of
    /// two ranks, in chain mode a sum of suffix lengths.
    pub fn descendant_count(&self, y: u32) -> usize {
        match &self.data {
            EncodingData::NestedSet { tin, tout, .. } => {
                (tout[y as usize] - tin[y as usize]) as usize + 1
            }
            // No closed form once exceptions can overlap the forest subtree: the set has to
            // be materialized to be counted correctly.
            EncodingData::NearTree { .. } => self.descendants(y).len(),
            EncodingData::Chain { chains, reach, .. } => reach[y as usize]
                .iter()
                .map(|&(cid, mp)| chains[cid as usize].len() - mp as usize)
                .sum(),
        }
    }

    // ---- roll-up -----------------------------------------------------------

    /// Attach a per-node measure and build range structures for `ops`.
    ///
    /// `measure` is indexed by dense node index; `None` means the node carries no value
    /// and contributes the monoid identity.
    pub fn set_measure(&mut self, measure: Vec<Option<RollupValue>>, ops: &[RollupOp]) {
        assert_eq!(
            measure.len(),
            self.poset.n(),
            "measure must cover the poset"
        );
        self.rollups.clear();
        for &op in ops {
            if op == RollupOp::Count {
                continue; // answered structurally
            }
            let data = match &self.data {
                EncodingData::NestedSet { tin, .. } => {
                    // reorder the measure into rank order so ranges are contiguous
                    let mut by_rank = vec![RollupValue::Null; self.poset.n()];
                    for (i, m) in measure.iter().enumerate() {
                        let r = tin[i] as usize;
                        by_rank[r] = m.unwrap_or(match op {
                            RollupOp::Sum => RollupValue::Int(0),
                            _ => RollupValue::Null,
                        });
                    }
                    if op.is_invertible() {
                        RollupData::Fenwick(Fenwick::build(&by_rank))
                    } else {
                        RollupData::Sparse(SegmentTree::build(&by_rank, op))
                    }
                }
                // Near-tree has no contiguous range to fold: an exception can pull in a
                // subtree from anywhere in the rank order, so there is no interval whose
                // sum is the answer. Roll-up therefore folds the materialized descendant
                // set — correct, and still far cheaper than the traversal it replaces, but
                // *not* index-resident. That limitation is the price of admitting these
                // posets at all, and it is recorded in ADR-035 rather than glossed.
                EncodingData::NearTree { .. } => RollupData::FoldSet,
                EncodingData::Chain { chains, .. } => {
                    // Per-chain suffix folds are correct for any commutative monoid; no
                    // inverse is needed because we never subtract a prefix.
                    let mut suffixes: Vec<Vec<RollupValue>> = Vec::with_capacity(chains.len());
                    for chain in chains {
                        let mut suf = vec![op.identity(); chain.len() + 1];
                        for i in (0..chain.len()).rev() {
                            let v = measure[chain[i] as usize].unwrap_or(op.identity());
                            suf[i] = op.combine(v, suf[i + 1]);
                        }
                        suffixes.push(suf);
                    }
                    RollupData::ChainSuffix(suffixes)
                }
            };
            self.rollups.insert(op, data);
        }
        self.measure = Some(measure);
    }

    /// Point-update the measure at one node, without rebuilding.
    ///
    /// The topology has not changed — only a value — so the order embedding stays valid and
    /// each range structure absorbs the difference in O(log n). Before this, a write to the
    /// declared measure marked the whole index stale and forced a full rebuild, which on a
    /// 2.9M-node taxonomy is nine seconds of work to reflect one number (#351).
    ///
    /// Returns `false` if the node is not in this hierarchy, so the caller can fall back to
    /// invalidation rather than silently ignoring the write.
    pub fn update_measure(&mut self, node: crate::graph::types::NodeId, value: Option<RollupValue>) -> bool {
        let Some(idx) = self.poset.idx(node) else {
            return false;
        };
        let Some(measure) = self.measure.as_mut() else {
            return false;
        };
        let old = measure[idx as usize];
        measure[idx as usize] = value;

        let rank = match &self.data {
            EncodingData::NestedSet { tin, .. } | EncodingData::NearTree { tin, .. } => {
                Some(tin[idx as usize] as usize)
            }
            EncodingData::Chain { .. } => None,
        };

        for (op, data) in self.rollups.iter_mut() {
            match data {
                RollupData::Fenwick(f) => {
                    // SUM is invertible, so the difference is enough.
                    let (Some(rank), true) = (rank, op.is_invertible()) else { continue };
                    let delta = match (value, old) {
                        (Some(RollupValue::Int(n)), Some(RollupValue::Int(o))) => {
                            RollupValue::Int(n - o)
                        }
                        (Some(RollupValue::Int(n)), None) => RollupValue::Int(n),
                        (None, Some(RollupValue::Int(o))) => RollupValue::Int(-o),
                        (a, b) => {
                            let an = a.and_then(|v| v.as_f64()).unwrap_or(0.0);
                            let bn = b.and_then(|v| v.as_f64()).unwrap_or(0.0);
                            RollupValue::Float(an - bn)
                        }
                    };
                    f.add(rank, delta);
                }
                RollupData::Sparse(seg) => {
                    let Some(rank) = rank else { continue };
                    seg.set(rank, value.unwrap_or(op.identity()));
                }
                RollupData::ChainSuffix(suffixes) => {
                    // Per-chain suffix folds have no inverse: refold this chain's suffix
                    // from the updated position. O(chain length), still far below a rebuild.
                    if let EncodingData::Chain { chain_of, chains, .. } = &self.data {
                        let (cid, pos) = chain_of[idx as usize];
                        let chain = &chains[cid as usize];
                        let suf = &mut suffixes[cid as usize];
                        for i in (0..=pos as usize).rev() {
                            let v = measure[chain[i] as usize].unwrap_or(op.identity());
                            suf[i] = op.combine(v, suf[i + 1]);
                        }
                    }
                }
                // Near-tree folds the descendant set at query time from `measure`, which is
                // already updated above.
                RollupData::FoldSet => {}
            }
        }
        true
    }

    /// Whether a roll-up for `op` can be answered from the index right now.
    pub fn has_rollup(&self, op: RollupOp) -> bool {
        op == RollupOp::Count || self.rollups.contains_key(&op)
    }

    /// Aggregate the declared measure over `{y} ∪ descendants(y)`, from the index.
    ///
    /// Returns `None` when no structure for `op` was built — the caller then falls back to
    /// the engine aggregation rather than guessing.
    pub fn rollup(&self, y: u32, op: RollupOp) -> Option<RollupValue> {
        if op == RollupOp::Count {
            return Some(RollupValue::Int(self.descendant_count(y) as i128));
        }
        match (self.rollups.get(&op)?, &self.data) {
            (RollupData::Fenwick(f), EncodingData::NestedSet { tin, tout, .. }) => {
                let (lo, hi) = (tin[y as usize] as usize, tout[y as usize] as usize);
                Some(f.range(lo, hi))
            }
            (RollupData::Sparse(st), EncodingData::NestedSet { tin, tout, .. }) => {
                let (lo, hi) = (tin[y as usize] as usize, tout[y as usize] as usize);
                Some(st.range(lo, hi))
            }
            (RollupData::FoldSet, EncodingData::NearTree { .. }) => {
                let measure = self.measure.as_ref()?;
                let mut acc = op.identity();
                for d in self.descendants(y) {
                    if let Some(v) = measure.get(d as usize).and_then(|m| m.as_ref()) {
                        acc = op.combine(acc, *v);
                    }
                }
                Some(acc)
            }
            (RollupData::ChainSuffix(suffixes), EncodingData::Chain { reach, .. }) => {
                let mut acc = op.identity();
                for &(cid, mp) in &reach[y as usize] {
                    acc = op.combine(acc, suffixes[cid as usize][mp as usize]);
                }
                Some(acc)
            }
            _ => None,
        }
    }

    /// Roll-up by graph node id.
    pub fn rollup_id(&self, y: crate::graph::types::NodeId, op: RollupOp) -> Option<RollupValue> {
        let yi = self.poset.idx(y)?;
        self.rollup(yi, op)
    }

    // ---- lowest common ancestors -------------------------------------------

    /// Minimal elements of `ancestors(x) ∩ ancestors(y)` — the LCA set.
    ///
    /// On a tree this is the single classical LCA and the interval encoding answers it
    /// directly: walk up from `x` to the first ancestor whose interval also contains `y`.
    /// On a DAG there can be several incomparable lowest common ancestors, so the answer is
    /// a set; chain mode computes it by intersecting reachability and dropping any element
    /// that subsumes another. Both paths use the index — neither walks the graph.
    pub fn lowest_common_ancestors(&self, x: u32, y: u32) -> Vec<u32> {
        match &self.data {
            EncodingData::NestedSet { .. } => {
                let mut cur = x;
                loop {
                    if self.subsumes(y, cur) {
                        return vec![cur];
                    }
                    match self.poset.parents(cur).first() {
                        Some(&p) => cur = p,
                        // Disjoint trees in a forest have no common ancestor.
                        None => return Vec::new(),
                    }
                }
            }
            // Near-tree and chain both admit multiple parents, so the single-walk shortcut
            // the pure tree uses does not apply — a node can have incomparable minimal
            // common ancestors.
            EncodingData::NearTree { .. } | EncodingData::Chain { .. } => {
                let common: Vec<u32> = (0..self.poset.n() as u32)
                    .filter(|&c| self.subsumes(x, c) && self.subsumes(y, c))
                    .collect();
                let mut minimal: Vec<u32> = common
                    .iter()
                    .copied()
                    .filter(|&c| !common.iter().any(|&d| d != c && self.subsumes(d, c)))
                    .collect();
                minimal.sort_unstable();
                minimal
            }
        }
    }

    /// LCA set by graph node id.
    pub fn lowest_common_ancestors_ids(
        &self,
        x: crate::graph::types::NodeId,
        y: crate::graph::types::NodeId,
    ) -> Option<Vec<crate::graph::types::NodeId>> {
        let (xi, yi) = (self.poset.idx(x)?, self.poset.idx(y)?);
        Some(
            self.lowest_common_ancestors(xi, yi)
                .into_iter()
                .map(|i| self.poset.node_at(i))
                .collect(),
        )
    }

    // ---- reporting ---------------------------------------------------------

    /// Bytes held by the **order-embedding itself** — intervals or chains, no measures.
    ///
    /// This is the number that compares like-for-like against a 2-hop index: PLL answers
    /// subsumption and nothing else, so putting its space next to a structure that also
    /// carries four monoids' worth of range tables would flatter the wrong side. The
    /// roll-up structures are reported separately by [`Self::rollup_bytes`].
    pub fn structural_bytes(&self) -> usize {
        match &self.data {
            EncodingData::NestedSet { tin, tout, inv } => {
                (tin.len() + tout.len() + inv.len()) * std::mem::size_of::<u32>()
            }
            EncodingData::NearTree {
                tin,
                tout,
                inv,
                exceptions,
            } => {
                (tin.len() + tout.len() + inv.len()) * std::mem::size_of::<u32>()
                    + exceptions.len() * std::mem::size_of::<(u32, u32)>()
            }
            EncodingData::Chain {
                chain_of,
                chains,
                reach,
            } => {
                chain_of.len() * std::mem::size_of::<(u32, u32)>()
                    + chains.iter().map(|c| c.len()).sum::<usize>() * std::mem::size_of::<u32>()
                    + reach.iter().map(|r| r.len()).sum::<usize>()
                        * std::mem::size_of::<(u32, u32)>()
            }
        }
    }

    /// Bytes held by the roll-up range structures.
    ///
    /// Dominated by MIN/MAX: a sparse table is O(n log n) where a Fenwick tree is O(n).
    /// That is the space-for-time trade ADR-035 §5 takes on purpose, and it should be
    /// visible in the numbers rather than folded into a single total.
    pub fn rollup_bytes(&self) -> usize {
        self.rollups
            .values()
            .map(|r| match r {
                RollupData::Fenwick(f) => f.size_bytes(),
                RollupData::Sparse(s) => s.size_bytes(),
                RollupData::ChainSuffix(s) => {
                    s.iter().map(|c| c.len()).sum::<usize>() * std::mem::size_of::<RollupValue>()
                }
                // The measure vector is counted with the index, not here: FoldSet adds no
                // range structure of its own.
                RollupData::FoldSet => 0,
            })
            .sum()
    }

    /// Approximate resident size in bytes, for `SHOW HIERARCHY INDEXES` and the benchmark
    /// space column.
    ///
    /// Delegates rather than re-deriving: the two halves are reported separately so a
    /// like-for-like comparison against a 2-hop index can use the order embedding alone,
    /// and duplicating the arms here is how they drift apart.
    pub fn size_bytes(&self) -> usize {
        self.structural_bytes() + self.rollup_bytes()
    }

    /// Bytes per node — the space column the paper compares against 2-hop labeling.
    pub fn bytes_per_node(&self) -> f64 {
        if self.poset.n() == 0 {
            0.0
        } else {
            self.size_bytes() as f64 / self.poset.n() as f64
        }
    }

    /// Compute authoritative whole-hierarchy roll-up and deterministic 3D / 2.5D visual cues
    /// directly from the `OehIndex` (`#2035`).
    ///
    /// - When `filter_nodes` is `Some`, cues are emitted for those graph `NodeId`s (skipping
    ///   any id outside the poset).
    /// - When `filter_nodes` is `None`, cues are emitted for the whole poset, or for the top
    ///   `lod_budget` macro-subtree frontier (ordered by shallowest `depth` then largest
    ///   `descendant_count`) when `lod_budget` is set.
    pub fn visual_cues(
        &self,
        filter_nodes: Option<&[crate::graph::types::NodeId]>,
        lod_budget: Option<usize>,
    ) -> Vec<HierarchyNodeCue> {
        let n = self.poset.n();
        if n == 0 {
            return Vec::new();
        }
        let depths = self.poset.depths();
        let max_depth = depths.iter().copied().max().unwrap_or(0).max(1) as f64;
        let nf = n as f64;

        let mut candidate_indices: Vec<u32> = match filter_nodes {
            Some(ids) => ids
                .iter()
                .filter_map(|&id| self.poset.idx(id))
                .collect(),
            None => (0..n as u32).collect(),
        };

        if let Some(budget) = lod_budget {
            if candidate_indices.len() > budget && budget > 0 {
                candidate_indices.sort_by(|&a, &b| {
                    depths[a as usize]
                        .cmp(&depths[b as usize])
                        .then_with(|| self.descendant_count(b).cmp(&self.descendant_count(a)))
                        .then_with(|| a.cmp(&b))
                });
                candidate_indices.truncate(budget);
            }
        }

        // Isometric camera angles: 30 deg elevation, 45 deg azimuth.
        let cos_az = std::f64::consts::FRAC_PI_4.cos();
        let sin_el = (30.0_f64).to_radians().sin();
        let cos_el = (30.0_f64).to_radians().cos();

        let mut cues = Vec::with_capacity(candidate_indices.len());
        for i in candidate_indices {
            let node_id = self.poset.node_at(i).as_u64();
            let parents = self.poset.parents(i);
            let parent_id = parents.first().map(|&p| self.poset.node_at(p).as_u64());
            let parent_count = parents.len();
            let depth = depths[i as usize];
            let z = 1.0 - 2.0 * (depth as f64 / max_depth);

            let (tin, tout, tin_norm, tout_norm, x, y) = match &self.data {
                EncodingData::NestedSet { tin, tout, .. }
                | EncodingData::NearTree { tin, tout, .. } => {
                    let ti = tin[i as usize];
                    let to = tout[i as usize];
                    let ti_n = ti as f64 / nf;
                    let to_n = (to as f64 + 1.0) / nf;
                    let mid = 0.5 * (ti_n + to_n);
                    let theta = std::f64::consts::TAU * mid;
                    // Cone radius expands with depth so roots sit at the apex (0, 0, 1)
                    // and deeper tiers fan out on concentric rings of the 3D cone.
                    let radius = if depth == 0 && self.poset.roots().len() == 1 {
                        0.0
                    } else {
                        0.15 + 0.85 * (depth as f64 / max_depth)
                    };
                    (ti, to, ti_n, to_n, radius * theta.cos(), radius * theta.sin())
                }
                EncodingData::Chain {
                    chain_of, chains, ..
                } => {
                    let (cid, pos) = chain_of[i as usize];
                    let num_chains = chains.len().max(1) as f64;
                    let chain_len = chains
                        .get(cid as usize)
                        .map(|c| c.len().max(1) as f64)
                        .unwrap_or(1.0);
                    let ti_n = cid as f64 / num_chains;
                    let to_n = (cid as f64 + 1.0) / num_chains;
                    let theta = std::f64::consts::TAU * ((cid as f64 + 0.5) / num_chains);
                    let radius = 0.35 + 0.65 * (pos as f64 / chain_len);
                    (cid, pos, ti_n, to_n, radius * theta.cos(), radius * theta.sin())
                }
            };

            // 2.5D Isometric projection + camera depth for non-WebGL Canvas/SVG rendering
            let iso_x = (x - y) * cos_az;
            let iso_y = (x + y) * sin_el - z * cos_el;
            let cam_depth = (x + y) * cos_el + z * sin_el;
            let depth_norm = ((cam_depth + 2.0) / 4.0).clamp(0.0, 1.0);
            let opacity = (1.0 - 0.6 * depth_norm).clamp(0.3, 1.0);

            let descendant_count = self.descendant_count(i);
            let mut rollups = BTreeMap::new();
            rollups.insert("count".to_string(), serde_json::json!(descendant_count));
            for op in [RollupOp::Sum, RollupOp::Min, RollupOp::Max] {
                if let Some(val) = self.rollup(i, op) {
                    let json_val = match val {
                        RollupValue::Int(v) => serde_json::json!(v as i64),
                        RollupValue::Float(v) => serde_json::json!(v),
                        RollupValue::Null => serde_json::Value::Null,
                    };
                    rollups.insert(op.name().to_string(), json_val);
                }
            }

            cues.push(HierarchyNodeCue {
                id: node_id,
                parent_id,
                parent_count,
                depth,
                tin,
                tout,
                tin_norm,
                tout_norm,
                x,
                y,
                z,
                iso_x,
                iso_y,
                depth_norm,
                opacity,
                descendant_count,
                rollups,
            });
        }
        cues
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::NodeId;
    use crate::index::hierarchy::oracle;

    fn nid(i: u64) -> NodeId {
        NodeId(i)
    }

    /// Balanced tree of `depth` levels with `fanout` children per node.
    fn balanced_tree(depth: usize, fanout: usize) -> Poset {
        let mut edges = Vec::new();
        let mut frontier = vec![0u64];
        let mut next = 1u64;
        for _ in 0..depth {
            let mut new_frontier = Vec::new();
            for &p in &frontier {
                for _ in 0..fanout {
                    edges.push((nid(next), nid(p)));
                    new_frontier.push(next);
                    next += 1;
                }
            }
            frontier = new_frontier;
        }
        Poset::from_edges(edges, std::iter::empty()).unwrap()
    }

    /// Deterministic low-width DAG: `layers` layers of `width` nodes, each node linked to
    /// two parents in the layer above. Every node above the bottom is reachable along many
    /// paths — the shape that punishes a naive path-sum roll-up.
    fn layered_dag(layers: usize, width: usize) -> Poset {
        let mut edges = Vec::new();
        let id = |layer: usize, i: usize| nid((layer * width + i) as u64);
        for layer in 1..layers {
            for i in 0..width {
                edges.push((id(layer, i), id(layer - 1, i)));
                edges.push((id(layer, i), id(layer - 1, (i + 1) % width)));
            }
        }
        Poset::from_edges(edges, std::iter::empty()).unwrap()
    }

    fn unit_measure(n: usize) -> Vec<Option<RollupValue>> {
        vec![Some(RollupValue::Int(1)); n]
    }

    fn ramp_measure(n: usize) -> Vec<Option<RollupValue>> {
        (0..n)
            .map(|i| Some(RollupValue::Int(i as i128 + 1)))
            .collect()
    }

    fn poset_edges(poset: &Poset) -> Vec<(NodeId, NodeId)> {
        (0..poset.n() as u32)
            .flat_map(|child| {
                poset
                    .parents(child)
                    .iter()
                    .map(move |&parent| (poset.node_at(child), poset.node_at(parent)))
            })
            .collect()
    }

    fn assert_same_answers(left: &OehIndex, right: &OehIndex) {
        for x in 0..left.poset().n() as u32 {
            let x_id = left.poset().node_at(x);
            for y in 0..left.poset().n() as u32 {
                let y_id = left.poset().node_at(y);
                assert_eq!(left.subsumes_ids(x_id, y_id), right.subsumes_ids(x_id, y_id));
            }
            assert_eq!(
                left.rollup_id(x_id, RollupOp::Sum),
                right.rollup_id(x_id, RollupOp::Sum)
            );
        }
    }

    // ---- probe -------------------------------------------------------------

    #[test]
    fn probe_selects_nested_set_for_a_tree() {
        let p = balanced_tree(3, 3);
        assert_eq!(OehIndex::probe(&p), Probe::Tree);
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.encoding(), Encoding::NestedSet);
    }

    #[test]
    fn probe_selects_chain_for_a_low_width_dag() {
        let p = layered_dag(6, 4);
        assert!(matches!(OehIndex::probe(&p), Probe::LowWidthDag { .. }));
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.encoding(), Encoding::Chain);
    }

    #[test]
    fn probe_declines_a_high_width_dag() {
        // A wide bipartite DAG: 400 leaves each under 2 of 3 roots. Width ≈ #leaves,
        // which is the Gene Ontology regime — the index must decline, not build.
        let mut edges = Vec::new();
        for i in 0..400u64 {
            edges.push((nid(1000 + i), nid(i % 3)));
            edges.push((nid(1000 + i), nid((i + 1) % 3)));
        }
        let p = Poset::from_edges(edges, std::iter::empty()).unwrap();
        match OehIndex::probe(&p) {
            Probe::HighWidthDag { width, cap } => assert!(width > cap),
            other => panic!("expected a decline, got {other:?}"),
        }
        let err = OehIndex::build(p).unwrap_err();
        assert!(matches!(err, HierarchyError::WidthTooHigh { .. }));
    }

    /// A near-tree: a balanced tree with `extra` additional parent edges grafted on,
    /// keeping the poset acyclic by always pointing a deeper node at a shallower one.
    fn near_tree(depth: usize, fanout: usize, extra: usize) -> Poset {
        let mut edges = Vec::new();
        let mut frontier = vec![0u64];
        let mut next = 1u64;
        let mut levels: Vec<Vec<u64>> = vec![vec![0]];
        for _ in 0..depth {
            let mut new_frontier = Vec::new();
            for &p in &frontier {
                for _ in 0..fanout {
                    edges.push((nid(next), nid(p)));
                    new_frontier.push(next);
                    next += 1;
                }
            }
            levels.push(new_frontier.clone());
            frontier = new_frontier;
        }
        // graft: a deepest-level node gains a second parent one level up, from a different
        // branch, which is exactly the shape that breaks is_tree() without changing much.
        let deep = &levels[depth];
        let mid = &levels[depth - 1];
        for i in 0..extra.min(deep.len()) {
            let child = deep[i];
            let alt_parent = mid[(i * 7 + 3) % mid.len()];
            if alt_parent != child {
                edges.push((nid(child), nid(alt_parent)));
            }
        }
        Poset::from_edges(edges, std::iter::empty()).unwrap()
    }

    #[test]
    fn probe_selects_near_tree_for_a_mostly_tree_poset() {
        // 5% of nodes carry a second parent — the GeoNames shape, where the old probe
        // handed the whole poset to chain decomposition and then declined it (#371).
        let p = near_tree(5, 4, 40);
        assert!(!p.is_tree(), "the fixture must not be a plain tree");
        match OehIndex::probe(&p) {
            Probe::NearTree { exceptions } => assert!(exceptions > 0),
            other => panic!("expected NearTree, got {other:?}"),
        }
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.encoding(), Encoding::NearTree);
    }

    #[test]
    fn exception_cap_is_a_ratio_not_a_floor() {
        // The real populations this separates: GeoNames at 1.2%, Gene Ontology at 63%.
        assert!(6_540 <= exception_cap_for(544_093), "GeoNames must fit");
        assert!(24_135 > exception_cap_for(38_092), "Gene Ontology must not");
        assert!(13_979 > exception_cap_for(19_836), "HPO must not");
    }

    #[test]
    fn near_tree_subsumption_equals_oracle_on_all_pairs() {
        // exception counts kept inside the 5% cap: n=364 admits 18, n=1365 admits 68
        assert_subsumption_matches_oracle(near_tree(5, 3, 15), None);
        assert_subsumption_matches_oracle(near_tree(5, 4, 60), None);
    }

    #[test]
    fn near_tree_descendants_and_rollup_equal_oracle() {
        let p = near_tree(5, 3, 15);
        let n = p.n();
        assert_eq!(
            OehIndex::probe(&p),
            Probe::NearTree {
                exceptions: p.extra_parent_count()
            }
        );
        assert_rollup_matches_oracle(p, ramp_measure(n));
    }

    #[test]
    fn near_tree_descendants_are_duplicate_free() {
        // An exception can pull in a subtree that already sits under the forest subtree.
        // Counting it twice is the failure this design has to avoid.
        let p = near_tree(5, 3, 15);
        let oracle_poset = p.clone();
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.encoding(), Encoding::NearTree);
        for y in 0..oracle_poset.n() as u32 {
            let d = idx.descendants(y);
            let uniq: std::collections::HashSet<u32> = d.iter().copied().collect();
            assert_eq!(d.len(), uniq.len(), "descendants({y}) had duplicates");
            let mut want: Vec<u32> =
                oracle::descendants(&oracle_poset, y, true).into_iter().collect();
            want.sort_unstable();
            assert_eq!(d, want, "descendants({y})");
        }
    }

    #[test]
    fn near_tree_costs_little_more_than_a_plain_tree() {
        // 12 B/node for the embedding plus 8 bytes per exception — the whole point is that
        // the exceptions are few, so the index stays close to nested-set size rather than
        // blowing out to chain decomposition's O(n·width).
        let idx = OehIndex::build(near_tree(5, 3, 15)).unwrap();
        assert!(
            idx.bytes_per_node() < 14.0,
            "near-tree should stay near 12 B/node, got {}",
            idx.bytes_per_node()
        );
    }

    #[test]
    fn width_cap_is_eight_root_n_with_a_floor() {
        assert_eq!(width_cap_for(1), 64);
        assert_eq!(width_cap_for(10_000), 800);
        assert_eq!(width_cap_for(1_000_000), 8_000);
    }

    #[test]
    fn forced_nested_set_on_a_dag_is_rejected() {
        let p = layered_dag(4, 3);
        assert!(matches!(
            OehIndex::build_forced(p, Encoding::NestedSet),
            Err(HierarchyError::NotATree)
        ));
    }

    // ---- subsumption: all pairs vs oracle ----------------------------------

    fn assert_subsumption_matches_oracle(p: Poset, forced: Option<Encoding>) {
        let n = p.n();
        let oracle_poset = p.clone();
        let idx = match forced {
            Some(e) => OehIndex::build_forced(p, e).unwrap(),
            None => OehIndex::build(p).unwrap(),
        };
        for x in 0..n as u32 {
            for y in 0..n as u32 {
                assert_eq!(
                    idx.subsumes(x, y),
                    oracle::subsumes(&oracle_poset, x, y),
                    "subsumes({x}, {y}) in {:?} mode",
                    idx.encoding()
                );
            }
        }
    }

    #[test]
    fn nested_set_subsumption_equals_oracle_on_all_pairs() {
        assert_subsumption_matches_oracle(balanced_tree(4, 3), None);
    }

    #[test]
    fn nested_set_subsumption_equals_oracle_on_a_chain() {
        let edges: Vec<_> = (1..60u64).map(|i| (nid(i), nid(i - 1))).collect();
        assert_subsumption_matches_oracle(
            Poset::from_edges(edges, std::iter::empty()).unwrap(),
            None,
        );
    }

    #[test]
    fn nested_set_subsumption_equals_oracle_on_a_forest() {
        let mut edges = Vec::new();
        for root in 0..3u64 {
            for c in 1..5u64 {
                edges.push((nid(root * 100 + c), nid(root * 100)));
            }
        }
        assert_subsumption_matches_oracle(
            Poset::from_edges(edges, std::iter::empty()).unwrap(),
            None,
        );
    }

    #[test]
    fn chain_subsumption_equals_oracle_on_all_pairs() {
        assert_subsumption_matches_oracle(layered_dag(6, 4), None);
    }

    #[test]
    fn chain_subsumption_equals_oracle_on_a_diamond() {
        let p = Poset::from_edges(
            vec![
                (nid(3), nid(1)),
                (nid(3), nid(2)),
                (nid(1), nid(0)),
                (nid(2), nid(0)),
            ],
            std::iter::empty(),
        )
        .unwrap();
        assert_subsumption_matches_oracle(p, None);
    }

    #[test]
    fn chain_mode_on_a_tree_agrees_with_nested_set() {
        // Forcing chain mode on a tree exercises both encodings over identical data —
        // any disagreement is an encoding bug rather than a data artifact.
        let p = balanced_tree(3, 3);
        assert_subsumption_matches_oracle(p, Some(Encoding::Chain));
    }

    // ---- descendants -------------------------------------------------------

    #[test]
    fn descendants_match_the_oracle_set() {
        for (p, label) in [(balanced_tree(3, 3), "tree"), (layered_dag(5, 4), "dag")] {
            let oracle_poset = p.clone();
            let idx = OehIndex::build(p).unwrap();
            for y in 0..oracle_poset.n() as u32 {
                let mut got = idx.descendants(y);
                got.sort_unstable();
                let mut want: Vec<u32> = oracle::descendants(&oracle_poset, y, true)
                    .into_iter()
                    .collect();
                want.sort_unstable();
                assert_eq!(got, want, "descendants({y}) on {label}");
            }
        }
    }

    #[test]
    fn descendants_are_duplicate_free_on_a_dag() {
        // The double-count trap in set form: on a DAG a node is reachable along many
        // paths, and the enumeration must still list it once.
        let p = layered_dag(6, 4);
        let idx = OehIndex::build(p).unwrap();
        for y in 0..idx.poset().n() as u32 {
            let d = idx.descendants(y);
            let uniq: std::collections::HashSet<u32> = d.iter().copied().collect();
            assert_eq!(d.len(), uniq.len(), "descendants({y}) contained duplicates");
        }
    }

    #[test]
    fn descendant_count_is_structural_and_needs_no_measure() {
        for p in [balanced_tree(3, 3), layered_dag(5, 4)] {
            let oracle_poset = p.clone();
            let idx = OehIndex::build(p).unwrap();
            for y in 0..oracle_poset.n() as u32 {
                assert_eq!(
                    idx.descendant_count(y),
                    oracle::descendants(&oracle_poset, y, true).len()
                );
                assert_eq!(
                    idx.rollup(y, RollupOp::Count),
                    Some(RollupValue::Int(
                        oracle::descendants(&oracle_poset, y, true).len() as i128
                    ))
                );
            }
        }
    }

    // ---- roll-up: every node, every monoid, vs oracle -----------------------

    fn assert_rollup_matches_oracle(p: Poset, measure: Vec<Option<RollupValue>>) {
        let oracle_poset = p.clone();
        let mut idx = OehIndex::build(p).unwrap();
        let ops = [RollupOp::Sum, RollupOp::Min, RollupOp::Max, RollupOp::Count];
        idx.set_measure(measure.clone(), &ops);
        for op in ops {
            for y in 0..oracle_poset.n() as u32 {
                let want = if op == RollupOp::Count {
                    RollupValue::Int(oracle::descendants(&oracle_poset, y, true).len() as i128)
                } else {
                    oracle::rollup(&oracle_poset, y, &measure, op)
                };
                assert_eq!(
                    idx.rollup(y, op),
                    Some(want),
                    "{op:?} roll-up at {y} in {:?} mode",
                    idx.encoding()
                );
            }
        }
    }

    #[test]
    fn nested_set_rollup_equals_oracle() {
        let p = balanced_tree(4, 3);
        let n = p.n();
        assert_rollup_matches_oracle(p, ramp_measure(n));
    }

    #[test]
    fn chain_rollup_equals_oracle() {
        let p = layered_dag(6, 4);
        let n = p.n();
        assert_rollup_matches_oracle(p, ramp_measure(n));
    }

    #[test]
    fn rollup_with_sparse_measures_treats_missing_as_identity() {
        let p = balanced_tree(3, 3);
        let n = p.n();
        let measure: Vec<Option<RollupValue>> = (0..n)
            .map(|i| {
                if i % 3 == 0 {
                    Some(RollupValue::Int(5))
                } else {
                    None
                }
            })
            .collect();
        assert_rollup_matches_oracle(p, measure);
    }

    // ---- the double-count class --------------------------------------------

    #[test]
    fn dag_rollup_counts_each_descendant_once_where_naive_path_sum_overcounts() {
        let p = layered_dag(6, 4);
        let n = p.n();
        let oracle_poset = p.clone();
        let measure = unit_measure(n);
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(measure.clone(), &[RollupOp::Sum]);

        // A naive sum that follows every path instead of the descendant set. On this DAG
        // it is strictly larger for at least one node — which is exactly the bug the chain
        // encoding exists to avoid, so the test asserts the trap is live before asserting
        // the index steps around it.
        fn naive_path_sum(p: &Poset, y: u32, measure: &[Option<RollupValue>]) -> i128 {
            let own = match measure[y as usize] {
                Some(RollupValue::Int(v)) => v,
                _ => 0,
            };
            own + p
                .children(y)
                .iter()
                .map(|&c| naive_path_sum(p, c, measure))
                .sum::<i128>()
        }

        let mut trap_fired = false;
        for y in 0..n as u32 {
            let exact = oracle::rollup(&oracle_poset, y, &measure, RollupOp::Sum);
            let naive = RollupValue::Int(naive_path_sum(&oracle_poset, y, &measure));
            if naive != exact {
                trap_fired = true;
            }
            assert_eq!(idx.rollup(y, RollupOp::Sum), Some(exact), "exact at {y}");
        }
        assert!(
            trap_fired,
            "fixture must actually over-count under a path sum, else the test proves nothing"
        );
    }

    #[test]
    fn diamond_rollup_does_not_double_count() {
        let p = Poset::from_edges(
            vec![
                (nid(3), nid(1)),
                (nid(3), nid(2)),
                (nid(1), nid(0)),
                (nid(2), nid(0)),
            ],
            std::iter::empty(),
        )
        .unwrap();
        let root = p.idx(nid(0)).unwrap();
        let n = p.n();
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(unit_measure(n), &[RollupOp::Sum]);
        // 4 nodes, 1 each — a path sum would report 5 because node 3 is reached twice.
        assert_eq!(idx.rollup(root, RollupOp::Sum), Some(RollupValue::Int(4)));
    }

    // ---- misc --------------------------------------------------------------

    #[test]
    fn lca_equals_the_oracle_in_both_encodings() {
        for p in [balanced_tree(3, 3), layered_dag(5, 4)] {
            let oracle_poset = p.clone();
            let idx = OehIndex::build(p).unwrap();
            for x in 0..oracle_poset.n() as u32 {
                for y in 0..oracle_poset.n() as u32 {
                    let mut got = idx.lowest_common_ancestors(x, y);
                    got.sort_unstable();
                    let want = oracle::lowest_common_ancestors(&oracle_poset, x, y);
                    assert_eq!(got, want, "lca({x}, {y}) in {:?} mode", idx.encoding());
                }
            }
        }
    }

    #[test]
    fn lca_across_disjoint_trees_is_empty() {
        let p = Poset::from_edges(vec![(nid(1), nid(0)), (nid(3), nid(2))], std::iter::empty())
            .unwrap();
        let (a, b) = (p.idx(nid(1)).unwrap(), p.idx(nid(3)).unwrap());
        let idx = OehIndex::build(p).unwrap();
        assert!(idx.lowest_common_ancestors(a, b).is_empty());
    }

    #[test]
    fn a_measure_update_matches_a_full_rebuild() {
        // The property that makes #351 safe: point-updating must land in exactly the state
        // a rebuild would have produced, for every node and every monoid.
        for p in [balanced_tree(4, 3), layered_dag(5, 4)] {
            let n = p.n();
            let oracle_poset = p.clone();
            let ops = [RollupOp::Sum, RollupOp::Min, RollupOp::Max];
            let mut measure = ramp_measure(n);

            let mut updated = OehIndex::build(p).unwrap();
            updated.set_measure(measure.clone(), &ops);

            // change a handful of nodes, including a clear and a set-from-absent
            let changes: Vec<(u32, Option<RollupValue>)> = vec![
                (0, Some(RollupValue::Int(1000))),
                ((n / 3) as u32, None),
                ((n / 2) as u32, Some(RollupValue::Int(-5))),
                ((n - 1) as u32, Some(RollupValue::Int(7))),
            ];
            for (i, v) in &changes {
                assert!(updated.update_measure(oracle_poset.node_at(*i), *v));
                measure[*i as usize] = *v;
            }

            let mut rebuilt = OehIndex::build(oracle_poset.clone()).unwrap();
            rebuilt.set_measure(measure.clone(), &ops);

            for op in ops {
                for y in 0..n as u32 {
                    assert_eq!(
                        updated.rollup(y, op),
                        rebuilt.rollup(y, op),
                        "{op:?} at {y} after point updates in {:?} mode",
                        updated.encoding()
                    );
                    // and both still match the brute-force oracle
                    assert_eq!(
                        updated.rollup(y, op),
                        Some(oracle::rollup(&oracle_poset, y, &measure, op)),
                        "{op:?} at {y} vs oracle"
                    );
                }
            }
        }
    }

    #[test]
    fn chain_topology_insert_and_delete_match_full_rebuild() {
        let original = layered_dag(3, 12);
        let mut updated = OehIndex::build(original.clone()).unwrap();
        assert_eq!(updated.encoding(), Encoding::Chain);
        updated.set_measure(unit_measure(original.n()), &[RollupOp::Sum]);

        // The bottom-layer node 3 is not reachable from the top-layer node 24 until this
        // edge is inserted. Its existing topological rank already respects child -> parent.
        let (child, parent) = (nid(24), nid(3));
        let mut edges = poset_edges(&original);
        edges.push((child, parent));
        let expected_poset = Poset::from_edges(edges.clone(), std::iter::empty()).unwrap();
        let mut expected = OehIndex::build(expected_poset).unwrap();
        expected.set_measure(unit_measure(expected.poset().n()), &[RollupOp::Sum]);

        assert!(updated.insert_covering_edge(child, parent));
        assert_same_answers(&updated, &expected);

        assert!(updated.remove_covering_edge(child, parent));
        let rebuilt_original = OehIndex::build(original).unwrap();
        let mut rebuilt_original = rebuilt_original;
        rebuilt_original.set_measure(unit_measure(rebuilt_original.poset().n()), &[RollupOp::Sum]);
        assert_same_answers(&updated, &rebuilt_original);
    }

    #[test]
    fn tree_topology_insert_converts_nested_set_to_near_tree() {
        let original = balanced_tree(3, 3);
        let mut updated = OehIndex::build(original.clone()).unwrap();
        assert_eq!(updated.encoding(), Encoding::NestedSet);
        updated.set_measure(ramp_measure(original.n()), &[RollupOp::Sum]);
        let (child, parent) = (nid(4), nid(2));
        let mut edges = poset_edges(&original);
        edges.push((child, parent));
        let expected_poset = Poset::from_edges(edges, std::iter::empty()).unwrap();
        let mut expected = OehIndex::build(expected_poset).unwrap();
        expected.set_measure(ramp_measure(expected.poset().n()), &[RollupOp::Sum]);

        assert!(updated.insert_covering_edge(child, parent));
        assert_eq!(updated.encoding(), Encoding::NearTree);
        assert_same_answers(&updated, &expected);

        assert!(updated.remove_covering_edge(child, parent));
        let mut rebuilt_original = OehIndex::build(original.clone()).unwrap();
        rebuilt_original.set_measure(ramp_measure(original.n()), &[RollupOp::Sum]);
        assert_same_answers(&updated, &rebuilt_original);
    }

    #[test]
    fn appending_a_new_parent_matches_a_full_rebuild_in_both_encodings() {
        for original in [balanced_tree(3, 3), layered_dag(3, 12)] {
            let mut updated = OehIndex::build(original.clone()).unwrap();
            let initial_measure = ramp_measure(original.n());
            updated.set_measure(initial_measure.clone(), &[RollupOp::Sum]);

            let child = original.node_at(0);
            let parent = nid(10_000);
            let parent_value = Some(RollupValue::Int(100));
            let mut edges = poset_edges(&original);
            edges.push((child, parent));
            let expected_poset = Poset::from_edges(edges, std::iter::empty()).unwrap();
            let mut expected_measure = initial_measure;
            expected_measure.push(parent_value);
            let mut expected = OehIndex::build(expected_poset).unwrap();
            expected.set_measure(expected_measure, &[RollupOp::Sum]);

            assert!(updated.insert_covering_edge_with_measure(child, parent, parent_value));
            assert_same_answers(&updated, &expected);
        }
    }

    #[test]
    fn a_measure_update_for_an_unknown_node_reports_failure() {
        let p = balanced_tree(2, 2);
        let n = p.n();
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(unit_measure(n), &[RollupOp::Sum]);
        assert!(
            !idx.update_measure(nid(9999), Some(RollupValue::Int(1))),
            "a node outside the hierarchy must report failure so the caller can invalidate"
        );
    }

    #[test]
    fn rollup_without_a_built_structure_returns_none() {
        let p = balanced_tree(2, 2);
        let n = p.n();
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(unit_measure(n), &[RollupOp::Sum]);
        assert!(idx.rollup(0, RollupOp::Max).is_none());
        assert!(!idx.has_rollup(RollupOp::Max));
        assert!(idx.has_rollup(RollupOp::Sum));
        assert!(idx.has_rollup(RollupOp::Count), "count is always available");
    }

    #[test]
    fn subsumes_by_node_id_reports_unknown_nodes_as_none() {
        let p = balanced_tree(2, 2);
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.subsumes_ids(nid(1), nid(0)), Some(true));
        assert_eq!(idx.subsumes_ids(nid(0), nid(1)), Some(false));
        assert_eq!(idx.subsumes_ids(nid(9999), nid(0)), None);
    }

    #[test]
    fn nested_set_costs_about_twelve_bytes_per_node_before_measures() {
        // 2 interval arrays + the rank inverse, all u32.
        let idx = OehIndex::build(balanced_tree(5, 3)).unwrap();
        assert_eq!(idx.bytes_per_node(), 12.0);
        assert_eq!(
            idx.rollup_bytes(),
            0,
            "no measure declared, no roll-up structures"
        );
    }

    #[test]
    fn min_max_now_costs_the_same_order_as_sum() {
        // Before #352 the MIN/MAX structure was a sparse table at O(n log n) and dwarfed
        // the Fenwick tree by more than 4x on this fixture. A segment tree is O(n), so the
        // two are now within a small constant of each other — that ratio is the fix.
        let p = balanced_tree(5, 3);
        let n = p.n();
        let mut sum_only = OehIndex::build(p).unwrap();
        sum_only.set_measure(unit_measure(n), &[RollupOp::Sum]);

        let p2 = balanced_tree(5, 3);
        let mut with_max = OehIndex::build(p2).unwrap();
        with_max.set_measure(unit_measure(n), &[RollupOp::Sum, RollupOp::Max]);

        assert_eq!(sum_only.structural_bytes(), with_max.structural_bytes());
        let max_only = with_max.rollup_bytes() - sum_only.rollup_bytes();
        assert!(
            max_only < 6 * sum_only.rollup_bytes(),
            "MIN/MAX ({max_only} B) should now be the same order as SUM ({} B), not O(n log n)",
            sum_only.rollup_bytes()
        );
        // and the split is still reported separately, which is what makes it checkable
        assert!(with_max.rollup_bytes() > sum_only.rollup_bytes());
    }

    fn diamond() -> Poset {
        Poset::from_edges(
            vec![
                (nid(3), nid(1)),
                (nid(3), nid(2)),
                (nid(1), nid(0)),
                (nid(2), nid(0)),
            ],
            std::iter::empty(),
        )
        .unwrap()
    }

    #[test]
    fn encoding_names_are_stable() {
        assert_eq!(Encoding::NestedSet.name(), "nested-set");
        assert_eq!(Encoding::Chain.name(), "chain");
        assert_eq!(Encoding::NearTree.name(), "near-tree");
    }

    #[test]
    fn forcing_nested_set_on_a_dag_is_refused() {
        assert_eq!(
            OehIndex::build_forced(diamond(), Encoding::NestedSet).unwrap_err(),
            HierarchyError::NotATree
        );
    }

    #[test]
    fn forced_encodings_update_and_report_like_a_rebuild() {
        for enc in [Encoding::NearTree, Encoding::Chain] {
            let oracle_poset = diamond();
            let n = oracle_poset.n();
            let mut idx = OehIndex::build_forced(diamond(), enc).unwrap();
            assert_eq!(idx.encoding(), enc);
            assert!(idx.structural_bytes() > 0, "{enc:?}");
            assert!(
                !idx.update_measure(nid(3), Some(RollupValue::Int(1))),
                "no measure attached yet"
            );

            let ops = [RollupOp::Sum, RollupOp::Max];
            let mut measure = unit_measure(n);
            idx.set_measure(measure.clone(), &ops);
            let leaf = oracle_poset.idx(nid(3)).unwrap();
            assert!(idx.update_measure(nid(3), Some(RollupValue::Int(10))));
            measure[leaf as usize] = Some(RollupValue::Int(10));
            for op in ops {
                for y in 0..n as u32 {
                    assert_eq!(
                        idx.rollup(y, op),
                        Some(oracle::rollup(&oracle_poset, y, &measure, op)),
                        "{op:?} at {y} in {enc:?}"
                    );
                }
            }
            match enc {
                // Near-tree folds the measure at query time and holds no range structure.
                Encoding::NearTree => assert_eq!(idx.rollup_bytes(), 0),
                _ => assert!(idx.rollup_bytes() > 0),
            }
            assert!(idx.bytes_per_node() > 0.0);
        }
    }

    #[test]
    fn lca_by_node_id() {
        let idx = OehIndex::build_forced(diamond(), Encoding::NearTree).unwrap();
        assert_eq!(
            idx.lowest_common_ancestors_ids(nid(1), nid(2)),
            Some(vec![nid(0)])
        );
        assert_eq!(
            idx.lowest_common_ancestors_ids(nid(3), nid(3)),
            Some(vec![nid(3)])
        );
        assert_eq!(idx.lowest_common_ancestors_ids(nid(1), nid(42)), None);
    }

    #[test]
    fn float_measures_update_through_the_fenwick_tree() {
        let p = balanced_tree(2, 2);
        let n = p.n();
        let oracle_poset = p.clone();
        let mut measure: Vec<Option<RollupValue>> = (0..n)
            .map(|i| Some(RollupValue::Float(i as f64 + 0.5)))
            .collect();
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(measure.clone(), &[RollupOp::Sum]);
        let changes = [
            (1u32, Some(RollupValue::Float(10.25))),
            (2u32, None),
            (3u32, Some(RollupValue::Int(4))),
        ];
        for (i, v) in changes {
            assert!(idx.update_measure(oracle_poset.node_at(i), v));
            measure[i as usize] = v;
        }
        for y in 0..n as u32 {
            let want = oracle::rollup(&oracle_poset, y, &measure, RollupOp::Sum)
                .as_f64()
                .unwrap();
            let got = idx.rollup(y, RollupOp::Sum).unwrap().as_f64().unwrap();
            assert!((got - want).abs() < 1e-9, "sum at {y}: {got} vs {want}");
        }
    }

    #[test]
    fn a_float_update_to_an_integer_index_is_not_truncated() {
        let p = balanced_tree(2, 2);
        let n = p.n();
        let oracle_poset = p.clone();
        let mut measure = unit_measure(n);
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(measure.clone(), &[RollupOp::Sum]);
        assert!(idx.update_measure(oracle_poset.node_at(1), Some(RollupValue::Float(2.5))));
        measure[1] = Some(RollupValue::Float(2.5));
        let root = oracle_poset.idx(nid(0)).unwrap();
        let want = oracle::rollup(&oracle_poset, root, &measure, RollupOp::Sum)
            .as_f64()
            .unwrap();
        let got = idx.rollup(root, RollupOp::Sum).unwrap().as_f64().unwrap();
        assert!((got - want).abs() < 1e-9, "sum at root: {got} vs {want}");
    }

    #[test]
    fn an_empty_poset_reports_zero_bytes_per_node() {
        let p = Poset::from_edges(Vec::<(NodeId, NodeId)>::new(), std::iter::empty()).unwrap();
        let idx = OehIndex::build(p).unwrap();
        assert_eq!(idx.bytes_per_node(), 0.0);
    }

    #[test]
    fn one_path_per_node_depends_on_the_pinned_root() {
        let p = diamond();
        let (root, left, leaf) = (
            p.idx(nid(0)).unwrap(),
            p.idx(nid(1)).unwrap(),
            p.idx(nid(3)).unwrap(),
        );
        let idx = OehIndex::build_forced(p, Encoding::NearTree).unwrap();
        assert!(
            !idx.subtree_has_one_path_per_node(root),
            "3 reaches 0 twice"
        );
        assert!(idx.subtree_has_one_path_per_node(left), "3 reaches 1 once");
        assert!(
            idx.subtree_has_one_path_per_node(leaf),
            "the multi-parent node itself"
        );
        let tree = OehIndex::build(balanced_tree(2, 2)).unwrap();
        assert!(
            tree.subtree_has_one_path_per_node(0),
            "a tree has no multi-parent node"
        );
    }

    #[test]
    fn an_integer_measure_set_on_a_node_that_had_none() {
        let p = balanced_tree(2, 2);
        let n = p.n();
        let oracle_poset = p.clone();
        let mut measure = unit_measure(n);
        measure[2] = None;
        let mut idx = OehIndex::build(p).unwrap();
        idx.set_measure(measure.clone(), &[RollupOp::Sum]);
        assert!(idx.update_measure(oracle_poset.node_at(2), Some(RollupValue::Int(9))));
        measure[2] = Some(RollupValue::Int(9));
        for y in 0..n as u32 {
            assert_eq!(
                idx.rollup(y, RollupOp::Sum),
                Some(oracle::rollup(&oracle_poset, y, &measure, RollupOp::Sum))
            );
        }
    }
}
