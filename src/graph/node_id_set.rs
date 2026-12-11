//! `NodeIdSet`: the set of nodes carrying one label, as a Roaring bitmap.
//!
//! This is the label index's posting list (#2488). It replaces two structures
//! that used to describe the same set: a `HashSet<NodeId>` (about 10 bytes per
//! member, hash-ordered, and a random probe per membership test), and a dense
//! `Vec<u64>` bitset built from it on demand for the expand's hot path (#730),
//! `N / 8` bytes per label and dropped wholesale on any label change. One
//! structure now answers membership, count, ordered iteration and
//! intersection, and a label change is a single-bit update.
//!
//! # Why `RoaringBitmap` and not `RoaringTreemap`
//!
//! `NodeId` is a `u64`, and `RoaringBitmap` holds `u32`. But a `NodeId` is an
//! index into `GraphStore::nodes`, a `Vec` with one slot per id, so a graph
//! whose ids pass `u32::MAX` would need four billion slots before holding a
//! single node there. Every id that occurs in practice fits in 32 bits.
//!
//! `RoaringTreemap` would cover the full range, at the price of a `BTreeMap`
//! probe for the high 32 bits on **every** membership test, and the expand
//! makes one of those per candidate edge (#730, #1812). So the 32-bit bitmap
//! takes every id that fits, and an ordered overflow set takes the rest. The
//! overflow is empty in any graph that fits in memory, costing one compare per
//! test, and it keeps the type correct for every `NodeId` the API accepts
//! rather than truncating one silently.
//!
//! # The dense view, for membership
//!
//! A Roaring probe is a binary search over the containers' keys and then,
//! in an array container, a binary search over up to 4,096 `u16`s. The expand
//! and the labelled degree count make one probe per edge walked, so that
//! search is multiplied by the edge count: measured, it cost 16.8x the
//! unlabelled walk where the old dense bitset cost 3-4x (#1812).
//!
//! So a set that is **dense** also keeps a plain `Vec<u64>` with one bit per
//! id below its largest member, and [`NodeIdSet::contains`] reads that: a
//! shift and a mask, as before. Unlike the old cache it is not derived on
//! demand and dropped on change; `insert` and `remove` update the bit in the
//! same call that updates the bitmap, so it cannot be stale.
//!
//! Dense means at least one member per 64 ids of range, so the view costs at
//! most 8 bytes per member, under the `HashSet`'s ~10. It is built when the
//! set becomes that dense, and dropped once it falls below half of that (one
//! member per 128 ids), so a set near the line does not rebuild on every
//! write. A sparse label -- a few members spread over a large id range --
//! keeps no view and is probed in the bitmap, where it is small.
//!
//! Iteration is in **ascending id** (#1364, #1448): the bitmap iterates in
//! order, and every overflow id is larger than every bitmap id.

use roaring::RoaringBitmap;
use std::collections::BTreeSet;

use super::types::NodeId;

/// A set of `NodeId`s, ascending on iteration. See the module docs.
#[derive(Debug, Clone, Default)]
pub struct NodeIdSet {
    /// Every member below `2^32`.
    low: RoaringBitmap,
    /// Members at or above `2^32`. Empty in practice.
    high: BTreeSet<u64>,
    /// `low` as one bit per id, while `low` is dense; see the module docs.
    /// When present it holds exactly the members of `low`.
    dense: Option<Vec<u64>>,
}

/// Equal when the members are: whether a dense view is held is a matter of
/// how the set got here, not of what it contains.
impl PartialEq for NodeIdSet {
    fn eq(&self, other: &Self) -> bool {
        self.low == other.low && self.high == other.high
    }
}

impl Eq for NodeIdSet {}

impl NodeIdSet {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn split(id: NodeId) -> Result<u32, u64> {
        let raw = id.as_u64();
        u32::try_from(raw).map_err(|_| raw)
    }

    /// Words a dense view needs to hold `max`.
    #[inline]
    fn words_for(max: u32) -> usize {
        max as usize / 64 + 1
    }

    /// Worth building: at least one member per 64 ids of range.
    #[inline]
    fn dense_enough_to_build(members: u64, words: usize) -> bool {
        words as u64 <= members
    }

    /// Worth keeping: at least one member per 128 ids of range.
    #[inline]
    fn dense_enough_to_keep(members: u64, words: usize) -> bool {
        words as u64 <= members.saturating_mul(2)
    }

    /// Build the dense view from the bitmap if the set is dense enough, and
    /// drop it otherwise.
    fn rebuild_dense(&mut self) {
        self.dense = match self.low.max() {
            Some(max) if Self::dense_enough_to_build(self.low.len(), Self::words_for(max)) => {
                let mut words = vec![0u64; Self::words_for(max)];
                for v in self.low.iter() {
                    words[v as usize / 64] |= 1u64 << (v % 64);
                }
                Some(words)
            }
            _ => None,
        };
    }

    /// Add `id`. `true` if it was not already present.
    pub fn insert(&mut self, id: NodeId) -> bool {
        let v = match Self::split(id) {
            Ok(v) => v,
            Err(v) => return self.high.insert(v),
        };
        if !self.low.insert(v) {
            return false;
        }
        let members = self.low.len();
        let need = Self::words_for(v);
        match &mut self.dense {
            Some(words) if need > words.len() && !Self::dense_enough_to_keep(members, need) => {
                // A member far past the rest: the view would be mostly zeros.
                self.dense = None;
            }
            Some(words) => {
                if need > words.len() {
                    words.resize(need, 0);
                }
                words[v as usize / 64] |= 1u64 << (v % 64);
            }
            None => {
                let max = self.low.max().unwrap_or(v);
                if Self::dense_enough_to_build(members, Self::words_for(max)) {
                    self.rebuild_dense();
                }
            }
        }
        true
    }

    /// Remove `id`. `true` if it was present.
    pub fn remove(&mut self, id: &NodeId) -> bool {
        let v = match Self::split(*id) {
            Ok(v) => v,
            Err(v) => return self.high.remove(&v),
        };
        if !self.low.remove(v) {
            return false;
        }
        let members = self.low.len();
        if let Some(words) = &mut self.dense {
            // In range: the view holds every member, and `v` was one.
            words[v as usize / 64] &= !(1u64 << (v % 64));
            if !Self::dense_enough_to_keep(members, words.len()) {
                self.dense = None;
            }
        }
        true
    }

    /// Whether `id` is a member. Takes a reference, as `HashSet::contains`
    /// did, so existing call sites read the same.
    ///
    /// The expand and the labelled degree count call this once per edge
    /// walked, so it is written to stay a shift and a mask on a dense set
    /// even in a debug build (#1812).
    #[inline]
    pub fn contains(&self, id: &NodeId) -> bool {
        let raw = id.0;
        if raw > u64::from(u32::MAX) {
            return self.high.contains(&raw);
        }
        match &self.dense {
            Some(words) => {
                let w = (raw >> 6) as usize;
                w < words.len() && (words[w] >> (raw & 63)) & 1 == 1
            }
            None => self.low.contains(raw as u32),
        }
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.low.len() as usize + self.high.len()
    }

    /// Whether the set has no members.
    pub fn is_empty(&self) -> bool {
        self.low.is_empty() && self.high.is_empty()
    }

    /// Every member, **in ascending id**.
    ///
    /// Yields `NodeId` by value: the bitmap holds no `NodeId` to borrow.
    pub fn iter(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.low
            .iter()
            .map(|v| NodeId::new(u64::from(v)))
            .chain(self.high.iter().map(|&v| NodeId::new(v)))
    }

    /// At most `k` members spread over the set, ascending and deterministic.
    ///
    /// The ranks are cut into `k` equal strata, `[i * len / k, (i + 1) *
    /// len / k)`, and one member is taken from each at an offset given by a
    /// hash of `i`. Each is found with a rank select rather than by walking
    /// the set, so it costs `O(k)` selects however large the set. Every
    /// member when `len <= k`.
    ///
    /// For sampling statistics. The lowest `k` ids would be the oldest
    /// nodes, and a property that varies with insertion order would be
    /// estimated from one end of its range. A fixed stride instead aliases
    /// with periodic data: 6,000 nodes sampled 1,000 ways is every 6th id, and
    /// on a property set to `id % 4` it never sees an odd value. The hashed
    /// offset breaks the period while the strata keep the spread.
    pub fn sample(&self, k: usize) -> impl Iterator<Item = NodeId> + '_ {
        let len = self.len();
        let take = len.min(k);
        let low_len = self.low.len();
        (0..take).filter_map(move |i| {
            let rank = if len <= k {
                i
            } else {
                // `u128` so `i * len` cannot overflow.
                let start = (i as u128 * len as u128) / k as u128;
                let end = ((i as u128 + 1) * len as u128) / k as u128;
                // `len > k`, so every stratum holds at least one rank.
                let width = (end - start).max(1);
                (start + u128::from(Self::mix(i as u64)) % width) as usize
            };
            if (rank as u64) < low_len {
                self.low
                    .select(rank as u32)
                    .map(|v| NodeId::new(u64::from(v)))
            } else {
                self.high
                    .iter()
                    .nth(rank - low_len as usize)
                    .map(|&v| NodeId::new(v))
            }
        })
    }

    /// SplitMix64's finaliser: a fixed, well-spread hash of a stratum index.
    #[inline]
    fn mix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    /// The members of every set in `sets`, ascending. Empty for no sets.
    ///
    /// A bitmap `AND` per set, smallest first, so the running result only
    /// shrinks and an empty one stops the loop early.
    pub fn intersection_of(sets: &[&NodeIdSet]) -> NodeIdSet {
        let mut order: Vec<&NodeIdSet> = sets.to_vec();
        order.sort_by_key(|s| s.len());
        let Some((first, rest)) = order.split_first() else {
            return NodeIdSet::new();
        };
        let mut out = NodeIdSet {
            low: first.low.clone(),
            high: first.high.clone(),
            dense: None,
        };
        for s in rest {
            if out.is_empty() {
                break;
            }
            out.low &= &s.low;
            if !out.high.is_empty() {
                out.high.retain(|v| s.high.contains(v));
            }
        }
        out.rebuild_dense();
        out
    }

    /// Re-encode the bitmap's containers in whichever form is smallest.
    ///
    /// Roaring converts array to bitset containers on its own as they fill,
    /// but builds **run** containers only when asked. A label loaded as a
    /// contiguous band of ids -- what a bulk import produces -- is one run per
    /// 65,536 ids once this is called, rather than an 8 KB bitset. Membership
    /// and iteration answer the same either way; only the size changes. The
    /// dense view, which membership reads, is untouched.
    pub fn optimize(&mut self) -> bool {
        self.low.optimize()
    }

    /// Whether membership is answered from the dense view. For tests and
    /// for the memory report's reader; the answers are the same either way.
    pub fn has_dense_view(&self) -> bool {
        self.dense.is_some()
    }

    /// Heap bytes held, for `GraphStore::memory_report`.
    pub fn heap_bytes(&self) -> usize {
        let s = self.low.statistics();
        // Container payloads, plus each container's key and header slot in
        // the bitmap's `Vec`.
        let containers =
            s.n_bytes_array_containers + s.n_bytes_run_containers + s.n_bytes_bitset_containers;
        let headers = u64::from(s.n_containers) * 32;
        // A `BTreeSet<u64>` entry is the key plus its share of a node.
        let high = self.high.len() * 2 * std::mem::size_of::<u64>();
        let dense = self
            .dense
            .as_ref()
            .map_or(0, |w| w.capacity() * std::mem::size_of::<u64>());
        (containers + headers) as usize + high + dense
    }
}

impl FromIterator<NodeId> for NodeIdSet {
    fn from_iter<I: IntoIterator<Item = NodeId>>(iter: I) -> Self {
        let mut s = NodeIdSet::new();
        s.extend(iter);
        s
    }
}

impl Extend<NodeId> for NodeIdSet {
    fn extend<I: IntoIterator<Item = NodeId>>(&mut self, iter: I) {
        for id in iter {
            self.insert(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn ids(v: &[u64]) -> Vec<NodeId> {
        v.iter().map(|&x| NodeId::new(x)).collect()
    }

    /// The model the set replaced: a `HashSet`, read back sorted.
    fn sorted(h: &HashSet<NodeId>) -> Vec<NodeId> {
        let mut v: Vec<NodeId> = h.iter().copied().collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn it_agrees_with_a_hash_set_under_inserts_and_removes() {
        let mut set = NodeIdSet::new();
        let mut model = HashSet::new();
        // A deterministic mix of inserts and removes over a range spanning
        // several containers, plus ids past u32::MAX.
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        for step in 0..20_000u64 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let id = if step % 97 == 0 {
                NodeId::new(u64::from(u32::MAX) + (x % 50))
            } else {
                NodeId::new(x % 300_000)
            };
            if x.is_multiple_of(3) {
                assert_eq!(set.remove(&id), model.remove(&id), "remove {id:?}");
            } else {
                assert_eq!(set.insert(id), model.insert(id), "insert {id:?}");
            }
            if step % 1_000 == 0 {
                assert_eq!(set.len(), model.len());
            }
        }
        assert_eq!(set.len(), model.len());
        assert_eq!(set.is_empty(), model.is_empty());
        assert_eq!(set.iter().collect::<Vec<_>>(), sorted(&model));
        for probe in (0..300_100u64).step_by(7) {
            let id = NodeId::new(probe);
            assert_eq!(set.contains(&id), model.contains(&id), "contains {probe}");
        }
    }

    #[test]
    fn iteration_is_ascending_across_the_u32_boundary() {
        let wide = u64::from(u32::MAX);
        let set: NodeIdSet = ids(&[wide + 5, 3, wide, 1, wide + 1, 70_000])
            .into_iter()
            .collect();
        assert_eq!(
            set.iter().collect::<Vec<_>>(),
            ids(&[1, 3, 70_000, wide, wide + 1, wide + 5])
        );
        assert!(set.contains(&NodeId::new(wide)));
        assert!(set.contains(&NodeId::new(wide + 1)));
        assert!(!set.contains(&NodeId::new(wide + 2)));
        assert_eq!(set.len(), 6);
    }

    #[test]
    fn intersection_matches_the_hash_set_intersection() {
        let wide = u64::from(u32::MAX);
        let a: NodeIdSet = ids(&[1, 2, 3, 100_000, 200_000, wide + 1, wide + 2])
            .into_iter()
            .collect();
        let b: NodeIdSet = ids(&[2, 3, 4, 200_000, wide + 2]).into_iter().collect();
        let c: NodeIdSet = ids(&[3, 200_000, 9, wide + 2, wide + 3])
            .into_iter()
            .collect();
        let got = NodeIdSet::intersection_of(&[&a, &b, &c]);
        assert_eq!(got.iter().collect::<Vec<_>>(), ids(&[3, 200_000, wide + 2]));
        assert!(NodeIdSet::intersection_of(&[]).is_empty());
        assert_eq!(NodeIdSet::intersection_of(&[&a]), a);
        let empty = NodeIdSet::new();
        assert!(NodeIdSet::intersection_of(&[&a, &empty]).is_empty());
    }

    #[test]
    fn optimize_changes_size_not_membership() {
        let mut set: NodeIdSet = (0..200_000u64).map(NodeId::new).collect();
        let before = set.heap_bytes();
        let members: Vec<NodeId> = set.iter().collect();
        set.optimize();
        assert_eq!(set.iter().collect::<Vec<_>>(), members);
        assert_eq!(set.len(), 200_000);
        assert!(set.contains(&NodeId::new(123_456)));
        // A contiguous band shrinks to runs: three full 64K bitsets (24 KB)
        // and a partial one become a handful of intervals.
        assert!(
            set.heap_bytes() < before,
            "{} !< {before}",
            set.heap_bytes()
        );
        // And still takes single-bit updates after it.
        assert!(set.remove(&NodeId::new(5)));
        assert!(!set.contains(&NodeId::new(5)));
        assert!(set.insert(NodeId::new(5)));
        assert_eq!(set.len(), 200_000);
    }

    #[test]
    fn the_dense_view_follows_every_write() {
        // The view must hold exactly the bitmap's members at every step: a
        // probe reads it and nothing else. Walk the set across the build and
        // drop thresholds in both directions and check every id each time.
        let mut set = NodeIdSet::new();
        let mut model = HashSet::new();
        let check = |set: &NodeIdSet, model: &HashSet<NodeId>, at: &str| {
            for probe in 0..5_000u64 {
                let id = NodeId::new(probe);
                assert_eq!(set.contains(&id), model.contains(&id), "{at}: {probe}");
            }
            assert_eq!(set.len(), model.len(), "{at}");
        };
        for x in 0..1_000u64 {
            set.insert(NodeId::new(x));
            model.insert(NodeId::new(x));
        }
        assert!(set.has_dense_view(), "a contiguous band is dense");
        check(&set, &model, "band");

        // Thin it out: the view stays until under one member per 128 ids.
        for x in (0..1_000u64).filter(|x| x % 50 != 0) {
            set.remove(&NodeId::new(x));
            model.remove(&NodeId::new(x));
        }
        check(&set, &model, "thinned");
        for x in (0..1_000u64).filter(|x| x % 200 != 0) {
            set.remove(&NodeId::new(x));
            model.remove(&NodeId::new(x));
        }
        assert!(!set.has_dense_view(), "5 members over 1,000 ids is sparse");
        check(&set, &model, "sparse");

        // Refill: the view comes back, built from the bitmap.
        for x in 0..2_000u64 {
            set.insert(NodeId::new(x));
            model.insert(NodeId::new(x));
        }
        assert!(set.has_dense_view());
        check(&set, &model, "refilled");

        // One member far past the rest drops the view rather than growing it.
        set.insert(NodeId::new(10_000_000));
        model.insert(NodeId::new(10_000_000));
        assert!(!set.has_dense_view());
        check(&set, &model, "outlier");
        assert!(set.contains(&NodeId::new(10_000_000)));

        // Removing every member leaves an empty set that answers no.
        for x in model.drain() {
            set.remove(&x);
        }
        assert!(set.is_empty());
        assert!(!set.has_dense_view());
        check(&set, &model, "empty");
    }

    #[test]
    fn equality_ignores_the_dense_view() {
        let a: NodeIdSet = (0..100u64).map(NodeId::new).collect();
        let mut b = a.clone();
        b.insert(NodeId::new(1_000_000));
        b.remove(&NodeId::new(1_000_000));
        assert_eq!(a.has_dense_view(), !b.has_dense_view());
        assert_eq!(a, b);
    }

    #[test]
    fn a_sample_is_spread_over_the_whole_set() {
        let wide = u64::from(u32::MAX);
        let set: NodeIdSet = (0..20_000u64)
            .map(|x| x * 3)
            .chain([wide + 1, wide + 2])
            .map(NodeId::new)
            .collect();
        let got: Vec<NodeId> = set.sample(1_000).collect();
        assert_eq!(got.len(), 1_000);
        assert!(got.windows(2).all(|w| w[0] < w[1]), "ascending, no repeats");
        assert!(got.iter().all(|id| set.contains(id)));
        // One per stratum of 20 ranks (60 ids): the first is in the lowest
        // stratum and the last in the highest, not the thousandth-smallest.
        assert!(got[0].as_u64() < 60, "{:?}", got[0]);
        assert!(got[999].as_u64() >= 59_940, "{:?}", got[999]);
        // Deterministic: the same set samples the same members.
        assert_eq!(set.sample(1_000).collect::<Vec<_>>(), got);
        // A set no larger than k is returned whole.
        let small: NodeIdSet = ids(&[4, 9, wide + 7]).into_iter().collect();
        assert_eq!(
            small.sample(1_000).collect::<Vec<_>>(),
            ids(&[4, 9, wide + 7])
        );
        assert_eq!(NodeIdSet::new().sample(10).count(), 0);
    }

    #[test]
    fn a_sample_does_not_alias_with_periodic_data() {
        // 6,000 ids sampled 1,000 ways: a fixed stride of 6 sees only even
        // residues mod 4, so `g = id % 4` estimated `g = 1` at zero.
        let set: NodeIdSet = (0..6_000u64).map(NodeId::new).collect();
        let mut by_residue = [0usize; 4];
        for id in set.sample(1_000) {
            by_residue[(id.as_u64() % 4) as usize] += 1;
        }
        for (r, &n) in by_residue.iter().enumerate() {
            assert!((150..=350).contains(&n), "residue {r}: {by_residue:?}");
        }
    }
}
