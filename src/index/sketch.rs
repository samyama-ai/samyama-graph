//! Approximate aggregates: HyperLogLog distinct counts, t-digest quantiles
//! (NDS-10).
//!
//! `count(DISTINCT x)` and `percentileCont(x, 0.95)` both keep every value they
//! see. That is exact and it is linear in the data, which is the wrong trade
//! when the question is "roughly how many" over a column with a hundred million
//! rows. These answer the same questions in bounded memory, and the error is
//! stated rather than implied.
//!
//! # Why the hash is ours and not `DefaultHasher`
//!
//! `std::collections::hash_map::DefaultHasher` is SipHash with a fixed key, and
//! its output is explicitly **not** guaranteed stable across Rust releases.
//! A HyperLogLog is a function of its hash: change the hash and the same data
//! gives a different estimate. That would make the result irreproducible across
//! toolchains for no benefit, and irreproducible in a way nothing would report
//! — the number would simply be a bit different. So [`hash64`] is a fixed
//! FNV-1a/splitmix construction written out here, where it can be read.

use crate::graph::PropertyValue;

/// FNV-1a over the bytes, finished with splitmix64.
///
/// FNV alone has poor avalanche in the high bits, and HyperLogLog reads the
/// **top** `p` bits for the register index and counts leading zeros in the
/// rest — so a hash whose high bits move sluggishly puts most values in a few
/// registers and the estimate is quietly wrong. The splitmix finalizer fixes
/// the avalanche.
pub fn hash64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // splitmix64 finalizer
    let mut z = h.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A property value's bytes for hashing.
///
/// Type-tagged, so the integer `1` and the string `"1"` are different values —
/// which is what `count(DISTINCT)` says they are. Without the tag the
/// approximate count would disagree with the exact one on a column holding
/// both, and only on such a column, which is the hardest kind of disagreement
/// to find.
fn value_bytes(v: &PropertyValue) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    match v {
        PropertyValue::Null => out.push(0),
        PropertyValue::Boolean(b) => {
            out.push(1);
            out.push(*b as u8);
        }
        PropertyValue::Integer(i) => {
            out.push(2);
            out.extend_from_slice(&i.to_le_bytes());
        }
        PropertyValue::Float(f) => {
            out.push(3);
            // A float that is exactly an integer hashes as the integer, because
            // Cypher compares 1 and 1.0 as equal and a DISTINCT count that
            // disagreed with `=` would be wrong about its own question.
            if f.fract() == 0.0 && f.is_finite() && *f >= i64::MIN as f64 && *f <= i64::MAX as f64 {
                out.clear();
                out.push(2);
                out.extend_from_slice(&(*f as i64).to_le_bytes());
            } else {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        PropertyValue::String(s) => {
            out.push(4);
            out.extend_from_slice(s.as_bytes());
        }
        other => {
            out.push(5);
            out.extend_from_slice(other.to_string().as_bytes());
        }
    }
    out
}

/// HyperLogLog with `p = 14` (16,384 registers, 16 KB).
///
/// Standard error is `1.04 / sqrt(m)` ≈ **0.81%**. That is the figure to quote;
/// the estimate for any one input is not guaranteed within it, and the error is
/// a property of the distribution of estimates, not a bound.
#[derive(Debug, Clone)]
pub struct HyperLogLog {
    registers: Vec<u8>,
}

const P: u32 = 14;
const M: usize = 1 << P;

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

impl HyperLogLog {
    pub fn new() -> Self {
        Self {
            registers: vec![0; M],
        }
    }

    pub fn add(&mut self, v: &PropertyValue) {
        // Null is not a value `count(DISTINCT)` counts, and adding it would
        // make the approximate count one higher than the exact one on any
        // column with a missing entry.
        if matches!(v, PropertyValue::Null) {
            return;
        }
        self.add_hash(hash64(&value_bytes(v)));
    }

    fn add_hash(&mut self, h: u64) {
        let idx = (h >> (64 - P)) as usize;
        // Leading zeros of the remaining bits, plus one. The `| 1` guards the
        // all-zero tail, where `leading_zeros` would return the full width and
        // the register would saturate on one unlucky value.
        let rest = (h << P) | (1 << (P - 1));
        let rank = rest.leading_zeros() as u8 + 1;
        if rank > self.registers[idx] {
            self.registers[idx] = rank;
        }
    }

    /// Merge another sketch. Two HLLs over the same hash merge exactly — this
    /// is the property that makes the aggregate parallelisable, and it is why
    /// the register array is the whole state.
    pub fn merge(&mut self, other: &HyperLogLog) {
        for (a, b) in self.registers.iter_mut().zip(&other.registers) {
            if *b > *a {
                *a = *b;
            }
        }
    }

    pub fn estimate(&self) -> u64 {
        let m = M as f64;
        let sum: f64 = self.registers.iter().map(|&r| 2f64.powi(-(r as i32))).sum();
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let raw = alpha * m * m / sum;

        let zeros = self.registers.iter().filter(|&&r| r == 0).count();
        if raw <= 2.5 * m && zeros > 0 {
            // Linear counting for small cardinalities. Without it the raw
            // estimator is badly biased below roughly `2.5m`, and the bias
            // shows up as a distinct count of ~12,000 on a table with 3 rows,
            // which is the kind of wrong that is noticed immediately and then
            // distrusted forever.
            (m * (m / zeros as f64).ln()).round() as u64
        } else {
            raw.round() as u64
        }
    }
}

/// One centroid: a mean and the number of points it stands for.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Centroid {
    mean: f64,
    weight: f64,
}

/// A t-digest: quantiles in bounded memory, accurate at the tails.
///
/// The property that makes it worth having over a fixed-size sample: centroids
/// near q=0 and q=1 are kept small and centroids near the median are allowed to
/// grow, so **p99 is accurate where it matters** and the median is approximate
/// where nobody minds. A uniform sample has the opposite behaviour, and a
/// latency p99 is the number people actually ask for.
#[derive(Debug, Clone)]
pub struct TDigest {
    buffer: Vec<f64>,
    centroids: Vec<Centroid>,
    count: f64,
    compression: f64,
}

impl Default for TDigest {
    fn default() -> Self {
        Self::new(100.0)
    }
}

impl TDigest {
    pub fn new(compression: f64) -> Self {
        Self {
            buffer: Vec::new(),
            centroids: Vec::new(),
            count: 0.0,
            compression,
        }
    }

    pub fn add(&mut self, x: f64) {
        if !x.is_finite() {
            return;
        }
        self.buffer.push(x);
        self.count += 1.0;
        if self.buffer.len() >= 1000 {
            self.flush();
        }
    }

    pub fn len(&self) -> f64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0.0
    }

    fn flush(&mut self) {
        if self.buffer.is_empty() {
            return;
        }
        let mut all: Vec<Centroid> = self
            .buffer
            .drain(..)
            .map(|mean| Centroid { mean, weight: 1.0 })
            .chain(self.centroids.drain(..))
            .collect();
        all.sort_by(|a, b| {
            a.mean
                .partial_cmp(&b.mean)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        let total: f64 = all.iter().map(|c| c.weight).sum();
        let mut merged: Vec<Centroid> = Vec::with_capacity(all.len());
        let mut so_far = 0.0f64;

        for c in all {
            match merged.last_mut() {
                None => merged.push(c),
                Some(last) => {
                    // The scale function. `q * (1 - q)` is why the tails stay
                    // fine-grained: it goes to zero at both ends, so the
                    // allowed weight of a centroid there goes to zero too,
                    // while centroids near the median may absorb the most.
                    let q = (so_far + last.weight / 2.0) / total;
                    let limit = 4.0 * total * q * (1.0 - q) / self.compression;
                    if last.weight + c.weight <= limit.max(1.0) {
                        let w = last.weight + c.weight;
                        last.mean = (last.mean * last.weight + c.mean * c.weight) / w;
                        last.weight = w;
                    } else {
                        so_far += last.weight;
                        merged.push(c);
                    }
                }
            }
        }
        self.centroids = merged;
    }

    /// Fold another digest in.
    ///
    /// Concatenates both centroid sets and re-compresses, which is the only
    /// correct way: centroids carry weights, so appending the other digest's
    /// *points* is not available -- they no longer exist as points. Grouped
    /// aggregation merges partial aggregates, so without this a
    /// `RETURN key, approx.percentile(...)` would combine nothing.
    pub fn merge(&mut self, other: &TDigest) {
        self.flush();
        let mut theirs = other.clone();
        theirs.flush();
        self.centroids.extend(theirs.centroids);
        self.count += theirs.count;
        // Re-compress through the same path, by pushing the centroids back
        // through `flush`'s merge loop with an empty buffer.
        let pending = std::mem::take(&mut self.buffer);
        self.buffer = pending;
        self.recompress();
    }

    fn recompress(&mut self) {
        // `flush` handles an empty buffer by returning early, so drive the
        // merge directly with a sentinel push and removal would be worse than
        // sorting here: sort the centroids and run the same scale function.
        let mut all = std::mem::take(&mut self.centroids);
        all.sort_by(|a, b| {
            a.mean
                .partial_cmp(&b.mean)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let total: f64 = all.iter().map(|c| c.weight).sum();
        let mut merged: Vec<Centroid> = Vec::with_capacity(all.len());
        let mut so_far = 0.0f64;
        for c in all {
            match merged.last_mut() {
                None => merged.push(c),
                Some(last) => {
                    let q = (so_far + last.weight / 2.0) / total;
                    let limit = 4.0 * total * q * (1.0 - q) / self.compression;
                    if last.weight + c.weight <= limit.max(1.0) {
                        let w = last.weight + c.weight;
                        last.mean = (last.mean * last.weight + c.mean * c.weight) / w;
                        last.weight = w;
                    } else {
                        so_far += last.weight;
                        merged.push(c);
                    }
                }
            }
        }
        self.centroids = merged;
    }

    /// The value at quantile `q` in `[0, 1]`, interpolating between centroids.
    pub fn quantile(&mut self, q: f64) -> Option<f64> {
        self.flush();
        if self.centroids.is_empty() {
            return None;
        }
        let q = q.clamp(0.0, 1.0);
        let total: f64 = self.centroids.iter().map(|c| c.weight).sum();
        let target = q * total;

        let mut so_far = 0.0;
        for (i, c) in self.centroids.iter().enumerate() {
            let centre = so_far + c.weight / 2.0;
            if target <= centre {
                if i == 0 {
                    return Some(c.mean);
                }
                let prev = &self.centroids[i - 1];
                let prev_centre = so_far - prev.weight / 2.0;
                let span = centre - prev_centre;
                if span <= 0.0 {
                    return Some(c.mean);
                }
                let t = (target - prev_centre) / span;
                return Some(prev.mean + t * (c.mean - prev.mean));
            }
            so_far += c.weight;
        }
        self.centroids.last().map(|c| c.mean)
    }
}

// ── Multi-Column Joint Correlation Sketches (#2583) ─────────────────────────

const JOINT_CMS_ROWS: usize = 4;
const JOINT_CMS_WIDTH: usize = 256;
const MAX_JOINT_MCV: usize = 32;

const JOINT_SEEDS: [u64; JOINT_CMS_ROWS] = [
    0x9e37_79b9_7f4a_7c15,
    0xbf58_476d_1ce4_e5b9,
    0x94d0_49bb_1331_11eb,
    0xd6e8_feb8_6659_fd93,
];

fn joint_pair_bytes(a: &PropertyValue, b: &PropertyValue) -> Vec<u8> {
    let ba = value_bytes(a);
    let bb = value_bytes(b);
    let mut out = Vec::with_capacity(ba.len() + bb.len() + 8);
    out.extend_from_slice(&(ba.len() as u32).to_le_bytes());
    out.extend_from_slice(&ba);
    out.extend_from_slice(&(bb.len() as u32).to_le_bytes());
    out.extend_from_slice(&bb);
    out
}

fn cms_slot(pair_hash: u64, row: usize) -> usize {
    let mut z = pair_hash ^ JOINT_SEEDS[row];
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((z ^ (z >> 31)) as usize) & (JOINT_CMS_WIDTH - 1)
}

/// Bounded-memory 2-column correlation sketch combining:
/// - exact top-32 heavy-hitter `(PropertyValue, PropertyValue)` pair frequencies,
/// - a deterministic 4x256 Count-Min Sketch (4 KB) for tail pair counts, and
/// - a [`HyperLogLog`] over joint non-null pairs.
///
/// Captures functional dependencies and correlation in compound `WHERE n.a = x
/// AND n.b = y` predicates where single-column independence (`P(A) * P(B)`)
/// underestimates selectivity by orders of magnitude (#2583).
#[derive(Debug, Clone)]
pub struct JointPropertySketch {
    total_rows: u64,
    non_null_pairs: u64,
    joint_hll: HyperLogLog,
    cms: [[u32; JOINT_CMS_WIDTH]; JOINT_CMS_ROWS],
    most_common_pairs: Vec<((PropertyValue, PropertyValue), f64)>,
}

impl JointPropertySketch {
    /// Build a joint sketch from `(val_a, val_b)` observations across `total_rows`
    /// sampled entities of a label.
    pub fn build(samples: &[(PropertyValue, PropertyValue)], total_rows: usize) -> Self {
        use std::collections::HashMap;

        let mut joint_hll = HyperLogLog::new();
        let mut cms = [[0u32; JOINT_CMS_WIDTH]; JOINT_CMS_ROWS];
        let mut non_null_pairs = 0u64;
        // Count exact frequencies within the bounded sample by deterministic hash + verify
        let mut pair_counts: HashMap<Vec<u8>, ((PropertyValue, PropertyValue), u64)> =
            HashMap::new();

        for (a, b) in samples {
            if matches!(a, PropertyValue::Null) || matches!(b, PropertyValue::Null) {
                continue;
            }
            non_null_pairs += 1;
            let bytes = joint_pair_bytes(a, b);
            let h = hash64(&bytes);
            joint_hll.add_hash(h);
            for row in 0..JOINT_CMS_ROWS {
                let col = cms_slot(h, row);
                cms[row][col] = cms[row][col].saturating_add(1);
            }
            pair_counts
                .entry(bytes)
                .and_modify(|e| e.1 += 1)
                .or_insert_with(|| ((a.clone(), b.clone()), 1));
        }

        let denom = (total_rows.max(1)) as f64;
        let mut ranked: Vec<(Vec<u8>, (PropertyValue, PropertyValue), u64)> = pair_counts
            .into_iter()
            .map(|(k, (pair, c))| (k, pair, c))
            .collect();
        // Sort descending by count, breaking ties deterministically on serialized bytes.
        ranked.sort_by(|x, y| y.2.cmp(&x.2).then_with(|| x.0.cmp(&y.0)));
        let most_common_pairs = ranked
            .into_iter()
            .take(MAX_JOINT_MCV)
            .map(|(_, pair, c)| (pair, (c as f64 / denom).clamp(0.0, 1.0)))
            .collect();

        Self {
            total_rows: total_rows as u64,
            non_null_pairs,
            joint_hll,
            cms,
            most_common_pairs,
        }
    }

    /// Estimated number of distinct non-null `(a, b)` value pairs.
    pub fn estimated_distinct_pairs(&self) -> u64 {
        self.joint_hll.estimate()
    }

    /// Estimate `P(prop_a = val_a AND prop_b = val_b)` over all rows of the label.
    pub fn estimate_joint_equality(&self, val_a: &PropertyValue, val_b: &PropertyValue) -> f64 {
        if self.total_rows == 0
            || self.non_null_pairs == 0
            || matches!(val_a, PropertyValue::Null)
            || matches!(val_b, PropertyValue::Null)
        {
            return 0.0;
        }
        let target_bytes = joint_pair_bytes(val_a, val_b);
        for ((pa, pb), freq) in &self.most_common_pairs {
            if joint_pair_bytes(pa, pb) == target_bytes {
                return *freq;
            }
        }

        let denom = self.total_rows as f64;
        let h = hash64(&target_bytes);
        let cms_min = (0..JOINT_CMS_ROWS)
            .map(|r| self.cms[r][cms_slot(h, r)])
            .min()
            .unwrap_or(0) as f64;

        let distinct = self.joint_hll.estimate().max(1) as usize;
        let mcv_mass: f64 = self.most_common_pairs.iter().map(|(_, f)| *f).sum();
        let non_null_frac = (self.non_null_pairs as f64 / denom).clamp(0.0, 1.0);
        let residual_mass = (non_null_frac - mcv_mass).max(0.0);
        let rem_distinct = distinct.saturating_sub(self.most_common_pairs.len());

        if rem_distinct == 0 {
            // Every distinct pair observed in the sample is already in `most_common_pairs`.
            // Guard against unseen rare pairs with a small positive floor bounded by CMS.
            let floor = (0.5 / denom).min(non_null_frac);
            return if cms_min == 0.0 {
                floor * 0.1
            } else {
                (cms_min / denom).min(floor)
            };
        }

        let uniform_tail = residual_mass / rem_distinct as f64;
        if cms_min == 0.0 {
            (uniform_tail * 0.25).max(1.0 / (denom * 10.0))
        } else {
            (cms_min / denom).min(uniform_tail.max(1.0 / denom))
        }
    }
}

/// Collection of 2-column [`JointPropertySketch`]es keyed by `(Label, prop_a, prop_b)`
/// with canonicalized `prop_a < prop_b` (#2583).
#[derive(Debug, Clone, Default)]
pub struct CorrelationSketchSet {
    pairs: std::collections::HashMap<(crate::graph::Label, String, String), JointPropertySketch>,
}

#[cfg(test)]
thread_local! {
    /// Whole-store sketch builds on this thread.
    static STORE_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl CorrelationSketchSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    /// Insert a joint sketch for `(label, prop_a, prop_b)`. If `prop_a > prop_b`,
    /// callers should swap the sample columns before building or use [`Self::build_from_store`].
    pub fn insert(
        &mut self,
        label: crate::graph::Label,
        prop_a: impl Into<String>,
        prop_b: impl Into<String>,
        sketch: JointPropertySketch,
    ) {
        let a = prop_a.into();
        let b = prop_b.into();
        if a < b {
            self.pairs.insert((label, a, b), sketch);
        } else if b < a {
            self.pairs.insert((label, b, a), sketch);
        }
    }

    /// Query joint selectivity `P(prop_a = val_a AND prop_b = val_b)` on `label`.
    pub fn estimate_pair_equality(
        &self,
        label: &crate::graph::Label,
        prop_a: &str,
        val_a: &PropertyValue,
        prop_b: &str,
        val_b: &PropertyValue,
    ) -> Option<f64> {
        if prop_a == prop_b {
            return None;
        }
        if prop_a < prop_b {
            let sk = self.pairs.get(&(label.clone(), prop_a.to_string(), prop_b.to_string()))?;
            Some(sk.estimate_joint_equality(val_a, val_b))
        } else {
            let sk = self.pairs.get(&(label.clone(), prop_b.to_string(), prop_a.to_string()))?;
            Some(sk.estimate_joint_equality(val_b, val_a))
        }
    }

    /// Build pairwise correlation sketches for labels in `store` by sampling up to
    /// `max_sample_per_label` nodes and up to `max_props_per_label` sorted property keys.
    pub fn build_from_store(
        store: &crate::graph::GraphStore,
        max_sample_per_label: usize,
    ) -> Self {
        #[cfg(test)]
        STORE_BUILDS.with(|n| n.set(n.get() + 1));
        let mut set = Self::new();
        let cap = max_sample_per_label.max(1);
        const MAX_PROPS: usize = 6;

        for label in store.all_labels() {
            let ids = store.node_ids_by_label(label, Some(cap));
            if ids.len() < 2 {
                continue;
            }
            // Discover property keys from the first few sampled nodes deterministically.
            let mut key_set = std::collections::BTreeSet::new();
            for &nid in ids.iter().take(8) {
                for k in store.node_properties_full(nid).into_keys() {
                    key_set.insert(k);
                }
            }
            let keys: Vec<String> = key_set.into_iter().take(MAX_PROPS).collect();
            if keys.len() < 2 {
                continue;
            }

            for i in 0..keys.len() {
                for j in (i + 1)..keys.len() {
                    let ka = &keys[i];
                    let kb = &keys[j];
                    let mut samples = Vec::with_capacity(ids.len());
                    for &nid in &ids {
                        let va = store.node_property(nid, ka).unwrap_or(PropertyValue::Null);
                        let vb = store.node_property(nid, kb).unwrap_or(PropertyValue::Null);
                        samples.push((va, vb));
                    }
                    let sk = JointPropertySketch::build(&samples, ids.len());
                    set.pairs
                        .insert((label.clone(), ka.clone(), kb.clone()), sk);
                }
            }
        }
        set
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(i: i64) -> PropertyValue {
        PropertyValue::Integer(i)
    }

    #[test]
    fn planning_a_match_does_not_sample_the_store() {
        let mut store = crate::graph::GraphStore::new();
        for i in 0..4 {
            let n = store.create_node("P");
            store.set_node_property("default", n, "a", int(i)).unwrap();
            store.set_node_property("default", n, "b", int(i)).unwrap();
        }
        let before = STORE_BUILDS.with(|n| n.get());
        let out = crate::query::QueryEngine::new()
            .execute("CYPHER planner=cost MATCH (p:P) WHERE p.a = 1 AND p.b = 1 RETURN p", &store)
            .unwrap();
        assert_eq!(out.records.len(), 1);
        assert_eq!(STORE_BUILDS.with(|n| n.get()), before);
    }

    #[test]
    fn the_hash_is_written_down_and_stable() {
        // Pinned, because a HyperLogLog is a function of its hash: change the
        // hash and the same data gives a different estimate, with nothing to
        // report that anything moved. `DefaultHasher` is explicitly not stable
        // across Rust releases, which is why this one exists.
        // Cross-checked against an independent Python implementation of the
        // same construction, not copied out of the Rust output -- a constant
        // taken from the code it guards pins a typo as readily as a value.
        assert_eq!(hash64(b""), 14087677454934409008);
        assert_eq!(hash64(b"a"), 6857225946766476583);
        assert_ne!(hash64(b"a"), hash64(b"b"));
    }

    #[test]
    fn a_small_cardinality_is_exact_enough_to_trust() {
        // Linear counting's job. The raw HLL estimator is badly biased here and
        // would report thousands for a handful of values.
        for n in [1u64, 3, 10, 100] {
            let mut h = HyperLogLog::new();
            for i in 0..n {
                h.add(&int(i as i64));
            }
            let e = h.estimate();
            assert!(
                e.abs_diff(n) <= 1,
                "n={n} estimated {e}; small cardinalities must be near-exact"
            );
        }
    }

    #[test]
    fn a_large_cardinality_is_within_the_stated_error() {
        // 0.81% standard error at p=14. Asserted at 3x that: a tighter bound
        // would be asserting the distribution's tail rather than its spread,
        // and would fail on an unlucky input for no reason anyone could act on.
        let mut h = HyperLogLog::new();
        let n = 100_000u64;
        for i in 0..n {
            h.add(&PropertyValue::String(format!("value-{i}")));
        }
        let e = h.estimate() as f64;
        let err = (e - n as f64).abs() / n as f64;
        assert!(
            err < 0.025,
            "estimated {e} for {n}, error {:.3}%",
            err * 100.0
        );
    }

    #[test]
    fn duplicates_do_not_move_the_estimate() {
        let mut h = HyperLogLog::new();
        for _ in 0..10_000 {
            h.add(&int(7));
        }
        assert_eq!(h.estimate(), 1);
    }

    #[test]
    fn null_is_not_counted() {
        // `count(DISTINCT x)` does not count nulls. An approximate count that
        // did would be one higher than the exact one on any column with a
        // missing entry.
        let mut h = HyperLogLog::new();
        h.add(&PropertyValue::Null);
        assert_eq!(h.estimate(), 0);
    }

    #[test]
    fn an_integer_and_the_string_of_it_are_different_values() {
        let mut h = HyperLogLog::new();
        h.add(&int(1));
        h.add(&PropertyValue::String("1".into()));
        assert_eq!(h.estimate(), 2);
    }

    #[test]
    fn a_whole_float_and_the_integer_are_the_same_value() {
        // Cypher compares `1` and `1.0` as equal, so a DISTINCT count that
        // separated them would disagree with `=` about its own question.
        let mut h = HyperLogLog::new();
        h.add(&int(1));
        h.add(&PropertyValue::Float(1.0));
        assert_eq!(h.estimate(), 1);
    }

    #[test]
    fn merging_two_sketches_matches_one_over_both() {
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        let mut both = HyperLogLog::new();
        for i in 0..5_000i64 {
            a.add(&int(i));
            both.add(&int(i));
        }
        for i in 2_500..8_000i64 {
            b.add(&int(i));
            both.add(&int(i));
        }
        a.merge(&b);
        assert_eq!(a.estimate(), both.estimate(), "merge must be exact");
    }

    #[test]
    fn a_quantile_lands_near_the_exact_one() {
        let mut d = TDigest::new(100.0);
        let values: Vec<f64> = (1..=10_000).map(|i| i as f64).collect();
        for v in &values {
            d.add(*v);
        }
        for (q, exact) in [(0.5, 5000.0), (0.95, 9500.0), (0.99, 9900.0)] {
            let got = d.quantile(q).unwrap();
            let err = (got - exact).abs() / exact;
            assert!(
                err < 0.01,
                "q={q}: got {got}, exact {exact}, error {:.3}",
                err
            );
        }
    }

    #[test]
    fn the_tails_are_more_accurate_than_the_middle() {
        // The reason to use a t-digest rather than a fixed-size sample. If this
        // ever stops holding, the scale function has been broken and the
        // structure has become an expensive sample.
        let mut d = TDigest::new(100.0);
        for i in 1..=100_000 {
            d.add(i as f64);
        }
        let p999 = d.quantile(0.999).unwrap();
        let err_tail = (p999 - 99_900.0).abs() / 99_900.0;
        assert!(err_tail < 0.002, "p99.9 error {:.4}", err_tail);
    }

    #[test]
    fn merging_two_digests_is_close_to_one_over_both() {
        // Grouped aggregation merges partial aggregates; without this a
        // `RETURN key, approx.percentile(...)` combines nothing.
        let mut a = TDigest::new(100.0);
        let mut b = TDigest::new(100.0);
        let mut both = TDigest::new(100.0);
        for i in 1..=5_000 {
            a.add(i as f64);
            both.add(i as f64);
        }
        for i in 5_001..=10_000 {
            b.add(i as f64);
            both.add(i as f64);
        }
        a.merge(&b);
        for q in [0.5, 0.95, 0.99] {
            let m = a.quantile(q).unwrap();
            let o = both.quantile(q).unwrap();
            assert!((m - o).abs() / o < 0.02, "q={q}: merged {m}, single {o}");
        }
        assert_eq!(a.len(), 10_000.0);
    }

    #[test]
    fn min_and_max_are_the_actual_extremes() {
        let mut d = TDigest::new(100.0);
        for v in [5.0, 1.0, 9.0, 3.0] {
            d.add(v);
        }
        assert_eq!(d.quantile(0.0), Some(1.0));
        assert_eq!(d.quantile(1.0), Some(9.0));
    }

    #[test]
    fn an_empty_digest_has_no_quantile_rather_than_zero() {
        // Zero is a value the data might have had. `None` is the answer to
        // "what is the p95 of nothing".
        let mut d = TDigest::new(100.0);
        assert_eq!(d.quantile(0.5), None);
        assert!(d.is_empty());
    }

    #[test]
    fn value_bytes_tags_each_type() {
        assert_eq!(value_bytes(&PropertyValue::Null), vec![0]);
        assert_eq!(value_bytes(&PropertyValue::Boolean(true)), vec![1, 1]);
        assert_eq!(
            value_bytes(&PropertyValue::Float(1.0)),
            value_bytes(&PropertyValue::Integer(1))
        );
        let half = value_bytes(&PropertyValue::Float(0.5));
        assert_eq!(half[0], 3);
        assert_eq!(&half[1..], &0.5f64.to_bits().to_le_bytes());
        let date = value_bytes(&PropertyValue::Date(0));
        assert_eq!(date[0], 5);
        assert_eq!(&date[1..], b"1970-01-01");
        assert_ne!(
            value_bytes(&PropertyValue::Integer(1)),
            value_bytes(&PropertyValue::String("1".into()))
        );
    }

    #[test]
    fn defaults_ignore_nulls_and_non_finite_values() {
        let mut h = HyperLogLog::default();
        assert_eq!(h.estimate(), 0);
        h.add(&PropertyValue::Null);
        assert_eq!(h.estimate(), 0, "null is not counted");
        h.add(&PropertyValue::Boolean(false));
        h.add(&PropertyValue::Boolean(true));
        h.add(&PropertyValue::Boolean(true));
        assert_eq!(h.estimate(), 2);

        let mut d = TDigest::default();
        d.add(f64::NAN);
        d.add(f64::INFINITY);
        assert!(d.is_empty());
        d.add(3.0);
        assert_eq!(d.len(), 1.0);
        assert_eq!(d.quantile(0.5), Some(3.0));
    }
}
