//! B-Tree based property index for fast lookups
//!
//! Implements REQ-OPT-001: Property Indices

use crate::graph::{NodeId, PropertyValue};
use std::collections::{BTreeMap, HashSet};

/// Index for a specific property on a specific label
#[derive(Debug, Clone)]
pub struct PropertyIndex {
    /// Value -> Set of NodeIds
    index: BTreeMap<PropertyValue, HashSet<NodeId>>,
}

impl PropertyIndex {
    pub fn new() -> Self {
        Self {
            index: BTreeMap::new(),
        }
    }

    /// Resident bytes held by this index, and the entries it holds.
    ///
    /// An estimate from the structures walked, not a measurement of the
    /// allocator: `BTreeMap` node overhead and `HashSet` load factor are not
    /// visible from here. It is a floor, and COST-06 is about a customer
    /// attributing cost, so a floor labelled as one is worth more than nothing
    /// reported at all.
    pub fn heap_bytes(&self) -> (usize, usize) {
        let mut bytes = 0usize;
        let mut entries = 0usize;
        for (value, nodes) in &self.index {
            bytes += std::mem::size_of::<PropertyValue>()
                + value.approx_heap_bytes()
                + std::mem::size_of::<HashSet<NodeId>>()
                + nodes.capacity() * (std::mem::size_of::<NodeId>() + 1);
            entries += nodes.len();
        }
        (bytes, entries)
    }

    pub fn insert(&mut self, value: PropertyValue, node_id: NodeId) {
        self.index.entry(value).or_default().insert(node_id);
    }

    pub fn remove(&mut self, value: &PropertyValue, node_id: NodeId) {
        if let Some(nodes) = self.index.get_mut(value) {
            nodes.remove(&node_id);
            if nodes.is_empty() {
                self.index.remove(value);
            }
        }
    }

    /// How many nodes hold `value`, without materialising their ids.
    ///
    /// The planner uses this to cost an indexed equality exactly rather than estimating it.
    /// The estimate defaults to 10% selectivity when a property has no statistics, which on
    /// a large label makes an index lookup look more expensive than a full scan of a
    /// smaller one -- see #303.
    pub fn count(&self, value: &PropertyValue) -> usize {
        equal_keys(value)
            .iter()
            .filter_map(|k| self.index.get(k))
            .map(|nodes| nodes.len())
            .sum()
    }

    /// Every node whose value is *equal* to `value` in Cypher's sense.
    ///
    /// `15 = 15.0` is true in Cypher, but `Integer(15)` and `Float(15.0)` are
    /// two keys here: `PropertyValue`'s `Eq` is derived, and its `Ord` breaks
    /// the numeric tie toward `Integer` so that the two never collapse (see
    /// `impl Ord for PropertyValue`). An exact-key lookup therefore found
    /// `p.id = 15.0` empty against a stored `15` while the same predicate
    /// without an index answered `[15]` -- a silent wrong answer, found by the
    /// CH-FUZZ partition oracle (#1664). The lookup asks every key equal to
    /// `value` instead; the keys themselves are unchanged, so ranges, ordering
    /// and what is stored all stay as they were.
    pub fn get(&self, value: &PropertyValue) -> Vec<NodeId> {
        let keys = equal_keys(value);
        if let [only] = keys.as_slice() {
            return self.index.get(only)
                .map(|nodes| nodes.iter().cloned().collect())
                .unwrap_or_default();
        }
        // A node has one value per property, so it sits under one key; the
        // keys are disjoint and no de-duplication is needed.
        keys.iter()
            .filter_map(|k| self.index.get(k))
            .flat_map(|nodes| nodes.iter().cloned())
            .collect()
    }
    
    pub fn range<R>(&self, range: R) -> Vec<NodeId>
    where
        R: std::ops::RangeBounds<PropertyValue>,
    {
        let mut result = Vec::new();
        for (_, nodes) in self.index.range(range) {
            result.extend(nodes.iter().cloned());
        }
        result
    }
}

/// The index keys whose values are equal to `value` under Cypher's `=`.
///
/// Only numbers have more than one: an integral `Float` equals the `Integer`
/// of the same value, an `Integer` equals the `Float` that represents it
/// exactly, and `0.0 = -0.0`. Every other value is its own only key. A float
/// with no exact integer twin (`15.5`, NaN, infinities, magnitudes past what
/// `i64` holds) and an integer that `f64` cannot represent exactly have none.
fn equal_keys(value: &PropertyValue) -> Vec<PropertyValue> {
    match value {
        PropertyValue::Integer(i) => {
            let mut keys = vec![value.clone()];
            let f = *i as f64;
            // Exact only: 2^53 + 1 rounds to 2^53, which is a different number.
            // Compared in i128 because `f as i64` saturates: i64::MAX rounds up
            // to 2^63, which casts back to i64::MAX and would look exact.
            if (f as i128) == (*i as i128) {
                keys.push(PropertyValue::Float(f));
                if *i == 0 {
                    keys.push(PropertyValue::Float(-0.0));
                }
            }
            keys
        }
        PropertyValue::Float(f) => {
            let mut keys = vec![value.clone()];
            if f.is_finite() && f.fract() == 0.0 && *f >= i64::MIN as f64 && *f < i64::MAX as f64 {
                keys.push(PropertyValue::Integer(*f as i64));
            }
            if *f == 0.0 {
                // `0.0 == -0.0`, but `total_cmp` keeps them apart as keys.
                keys.push(PropertyValue::Float(-*f));
            }
            keys
        }
        _ => vec![value.clone()],
    }
}

impl Default for PropertyIndex {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_property_index_ops() {
        let mut index = PropertyIndex::new();
        let n1 = NodeId::new(1);
        let n2 = NodeId::new(2);
        let val = PropertyValue::Integer(100);

        // Insert
        index.insert(val.clone(), n1);
        index.insert(val.clone(), n2);

        // Get
        let results = index.get(&val);
        assert_eq!(results.len(), 2);
        assert!(results.contains(&n1));
        assert!(results.contains(&n2));

        // Remove
        index.remove(&val, n1);
        let results = index.get(&val);
        assert_eq!(results.len(), 1);
        assert!(results.contains(&n2));
    }

    #[test]
    fn test_property_index_range() {
        let mut index = PropertyIndex::new();
        for i in 1..=10 {
            index.insert(PropertyValue::Integer(i), NodeId::new(i as u64));
        }

        // Range 3..=7
        use std::ops::Bound;
        let range = (Bound::Included(PropertyValue::Integer(3)), Bound::Included(PropertyValue::Integer(7)));
        let results = index.range(range);
        
        assert_eq!(results.len(), 5); // 3, 4, 5, 6, 7
        for i in 3..=7 {
            assert!(results.contains(&NodeId::new(i)));
        }
    }

    /// #1664: `15 = 15.0` in Cypher, so an index lookup for either finds both.
    #[test]
    fn equality_lookup_matches_across_integer_and_float() {
        let mut index = PropertyIndex::new();
        index.insert(PropertyValue::Integer(15), NodeId::new(1));
        index.insert(PropertyValue::Float(30.0), NodeId::new(2));
        index.insert(PropertyValue::Float(0.0), NodeId::new(3));
        index.insert(PropertyValue::Float(15.5), NodeId::new(4));

        assert_eq!(index.get(&PropertyValue::Float(15.0)), vec![NodeId::new(1)]);
        assert_eq!(index.get(&PropertyValue::Integer(15)), vec![NodeId::new(1)]);
        assert_eq!(index.get(&PropertyValue::Integer(30)), vec![NodeId::new(2)]);
        assert_eq!(index.get(&PropertyValue::Integer(0)), vec![NodeId::new(3)]);
        assert_eq!(index.get(&PropertyValue::Float(-0.0)), vec![NodeId::new(3)]);
        assert_eq!(index.count(&PropertyValue::Float(15.0)), 1);
        assert_eq!(index.count(&PropertyValue::Integer(30)), 1);

        // Not equal, so not found: no integer is 15.5, and 16 is not 15.
        assert!(index.get(&PropertyValue::Integer(16)).is_empty());
        assert!(index.get(&PropertyValue::Float(15.000001)).is_empty());
        assert_eq!(index.get(&PropertyValue::Float(15.5)), vec![NodeId::new(4)]);
        // Strings are never numbers.
        assert!(index.get(&PropertyValue::String("15".into())).is_empty());
    }

    #[test]
    fn equal_keys_only_pairs_exact_twins() {
        assert_eq!(equal_keys(&PropertyValue::Float(f64::NAN)).len(), 1);
        assert_eq!(equal_keys(&PropertyValue::Float(f64::INFINITY)).len(), 1);
        assert_eq!(equal_keys(&PropertyValue::Float(1e300)).len(), 1);
        // 2^53 + 1 has no exact f64; its twin would be a different number.
        assert_eq!(equal_keys(&PropertyValue::Integer((1i64 << 53) + 1)).len(), 1);
        assert_eq!(equal_keys(&PropertyValue::Integer(1i64 << 53)).len(), 2);
        assert_eq!(equal_keys(&PropertyValue::Integer(i64::MAX)).len(), 1);
        assert_eq!(equal_keys(&PropertyValue::String("x".into())).len(), 1);
    }

    #[test]
    fn heap_bytes_counts_every_entry() {
        let mut index = PropertyIndex::default();
        assert_eq!(index.heap_bytes(), (0, 0));
        index.insert(PropertyValue::String("abc".to_string()), NodeId::new(1));
        index.insert(PropertyValue::String("abc".to_string()), NodeId::new(2));
        index.insert(PropertyValue::Integer(1), NodeId::new(3));
        let (bytes, entries) = index.heap_bytes();
        assert_eq!(entries, 3);
        assert!(bytes >= 2 * std::mem::size_of::<PropertyValue>() + 3);
    }

    #[test]
    fn removing_an_absent_value_or_node_is_a_no_op() {
        let mut index = PropertyIndex::new();
        index.insert(PropertyValue::Integer(1), NodeId::new(1));
        index.insert(PropertyValue::Integer(1), NodeId::new(2));
        index.remove(&PropertyValue::Integer(9), NodeId::new(1));
        index.remove(&PropertyValue::Integer(1), NodeId::new(2));
        assert_eq!(index.count(&PropertyValue::Integer(1)), 1);
        index.remove(&PropertyValue::Integer(1), NodeId::new(1));
        assert_eq!(index.count(&PropertyValue::Integer(1)), 0);
        assert!(index.get(&PropertyValue::Integer(1)).is_empty());
    }
}
