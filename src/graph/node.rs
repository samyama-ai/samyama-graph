//! # Node Implementation -- Multi-Label Vertices with MVCC Versioning
//!
//! A [`Node`] is the fundamental entity in the property graph. Unlike a row in a
//! relational database -- which belongs to exactly one table -- a graph node can
//! carry **multiple labels** simultaneously (e.g., a node can be both `:Person`
//! and `:Employee`). This is stored as a `HashSet<Label>`, giving O(1)
//! membership checks when the query engine filters by label.
//!
//! ## Schema-free properties
//!
//! Each node owns a [`PropertyMap`] (`HashMap<String, PropertyValue>`) that acts
//! as a schema-free attribute store. Any node can have any set of properties
//! regardless of its labels -- there is no rigid column schema to satisfy. This
//! flexibility is one of the key advantages of graph databases over RDBMS for
//! heterogeneous, evolving data models.
//!
//! ## MVCC (Multi-Version Concurrency Control)
//!
//! Each node carries a `version: u64`: the version of its last write. The
//! storage layer ([`GraphStore`](super::store::GraphStore)) keeps only the
//! current node. Its history is an undo log beside the columns: for each write
//! at a later version, the value (or label) it replaced. A read at version V
//! takes the current node and undoes the entries newer than V, so changing one
//! property of a 20-property node records one value, not a copy of the node
//! (samyama-graph#1200).
//!
//! ## Identity semantics
//!
//! `PartialEq` and `Hash` are implemented on `id` alone (not properties or
//! labels). Two `Node` values with the same `NodeId` are considered equal
//! regardless of their other fields -- this is consistent with graph database
//! semantics where identity is determined by the node's unique identifier.
//!
//! ## Requirements coverage
//!
//! - REQ-GRAPH-002: Nodes with labels
//! - REQ-GRAPH-004: Properties on nodes
//! - REQ-GRAPH-006: Multiple labels per node

use super::property::{PropertyMap, PropertyValue};
use super::types::{Label, LabelId, NodeId};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Borrow;
use std::fmt;

/// Compact inline label set storing up to two [`LabelId`] (`u16`) handles directly
/// inside [`Node`] (`16` bytes total vs `48` bytes for `HashSet<Label>`, with **zero**
/// heap allocations for `0..=2` labels; `ADR-028`, `#2419`).
///
/// Nodes with 3+ labels (or an overflow `Label` beyond `u16::MAX` distinct labels)
/// spill additional unique [`Label`]s into `overflow`.
#[derive(Clone, Default)]
pub struct NodeLabelSet {
    inline: [LabelId; 2],
    inline_len: u8,
    overflow: Option<Box<Vec<Label>>>,
}

impl NodeLabelSet {
    #[inline]
    pub const fn new() -> Self {
        Self {
            inline: [LabelId(0), LabelId(0)],
            inline_len: 0,
            overflow: None,
        }
    }

    #[inline]
    pub const fn with_capacity(_cap: usize) -> Self {
        Self::new()
    }

    #[inline]
    pub fn len(&self) -> usize {
        (self.inline_len as usize) + self.overflow.as_ref().map_or(0, |v| v.len())
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inline_len == 0 && self.overflow.as_ref().is_none_or(|v| v.is_empty())
    }

    /// Number of spilled heap elements (`0` whenever labels fit inline).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.overflow.as_ref().map_or(0, |v| v.capacity())
    }

    /// Heap bytes owned by this label set (`0` for `0..=2` interned labels).
    #[inline]
    pub fn heap_bytes(&self) -> usize {
        match &self.overflow {
            None => 0,
            Some(v) => std::mem::size_of::<Vec<Label>>() + v.capacity() * std::mem::size_of::<Label>(),
        }
    }

    /// Inline [`LabelId`] slice (`0..=2` elements).
    #[inline]
    pub fn inline_ids(&self) -> &[LabelId] {
        &self.inline[..self.inline_len as usize]
    }

    pub fn clear(&mut self) {
        self.inline_len = 0;
        self.overflow = None;
    }

    /// Insert `label` if not already present; returns `true` iff newly inserted.
    pub fn insert(&mut self, label: Label) -> bool {
        if self.contains(&label) {
            return false;
        }
        if let Some(id) = label.id() {
            if (self.inline_len as usize) < 2 && id.as_label().is_some() {
                self.inline[self.inline_len as usize] = id;
                self.inline_len += 1;
                return true;
            }
        }
        self.overflow
            .get_or_insert_with(|| Box::new(Vec::with_capacity(2)))
            .push(label);
        true
    }

    /// Remove `label` if present; returns `true` iff removed.
    pub fn remove<Q>(&mut self, q: &Q) -> bool
    where
        Label: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        for i in 0..(self.inline_len as usize) {
            if let Some(lbl) = self.inline[i].as_label() {
                if lbl.borrow() == q {
                    if i == 0 && self.inline_len == 2 {
                        self.inline[0] = self.inline[1];
                    }
                    self.inline_len -= 1;
                    // Promote one interned overflow label back inline if available
                    if let Some(ov) = &mut self.overflow {
                        if let Some(pos) = ov.iter().position(|l| l.id().and_then(LabelId::as_label).is_some()) {
                            let promoted = ov.swap_remove(pos);
                            if let Some(pid) = promoted.id() {
                                self.inline[self.inline_len as usize] = pid;
                                self.inline_len += 1;
                            }
                        }
                        if ov.is_empty() {
                            self.overflow = None;
                        }
                    }
                    return true;
                }
            }
        }
        if let Some(ov) = &mut self.overflow {
            if let Some(pos) = ov.iter().position(|l| l.borrow() == q) {
                ov.swap_remove(pos);
                if ov.is_empty() {
                    self.overflow = None;
                }
                return true;
            }
        }
        false
    }

    #[inline]
    pub fn contains<Q>(&self, q: &Q) -> bool
    where
        Label: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        for i in 0..(self.inline_len as usize) {
            if let Some(lbl) = self.inline[i].as_label() {
                if lbl.borrow() == q {
                    return true;
                }
            }
        }
        if let Some(ov) = &self.overflow {
            return ov.iter().any(|l| l.borrow() == q);
        }
        false
    }

    #[inline]
    pub fn iter(&self) -> NodeLabelIter<'_> {
        NodeLabelIter {
            set: self,
            pos: 0,
        }
    }
}

#[derive(Clone)]
pub struct NodeLabelIter<'a> {
    set: &'a NodeLabelSet,
    pos: usize,
}

impl<'a> Iterator for NodeLabelIter<'a> {
    type Item = &'a Label;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let ilen = self.set.inline_len as usize;
        while self.pos < ilen {
            let idx = self.pos;
            self.pos += 1;
            if let Some(lbl) = self.set.inline[idx].as_label() {
                return Some(lbl);
            }
        }
        let ov = self.set.overflow.as_ref()?;
        let ov_idx = self.pos - ilen;
        if ov_idx < ov.len() {
            self.pos += 1;
            Some(&ov[ov_idx])
        } else {
            None
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.set.len().saturating_sub(self.pos);
        (rem, Some(rem))
    }
}

impl<'a> ExactSizeIterator for NodeLabelIter<'a> {}

pub struct NodeLabelIntoIter {
    items: std::vec::IntoIter<Label>,
}

impl Iterator for NodeLabelIntoIter {
    type Item = Label;

    fn next(&mut self) -> Option<Self::Item> {
        self.items.next()
    }
}

impl<'a> IntoIterator for &'a NodeLabelSet {
    type Item = &'a Label;
    type IntoIter = NodeLabelIter<'a>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl IntoIterator for NodeLabelSet {
    type Item = Label;
    type IntoIter = NodeLabelIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        let v: Vec<Label> = self.iter().cloned().collect();
        NodeLabelIntoIter {
            items: v.into_iter(),
        }
    }
}

impl FromIterator<Label> for NodeLabelSet {
    fn from_iter<T: IntoIterator<Item = Label>>(iter: T) -> Self {
        let mut set = NodeLabelSet::new();
        for l in iter {
            set.insert(l);
        }
        set
    }
}

impl Extend<Label> for NodeLabelSet {
    fn extend<T: IntoIterator<Item = Label>>(&mut self, iter: T) {
        for l in iter {
            self.insert(l);
        }
    }
}

impl PartialEq for NodeLabelSet {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|l| other.contains(l))
    }
}

impl Eq for NodeLabelSet {}

impl fmt::Debug for NodeLabelSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl Serialize for NodeLabelSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}

impl<'de> Deserialize<'de> for NodeLabelSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let vec = Vec::<Label>::deserialize(deserializer)?;
        Ok(vec.into_iter().collect())
    }
}

/// A node in the property graph
///
/// Nodes can have:
/// - A unique ID
/// - Multiple labels (REQ-GRAPH-006)
/// - Properties (key-value pairs)
/// - Creation and update timestamps
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    /// Unique identifier for this node
    pub id: NodeId,

    /// Version for MVCC
    pub version: u64,

    /// Set of labels for this node (inline `[LabelId; 2]` + overflow, ADR-028 / #2419)
    pub labels: NodeLabelSet,

    /// Properties associated with this node
    pub properties: PropertyMap,

    /// Creation timestamp (Unix milliseconds)
    pub created_at: i64,

    /// Last update timestamp (Unix milliseconds)
    pub updated_at: i64,
}

impl Node {
    /// Create a new node with a single label
    /// A node carrying exactly the labels given -- including none at all.
    ///
    /// `new` takes one label and always inserts it, so the only way to write
    /// an unlabelled node through it was to pass `""`. That is what
    /// `CREATE ({id: 0})` did, and the node came back with a one-element
    /// label set containing the empty string (#625).
    pub fn with_labels(id: NodeId, labels: impl IntoIterator<Item = Label>) -> Self {
        let now = chrono::Utc::now().timestamp_millis();
        Node {
            id,
            version: 1,
            labels: labels.into_iter().collect(),
            properties: PropertyMap::new(),
            created_at: now,
            updated_at: now,
        }
    }

    pub fn new(id: NodeId, label: impl Into<Label>) -> Self {
        let now = chrono::Utc::now().timestamp_millis();
        let mut labels = NodeLabelSet::new();
        labels.insert(label.into());

        Node {
            id,
            version: 1,
            labels,
            properties: PropertyMap::new(),
            created_at: now,
            updated_at: now,
        }
    }

    /// Create a lightweight node stub — label + identity only, no property HashMap allocation.
    /// Used for two-phase bulk loading: Phase A creates topology, Phase B adds properties via ColumnStore.
    /// The empty PropertyMap uses HashMap::new() which allocates nothing until first insert.
    pub fn new_stub(id: NodeId, label: impl Into<Label>) -> Self {
        let mut labels = NodeLabelSet::with_capacity(1);
        labels.insert(label.into());
        Node {
            id,
            version: 1,
            labels,
            properties: PropertyMap::new(), // zero allocation until first insert
            created_at: 0,  // skip chrono::Utc::now() — saves syscall per node
            updated_at: 0,
        }
    }

    /// Create a new node with multiple labels (REQ-GRAPH-006)
    pub fn new_with_labels(id: NodeId, labels: Vec<Label>) -> Self {
        let now = chrono::Utc::now().timestamp_millis();
        let label_set: NodeLabelSet = labels.into_iter().collect();

        Node {
            id,
            version: 1,
            labels: label_set,
            properties: PropertyMap::new(),
            created_at: now,
            updated_at: now,
        }
    }

    /// Create a new node with labels and properties
    pub fn new_with_properties(
        id: NodeId,
        labels: Vec<Label>,
        properties: PropertyMap,
    ) -> Self {
        let now = chrono::Utc::now().timestamp_millis();
        let label_set: NodeLabelSet = labels.into_iter().collect();

        Node {
            id,
            version: 1,
            labels: label_set,
            properties,
            created_at: now,
            updated_at: now,
        }
    }

    /// Add a label to this node
    pub fn add_label(&mut self, label: impl Into<Label>) {
        self.labels.insert(label.into());
        self.update_timestamp();
    }

    /// Remove a label from this node
    pub fn remove_label(&mut self, label: &Label) -> bool {
        let removed = self.labels.remove(label);
        if removed {
            self.update_timestamp();
        }
        removed
    }

    /// Check if node has a specific label
    pub fn has_label(&self, label: &Label) -> bool {
        self.labels.contains(label)
    }

    /// Get all labels
    pub fn get_labels(&self) -> Vec<&Label> {
        self.labels.iter().collect()
    }

    /// Set a property value
    pub fn set_property(&mut self, key: impl Into<String>, value: impl Into<PropertyValue>) -> Option<PropertyValue> {
        let old = self.properties.insert(key.into(), value.into());
        self.update_timestamp();
        old
    }

    /// Get a property value **from this node's own map**.
    ///
    /// This is not the whole store. The Cypher write path keeps properties in
    /// the columnar store (ADR-021), and a `Node` holds no reference to it, so
    /// this answers `None` for a property that a query would return:
    ///
    /// ```text
    /// CREATE (:Item {cost: 7.0})     through Cypher
    ///   node.get_property("cost")         => None
    ///   store.node_property(id, "cost")   => Some(Float(7.0))
    ///
    /// set_property("cost", 7.0)      through this API
    ///   node.get_property("cost")         => Some(Float(7.0))
    ///   store.node_property(id, "cost")   => Some(Float(7.0))
    /// ```
    ///
    /// So **prefer [`GraphStore::node_property`]**, which reads both, unless you
    /// specifically want the inline map. Reading through here cost the parity
    /// exporter its `or.solve` check: both properties came back `None`, the
    /// export wrote `NaN`, and the comparator died on it without anyone
    /// noticing for weeks (#1313).
    pub fn get_property(&self, key: &str) -> Option<&PropertyValue> {
        self.inline_property(key)
    }

    /// The property as held in this node's **inline map**, and nothing else.
    ///
    /// The honest name for what [`Node::get_property`] does. A `Node` is a
    /// detached value with no handle on the store, so it cannot consult the
    /// columnar side (ADR-021) where the Cypher write path puts properties --
    /// this method can only read half the store, and a name that says
    /// `get_property` invites a caller to believe otherwise (#1313).
    ///
    /// `None` here means "not in the inline map", which is a different fact
    /// from "this node has no such property". For the second question use
    /// [`GraphStore::node_property`], which reads both sides.
    ///
    /// Concretely, after `CREATE (:Item {cost: 7.0})`:
    ///
    /// ```text
    /// node.inline_property("cost")      => None
    /// store.node_property(id, "cost")   => Some(Float(7.0))
    /// ```
    ///
    /// Both are correct answers to different questions. The trap is that only
    /// one of them looks like the question a caller meant to ask.
    pub fn inline_property(&self, key: &str) -> Option<&PropertyValue> {
        self.properties.get(key)
    }

    /// Remove a property
    pub fn remove_property(&mut self, key: &str) -> Option<PropertyValue> {
        let removed = self.properties.remove(key);
        if removed.is_some() {
            self.update_timestamp();
        }
        removed
    }

    /// Check if property exists
    pub fn has_property(&self, key: &str) -> bool {
        self.properties.contains_key(key)
    }

    /// Update the modification timestamp
    fn update_timestamp(&mut self) {
        self.updated_at = chrono::Utc::now().timestamp_millis();
    }

    /// Get number of properties
    pub fn property_count(&self) -> usize {
        self.properties.len()
    }

    /// Get number of labels
    pub fn label_count(&self) -> usize {
        self.labels.len()
    }
}

// Add chrono dependency
mod chrono {
    pub struct Utc;
    impl Utc {
        pub fn now() -> DateTime {
            DateTime
        }
    }
    pub struct DateTime;
    impl DateTime {
        pub fn timestamp_millis(&self) -> i64 {
            // Use system time for now
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        }
    }
}

impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Node {}

impl std::hash::Hash for Node {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_node_single_label() {
        // REQ-GRAPH-002: Nodes with labels
        let node = Node::new(NodeId::new(1), "Person");
        assert_eq!(node.id, NodeId::new(1));
        assert_eq!(node.labels.len(), 1);
        assert!(node.has_label(&Label::new("Person")));
    }

    #[test]
    fn test_create_node_multiple_labels() {
        // REQ-GRAPH-006: Multiple labels per node
        let labels = vec![Label::new("Person"), Label::new("Employee")];
        let node = Node::new_with_labels(NodeId::new(2), labels);

        assert_eq!(node.label_count(), 2);
        assert!(node.has_label(&Label::new("Person")));
        assert!(node.has_label(&Label::new("Employee")));
    }

    #[test]
    fn test_add_remove_labels() {
        let mut node = Node::new(NodeId::new(3), "Person");

        // Add label
        node.add_label("Employee");
        assert_eq!(node.label_count(), 2);
        assert!(node.has_label(&Label::new("Employee")));

        // Remove label
        let removed = node.remove_label(&Label::new("Person"));
        assert!(removed);
        assert_eq!(node.label_count(), 1);
        assert!(!node.has_label(&Label::new("Person")));
    }

    #[test]
    fn test_node_properties() {
        // REQ-GRAPH-004: Properties on nodes
        let mut node = Node::new(NodeId::new(4), "Person");

        // Set properties
        node.set_property("name", "Alice");
        node.set_property("age", 30i64);
        node.set_property("active", true);

        // Get properties
        assert_eq!(node.get_property("name").unwrap().as_string(), Some("Alice"));
        assert_eq!(node.get_property("age").unwrap().as_integer(), Some(30));
        assert_eq!(node.get_property("active").unwrap().as_boolean(), Some(true));
        assert_eq!(node.property_count(), 3);

        // Remove property
        let removed = node.remove_property("age");
        assert!(removed.is_some());
        assert_eq!(node.property_count(), 2);
        assert!(!node.has_property("age"));
    }

    #[test]
    fn test_node_with_properties() {
        // REQ-GRAPH-005: Multiple data types
        let mut props = PropertyMap::new();
        props.insert("name".to_string(), "Bob".into());
        props.insert("age".to_string(), 25i64.into());
        props.insert("score".to_string(), 95.5.into());

        let node = Node::new_with_properties(
            NodeId::new(5),
            vec![Label::new("Student")],
            props,
        );

        assert_eq!(node.property_count(), 3);
        assert_eq!(node.get_property("name").unwrap().as_string(), Some("Bob"));
        assert_eq!(node.get_property("age").unwrap().as_integer(), Some(25));
        assert_eq!(node.get_property("score").unwrap().as_float(), Some(95.5));
    }

    #[test]
    fn test_node_timestamps() {
        let node = Node::new(NodeId::new(6), "Test");
        assert!(node.created_at > 0);
        assert_eq!(node.created_at, node.updated_at);

        std::thread::sleep(std::time::Duration::from_millis(10));
        let mut node2 = node.clone();
        node2.set_property("key", "value");

        assert!(node2.updated_at > node.updated_at);
    }

    #[test]
    fn test_node_equality() {
        let node1 = Node::new(NodeId::new(7), "Person");
        let node2 = Node::new(NodeId::new(7), "Person");
        let node3 = Node::new(NodeId::new(8), "Person");

        assert_eq!(node1, node2); // Same ID
        assert_ne!(node1, node3); // Different ID
    }

    #[test]
    fn get_labels_lists_every_label() {
        let mut node = Node::new(NodeId::new(1), "Person");
        node.add_label("Employee");
        let mut labels: Vec<&str> = node.get_labels().iter().map(|l| l.as_str()).collect();
        labels.sort();
        assert_eq!(labels, vec!["Employee", "Person"]);
    }

    #[test]
    fn nodes_hash_by_id_only() {
        use std::collections::HashSet;
        let mut a = Node::new(NodeId::new(3), "A");
        a.set_property("k", 1i64);
        let b = Node::new(NodeId::new(3), "B");
        let c = Node::new(NodeId::new(4), "A");
        let set: HashSet<Node> = [a, b, c].into_iter().collect();
        assert_eq!(set.len(), 2, "same id collapses whatever the contents");
    }
}
