//! Core graph type identifiers and ADR-028 `u16` symbol interners (`#2419`).
//!
//! Provides type-safe newtypes ([`NodeId`], [`EdgeId`], [`Label`], [`EdgeType`])
//! alongside compact 2-byte [`LabelId`] and [`PropertyKeyId`] interned handles:
//! - Lock-free `O(1)` resolution (`OnceLock` slot array) for [`LabelId::as_str`],
//!   [`LabelId::as_label`], and [`PropertyKeyId::as_str`].
//! - Zero heap allocations on [`Label::new`], [`Label::clone`], and [`PropertyKeyId`]
//!   lookups once a distinct symbol has been seen once.
//! - Explicit `u16::MAX` (`65,535` distinct symbols) overflow guard via
//!   [`InternOverflowError`] and [`SymbolTable`].

use std::borrow::Borrow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock, RwLock};

use rustc_hash::FxHashMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Unique identifier for a node in the graph
/// Implements REQ-GRAPH-001: Property graph model with nodes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl NodeId {
    pub fn new(id: u64) -> Self {
        NodeId(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeId({})", self.0)
    }
}

impl From<u64> for NodeId {
    fn from(id: u64) -> Self {
        NodeId(id)
    }
}

/// Unique identifier for an edge in the graph
/// Implements REQ-GRAPH-001: Property graph model with edges
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EdgeId(pub u64);

impl EdgeId {
    pub fn new(id: u64) -> Self {
        EdgeId(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

impl fmt::Display for EdgeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "EdgeId({})", self.0)
    }
}

impl From<u64> for EdgeId {
    fn from(id: u64) -> Self {
        EdgeId(id)
    }
}

// ---------------------------------------------------------------------------
// ADR-028: LabelId(u16) and PropertyKeyId(u16) Interning (#2419)
// ---------------------------------------------------------------------------

/// Maximum distinct symbols an ADR-028 `u16` intern table holds (`0..65535`),
/// reserving `u16::MAX` (`65535`) as the overflow / unset sentinel.
pub const MAX_U16_INTERNED_SYMBOLS: usize = u16::MAX as usize;

/// Raised when a `u16` intern table reaches [`MAX_U16_INTERNED_SYMBOLS`] (`65,535`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{kind} intern table exhausted at {limit} distinct symbols (cannot intern `{symbol}`)")]
pub struct InternOverflowError {
    pub kind: &'static str,
    pub limit: usize,
    pub symbol: String,
}

/// Per-store or standalone bounded `u16` symbol interner with configurable ceiling
/// (defaults to [`MAX_U16_INTERNED_SYMBOLS`] = `65,535`).
#[derive(Debug, Clone)]
pub struct SymbolTable {
    kind: &'static str,
    limit: usize,
    id_to_str: Vec<Arc<str>>,
    str_to_id: FxHashMap<Arc<str>, u16>,
}

impl SymbolTable {
    pub fn new(kind: &'static str) -> Self {
        Self::with_limit(kind, MAX_U16_INTERNED_SYMBOLS)
    }

    pub fn with_limit(kind: &'static str, limit: usize) -> Self {
        Self {
            kind,
            limit: limit.min(MAX_U16_INTERNED_SYMBOLS),
            id_to_str: Vec::new(),
            str_to_id: FxHashMap::default(),
        }
    }

    pub fn len(&self) -> usize {
        self.id_to_str.len()
    }

    pub fn is_empty(&self) -> bool {
        self.id_to_str.is_empty()
    }

    pub fn try_intern(&mut self, s: &str) -> Result<u16, InternOverflowError> {
        if let Some(&id) = self.str_to_id.get(s) {
            return Ok(id);
        }
        if self.id_to_str.len() >= self.limit {
            return Err(InternOverflowError {
                kind: self.kind,
                limit: self.limit,
                symbol: s.to_string(),
            });
        }
        let id = self.id_to_str.len() as u16;
        let shared: Arc<str> = Arc::from(s);
        self.id_to_str.push(Arc::clone(&shared));
        self.str_to_id.insert(shared, id);
        Ok(id)
    }

    pub fn lookup(&self, s: &str) -> Option<u16> {
        self.str_to_id.get(s).copied()
    }

    pub fn resolve(&self, id: u16) -> Option<&str> {
        self.id_to_str.get(id as usize).map(|a| a.as_ref())
    }

    pub fn heap_bytes(&self) -> usize {
        let vec_bytes = self.id_to_str.capacity() * std::mem::size_of::<Arc<str>>();
        let map_bytes = self.str_to_id.capacity()
            * (std::mem::size_of::<Arc<str>>() + std::mem::size_of::<u16>() + 1);
        let str_bytes: usize = self.id_to_str.iter().map(|s| s.len()).sum();
        vec_bytes + map_bytes + str_bytes
    }
}

/// Compact 2-byte interned node-label identifier (`ADR-028`, `#2419`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LabelId(pub u16);

/// Compact 2-byte interned property-key identifier (`ADR-028`, `#2419`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PropertyKeyId(pub u16);

const EMPTY_STR_SLOT: OnceLock<&'static str> = OnceLock::new();
const EMPTY_LABEL_SLOT: OnceLock<Label> = OnceLock::new();

static LABEL_STR_SLOTS: [OnceLock<&'static str>; MAX_U16_INTERNED_SYMBOLS] =
    [EMPTY_STR_SLOT; MAX_U16_INTERNED_SYMBOLS];
static LABEL_OBJ_SLOTS: [OnceLock<Label>; MAX_U16_INTERNED_SYMBOLS] =
    [EMPTY_LABEL_SLOT; MAX_U16_INTERNED_SYMBOLS];
static PROP_KEY_SLOTS: [OnceLock<&'static str>; MAX_U16_INTERNED_SYMBOLS] =
    [EMPTY_STR_SLOT; MAX_U16_INTERNED_SYMBOLS];

#[derive(Default)]
struct GlobalPool {
    next_id: usize,
    by_str: FxHashMap<&'static str, u16>,
}

fn label_pool() -> &'static RwLock<GlobalPool> {
    static POOL: OnceLock<RwLock<GlobalPool>> = OnceLock::new();
    POOL.get_or_init(|| RwLock::new(GlobalPool::default()))
}

fn prop_key_pool() -> &'static RwLock<GlobalPool> {
    static POOL: OnceLock<RwLock<GlobalPool>> = OnceLock::new();
    POOL.get_or_init(|| RwLock::new(GlobalPool::default()))
}

impl LabelId {
    #[inline]
    pub const fn new(id: u16) -> Self {
        Self(id)
    }

    #[inline]
    pub const fn as_u16(self) -> u16 {
        self.0
    }

    /// Intern `name` into a 2-byte [`LabelId`], returning [`InternOverflowError`]
    /// if all `65,535` slots are already occupied.
    pub fn try_intern(name: &str) -> Result<Self, InternOverflowError> {
        if let Ok(guard) = label_pool().read() {
            if let Some(&id) = guard.by_str.get(name) {
                return Ok(LabelId(id));
            }
        }
        let mut guard = label_pool()
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(&id) = guard.by_str.get(name) {
            return Ok(LabelId(id));
        }
        if guard.next_id >= MAX_U16_INTERNED_SYMBOLS {
            return Err(InternOverflowError {
                kind: "LabelId",
                limit: MAX_U16_INTERNED_SYMBOLS,
                symbol: name.to_string(),
            });
        }
        let id = guard.next_id as u16;
        let leaked: &'static str = Box::leak(name.to_string().into_boxed_str());
        let _ = LABEL_STR_SLOTS[id as usize].set(leaked);
        let _ = LABEL_OBJ_SLOTS[id as usize].set(Label(LabelRepr::Interned(LabelId(id))));
        guard.by_str.insert(leaked, id);
        guard.next_id += 1;
        Ok(LabelId(id))
    }

    /// Look up `name` without allocating or inserting if absent.
    pub fn lookup(name: &str) -> Option<Self> {
        let guard = label_pool()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.by_str.get(name).copied().map(LabelId)
    }

    /// Lock-free `O(1)` resolution to `&'static str`.
    #[inline]
    pub fn as_str(self) -> &'static str {
        LABEL_STR_SLOTS
            .get(self.0 as usize)
            .and_then(|slot| slot.get().copied())
            .unwrap_or("")
    }

    /// Lock-free `O(1)` resolution to a canonical `&'static Label`.
    #[inline]
    pub fn as_label(self) -> Option<&'static Label> {
        LABEL_OBJ_SLOTS
            .get(self.0 as usize)
            .and_then(|slot| slot.get())
    }
}

impl fmt::Display for LabelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PropertyKeyId {
    #[inline]
    pub const fn new(id: u16) -> Self {
        Self(id)
    }

    #[inline]
    pub const fn as_u16(self) -> u16 {
        self.0
    }

    /// Intern `key` into a 2-byte [`PropertyKeyId`], returning [`InternOverflowError`]
    /// if all `65,535` slots are already occupied.
    pub fn try_intern(key: &str) -> Result<Self, InternOverflowError> {
        if let Ok(guard) = prop_key_pool().read() {
            if let Some(&id) = guard.by_str.get(key) {
                return Ok(PropertyKeyId(id));
            }
        }
        let mut guard = prop_key_pool()
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(&id) = guard.by_str.get(key) {
            return Ok(PropertyKeyId(id));
        }
        if guard.next_id >= MAX_U16_INTERNED_SYMBOLS {
            return Err(InternOverflowError {
                kind: "PropertyKeyId",
                limit: MAX_U16_INTERNED_SYMBOLS,
                symbol: key.to_string(),
            });
        }
        let id = guard.next_id as u16;
        let leaked: &'static str = Box::leak(key.to_string().into_boxed_str());
        let _ = PROP_KEY_SLOTS[id as usize].set(leaked);
        guard.by_str.insert(leaked, id);
        guard.next_id += 1;
        Ok(PropertyKeyId(id))
    }

    /// Look up `key` without inserting if absent (`0` allocations).
    #[inline]
    pub fn lookup(key: &str) -> Option<Self> {
        let guard = prop_key_pool()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.by_str.get(key).copied().map(PropertyKeyId)
    }

    /// Lock-free `O(1)` resolution to `&'static str`.
    #[inline]
    pub fn as_str(self) -> &'static str {
        PROP_KEY_SLOTS
            .get(self.0 as usize)
            .and_then(|slot| slot.get().copied())
            .unwrap_or("")
    }
}

impl fmt::Display for PropertyKeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone)]
enum LabelRepr {
    Interned(LabelId),
    Overflow(Arc<str>),
}

/// Node label (e.g., `"Person"`, `"Employee"`).
///
/// Backed by an interned [`LabelId`] (`u16`) so cloning or comparing labels
/// allocates zero heap memory (`ADR-028`, `#2419`), with an automatic `Arc<str>`
/// overflow fallback only if a process ever exceeds `65,535` distinct labels.
#[derive(Clone)]
pub struct Label(LabelRepr);

impl Label {
    pub fn new(label: impl AsRef<str>) -> Self {
        let s = label.as_ref();
        match LabelId::try_intern(s) {
            Ok(id) => Label(LabelRepr::Interned(id)),
            Err(_) => Label(LabelRepr::Overflow(Arc::from(s))),
        }
    }

    #[inline]
    pub const fn from_id(id: LabelId) -> Self {
        Label(LabelRepr::Interned(id))
    }

    #[inline]
    pub fn id(&self) -> Option<LabelId> {
        match &self.0 {
            LabelRepr::Interned(id) => Some(*id),
            LabelRepr::Overflow(_) => None,
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            LabelRepr::Interned(id) => id.as_str(),
            LabelRepr::Overflow(s) => s.as_ref(),
        }
    }
}

impl fmt::Debug for Label {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Label").field(&self.as_str()).finish()
    }
}

impl PartialEq for Label {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (LabelRepr::Interned(a), LabelRepr::Interned(b)) => a == b,
            _ => self.as_str() == other.as_str(),
        }
    }
}

impl Eq for Label {}

impl Hash for Label {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl PartialOrd for Label {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Label {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (&self.0, &other.0) {
            (LabelRepr::Interned(a), LabelRepr::Interned(b)) if a == b => {
                std::cmp::Ordering::Equal
            }
            _ => self.as_str().cmp(other.as_str()),
        }
    }
}

impl Borrow<str> for Label {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for Label {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Serialize for Label {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct("Label", self.as_str())
    }
}

impl<'de> Deserialize<'de> for Label {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct WireLabel(String);
        WireLabel::deserialize(deserializer).map(|w| Label::new(w.0))
    }
}

impl fmt::Display for Label {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for Label {
    fn from(s: String) -> Self {
        Label::new(s)
    }
}

impl From<&String> for Label {
    fn from(s: &String) -> Self {
        Label::new(s.as_str())
    }
}

impl From<&str> for Label {
    fn from(s: &str) -> Self {
        Label::new(s)
    }
}

/// Edge type (relationship type, e.g., "KNOWS", "WORKS_AT")
/// Implements REQ-GRAPH-003: Edges with types
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
pub struct EdgeType(String);

impl EdgeType {
    pub fn new(edge_type: impl Into<String>) -> Self {
        EdgeType(edge_type.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EdgeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<String> for EdgeType {
    fn from(s: String) -> Self {
        EdgeType(s)
    }
}

impl From<&str> for EdgeType {
    fn from(s: &str) -> Self {
        EdgeType(s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_id() {
        let id1 = NodeId::new(1);
        let id2 = NodeId::from(1);
        let id3 = NodeId::new(2);

        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
        assert_eq!(id1.as_u64(), 1);
        assert!(id1 < id3);
        assert_eq!(format!("{}", id1), "NodeId(1)");
    }

    #[test]
    fn test_edge_id() {
        let id1 = EdgeId::new(100);
        let id2 = EdgeId::from(100);
        let id3 = EdgeId::new(200);

        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
        assert_eq!(id1.as_u64(), 100);
        assert!(id1 < id3);
        assert_eq!(format!("{}", id1), "EdgeId(100)");
    }

    #[test]
    fn test_label() {
        let label1 = Label::new("Person");
        let label2 = Label::from("Person");
        let label3 = Label::from(String::from("Company"));

        assert_eq!(label1, label2);
        assert_ne!(label1, label3);
        assert_eq!(label1.as_str(), "Person");
        assert_eq!(format!("{}", label1), "Person");
    }

    #[test]
    fn test_edge_type() {
        let et1 = EdgeType::new("KNOWS");
        let et2 = EdgeType::from("KNOWS");
        let et3 = EdgeType::from(String::from("WORKS_AT"));

        assert_eq!(et1, et2);
        assert_ne!(et1, et3);
        assert_eq!(et1.as_str(), "KNOWS");
        assert_eq!(format!("{}", et1), "KNOWS");
    }
}
