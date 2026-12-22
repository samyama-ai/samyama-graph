//! What an index *is*, separated from what it contains (#1477).
//!
//! The three index structures each keep their own registry — `IndexManager`,
//! `FullTextIndexes`, `VectorIndexManager` — and none of them had an on-disk
//! form. The rows came back from RocksDB after a restart and the definitions did
//! not, so `SHOW INDEXES` was empty on a data directory that had three indexes
//! in it, a B-tree predicate replanned as a scan, a full-text search errored, and
//! a vector search returned an empty result with no error at all.
//!
//! This is the shared description the three registries can be read into and
//! written back from. It carries only the *declaration* — never the contents.
//! Contents are rebuilt from the rows on recovery, which is the one thing that
//! cannot go stale: a persisted posting list can disagree with the rows it
//! describes, and a definition cannot.
//!
//! Serialised with bincode into the `indices` column family of the same RocksDB
//! database the rows live in, so an index definition is exactly as durable as the
//! nodes it indexes, and a `DROP` that reaches the rows reaches the catalog in
//! the same write path.

use serde::{Deserialize, Serialize};

/// One index declaration, in the form its registry needs to be rebuilt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum IndexDefinition {
    /// `CREATE INDEX ON :Label(property)`. A composite index is N of these, which
    /// is how `CompositeCreateIndexOperator` already builds it.
    Property { label: String, property: String },
    /// `CREATE CONSTRAINT FOR (n:Label) REQUIRE n.property IS UNIQUE`.
    ///
    /// Carried separately from `Property` even though the constraint also
    /// creates one, because the two registries are separate and only the
    /// constraint one is consulted on write. A constraint that did not survive
    /// a restart is not a slower query — it is a duplicate that gets in.
    UniqueConstraint { label: String, property: String },
    /// `CREATE FULLTEXT INDEX name FOR (n:Label) ON (n.property)`. The name is
    /// part of the definition: `db.index.fulltext.queryNodes` addresses an index
    /// by name and by nothing else.
    FullText { name: String, label: String, property: String },
    /// `CREATE VECTOR INDEX name FOR (n:Label) ON (n.property)`.
    ///
    /// `dimensions` and `metric` must be carried because an index rebuilt at the
    /// wrong dimension silently skips every vector, and one rebuilt under the
    /// wrong metric ranks differently. `quantization` is carried because NDS-09
    /// makes it a choice the caller states in the DDL, and a restart that
    /// promoted an fp16 index to full precision would quietly double its memory.
    Vector {
        name: Option<String>,
        label: String,
        property: String,
        dimensions: usize,
        metric: crate::vector::DistanceMetric,
        quantization: crate::vector::index::Quantization,
    },
    /// `CREATE POINT INDEX name FOR (n:Label) ON (n.property)` (#1618). Last,
    /// so a catalog written before it still decodes.
    Point { name: String, label: String, property: String },
    /// HNSW parameters of the vector index on `label.property`, when they are
    /// not the defaults (#1971). A record of its own rather than fields on
    /// `Vector`, because the RocksDB catalog is bincode, which has no optional
    /// fields: a `Vector` with more fields would not decode a catalog written
    /// before them. Last, for the same reason as `Point`.
    VectorParams {
        label: String,
        property: String,
        m: usize,
        ef_construction: usize,
        ef: Option<usize>,
    },
    /// The kind of the vector index on `label.property` when it is not HNSW,
    /// with its IVF parameters (#1975). A record of its own and last, for
    /// the reasons `VectorParams` is.
    VectorKind {
        label: String,
        property: String,
        kind: crate::vector::IndexKind,
    },
    /// `CALL db.retention.set(label, {maxAge, maxRecords})` (#2217): how long
    /// nodes of `label` are kept and how many. Not an index, but a declaration
    /// that must survive a restart exactly as one does, and the catalog is
    /// where those live. Last, for the reasons `VectorParams` is.
    Retention {
        label: String,
        max_age_ms: Option<u64>,
        max_records: Option<u64>,
    },
    /// A named subgraph: a persisted, virtual view over this tenant's graph
    /// (#337). Not an index -- it holds no data -- but a declaration that must
    /// survive a restart and travel in a snapshot exactly as one does.
    ///
    /// `predicates` pairs a label with the source text of a Cypher boolean
    /// expression over `n`, compiled again when the catalog is restored.
    /// Last, for the reasons `VectorParams` is.
    Subgraph {
        name: String,
        labels: Vec<String>,
        edge_types: Vec<String>,
        predicates: Vec<(String, String)>,
    },
    /// `CREATE HIERARCHY INDEX name ON ()-[:T]->() [MEASURE p] [AGGREGATE ops]`
    /// (ADR-035, #2254). The declaration `HierarchySpec` holds, in plain
    /// strings so the record does not depend on how the index encodes itself.
    /// Rebuilt from the rows and edges on restore, so it comes back fresh even
    /// if it was stale when the process stopped. A declaration the probe
    /// declined is kept too: the decline is a property of the data, and the
    /// data may have changed by the next boot.
    ///
    /// Not written into a snapshot's catalog line: `.sgsnap` carries
    /// hierarchies in their own `"t":"h"` lines, which older importers read.
    /// Appended after `Subgraph` for the reasons `VectorParams` is, and it
    /// keeps that position: `Projection` and `Structure` below were added
    /// later and go after it, never before. bincode writes a variant as its
    /// index in this list, so moving this one would make every catalog already
    /// on disk decode its hierarchies as something else (#2254, #1716).
    Hierarchy {
        name: String,
        edge_types: Vec<String>,
        reverse: bool,
        measure_label: Option<String>,
        measure_property: Option<String>,
        ops: Vec<String>,
    },
    /// A named in-memory graph projection. The view is rebuilt from the graph
    /// on restore; the declaration is the reversible schema state.
    Projection {
        name: String,
        node_label: Option<String>,
        edge_type: Option<String>,
        weight_property: Option<String>,
    },
    /// Declarative structural convention used to rebuild its spatial index.
    Structure {
        convention: crate::index::structure::StructuralConvention,
    },
    /// The unique constraint on `label.property` was declared with
    /// `OPTIONS {onDuplicate: 'update'}`: a `CREATE` that repeats a key the
    /// constraint already holds updates the holder instead of being refused
    /// (#2176). A record of its own beside `UniqueConstraint`, not a field on
    /// it, for the bincode reason `VectorParams` gives; last for the same one.
    UniqueConstraintUpsert { label: String, property: String },
    /// A label whose nodes are reference data a hub sent down (#2217): read-only
    /// to local writes, changed only by the next replace import. Not an index,
    /// but a rule that must survive a restart, as a unique constraint does: one
    /// that did not would let local writes change the hub's data after a
    /// reboot. Last, for the reasons `VectorParams` is: after
    /// `UniqueConstraintUpsert`, which `dev` added first.
    ReferenceLabel { label: String },
}

/// Every index declaration a tenant has, as one record.
///
/// A snapshot of what exists, not a log of what was created. A log would have to
/// replay drops to stay correct, and a dropped index that comes back on the next
/// restart is a worse failure than one that never persisted: the rows it indexed
/// may have been deleted in between.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IndexCatalog {
    pub definitions: Vec<IndexDefinition>,
}

impl IndexCatalog {
    pub fn is_empty(&self) -> bool {
        self.definitions.is_empty()
    }

    pub fn len(&self) -> usize {
        self.definitions.len()
    }
}

/// What a restore actually rebuilt, per structure.
///
/// Returned rather than logged so a caller can say "3 definitions, 3 rebuilt"
/// instead of "3 definitions". The counts are of definitions re-declared and
/// populated, not of entries written.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RestoredIndexes {
    pub property: usize,
    pub unique: usize,
    pub fulltext: usize,
    pub vector: usize,
    pub point: usize,
    /// Hierarchy (OEH) indexes rebuilt (#2254), declined ones included.
    pub hierarchy: usize,
    /// Definitions that could not be rebuilt — a vector index whose registry
    /// refused the declaration, for instance. Counted so a partial restore is
    /// visible instead of being read as a smaller catalog.
    pub failed: usize,
}

impl RestoredIndexes {
    pub fn total(&self) -> usize {
        self.property + self.unique + self.fulltext + self.vector + self.point + self.hierarchy
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_len_and_emptiness() {
        let mut cat = IndexCatalog::default();
        assert!(cat.is_empty());
        assert_eq!(cat.len(), 0);
        cat.definitions.push(IndexDefinition::Property {
            label: "A".into(),
            property: "p".into(),
        });
        assert!(!cat.is_empty());
        assert_eq!(cat.len(), 1);
    }

    #[test]
    fn restored_total_excludes_failures() {
        let r = RestoredIndexes {
            property: 1,
            unique: 2,
            fulltext: 3,
            vector: 4,
            point: 0,
            hierarchy: 6,
            failed: 5,
        };
        assert_eq!(r.total(), 16);
    }
}
