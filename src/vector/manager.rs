//! Manager for multiple vector indices
//!
//! Handles indexing for different node labels and property keys.

use crate::graph::NodeId;
use crate::vector::index::graph_io::GRAPH_SUFFIXES;
use crate::vector::index::ivf::PARTITION_SUFFIX;
use crate::vector::index::{HnswParams, IndexKind, Quantization};
use crate::vector::index::{VectorIndex, DistanceMetric, VectorError, VectorResult};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

fn poisoned_lock(name: &str) -> VectorError {
    VectorError::IndexError(format!("vector {name} lock is poisoned"))
}

/// Key for identifying a vector index: (Label, PropertyKey)
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct IndexKey {
    pub label: String,
    pub property_key: String,
}

/// What [`VectorIndexManager::recover_checkpoint`] did for each index (#1973).
///
/// An index is either reloaded from its HNSW graph, with no distance work,
/// or rebuilt by re-inserting its vector list -- because the generation has
/// no graph for it (written before graphs were, an empty index, a legacy
/// dump), or because its graph failed its checksum or its consistency checks.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointRecovery {
    /// Indexes whose graph was reloaded as written.
    pub graphs_loaded: usize,
    /// Indexes rebuilt from their vector list.
    pub rebuilt: usize,
    /// Vectors inserted into a graph to rebuild those indexes. Zero when
    /// every index was reloaded from its graph.
    pub vectors_reinserted: usize,
}

/// Manager for all vector indices in the system
#[derive(Debug)]
pub struct VectorIndexManager {
    indices: RwLock<HashMap<IndexKey, Arc<RwLock<VectorIndex>>>>,
    /// Index name -> the (label, property) it indexes.
    ///
    /// `CREATE VECTOR INDEX vidx FOR (n:N) ON (n.embedding)` names the index, and until
    /// #1041 that name was parsed and dropped: the query addressed the index by label and
    /// property instead, so the name a user was required to supply was never usable. It is
    /// how Neo4j's form of `db.index.vector.queryNodes` addresses an index, so it has to
    /// survive creation.
    names: RwLock<HashMap<String, IndexKey>>,
    /// Index -> the embedding model that produced its vectors (#275).
    ///
    /// Vectors from different models are not comparable, even at the same
    /// dimension: a query embedded by model B against an index built by model A
    /// returns confident, wrong neighbours and no error. Recording the build
    /// model is what lets a text query be checked before it searches. An index
    /// with no entry has an unknown model (created by DDL or a raw-vector
    /// caller, or loaded from a `metadata.json` written before this field), and
    /// is never refused on that account.
    model_ids: RwLock<HashMap<IndexKey, String>>,
}

impl VectorIndexManager {
    /// Create a new manager
    pub fn new() -> Self {
        Self {
            indices: RwLock::new(HashMap::new()),
            names: RwLock::new(HashMap::new()),
            model_ids: RwLock::new(HashMap::new()),
        }
    }

    /// Create a new index, remembering the name it was given.
    pub fn create_index_named(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
    ) -> VectorResult<()> {
        self.create_index_with_params(
            name,
            label,
            property_key,
            dimensions,
            metric,
            quantization,
            HnswParams::default(),
        )
    }

    /// Create a named index with the given HNSW parameters (#1971).
    #[allow(clippy::too_many_arguments)]
    pub fn create_index_with_params(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
    ) -> VectorResult<()> {
        self.create_index_with_kind(
            name,
            label,
            property_key,
            dimensions,
            metric,
            quantization,
            params,
            IndexKind::Hnsw,
        )
    }

    /// Create a named index of the given kind (#1975).
    #[allow(clippy::too_many_arguments)]
    pub fn create_index_with_kind(
        &self,
        name: Option<&str>,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
        params: HnswParams,
        kind: IndexKind,
    ) -> VectorResult<()> {
        params.validate().map_err(VectorError::IndexError)?;
        kind.validate().map_err(VectorError::IndexError)?;
        self.insert_index(
            label,
            property_key,
            VectorIndex::with_kind(dimensions, metric, quantization, params, kind),
        )?;
        if let Some(name)= name.map(str::trim).filter(|n| !n.is_empty()) {
            self.names.write().map_err(|_| poisoned_lock("name registry"))?.insert(
                name.to_string(),
                IndexKey { label: label.to_string(), property_key: property_key.to_string() },
            );
        }
        Ok(())
    }

    /// The (label, property) an index name refers to.
    pub fn resolve_name(&self, name: &str) -> Option<(String, String)> {
        self.names
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .map(|k| (k.label.clone(), k.property_key.clone()))
    }

    /// Every index name known, for an error message that can be acted on.
    pub fn index_names(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .names
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        v.sort();
        v
    }

    /// Create a new index
    pub fn create_index(
        &self,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> VectorResult<()> {
        self.create_index_quantized(label, property_key, dimensions, metric, Quantization::None)
    }

    /// Create an index that stores its vectors at the given precision (NDS-09).
    pub fn create_index_quantized(
        &self,
        label: &str,
        property_key: &str,
        dimensions: usize,
        metric: DistanceMetric,
        quantization: Quantization,
    ) -> VectorResult<()> {
        let index = VectorIndex::with_quantization(dimensions, metric, quantization);
        self.insert_index(label, property_key, index)
    }

    fn insert_index(&self, label: &str, property_key: &str, index: VectorIndex) -> VectorResult<()> {
        let key = IndexKey {
            label: label.to_string(),
            property_key: property_key.to_string(),
        };
        let mut indices = self.indices.write().map_err(|_| poisoned_lock("index registry"))?;
        // A (re)created index starts empty, so whatever model built the one it
        // replaces says nothing about it.
        self.model_ids.write().map_err(|_| poisoned_lock("model registry"))?.remove(&key);
        indices.insert(key, Arc::new(RwLock::new(index)));
        Ok(())
    }

    /// Change an index's HNSW parameters (#1971). A new `m` or
    /// `ef_construction` rebuilds its graph from the vectors it holds.
    /// Returns `false` when there is no such index.
    pub fn set_params(
        &self,
        label: &str,
        property_key: &str,
        params: HnswParams,
    ) -> VectorResult<bool> {
        params.validate().map_err(VectorError::IndexError)?;
        match self.get_index(label, property_key) {
            Some(index) => {
                index.write().map_err(|_| poisoned_lock("index"))?.set_params(params);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Change an index's kind (#1975), rebuilding it from the vectors it
    /// holds when the kind or `nlist` changes. Returns `false` when there is
    /// no such index.
    pub fn set_kind(&self, label: &str, property_key: &str, kind: IndexKind) -> VectorResult<bool> {
        kind.validate().map_err(VectorError::IndexError)?;
        match self.get_index(label, property_key) {
            Some(index) => {
                index.write().map_err(|_| poisoned_lock("index"))?.set_kind(kind);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Record the embedding model that builds this index (#275).
    ///
    /// Returns `false` (and records nothing) when no index exists for the key.
    /// An empty `model_id` clears the record, making the model unknown again.
    pub fn set_model_id(&self, label: &str, property_key: &str, model_id: &str) -> bool {
        let key = IndexKey { label: label.to_string(), property_key: property_key.to_string() };
        if !self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner).contains_key(&key) {
            return false;
        }
        let model_id = model_id.trim();
        let mut ids = self.model_ids.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        if model_id.is_empty() {
            ids.remove(&key);
        } else {
            ids.insert(key, model_id.to_string());
        }
        true
    }

    /// Record `model_id` only if the index has no model recorded yet, and
    /// return the model the index is bound to afterwards (`None` when there is
    /// no such index). Used by auto-embed: the first model to write vectors
    /// into an unbound index is the one that built it.
    pub fn bind_model_if_unset(&self, label: &str, property_key: &str, model_id: &str) -> Option<String> {
        let key = IndexKey { label: label.to_string(), property_key: property_key.to_string() };
        if !self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner).contains_key(&key) {
            return None;
        }
        let model_id = model_id.trim();
        let mut ids = self.model_ids.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        if model_id.is_empty() {
            return ids.get(&key).cloned();
        }
        Some(ids.entry(key).or_insert_with(|| model_id.to_string()).clone())
    }

    /// The embedding model recorded for an index, if any (#275).
    pub fn model_id(&self, label: &str, property_key: &str) -> Option<String> {
        let key = IndexKey { label: label.to_string(), property_key: property_key.to_string() };
        self.model_ids
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned()
    }

    /// The metric the index on `label.property_key` was declared with, which
    /// decides how its distances become scores (#1980).
    pub fn metric(&self, label: &str, property_key: &str) -> Option<DistanceMetric> {
        self.get_index(label, property_key)
            .map(|index| {
                index
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .metric()
            })
    }

    /// Get an index
    pub fn get_index(&self, label: &str, property_key: &str) -> Option<Arc<RwLock<VectorIndex>>> {
        let key = IndexKey {
            label: label.to_string(),
            property_key: property_key.to_string(),
        };
        
        let indices = self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        indices.get(&key).cloned()
    }

    /// Add a vector to an index
    pub fn add_vector(
        &self,
        label: &str,
        property_key: &str,
        node_id: NodeId,
        vector: &Vec<f32>,
    ) -> VectorResult<()> {
        match self.get_index(label, property_key) {
            Some(index_lock) => {
                let mut index = index_lock.write().map_err(|_| poisoned_lock("index"))?;
                index.add(node_id, vector)
            }
            // Returning Ok here made a vector added to a non-existent index indistinguishable
            // from one that was stored, which is how auto-embed could generate thousands of
            // embeddings that went nowhere without a single error (#310). Callers that treat
            // a missing index as acceptable can still ignore the result; they can no longer
            // do so unknowingly (#1569).
            None => Err(VectorError::IndexError(format!(
                "no vector index for {}.{}; vector for node {} was not stored",
                label,
                property_key,
                node_id.as_u64()
            ))),
        }
    }

    /// Drop `node_id` from every index: the node was deleted (#1968).
    pub fn remove_node(&self, node_id: NodeId) {
        for index in self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner).values() {
            index.write().unwrap_or_else(std::sync::PoisonError::into_inner).remove(node_id);
        }
    }

    /// Drop `node_id` from the indexes on `label`, or only the one on
    /// `property_key` when given: the node lost the label, or the property
    /// stopped holding a vector (#1968).
    pub fn remove_from(&self, label: &str, property_key: Option<&str>, node_id: NodeId) {
        for (key, index) in self
            .indices
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            if key.label == label && property_key.is_none_or(|p| key.property_key == p) {
                index.write().unwrap_or_else(std::sync::PoisonError::into_inner).remove(node_id);
            }
        }
    }

    /// Remove one vector index declaration and its name/model metadata.
    /// Returns `false` when no index covered the requested label/property.
    pub fn drop_index(&self, label: &str, property_key: &str) -> bool {
        let key = IndexKey {
            label: label.to_string(),
            property_key: property_key.to_string(),
        };
        let removed = self
            .indices
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&key)
            .is_some();
        if removed {
            self.names
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|_, named_key| named_key != &key);
            self.model_ids
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&key);
        }
        removed
    }

    /// Search an index.
    ///
    /// No index is an error, not an empty answer. It used to return `[]`, so a
    /// vector search over an index that was never created, or that did not
    /// come back after a restart, read exactly like "nothing is similar" --
    /// the one failure in the index contract that nothing could see (#1660).
    /// The full-text procedure already says `no full-text index named ...`;
    /// this is the same rule for vectors.
    pub fn search(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        let index_lock = self.get_index(label, property_key).ok_or_else(|| self.missing(label, property_key))?;
        let index = index_lock.read().map_err(|_| poisoned_lock("index"))?;
        index.search(query, k)
    }

    /// The error a search over an index that does not exist raises. Names the
    /// indexes that do, so a typo in the label or property is visible.
    fn missing(&self, label: &str, property_key: &str) -> VectorError {
        let known: Vec<String> = self
            .indices
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .map(|k| format!(":{}({})", k.label, k.property_key))
            .collect();
        VectorError::IndexError(format!(
            "no vector index on :{label}({property_key}). {}",
            if known.is_empty() {
                format!("None exists; CREATE VECTOR INDEX <name> FOR (n:{label}) ON (n.{property_key}) creates one.")
            } else {
                format!("Known vector indexes: {}", known.join(", "))
            }
        ))
    }

    /// Every index as a persistable declaration (#1477).
    ///
    /// Carries what `dump_all` drops: the **name** the DDL gave the index, and
    /// its quantization. Neither was in `metadata.json`, so a dump/load round
    /// trip restored an index that `db.index.vector.queryNodes('vidx', ...)`
    /// could not resolve — `index_names()` came back empty and the error could
    /// not even name the index that had in fact been loaded.
    ///
    /// HNSW parameters other than the defaults follow as a separate
    /// `VectorParams` record (#1971), so a catalog with none decodes as before.
    pub fn definitions(&self) -> Vec<crate::index::catalog::IndexDefinition> {
        use crate::index::catalog::IndexDefinition;
        let names = self.names.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let indices = self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = Vec::new();
        for (key, index_lock) in indices.iter() {
            let index = index_lock.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            out.push(IndexDefinition::Vector {
                name: names
                    .iter()
                    .find(|(_, k)| *k == key)
                    .map(|(n, _)| n.clone()),
                label: key.label.clone(),
                property: key.property_key.clone(),
                dimensions: index.dimensions(),
                metric: index.metric(),
                quantization: index.quantization(),
            });
            let params = index.params();
            if params != HnswParams::default() {
                out.push(IndexDefinition::VectorParams {
                    label: key.label.clone(),
                    property: key.property_key.clone(),
                    m: params.m,
                    ef_construction: params.ef_construction,
                    ef: params.ef,
                });
            }
            // Likewise the kind, when it is not HNSW (#1975).
            let kind = index.kind();
            if kind != IndexKind::Hnsw {
                out.push(IndexDefinition::VectorKind {
                    label: key.label.clone(),
                    property: key.property_key.clone(),
                    kind,
                });
            }
        }
        out
    }

    /// List all indices
    pub fn list_indices(&self) -> Vec<IndexKey> {
        let indices = self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        indices.keys().cloned().collect()
    }

    /// Per-index memory, one row per vector index, counting the HNSW graph as
    /// well as the vectors (NDS-14).
    pub fn index_memory(&self) -> Vec<crate::index::IndexMemory> {
        let names = self.names.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let indices = self.indices.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        indices
            .iter()
            .map(|(key, lock)| {
                let index = lock.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                crate::index::IndexMemory {
                    kind: "vector",
                    name: names.iter().find(|(_, k)| *k == key).map(|(n, _)| n.clone()),
                    label: key.label.clone(),
                    property: key.property_key.clone(),
                    bytes: index.resident_bytes(),
                    entries: index.len(),
                    superseded: Some(index.superseded()),
                }
            })
            .collect()
    }

    /// Search across ALL indices (every label + property), merge the per-index
    /// hits, and return the global top-k by distance.
    ///
    /// This backs the "no label given" default in the vector-search API: instead
    /// of guessing a single label, the query vector is run against every index
    /// whose dimensionality matches, so a caller who doesn't know (or care) which
    /// label holds the answer still gets the best matches across the whole graph.
    /// Indices whose dimension differs from the query are skipped (a query vector
    /// can only be compared within its own embedding space).
    pub fn search_all(&self, query: &[f32], k: usize) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_each(query, k, |_, index| index.search(query, k))
    }

    /// Run `search` on every index whose dimension is the query's, in
    /// parallel when there is more than one (#1976), and merge the hits to a
    /// global top-`k`.
    ///
    /// The (key, index) pairs are snapshotted first, so the map lock is not
    /// held across the searches; each search takes only its own index's read
    /// lock. The merge runs after every search has finished, in the order
    /// the indexes were listed, so it is the merge the sequential loop did.
    fn search_each(
        &self,
        query: &[f32],
        k: usize,
        search: impl Fn(&IndexKey, &VectorIndex) -> VectorResult<Vec<(NodeId, f32)>> + Sync,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        use rayon::prelude::*;
        let indexes: Vec<(IndexKey, Arc<RwLock<VectorIndex>>)> = self
            .indices
            .read()
            .map_err(|_| poisoned_lock("index registry"))?
            .iter()
            .map(|(key, lock)| (key.clone(), Arc::clone(lock)))
            .collect();
        let one = |(key, lock): &(IndexKey, Arc<RwLock<VectorIndex>>)| {
            let index = lock.read().map_err(|_| poisoned_lock("index"))?;
            if index.dimensions() != query.len() {
                return Ok(Vec::new());
            }
            search(key, &index)
        };
        let hits: Vec<Vec<(NodeId, f32)>> = if indexes.len() > 1 {
            indexes.par_iter().map(one).collect::<VectorResult<_>>()?
        } else {
            indexes.iter().map(one).collect::<VectorResult<_>>()?
        };
        // A node can be indexed under more than one (label, property); keep only
        // its best (smallest) distance so it isn't returned twice.
        let mut best: HashMap<NodeId, f32> = HashMap::new();
        for (node_id, distance) in hits.into_iter().flatten() {
            best.entry(node_id)
                .and_modify(|d| {
                    if distance < *d {
                        *d = distance;
                    }
                })
                .or_insert(distance);
        }
        let mut merged: Vec<(NodeId, f32)> = best.into_iter().collect();
        merged.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        merged.truncate(k);
        Ok(merged)
    }

    /// [`search`](Self::search), keeping only the nodes `keep` accepts, still
    /// returning up to `k` of them (#1605).
    ///
    /// The HNSW graph has no delete, so a node that lost the indexed label (or
    /// was deleted) is still in it. Asking for `k` and filtering would return
    /// fewer than `k`, so the search widens until it has `k` kept nodes or has
    /// looked at every vector. A node indexed twice -- it lost the label and
    /// regained it -- is returned once, at its best distance.
    pub fn search_filtered(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_filtered_ef(label, property_key, query, k, None, keep)
    }

    /// [`search_filtered`](Self::search_filtered) with a search width for
    /// this query (#1971).
    pub fn search_filtered_ef(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        // No index is an error, as in [`Self::search`] (#1660).
        let index_lock = self.get_index(label, property_key).ok_or_else(|| self.missing(label, property_key))?;
        let index = index_lock.read().map_err(|_| poisoned_lock("index"))?;
        widen(&index, query, k, ef, &keep)
    }

    /// The `k` nearest among the nodes `keep` passes, by one graph search
    /// that tests `keep` during the walk rather than after it (#1999). See
    /// [`VectorIndex::search_inline_where`]. The walk can reach a node more
    /// than once, and `keep` can be a query's WHERE, so each node is asked
    /// once and the answer remembered.
    pub fn search_inline_ef(
        &self,
        label: &str,
        property_key: &str,
        query: &[f32],
        k: usize,
        ef: Option<usize>,
        keep: impl Fn(NodeId) -> bool,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        let index_lock = self.get_index(label, property_key).ok_or_else(|| self.missing(label, property_key))?;
        let index = index_lock.read().map_err(|_| poisoned_lock("index"))?;
        let asked = std::cell::RefCell::new(HashMap::new());
        let keep = |id: NodeId| *asked.borrow_mut().entry(id).or_insert_with(|| keep(id));
        index.search_inline_where(query, k, ef, &keep)
    }

    /// [`search_all`](Self::search_all), keeping only the `(label, node)` pairs
    /// `keep` accepts (#1605).
    ///
    /// The indexes are searched in parallel, so `keep` is called from
    /// several threads at once (#1976).
    pub fn search_all_filtered(
        &self,
        query: &[f32],
        k: usize,
        keep: impl Fn(&str, NodeId) -> bool + Sync,
    ) -> VectorResult<Vec<(NodeId, f32)>> {
        self.search_each(query, k, |key, index| {
            widen(index, query, k, None, &|id| keep(&key.label, id))
        })
    }

    /// Drop and rebuild a specific HNSW index from a caller-supplied vector list.
    ///
    /// Snapshot import (create_node_stub / create_node) bypasses the event loop
    /// that normally calls add_vector, leaving the HNSW empty even though node
    /// properties carry Vector values. Rebuilding from scratch is idempotent and
    /// avoids the duplicate entries that would occur if add_vector were called on
    /// top of a partially-populated index.
    pub fn rebuild_for_label(
        &self,
        label: &str,
        property_key: &str,
        vectors: &[(NodeId, Vec<f32>)],
    ) -> VectorResult<()> {
        let key = IndexKey {
            label: label.to_string(),
            property_key: property_key.to_string(),
        };
        // Read dims + metric + quantization under a short read lock, then
        // release before building.
        //
        // Quantization has to come across with the rest. `CREATE VECTOR INDEX
        // ... OPTIONS {quantization: "fp16"}` registers the index and the
        // operator then backfills it through here, so a rebuild that rebuilt
        // at full precision silently undid the option one statement after it
        // was honoured -- the caller asked for half the memory, got an f32
        // index, and was told the statement succeeded (#1385).
        // So do the HNSW parameters (#1971), for the same reason.
        // And the kind (#1975).
        let (dims, metric, quantization, params, kind) = {
            let indices = self.indices.read().map_err(|_| poisoned_lock("index registry"))?;
            match indices.get(&key) {
                Some(idx_lock) => {
                    let idx = idx_lock.read().map_err(|_| poisoned_lock("index"))?;
                    (idx.dimensions(), idx.metric(), idx.quantization(), idx.params(), idx.kind())
                }
                None => return Ok(()), // no index registered for this key — nothing to do
            }
        };
        // Build a fresh HNSW outside any lock (potentially expensive for large datasets).
        // Skip individual vectors that don't match the index dimension rather than
        // aborting the whole rebuild — a single malformed embedding must not leave the
        // entire index empty (which then returns 0 results / panics on search).
        let mut new_index = VectorIndex::with_kind(dims, metric, quantization, params, kind);
        let mut skipped = 0usize;
        for (node_id, vec) in vectors {
            if new_index.add_untrained(*node_id, vec).is_err() {
                skipped += 1;
            }
        }
        // An IVF index trains once, on everything, rather than as it grew.
        new_index.train_if_due();
        if skipped > 0 {
            eprintln!(
                "[vector] rebuild {}.{}: indexed {} vectors, skipped {} with mismatched dimension (expected {})",
                label, property_key, vectors.len() - skipped, skipped, dims
            );
        }
        // Swap in via write lock on the existing Arc so concurrent readers see
        // the updated index without needing to re-acquire the outer map lock.
        let indices = self.indices.read().map_err(|_| poisoned_lock("index registry"))?;
        if let Some(idx_lock) = indices.get(&key) {
            *idx_lock.write().map_err(|_| poisoned_lock("index"))? = new_index;
        }
        Ok(())
    }

    /// Publish a complete checksummed vector generation. The caller must hold
    /// its graph mutation barrier for a consistent cross-index snapshot.
    pub fn checkpoint_all(&self, path: &std::path::Path) -> VectorResult<()> {
        use std::io::Write;
        std::fs::create_dir_all(path)?;
        let generation = format!("generation-{}", uuid::Uuid::new_v4());
        let staged = path.join(&generation);
        std::fs::create_dir(&staged)?;
        // dump_all historically derived filenames from labels. Refuse path
        // separators and ambiguous collisions before writing outside staging.
        let mut filenames = std::collections::HashSet::new();
        for key in self.list_indices() {
            let name = format!("{}_{}.hnsw", key.label, key.property_key);
            if std::path::Path::new(&name).components().count() != 1 || !filenames.insert(name) {
                return Err(VectorError::IndexError("unsafe or colliding vector checkpoint filename".into()));
            }
        }
        self.write_all(&staged, true)?;
        super::checkpoint::seal(&staged)?;
        let mut pointer = tempfile::NamedTempFile::new_in(path)?;
        writeln!(pointer, "{generation}")?;
        pointer.as_file().sync_all()?;
        pointer.persist(path.join("CURRENT")).map_err(|e| VectorError::Io(e.error))?;
        // Make the rename's directory entry durable. Unix only, for the
        // reason already written down in `snapshot::persist` (#1696): a
        // directory is opened like a file there and fsyncing it is what
        // commits a rename, while Windows refuses to open one with
        // `File::open` ("Access is denied", os error 5) and NTFS journals
        // the rename itself, so there is no directory entry to flush.
        //
        // Without the guard this failed on every publish, not only a
        // republish, because the fsync follows the rename unconditionally.
        #[cfg(unix)]
        std::fs::File::open(path)?.sync_all()?;
        Ok(())
    }

    /// Load only a fully verified generation, leaving live indexes intact on
    /// corruption or decode errors. Legacy dumps remain readable.
    ///
    /// Each index whose graph verified is reloaded from it without
    /// re-inserting a vector; any other is rebuilt from its vector list
    /// (#1973). The report says which happened.
    pub fn recover_checkpoint(&self, path: &std::path::Path) -> VectorResult<CheckpointRecovery> {
        let (source, graphs) = match super::checkpoint::generation(path)? {
            Some(generation) => {
                let graphs = super::checkpoint::verify(&generation)?;
                (generation, Some(graphs))
            }
            None => (path.to_path_buf(), None),
        };
        if !source.exists() || !source.join("metadata.json").exists() {
            return Ok(CheckpointRecovery::default());
        }
        let staged = Self::new();
        let report = staged.read_all(&source, graphs.as_ref())?;
        // Acquire all destination locks before publishing any component.
        let mut indices = self.indices.write().map_err(|_| poisoned_lock("index registry"))?;
        let mut names = self.names.write().map_err(|_| poisoned_lock("name registry"))?;
        let mut models = self.model_ids.write().map_err(|_| poisoned_lock("model registry"))?;
        *indices = std::mem::take(
            &mut *staged
                .indices
                .write()
                .map_err(|_| poisoned_lock("staged index registry"))?,
        );
        *names = std::mem::take(
            &mut *staged
                .names
                .write()
                .map_err(|_| poisoned_lock("staged name registry"))?,
        );
        *models = std::mem::take(
            &mut *staged
                .model_ids
                .write()
                .map_err(|_| poisoned_lock("staged model registry"))?,
        );
        Ok(report)
    }

    /// Save all indices to a directory
    pub fn dump_all(&self, path: &std::path::Path) -> VectorResult<()> {
        self.write_all(path, false)
    }

    /// Save all indices, and with `graphs` each one's HNSW graph too, read
    /// under the same lock as its vector list so the two agree (#1973).
    fn write_all(&self, path: &std::path::Path, graphs: bool) -> VectorResult<()> {
        if !path.exists() {
            std::fs::create_dir_all(path)?;
        }

        let indices = self.indices.read().map_err(|_| poisoned_lock("index registry"))?;
        let model_ids = self.model_ids.read().map_err(|_| poisoned_lock("model registry"))?;
        let names = self.names.read().map_err(|_| poisoned_lock("name registry"))?;
        let mut metadata = Vec::new();

        for (key, index_lock) in indices.iter() {
            let index = index_lock.read().map_err(|_| poisoned_lock("index"))?;
            let index_filename = format!("{}_{}.hnsw", key.label, key.property_key);
            let index_path = path.join(&index_filename);
            index.dump(&index_path)?;
            if graphs {
                index.dump_graph(path, &index_filename)?;
                index.dump_partition(path, &index_filename)?;
            }

            let mut entry = serde_json::json!({
                "label": key.label,
                "property_key": key.property_key,
                "dimensions": index.dimensions(),
                "metric": index.metric(),
                "quantization": index.quantization(),
                "params": index.params(),
                "kind": index.kind(),
                "filename": index_filename,
            });
            // Written only when known, so an index whose model is unknown
            // round-trips as unknown rather than as some placeholder (#275).
            if let Some(model_id) = model_ids.get(key) {
                entry["model_id"] = serde_json::Value::String(model_id.clone());
            }
            entry["names"] = serde_json::json!(names.iter()
                .filter(|(_, target)| *target == key).map(|(name, _)| name.clone()).collect::<Vec<_>>());
            metadata.push(entry);
        }

        let metadata_path = path.join("metadata.json");
        let metadata_file = std::fs::File::create(metadata_path)?;
        serde_json::to_writer_pretty(metadata_file, &metadata)
            .map_err(|e| crate::vector::VectorError::IndexError(e.to_string()))?;

        Ok(())
    }

    /// Load all indices from a directory
    pub fn load_all(&self, path: &std::path::Path) -> VectorResult<()> {
        self.read_all(path, None).map(|_| ())
    }

    /// Load all indices. `graphs` names the graph files a checkpoint
    /// manifest verified; an index whose three graph files are all among
    /// them is reloaded from its graph, and any other -- or one whose graph
    /// will not load -- is rebuilt from its vector list (#1973). `None`
    /// trusts no graph file, since nothing has checked them.
    fn read_all(
        &self,
        path: &std::path::Path,
        graphs: Option<&std::collections::BTreeSet<String>>,
    ) -> VectorResult<CheckpointRecovery> {
        let mut report = CheckpointRecovery::default();
        if !path.exists() {
            return Ok(report);
        }

        let metadata_path = path.join("metadata.json");
        if !metadata_path.exists() {
            return Ok(report);
        }

        let metadata_file = std::fs::File::open(metadata_path)?;
        let metadata: Vec<serde_json::Value> = serde_json::from_reader(metadata_file)
            .map_err(|e| crate::vector::VectorError::IndexError(e.to_string()))?;

        let mut indices = self
            .indices
            .write()
            .map_err(|_| VectorError::IndexError("vector index registry lock is poisoned".into()))?;
        let mut model_ids = self
            .model_ids
            .write()
            .map_err(|_| VectorError::IndexError("vector model registry lock is poisoned".into()))?;
        for item in metadata {
            let field = |name: &str| {
                item.get(name)
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        VectorError::IndexError(format!("invalid vector checkpoint field: {name}"))
                    })
            };
            let label = field("label")?;
            let property_key = field("property_key")?;
            let dimensions = item
                .get("dimensions")
                .and_then(serde_json::Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| {
                    VectorError::IndexError("invalid vector checkpoint dimensions".into())
                })?;
            let metric: DistanceMetric = serde_json::from_value(item["metric"].clone())
                .map_err(|e| crate::vector::VectorError::IndexError(e.to_string()))?;
            let filename = field("filename")?;
            let mut path_components = std::path::Path::new(filename).components();
            if !matches!(
                path_components.next(),
                Some(std::path::Component::Normal(_))
            )
                || path_components.next().is_some()
            {
                return Err(VectorError::IndexError(
                    "vector checkpoint filename must be a single path component".into(),
                ));
            }

            let index_path = path.join(filename);
            // Optional: metadata written before #1971 has no `params`, and its
            // index was built with the defaults.
            let params: HnswParams = match item.get("params") {
                Some(v) => serde_json::from_value(v.clone())
                    .map_err(|e| crate::vector::VectorError::IndexError(e.to_string()))?,
                None => HnswParams::default(),
            };
            let quantization = match item.get("quantization") {
                Some(q) => serde_json::from_value(q.clone()).map_err(|e| VectorError::IndexError(e.to_string()))?,
                None => Quantization::None,
            };
            // Optional: metadata written before #1975 has no `kind`, and its
            // index is HNSW.
            let kind: IndexKind = match item.get("kind") {
                Some(v) => serde_json::from_value(v.clone()).map_err(|e| VectorError::IndexError(e.to_string()))?,
                None => IndexKind::Hnsw,
            };
            let verified = graphs.is_some_and(|ok| {
                if kind.is_ivf() {
                    ok.contains(&format!("{filename}{PARTITION_SUFFIX}"))
                } else {
                    GRAPH_SUFFIXES.iter().all(|s| ok.contains(&format!("{filename}{s}")))
                }
            });
            let reloaded = if verified {
                let loaded = if kind.is_ivf() {
                    VectorIndex::load_partition(path, filename, dimensions, metric, quantization, params, kind)
                } else {
                    VectorIndex::load_graph(path, filename, dimensions, metric, quantization, params)
                };
                match loaded {
                    Ok(index) => Some(index),
                    Err(e) => {
                        eprintln!("[vector] {filename}: {e}; rebuilding from the vector list");
                        None
                    }
                }
            } else {
                None
            };
            let index = match reloaded {
                Some(index) => {
                    report.graphs_loaded += 1;
                    index
                }
                None => {
                    let index = VectorIndex::load_with_kind(&index_path, dimensions, metric, quantization, params, kind)?;
                    report.rebuilt += 1;
                    report.vectors_reinserted += index.len();
                    index
                }
            };
            
            let key = IndexKey {
                label: label.to_string(),
                property_key: property_key.to_string(),
            };
            // Optional: metadata written before #275 has no `model_id`, and an
            // index loaded from it has an unknown model -- searchable, never
            // refused.
            match item.get("model_id").and_then(|v| v.as_str()).map(str::trim) {
                Some(m) if !m.is_empty() => {
                    model_ids.insert(key.clone(), m.to_string());
                }
                _ => {
                    model_ids.remove(&key);
                }
            }
            if let Some(names) = item.get("names").and_then(|n| n.as_array()) {
                for name in names.iter().filter_map(|n| n.as_str()) {
                    self.names
                        .write()
                        .map_err(|_| {
                            VectorError::IndexError("vector name registry lock is poisoned".into())
                        })?
                        .insert(name.to_string(), key.clone());
                }
            }
            indices.insert(key, Arc::new(RwLock::new(index)));
        }

        Ok(report)
    }
}

impl Default for VectorIndexManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn poison<T>(lock: &std::sync::RwLock<T>) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = lock.write().unwrap();
            panic!("poison lock for regression test");
        }));
    }

    #[test]
    fn model_ids_need_an_index_and_an_empty_one_clears() {
        let mgr = VectorIndexManager::default();
        assert!(!mgr.set_model_id("Doc", "v", "m1"), "no index yet");
        assert_eq!(mgr.bind_model_if_unset("Doc", "v", "m1"), None);

        mgr.create_index("Doc", "v", 2, DistanceMetric::Cosine)
            .unwrap();
        assert_eq!(
            mgr.bind_model_if_unset("Doc", "v", "  "),
            None,
            "blank binds nothing"
        );
        assert!(mgr.set_model_id("Doc", "v", " m1 "));
        assert_eq!(mgr.model_id("Doc", "v").as_deref(), Some("m1"));
        assert_eq!(
            mgr.bind_model_if_unset("Doc", "v", ""),
            Some("m1".to_string())
        );
        assert_eq!(
            mgr.bind_model_if_unset("Doc", "v", "m2"),
            Some("m1".to_string())
        );
        assert!(mgr.set_model_id("Doc", "v", ""));
        assert_eq!(mgr.model_id("Doc", "v"), None);
    }

    #[test]
    fn adding_to_or_searching_a_missing_index_is_an_error() {
        let mgr = VectorIndexManager::new();
        assert!(matches!(
            mgr.add_vector("Nope", "v", NodeId::new(1), &vec![1.0, 0.0]),
            Err(VectorError::IndexError(_))
        ));
        assert!(mgr.list_indices().is_empty());
        // Searching it is an error too, naming the index (#1660).
        let err = mgr.search("Nope", "v", &[1.0, 0.0], 3).unwrap_err().to_string();
        assert!(err.contains("no vector index on :Nope(v)"), "{err}");
        assert!(err.contains("CREATE VECTOR INDEX"), "{err}");
        // With one index present, the error says which exist.
        mgr.create_index("Doc", "v", 2, DistanceMetric::Cosine).unwrap();
        let err = mgr.search("Nope", "v", &[1.0, 0.0], 3).unwrap_err().to_string();
        assert!(err.contains(":Doc(v)"), "{err}");
    }

    #[test]
    fn search_all_skips_indexes_of_another_dimension_and_keeps_the_best_distance() {
        let mgr = VectorIndexManager::new();
        mgr.create_index("A", "v", 2, DistanceMetric::Cosine)
            .unwrap();
        mgr.create_index("B", "v", 2, DistanceMetric::Cosine)
            .unwrap();
        mgr.create_index("C", "v", 3, DistanceMetric::Cosine)
            .unwrap();
        mgr.add_vector("A", "v", NodeId::new(1), &vec![1.0, 0.0])
            .unwrap();
        mgr.add_vector("B", "v", NodeId::new(1), &vec![0.6, 0.8])
            .unwrap();
        mgr.add_vector("B", "v", NodeId::new(2), &vec![0.0, 1.0])
            .unwrap();
        mgr.add_vector("C", "v", NodeId::new(3), &vec![1.0, 0.0, 0.0])
            .unwrap();

        let hits = mgr.search_all(&[1.0, 0.0], 5).unwrap();
        let ids: Vec<u64> = hits.iter().map(|(n, _)| n.as_u64()).collect();
        assert_eq!(
            ids,
            vec![1, 2],
            "node 1 once, at its better distance; C skipped"
        );
        assert!(hits[0].1 < 1e-6);
    }

    /// The parallel search over several indexes (#1976) returns what
    /// searching each index in turn and merging gives.
    #[test]
    fn search_all_over_many_indexes_equals_searching_each_in_turn() {
        let mgr = VectorIndexManager::new();
        let labels: Vec<String> = (0..8).map(|i| format!("L{i}")).collect();
        for (li, label) in labels.iter().enumerate() {
            mgr.create_index(label, "v", 16, DistanceMetric::L2).unwrap();
            for j in 0..20u64 {
                let v: Vec<f32> = (0..16)
                    .map(|d| ((li as u64 * 31 + j * 7 + d) % 13) as f32 / 13.0)
                    .collect();
                // Ids overlap across labels, so the dedup is exercised.
                mgr.add_vector(label, "v", NodeId::new(j + li as u64 * 10), &v)
                    .unwrap();
            }
        }
        let query: Vec<f32> = (0..16).map(|d| (d % 5) as f32 / 5.0).collect();
        let k = 10;

        let mut best: HashMap<NodeId, f32> = HashMap::new();
        for label in &labels {
            for (id, d) in mgr.search(label, "v", &query, k).unwrap() {
                let e = best.entry(id).or_insert(d);
                *e = e.min(d);
            }
        }
        let mut expected: Vec<(NodeId, f32)> = best.into_iter().collect();
        expected.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
        expected.truncate(k);

        let got = mgr.search_all(&query, k).unwrap();
        let dist = |v: &[(NodeId, f32)]| v.iter().map(|(_, d)| *d).collect::<Vec<_>>();
        // Distances, not ids: ties may come back in either order.
        assert_eq!(dist(&got), dist(&expected));

        // The filtered form applies `keep` per index, from several threads.
        let kept = mgr
            .search_all_filtered(&query, k, |label, _| label == "L3")
            .unwrap();
        let only_l3 = mgr.search("L3", "v", &query, k).unwrap();
        assert_eq!(dist(&kept), dist(&only_l3));
    }

    #[test]
    fn rebuild_skips_mismatched_vectors_and_ignores_unknown_indexes() {
        let mgr = VectorIndexManager::new();
        assert!(mgr
            .rebuild_for_label("Nope", "v", &[(NodeId::new(1), vec![1.0])])
            .is_ok());
        mgr.create_index("A", "v", 2, DistanceMetric::Cosine)
            .unwrap();
        mgr.rebuild_for_label(
            "A",
            "v",
            &[
                (NodeId::new(1), vec![1.0, 0.0]),
                (NodeId::new(2), vec![1.0, 0.0, 0.0]),
            ],
        )
        .unwrap();
        let idx = mgr.get_index("A", "v").unwrap();
        assert_eq!(idx.read().unwrap().len(), 1);
    }

    #[test]
    fn dump_and_load_round_trip_model_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vectors");
        let mgr = VectorIndexManager::new();
        mgr.create_index("A", "v", 2, DistanceMetric::Cosine)
            .unwrap();
        mgr.create_index("B", "w", 2, DistanceMetric::Cosine)
            .unwrap();
        mgr.add_vector("A", "v", NodeId::new(1), &vec![1.0, 0.0])
            .unwrap();
        mgr.set_model_id("A", "v", "model-a");
        mgr.dump_all(&path).unwrap();

        let loaded = VectorIndexManager::new();
        // A stale binding for B is dropped, since the dump has none for it.
        loaded
            .create_index("B", "w", 2, DistanceMetric::Cosine)
            .unwrap();
        loaded.set_model_id("B", "w", "stale");
        loaded.load_all(&path).unwrap();
        assert_eq!(loaded.model_id("A", "v").as_deref(), Some("model-a"));
        assert_eq!(loaded.model_id("B", "w"), None);
        assert_eq!(
            loaded.search("A", "v", &[1.0, 0.0], 1).unwrap()[0].0,
            NodeId::new(1)
        );
    }

    #[test]
    fn load_all_without_a_directory_or_metadata_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = VectorIndexManager::new();
        mgr.load_all(&dir.path().join("absent")).unwrap();
        mgr.load_all(dir.path()).unwrap();
        assert!(mgr.list_indices().is_empty());
    }

    #[test]
    fn load_all_rejects_malformed_metadata() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("metadata.json"), b"not json").unwrap();
        let mgr = VectorIndexManager::new();
        assert!(mgr.load_all(dir.path()).is_err());
    }

    #[test]
    fn load_all_rejects_missing_or_invalid_checkpoint_fields() {
        let base = serde_json::json!({
            "label": "Doc",
            "property_key": "embedding",
            "dimensions": 2,
            "metric": DistanceMetric::Cosine,
            "filename": "vectors.hnsw"
        });
        let mut cases = Vec::new();

        let mut missing_label = base.clone();
        missing_label.as_object_mut().unwrap().remove("label");
        cases.push(missing_label);

        let mut missing_property = base.clone();
        missing_property.as_object_mut().unwrap().remove("property_key");
        cases.push(missing_property);

        let mut missing_dimensions = base.clone();
        missing_dimensions.as_object_mut().unwrap().remove("dimensions");
        cases.push(missing_dimensions);

        let mut invalid_dimensions = base.clone();
        invalid_dimensions["dimensions"] = serde_json::json!(0);
        cases.push(invalid_dimensions);

        let mut missing_filename = base.clone();
        missing_filename.as_object_mut().unwrap().remove("filename");
        cases.push(missing_filename);

        for filename in ["../outside.hnsw", "/tmp/outside.hnsw", "nested/index.hnsw"] {
            let mut invalid_filename = base.clone();
            invalid_filename["filename"] = serde_json::json!(filename);
            cases.push(invalid_filename);
        }

        for metadata in cases {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("metadata.json"),
                serde_json::to_vec(&vec![metadata]).unwrap(),
            )
            .unwrap();
            assert!(
                VectorIndexManager::new().load_all(dir.path()).is_err(),
                "malformed checkpoint metadata must return an error"
            );
        }
    }

    #[test]
    fn search_returns_an_error_for_a_poisoned_index_lock() {
        let mgr = VectorIndexManager::new();
        mgr.create_index("Doc", "embedding", 2, DistanceMetric::Cosine)
            .unwrap();
        let index = mgr.get_index("Doc", "embedding").unwrap();
        poison(&index);

        let err = mgr
            .search("Doc", "embedding", &[1.0, 0.0], 1)
            .unwrap_err();
        assert!(err.to_string().contains("lock is poisoned"), "{err}");
    }
}

/// Search with a growing fetch size until `k` results pass `keep`, or the
/// index has nothing more to give. Results keep the search's order, which is
/// nearest first; a node already taken is skipped.
///
/// Widening stops once it would fetch a quarter of the index. Past that, few
/// nodes pass `keep`, the graph search is walking mostly nodes it will throw
/// away, and an exact scan of the ones that pass is both cheaper and right
/// (#1969). Each node is asked once: `keep` can be a query's WHERE.
fn widen(
    index: &VectorIndex,
    query: &[f32],
    k: usize,
    ef: Option<usize>,
    keep: &dyn Fn(NodeId) -> bool,
) -> VectorResult<Vec<(NodeId, f32)>> {
    let len = index.len();
    let asked = std::cell::RefCell::new(HashMap::new());
    let keep = |id: NodeId| *asked.borrow_mut().entry(id).or_insert_with(|| keep(id));
    // An IVF index applies the filter as it scans its lists, and probes more
    // of them until `k` pass (#1975); `ef` is this query's `nprobe`.
    if index.kind().is_ivf() {
        return index.search_ivf_where(query, k, ef, &keep);
    }
    // No shortcut for an empty index or `k == 0`: the search itself runs at
    // least once, so its checks -- a query of the wrong dimension -- still
    // refuse.
    let mut fetch = k.min(len);
    loop {
        // Include the base-layer links examined per candidate, not just the
        // number of returned candidates, when comparing with a filtered scan.
        // This also avoids accepting k passing but low-recall ANN results on
        // modest indexes where scanning was already competitive.
        let params = index.params();
        let candidates = fetch.saturating_add(index.superseded());
        let width = ef.or(params.ef)
            .unwrap_or_else(|| candidates.saturating_mul(2).max(64))
            .max(candidates);
        if k > 0 && len > 0 && width.saturating_mul(params.m).saturating_mul(2) >= len {
            super::work::exact_fallback();
            return index.search_exact_where(query, k, &keep);
        }
        super::work::graph_search();
        let mut seen = std::collections::HashSet::new();
        let kept: Vec<(NodeId, f32)> = index
            .search_ef(query, fetch, ef)?
            .into_iter()
            .filter(|(id, _)| seen.insert(*id) && keep(*id))
            .take(k)
            .collect();
        if kept.len() >= k || fetch >= len {
            return Ok(kept);
        }
        fetch = (fetch * 2).min(len);
        if fetch > len / 4 {
            super::work::exact_fallback();
            return index.search_exact_where(query, k, &keep);
        }
    }
}
