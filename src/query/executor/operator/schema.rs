//! Index and constraint DDL, and the `SHOW` and schema operators.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Create property index operator: CREATE INDEX ON :Person(id)
pub struct CreateIndexOperator {
    label: Label,
    property: String,
    executed: bool,
}

impl CreateIndexOperator {
    pub fn new(label: Label, property: String) -> Self {
        Self { label, property, executed: false }
    }
}

impl PhysicalOperator for CreateIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateIndexOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }

        // Declaring and backfilling both live on the store, so that the index
        // is recorded in the catalog that survives a restart (#1477) and the
        // two-tier backfill exists once rather than once here and once in
        // `CompositeCreateIndexOperator`.
        store.create_property_index(&self.label, &self.property);

        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateIndex".to_string(),
            details: format!(":{}({})", self.label.as_str(), self.property),
            children: Vec::new(),
        }
    }
}

/// Create vector index operator: CREATE VECTOR INDEX ...
pub struct CreateVectorIndexOperator {
    label: Label,
    property_key: String,
    dimensions: usize,
    similarity: String,
    /// How the index stores its values (NDS-09). Carried from the DDL rather
    /// than defaulted here: an option the parser accepted and the operator
    /// dropped would build a full-precision index for a caller who asked for
    /// half of one and report success.
    quantization: crate::vector::index::Quantization,
    /// `m`, `ef_construction` and the default `ef` (#1971).
    params: crate::vector::HnswParams,
    /// HNSW or IVF (#1975).
    kind: crate::vector::IndexKind,
    /// The name the DDL gave this index, kept so Neo4j's form of
    /// `db.index.vector.queryNodes(indexName, k, vector)` can resolve it (#1041).
    name: Option<String>,
    executed: bool,
}

impl CreateVectorIndexOperator {
    pub fn new(label: Label, property_key: String, dimensions: usize, similarity: String) -> Self {
        Self {
            label,
            property_key,
            dimensions,
            similarity,
            quantization: crate::vector::index::Quantization::None,
            params: crate::vector::HnswParams::default(),
            kind: crate::vector::IndexKind::Hnsw,
            name: None,
            executed: false,
        }
    }

    pub fn with_name(mut self, name: Option<String>) -> Self {
        self.name = name;
        self
    }

    pub fn with_quantization(mut self, q: crate::vector::index::Quantization) -> Self {
        self.quantization = q;
        self
    }

    pub fn with_params(mut self, params: crate::vector::HnswParams) -> Self {
        self.params = params;
        self
    }

    pub fn with_kind(mut self, kind: crate::vector::IndexKind) -> Self {
        self.kind = kind;
        self
    }
}

impl PhysicalOperator for CreateVectorIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateVectorIndexOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }

        let metric = match self.similarity.to_lowercase().as_str() {
            "cosine" => crate::vector::DistanceMetric::Cosine,
            "l2" | "euclidean" => crate::vector::DistanceMetric::L2,
            "inner_product" | "dot" => crate::vector::DistanceMetric::InnerProduct,
            _ => return Err(ExecutionError::RuntimeError(format!("Unsupported similarity metric: {}", self.similarity))),
        };

        store.create_vector_index_with_kind(self.name.as_deref(), self.label.as_str(),
                                            &self.property_key, self.dimensions, metric,
                                            self.quantization, self.params, self.kind)
            .map_err(|e| ExecutionError::GraphError(e.to_string()))?;

        // Backfill nodes that already carry the embedding. Registering the index without
        // populating it leaves every search returning nothing on a graph that was loaded
        // before the index was declared — which is the normal order for a bulk import
        // followed by DDL. `rebuild_vector_index` reads both the inline map and the
        // columnar store, so it covers whichever tier the vectors landed in.
        store.rebuild_vector_index();

        self.executed = true;
        
        // Return an empty record or a success record
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }
    fn describe(&self) -> OperatorDescription {
        let target = format!(":{}({})", self.label.as_str(), self.property_key);
        let named = match &self.name {
            Some(name) => format!("{} ON {}", name, target),
            None => target,
        };
        // HNSW prints its parameters as before #1975; IVF names its kind.
        let params = match self.kind {
            crate::vector::IndexKind::Hnsw => self.params.to_string(),
            crate::vector::IndexKind::Ivf(p) => {
                let show = |v: Option<usize>| v.map_or_else(|| "auto".to_string(), |v| v.to_string());
                format!("kind=ivf, nlist={}, nprobe={}", show(p.nlist), show(p.nprobe))
            }
        };
        OperatorDescription {
            name: "CreateVectorIndex".to_string(),
            details: format!(
                "{} dims={} {} quantization={:?} {}",
                named, self.dimensions, self.similarity, self.quantization, params
            ),
            children: Vec::new(),
        }
    }
}

/// `CREATE FULLTEXT INDEX <name> FOR (n:L) ON (n.prop)` (NDS-06).
pub struct CreateFullTextIndexOperator {
    name: String,
    label: Label,
    property_keys: Vec<String>,
    executed: bool,
}

impl CreateFullTextIndexOperator {
    pub fn new(name: String, label: Label, property_keys: Vec<String>) -> Self {
        Self { name, label, property_keys, executed: false }
    }
}

impl PhysicalOperator for CreateFullTextIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CREATE FULLTEXT INDEX is a write; it needs next_mut".to_string(),
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        // One index per property, named `<name>` for the first and
        // `<name>.<property>` for the rest. Neo4j's `ON EACH [a, b]` is one
        // index over two fields; this is two indexes queried under one name,
        // which differs in how scores combine across fields -- and refusing
        // the syntax would be worse than supporting it with the difference
        // written down (see docs/FULL-TEXT-SEARCH.md).
        for (i, key) in self.property_keys.iter().enumerate() {
            let name = if i == 0 {
                self.name.clone()
            } else {
                format!("{}.{}", self.name, key)
            };
            store.create_fulltext_index(&name, self.label.as_str(), key);
        }
        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) { self.executed = false; }
    fn is_mutating(&self) -> bool { true }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateFullTextIndex".to_string(),
            details: format!("{} ON :{}({})", self.name, self.label.as_str(),
                             self.property_keys.join(", ")),
            children: Vec::new(),
        }
    }
}

/// `DROP FULLTEXT INDEX <name>`.
pub struct DropFullTextIndexOperator {
    name: String,
    executed: bool,
}

impl DropFullTextIndexOperator {
    pub fn new(name: String) -> Self {
        Self { name, executed: false }
    }
}

impl PhysicalOperator for DropFullTextIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "DROP FULLTEXT INDEX is a write; it needs next_mut".to_string(),
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        // Dropping an index that is not there is an error, not a no-op: the
        // commonest cause is a typo in the name, and silently succeeding
        // leaves the real index in place and the caller believing otherwise.
        if !store.drop_fulltext_index(&self.name) {
            let known = store.fulltext.names();
            return Err(ExecutionError::RuntimeError(format!(
                "no full-text index named '{}'. {}",
                self.name,
                if known.is_empty() {
                    "None exists.".to_string()
                } else {
                    format!("Known: {}", known.join(", "))
                }
            )));
        }
        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) { self.executed = false; }
    fn is_mutating(&self) -> bool { true }
    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "DropFullTextIndex".to_string(),
            details: self.name.clone(),
            children: Vec::new(),
        }
    }
}

/// `CALL db.index.fulltext.queryNodes(name, query)` YIELD node, score.
pub struct FullTextSearchOperator {
    index_name: String,
    query: String,
    limit: usize,
    node_alias: String,
    score_alias: String,
    results: Option<std::vec::IntoIter<crate::index::fulltext::Hit>>,
}

impl FullTextSearchOperator {
    pub fn new(index_name: String, query: String, limit: usize,
               node_alias: String, score_alias: String) -> Self {
        Self { index_name, query, limit, node_alias, score_alias, results: None }
    }
}

impl PhysicalOperator for FullTextSearchOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let hits = store.fulltext.search(&self.index_name, &self.query, self.limit)
                .ok_or_else(|| {
                    let known = store.fulltext.names();
                    ExecutionError::RuntimeError(format!(
                        "no full-text index named '{}'. {}",
                        self.index_name,
                        if known.is_empty() {
                            "None has been created; CREATE FULLTEXT INDEX <name> FOR \
                             (n:Label) ON (n.property) makes one.".to_string()
                        } else {
                            format!("Known: {}", known.join(", "))
                        }
                    ))
                })?;
            self.results = Some(hits.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next().map(|hit| {
            let mut r = Record::new();
            r.bind(self.node_alias.clone(), Value::NodeRef(hit.node));
            r.bind(self.score_alias.clone(), Value::Property(PropertyValue::Float(hit.score)));
            r
        }))
    }

    fn reset(&mut self) { self.results = None; }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "FullTextSearch".to_string(),
            details: format!("{} ~ {:?}", self.index_name, self.query),
            children: Vec::new(),
        }
    }
}

/// Composite create index operator: CREATE INDEX ON :Label(prop1, prop2, ...)
pub struct CompositeCreateIndexOperator {
    label: Label,
    properties: Vec<String>,
    executed: bool,
}

impl CompositeCreateIndexOperator {
    pub fn new(label: Label, properties: Vec<String>) -> Self {
        Self { label, properties, executed: false }
    }
}

impl PhysicalOperator for CompositeCreateIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CompositeCreateIndexOperator requires mutable store access.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }

        // Create individual indexes for each property
        // A composite index is N single-property indexes, which is how it is
        // planned and how it is listed by `SHOW INDEXES`.
        for property in self.properties.clone() {
            store.create_property_index(&self.label, &property);
        }

        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateCompositeIndex".to_string(),
            details: format!(":{}({})", self.label.as_str(), self.properties.join(", ")),
            children: Vec::new(),
        }
    }
}

/// Create unique constraint operator
pub struct CreateConstraintOperator {
    label: Label,
    property: String,
    on_duplicate: Option<crate::query::ast::OnDuplicate>,
    executed: bool,
}

impl CreateConstraintOperator {
    pub fn new(label: Label, property: String) -> Self {
        Self {
            label,
            property,
            on_duplicate: None,
            executed: false,
        }
    }

    /// `OPTIONS {onDuplicate: ...}` from the DDL (#2176). `None` leaves an
    /// existing constraint's mode alone.
    pub fn with_on_duplicate(
        mut self,
        on_duplicate: Option<crate::query::ast::OnDuplicate>,
    ) -> Self {
        self.on_duplicate = on_duplicate;
        self
    }
}

impl PhysicalOperator for CreateConstraintOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateConstraintOperator requires mutable store access.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }

        // The duplicate check, the declaration and the backfill all live on
        // the store, so the constraint is recorded in the catalog that survives
        // a restart (#1477). An unpersisted constraint is not a slower query:
        // the first duplicate after the restart goes in.
        store
            .create_unique_constraint(&self.label, &self.property)
            .map_err(ExecutionError::RuntimeError)?;
        if let Some(mode) = self.on_duplicate {
            store
                .set_unique_constraint_on_duplicate(
                    &self.label,
                    &self.property,
                    mode == crate::query::ast::OnDuplicate::Update,
                )
                .map_err(ExecutionError::RuntimeError)?;
        }

        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateConstraint".to_string(),
            details: match self.on_duplicate {
                Some(crate::query::ast::OnDuplicate::Update) => format!(
                    "UNIQUE :{}({}) ON DUPLICATE UPDATE",
                    self.label.as_str(),
                    self.property
                ),
                _ => format!("UNIQUE :{}({})", self.label.as_str(), self.property),
            },
            children: Vec::new(),
        }
    }
}

/// Drop index operator: DROP INDEX ON :Label(property)
pub struct DropIndexOperator {
    label: Label,
    property: String,
    executed: bool,
}

impl DropIndexOperator {
    pub fn new(label: Label, property: String) -> Self {
        Self { label, property, executed: false }
    }
}

impl PhysicalOperator for DropIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "DropIndexOperator requires mutable store access. Use next_mut instead.".to_string()
        ))
    }

    fn next_mut(&mut self, store: &mut GraphStore, _tenant_id: &str) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }

        // Through the store, so the drop reaches the persisted catalog. A drop
        // that only cleared memory came back on the next restart (#1477).
        if !store.drop_property_index(&self.label, &self.property) {
            return Err(ExecutionError::RuntimeError(format!(
                "Index on `:{}({})` does not exist. Use SHOW INDEXES to see the ones that do.",
                self.label.as_str(),
                self.property
            )));
        }

        self.executed = true;
        Ok(Some(Record::new()))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "DropIndex".to_string(),
            details: format!(":{}({})", self.label.as_str(), self.property),
            children: Vec::new(),
        }
    }
}

/// Show indexes operator: SHOW INDEXES
pub struct ShowIndexesOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl ShowIndexesOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for ShowIndexesOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            // Every index a caller can create with DDL, not just the property
            // ones. A vector index built by `CREATE VECTOR INDEX` was absent
            // from the one statement that says what exists, so the only way to
            // find out whether it had been created was to search it and read
            // an empty result -- which is what a correct index over no matching
            // data also returns.
            // The fourth field is a vector index's dead entries and its live
            // ones (#1972); `None` for every other kind.
            type Row = (String, String, String, Option<(usize, usize)>);
            let mut rows: Vec<Row> = store
                .property_index
                .list_indexes()
                .into_iter()
                .map(|(label, property)| {
                    (label.as_str().to_string(), property, "BTREE".to_string(), None)
                })
                .collect();
            rows.extend(
                store
                    .vector_index
                    .list_indices()
                    .into_iter()
                    .map(|k| {
                        // With its HNSW parameters (#1971), in the bracket the
                        // other kinds use for their name.
                        let index = store.vector_index.get_index(&k.label, &k.property_key);
                        let index = index.as_ref().map(|i| i.read().unwrap());
                        // An IVF index names its kind instead (#1975).
                        let params = index
                            .as_ref()
                            .map(|i| i.describe())
                            .unwrap_or_else(|| crate::vector::HnswParams::default().to_string());
                        // Deleted and replaced vectors stay in the graph until
                        // a fifth of it is dead and it is rebuilt (#1968), and a
                        // search walks through them. How many there are is what
                        // says how far from that rebuild the index is (#1972).
                        let dead = index.as_ref().map(|i| (i.superseded(), i.len()));
                        (k.label, k.property_key, format!("VECTOR[{params}]"), dead)
                    }),
            );
            // Full-text indexes too, or the only way to learn that one exists
            // is to search it and read the error naming the ones that do. The
            // name is included because `db.index.fulltext.queryNodes`
            // addresses an index by name and nothing else exposes it.
            rows.extend(
                store
                    .fulltext
                    .listing()
                    .into_iter()
                    .map(|(name, label, property)| {
                        (label, property, format!("FULLTEXT[{name}]"), None)
                    }),
            );
            rows.extend(
                store
                    .point_index
                    .listing()
                    .into_iter()
                    .map(|(name, label, property)| {
                        (label, property, format!("POINT[{name}]"), None)
                    }),
            );
            // Both registries are hash maps, so the listing order is otherwise
            // arbitrary and differs run to run.
            rows.sort();

            let mut records = Vec::new();
            for (label, property, kind, dead) in rows {
                let mut record = Record::new();
                record.bind("label".to_string(), Value::Property(PropertyValue::String(label)));
                record.bind("property".to_string(), Value::Property(PropertyValue::String(property)));
                record.bind("type".to_string(), Value::Property(PropertyValue::String(kind)));
                // `superseded`: entries still in a vector index's graph that no
                // longer answer for a node. `supersededRatio`: their share of
                // the graph, which triggers a rebuild at 0.2. Null for the
                // kinds that delete in place.
                let (superseded, ratio) = match dead {
                    Some((dead, live)) => {
                        let total = dead + live;
                        let ratio = if total == 0 { 0.0 } else { dead as f64 / total as f64 };
                        (PropertyValue::Integer(dead as i64), PropertyValue::Float(ratio))
                    }
                    None => (PropertyValue::Null, PropertyValue::Null),
                };
                record.bind("superseded".to_string(), Value::Property(superseded));
                record.bind("supersededRatio".to_string(), Value::Property(ratio));
                records.push(record);
            }
            self.results = Some(records.into_iter());
        }

        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowIndexes".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// Show constraints operator: SHOW CONSTRAINTS
pub struct ShowConstraintsOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl ShowConstraintsOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for ShowConstraintsOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let constraints = store.property_index.list_constraints();
            let mut records = Vec::new();
            for (label, property) in constraints {
                let mut record = Record::new();
                record.bind("label".to_string(), Value::Property(PropertyValue::String(label.as_str().to_string())));
                record.bind("property".to_string(), Value::Property(PropertyValue::String(property)));
                record.bind("type".to_string(), Value::Property(PropertyValue::String("UNIQUE".to_string())));
                records.push(record);
            }
            self.results = Some(records.into_iter());
        }

        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowConstraints".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// `CALL db.checkIntegrity()` — assert the store's invariants and report what is
/// broken (#1143).
///
/// Reports one row per violation and **no rows when the store is sound**, which is
/// the shape a caller can act on: `CALL db.checkIntegrity()` returning nothing is
/// the answer you want, and any row is a place to look.
///
/// Exists because an instance was once found holding 813 edges whose endpoints
/// resolved to null while its node side was clean. Every query against it was
/// silently wrong, and it surfaced only as a row count nobody could explain. The
/// cause was never reproduced — `DETACH DELETE` and reload is clean over a 60-round
/// soak — so this is a detector rather than a fix, and its value is turning an hour
/// of confusion into one query.
pub struct CheckIntegrityOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl CheckIntegrityOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl Default for CheckIntegrityOperator {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOperator for CheckIntegrityOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let records: Vec<Record> = store
                .check_integrity()
                .into_iter()
                .map(|v| {
                    let mut rec = Record::new();
                    // `kind` so a caller can branch without parsing prose, and
                    // `detail` so a human reading the output does not have to look
                    // the kind up.
                    let (kind, detail) = match &v {
                        crate::graph::store::IntegrityViolation::DanglingEdge { .. } => {
                            ("dangling_edge", v.to_string())
                        }
                    };
                    rec.bind(
                        "kind".to_string(),
                        Value::Property(PropertyValue::String(kind.to_string())),
                    );
                    rec.bind(
                        "detail".to_string(),
                        Value::Property(PropertyValue::String(detail)),
                    );
                    rec
                })
                .collect();
            self.results = Some(records.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CheckIntegrity".to_string(),
            details: "every edge references two existing nodes".to_string(),
            children: Vec::new(),
        }
    }
}

/// Show labels operator: CALL db.labels()
pub struct ShowLabelsOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl ShowLabelsOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for ShowLabelsOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let mut labels: Vec<String> = store.all_labels().iter().map(|l| l.as_str().to_string()).collect();
            labels.sort();
            let mut records = Vec::new();
            for label in labels {
                let mut record = Record::new();
                record.bind("label".to_string(), Value::Property(PropertyValue::String(label)));
                records.push(record);
            }
            self.results = Some(records.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowLabels".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// Show relationship types operator: CALL db.relationshipTypes()
pub struct ShowRelationshipTypesOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl ShowRelationshipTypesOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for ShowRelationshipTypesOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let mut types: Vec<String> = store.all_edge_types().iter().map(|t| t.as_str().to_string()).collect();
            types.sort();
            let mut records = Vec::new();
            for edge_type in types {
                let mut record = Record::new();
                record.bind("relationshipType".to_string(), Value::Property(PropertyValue::String(edge_type)));
                records.push(record);
            }
            self.results = Some(records.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowRelationshipTypes".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// Show property keys operator: CALL db.propertyKeys()
pub struct ShowPropertyKeysOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl ShowPropertyKeysOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for ShowPropertyKeysOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let mut keys = std::collections::BTreeSet::new();
            let stats = store.statistics();
            for ((_, prop), _) in &stats.property_stats {
                keys.insert(prop.clone());
            }
            for edge_type in store.all_edge_types() {
                let edges = store.get_edges_by_type(edge_type);
                // Every edge of the type, not the first 1000. The cap made this
                // a sample of the graph rather than its property keys: a key
                // set only on edges past the cap was absent from the answer,
                // with nothing saying the answer was partial.
                for edge in edges.iter() {
                    for key in edge.properties.keys() {
                        keys.insert(key.clone());
                    }
                }
            }
            let mut records = Vec::new();
            for key in keys {
                let mut record = Record::new();
                record.bind("propertyKey".to_string(), Value::Property(PropertyValue::String(key)));
                records.push(record);
            }
            self.results = Some(records.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowPropertyKeys".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// Schema visualization operator: CALL db.schema.visualization()
pub struct SchemaVisualizationOperator {
    results: Option<std::vec::IntoIter<Record>>,
}

impl SchemaVisualizationOperator {
    pub fn new() -> Self {
        Self { results: None }
    }
}

impl PhysicalOperator for SchemaVisualizationOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.results.is_none() {
            let mut seen = std::collections::HashSet::new();
            let mut records = Vec::new();
            for edge_type in store.all_edge_types() {
                let edges = store.get_edges_by_type(edge_type);
                // Every edge of the type, not the first 1000. This is the schema
                // an LLM is handed, so a (Label)-[T]->(Label) triple dropped by
                // the cap is a relationship the model is told does not exist.
                for edge in edges.iter() {
                    if let (Some(src_node), Some(tgt_node)) = (store.get_node(edge.source), store.get_node(edge.target)) {
                        for src_label in &src_node.labels {
                            for tgt_label in &tgt_node.labels {
                                let key = format!("{}|{}|{}", src_label.as_str(), edge_type.as_str(), tgt_label.as_str());
                                if seen.insert(key) {
                                    let mut record = Record::new();
                                    record.bind("source_label".to_string(), Value::Property(PropertyValue::String(src_label.as_str().to_string())));
                                    record.bind("relationship_type".to_string(), Value::Property(PropertyValue::String(edge_type.as_str().to_string())));
                                    record.bind("target_label".to_string(), Value::Property(PropertyValue::String(tgt_label.as_str().to_string())));
                                    records.push(record);
                                }
                            }
                        }
                    }
                }
            }
            // Sorted by (source, type, target). The walk above visits types in
            // name order and edges in id order, but a node's labels are a
            // `HashSet`, so a multi-label endpoint still emitted its triples in
            // a per-instance order (#1509). The sort is over distinct triples,
            // nothing next to the full edge walk that produced them.
            records.sort_by_cached_key(|r| {
                ["source_label", "relationship_type", "target_label"].map(|k| match r.get(k) {
                    Some(Value::Property(PropertyValue::String(s))) => s.clone(),
                    _ => String::new(),
                })
            });
            self.results = Some(records.into_iter());
        }
        Ok(self.results.as_mut().unwrap().next())
    }

    fn reset(&mut self) {
        self.results = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "SchemaVisualization".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// `CALL db.schema.forLLM(token_budget)` -- the whole schema in one call, in
/// the shape a model can plan against (AI-05).
///
/// What existed before was four procedures (`db.labels`, `db.relationshipTypes`,
/// `db.propertyKeys`, `db.schema.visualization`) that between them gave a list
/// of names and a list of triples: no counts, no property types, no sample
/// values, no indication of which of the 40 labels is the one with 9 million
/// nodes in it. A caller wanting a usable description made one call per label
/// per property and assembled it, and a model given the names alone guesses.
///
/// Three things this does that a plain dump does not:
///
/// * **It is ordered by size.** A budget spends itself on the labels and
///   relationships the graph is mostly made of, because those are the ones a
///   question is most likely to be about.
/// * **It carries distributions, not just names.** `null_fraction` and the
///   most-common values come from the planner's own statistics, so a model can
///   see that `Person.email` is set on 3% of nodes before writing a query that
///   filters on it.
/// * **A truncated answer says so.** The `complete` column is false and the
///   text carries a line naming what was dropped and why. Silent truncation is
///   the defect this whole surface had: `db.schema.visualization` walked the
///   first 1000 edges of each type and presented the result as the schema.
///
/// Yields `schema`, `estimated_tokens`, `complete`.
pub struct SchemaForLlmOperator {
    token_budget: usize,
    emitted: bool,
}

impl SchemaForLlmOperator {
    /// Default budget when the call gives none. Big enough for a few dozen
    /// labels with their properties, small enough to paste into a prompt
    /// beside an actual question.
    pub const DEFAULT_BUDGET: usize = 2000;

    /// Below this there is no room for a schema at all, and returning a header
    /// with everything omitted is worse than saying so.
    pub const MIN_BUDGET: usize = 50;

    pub fn new(token_budget: usize) -> Self {
        Self { token_budget, emitted: false }
    }

    /// Tokens, approximated as bytes / 4.
    ///
    /// Deliberately a documented approximation rather than a tokenizer: the
    /// answer must not depend on which model is being talked to, and four
    /// bytes per token is the conventional English estimate. The column is
    /// named `estimated_tokens` for the same reason -- a caller sizing a
    /// prompt exactly should count with their own tokenizer.
    fn tokens(s: &str) -> usize {
        s.len().div_ceil(4)
    }

    /// Distinct `(source label, type, target label)` triples with their edge
    /// counts, over every edge -- not a sample.
    fn triples(store: &GraphStore) -> Vec<((String, String, String), usize)> {
        let mut counts: std::collections::HashMap<(String, String, String), usize> =
            std::collections::HashMap::new();
        for edge_type in store.all_edge_types() {
            for edge in store.get_edges_by_type(edge_type).iter() {
                let (Some(src), Some(tgt)) = (store.get_node(edge.source), store.get_node(edge.target))
                else {
                    continue;
                };
                for sl in &src.labels {
                    for tl in &tgt.labels {
                        *counts
                            .entry((
                                sl.as_str().to_string(),
                                edge_type.as_str().to_string(),
                                tl.as_str().to_string(),
                            ))
                            .or_insert(0) += 1;
                    }
                }
            }
        }
        let mut v: Vec<_> = counts.into_iter().collect();
        // By count, then by name, so the same graph always produces the same
        // text: a schema that reorders between calls invalidates any cache
        // keyed on it and makes two runs impossible to diff.
        v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        v
    }

    pub(super) fn type_name(v: &PropertyValue) -> &'static str {
        match v {
            PropertyValue::String(_) => "String",
            PropertyValue::Integer(_) => "Integer",
            PropertyValue::Float(_) => "Float",
            PropertyValue::Boolean(_) => "Boolean",
            PropertyValue::DateTime(_) => "DateTime",
            PropertyValue::Date(_) => "Date",
            PropertyValue::LocalTime(_) => "LocalTime",
            PropertyValue::Time { .. } => "Time",
            PropertyValue::LocalDateTime { .. } => "LocalDateTime",
            PropertyValue::ZonedDateTime { .. } => "ZonedDateTime",
            PropertyValue::Duration { .. } => "Duration",
            PropertyValue::Array(_) => "Array",
            PropertyValue::Vector(_) => "Vector",
            PropertyValue::Map(_) => "Map",
            PropertyValue::Null => "Null",
        }
    }

    pub(super) fn sample(v: &PropertyValue) -> String {
        let s = match v {
            PropertyValue::String(s) => format!("\"{s}\""),
            other => format!("{other}"),
        };
        // One long value must not eat the budget the rest of the schema needs.
        if s.len() > 32 {
            format!("{}…", &s[..31])
        } else {
            s
        }
    }

    /// The schema text, and whether it is the whole schema.
    fn render(&self, store: &GraphStore) -> (String, bool) {
        let stats = store.statistics();
        let mut out = String::new();
        out.push_str(&format!(
            "graph: {} nodes, {} edges, {} labels, {} relationship types\n",
            stats.total_nodes,
            stats.total_edges,
            stats.label_counts.len(),
            stats.edge_type_counts.len(),
        ));

        // Budget accounting reserves room for the omission notice up front, so
        // the notice can always be written. A truncation that truncates the
        // line saying it truncated is the failure this guards.
        const NOTICE_RESERVE: usize = 40;
        let budget = self.token_budget.saturating_sub(NOTICE_RESERVE);

        let mut labels: Vec<_> = stats.label_counts.iter().collect();
        labels.sort_by(|a, b| b.1.cmp(a.1).then(a.0.as_str().cmp(b.0.as_str())));
        let n_labels = labels.len();

        let triples = Self::triples(store);
        let n_triples = triples.len();

        let mut labels_written = 0usize;
        let mut props_written = 0usize;
        let mut props_total = 0usize;
        let mut truncated = false;

        let mut section = String::from("\nlabels (count, then properties as name:Type null=fraction distinct=n samples):\n");
        for (label, count) in &labels {
            let mut block = format!("  (:{}) {}\n", label.as_str(), count);
            let mut props: Vec<_> = stats
                .property_stats
                .iter()
                .filter(|((l, _), _)| l == *label)
                .collect();
            props.sort_by(|a, b| a.0 .1.cmp(&b.0 .1));
            props_total += props.len();
            for ((_, name), ps) in &props {
                let ty = ps
                    .most_common
                    .first()
                    .map(|(v, _)| Self::type_name(v))
                    .unwrap_or("Unknown");
                let samples: Vec<String> =
                    ps.most_common.iter().take(2).map(|(v, _)| Self::sample(v)).collect();
                block.push_str(&format!(
                    "    {name}:{ty} null={:.2} distinct={}{}\n",
                    ps.null_fraction,
                    ps.distinct_count,
                    if samples.is_empty() {
                        String::new()
                    } else {
                        format!(" e.g. {}", samples.join(", "))
                    }
                ));
            }
            if Self::tokens(&out) + Self::tokens(&section) + Self::tokens(&block) > budget {
                truncated = true;
                break;
            }
            labels_written += 1;
            props_written += props.len();
            section.push_str(&block);
        }
        out.push_str(&section);

        let mut rel_section = String::from("\nrelationships (count):\n");
        let mut triples_written = 0usize;
        for ((s, t, d), c) in &triples {
            let line = format!("  (:{s})-[:{t}]->(:{d}) {c}\n");
            if Self::tokens(&out) + Self::tokens(&rel_section) + Self::tokens(&line) > budget {
                truncated = true;
                break;
            }
            triples_written += 1;
            rel_section.push_str(&line);
        }
        out.push_str(&rel_section);

        // One worked query, built from the largest triple, so a model has a
        // syntactically valid example against *this* graph rather than a
        // remembered one from some other dialect.
        if let Some(((s, t, d), _)) = triples.first() {
            let example = format!("\nexample:\n  MATCH (a:{s})-[:{t}]->(b:{d}) RETURN a, b LIMIT 10\n");
            if Self::tokens(&out) + Self::tokens(&example) <= budget {
                out.push_str(&example);
            } else {
                truncated = true;
            }
        }

        if truncated {
            out.push_str(&format!(
                "\n-- truncated to fit a {}-token budget: {} of {} labels, \
                 {} of {} property lines, {} of {} relationship shapes. \
                 Ask again with a larger budget for the rest.\n",
                self.token_budget,
                labels_written,
                n_labels,
                props_written,
                props_total,
                triples_written,
                n_triples,
            ));
        }
        (out, !truncated)
    }
}

impl PhysicalOperator for SchemaForLlmOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;
        let (text, complete) = self.render(store);
        let mut record = Record::new();
        record.bind(
            "schema".to_string(),
            Value::Property(PropertyValue::String(text.clone())),
        );
        record.bind(
            "estimated_tokens".to_string(),
            Value::Property(PropertyValue::Integer(Self::tokens(&text) as i64)),
        );
        record.bind(
            "complete".to_string(),
            Value::Property(PropertyValue::Boolean(complete)),
        );
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.emitted = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "SchemaForLlm".to_string(),
            details: format!("token_budget={}", self.token_budget),
            children: Vec::new(),
        }
    }
}

// ── Incremental Backup & Point-in-Time Restore Operators (REL-05, #1653) ─────

/// `CALL snapshot.incremental([since])` and `CALL db.backup([{incremental, since, path}])`.
pub struct BackupProcedureOperator {
    incremental: bool,
    since: Option<String>,
    output_path: Option<String>,
    emitted: bool,
}

impl BackupProcedureOperator {
    pub fn new(incremental: bool, since: Option<String>, output_path: Option<String>) -> Self {
        Self {
            incremental,
            since,
            output_path,
            emitted: false,
        }
    }
}

impl PhysicalOperator for BackupProcedureOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;

        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut buf = Vec::new();
        let (mode, since_str, node_count, edge_count, deleted_nodes, deleted_edges) =
            if self.incremental {
                let (delta, since_ms) = match &self.since {
                    Some(raw) => {
                        let ms = crate::snapshot::backup::parse_timestamp_ms(raw)
                            .map_err(ExecutionError::bad_argument)?;
                        let d = store
                            .incremental_delta_since_timestamp(ms)
                            .map_err(ExecutionError::RuntimeError)?;
                        (d, ms)
                    }
                    None => store
                        .incremental_delta_since_last_backup()
                        .map_err(ExecutionError::RuntimeError)?,
                };
                let del_n = delta.deleted_nodes.len() as i64;
                let del_e = delta.deleted_edges.len() as i64;
                let stats = crate::snapshot::backup::export_incremental_with_key(
                    store,
                    &delta,
                    since_ms,
                    &mut buf,
                    None,
                )
                .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
                (
                    "incremental",
                    PropertyValue::String(crate::snapshot::backup::format_timestamp_ms(since_ms)),
                    stats.node_count as i64,
                    stats.edge_count as i64,
                    del_n,
                    del_e,
                )
            } else {
                let stats = crate::snapshot::export_tenant(store, &mut buf)
                    .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;
                let _ = store.mark_backup_point(now_ms);
                (
                    "full",
                    PropertyValue::Null,
                    stats.node_count as i64,
                    stats.edge_count as i64,
                    0,
                    0,
                )
            };

        if let Some(path) = &self.output_path {
            std::fs::write(path, &buf).map_err(|e| {
                ExecutionError::RuntimeError(format!("failed to write backup to {path:?}: {e}"))
            })?;
        }

        let mut rec = Record::new();
        rec.bind(
            "mode".to_string(),
            Value::Property(PropertyValue::String(mode.to_string())),
        );
        rec.bind("since".to_string(), Value::Property(since_str));
        rec.bind(
            "node_count".to_string(),
            Value::Property(PropertyValue::Integer(node_count)),
        );
        rec.bind(
            "edge_count".to_string(),
            Value::Property(PropertyValue::Integer(edge_count)),
        );
        rec.bind(
            "deleted_node_count".to_string(),
            Value::Property(PropertyValue::Integer(deleted_nodes)),
        );
        rec.bind(
            "deleted_edge_count".to_string(),
            Value::Property(PropertyValue::Integer(deleted_edges)),
        );
        rec.bind(
            "bytes".to_string(),
            Value::Property(PropertyValue::Integer(buf.len() as i64)),
        );
        Ok(Some(rec))
    }

    fn reset(&mut self) {
        self.emitted = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "BackupProcedure".to_string(),
            details: format!("incremental={}", self.incremental),
            children: Vec::new(),
        }
    }
}

/// `CALL db.restoreToPointInTime(timestamp)` and `RESTORE DATABASE TO TIMESTAMP '...'`.
pub struct PitrRestoreOperator {
    target_timestamp: String,
    executed: bool,
}

impl PitrRestoreOperator {
    pub fn new(target_timestamp: String) -> Self {
        Self {
            target_timestamp,
            executed: false,
        }
    }
}

impl PhysicalOperator for PitrRestoreOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "db.restoreToPointInTime requires mutable store access".to_string(),
        ))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant_id: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        let target_ms = crate::snapshot::backup::parse_timestamp_ms(&self.target_timestamp)
            .map_err(ExecutionError::bad_argument)?;
        let stats = store
            .pitr_restore_to_timestamp(target_ms)
            .map_err(ExecutionError::RuntimeError)?;
        self.executed = true;

        let mut rec = Record::new();
        rec.bind(
            "restored_to".to_string(),
            Value::Property(PropertyValue::String(
                crate::snapshot::backup::format_timestamp_ms(target_ms),
            )),
        );
        rec.bind(
            "node_count".to_string(),
            Value::Property(PropertyValue::Integer(store.node_count() as i64)),
        );
        rec.bind(
            "edge_count".to_string(),
            Value::Property(PropertyValue::Integer(store.edge_count() as i64)),
        );
        rec.bind(
            "nodes_removed".to_string(),
            Value::Property(PropertyValue::Integer(stats.nodes_removed as i64)),
        );
        rec.bind(
            "nodes_restored".to_string(),
            Value::Property(PropertyValue::Integer(stats.nodes_restored as i64)),
        );
        rec.bind(
            "edges_removed".to_string(),
            Value::Property(PropertyValue::Integer(stats.edges_removed as i64)),
        );
        rec.bind(
            "edges_restored".to_string(),
            Value::Property(PropertyValue::Integer(stats.edges_restored as i64)),
        );
        rec.bind(
            "properties_reverted".to_string(),
            Value::Property(PropertyValue::Integer(stats.properties_reverted as i64)),
        );
        Ok(Some(rec))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn is_mutating(&self) -> bool {
        true
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "PitrRestore".to_string(),
            details: format!("to={}", self.target_timestamp),
            children: Vec::new(),
        }
    }
}
