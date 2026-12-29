//! `CREATE / SHOW / DROP / REBUILD STRUCTURE INDEX` (SGI, ADR-041 / #2036).
//!
//! The index itself already exists: [`SgiIndex`] interleaves quantized
//! coordinates into a 63-bit 3D Morton code and answers index-resident
//! roll-ups over Morton ranges in $O(\log n)$. What it had no way to be was
//! *declared* -- it was reachable only from HTTP, so a graph's structure was
//! something a caller asserted per request rather than something the database
//! knew. These operators give it the same DDL surface
//! `CREATE HIERARCHY INDEX` has, and store the declaration in the
//! [`StructureRegistry`] that `GraphStore` already owns.
//!
//! Query-time use of the declaration -- rewriting `distance3d(a, b) <= r` and
//! the virtual `:CONTACT` pattern into a structure-aware operator -- is the
//! next slice of #2036 and deliberately not here.

use std::sync::Arc;

use crate::graph::{GraphStore, PropertyValue};
use crate::index::structure::{ManifoldSpec, SgiIndex, StructuralConvention};
use crate::query::ast::CreateStructureIndexClause;

use super::operator::{check_deadline, OperatorDescription, PhysicalOperator};
use super::record::{Record, Value};
use super::{ExecutionError, ExecutionResult};

/// Turn a parsed declaration into the convention the index is built from.
///
/// The arity of the coordinate list decides the manifold when `METRIC` is
/// absent: two properties are a geographic pair, three a 3D position. An
/// explicit `METRIC geo` with three coordinates means the third is elevation.
pub fn convention_from_clause(clause: &CreateStructureIndexClause) -> StructuralConvention {
    let st4d = clause.coords.len() == 4
        || matches!(
            clause.metric.as_deref(),
            Some("spatiotemporal") | Some("spatiotemporal4d")
        );
    let geo = match clause.metric.as_deref() {
        Some("geo") | Some("geospherical") | Some("spherical") => true,
        Some(_) => false,
        None => clause.coords.len() == 2,
    };
    let manifold = if st4d {
        ManifoldSpec::Spatiotemporal4d {
            lat_prop: clause.coords[0].clone(),
            lon_prop: clause.coords[1].clone(),
            z_prop: clause.coords.get(2).cloned().unwrap_or_default(),
            time_prop: clause.coords.get(3).cloned().unwrap_or_default(),
            bit_budget: crate::index::structure::default_4d_bit_budget(),
            group_by_prop: clause.group_by_prop.clone(),
            crs: "EPSG:4326".to_string(),
            contact_radius_m: clause.contact_radius,
            time_window_ms: None,
        }
    } else if geo {
        ManifoldSpec::GeoSpherical {
            lat_prop: clause.coords[0].clone(),
            lon_prop: clause.coords[1].clone(),
            alt_prop: clause.coords.get(2).cloned(),
            crs: "EPSG:4326".to_string(),
            contact_radius_m: clause.contact_radius,
        }
    } else {
        ManifoldSpec::Euclidean3d {
            x_prop: clause.coords[0].clone(),
            y_prop: clause.coords[1].clone(),
            z_prop: clause.coords.get(2).cloned().unwrap_or_default(),
            unit: "unit".to_string(),
            sequence_prop: clause.sequence_prop.clone(),
            group_by_prop: clause.group_by_prop.clone(),
            contact_radius: clause.contact_radius,
        }
    };
    StructuralConvention {
        name: clause.name.clone(),
        label: Some(clause.label.clone()),
        manifold,
        visual_preset: None,
        measure_prop: clause.measure_prop.clone(),
    }
}

fn text(value: &str) -> Value {
    Value::Property(PropertyValue::String(value.to_string()))
}

/// One row describing a declared convention, as `SHOW` and `CREATE` report it.
fn convention_record(c: &StructuralConvention, points: Option<usize>) -> Record {
    let mut record = Record::new();
    record.bind("name".to_string(), text(&c.name));
    record.bind(
        "label".to_string(),
        c.label.as_deref().map(text).unwrap_or(Value::Null),
    );
    let (kind, coords) = match &c.manifold {
        ManifoldSpec::Euclidean3d {
            x_prop,
            y_prop,
            z_prop,
            ..
        } => ("euclidean3d", format!("{x_prop}, {y_prop}, {z_prop}")),
        ManifoldSpec::GeoSpherical {
            lat_prop,
            lon_prop,
            alt_prop,
            ..
        } => (
            "geospherical",
            match alt_prop {
                Some(a) => format!("{lat_prop}, {lon_prop}, {a}"),
                None => format!("{lat_prop}, {lon_prop}"),
            },
        ),
        ManifoldSpec::HierarchyPoset { index_name, .. } => {
            ("hierarchy_poset", index_name.clone())
        }
        ManifoldSpec::CausalSpacetime {
            time_prop,
            x_prop,
            y_prop,
        } => ("causal_spacetime", format!("{time_prop}, {x_prop}, {y_prop}")),
        ManifoldSpec::Spatiotemporal4d {
            lat_prop,
            lon_prop,
            z_prop,
            time_prop,
            ..
        } => (
            "spatiotemporal4d",
            format!("{lat_prop}, {lon_prop}, {z_prop}, {time_prop}"),
        ),
    };
    record.bind("manifold".to_string(), text(kind));
    record.bind("coordinates".to_string(), text(&coords));
    let radius = match &c.manifold {
        ManifoldSpec::Euclidean3d { contact_radius, .. } => *contact_radius,
        ManifoldSpec::GeoSpherical {
            contact_radius_m, ..
        }
        | ManifoldSpec::Spatiotemporal4d {
            contact_radius_m, ..
        } => *contact_radius_m,
        _ => None,
    };
    record.bind(
        "contact_radius".to_string(),
        radius
            .map(|r| Value::Property(PropertyValue::Float(r)))
            .unwrap_or(Value::Null),
    );
    let (backbone, group_by) = match &c.manifold {
        ManifoldSpec::Euclidean3d {
            sequence_prop,
            group_by_prop,
            ..
        } => (sequence_prop.clone(), group_by_prop.clone()),
        ManifoldSpec::Spatiotemporal4d { group_by_prop, .. } => (None, group_by_prop.clone()),
        _ => (None, None),
    };
    record.bind(
        "backbone".to_string(),
        backbone.as_deref().map(text).unwrap_or(Value::Null),
    );
    record.bind(
        "group_by".to_string(),
        group_by.as_deref().map(text).unwrap_or(Value::Null),
    );
    record.bind(
        "measure".to_string(),
        c.measure_prop.as_deref().map(text).unwrap_or(Value::Null),
    );
    // Absent for SHOW, which reads declarations and does not build: reporting a
    // point count there would mean scanning the store on a listing.
    record.bind(
        "points".to_string(),
        points
            .map(|n| Value::Property(PropertyValue::Integer(n as i64)))
            .unwrap_or(Value::Null),
    );
    record
}

/// Columns of a structure-index description, in the order the record binds them.
pub fn structure_info_columns() -> Vec<String> {
    [
        "name",
        "label",
        "manifold",
        "coordinates",
        "contact_radius",
        "backbone",
        "group_by",
        "measure",
        "points",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

/// Columns of a drop acknowledgement.
pub fn structure_drop_columns() -> Vec<String> {
    ["name", "dropped"].iter().map(|s| s.to_string()).collect()
}

/// `CREATE STRUCTURE INDEX <name> ON :Label(x, y, z) ...`
pub struct CreateStructureIndexOperator {
    clause: CreateStructureIndexClause,
    executed: bool,
}

impl CreateStructureIndexOperator {
    pub fn new(clause: CreateStructureIndexClause) -> Self {
        Self {
            clause,
            executed: false,
        }
    }
}

impl PhysicalOperator for CreateStructureIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "CreateStructureIndexOperator requires mutable store access".to_string(),
        ))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        let convention = convention_from_clause(&self.clause);
        // Built once here, so `CREATE` fails loudly on a label whose nodes do
        // not carry the coordinates rather than registering a declaration that
        // every later query finds empty.
        let index = SgiIndex::build(store, convention.clone());
        let points = index.points.len();
        if points == 0 {
            return Err(ExecutionError::RuntimeError(format!(
                "CREATE STRUCTURE INDEX {}: no node labelled {} carries all of ({}) \
                 as numbers, so the index would be empty",
                self.clause.name,
                self.clause.label,
                self.clause.coords.join(", ")
            )));
        }
        let registry = Arc::clone(&store.structure_registry);
        registry.upsert(convention.clone());
        store.mark_index_catalog_changed();
        Ok(Some(convention_record(&convention, Some(points))))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CreateStructureIndex".to_string(),
            details: format!(
                "{} on :{}({})",
                self.clause.name,
                self.clause.label,
                self.clause.coords.join(", ")
            ),
            children: Vec::new(),
        }
    }
}

/// `SHOW STRUCTURE INDEXES`
pub struct ShowStructureIndexesOperator {
    rows: Option<std::vec::IntoIter<Record>>,
}

impl ShowStructureIndexesOperator {
    pub fn new() -> Self {
        Self { rows: None }
    }

    fn rows_for(store: &GraphStore) -> std::vec::IntoIter<Record> {
        // `effective_conventions` adds the auto-detected ones, which is what a
        // caller asking what structure this graph has wants to see -- the
        // declared ones alone would hide a convention the engine is already
        // using.
        store
            .structure_registry
            .effective_conventions(store)
            .iter()
            .map(|c| convention_record(c, None))
            .collect::<Vec<_>>()
            .into_iter()
    }
}

impl Default for ShowStructureIndexesOperator {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOperator for ShowStructureIndexesOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        let rows = self.rows.get_or_insert_with(|| Self::rows_for(store));
        Ok(rows.next())
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        let rows = match self.rows.as_mut() {
            Some(rows) => rows,
            None => {
                let built = Self::rows_for(store);
                self.rows = Some(built);
                self.rows.as_mut().expect("just set")
            }
        };
        Ok(rows.next())
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "ShowStructureIndexes".to_string(),
            details: String::new(),
            children: Vec::new(),
        }
    }
}

/// `DROP STRUCTURE INDEX <name>`
pub struct DropStructureIndexOperator {
    name: String,
    executed: bool,
}

impl DropStructureIndexOperator {
    pub fn new(name: String) -> Self {
        Self {
            name,
            executed: false,
        }
    }
}

impl PhysicalOperator for DropStructureIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "DropStructureIndexOperator requires mutable store access".to_string(),
        ))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        if !store.structure_registry.remove(&self.name) {
            return Err(ExecutionError::RuntimeError(format!(
                "DROP STRUCTURE INDEX {}: no such structure index",
                self.name
            )));
        }
        store.mark_index_catalog_changed();
        let mut record = Record::new();
        record.bind("name".to_string(), text(&self.name));
        record.bind("dropped".to_string(), Value::Property(PropertyValue::Boolean(true)));
        Ok(Some(record))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "DropStructureIndex".to_string(),
            details: self.name.clone(),
            children: Vec::new(),
        }
    }
}

/// `REBUILD STRUCTURE INDEX <name>`
pub struct RebuildStructureIndexOperator {
    name: String,
    executed: bool,
}

impl RebuildStructureIndexOperator {
    pub fn new(name: String) -> Self {
        Self {
            name,
            executed: false,
        }
    }
}

impl PhysicalOperator for RebuildStructureIndexOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        Err(ExecutionError::RuntimeError(
            "RebuildStructureIndexOperator requires mutable store access".to_string(),
        ))
    }

    fn next_mut(
        &mut self,
        store: &mut GraphStore,
        _tenant: &str,
    ) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        let convention = store.structure_registry.get(&self.name).ok_or_else(|| {
            ExecutionError::RuntimeError(format!(
                "REBUILD STRUCTURE INDEX {}: no such structure index",
                self.name
            ))
        })?;
        let index = SgiIndex::build(store, convention.clone());
        Ok(Some(convention_record(&convention, Some(index.points.len()))))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "RebuildStructureIndex".to_string(),
            details: self.name.clone(),
            children: Vec::new(),
        }
    }
}

/// The most rows one `sgi.encounters` call may ask for: the closest `limit`
/// pairs are held in memory together.
const MAX_ENCOUNTERS: i64 = 1_000_000;

/// The index `name`, built if need be, for a procedure that needs time as an axis.
///
/// Any other manifold is refused: its points carry no time, so `tMin`/`tMax`
/// and `windowMs` would be ignored without a word.
fn spatiotemporal_index(
    store: &GraphStore,
    name: &str,
    who: &str,
) -> ExecutionResult<std::sync::Arc<crate::index::structure::SgiIndex>> {
    let registry = &store.structure_registry;
    // Declared names first: detection samples every label to find the rest.
    let convention = registry
        .get(name)
        .or_else(|| registry.effective_conventions(store).into_iter().find(|c| c.name == name))
        .ok_or_else(|| {
            ExecutionError::RuntimeError(format!("{who}: no structure index named '{name}'"))
        })?;
    if !matches!(convention.manifold, ManifoldSpec::Spatiotemporal4d { .. }) {
        return Err(ExecutionError::RuntimeError(format!(
            "{who}: structure index '{name}' has no time axis; it needs one created ON \
             :Label(lat, lon, z, time)"
        )));
    }
    check_deadline()?;
    let index = registry.get_or_build_index(store, &convention);
    check_deadline()?;
    Ok(index)
}

/// `CALL sgi.rollup4d(index_name, {latMin, latMax, lonMin, lonMax, zMin, zMax, tMin, tMax, op})` (`#2654`).
pub struct SgiRollup4dCallOperator {
    index_name: String,
    bbox4d: crate::index::structure::BoundingBox4d,
    op: crate::index::hierarchy::RollupOp,
    yields: Vec<(String, String)>,
    executed: bool,
}

impl SgiRollup4dCallOperator {
    pub fn from_call(
        args: &[crate::query::ast::Expression],
        yield_items: &[crate::query::ast::YieldItem],
    ) -> ExecutionResult<Self> {
        use crate::index::hierarchy::RollupOp;
        use crate::index::structure::BoundingBox4d;
        use crate::query::ast::Expression;

        if args.len() != 2 {
            return Err(ExecutionError::PlanningError(
                "sgi.rollup4d takes (indexName, {latMin, latMax, lonMin, lonMax, zMin, zMax, tMin, tMax, op})"
                    .to_string(),
            ));
        }
        let index_name = match &args[0] {
            Expression::Literal(PropertyValue::String(s)) => s.clone(),
            _ => {
                return Err(ExecutionError::PlanningError(
                    "sgi.rollup4d: first argument must be a structure index name string".to_string(),
                ))
            }
        };
        let cfg = match &args[1] {
            Expression::Literal(PropertyValue::Map(m)) => m,
            _ => {
                return Err(ExecutionError::PlanningError(
                    "sgi.rollup4d: second argument must be a literal config map".to_string(),
                ))
            }
        };
        let num = |k: &str, default: f64| -> ExecutionResult<f64> {
            match cfg.get(k) {
                None => Ok(default),
                Some(PropertyValue::Float(f)) if f.is_finite() => Ok(*f),
                Some(PropertyValue::Integer(i)) => Ok(*i as f64),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "sgi.rollup4d: `{k}` must be a finite number, got {other:?}"
                ))),
            }
        };
        let op_str = match cfg.get("op") {
            None => "count",
            Some(PropertyValue::String(s)) => s.as_str(),
            Some(other) => {
                return Err(ExecutionError::PlanningError(format!(
                    "sgi.rollup4d: `op` must be 'count', 'sum', 'min', or 'max', got {other:?}"
                )))
            }
        };
        let op = RollupOp::parse(op_str).ok_or_else(|| {
            ExecutionError::PlanningError(format!(
                "sgi.rollup4d: unsupported op `{op_str}`; expected 'count', 'sum', 'min', or 'max'"
            ))
        })?;
        let bbox4d = BoundingBox4d {
            min: [
                num("latMin", f64::NEG_INFINITY)?,
                num("lonMin", f64::NEG_INFINITY)?,
                num("zMin", f64::NEG_INFINITY)?,
                num("tMin", f64::NEG_INFINITY)?,
            ],
            max: [
                num("latMax", f64::INFINITY)?,
                num("lonMax", f64::INFINITY)?,
                num("zMax", f64::INFINITY)?,
                num("tMax", f64::INFINITY)?,
            ],
        };

        let known = ["op", "value", "monoidIntervals", "boundaryPointsChecked"];
        let yields = if yield_items.is_empty() {
            known.iter().map(|c| (c.to_string(), c.to_string())).collect()
        } else {
            let mut out = Vec::with_capacity(yield_items.len());
            for item in yield_items {
                if !known.contains(&item.name.as_str()) {
                    return Err(ExecutionError::PlanningError(format!(
                        "sgi.rollup4d yields {}, not `{}`",
                        known.join(", "),
                        item.name
                    )));
                }
                let alias = item.alias.clone().unwrap_or_else(|| item.name.clone());
                out.push((item.name.clone(), alias));
            }
            out
        };

        Ok(Self {
            index_name,
            bbox4d,
            op,
            yields,
            executed: false,
        })
    }
}

impl PhysicalOperator for SgiRollup4dCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.executed {
            return Ok(None);
        }
        self.executed = true;
        let sgi = spatiotemporal_index(store, &self.index_name, "sgi.rollup4d")?;
        let stats = sgi.rollup_4d_with_stats(&self.bbox4d, self.op);
        let pv = crate::query::executor::hierarchy_ops::rollup_to_property(stats.value);

        let mut rec = Record::new();
        for (col, alias) in &self.yields {
            let v = match col.as_str() {
                "op" => Value::Property(PropertyValue::String(self.op.name().to_string())),
                "value" => Value::Property(pv.clone()),
                "monoidIntervals" => {
                    Value::Property(PropertyValue::Integer(stats.monoid_intervals as i64))
                }
                "boundaryPointsChecked" => Value::Property(PropertyValue::Integer(
                    stats.boundary_points_checked as i64,
                )),
                _ => Value::Null,
            };
            rec.bind(alias.clone(), v);
        }
        Ok(Some(rec))
    }

    fn reset(&mut self) {
        self.executed = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "SgiRollup4dCall".to_string(),
            details: format!("{} ({})", self.index_name, self.op.name()),
            children: Vec::new(),
        }
    }
}

/// `CALL sgi.encounters(index_name, {radiusM, zTolerance, windowMs, excludeSameGroup, limit})` (`#2654`).
pub struct SgiEncountersCallOperator {
    index_name: String,
    radius_m: f64,
    z_tolerance: Option<f64>,
    window_ms: f64,
    exclude_same_group: bool,
    limit: usize,
    yields: Vec<(String, String)>,
    rows: Option<std::vec::IntoIter<Record>>,
}

impl SgiEncountersCallOperator {
    pub fn from_call(
        args: &[crate::query::ast::Expression],
        yield_items: &[crate::query::ast::YieldItem],
    ) -> ExecutionResult<Self> {
        use crate::query::ast::Expression;

        if args.len() != 2 {
            return Err(ExecutionError::PlanningError(
                "sgi.encounters takes (indexName, {radiusM, windowMs[, zTolerance, excludeSameGroup, limit]})"
                    .to_string(),
            ));
        }
        let index_name = match &args[0] {
            Expression::Literal(PropertyValue::String(s)) => s.clone(),
            _ => {
                return Err(ExecutionError::PlanningError(
                    "sgi.encounters: first argument must be a structure index name string"
                        .to_string(),
                ))
            }
        };
        let cfg = match &args[1] {
            Expression::Literal(PropertyValue::Map(m)) => m,
            _ => {
                return Err(ExecutionError::PlanningError(
                    "sgi.encounters: second argument must be a literal config map".to_string(),
                ))
            }
        };
        let num_opt = |k: &str| -> ExecutionResult<Option<f64>> {
            match cfg.get(k) {
                None => Ok(None),
                Some(PropertyValue::Float(f)) if f.is_finite() => Ok(Some(*f)),
                Some(PropertyValue::Integer(i)) => Ok(Some(*i as f64)),
                Some(other) => Err(ExecutionError::PlanningError(format!(
                    "sgi.encounters: `{k}` must be a finite number, got {other:?}"
                ))),
            }
        };
        let radius_m = num_opt("radiusM")?.ok_or_else(|| {
            ExecutionError::PlanningError("sgi.encounters requires `radiusM`".to_string())
        })?;
        let window_ms = num_opt("windowMs")?.ok_or_else(|| {
            ExecutionError::PlanningError("sgi.encounters requires `windowMs`".to_string())
        })?;
        let z_tolerance = num_opt("zTolerance")?;
        let exclude_same_group = match cfg.get("excludeSameGroup") {
            None => false,
            Some(PropertyValue::Boolean(b)) => *b,
            Some(other) => {
                return Err(ExecutionError::PlanningError(format!(
                    "sgi.encounters: `excludeSameGroup` must be a boolean, got {other:?}"
                )))
            }
        };
        let limit = match cfg.get("limit") {
            None => 1_000usize,
            Some(PropertyValue::Integer(i)) if (1..=MAX_ENCOUNTERS).contains(i) => *i as usize,
            Some(other) => {
                return Err(ExecutionError::PlanningError(format!(
                    "sgi.encounters: `limit` must be an integer from 1 to {MAX_ENCOUNTERS}, got {other:?}"
                )))
            }
        };

        let known = ["nodeA", "nodeB", "distanceM", "deltaZ", "deltaTimeMs"];
        let yields = if yield_items.is_empty() {
            known.iter().map(|c| (c.to_string(), c.to_string())).collect()
        } else {
            let mut out = Vec::with_capacity(yield_items.len());
            for item in yield_items {
                if !known.contains(&item.name.as_str()) {
                    return Err(ExecutionError::PlanningError(format!(
                        "sgi.encounters yields {}, not `{}`",
                        known.join(", "),
                        item.name
                    )));
                }
                let alias = item.alias.clone().unwrap_or_else(|| item.name.clone());
                out.push((item.name.clone(), alias));
            }
            out
        };

        Ok(Self {
            index_name,
            radius_m,
            z_tolerance,
            window_ms,
            exclude_same_group,
            limit,
            yields,
            rows: None,
        })
    }
}

impl PhysicalOperator for SgiEncountersCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.rows.is_none() {
            let sgi = spatiotemporal_index(store, &self.index_name, "sgi.encounters")?;
            let hits = sgi
                .spatiotemporal_encounters_until(
                    store,
                    self.radius_m,
                    self.z_tolerance,
                    self.window_ms,
                    self.exclude_same_group,
                    self.limit,
                    &|| check_deadline().is_err(),
                )
                .ok_or_else(super::operator::stopped_error)?;
            let mut built = Vec::with_capacity(hits.len());
            for hit in hits {
                let mut rec = Record::new();
                for (col, alias) in &self.yields {
                    let v = match col.as_str() {
                        "nodeA" => Value::NodeRef(crate::graph::NodeId::new(hit.node_a)),
                        "nodeB" => Value::NodeRef(crate::graph::NodeId::new(hit.node_b)),
                        "distanceM" => {
                            Value::Property(PropertyValue::Float(hit.horizontal_distance_m))
                        }
                        "deltaZ" => Value::Property(PropertyValue::Float(hit.delta_z)),
                        "deltaTimeMs" => {
                            Value::Property(PropertyValue::Float(hit.delta_time_ms))
                        }
                        _ => Value::Null,
                    };
                    rec.bind(alias.clone(), v);
                }
                built.push(rec);
            }
            self.rows = Some(built.into_iter());
        }
        Ok(self.rows.as_mut().and_then(|it| it.next()))
    }

    fn reset(&mut self) {
        self.rows = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "SgiEncountersCall".to_string(),
            details: format!(
                "{} (r={}m, dt={}ms)",
                self.index_name, self.radius_m, self.window_ms
            ),
            children: Vec::new(),
        }
    }
}
