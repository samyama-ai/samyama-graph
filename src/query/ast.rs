//! # Abstract Syntax Tree (AST) for OpenCypher Queries
//!
//! An **Abstract Syntax Tree** is a tree-shaped data structure that represents the
//! *semantic structure* of source code. It is "abstract" because it discards syntactic
//! noise that matters to the parser but not to the compiler -- parentheses for grouping,
//! semicolons, whitespace, and comments are all gone. What remains is a clean hierarchy
//! of *language constructs*: clauses, patterns, expressions, and literals.
//!
//! ## Cypher AST and Graph Patterns
//!
//! Cypher's pattern syntax maps naturally to a tree:
//!
//! ```text
//!   (a:Person)-[:KNOWS]->(b:Person)
//!        |          |          |
//!   PatternNode  PatternEdge  PatternNode
//!        \__________|__________/
//!              PatternPath
//!                   |
//!              MatchClause
//!                   |
//!                 Query   (root of the tree)
//! ```
//!
//! The [`Query`] struct is the **root node** of every AST. Its fields are all optional
//! because Cypher allows many clause combinations: `CREATE` without `MATCH`, `MATCH`
//! without `RETURN`, standalone `MERGE`, and so on. The planner inspects which fields
//! are populated to decide what execution plan to build.
//!
//! ## Recursive Types and `Box<T>` in Rust
//!
//! ASTs are inherently recursive -- an `Expression` can contain sub-expressions
//! (`1 + (2 * 3)`), and a `Query` can contain sub-queries (`CALL { ... }`). Rust
//! requires every type to have a known size at compile time, but a recursive type like
//! `Expression { left: Expression, right: Expression }` would be infinitely large.
//!
//! The solution is **`Box<T>`** -- a heap-allocated pointer with a fixed size (8 bytes
//! on 64-bit systems). By writing `Box<Expression>` instead of `Expression`, we break
//! the infinite-size cycle. The AST nodes in this module use `Box` extensively:
//! `Box<Expression>` in binary operations, `Box<Query>` in CALL subqueries, and
//! `Box<WhereClause>` in EXISTS subqueries (the `Option<Box<WhereClause>>` pattern
//! also breaks a recursive type cycle between `Expression` and `WhereClause`).

use crate::graph::{EdgeType, Label, PropertyValue};
use std::collections::HashMap;

/// A correlated `CALL { WITH ... }` subquery (#1236).
#[derive(Debug, Clone, PartialEq)]
pub struct CorrelatedCall {
    /// The variables the leading `WITH` imports; `None` for `WITH *`.
    pub imports: Option<Vec<String>>,
    /// The subquery after that `WITH`.
    pub body: Box<Query>,
}

/// The root AST node representing a complete Cypher query.
///
/// Every parsed Cypher statement produces exactly one `Query`. Its fields are grouped
/// into four logical categories:
///
/// 1. **Pattern matching**: `match_clauses`, `where_clause`, `post_with_where_clause` --
///    these define *what* to find in the graph (nodes, edges, paths, filters).
///
/// 2. **Mutations**: `create_clause`, `delete_clause`, `set_clauses`, `remove_clauses`,
///    `merge_clause`, `foreach_clause` -- these modify graph state. When any of these
///    are present, the planner sets `ExecutionPlan::is_write = true`, which routes
///    execution through `MutQueryExecutor` (requiring `&mut GraphStore`).
///
/// 3. **Projection and ordering**: `return_clause`, `order_by`, `skip`, `limit`,
///    `with_clause` -- these shape the output (column selection, sorting, pagination).
///    `WITH` acts as a pipeline barrier: it materializes intermediate results and
///    introduces a new scope, similar to a subquery in SQL.
///
/// 4. **Schema and introspection**: `create_index_clause`, `drop_index_clause`,
///    `create_constraint_clause`, `show_indexes`, `show_constraints`, `explain`,
///    `profile` -- these are DDL/DML operations and diagnostic flags.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    /// MATCH clauses
    pub match_clauses: Vec<MatchClause>,
    /// WHERE clause (optional)
    pub where_clause: Option<WhereClause>,
    /// RETURN clause (optional)
    pub return_clause: Option<ReturnClause>,
    /// CREATE clause (optional)
    pub create_clause: Option<CreateClause>,
    /// ORDER BY clause (optional)
    pub order_by: Option<OrderByClause>,
    /// LIMIT clause (optional)
    pub limit: Option<usize>,
    /// SKIP clause (optional)
    pub skip: Option<usize>,
    /// `SKIP`/`LIMIT` holding a `$parameter`. No parameters exist at parse
    /// time, so the count is kept as an expression and resolved into
    /// `skip`/`limit` when parameters are bound; evaluating it at parse time
    /// made `SKIP $s` a parse error.
    pub deferred_skip: Option<Expression>,
    pub deferred_limit: Option<Expression>,
    /// CALL clause (optional)
    pub call_clause: Option<CallClause>,
    /// CALL subquery (optional)
    pub call_subquery: Option<Box<Query>>,
    /// `MATCH ... CALL { WITH a, b <body> }` (#1236): `body` runs once per
    /// outer row, with the imported variables bound from that row.
    pub correlated_call: Option<CorrelatedCall>,
    /// DELETE clause (optional)
    pub delete_clause: Option<DeleteClause>,
    /// SET clauses
    pub set_clauses: Vec<SetClause>,
    /// REMOVE clauses
    pub remove_clauses: Vec<RemoveClause>,
    /// WITH clause (optional)
    pub with_clause: Option<WithClause>,
    /// CREATE VECTOR INDEX clause (optional)
    pub create_vector_index_clause: Option<CreateVectorIndexClause>,
    pub create_fulltext_index_clause: Option<CreateFullTextIndexClause>,
    pub drop_fulltext_index_clause: Option<DropFullTextIndexClause>,
    /// `CREATE POINT INDEX` / `DROP POINT INDEX` (#1618).
    pub point_index_ddl: Option<PointIndexDdl>,
    /// Declarative `EXCLUSIVE TEMPORAL` rule DDL (#2653).
    pub exclusive_temporal_ddl: Option<ExclusiveTemporalDdl>,
    /// Per-`match_clauses` bi-temporal `AS OF` / `VALID BETWEEN` index specs (#2653).
    pub bitemporal_matches: Vec<(usize, BiTemporalClause)>,
    /// CREATE INDEX clause (optional)
    pub create_index_clause: Option<CreateIndexClause>,
    /// DROP INDEX clause (optional)
    pub drop_index_clause: Option<DropIndexClause>,
    /// CREATE CONSTRAINT clause (optional)
    pub create_constraint_clause: Option<CreateConstraintClause>,
    /// CREATE HIERARCHY INDEX clause (optional) — ADR-035
    pub create_hierarchy_index_clause: Option<CreateHierarchyIndexClause>,
    /// DROP HIERARCHY INDEX name (optional)
    pub drop_hierarchy_index: Option<String>,
    /// REBUILD HIERARCHY INDEX name (optional)
    pub rebuild_hierarchy_index: Option<String>,
    /// SHOW HIERARCHY INDEXES flag
    pub show_hierarchy_indexes: bool,
    /// CREATE STRUCTURE INDEX clause (optional) — ADR-041, #2036
    pub create_structure_index_clause: Option<CreateStructureIndexClause>,
    /// DROP STRUCTURE INDEX name (optional)
    pub drop_structure_index: Option<String>,
    /// REBUILD STRUCTURE INDEX name (optional)
    pub rebuild_structure_index: Option<String>,
    /// SHOW STRUCTURE INDEXES flag
    pub show_structure_indexes: bool,
    /// CREATE / REFRESH / DROP / SHOW GRAPH PROJECTION(S) (ALGO-05)
    pub graph_projection_ddl: Option<GraphProjectionDdl>,
    /// SHOW INDEXES flag
    pub show_indexes: bool,
    /// ANALYZE flag -- recompute the planner's statistics (LANG-13).
    pub analyze: bool,
    /// `ANALYZE :Label` -- the label whose statistics the row reports. The
    /// recomputation is the same either way: the store caches one set.
    pub analyze_label: Option<Label>,
    /// Planner hints from every MATCH in the query (#1675). Keyed by variable,
    /// which names one node across the whole query.
    pub hints: Vec<PlanHint>,
    /// `CYPHER planner=… plan=N` options before the query (LANG-06, #1616).
    pub plan_options: PlanOptions,
    /// SHOW CONSTRAINTS flag
    pub show_constraints: bool,
    /// PROFILE flag
    pub profile: bool,
    /// `EXPLAIN (FORMAT JSON)` / `PROFILE (FORMAT JSON)`: return the plan as a
    /// structured map rather than text (#2013).
    pub plan_json: bool,
    /// Query parameters
    pub params: HashMap<String, PropertyValue>,
    /// FOREACH clause (optional)
    pub foreach_clause: Option<ForeachClause>,
    /// UNWIND clause (optional)
    pub unwind_clause: Option<UnwindClause>,
    /// `LOAD CSV` clause (optional) — a reading clause, like `unwind_clause`.
    pub load_csv_clause: Option<LoadCsvClause>,
    /// `LOAD PARQUET` clause (optional) — a reading clause, like `load_csv_clause`.
    pub load_parquet_clause: Option<LoadParquetClause>,
    /// Every clause of the query, in the order it was written.
    ///
    /// The fields above describe a query by *kind* — all the MATCHes here, the
    /// CREATE there — which is enough only while the grammar fixes one legal
    /// order. Cypher does not: a write may sit before a `WITH`, and two writes
    /// may be separated by a projection, and neither has anywhere to live in a
    /// shape-based representation. `CREATE (a) WITH a CREATE (b)` has two
    /// creates on opposite sides of a barrier and one `Option<CreateClause>`.
    ///
    /// Populated for every query. The planner uses it only when the legacy
    /// fields cannot express the query (`needs_clause_pipeline`), so the
    /// established paths are untouched and this grows into them rather than
    /// replacing them in one step.
    pub clauses: Vec<Clause>,
    /// The clause order is not expressible in the fields above, so the planner
    /// must walk `clauses` instead.
    pub needs_clause_pipeline: bool,
    /// Further `UNWIND`s written directly after the first, in order.
    ///
    /// Each is a cross product with everything before it. Kept beside
    /// `unwind_clause` rather than replacing it with a `Vec` because the
    /// single-UNWIND field is read in a dozen places that only ever care
    /// about the first one.
    pub extra_unwind_clauses: Vec<UnwindClause>,
    /// `UNWIND`s that appear **after** the last `WITH`.
    ///
    /// Kept apart from `extra_unwind_clauses` because position is the whole
    /// point: the planner applies the leading run before the WITH barrier, and
    /// applying a post-WITH unwind there reads a variable the WITH has not
    /// projected yet. `UNWIND [1,2] AS a WITH [3,4] AS b UNWIND b AS c` failed
    /// with `VariableNotFound("b")` for exactly that reason (#785).
    pub post_with_unwind_clauses: Vec<UnwindClause>,
    /// Whether the UNWIND *led* the statement (`UNWIND ... MATCH ...`) rather than
    /// following the match. The AST keeps a single `unwind_clause` with no position, but
    /// the two orders plan differently: a leading UNWIND must bind its variable before the
    /// WHERE runs, or a predicate referencing it fails with "Variable not found". A
    /// trailing UNWIND deliberately stays after the filter so the cross product is built
    /// from the already-narrowed rows.
    pub unwind_leading: bool,
    /// A `RETURN *` / `WITH *` that expanded to **no** columns.
    ///
    /// Star expansion replaces `*` with the variables in scope, so a star that
    /// found none leaves an empty projection and nothing downstream can tell
    /// it apart from a query that projected nothing on purpose. Recorded here
    /// because validation runs after expansion, and `MATCH () RETURN *` --
    /// every element anonymous, so the query names no variable -- has to be
    /// rejected rather than answered with zero rows (#958).
    pub star_expanded_to_nothing: bool,
    /// MERGE clause (optional)
    pub merge_clause: Option<MergeClause>,
    /// UNION queries (chained via UNION/UNION ALL)
    pub union_queries: Vec<(Query, bool)>, // (query, is_union_all)
    /// EXPLAIN clause (optional)
    pub explain: bool,
    /// Index into match_clauses where WITH clause splits pre-WITH from post-WITH.
    /// match_clauses[..split] belong to pre-WITH, match_clauses[split..] to post-WITH.
    pub with_split_index: Option<usize>,
    /// Post-WITH WHERE clause (second WHERE after WITH ... MATCH ... WHERE ...)
    pub post_with_where_clause: Option<WhereClause>,
    /// Additional WITH stages (for multi-WITH queries like WITH ... MATCH ... WITH ... RETURN)
    /// Each stage: (with_clause, unwind_clause, post_match_clauses, post_where_clause)
    pub extra_with_stages: Vec<(WithClause, Option<UnwindClause>, Vec<MatchClause>, Option<WhereClause>)>,
    /// The conjuncts of every WHERE written straight after an OPTIONAL MATCH,
    /// each with that clause's pattern (#1231).
    ///
    /// A group's WHEREs are ANDed into one predicate (`where_clause`,
    /// `post_with_where_clause`, a stage's), and the planner scopes each
    /// conjunct by the variables it names. That cannot tell `OPTIONAL MATCH
    /// (y) WHERE x.v > 1` from `MATCH (x) WHERE x.v > 1`: both name only `x`.
    /// The first belongs to the optional match -- a row failing it keeps its
    /// outer bindings and gets nulls -- and the second filters. This records
    /// which is which. The predicate stays in the group's WHERE as well, so a
    /// reader that does not consult this sees the query as before.
    pub optional_where: Vec<(Pattern, Expression)>,
}

/// CREATE VECTOR INDEX clause
#[derive(Debug, Clone, PartialEq)]
pub struct CreateFullTextIndexClause {
    pub index_name: String,
    pub label: Label,
    /// One or more properties. Neo4j's `ON EACH [n.a, n.b]` indexes several,
    /// and the single-property form is the same thing with one entry.
    pub property_keys: Vec<String>,
}

/// `CREATE POINT INDEX` / `DROP POINT INDEX` (#1618).
#[derive(Debug, Clone, PartialEq)]
pub enum PointIndexDdl {
    Create { name: String, label: Label, property: String },
    Drop { name: String },
}

/// Valid-time selector on a bi-temporal `MATCH` clause (#2653).
#[derive(Debug, Clone, PartialEq)]
pub enum BiTemporalValidBound {
    /// Point-in-time `AS OF [VALID] <at>`: `valid_from <= at < valid_to`.
    Point(Expression),
    /// Window overlap `VALID BETWEEN <start> AND <end>`: `valid_from <= end AND valid_to > start`.
    Between { start: Expression, end: Expression },
}

/// Bi-temporal `AS OF` / `VALID BETWEEN` clause attached to a `MATCH` (#2653).
#[derive(Debug, Clone, PartialEq)]
pub struct BiTemporalClause {
    pub valid: Option<BiTemporalValidBound>,
    pub system: Option<Expression>,
}

/// Declarative `EXCLUSIVE TEMPORAL [STRICT | SUPERSEDE] ON (:L1)-[:REL]->(:L2)` (#2653).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusiveTemporalDdl {
    pub source_label: Option<Label>,
    pub edge_type: String,
    pub target_label: Option<Label>,
    pub strict: bool,
}

/// The named graph projection statements (ALGO-05, #1681). See
/// `crate::graph::projection` for what a projection is.
#[derive(Debug, Clone, PartialEq)]
pub enum GraphProjectionDdl {
    /// `CREATE GRAPH PROJECTION name [IF NOT EXISTS] [NODES :L] [RELATIONSHIPS :T] [WEIGHT p]`
    Create {
        name: String,
        spec: crate::graph::projection::ProjectionSpec,
        if_not_exists: bool,
    },
    /// `REFRESH GRAPH PROJECTION name`
    Refresh { name: String },
    /// `DROP GRAPH PROJECTION name [IF EXISTS]`
    Drop { name: String, if_exists: bool },
    /// `SHOW GRAPH PROJECTIONS`
    Show,
}

impl GraphProjectionDdl {
    /// Whether the statement changes which projections exist or what they
    /// hold. `SHOW` only reads.
    ///
    /// The others count as writes although no graph data changes: each holds
    /// or frees memory for every later query, which a read-only connection
    /// should not be able to do.
    pub fn is_write(&self) -> bool {
        !matches!(self, GraphProjectionDdl::Show)
    }
}

/// DROP FULLTEXT INDEX clause
#[derive(Debug, Clone, PartialEq)]
pub struct DropFullTextIndexClause {
    pub index_name: String,
}

/// CREATE VECTOR INDEX clause
#[derive(Debug, Clone, PartialEq)]
pub struct CreateVectorIndexClause {
    pub index_name: Option<String>,
    pub label: Label,
    pub property_key: String,
    pub dimensions: usize,
    pub similarity: String, // 'cosine', 'l2', etc.
    /// How the index stores its values (NDS-09). `None` unless the caller asked
    /// for `quantization: "fp16"`, so the default is unchanged.
    pub quantization: crate::vector::index::Quantization,
    /// `m`, `ef_construction` and the default `ef` (#1971). The defaults
    /// unless the DDL gave them.
    pub params: crate::vector::HnswParams,
    /// HNSW unless the DDL said `kind: 'ivf'`, with its IVF parameters
    /// (#1975).
    pub kind: crate::vector::IndexKind,
}

/// CREATE INDEX clause
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexClause {
    pub label: Label,
    pub property: String,
    /// Additional properties for composite indexes
    pub additional_properties: Vec<String>,
}

/// CREATE HIERARCHY INDEX clause (ADR-035).
///
/// `CREATE HIERARCHY INDEX atc ON ()-[:IS_A]->() MEASURE d.units AGGREGATE sum, max`
///
/// The relationship pattern names the **covering relation**, oriented `child -> parent`.
/// A reversed arrow (`()<-[:HAS_CHILD]-()`) declares the same hierarchy stored the other
/// way round.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateHierarchyIndexClause {
    /// Index name.
    pub name: String,
    /// Edge types forming the covering relation.
    pub edge_types: Vec<String>,
    /// True when the stored edges point parent -> child.
    pub reverse: bool,
    /// Optional label qualifier on the measure.
    pub measure_label: Option<String>,
    /// Optional measure property.
    pub measure_property: Option<String>,
    /// Requested roll-up monoids (`sum`, `count`, `min`, `max`).
    pub aggregates: Vec<String>,
}

/// CREATE STRUCTURE INDEX clause (SGI, ADR-041 / #2036).
///
/// `CREATE STRUCTURE INDEX pdb ON :Residue(x, y, z) METRIC euclidean
///  BACKBONE residue_seq GROUP BY chain_id CONTACT_RADIUS 8.0
///  MEASURE b_factor AGGREGATE sum, min, max, count`
///
/// Where [`CreateHierarchyIndexClause`] names a covering *relationship*, this
/// names the coordinate *properties* that place a node in a continuous
/// manifold. Each field below maps to one field of
/// `crate::index::structure::ManifoldSpec`, so a clause that parses always
/// describes a convention the index can build.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateStructureIndexClause {
    /// Index name.
    pub name: String,
    /// Node label the convention applies to.
    pub label: String,
    /// Coordinate properties: `(x, y, z)`, or `(lat, lon)` / `(lat, lon, elevation)`.
    pub coords: Vec<String>,
    /// Declared metric (`euclidean`, `geo`); inferred from the arity when absent.
    pub metric: Option<String>,
    /// `BACKBONE` — sequential ordering along a chain or polymer.
    pub sequence_prop: Option<String>,
    /// `GROUP BY` — separates one chain or fibre from another.
    pub group_by_prop: Option<String>,
    /// `CONTACT_RADIUS` — implicit proximity edges within this distance.
    pub contact_radius: Option<f64>,
    /// `MEASURE` — the numeric property spatial roll-ups aggregate.
    pub measure_prop: Option<String>,
    /// Requested roll-up monoids (`sum`, `count`, `min`, `max`).
    pub aggregates: Vec<String>,
}

/// DROP INDEX clause
#[derive(Debug, Clone, PartialEq)]
pub struct DropIndexClause {
    pub label: Label,
    pub property: String,
}

/// Unique constraint clause
#[derive(Debug, Clone, PartialEq)]
pub struct CreateConstraintClause {
    pub variable: String,
    pub label: Label,
    pub property: String,
    /// `OPTIONS {onDuplicate: ...}`, when given. `None` leaves an existing
    /// constraint's mode as it is and declares a new one as `Error` (#2176).
    pub on_duplicate: Option<OnDuplicate>,
}

/// What a `CREATE` repeating a key of a unique constraint does (#2176).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnDuplicate {
    /// Refused as a constraint violation. The default, and openCypher's.
    Error,
    /// The node holding the key is updated with the `CREATE`'s labels and
    /// properties, as a new version, instead of a second node being made.
    Update,
}

/// CALL clause: CALL db.index.vector.queryNodes('Person', 'embedding', [...], 10) YIELD node, score
#[derive(Debug, Clone, PartialEq)]
pub struct CallClause {
    /// Procedure name (e.g., "db.index.vector.queryNodes")
    pub procedure_name: String,
    /// Procedure arguments
    pub arguments: Vec<Expression>,
    /// YIELD items
    pub yield_items: Vec<YieldItem>,
}

/// YIELD item: node AS n, score
#[derive(Debug, Clone, PartialEq)]
pub struct YieldItem {
    /// Name of the yielded variable
    pub name: String,
    /// Alias (optional)
    pub alias: Option<String>,
}

/// A planner hint written after a MATCH pattern (LANG-13, #1675).
///
/// Mandatory, as in Neo4j: a hint the planner cannot honour is an error, not a
/// suggestion it may drop. A hint that is silently ignored is indistinguishable
/// from one that worked, which is exactly the property a hint exists to give.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanHint {
    /// `USING INDEX n:Label(prop)` -- start from `n`, through that index.
    Index { variable: String, label: Label, properties: Vec<String> },
    /// `USING SCAN n:Label` -- start from `n`, by a label scan, using no index.
    Scan { variable: String, label: Label },
    /// `USING JOIN ON n` -- accepted; this planner joins comma-separated
    /// patterns on their shared variables already, so it is checked and kept.
    Join { variables: Vec<String> },
}

impl std::fmt::Display for PlanHint {
    /// The hint as it is written in the query, so EXPLAIN can name it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PlanHint::Index { variable, label, properties } => {
                write!(f, "USING INDEX {variable}:{}({})", label.as_str(), properties.join(", "))
            }
            PlanHint::Scan { variable, label } => {
                write!(f, "USING SCAN {variable}:{}", label.as_str())
            }
            PlanHint::Join { variables } => write!(f, "USING JOIN ON {}", variables.join(", ")),
        }
    }
}

/// Options written as `CYPHER key=value …` before a query (LANG-06, #1616):
/// which planner plans it, and which of its candidate plans runs.
///
/// Like the `USING` hints, these are mandatory. An option this engine does
/// not have, or a plan number a pattern does not have, is an error: a plan
/// forced in name and not in fact is the one thing plan-equivalence testing
/// cannot survive, because the comparison would pass by comparing a plan
/// with itself.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanOptions {
    /// `planner=cost` plans every MATCH with the cost-based enumerator
    /// (ADR-015), `planner=legacy` with the default planner. `None` keeps
    /// the server's setting.
    pub planner: Option<PlannerChoice>,
    /// `plan=N`: run the N-th cheapest candidate the enumerator produces for
    /// each MATCH, counting from 1 -- the numbers EXPLAIN prints beside
    /// `Alternative plans`. Implies `planner=cost`.
    pub plan: Option<usize>,
}

/// The planners a query can name with `CYPHER planner=…`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerChoice {
    /// The cost-based enumerator (`planner=cost`).
    Cost,
    /// The default planner (`planner=legacy`).
    Legacy,
}

/// MATCH clause: `MATCH (n:Person)-[:KNOWS]->(m)`
#[derive(Debug, Clone, PartialEq)]
pub struct MatchClause {
    /// Pattern to match
    pub pattern: Pattern,
    /// Whether this is an optional match
    pub optional: bool,
}

/// `LOAD CSV [WITH HEADERS] FROM <expr> AS <var> [FIELDTERMINATOR <str>]` (LANG-09).
///
/// A reading clause: one row per CSV record, the way `UNWIND` gives one row per list
/// element.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadCsvClause {
    /// The source, evaluated per row of the input. A literal in every realistic
    /// query, but an expression so `LOAD CSV FROM $path` works.
    pub source: Expression,
    /// The variable each record is bound to.
    pub variable: String,
    /// With headers each record binds as a map keyed by the header row; without, as
    /// a list. This changes the *shape* of the bound value, so a query written for
    /// one reads nothing from the other.
    pub with_headers: bool,
    /// `FIELDTERMINATOR`. `None` means `,`.
    pub field_terminator: Option<char>,
}

/// `LOAD PARQUET FROM <expr> AS <var>` (LANG-09, #1098).
///
/// A reading clause, like [`LoadCsvClause`]: one row per Parquet record, bound as a
/// map of column name to value. There is no `WITH HEADERS` and no
/// `FIELDTERMINATOR` — a Parquet file carries its own schema, so the column names
/// and the delimiting are the file's, not the query's.
#[derive(Debug, Clone, PartialEq)]
pub struct LoadParquetClause {
    /// The source, evaluated per row of the input, so `LOAD PARQUET FROM $path`
    /// works.
    pub source: Expression,
    /// The variable each record is bound to.
    pub variable: String,
}

/// One clause of a query, as written.
///
/// A flat, ordered alternative to the by-kind fields on [`Query`]. Cypher is a
/// sequence of reading, writing and projecting clauses with few ordering
/// constraints; this is that sequence.
#[derive(Debug, Clone, PartialEq)]
pub enum Clause {
    /// `MATCH` / `OPTIONAL MATCH` — the clause carries its own `optional` flag.
    Match(MatchClause),
    /// A `WHERE` attached to the reading clause before it.
    Where(WhereClause),
    Unwind(UnwindClause),
    /// `LOAD CSV` — a reading clause, like `Unwind`.
    LoadCsv(LoadCsvClause),
    /// `LOAD PARQUET` — a reading clause, like `LoadCsv`.
    LoadParquet(LoadParquetClause),
    With(WithClause),
    Create(CreateClause),
    Merge(MergeClause),
    Set(SetClause),
    Remove(RemoveClause),
    Delete(DeleteClause),
    Foreach(ForeachClause),
    Call(CallClause),
    Return(ReturnClause),
}

impl Clause {
    /// Whether this clause writes to the graph.
    ///
    /// The distinction the grammar used to encode positionally: writes were
    /// only allowed after the last projection.
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Clause::Create(_)
                | Clause::Merge(_)
                | Clause::Set(_)
                | Clause::Remove(_)
                | Clause::Delete(_)
                | Clause::Foreach(_)
        )
    }

    /// A short name, for plan descriptions and error messages.
    pub fn kind(&self) -> &'static str {
        match self {
            Clause::Match(m) if m.optional => "OPTIONAL MATCH",
            Clause::Match(_) => "MATCH",
            Clause::Where(_) => "WHERE",
            Clause::Unwind(_) => "UNWIND",
            Clause::LoadCsv(_) => "LOAD CSV",
            Clause::LoadParquet(_) => "LOAD PARQUET",
            Clause::With(_) => "WITH",
            Clause::Create(_) => "CREATE",
            Clause::Merge(_) => "MERGE",
            Clause::Set(_) => "SET",
            Clause::Remove(_) => "REMOVE",
            Clause::Delete(_) => "DELETE",
            Clause::Foreach(_) => "FOREACH",
            Clause::Call(_) => "CALL",
            Clause::Return(_) => "RETURN",
        }
    }
}

/// Graph pattern
#[derive(Debug, Clone, PartialEq)]
pub struct Pattern {
    /// Path patterns in this clause
    pub paths: Vec<PathPattern>,
}

/// Which paths are candidates, before any selector applies (ISO/IEC 39075:2024).
///
/// The four modes differ only in what a path may repeat:
///
/// | mode | may repeat an edge | may repeat a node |
/// |---|---|---|
/// | `Walk` | yes | yes |
/// | `Trail` | no | yes |
/// | `Acyclic` | no | no |
/// | `Simple` | no | no, except first and last may coincide |
///
/// `Trail` is the default and is what openCypher's relationship-uniqueness rule
/// already required, so an unannotated pattern keeps its current meaning exactly.
/// Naming it is the point: the executor already chose between a first-reach BFS and
/// a trail enumerator by inferring intent from query shape, and the inference is
/// what #1140 was a bug in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PathRestrictor {
    /// No restriction. Unbounded under `ALL` is forbidden by the standard, since
    /// the answer is infinite on any graph with a cycle.
    Walk,
    /// No repeated edge. openCypher's rule, and this dialect's historical default.
    #[default]
    Trail,
    /// No repeated node. Not expressible by any Cypher rewrite.
    Acyclic,
    /// No repeated node, except that the first and last may coincide — so a cycle
    /// is a simple path and nothing shorter than the whole path is.
    Simple,
}

impl PathRestrictor {
    pub fn as_str(self) -> &'static str {
        match self {
            PathRestrictor::Walk => "WALK",
            PathRestrictor::Trail => "TRAIL",
            PathRestrictor::Acyclic => "ACYCLIC",
            PathRestrictor::Simple => "SIMPLE",
        }
    }

    /// Whether the restriction is prefix-closed — decidable while extending a path.
    ///
    /// `Trail` and `Acyclic` are: a prefix of a legal path is legal, so a traversal
    /// can prune the moment it is violated. `Simple` is **not**, in the same way: a
    /// prefix whose first and last nodes coincide is legal only if the path stops
    /// there, so pruning on the full condition would reject paths that become legal
    /// again. `Simple` prunes on the interior condition only and checks the
    /// endpoint exemption at emit time.
    pub fn is_prefix_closed(self) -> bool {
        !matches!(self, PathRestrictor::Simple)
    }
}

/// Which of the candidate paths to return, per endpoint pair (ISO/IEC 39075:2024).
///
/// Applied *after* the restrictor, and partitioning on the endpoint pair rather
/// than filtering: `ANY` returns one path per pair, not one path overall.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PathSelector {
    /// Every match. The default.
    #[default]
    All,
    /// One match per endpoint pair, unspecified which. The standard permits any
    /// choice, so returning whichever is found first is conforming.
    Any,
    /// Every match of minimum length, per endpoint pair.
    AllShortest,
    /// One match of minimum length per endpoint pair.
    AnyShortest,
}

impl PathSelector {
    pub fn as_str(self) -> &'static str {
        match self {
            PathSelector::All => "ALL",
            PathSelector::Any => "ANY",
            PathSelector::AllShortest => "ALL SHORTEST",
            PathSelector::AnyShortest => "ANY SHORTEST",
        }
    }

    /// Whether only minimum-length paths are wanted.
    pub fn is_shortest(self) -> bool {
        matches!(self, PathSelector::AllShortest | PathSelector::AnyShortest)
    }

    /// Whether one path per endpoint pair suffices.
    pub fn is_single(self) -> bool {
        matches!(self, PathSelector::Any | PathSelector::AnyShortest)
    }

    /// Whether this selector makes an otherwise unbounded search finite (#1648).
    ///
    /// ISO/IEC 39075 Sec. 5 lets a selector stand in for a restrictor in bounding an
    /// unbounded quantifier. It does so here for the selectors that want **one path
    /// per endpoint pair**. Those are answered by a shortest-first search over the
    /// states `(node, min(depth, min_hops))`: each state is visited once, so the
    /// search ends after at most `|N| * (min_hops + 1)` states whatever the length
    /// bound, and the first walk to reach a node at depth `>= min_hops` is a shortest
    /// one, which is a conforming answer to both `ANY` and `ANY SHORTEST`.
    ///
    /// Keyed on the pair rather than on the node because the node alone is what
    /// broke the first attempt: a first-reach traversal marks its source visited at
    /// depth zero and can never reach it again, so the `(v, v)` pair a cycle
    /// produces was lost. `(source, 0)` and `(source, min_hops)` are different states.
    ///
    /// `ALL SHORTEST` is also answered (#2596): Bellman-Optimal Tropical-Counting
    /// Semiring BFS over product states `(node, q)` expands each state once at its
    /// minimum depth, finding all shortest walks without enumerating non-shortest
    /// candidates. Only `ALL` remains unbounded under `WALK`.
    pub fn bounds_an_unbounded_search(self) -> bool {
        !matches!(self, PathSelector::All)
    }
}

/// Path type for path patterns (normal, shortest, allShortest)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathType {
    Normal,
    Shortest,
    AllShortest,
}

/// Path pattern: `(n:Person)-[:KNOWS*1..3]->(m:Person)`
#[derive(Debug, Clone, PartialEq)]
pub struct PathPattern {
    /// Named path variable (e.g., `p` in `p = (a)-\[:KNOWS\]->(b)`)
    pub path_variable: Option<String>,
    /// Path type (Normal, Shortest, AllShortest)
    pub path_type: PathType,
    /// GQL path restrictor: which paths are candidates. `Trail` by default, which
    /// is what an unannotated pattern has always meant here.
    pub restrictor: PathRestrictor,
    /// Whether the restrictor was written in the query, as opposed to defaulted to.
    ///
    /// `Trail` is both the default and a thing a user can ask for, so the value
    /// alone cannot tell the two apart. The difference matters exactly once: a
    /// pattern that defaulted to `Trail` and whose answer would change under the
    /// standard's unrestricted reading is worth a notification (#1149), and one
    /// that said `TRAIL` out loud is not -- that user already chose.
    pub restrictor_explicit: bool,
    /// GQL path selector: which candidates to return per endpoint pair.
    pub selector: PathSelector,
    /// Start node
    pub start: NodePattern,
    /// Edges and nodes
    pub segments: Vec<PathSegment>,
}

/// Segment of a path (edge + node)
#[derive(Debug, Clone, PartialEq)]
pub struct PathSegment {
    /// Edge pattern
    pub edge: EdgePattern,
    /// Target node pattern
    pub node: NodePattern,
}

/// Node pattern: (n:Person:Employee {name: "Alice"})
#[derive(Debug, Clone, PartialEq)]
pub struct NodePattern {
    /// Variable name (e.g., "n")
    pub variable: Option<String>,
    /// Labels (e.g., ["Person", "Employee"])
    pub labels: Vec<Label>,
    /// Property constraints
    pub properties: Option<HashMap<String, PropertyValue>>,
    /// Property values that are not literals, e.g. `{n: p.n}` or `{id: row.id}`.
    ///
    /// Kept separate from `properties` so the literal case -- the overwhelming majority,
    /// and the only one usable for an index lookup -- keeps its concrete `PropertyValue`
    /// and every existing consumer is unaffected. Only CREATE and MERGE evaluate these,
    /// once per row; a MATCH pattern carrying one is rejected in planning rather than
    /// silently ignoring the constraint.
    pub property_exprs: Option<HashMap<String, Expression>>,
}

/// Edge pattern: -[:KNOWS|FOLLOWS*1..5]->
#[derive(Debug, Clone, PartialEq)]
pub struct EdgePattern {
    /// Variable name (e.g., "r")
    pub variable: Option<String>,
    /// Edge types (e.g., ["KNOWS", "FOLLOWS"])
    pub types: Vec<EdgeType>,
    /// Direction
    pub direction: Direction,
    /// Variable length pattern
    pub length: Option<LengthPattern>,
    /// Property constraints
    pub properties: Option<HashMap<String, PropertyValue>>,
    /// Property values that are not literals, e.g. `{n: p.n}` or `{id: row.id}`.
    ///
    /// Kept separate from `properties` so the literal case -- the overwhelming majority,
    /// and the only one usable for an index lookup -- keeps its concrete `PropertyValue`
    /// and every existing consumer is unaffected. Only CREATE and MERGE evaluate these,
    /// once per row; a MATCH pattern carrying one is rejected in planning rather than
    /// silently ignoring the constraint.
    pub property_exprs: Option<HashMap<String, Expression>>,
}

/// Edge direction
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Direction {
    /// Outgoing: ->
    Outgoing,
    /// Incoming: <-
    Incoming,
    /// Both: -
    Both,
}

/// Variable length pattern: *1..5 or * or *3
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LengthPattern {
    /// Minimum length (None = 1)
    pub min: Option<usize>,
    /// Maximum length (None = unbounded)
    pub max: Option<usize>,
    /// The pattern was written as a bare `*`, with no bounds at all.
    ///
    /// `*` and `*1..` produce the same bounds in this dialect and a different pair in
    /// GQL, where `*` abbreviates `{0,}`. Without this flag the two are
    /// indistinguishable after parsing, and the dialect switch would have to move
    /// `*1..` as well -- which is unambiguous in both languages and must not move.
    pub bare_star: bool,
}

/// Which language's defaults a statement is read under.
///
/// Two readings differ and neither can be changed unilaterally: the path mode of an
/// unprefixed variable-length pattern (openCypher says TRAIL, ISO/IEC 39075 says WALK)
/// and what a bare `*` abbreviates (openCypher `{1,}`, GQL `{0,}`). Flipping either by
/// default would change the answer to every query a user already has, so the reading is
/// selected per statement and `Cypher` stays the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dialect {
    /// openCypher defaults. Unchanged behaviour, and what every existing caller gets.
    #[default]
    Cypher,
    /// ISO/IEC 39075 (GQL) and ISO/IEC 9075-16 (SQL/PGQ) defaults.
    Gql,
}

/// WHERE clause with predicates
#[derive(Debug, Clone, PartialEq)]
pub struct WhereClause {
    /// Root predicate expression
    pub predicate: Expression,
}

/// Expression in WHERE or RETURN
#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    /// Property access: n.name
    Property {
        /// Variable name (e.g., "n")
        variable: String,
        /// Property name (e.g., "name")
        property: String,
    },
    /// Literal value
    Literal(PropertyValue),
    /// Binary operation
    Binary {
        /// Left operand
        left: Box<Expression>,
        /// Binary operator
        op: BinaryOp,
        /// Right operand
        right: Box<Expression>,
    },
    /// Unary operation
    Unary {
        /// Unary operator
        op: UnaryOp,
        /// Operand expression
        expr: Box<Expression>,
    },
    /// Function call
    Function {
        /// Function name
        name: String,
        /// Function arguments
        args: Vec<Expression>,
        /// Whether DISTINCT modifier is present (e.g., count(DISTINCT x))
        distinct: bool,
    },
    /// Variable reference
    Variable(String),
    /// CASE expression
    Case {
        /// Optional operand for simple CASE
        operand: Option<Box<Expression>>,
        /// WHEN condition THEN result pairs
        when_clauses: Vec<(Expression, Expression)>,
        /// ELSE default
        else_result: Option<Box<Expression>>,
    },
    /// List/map indexing: `expr[index]`
    Index {
        /// Expression being indexed
        expr: Box<Expression>,
        /// Index expression
        index: Box<Expression>,
    },
    /// List slicing: expr[start..end]
    ListSlice {
        /// Expression being sliced
        expr: Box<Expression>,
        /// Optional start index (inclusive)
        start: Option<Box<Expression>>,
        /// Optional end index (exclusive)
        end: Option<Box<Expression>>,
    },
    /// EXISTS { MATCH pattern WHERE condition }
    ExistsSubquery {
        /// Pattern to match
        pattern: Pattern,
        /// Optional WHERE predicate
        where_clause: Option<Box<WhereClause>>,
        /// True when this came from a **bare pattern predicate** —
        /// `WHERE (n)-[r]->(a)` — rather than from `EXISTS { ... }`.
        ///
        /// The two desugar to the same node because they evaluate identically,
        /// but one rule separates them: a bare predicate may **not** introduce
        /// variables, while `EXISTS` may. Without this flag the check cannot
        /// tell them apart, and applying it to both rejects every
        /// `EXISTS { MATCH (n)-->(m) ... }` — which is what happened (#798).
        bare_pattern: bool,
        /// `COUNT { ... }` (#1235): the number of matches, not whether one
        /// exists. Same pattern, same walk, an integer instead of a boolean.
        count: bool,
        /// The whole subquery, when the body holds more than a pattern, a WHERE
        /// and a RETURN: `EXISTS { MATCH ... WITH ... RETURN ... }` (#1211).
        /// It runs once per outer row as a semi-join, so the planner takes it
        /// out of the WHERE and plans it; it is never evaluated in place.
        /// `pattern` is then the body's first MATCH pattern.
        body: Option<Box<Query>>,
    },
    /// List comprehension: [x IN list WHERE cond | expr]
    ListComprehension {
        /// Variable name
        variable: String,
        /// List expression
        list_expr: Box<Expression>,
        /// Optional filter predicate
        filter: Option<Box<Expression>>,
        /// Mapping expression
        map_expr: Box<Expression>,
    },
    /// Predicate function: all(x IN list WHERE pred), any(...), none(...), single(...)
    PredicateFunction {
        /// Function name (all, any, none, single)
        name: String,
        /// Iterator variable
        variable: String,
        /// List expression
        list_expr: Box<Expression>,
        /// Predicate expression
        predicate: Box<Expression>,
    },
    /// reduce(acc = init, x IN list | expr)
    Reduce {
        /// Accumulator variable name
        accumulator: String,
        /// Initial value expression
        init: Box<Expression>,
        /// Iterator variable name
        variable: String,
        /// List expression
        list_expr: Box<Expression>,
        /// Body expression
        expression: Box<Expression>,
    },
    /// Pattern comprehension: `[(a)-[:REL]->(b) WHERE cond | expr]`
    PatternComprehension {
        /// Pattern to match
        pattern: Pattern,
        /// Optional filter predicate
        filter: Option<Box<Expression>>,
        /// Projection expression
        projection: Box<Expression>,
    },
    /// Named path reference (for Value::Path)
    PathVariable(String),
    /// Query parameter reference ($name)
    Parameter(String),
    /// `[a, f(b), 1]` — a list literal whose elements are expressions.
    ///
    /// Distinct from `Literal(PropertyValue::Array(..))`, which can only hold
    /// literals. The grammar tries the literal form first, so this variant
    /// appears only for collections the literal form cannot express (#654).
    ListExpr(Vec<Expression>),
    /// `{k: a, j: f(b)}` — a map literal whose values are expressions.
    MapExpr(Vec<(String, Expression)>),
}

/// Binary operators
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinaryOp {
    /// Equal to (=)
    Eq,
    /// Not equal to (<>)
    Ne,
    /// Less than (<)
    Lt,
    /// Less than or equal to (<=)
    Le,
    /// Greater than (>)
    Gt,
    /// Greater than or equal to (>=)
    Ge,
    /// Logical AND
    And,
    /// Logical OR
    Or,
    /// Addition (+)
    Add,
    /// Subtraction (-)
    Sub,
    /// Multiplication (*)
    Mul,
    /// Division (/)
    Div,
    /// Exponentiation (^). Right-associative and binds tighter than `*`.
    Pow,
    /// Exclusive or (XOR). Sits between OR and AND, as Cypher specifies.
    Xor,
    /// Modulo (%)
    Mod,
    /// String starts with
    StartsWith,
    /// String ends with
    EndsWith,
    /// String contains
    Contains,
    /// IN list membership
    In,
    /// Regex match (=~)
    RegexMatch,
}

impl BinaryOp {
    /// How this operator is written in Cypher.
    ///
    /// Used in error messages so they name the operator the user typed, which
    /// is both clearer than "binary op" and what lets an error be pointed at a
    /// position in the query text (LANG-12).
    pub fn symbol(&self) -> &'static str {
        match self {
            BinaryOp::Eq => "=",
            BinaryOp::Ne => "<>",
            BinaryOp::Lt => "<",
            BinaryOp::Le => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::Ge => ">=",
            BinaryOp::And => "AND",
            BinaryOp::Or => "OR",
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::Pow => "^",
            BinaryOp::Xor => "XOR",
            BinaryOp::Mod => "%",
            BinaryOp::StartsWith => "STARTS WITH",
            BinaryOp::EndsWith => "ENDS WITH",
            BinaryOp::Contains => "CONTAINS",
            BinaryOp::In => "IN",
            BinaryOp::RegexMatch => "=~",
        }
    }
}

/// Unary operators
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnaryOp {
    /// Logical NOT
    Not,
    /// Numeric negation (-)
    Minus,
    /// IS NULL check
    IsNull,
    /// IS NOT NULL check
    IsNotNull,
}

/// RETURN clause
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnClause {
    /// Items to return
    pub items: Vec<ReturnItem>,
    /// Whether to return distinct results
    pub distinct: bool,
}

/// The variable name standing for `RETURN *` / `WITH *` between parsing and
/// star expansion.
///
/// A sentinel rather than a new `Expression` variant because `*` is not a
/// value and never survives into a plan: `expand_stars` replaces it with the
/// variables in scope immediately after parsing, so nothing downstream can
/// encounter it. `*` is not a legal identifier in Cypher, so the sentinel
/// cannot collide with a user variable.
pub const STAR_ITEM: &str = "*";

/// Return item: n, n.name AS name, count(n)
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnItem {
    /// Expression to return
    pub expression: Expression,
    /// Alias (optional)
    pub alias: Option<String>,
    /// The expression exactly as it was written, when it came from source.
    ///
    /// Cypher names an unaliased result column after its own text, so
    /// `RETURN count(*)` produces a column called `count(*)`. The planner used
    /// to reconstruct a name from the AST and fall back to `col_0`, which is
    /// not a name any client can ask for -- and it dropped the `*`, naming the
    /// column `count()` (#635).
    pub source_text: Option<String>,
}

impl ReturnItem {
    /// The result column this item produces.
    ///
    /// One place, because the planner had this decision written out in ten
    /// and they did not agree. `index` only matters for an expression with no
    /// recorded text, which now means one the engine built itself.
    pub fn column_name(&self, index: usize) -> String {
        if let Some(alias) = &self.alias {
            return alias.clone();
        }
        if let Some(text) = &self.source_text {
            return text.clone();
        }
        match &self.expression {
            Expression::Variable(v) => v.clone(),
            Expression::Property { variable, property } => format!("{variable}.{property}"),
            _ => format!("col_{index}"),
        }
    }
}

/// CREATE clause
#[derive(Debug, Clone, PartialEq)]
pub struct CreateClause {
    /// Pattern to create
    pub pattern: Pattern,
}

/// DELETE clause
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteClause {
    /// Expressions to delete (variables referencing nodes/edges)
    pub expressions: Vec<Expression>,
    /// Whether DETACH DELETE (also removes relationships)
    pub detach: bool,
}

/// SET clause
#[derive(Debug, Clone, PartialEq)]
pub struct SetClause {
    /// The items, in the order they were written.
    ///
    /// One sequence rather than a vector per kind, because the order between
    /// kinds is part of the meaning: `SET n = {a: 1}, n.k = 7` keeps `k` and
    /// `SET n.k = 7, n = {a: 1}` does not. Three vectors kept each kind's own
    /// order and lost the order between them, so the executor had to pick one
    /// -- and whichever it picked, the other way round was silently wrong
    /// (#1896).
    pub ops: Vec<SetOp>,
}

impl SetClause {
    /// `n.prop = value` items, in order.
    pub fn items(&self) -> impl Iterator<Item = &SetItem> {
        set_items(&self.ops)
    }

    /// `n:Label` items, in order.
    pub fn label_items(&self) -> impl Iterator<Item = &SetLabelItem> {
        set_label_items(&self.ops)
    }

    /// `n = …` and `n += …` items, in order.
    pub fn entity_items(&self) -> impl Iterator<Item = &SetEntityItem> {
        set_entity_items(&self.ops)
    }
}

/// One item of a `SET` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum SetOp {
    /// `n.prop = value`
    Property(SetItem),
    /// `n:Admin`, `n:A:B`
    Labels(SetLabelItem),
    /// `n = {…}` (replace) or `n += {…}` (merge)
    Entity(SetEntityItem),
}

/// `SET n = <expr>` (replace every property) or `SET n += <expr>` (merge).
///
/// The right-hand side evaluates to a map, or to another node or relationship
/// whose properties are copied.
#[derive(Debug, Clone, PartialEq)]
pub struct SetEntityItem {
    /// Variable naming the entity being assigned to.
    pub variable: String,
    /// `true` for `+=` (merge), `false` for `=` (replace).
    pub merge: bool,
    /// The map, or entity, to take properties from.
    pub value: Expression,
}

/// SET item adding labels: `n:Admin`, `n:A:B`
#[derive(Debug, Clone, PartialEq)]
pub struct SetLabelItem {
    /// Variable name
    pub variable: String,
    /// Labels to add
    pub labels: Vec<Label>,
}

/// SET item: n.name = "Alice"
#[derive(Debug, Clone, PartialEq)]
pub struct SetItem {
    /// Variable name
    pub variable: String,
    /// Property name
    pub property: String,
    /// Value expression
    pub value: Expression,
}

/// REMOVE clause
#[derive(Debug, Clone, PartialEq)]
pub struct RemoveClause {
    /// Items to remove
    pub items: Vec<RemoveItem>,
}

/// REMOVE item: n.name or n:Label
#[derive(Debug, Clone, PartialEq)]
pub enum RemoveItem {
    Property { variable: String, property: String },
    Label { variable: String, label: Label },
}

/// FOREACH clause: `FOREACH (x IN list | <updating clauses>)`
#[derive(Debug, Clone, PartialEq)]
pub struct ForeachClause {
    /// Variable name for each element
    pub variable: String,
    /// List expression to iterate
    pub expression: Expression,
    /// The updating clauses to run per element, in the order written.
    pub body: Vec<ForeachBody>,
}

/// One updating clause in a FOREACH body. The grammar admits exactly these,
/// so a `RETURN` in the body is a parse error.
///
/// One ordered list rather than a field per clause kind: the two fields this
/// replaced held SET and CREATE only, so DELETE and REMOVE, which the grammar
/// accepted, had nowhere to go and were dropped (#465).
#[derive(Debug, Clone, PartialEq)]
pub enum ForeachBody {
    Set(SetClause),
    Remove(RemoveClause),
    Delete(DeleteClause),
    Create(CreateClause),
    Merge(MergeClause),
    Foreach(Box<ForeachClause>),
}

/// UNWIND clause: `UNWIND [1,2,3] AS x`
#[derive(Debug, Clone, PartialEq)]
pub struct UnwindClause {
    /// Expression to unwind (must evaluate to a list)
    pub expression: Expression,
    /// Variable name for each element
    pub variable: String,
}

/// MERGE clause: MERGE (n:Person {name: "Alice"}) ON CREATE SET ... ON MATCH SET ...
#[derive(Debug, Clone, PartialEq)]
pub struct MergeClause {
    /// Pattern to merge
    pub pattern: Pattern,
    /// `ON CREATE SET` items, in the order they were written.
    ///
    /// One ordered sequence per block, as `SetClause` has since #1896. Six
    /// vectors by kind -- property, whole-entity and label, for each block --
    /// lost the order between kinds, so `ON CREATE SET n = row.props,
    /// n.id = row.id` ran the property first and the replace erased it (#1919).
    /// This was the last field-per-kind split in the SET family; `ForeachBody`
    /// records the same mistake costing DELETE and REMOVE (#465).
    pub on_create: Vec<SetOp>,
    /// `ON MATCH SET` items, in the order they were written.
    pub on_match: Vec<SetOp>,
}

impl MergeClause {
    /// `ON CREATE SET n.prop = value` items, in order.
    pub fn on_create_set(&self) -> impl Iterator<Item = &SetItem> {
        set_items(&self.on_create)
    }
    /// `ON MATCH SET n.prop = value` items, in order.
    pub fn on_match_set(&self) -> impl Iterator<Item = &SetItem> {
        set_items(&self.on_match)
    }
    /// `ON CREATE SET n = …` / `n += …` items, in order.
    pub fn on_create_entity_set(&self) -> impl Iterator<Item = &SetEntityItem> {
        set_entity_items(&self.on_create)
    }
    /// `ON MATCH SET n = …` / `n += …` items, in order.
    pub fn on_match_entity_set(&self) -> impl Iterator<Item = &SetEntityItem> {
        set_entity_items(&self.on_match)
    }
    /// `ON CREATE SET n:Label` items, in order.
    pub fn on_create_labels(&self) -> impl Iterator<Item = &SetLabelItem> {
        set_label_items(&self.on_create)
    }
    /// `ON MATCH SET n:Label` items, in order.
    pub fn on_match_labels(&self) -> impl Iterator<Item = &SetLabelItem> {
        set_label_items(&self.on_match)
    }
}

fn set_items(ops: &[SetOp]) -> impl Iterator<Item = &SetItem> {
    ops.iter().filter_map(|op| match op {
        SetOp::Property(i) => Some(i),
        _ => None,
    })
}

fn set_entity_items(ops: &[SetOp]) -> impl Iterator<Item = &SetEntityItem> {
    ops.iter().filter_map(|op| match op {
        SetOp::Entity(i) => Some(i),
        _ => None,
    })
}

fn set_label_items(ops: &[SetOp]) -> impl Iterator<Item = &SetLabelItem> {
    ops.iter().filter_map(|op| match op {
        SetOp::Labels(i) => Some(i),
        _ => None,
    })
}

/// WITH clause
#[derive(Debug, Clone, PartialEq)]
pub struct WithClause {
    /// Items to pass through
    pub items: Vec<ReturnItem>,
    /// Whether DISTINCT
    pub distinct: bool,
    /// WHERE filter after WITH
    pub where_clause: Option<WhereClause>,
    /// ORDER BY within WITH
    pub order_by: Option<OrderByClause>,
    /// SKIP within WITH
    pub skip: Option<usize>,
    /// LIMIT within WITH
    pub limit: Option<usize>,
    /// SKIP/LIMIT holding a `$parameter`, resolved when parameters are bound.
    pub deferred_skip: Option<Expression>,
    pub deferred_limit: Option<Expression>,
}

/// ORDER BY clause
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByClause {
    /// Items to order by
    pub items: Vec<OrderByItem>,
}

/// Order by item
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
    /// Expression to order by
    pub expression: Expression,
    /// Order direction
    pub ascending: bool,
}

impl Query {
    /// Whether a SKIP/LIMIT anywhere in the query waits for a parameter.
    pub fn has_deferred_row_counts(&self) -> bool {
        let with = |w: &WithClause| w.deferred_skip.is_some() || w.deferred_limit.is_some();
        self.deferred_skip.is_some()
            || self.deferred_limit.is_some()
            || self.with_clause.as_ref().is_some_and(with)
            || self.extra_with_stages.iter().any(|(w, ..)| with(w))
            || self.clauses.iter().any(|c| matches!(c, Clause::With(w) if with(w)))
            || self.call_subquery.as_deref().is_some_and(Query::has_deferred_row_counts)
            || self.union_queries.iter().any(|(u, _)| u.has_deferred_row_counts())
    }

    /// Create a new empty query
    /// Whether executing this statement can change the graph.
    ///
    /// The servers used to answer this by matching strings against the query text,
    /// once per transport and differently each time (#1111): the RESP list had no
    /// `REMOVE`, and the HTTP list only looked past the first keyword when the
    /// statement began with `MATCH`, so `UNWIND [1] AS x CREATE (:X)` — the
    /// canonical parameterised bulk insert — was routed to the read-only executor
    /// and refused with a 400.
    ///
    /// Both AST shapes are checked. `clauses` is the pipeline shape and the by-kind
    /// fields are the other, and a statement populates one or the other; missing
    /// either half is how a rule silently applies to only some queries.
    ///
    /// DDL counts as a write. `CREATE INDEX` and friends need `&mut GraphStore` for
    /// the same reason `CREATE` does, and routing them to the read path fails at
    /// execution rather than at the door.
    ///
    /// `union_queries` and `call_subquery` are checked recursively: a read query
    /// whose subquery writes is a write.
    /// The first clause that writes, by the name a user typed it as.
    ///
    /// For error messages: "`DELETE` writes, and this connection is read-only"
    /// tells a caller what to change, where the type names of the two Rust
    /// executors did not.
    pub fn write_clause(&self) -> Option<&'static str> {
        if let Some(c) = self.clauses.iter().find(|c| c.is_write()) {
            return Some(c.kind());
        }
        // The legacy fields, which hold the write when the query was parsed
        // into the older shape rather than into `clauses`. Checking only
        // `clauses` reported `MATCH (n) DELETE n` as having no write clause,
        // which is the same two-AST-shapes trap the rest of this file warns
        // about.
        if self.create_clause.is_some() {
            return Some("CREATE");
        }
        if self.delete_clause.is_some() {
            return Some("DELETE");
        }
        if !self.set_clauses.is_empty() {
            return Some("SET");
        }
        if !self.remove_clauses.is_empty() {
            return Some("REMOVE");
        }
        None
    }

    /// Name the first write clause or mutating operation in this statement, if
    /// [`Self::is_write`] is true (#2362).
    pub fn first_write_operation(&self) -> Option<&'static str> {
        if let Some(c) = self.write_clause() {
            return Some(c);
        }
        if self.merge_clause.is_some() {
            return Some("MERGE");
        }
        if self.foreach_clause.is_some() {
            return Some("FOREACH");
        }
        if self.create_index_clause.is_some() {
            return Some("CREATE INDEX");
        }
        if self.drop_index_clause.is_some() {
            return Some("DROP INDEX");
        }
        if self.create_vector_index_clause.is_some() {
            return Some("CREATE VECTOR INDEX");
        }
        if self.create_fulltext_index_clause.is_some() {
            return Some("CREATE FULLTEXT INDEX");
        }
        if self.drop_fulltext_index_clause.is_some() {
            return Some("DROP FULLTEXT INDEX");
        }
        if self.point_index_ddl.is_some() {
            return Some("POINT INDEX");
        }
        if self.create_constraint_clause.is_some() {
            return Some("CREATE CONSTRAINT");
        }
        if self.create_hierarchy_index_clause.is_some() {
            return Some("CREATE HIERARCHY INDEX");
        }
        if self.drop_hierarchy_index.is_some() {
            return Some("DROP HIERARCHY INDEX");
        }
        if self.rebuild_hierarchy_index.is_some() {
            return Some("REBUILD HIERARCHY INDEX");
        }
        if self.create_structure_index_clause.is_some() {
            return Some("CREATE STRUCTURE INDEX");
        }
        if self.drop_structure_index.is_some() {
            return Some("DROP STRUCTURE INDEX");
        }
        if self.rebuild_structure_index.is_some() {
            return Some("REBUILD STRUCTURE INDEX");
        }
        if self
            .graph_projection_ddl
            .as_ref()
            .is_some_and(GraphProjectionDdl::is_write)
        {
            return Some("GRAPH PROJECTION");
        }
        if self.calls_a_mutating_procedure() {
            return Some("CALL");
        }
        if let Some(op) = self
            .union_queries
            .iter()
            .find_map(|(q, _)| q.first_write_operation())
        {
            return Some(op);
        }
        if let Some(op) = self
            .correlated_call
            .as_ref()
            .and_then(|c| c.body.first_write_operation())
        {
            return Some(op);
        }
        if let Some(op) = self
            .call_subquery
            .as_deref()
            .and_then(Query::first_write_operation)
        {
            return Some(op);
        }
        self.is_write().then_some("WRITE")
    }

    pub fn is_write(&self) -> bool {
        if self.clauses.iter().any(Clause::is_write) {
            return true;
        }
        if self.create_clause.is_some()
            || self.delete_clause.is_some()
            || self.merge_clause.is_some()
            || self.foreach_clause.is_some()
            || !self.set_clauses.is_empty()
            || !self.remove_clauses.is_empty()
        {
            return true;
        }
        // Schema changes mutate the store too.
        if self.is_schema_change() {
            return true;
        }
        // A `CALL` to a procedure that writes. Classifying by clause alone read
        // `CALL algo.or.solve(...)` as a read, routed it to the read executor and
        // had it refused with "requires write access" — so no optimisation solver
        // was reachable over HTTP or RESP, both of which classify here (#1468).
        //
        // The answer comes from the operator's own list rather than a second one
        // kept here: a list per side is how these two disagreed.
        if self.calls_a_mutating_procedure() {
            return true;
        }
        if self.union_queries.iter().any(|(q, _all)| q.is_write()) {
            return true;
        }
        if self
            .correlated_call
            .as_ref()
            .is_some_and(|c| c.body.is_write())
        {
            return true;
        }
        self.call_subquery.as_deref().is_some_and(|q| q.is_write())
    }

    /// Does this statement itself create, drop or rebuild an index, a
    /// constraint or a graph projection? The DDL half of [`Query::is_write`],
    /// kept in one place so a caller that must treat schema changes apart from
    /// data writes reads the same list.
    pub fn is_schema_change(&self) -> bool {
        self.create_index_clause.is_some()
            || self.drop_index_clause.is_some()
            || self.create_vector_index_clause.is_some()
            || self.create_fulltext_index_clause.is_some()
            || self.drop_fulltext_index_clause.is_some()
            || self.point_index_ddl.is_some()
            || self.exclusive_temporal_ddl.is_some()
            || self.create_constraint_clause.is_some()
            || self.create_hierarchy_index_clause.is_some()
            || self.drop_hierarchy_index.is_some()
            || self.rebuild_hierarchy_index.is_some()
            || self.create_structure_index_clause.is_some()
            || self.drop_structure_index.is_some()
            || self.rebuild_structure_index.is_some()
            || self.graph_projection_ddl.as_ref().is_some_and(GraphProjectionDdl::is_write)
    }

    /// Does this statement write anything besides nodes, relationships, labels
    /// and properties: a schema change, or a `CALL` to a procedure that writes,
    /// here or in a UNION branch or subquery?
    ///
    /// A checkpoint's `rollback_to` undoes data writes only (#2093), so this is
    /// what a caller checks before relying on one to undo a statement.
    pub fn writes_beyond_data(&self) -> bool {
        self.is_schema_change()
            || self.calls_a_mutating_procedure()
            || self.union_queries.iter().any(|(q, _all)| q.writes_beyond_data())
            || self
                .correlated_call
                .as_ref()
                .is_some_and(|c| c.body.writes_beyond_data())
            || self.call_subquery.as_deref().is_some_and(Query::writes_beyond_data)
    }

    /// Does any `CALL` in this statement need write access: a procedure that
    /// always writes, or an algorithm asked to store its result
    /// (`writeProperty`, ALGO-06)?
    ///
    /// Both AST shapes are checked: `call_clause` holds the CALL when the query was
    /// parsed into the older shape, `clauses` when it was parsed into the newer one.
    /// Checking one of them is the trap the rest of this file warns about.
    fn calls_a_mutating_procedure(&self) -> bool {
        use crate::query::executor::operator::AlgorithmOperator;
        if self
            .call_clause
            .as_ref()
            .is_some_and(|c| AlgorithmOperator::call_writes(&c.procedure_name, &c.arguments))
        {
            return true;
        }
        self.clauses.iter().any(|c| match c {
            Clause::Call(call) => AlgorithmOperator::call_writes(&call.procedure_name, &call.arguments),
            _ => false,
        }) || self.calls_a_writing_vector_procedure()
            || self.calls_a_writing_feature_procedure()
            || self.calls_a_writing_retention_procedure()
            || self.calls_a_writing_memory_procedure()
            || self.calls_lakehouse_project()
            || self.calls_a_writing_routing_procedure()
            || self.calls_a_tier_control_procedure()
            || self.calls_a_writing_optimizer_procedure()
    }

    /// `opt.rerouteFlow` with `{mode: 'write'}` (#2649), which materializes
    /// `:REROUTE_CANDIDATE` relationships.
    fn calls_a_writing_routing_procedure(&self) -> bool {
        use crate::query::executor::routing_call::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name, &c.arguments))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name, &call.arguments),
                _ => false,
            })
    }

    /// `db.retention.set` / `db.retention.drop` (#2217), which change what
    /// later sweeps delete.
    fn calls_a_writing_retention_procedure(&self) -> bool {
        use crate::query::executor::retention_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name),
                _ => false,
            })
    }

    /// `db.lakehouse.project` (#2101), which creates nodes and relationships.
    fn calls_lakehouse_project(&self) -> bool {
        use crate::query::executor::lakehouse_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name))
    }

    /// `db.evict` / `db.setHotBudget` (#1656), which act on a cache every query
    /// shares.
    fn calls_a_tier_control_procedure(&self) -> bool {
        use crate::query::executor::operator::storage_tier_call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| storage_tier_call_writes(&c.procedure_name))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => storage_tier_call_writes(&call.procedure_name),
                _ => false,
            })
    }

    /// `agent.optimizer.record_outcome` (#2131), which writes a verified
    /// reward onto a run's telemetry.
    fn calls_a_writing_optimizer_procedure(&self) -> bool {
        use crate::query::executor::optimizer_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name),
                _ => false,
            })
    }

    /// `agent.memory.remember` / `agent.memory.record_decision` (#2099),
    /// which write agent memory.
    fn calls_a_writing_memory_procedure(&self) -> bool {
        use crate::query::executor::memory_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name),
                _ => false,
            })
    }

    /// `feature.define` / `feature.materialize` / `feature.drop` (ML-07),
    /// which change the store's feature registry.
    fn calls_a_writing_feature_procedure(&self) -> bool {
        use crate::query::executor::feature_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name),
                _ => false,
            })
    }

    /// `vector.knnGraph` / `vector.similarityJoin` with `write: true` (#1979),
    /// which create relationships. Kept beside `AlgorithmOperator::call_writes`
    /// rather than inside it: they are not algorithms and have their own
    /// operator, `vector_ops`.
    fn calls_a_writing_vector_procedure(&self) -> bool {
        use crate::query::executor::vector_ops::call_writes;
        self.call_clause
            .as_ref()
            .is_some_and(|c| call_writes(&c.procedure_name, &c.arguments))
            || self.clauses.iter().any(|c| match c {
                Clause::Call(call) => call_writes(&call.procedure_name, &call.arguments),
                _ => false,
            })
    }

    pub fn new() -> Self {
        Self {
            match_clauses: Vec::new(),
            where_clause: None,
            return_clause: None,
            create_clause: None,
            order_by: None,
            limit: None,
            skip: None,
            deferred_skip: None,
            deferred_limit: None,
            call_clause: None,
            call_subquery: None,
            correlated_call: None,
            delete_clause: None,
            set_clauses: Vec::new(),
            remove_clauses: Vec::new(),
            with_clause: None,
            create_vector_index_clause: None,
            create_fulltext_index_clause: None,
            drop_fulltext_index_clause: None,
            point_index_ddl: None,
            exclusive_temporal_ddl: None,
            bitemporal_matches: Vec::new(),
            create_index_clause: None,
            drop_index_clause: None,
            create_constraint_clause: None,
            create_hierarchy_index_clause: None,
            drop_hierarchy_index: None,
            rebuild_hierarchy_index: None,
            show_hierarchy_indexes: false,
            create_structure_index_clause: None,
            drop_structure_index: None,
            rebuild_structure_index: None,
            show_structure_indexes: false,
            graph_projection_ddl: None,
            show_indexes: false,
            analyze: false,
            analyze_label: None,
            hints: Vec::new(),
            plan_options: PlanOptions::default(),
            show_constraints: false,
            profile: false,
            plan_json: false,
            params: HashMap::new(),
            foreach_clause: None,
            unwind_clause: None,
            load_csv_clause: None,
            load_parquet_clause: None,
            clauses: Vec::new(),
            needs_clause_pipeline: false,
            extra_unwind_clauses: Vec::new(),
            post_with_unwind_clauses: Vec::new(),
            unwind_leading: false,
            star_expanded_to_nothing: false,
            merge_clause: None,
            union_queries: Vec::new(),
            explain: false,
            with_split_index: None,
            post_with_where_clause: None,
            optional_where: Vec::new(),
            extra_with_stages: Vec::new(),
        }
    }

    /// Check if this is a read-only query
    pub fn is_read_only(&self) -> bool {
        self.create_clause.is_none()
    }
}

impl Default for Query {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_pattern_creation() {
        let pattern = NodePattern {
            variable: Some("n".to_string()),
            labels: vec![Label::new("Person")],
            properties: None,
            property_exprs: None,
        };
        assert_eq!(pattern.variable, Some("n".to_string()));
        assert_eq!(pattern.labels.len(), 1);
    }

    #[test]
    fn test_edge_direction() {
        assert_ne!(Direction::Outgoing, Direction::Incoming);
        assert_ne!(Direction::Outgoing, Direction::Both);
    }

    #[test]
    fn test_query_is_read_only() {
        let mut query = Query::new();
        assert!(query.is_read_only());

        query.create_clause = Some(CreateClause {
            pattern: Pattern { paths: vec![] },
        });
        assert!(!query.is_read_only());
    }

    #[test]
    fn test_expression_types() {
        let prop = Expression::Property {
            variable: "n".to_string(),
            property: "name".to_string(),
        };
        assert!(matches!(prop, Expression::Property { .. }));

        let lit = Expression::Literal(PropertyValue::String("test".to_string()));
        assert!(matches!(lit, Expression::Literal(_)));
    }
}

#[cfg(test)]
#[path = "ast_cov_tests.rs"]
mod cov_tests;
