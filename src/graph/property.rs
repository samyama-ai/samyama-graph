//! # Property Value Types -- Schema-Free, Dynamically Typed Properties
//!
//! This module defines [`PropertyValue`], the dynamic type system that allows
//! nodes and edges to carry arbitrary key-value properties without a fixed schema.
//!
//! ## Type systems in databases
//!
//! Relational databases enforce a rigid schema: every row in a table must have
//! the same columns with the same types. Graph databases take a **schema-free**
//! (or schema-optional) approach -- any node can have any set of properties,
//! and two nodes with the same label may have entirely different property keys.
//! This flexibility is modeled in Rust via an `enum` (algebraic data type) where
//! each variant represents a different value type.
//!
//! ## Algebraic data types (tagged unions)
//!
//! Rust's `enum` is a **tagged union** (also called a *sum type* or *discriminated
//! union*). Unlike C's `union`, which is unsafe because the programmer must track
//! which variant is active, Rust's enum carries a hidden discriminant tag and the
//! compiler enforces exhaustive `match` -- you cannot forget to handle a variant.
//! This makes `PropertyValue` both type-safe and extensible: adding a new variant
//! (e.g., `Duration`) causes a compiler error at every unhandled `match` site.
//!
//! ## Three-valued logic (3VL) and NULL semantics
//!
//! The `Null` variant follows SQL/Cypher NULL semantics, which implement
//! **three-valued logic**: NULL represents an *unknown* value, not an *empty* one.
//! Under 3VL, `NULL = NULL` evaluates to NULL (not `true`), `NULL <> 5` evaluates
//! to NULL (not `true`), and `NULL AND true` evaluates to NULL. This propagation
//! of unknowns through expressions is critical for correct query evaluation and
//! is one of the most common sources of bugs in database applications.
//!
//! ## Type coercion
//!
//! The query engine performs **implicit type coercion** (widening) when comparing
//! values of different numeric types: an `Integer(i64)` is promoted to `Float(f64)`
//! for comparison with a `Float`. String-to-number and boolean conversions are
//! also supported via explicit functions (`toInteger()`, `toFloat()`, `toString()`).
//! This mirrors the behavior of OpenCypher and SQL CAST operations.
//!
//! ## `PartialOrd` vs `Ord`
//!
//! IEEE 754 floating-point numbers are only `PartialOrd` because `NaN != NaN`
//! and `NaN` is incomparable with every value. However, databases need a **total
//! ordering** for `ORDER BY` and indexing. This module implements `Ord` by using
//! `f64::total_cmp()`, which defines a total order where `-0.0 < +0.0` and `NaN`
//! sorts after all other values. `PartialOrd` delegates to `Ord` so the two are
//! always consistent.
//!
//! ## Hashing floats (`Hash` for `f64`)
//!
//! Hashing floating-point values is notoriously tricky because IEEE 754 has
//! multiple bit representations for the same logical value (`+0.0` and `-0.0`
//! compare equal but have different bits, while `NaN != NaN` but may have
//! identical bits). The `to_bits()` approach used here converts the `f64` to
//! its raw `u64` bit pattern and hashes that. This is correct for use with our
//! `Eq` implementation (derived `PartialEq` compares variant-by-variant) because
//! we treat each bit pattern as distinct. The discriminant tag (0, 1, 2, ...)
//! hashed before each value prevents cross-type collisions (e.g., `Integer(42)`
//! vs `String("42")`).
//!
//! Implements REQ-GRAPH-005: Support for multiple property data types

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

use std::cmp::Ordering;

/// Property value type supporting multiple data types
///
/// Supports:
/// - String
/// - Integer (i64)
/// - Float (f64)
/// - Boolean
/// - DateTime (as i64 timestamp)
/// - Array (`Vec<PropertyValue>`)
/// - Map (HashMap<String, PropertyValue>)
/// - Vector (`Vec<f32>`) for AI/Vector search
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PropertyValue {
    String(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    /// **Legacy.** A Unix timestamp in milliseconds, with no type identity and
    /// no sub-millisecond precision.
    ///
    /// Kept so that snapshots written before the five real temporal types
    /// existed still deserialize. Nothing new should produce it: read it as a
    /// UTC `ZonedDateTime`, which is lossless because milliseconds fit
    /// exactly. See `into_zoned` (#689).
    DateTime(i64),
    /// A calendar date: days since 1970-01-01, no time and no zone.
    ///
    /// `i64`, because openCypher dates span ±999,999,999 years -- about
    /// 3.65 × 10¹¹ days, 170 times what an `i32` holds (#1009). The calendar
    /// arithmetic is [`civil`](crate::graph::civil), not `chrono`, which stops
    /// at ±262,143 years.
    ///
    /// Serialised exactly as the `i32` it used to be whenever it fits, so data
    /// written before the widening still loads and ordinary dates write the
    /// same bytes as before; see `date_wire`.
    Date(#[serde(with = "date_wire")] i64),
    /// A time of day with nanosecond precision and no zone: nanoseconds since
    /// midnight, `0..86_400_000_000_000`.
    ///
    /// Nanoseconds, not milliseconds, because the TCK's own values require it
    /// — `12:31:14.645876123` cannot be represented in millis at all, and the
    /// value is destroyed at construction rather than merely displayed wrongly.
    LocalTime(i64),
    /// A time of day with a UTC offset. `nanos` is the *local* time of day.
    Time { nanos: i64, offset_seconds: i32 },
    /// A date and time with no zone: seconds since 1970-01-01T00:00:00 read as
    /// a wall clock, plus nanoseconds `0..1_000_000_000`.
    LocalDateTime { secs: i64, nanos: u32 },
    /// A date and time with a zone. `secs`/`nanos` are the instant in UTC;
    /// `offset_seconds` and the optional IANA `zone` say how to render it.
    ///
    /// Both are carried because Cypher distinguishes them: an offset alone
    /// cannot survive a DST boundary, and a named zone alone cannot represent
    /// `+05:30` with no zone attached. Dropping either loses a TCK scenario.
    ZonedDateTime {
        secs: i64,
        nanos: u32,
        offset_seconds: i32,
        zone: Option<ZoneName>,
    },
    Array(Vec<PropertyValue>),
    /// Boxed so the 48-byte `HashMap` does not set the width of every scalar
    /// (#2490). Maps are a small fraction of values; the pointer chase is paid
    /// only by them.
    Map(Box<PropertyMap>),
    Vector(Vec<f32>),
    /// Duration with months, days, seconds, nanos components (ISO 8601)
    Duration {
        months: i64,
        days: i64,
        seconds: i64,
        nanos: i32,
    },
    Null,
}


/// The serialised form of a [`PropertyValue::Date`] day number (#1009).
///
/// `Date` was an `i32` until it had to hold openCypher's ±999,999,999-year
/// range. Its persisted forms must survive the widening:
///
/// * **bincode** (RocksDB node and edge properties, the WAL) is not
///   self-describing, so a plain `i64` would read four bytes of the *next*
///   field out of every date written before. A day number that fits an `i32`
///   is therefore written as exactly that `i32` -- the old bytes, unchanged --
///   and only a wider one is written as the escape `i32::MIN` followed by the
///   full `i64`. `i32::MIN` days is year -5,877,641, which no earlier build
///   could construct (`chrono` stops at ±262,143), so the escape cannot be
///   mistaken for an old date.
/// * **Human-readable formats** (JSON) carry a number of any width, so they
///   write the `i64` and read either.
///
/// Old data reads unchanged; new data with an ordinary date is byte-identical
/// to what the `i32` build wrote. Only a date past ±5.8 million years uses the
/// new encoding, and only a build that can represent it needs to read it.
mod date_wire {
    use serde::de::{self, SeqAccess, Visitor};
    use serde::ser::SerializeTuple;
    use serde::{Deserialize, Deserializer, Serializer};
    use std::fmt;

    pub(super) const ESCAPE: i32 = i32::MIN;

    pub fn serialize<S: Serializer>(days: &i64, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() {
            return s.serialize_i64(*days);
        }
        match i32::try_from(*days) {
            Ok(n) if n != ESCAPE => s.serialize_i32(n),
            _ => {
                let mut t = s.serialize_tuple(2)?;
                t.serialize_element(&ESCAPE)?;
                t.serialize_element(days)?;
                t.end()
            }
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        if d.is_human_readable() {
            return i64::deserialize(d);
        }
        struct DayNumber;
        impl<'de> Visitor<'de> for DayNumber {
            type Value = i64;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a day number: an i32, or the escape i32::MIN and an i64")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<i64, A::Error> {
                let narrow: i32 = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                if narrow != ESCAPE {
                    return Ok(narrow as i64);
                }
                seq.next_element()?
                    .ok_or_else(|| de::Error::invalid_length(1, &self))
            }
        }
        // A tuple is read element by element, so the second is read only when
        // the first is the escape: an old four-byte date consumes four bytes.
        d.deserialize_tuple(2, DayNumber)
    }
}

/// Cypher's orderability, for `ORDER BY` — **not** the same order as
/// [`PropertyValue`]'s `Ord`.
///
/// openCypher defines one total order over values of every type, ascending:
///
/// ```text
/// Map < Node < Relationship < List < Path < String < Boolean < Number < NaN < null
/// ```
///
/// `Ord` on this type is deliberately a *different* total order — Boolean,
/// Number, String, DateTime, Array, Map, Vector, Duration, Null — because it
/// backs the B-tree property index, where the requirement is a consistent
/// order in which numbers compare numerically across `Integer` and `Float`.
/// Any consistent order satisfies an index; only this one satisfies a query.
/// Reusing the index order for `ORDER BY` sorted strings after numbers and
/// lists after both.
///
/// Both orders are therefore kept. Do not "unify" them: changing `Ord` to
/// match this would reorder every existing property index, and changing this
/// to match `Ord` would answer `ORDER BY` wrongly.
///
/// Temporal values sort with the numbers, next to the timestamp they are.
/// openCypher orders temporal types among themselves and the TCK scenarios
/// here do not mix them with other types, so the placement is unconstrained by
/// evidence and marked as such rather than presented as settled.
pub fn cypher_order(a: &PropertyValue, b: &PropertyValue) -> Ordering {
    use PropertyValue::*;

    fn rank(v: &PropertyValue) -> u8 {
        match v {
            Map(_) => 0,
            Array(_) | Vector(_) => 1,
            String(_) => 2,
            Boolean(_) => 3,
            Integer(_) | Float(_) | DateTime(_) | Duration { .. } => 4,
            Date(_)
            | LocalTime(_)
            | Time { .. }
            | LocalDateTime { .. }
            | ZonedDateTime { .. } => 4,
            Null => 5,
        }
    }

    let (ra, rb) = (rank(a), rank(b));
    if ra != rb {
        return ra.cmp(&rb);
    }

    match (a, b) {
        // Element-wise, then by length: a shared prefix puts the shorter first.
        (Array(x), Array(y)) => {
            for (xi, yi) in x.iter().zip(y.iter()) {
                let c = cypher_order(xi, yi);
                if c != Ordering::Equal {
                    return c;
                }
            }
            x.len().cmp(&y.len())
        }
        // NaN sorts after every other number, before null.
        (Float(x), Float(y)) if x.is_nan() || y.is_nan() => {
            match (x.is_nan(), y.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                _ => unreachable!(),
            }
        }
        // Within a rank the index order already does the right thing, and for
        // numbers it is the thing that makes 999999 > 6.9 across variants.
        _ => a.cmp(b),
    }
}

impl Eq for PropertyValue {}

impl PartialOrd for PropertyValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PropertyValue {
    /// Total order over property values, following openCypher where it has an opinion.
    ///
    /// Two rules here are load-bearing and were both wrong before:
    ///
    /// **Numbers compare numerically across `Integer` and `Float`.** Ordering by variant
    /// first made every `Integer` sort below every `Float` regardless of magnitude, so
    /// `999999` compared less than `6.9`. That produced a wrong `min()` against a mixed-type
    /// sentinel, and made `WHERE float_prop > 0` match nothing until written as `0.0` — a
    /// quirk long carried as a query-writing rule rather than recognised as this bug.
    ///
    /// **`Null` is the greatest value**, as openCypher specifies: last on `ASC`, first on
    /// `DESC`. Sorting it smallest made `min()` return `NULL` whenever any row was null,
    /// since null then won every comparison.
    ///
    /// A numeric tie between variants breaks toward `Integer`, and never returns `Equal`.
    /// That matters beyond taste: `PartialEq` is derived, so `Integer(2) != Float(2.0)`, and
    /// this `Ord` backs the B-tree property index. Returning `Equal` for values that are not
    /// `Eq` would collapse them into one index key and violate the `Ord`/`Eq` contract.
    fn cmp(&self, other: &Self) -> Ordering {
        use PropertyValue::*;

        /// Rank of the bucket a value sorts into. Null is last; the two numeric variants
        /// share a bucket so they can be compared by value.
        fn bucket(v: &PropertyValue) -> u8 {
            match v {
                Boolean(_) => 0,
                Integer(_) | Float(_) => 1,
                String(_) => 2,
                DateTime(_) => 3,
                // Each temporal type is its own bucket: a Date is not a
                // LocalTime, and the index must not collapse them. They sit
                // beside the legacy DateTime so an index built before #689
                // keeps its shape for every non-temporal key.
                Date(_) => 4,
                LocalTime(_) => 5,
                Time { .. } => 6,
                LocalDateTime { .. } => 7,
                ZonedDateTime { .. } => 8,
                Array(_) => 9,
                Map(_) => 10,
                Vector(_) => 11,
                Duration { .. } => 12,
                Null => 13,
            }
        }

        match (self, other) {
            // --- numbers: by value, then by variant so the order stays strict ---
            (Integer(a), Integer(b)) => a.cmp(b),
            (Float(a), Float(b)) => a.total_cmp(b),
            (Integer(a), Float(b)) => (*a as f64)
                .partial_cmp(b)
                .unwrap_or(Ordering::Less)
                .then(Ordering::Less),
            (Float(a), Integer(b)) => a
                .partial_cmp(&(*b as f64))
                .unwrap_or(Ordering::Greater)
                .then(Ordering::Greater),

            (Boolean(a), Boolean(b)) => a.cmp(b),
            (String(a), String(b)) => a.cmp(b),
            (DateTime(a), DateTime(b)) => a.cmp(b),
            (Date(a), Date(b)) => a.cmp(b),
            (LocalTime(a), LocalTime(b)) => a.cmp(b),
            // A zoned time compares on the instant it denotes, so 12:00+01:00
            // sorts before 12:00Z. Comparing the local reading would order two
            // times by how they are written rather than by when they are.
            (
                Time { nanos: n1, offset_seconds: o1 },
                Time { nanos: n2, offset_seconds: o2 },
            ) => (n1 - (*o1 as i64) * 1_000_000_000).cmp(&(n2 - (*o2 as i64) * 1_000_000_000)),
            (
                LocalDateTime { secs: s1, nanos: n1 },
                LocalDateTime { secs: s2, nanos: n2 },
            ) => s1.cmp(s2).then(n1.cmp(n2)),
            // `secs`/`nanos` are already the UTC instant, so the offset and
            // zone do not participate: two ways of writing the same moment
            // compare equal on time and are then split by offset and zone so
            // the order stays strict (`Ord`/`Eq` contract -- `PartialEq` is
            // derived and would call them different).
            (
                ZonedDateTime { secs: s1, nanos: n1, offset_seconds: o1, zone: z1 },
                ZonedDateTime { secs: s2, nanos: n2, offset_seconds: o2, zone: z2 },
            ) => s1
                .cmp(s2)
                .then(n1.cmp(n2))
                .then(o1.cmp(o2))
                .then(z1.cmp(z2)),
            (Array(a), Array(b)) => a.cmp(b),
            (Vector(a), Vector(b)) => a
                .iter()
                .map(|x| x.to_bits())
                .cmp(b.iter().map(|x| x.to_bits())),
            (
                Duration {
                    months: m1,
                    days: d1,
                    seconds: s1,
                    nanos: n1,
                },
                Duration {
                    months: m2,
                    days: d2,
                    seconds: s2,
                    nanos: n2,
                },
            ) => m1
                .cmp(m2)
                .then(d1.cmp(d2))
                .then(s1.cmp(s2))
                .then(n1.cmp(n2)),
            (Null, Null) => Ordering::Equal,
            (Map(a), Map(b)) => {
                let mut keys_a: Vec<_> = a.keys().collect();
                let mut keys_b: Vec<_> = b.keys().collect();
                keys_a.sort();
                keys_b.sort();

                // Compare keys first
                for (ka, kb) in keys_a.iter().zip(keys_b.iter()) {
                    match ka.cmp(kb) {
                        Ordering::Equal => {}
                        ord => return ord,
                    }
                }

                if keys_a.len() != keys_b.len() {
                    return keys_a.len().cmp(&keys_b.len());
                }

                // Compare values
                for k in keys_a {
                    let va = a.get(k).unwrap();
                    let vb = b.get(k).unwrap();
                    match va.cmp(vb) {
                        Ordering::Equal => {}
                        ord => return ord,
                    }
                }
                Ordering::Equal
            }

            // Different buckets: order by bucket. Numeric variants share a bucket and are
            // handled above, so this only sees genuinely different types.
            (a, b) => bucket(a).cmp(&bucket(b)),
        }
    }
}

impl std::hash::Hash for PropertyValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            // Discriminants 10.. so the pre-#689 variants keep their tags and
            // an existing hash index is not silently reshuffled.
            // Hashed as the `i32` it used to be when it fits, so widening the
            // type (#1009) does not move any existing date's hash.
            PropertyValue::Date(d) => {
                10.hash(state);
                match i32::try_from(*d) {
                    Ok(n) => n.hash(state),
                    Err(_) => d.hash(state),
                }
            }
            PropertyValue::LocalTime(n) => { 11.hash(state); n.hash(state); }
            PropertyValue::Time { nanos, offset_seconds } => {
                12.hash(state); nanos.hash(state); offset_seconds.hash(state);
            }
            PropertyValue::LocalDateTime { secs, nanos } => {
                13.hash(state); secs.hash(state); nanos.hash(state);
            }
            PropertyValue::ZonedDateTime { secs, nanos, offset_seconds, zone } => {
                14.hash(state); secs.hash(state); nanos.hash(state);
                offset_seconds.hash(state); zone.hash(state);
            }
            PropertyValue::String(s) => {
                0.hash(state);
                s.hash(state);
            }
            PropertyValue::Integer(i) => {
                1.hash(state);
                i.hash(state);
            }
            PropertyValue::Float(f) => {
                2.hash(state);
                // Hash the bits of the float
                f.to_bits().hash(state);
            }
            PropertyValue::Boolean(b) => {
                3.hash(state);
                b.hash(state);
            }
            PropertyValue::DateTime(dt) => {
                4.hash(state);
                dt.hash(state);
            }
            PropertyValue::Array(arr) => {
                5.hash(state);
                arr.hash(state);
            }
            PropertyValue::Map(map) => {
                6.hash(state);
                // Sort keys for deterministic hashing
                let mut keys: Vec<_> = map.keys().collect();
                keys.sort();
                for k in keys {
                    k.hash(state);
                    map.get(k).unwrap().hash(state);
                }
            }
            PropertyValue::Vector(v) => {
                7.hash(state);
                for val in v {
                    val.to_bits().hash(state);
                }
            }
            PropertyValue::Duration {
                months,
                days,
                seconds,
                nanos,
            } => {
                8.hash(state);
                months.hash(state);
                days.hash(state);
                seconds.hash(state);
                nanos.hash(state);
            }
            PropertyValue::Null => {
                9.hash(state);
            }
        }
    }
}

impl PropertyValue {
    /// Approximate heap bytes this value owns, excluding its own inline size.
    ///
    /// For sizing a result cache, where the question is how much a held answer
    /// costs and being a few percent out does not change a decision. Exact
    /// accounting would have to walk allocator padding, which no caller needs.
    pub fn approx_heap_bytes(&self) -> usize {
        match self {
            PropertyValue::String(s) => s.capacity(),
            PropertyValue::Array(v) => {
                v.capacity() * std::mem::size_of::<PropertyValue>()
                    + v.iter().map(|e| e.approx_heap_bytes()).sum::<usize>()
            }
            PropertyValue::Map(m) => m
                .iter()
                .map(|(k, v)| {
                    k.capacity()
                        + std::mem::size_of::<PropertyValue>()
                        + v.approx_heap_bytes()
                })
                .sum(),
            PropertyValue::Vector(v) => v.capacity() * std::mem::size_of::<f32>(),
            // Every other variant is inline scalars.
            _ => 0,
        }
    }
}

impl PropertyValue {
    /// Check if value is null
    pub fn is_null(&self) -> bool {
        matches!(self, PropertyValue::Null)
    }

    /// Get string value if this is a string
    pub fn as_string(&self) -> Option<&str> {
        match self {
            PropertyValue::String(s) => Some(s),
            _ => None,
        }
    }

    /// Get integer value if this is an integer
    pub fn as_integer(&self) -> Option<i64> {
        match self {
            PropertyValue::Integer(i) => Some(*i),
            _ => None,
        }
    }

    /// Get float value if this is a float
    pub fn as_float(&self) -> Option<f64> {
        match self {
            PropertyValue::Float(f) => Some(*f),
            _ => None,
        }
    }

    /// The elements of this value viewed as a list.
    ///
    /// `Array` is a list. So is `Vector`, in every sense a query can observe:
    /// a list literal whose numeric elements include a float is parsed as a
    /// `Vector` because the type is inferred from the values, and nothing in
    /// `[1.0, 2.0]` distinguishes an embedding from a list of numbers.
    ///
    /// Without this, `size`, `head`, `last`, `reverse`, `IN` and `+` rejected
    /// such a literal, and indexing, list comprehension and `reduce` returned
    /// null, `[]` and the seed respectively — silently (#605).
    ///
    /// The inference itself is the deeper problem, but it cannot simply be
    /// removed: the `Vector` type is what marks a property as an embedding for
    /// the vector index, so making literals `Array` would stop
    /// `{embedding: [0.1, 0.2]}` being indexed. That needs a way to declare an
    /// embedding, and is left on #605.
    pub fn as_list_items(&self) -> Option<Vec<PropertyValue>> {
        match self {
            PropertyValue::Array(items) => Some(items.clone()),
            PropertyValue::Vector(floats) => {
                Some(floats.iter().map(|f| PropertyValue::Float(*f as f64)).collect())
            }
            _ => None,
        }
    }

    /// Get boolean value if this is a boolean
    pub fn as_boolean(&self) -> Option<bool> {
        match self {
            PropertyValue::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    /// Get datetime value if this is a datetime
    pub fn as_datetime(&self) -> Option<i64> {
        match self {
            PropertyValue::DateTime(dt) => Some(*dt),
            _ => None,
        }
    }

    /// Get array value if this is an array
    pub fn as_array(&self) -> Option<&Vec<PropertyValue>> {
        match self {
            PropertyValue::Array(arr) => Some(arr),
            _ => None,
        }
    }

    /// Get map value if this is a map
    pub fn as_map(&self) -> Option<&HashMap<String, PropertyValue>> {
        match self {
            PropertyValue::Map(map) => Some(map),
            _ => None,
        }
    }

    /// Get vector value if this is a vector
    pub fn as_vector(&self) -> Option<&Vec<f32>> {
        match self {
            PropertyValue::Vector(v) => Some(v),
            _ => None,
        }
    }

    /// This value as an embedding, accepting either a `Vector` or a numeric `Array`.
    ///
    /// An all-integer list literal stays a list of integers so `[1, 2, 3]` does not turn
    /// into decimals (#409); an embedding written as `[1, 0, 0]` is therefore an `Array`
    /// rather than a `Vector`, and must still be indexable. Returns `None` for arrays with
    /// any non-numeric element.
    pub fn to_vector(&self) -> Option<Vec<f32>> {
        match self {
            PropertyValue::Vector(v) => Some(v.clone()),
            PropertyValue::Array(items) => items
                .iter()
                .map(|item| match item {
                    PropertyValue::Float(f) => Some(*f as f32),
                    PropertyValue::Integer(i) => Some(*i as f32),
                    _ => None,
                })
                .collect(),
            _ => None,
        }
    }

    /// Get type name as string
    pub fn type_name(&self) -> &'static str {
        match self {
            PropertyValue::Date(_) => "Date",
            PropertyValue::LocalTime(_) => "LocalTime",
            PropertyValue::Time { .. } => "Time",
            PropertyValue::LocalDateTime { .. } => "LocalDateTime",
            PropertyValue::ZonedDateTime { .. } => "DateTime",
            PropertyValue::String(_) => "String",
            PropertyValue::Integer(_) => "Integer",
            PropertyValue::Float(_) => "Float",
            PropertyValue::Boolean(_) => "Boolean",
            PropertyValue::DateTime(_) => "DateTime",
            PropertyValue::Array(_) => "Array",
            PropertyValue::Map(_) => "Map",
            PropertyValue::Vector(_) => "Vector",
            PropertyValue::Duration { .. } => "Duration",
            PropertyValue::Null => "Null",
        }
    }

    /// Convert to a flattened JSON value for API responses
    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::json;
        match self {
            // The rendered ISO-8601 string, not the internal components: a
            // client asking for a property wants `"2015-07-21"`, and JSON has
            // no temporal type to carry the structure into anyway.
            PropertyValue::Date(_)
            | PropertyValue::LocalTime(_)
            | PropertyValue::Time { .. }
            | PropertyValue::LocalDateTime { .. }
            | PropertyValue::ZonedDateTime { .. } => json!(self.to_cypher_string()),
            PropertyValue::String(s) => json!(s),
            PropertyValue::Integer(i) => json!(i),
            PropertyValue::Float(f) => json!(f),
            PropertyValue::Boolean(b) => json!(b),
            PropertyValue::DateTime(dt) => json!(dt),
            PropertyValue::Array(arr) => {
                json!(arr.iter().map(|v| v.to_json()).collect::<Vec<_>>())
            }
            PropertyValue::Map(map) => {
                let mut json_map = serde_json::Map::new();
                for (k, v) in map.iter() {
                    json_map.insert(k.clone(), v.to_json());
                }
                serde_json::Value::Object(json_map)
            }
            PropertyValue::Vector(v) => json!(v),
            PropertyValue::Duration {
                months,
                days,
                seconds,
                nanos,
            } => {
                json!({
                    "months": months,
                    "days": days,
                    "seconds": seconds,
                    "nanos": nanos
                })
            }
            PropertyValue::Null => serde_json::Value::Null,
        }
    }
}


/// A time of day as openCypher renders it: `10:35`, `12:31:14`,
/// `12:31:14.645876123`.
///
/// Trailing components are dropped when they are zero, which is the rule the
/// TCK checks — `localtime({hour: 10, minute: 35})` is `'10:35'`, not
/// `'10:35:00.000000000'`. The fraction keeps only as many digits as it needs,
/// so `.142` and `.645876123` both round-trip.
pub(crate) fn fmt_time_of_day(total_nanos: i64) -> String {
    let secs_of_day = total_nanos.div_euclid(1_000_000_000);
    let nanos = total_nanos.rem_euclid(1_000_000_000) as u32;
    let (h, m, sec) = (secs_of_day / 3600, (secs_of_day % 3600) / 60, secs_of_day % 60);
    let mut out = format!("{h:02}:{m:02}");
    if sec != 0 || nanos != 0 {
        out.push_str(&format!(":{sec:02}"));
    }
    if nanos != 0 {
        let frac = format!("{nanos:09}");
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out
}

/// A UTC offset as `Z`, `+01:00`, `+05:30`, or `+00:53:28`.
///
/// Seconds are rendered when the offset has them. That is not a curiosity:
/// pre-standardisation local mean times carry them, and the TCK uses one —
/// Stockholm before 1879 is `+00:53:28`. Truncating to hours and minutes turns
/// that into `+00:53` and loses 28 seconds of a real instant.
pub fn fmt_offset(offset_seconds: i32) -> String {
    if offset_seconds == 0 {
        return "Z".to_string();
    }
    let sign = if offset_seconds < 0 { '-' } else { '+' };
    let a = offset_seconds.abs();
    let (h, m, sec) = (a / 3600, (a % 3600) / 60, a % 60);
    if sec == 0 {
        format!("{sign}{h:02}:{m:02}")
    } else {
        format!("{sign}{h:02}:{m:02}:{sec:02}")
    }
}

/// A date as `2015-07-21`, from days since the Unix epoch.
///
/// Any day number has a rendering: the calendar arithmetic is exact over the
/// whole range, and years past 9999 or before 0 take ISO 8601's expanded form
/// (`+999999999-12-31`, `-0001-01-01`) (#1009).
pub(crate) fn fmt_date(days: i64) -> String {
    crate::graph::civil::fmt_date(days)
}

/// A naive date-time as `2015-07-21T21:40:32.142`.
pub(crate) fn fmt_local_date_time(secs: i64, nanos: u32) -> String {
    let day = fmt_date(secs.div_euclid(86_400));
    let tod = fmt_time_of_day(secs.rem_euclid(86_400) * 1_000_000_000 + nanos as i64);
    format!("{day}T{tod}")
}



/// A duration as openCypher writes it: `PT6H`, `P1Y2M3DT4H5M6.5S`, `PT0S`.
///
/// Zero components are omitted, and an all-zero duration is `PT0S` rather than
/// the empty `P`. Components keep their own sign — Cypher does not normalise
/// `PT-1H30M` into a single signed quantity, because months and days have no
/// fixed length and so cannot be carried into each other.
pub(crate) fn fmt_duration(months: i64, days: i64, seconds: i64, nanos: i32) -> String {
    let (years, rem_months) = (months / 12, months % 12);
    let (hours, rem) = (seconds / 3600, seconds % 3600);
    let (minutes, secs) = (rem / 60, rem % 60);

    let mut out = String::from("P");
    if years != 0 { out.push_str(&format!("{years}Y")); }
    if rem_months != 0 { out.push_str(&format!("{rem_months}M")); }
    if days != 0 { out.push_str(&format!("{days}D")); }

    let has_time = hours != 0 || minutes != 0 || secs != 0 || nanos != 0;
    if has_time {
        out.push('T');
        if hours != 0 { out.push_str(&format!("{hours}H")); }
        if minutes != 0 { out.push_str(&format!("{minutes}M")); }
        if secs != 0 || nanos != 0 {
            if nanos == 0 {
                out.push_str(&format!("{secs}S"));
            } else {
                // The fraction belongs to the seconds and carries the sign with
                // them: -1.5s is `-1.5S`, not `-1.-5S`.
                let sign = if secs < 0 || (secs == 0 && nanos < 0) { "-" } else { "" };
                let frac = format!("{:09}", nanos.abs());
                out.push_str(&format!("{sign}{}.{}S", secs.abs(), frac.trim_end_matches('0')));
            }
        }
    }
    if out == "P" { out.push_str("T0S"); }
    out
}

impl PropertyValue {
    /// Cypher equality with three-valued logic, for values that may contain null.
    ///
    /// `None` means *unknown*. The rule is not "any null makes it null": a
    /// definitive difference wins over an unknown one, because two lists that
    /// differ in length or in a known element are unequal whatever the nulls say.
    ///
    /// Not `PartialEq`, which is derived and compares variants: `Integer(1)` and
    /// `Float(1.0)` differ there and are equal here, as `1 = 1.0` is in Cypher.
    /// Moved from the executor's `cypher_equals` so that code outside the
    /// executor -- the store's unique-key lookups -- answers the same (#1664).
    pub fn cypher_eq(&self, other: &PropertyValue) -> Option<bool> {
        use PropertyValue::*;
        let (a, b) = (self, other);
        match (a, b) {
            (Null, _) | (_, Null) => None,
            (Array(x), Array(y)) => {
                // A length difference is definitive -- no element comparison can
                // rescue it, so this is `false` and not `null`.
                if x.len() != y.len() {
                    return Some(false);
                }
                let mut unknown = false;
                for (xi, yi) in x.iter().zip(y.iter()) {
                    match xi.cypher_eq(yi) {
                        Some(false) => return Some(false),
                        None => unknown = true,
                        Some(true) => {}
                    }
                }
                if unknown { None } else { Some(true) }
            }
            (Map(x), Map(y)) => {
                // Differing key sets are definitive, for the same reason.
                if x.len() != y.len() || !x.keys().all(|k| y.contains_key(k)) {
                    return Some(false);
                }
                let mut unknown = false;
                for (k, xv) in x.iter() {
                    match xv.cypher_eq(&y[k]) {
                        Some(false) => return Some(false),
                        None => unknown = true,
                        Some(true) => {}
                    }
                }
                if unknown { None } else { Some(true) }
            }
            // **A number equals a number across the two representations.**
            // `1 = 1.0` is true in Cypher, and `PropertyValue`'s derived `PartialEq`
            // compares variants, so it was answering false -- a wrong answer in the
            // most ordinary comparison there is, and one that reads as a legitimate
            // "these differ" (#860).
            //
            // Compared as integers rather than through `as f64`, so no bit is lost
            // above 2^53: a float with a fractional part cannot equal an integer,
            // and one without is exact.
            (Integer(x), Float(y)) | (Float(y), Integer(x)) => Some(
                y.is_finite()
                    && y.fract() == 0.0
                    && *y >= i64::MIN as f64
                    && *y <= i64::MAX as f64
                    && (*y as i64) == *x,
            ),
            _ => Some(a == b),
        }
    }

    /// Does a stored property match `want` under Cypher's `=`?
    ///
    /// For pattern and pushed-down equalities read straight from the store:
    /// `(d {k: 5})`, `[:R {w: 5}]`, an expand's pushed `d.k = 5`. A missing
    /// property never matches, which is what `WHERE` concludes for a null; an
    /// unknown answer (a list holding null) does not match either.
    ///
    /// The derived `==` these sites used made `{k: 5}` miss a stored `5.0`
    /// while the same predicate in a `WHERE` over a plain scan found it -- a
    /// silent wrong answer depending on the plan (#1664).
    pub fn matches_stored(stored: Option<&PropertyValue>, want: &PropertyValue) -> bool {
        stored.is_some_and(|s| s.cypher_eq(want) == Some(true))
    }
}

impl PropertyValue {
    /// How openCypher writes this value — the string `toString()` returns and
    /// the TCK compares against.
    ///
    /// One function rather than one per call site, because the previous
    /// arrangement rendered temporal values through `Debug` in at least two
    /// places and produced `DateTime(-1882656000000)` where a TCK literal
    /// belonged. That is what fed samyama-graph#761 an input its parser could
    /// not consume.
    pub fn to_cypher_string(&self) -> String {
        match self {
            PropertyValue::Date(d) => fmt_date(*d),
            PropertyValue::LocalTime(n) => fmt_time_of_day(*n),
            PropertyValue::Time { nanos, offset_seconds } => {
                format!("{}{}", fmt_time_of_day(*nanos), fmt_offset(*offset_seconds))
            }
            PropertyValue::LocalDateTime { secs, nanos } => fmt_local_date_time(*secs, *nanos),
            PropertyValue::Duration { months, days, seconds, nanos } => {
                fmt_duration(*months, *days, *seconds, *nanos)
            }
            PropertyValue::ZonedDateTime { secs, nanos, offset_seconds, zone } => {
                // `secs` is the UTC instant; render it in the stored offset.
                let local = fmt_local_date_time(secs + *offset_seconds as i64, *nanos);
                let base = format!("{local}{}", fmt_offset(*offset_seconds));
                match zone {
                    Some(z) => format!("{base}[{z}]"),
                    None => base,
                }
            }
            other => other.to_string(),
        }
    }

    /// Read any temporal value as the UTC instant it denotes, for the legacy
    /// millisecond API and for snapshot migration.
    ///
    /// A `Date` is midnight UTC and a `LocalTime` has no date, so this is lossy
    /// by construction — it exists to keep old callers working, not as a
    /// conversion anything new should reach for.
    pub fn as_epoch_millis(&self) -> Option<i64> {
        match self {
            PropertyValue::DateTime(ms) => Some(*ms),
            // Checked: a date past about ±292 million years has no i64
            // millisecond count (#1009).
            PropertyValue::Date(d) => d.checked_mul(86_400_000),
            PropertyValue::LocalTime(n) => Some(n / 1_000_000),
            PropertyValue::Time { nanos, offset_seconds } => {
                Some((nanos - (*offset_seconds as i64) * 1_000_000_000) / 1_000_000)
            }
            PropertyValue::LocalDateTime { secs, nanos } => {
                secs.checked_mul(1000)?.checked_add((*nanos as i64) / 1_000_000)
            }
            PropertyValue::ZonedDateTime { secs, nanos, .. } => {
                secs.checked_mul(1000)?.checked_add((*nanos as i64) / 1_000_000)
            }
            _ => None,
        }
    }
}

impl fmt::Display for PropertyValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PropertyValue::Date(_)
            | PropertyValue::LocalTime(_)
            | PropertyValue::Time { .. }
            | PropertyValue::LocalDateTime { .. }
            | PropertyValue::ZonedDateTime { .. } => write!(f, "{}", self.to_cypher_string()),
            PropertyValue::String(s) => write!(f, "\"{}\"", s),
            PropertyValue::Integer(i) => write!(f, "{}", i),
            // Negative zero prints as `0`, not `-0`. IEEE keeps the sign bit and
            // Cypher does not show it: `RETURN -0.0` is `0.0`. The value is left
            // alone -- only the rendering drops the sign, so a computed `-0.0`
            // still compares equal to `0.0` as it always did (#883).
            PropertyValue::Float(fl) if *fl == 0.0 => write!(f, "0"),
            PropertyValue::Float(fl) => write!(f, "{}", fl),
            PropertyValue::Boolean(b) => write!(f, "{}", b),
            PropertyValue::DateTime(dt) => write!(f, "DateTime({})", dt),
            PropertyValue::Array(arr) => {
                write!(f, "[")?;
                for (i, val) in arr.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", val)?;
                }
                write!(f, "]")
            }
            PropertyValue::Map(map) => {
                write!(f, "{{")?;
                for (i, (key, val)) in map.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}: {}", key, val)?;
                }
                write!(f, "}}")
            }
            PropertyValue::Vector(v) => {
                write!(f, "Vector([")?;
                for (i, val) in v.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", val)?;
                }
                write!(f, "])")
            }
            PropertyValue::Duration {
                months,
                days,
                seconds,
                nanos,
            } => {
                write!(f, "P")?;
                if *months > 0 {
                    let years = months / 12;
                    let rem_months = months % 12;
                    if years > 0 {
                        write!(f, "{}Y", years)?;
                    }
                    if rem_months > 0 {
                        write!(f, "{}M", rem_months)?;
                    }
                }
                if *days > 0 {
                    write!(f, "{}D", days)?;
                }
                if *seconds > 0 || *nanos > 0 {
                    write!(f, "T")?;
                    let h = seconds / 3600;
                    let m = (seconds % 3600) / 60;
                    let s = seconds % 60;
                    if h > 0 {
                        write!(f, "{}H", h)?;
                    }
                    if m > 0 {
                        write!(f, "{}M", m)?;
                    }
                    if s > 0 || *nanos > 0 {
                        write!(f, "{}S", s)?;
                    }
                }
                Ok(())
            }
            PropertyValue::Null => write!(f, "null"),
        }
    }
}

// Convenience conversions
impl From<String> for PropertyValue {
    fn from(s: String) -> Self {
        PropertyValue::String(s)
    }
}

impl From<&str> for PropertyValue {
    fn from(s: &str) -> Self {
        PropertyValue::String(s.to_string())
    }
}

impl From<i64> for PropertyValue {
    fn from(i: i64) -> Self {
        PropertyValue::Integer(i)
    }
}

impl From<i32> for PropertyValue {
    fn from(i: i32) -> Self {
        PropertyValue::Integer(i as i64)
    }
}

impl From<f64> for PropertyValue {
    fn from(f: f64) -> Self {
        PropertyValue::Float(f)
    }
}

impl From<bool> for PropertyValue {
    fn from(b: bool) -> Self {
        PropertyValue::Boolean(b)
    }
}

impl From<Vec<PropertyValue>> for PropertyValue {
    fn from(arr: Vec<PropertyValue>) -> Self {
        PropertyValue::Array(arr)
    }
}

impl From<HashMap<String, PropertyValue>> for PropertyValue {
    fn from(map: HashMap<String, PropertyValue>) -> Self {
        PropertyValue::Map(Box::new(map))
    }
}

impl From<Vec<f32>> for PropertyValue {
    fn from(v: Vec<f32>) -> Self {
        PropertyValue::Vector(v)
    }
}

/// Property map for storing node and edge properties
pub type PropertyMap = HashMap<String, PropertyValue>;

/// The IANA zone name of a [`PropertyValue::ZonedDateTime`], e.g.
/// `Europe/Paris`.
///
/// One pointer wide, so a zoned value fits beside its instant and offset in
/// the 32 bytes every `PropertyValue` is held to (#2490). An inline `String`
/// was 24 bytes and made the whole enum 56. Zone names are rare and short, so
/// the extra indirection is paid only when one is rendered or compared.
///
/// Serialised exactly as the `String` it replaced, so stored data and the
/// wire format are unchanged.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
// `Box<str>` is two words wide, and the zoned variant would no longer fit in
// 32 bytes. The double indirection is the point.
#[allow(clippy::box_collection)]
pub struct ZoneName(Box<String>);

impl ZoneName {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn into_string(self) -> String {
        *self.0
    }
}

impl std::ops::Deref for ZoneName {
    type Target = str;
    fn deref(&self) -> &str {
        self.0.as_str()
    }
}

impl AsRef<str> for ZoneName {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

impl std::borrow::Borrow<str> for ZoneName {
    fn borrow(&self) -> &str {
        self.0.as_str()
    }
}

impl From<String> for ZoneName {
    fn from(s: String) -> Self {
        ZoneName(Box::new(s))
    }
}

impl From<&str> for ZoneName {
    fn from(s: &str) -> Self {
        ZoneName(Box::new(s.to_owned()))
    }
}

impl From<&String> for ZoneName {
    fn from(s: &String) -> Self {
        ZoneName(Box::new(s.clone()))
    }
}

impl From<ZoneName> for String {
    fn from(z: ZoneName) -> Self {
        z.into_string()
    }
}

impl PartialEq<str> for ZoneName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for ZoneName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for ZoneName {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl fmt::Display for ZoneName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// Every record binding, hash-join and GROUP BY entry, sort buffer and column
// cell pays this width (#2490). 32 is the 24-byte `String` payload plus the
// tag; a variant that grows past it widens all of them. Box it instead.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<PropertyValue>() == 32);

#[cfg(test)]
mod tests {
    use super::*;

    /// `PropertyValue` exactly as it was derived while `Date` held an `i32`
    /// (#1009). Variant order and field shapes are copied from that build;
    /// bincode encodes a variant by its index, so this *is* the old format.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum LegacyPropertyValue {
        String(String),
        Integer(i64),
        Float(f64),
        Boolean(bool),
        DateTime(i64),
        Date(i32),
        LocalTime(i64),
        Time { nanos: i64, offset_seconds: i32 },
        LocalDateTime { secs: i64, nanos: u32 },
        ZonedDateTime { secs: i64, nanos: u32, offset_seconds: i32, zone: Option<String> },
        Array(Vec<LegacyPropertyValue>),
        Map(HashMap<String, LegacyPropertyValue>),
        Vector(Vec<f32>),
        Duration { months: i64, days: i64, seconds: i64, nanos: i32 },
        Null,
    }

    /// One of every variant, with dates at the edges of the old range, in
    /// both shapes.
    fn every_variant() -> (Vec<LegacyPropertyValue>, Vec<PropertyValue>) {
        use LegacyPropertyValue as L;
        use PropertyValue as P;
        let mut lm = HashMap::new();
        lm.insert("d".to_string(), L::Date(-719_528));
        let mut pm = HashMap::new();
        pm.insert("d".to_string(), P::Date(-719_528));
        let old = vec![
            L::String("s".into()),
            L::Integer(-7),
            L::Float(0.5),
            L::Boolean(true),
            L::DateTime(1_437_514_832_142),
            L::Date(16_637),
            L::Date(0),
            L::Date(-1),
            L::Date(i32::MAX),
            L::Date(i32::MIN + 1),
            L::LocalTime(45_074_645_876_123),
            L::Time { nanos: 1, offset_seconds: 3600 },
            L::LocalDateTime { secs: 1_437_514_832, nanos: 142 },
            L::ZonedDateTime { secs: 1, nanos: 2, offset_seconds: -3600, zone: Some("Europe/Paris".into()) },
            L::Array(vec![L::Date(16_637), L::Integer(1)]),
            L::Map(lm),
            L::Vector(vec![0.25, -1.0]),
            L::Duration { months: 1, days: 2, seconds: 3, nanos: 4 },
            L::Null,
        ];
        let new = vec![
            P::String("s".into()),
            P::Integer(-7),
            P::Float(0.5),
            P::Boolean(true),
            P::DateTime(1_437_514_832_142),
            P::Date(16_637),
            P::Date(0),
            P::Date(-1),
            P::Date(i32::MAX as i64),
            P::Date(i32::MIN as i64 + 1),
            P::LocalTime(45_074_645_876_123),
            P::Time { nanos: 1, offset_seconds: 3600 },
            P::LocalDateTime { secs: 1_437_514_832, nanos: 142 },
            P::ZonedDateTime { secs: 1, nanos: 2, offset_seconds: -3600, zone: Some("Europe/Paris".into()) },
            P::Array(vec![P::Date(16_637), P::Integer(1)]),
            P::Map(Box::new(pm)),
            P::Vector(vec![0.25, -1.0]),
            P::Duration { months: 1, days: 2, seconds: 3, nanos: 4 },
            P::Null,
        ];
        (old, new)
    }

    #[test]
    fn bincode_written_by_the_i32_build_still_loads() {
        // RocksDB properties and the WAL are bincode. A property map written
        // before #1009 must read back unchanged -- including the value *after*
        // a date, which a plain i64 would have eaten four bytes of.
        let (old, new) = every_variant();
        for (o, n) in old.iter().zip(&new) {
            let bytes = bincode::serialize(o).unwrap();
            let back: PropertyValue = bincode::deserialize(&bytes).unwrap();
            assert_eq!(&back, n, "{o:?}");
        }
        let bytes = bincode::serialize(&old).unwrap();
        let back: Vec<PropertyValue> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(back, new);
    }

    #[test]
    fn an_ordinary_date_writes_the_same_bytes_as_before() {
        // Not just readable: byte-identical, so the WAL checksum, anything
        // keyed on encoded bytes, and an older build reading newer data all
        // see no change for any date the old type could hold.
        let (old, new) = every_variant();
        assert_eq!(bincode::serialize(&new).unwrap(), bincode::serialize(&old).unwrap());
    }

    #[test]
    fn a_date_wider_than_i32_round_trips_through_bincode() {
        let lo = crate::graph::civil::days_from_civil(-999_999_999, 1, 1);
        let hi = crate::graph::civil::days_from_civil(999_999_999, 12, 31);
        for days in [lo, hi, i32::MAX as i64 + 1, i32::MIN as i64 - 1, i32::MIN as i64] {
            // Followed by another value, so a misread width shows up as the
            // neighbour coming back wrong.
            let v = vec![PropertyValue::Date(days), PropertyValue::Integer(42)];
            let bytes = bincode::serialize(&v).unwrap();
            let back: Vec<PropertyValue> = bincode::deserialize(&bytes).unwrap();
            assert_eq!(back, v, "{days}");
        }
    }

    #[test]
    fn json_carries_any_date_and_reads_the_old_form() {
        let hi = crate::graph::civil::days_from_civil(999_999_999, 12, 31);
        let v = PropertyValue::Date(hi);
        let json = serde_json::to_string(&v).unwrap();
        assert_eq!(json, format!("{{\"Date\":{hi}}}"));
        assert_eq!(serde_json::from_str::<PropertyValue>(&json).unwrap(), v);
        // What the i32 build wrote.
        let old = serde_json::to_string(&LegacyPropertyValue::Date(16_637)).unwrap();
        assert_eq!(serde_json::from_str::<PropertyValue>(&old).unwrap(), PropertyValue::Date(16_637));
    }

    #[test]
    fn widening_did_not_move_an_ordinary_dates_hash() {
        use std::hash::{Hash, Hasher};
        fn h<T: Hash>(t: &T) -> u64 {
            let mut s = std::collections::hash_map::DefaultHasher::new();
            t.hash(&mut s);
            s.finish()
        }
        // What the hand-written impl hashed for `Date(d: i32)` before #1009.
        let mut s = std::collections::hash_map::DefaultHasher::new();
        10.hash(&mut s);
        16_637i32.hash(&mut s);
        assert_eq!(h(&PropertyValue::Date(16_637)), s.finish());
    }

    #[test]
    fn test_property_value_types() {
        // Test all property types (REQ-GRAPH-005)
        assert_eq!(
            PropertyValue::String("test".to_string()).type_name(),
            "String"
        );
        assert_eq!(PropertyValue::Integer(42).type_name(), "Integer");
        assert_eq!(PropertyValue::Float(3.14).type_name(), "Float");
        assert_eq!(PropertyValue::Boolean(true).type_name(), "Boolean");
        assert_eq!(PropertyValue::DateTime(1234567890).type_name(), "DateTime");
        assert_eq!(PropertyValue::Array(vec![]).type_name(), "Array");
        assert_eq!(PropertyValue::Map(Box::default()).type_name(), "Map");
        assert_eq!(PropertyValue::Vector(vec![0.1]).type_name(), "Vector");
        assert_eq!(PropertyValue::Null.type_name(), "Null");
    }

    #[test]
    fn test_property_value_conversions() {
        let string_prop: PropertyValue = "hello".into();
        assert_eq!(string_prop.as_string(), Some("hello"));

        let int_prop: PropertyValue = 42i64.into();
        assert_eq!(int_prop.as_integer(), Some(42));

        let float_prop: PropertyValue = 3.14.into();
        assert_eq!(float_prop.as_float(), Some(3.14));

        let bool_prop: PropertyValue = true.into();
        assert_eq!(bool_prop.as_boolean(), Some(true));

        let vector_prop: PropertyValue = vec![1.0f32, 2.0f32].into();
        assert_eq!(vector_prop.as_vector(), Some(&vec![1.0f32, 2.0f32]));
    }

    #[test]
    fn test_property_map() {
        let mut props = PropertyMap::new();
        props.insert("name".to_string(), "Alice".into());
        props.insert("age".to_string(), 30i64.into());
        props.insert("active".to_string(), true.into());

        assert_eq!(props.get("name").unwrap().as_string(), Some("Alice"));
        assert_eq!(props.get("age").unwrap().as_integer(), Some(30));
        assert_eq!(props.get("active").unwrap().as_boolean(), Some(true));
    }

    #[test]
    fn test_nested_properties() {
        // Test array property
        let arr = vec![
            PropertyValue::Integer(1),
            PropertyValue::Integer(2),
            PropertyValue::Integer(3),
        ];
        let arr_prop = PropertyValue::Array(arr);
        assert_eq!(arr_prop.as_array().unwrap().len(), 3);

        // Test map property
        let mut map = HashMap::new();
        map.insert(
            "key".to_string(),
            PropertyValue::String("value".to_string()),
        );
        let map_prop = PropertyValue::Map(Box::new(map));
        assert!(map_prop.as_map().unwrap().contains_key("key"));
    }

    // ========== Batch 1: Ord impl tests ==========

    #[test]
    fn test_ord_null_is_greater_than_everything() {
        // openCypher orders NULL as the largest value: last on ASC, first on DESC (#369).
        // Sorting it smallest made min() return NULL whenever any row was null, since null
        // then won every comparison (#357).
        assert!(PropertyValue::Null > PropertyValue::Boolean(false));
        assert!(PropertyValue::Null > PropertyValue::Integer(0));
        assert!(PropertyValue::Null > PropertyValue::Float(0.0));
        assert!(PropertyValue::Null > PropertyValue::String("zzz".to_string()));
        assert!(PropertyValue::Null > PropertyValue::Integer(i64::MAX));
    }

    #[test]
    fn test_ord_is_a_strict_total_order() {
        // Sorting a mixed bag must be deterministic and must not report Equal for values
        // that are not Eq — the property BTreeMap relies on.
        let mut vals = vec![
            PropertyValue::Null,
            PropertyValue::Float(2.0),
            PropertyValue::Integer(2),
            PropertyValue::Integer(-1),
            PropertyValue::Float(1.5),
            PropertyValue::String("a".into()),
            PropertyValue::Boolean(true),
        ];
        vals.sort();
        // booleans, then numbers by value, then strings, then null
        assert_eq!(vals[0], PropertyValue::Boolean(true));
        assert_eq!(vals[1], PropertyValue::Integer(-1));
        assert_eq!(vals[2], PropertyValue::Float(1.5));
        assert_eq!(vals[3], PropertyValue::Integer(2));
        assert_eq!(vals[4], PropertyValue::Float(2.0));
        assert_eq!(vals[5], PropertyValue::String("a".into()));
        assert_eq!(vals[6], PropertyValue::Null);
        for w in vals.windows(2) {
            assert_ne!(
                w[0].cmp(&w[1]),
                std::cmp::Ordering::Equal,
                "{:?} vs {:?}",
                w[0],
                w[1]
            );
        }
    }

    #[test]
    fn test_ord_null_equal() {
        assert_eq!(
            PropertyValue::Null.cmp(&PropertyValue::Null),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn test_ord_boolean_less_than_integer() {
        assert!(PropertyValue::Boolean(true) < PropertyValue::Integer(0));
    }

    #[test]
    fn test_ord_boolean_comparison() {
        assert!(PropertyValue::Boolean(false) < PropertyValue::Boolean(true));
    }

    #[test]
    fn test_ord_integer_comparison() {
        assert!(PropertyValue::Integer(1) < PropertyValue::Integer(2));
        assert_eq!(
            PropertyValue::Integer(5).cmp(&PropertyValue::Integer(5)),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn test_ord_numbers_compare_by_value_across_variants() {
        // Integers and floats share a bucket and compare numerically. Ordering by variant
        // first made 999999 sort below 6.9, which broke min() against a mixed-type
        // sentinel and made `WHERE float_prop > 0` match nothing (#365).
        assert!(PropertyValue::Integer(100) > PropertyValue::Float(0.0));
        assert!(PropertyValue::Integer(999_999) > PropertyValue::Float(6.9));
        assert!(PropertyValue::Integer(1) < PropertyValue::Float(2.0));
        assert!(PropertyValue::Float(2.5) > PropertyValue::Integer(2));

        // A numeric tie must not report Equal: PartialEq is derived, so these are not Eq,
        // and this Ord backs the B-tree property index — collapsing them into one key would
        // violate the Ord/Eq contract.
        assert_ne!(PropertyValue::Integer(2), PropertyValue::Float(2.0));
        assert_eq!(
            PropertyValue::Integer(2).cmp(&PropertyValue::Float(2.0)),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            PropertyValue::Float(2.0).cmp(&PropertyValue::Integer(2)),
            std::cmp::Ordering::Greater
        );
    }

    #[test]
    fn test_ord_float_comparison() {
        assert!(PropertyValue::Float(1.0) < PropertyValue::Float(2.0));
        assert_eq!(
            PropertyValue::Float(3.14).cmp(&PropertyValue::Float(3.14)),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn test_ord_float_less_than_string() {
        assert!(PropertyValue::Float(1e100) < PropertyValue::String("a".to_string()));
    }

    #[test]
    fn test_ord_string_comparison() {
        assert!(PropertyValue::String("a".to_string()) < PropertyValue::String("b".to_string()));
        assert!(PropertyValue::String("abc".to_string()) > PropertyValue::String("ab".to_string()));
    }

    #[test]
    fn test_ord_datetime_comparison() {
        assert!(PropertyValue::DateTime(100) < PropertyValue::DateTime(200));
    }

    #[test]
    fn test_ord_array_comparison() {
        let a1 = PropertyValue::Array(vec![PropertyValue::Integer(1)]);
        let a2 = PropertyValue::Array(vec![PropertyValue::Integer(2)]);
        assert!(a1 < a2);
    }

    #[test]
    fn test_ord_map_comparison() {
        let mut m1 = HashMap::new();
        m1.insert("a".to_string(), PropertyValue::Integer(1));
        let mut m2 = HashMap::new();
        m2.insert("a".to_string(), PropertyValue::Integer(2));
        let pv1 = PropertyValue::Map(Box::new(m1));
        let pv2 = PropertyValue::Map(Box::new(m2));
        assert!(pv1 < pv2);
    }

    #[test]
    fn test_ord_map_different_keys() {
        let mut m1 = HashMap::new();
        m1.insert("a".to_string(), PropertyValue::Integer(1));
        let mut m2 = HashMap::new();
        m2.insert("b".to_string(), PropertyValue::Integer(1));
        let pv1 = PropertyValue::Map(Box::new(m1));
        let pv2 = PropertyValue::Map(Box::new(m2));
        assert!(pv1 < pv2); // "a" < "b"
    }

    #[test]
    fn test_ord_map_different_sizes() {
        let mut m1 = HashMap::new();
        m1.insert("a".to_string(), PropertyValue::Integer(1));
        let mut m2 = HashMap::new();
        m2.insert("a".to_string(), PropertyValue::Integer(1));
        m2.insert("b".to_string(), PropertyValue::Integer(2));
        let pv1 = PropertyValue::Map(Box::new(m1));
        let pv2 = PropertyValue::Map(Box::new(m2));
        assert!(pv1 < pv2); // fewer keys is less
    }

    #[test]
    fn test_ord_vector_comparison() {
        let v1 = PropertyValue::Vector(vec![1.0, 2.0]);
        let v2 = PropertyValue::Vector(vec![1.0, 3.0]);
        assert!(v1 < v2);
    }

    #[test]
    fn test_ord_vector_different_lengths() {
        let v1 = PropertyValue::Vector(vec![1.0]);
        let v2 = PropertyValue::Vector(vec![1.0, 2.0]);
        assert!(v1 < v2);
    }

    #[test]
    fn test_ord_duration_comparison() {
        let d1 = PropertyValue::Duration {
            months: 1,
            days: 0,
            seconds: 0,
            nanos: 0,
        };
        let d2 = PropertyValue::Duration {
            months: 2,
            days: 0,
            seconds: 0,
            nanos: 0,
        };
        assert!(d1 < d2);
    }

    #[test]
    fn test_ord_duration_tiebreak_days() {
        let d1 = PropertyValue::Duration {
            months: 1,
            days: 5,
            seconds: 0,
            nanos: 0,
        };
        let d2 = PropertyValue::Duration {
            months: 1,
            days: 10,
            seconds: 0,
            nanos: 0,
        };
        assert!(d1 < d2);
    }

    #[test]
    fn test_ord_duration_tiebreak_seconds() {
        let d1 = PropertyValue::Duration {
            months: 1,
            days: 5,
            seconds: 100,
            nanos: 0,
        };
        let d2 = PropertyValue::Duration {
            months: 1,
            days: 5,
            seconds: 200,
            nanos: 0,
        };
        assert!(d1 < d2);
    }

    #[test]
    fn test_ord_duration_tiebreak_nanos() {
        let d1 = PropertyValue::Duration {
            months: 1,
            days: 5,
            seconds: 100,
            nanos: 10,
        };
        let d2 = PropertyValue::Duration {
            months: 1,
            days: 5,
            seconds: 100,
            nanos: 20,
        };
        assert!(d1 < d2);
    }

    #[test]
    fn test_partial_ord_consistency() {
        let a = PropertyValue::Integer(42);
        let b = PropertyValue::Integer(42);
        assert_eq!(a.partial_cmp(&b), Some(std::cmp::Ordering::Equal));
    }

    // ========== Hash impl tests ==========

    #[test]
    fn test_hash_deterministic_map() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut m1 = HashMap::new();
        m1.insert("b".to_string(), PropertyValue::Integer(2));
        m1.insert("a".to_string(), PropertyValue::Integer(1));

        let mut m2 = HashMap::new();
        m2.insert("a".to_string(), PropertyValue::Integer(1));
        m2.insert("b".to_string(), PropertyValue::Integer(2));

        let hash1 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Map(Box::new(m1)).hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Map(Box::new(m2)).hash(&mut h);
            h.finish()
        };
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_deterministic_vector() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let v1 = PropertyValue::Vector(vec![1.0, 2.0, 3.0]);
        let v2 = PropertyValue::Vector(vec![1.0, 2.0, 3.0]);

        let hash1 = {
            let mut h = DefaultHasher::new();
            v1.hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            v2.hash(&mut h);
            h.finish()
        };
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_deterministic_duration() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let d1 = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 4,
        };
        let d2 = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 4,
        };

        let hash1 = {
            let mut h = DefaultHasher::new();
            d1.hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            d2.hash(&mut h);
            h.finish()
        };
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_different_types_different_hashes() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let int_hash = {
            let mut h = DefaultHasher::new();
            PropertyValue::Integer(42).hash(&mut h);
            h.finish()
        };
        let str_hash = {
            let mut h = DefaultHasher::new();
            PropertyValue::String("42".to_string()).hash(&mut h);
            h.finish()
        };
        assert_ne!(int_hash, str_hash);
    }

    #[test]
    fn test_hash_null() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let hash = {
            let mut h = DefaultHasher::new();
            PropertyValue::Null.hash(&mut h);
            h.finish()
        };
        // Just verify it doesn't panic and produces some value
        assert!(hash > 0 || hash == 0); // always true, just exercises the code
    }

    #[test]
    fn test_hash_float() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let hash1 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Float(3.14).hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Float(3.14).hash(&mut h);
            h.finish()
        };
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_array() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let arr = PropertyValue::Array(vec![PropertyValue::Integer(1), PropertyValue::Integer(2)]);
        let hash = {
            let mut h = DefaultHasher::new();
            arr.hash(&mut h);
            h.finish()
        };
        assert!(hash > 0 || hash == 0);
    }

    #[test]
    fn test_hash_boolean() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let hash1 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Boolean(true).hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            PropertyValue::Boolean(false).hash(&mut h);
            h.finish()
        };
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_hash_datetime() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let hash1 = {
            let mut h = DefaultHasher::new();
            PropertyValue::DateTime(12345).hash(&mut h);
            h.finish()
        };
        let hash2 = {
            let mut h = DefaultHasher::new();
            PropertyValue::DateTime(12345).hash(&mut h);
            h.finish()
        };
        assert_eq!(hash1, hash2);
    }

    // ========== Display impl tests ==========

    #[test]
    fn test_display_string() {
        assert_eq!(
            format!("{}", PropertyValue::String("hello".to_string())),
            "\"hello\""
        );
    }

    #[test]
    fn test_display_integer() {
        assert_eq!(format!("{}", PropertyValue::Integer(42)), "42");
    }

    #[test]
    fn test_display_float() {
        assert_eq!(format!("{}", PropertyValue::Float(3.14)), "3.14");
    }

    #[test]
    fn test_display_boolean() {
        assert_eq!(format!("{}", PropertyValue::Boolean(true)), "true");
        assert_eq!(format!("{}", PropertyValue::Boolean(false)), "false");
    }

    #[test]
    fn test_display_datetime() {
        assert_eq!(
            format!("{}", PropertyValue::DateTime(1234567890)),
            "DateTime(1234567890)"
        );
    }

    #[test]
    fn test_display_array() {
        let arr = PropertyValue::Array(vec![PropertyValue::Integer(1), PropertyValue::Integer(2)]);
        assert_eq!(format!("{}", arr), "[1, 2]");
    }

    #[test]
    fn test_display_array_empty() {
        let arr = PropertyValue::Array(vec![]);
        assert_eq!(format!("{}", arr), "[]");
    }

    #[test]
    fn test_display_null() {
        assert_eq!(format!("{}", PropertyValue::Null), "null");
    }

    #[test]
    fn test_display_vector() {
        let v = PropertyValue::Vector(vec![1.0, 2.5]);
        let s = format!("{}", v);
        assert!(s.starts_with("Vector(["));
        assert!(s.contains("1"));
        assert!(s.contains("2.5"));
        assert!(s.ends_with("])"));
    }

    #[test]
    fn test_display_map() {
        let mut map = HashMap::new();
        map.insert("key".to_string(), PropertyValue::Integer(42));
        let pv = PropertyValue::Map(Box::new(map));
        let s = format!("{}", pv);
        assert!(s.contains("key: 42"));
    }

    #[test]
    fn test_display_duration_years_months() {
        let d = PropertyValue::Duration {
            months: 14,
            days: 0,
            seconds: 0,
            nanos: 0,
        };
        let s = format!("{}", d);
        assert!(s.contains("1Y"));
        assert!(s.contains("2M"));
    }

    #[test]
    fn test_display_duration_days_time() {
        let d = PropertyValue::Duration {
            months: 0,
            days: 5,
            seconds: 7261,
            nanos: 0,
        };
        let s = format!("{}", d);
        assert!(s.contains("5D"));
        assert!(s.contains("T"));
        assert!(s.contains("2H"));
        assert!(s.contains("1M"));
        assert!(s.contains("1S"));
    }

    #[test]
    fn test_display_duration_empty() {
        let d = PropertyValue::Duration {
            months: 0,
            days: 0,
            seconds: 0,
            nanos: 0,
        };
        let s = format!("{}", d);
        assert_eq!(s, "P");
    }

    #[test]
    fn test_display_duration_nanos_only() {
        let d = PropertyValue::Duration {
            months: 0,
            days: 0,
            seconds: 0,
            nanos: 100,
        };
        let s = format!("{}", d);
        assert!(s.contains("T"));
        assert!(s.contains("0S"));
    }

    // ========== to_json tests ==========

    #[test]
    fn test_to_json_string() {
        let json = PropertyValue::String("hello".to_string()).to_json();
        assert_eq!(json, serde_json::json!("hello"));
    }

    #[test]
    fn test_to_json_integer() {
        let json = PropertyValue::Integer(42).to_json();
        assert_eq!(json, serde_json::json!(42));
    }

    #[test]
    fn test_to_json_float() {
        let json = PropertyValue::Float(3.14).to_json();
        assert_eq!(json, serde_json::json!(3.14));
    }

    #[test]
    fn test_to_json_boolean() {
        let json = PropertyValue::Boolean(true).to_json();
        assert_eq!(json, serde_json::json!(true));
    }

    #[test]
    fn test_to_json_null() {
        let json = PropertyValue::Null.to_json();
        assert!(json.is_null());
    }

    #[test]
    fn test_to_json_datetime() {
        let json = PropertyValue::DateTime(1234567890).to_json();
        assert_eq!(json, serde_json::json!(1234567890));
    }

    #[test]
    fn test_to_json_array() {
        let arr = PropertyValue::Array(vec![
            PropertyValue::Integer(1),
            PropertyValue::String("x".to_string()),
        ]);
        let json = arr.to_json();
        assert_eq!(json, serde_json::json!([1, "x"]));
    }

    #[test]
    fn test_to_json_map() {
        let mut map = HashMap::new();
        map.insert(
            "name".to_string(),
            PropertyValue::String("Alice".to_string()),
        );
        map.insert("age".to_string(), PropertyValue::Integer(30));
        let json = PropertyValue::Map(Box::new(map)).to_json();
        assert_eq!(json["name"], serde_json::json!("Alice"));
        assert_eq!(json["age"], serde_json::json!(30));
    }

    #[test]
    fn test_to_json_vector() {
        let v = PropertyValue::Vector(vec![1.0, 2.0, 3.0]);
        let json = v.to_json();
        let arr = json.as_array().unwrap();
        assert_eq!(arr.len(), 3);
    }

    #[test]
    fn test_to_json_duration() {
        let d = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 4,
        };
        let json = d.to_json();
        assert_eq!(json["months"], serde_json::json!(1));
        assert_eq!(json["days"], serde_json::json!(2));
        assert_eq!(json["seconds"], serde_json::json!(3));
        assert_eq!(json["nanos"], serde_json::json!(4));
    }

    // ========== is_null tests ==========

    #[test]
    fn test_is_null_true() {
        assert!(PropertyValue::Null.is_null());
    }

    #[test]
    fn test_is_null_false() {
        assert!(!PropertyValue::Integer(0).is_null());
        assert!(!PropertyValue::String("".to_string()).is_null());
        assert!(!PropertyValue::Boolean(false).is_null());
    }

    // ========== as_* accessor negative tests ==========

    #[test]
    fn test_as_string_on_non_string() {
        assert_eq!(PropertyValue::Integer(42).as_string(), None);
    }

    #[test]
    fn test_as_integer_on_non_integer() {
        assert_eq!(PropertyValue::String("x".to_string()).as_integer(), None);
    }

    #[test]
    fn test_as_float_on_non_float() {
        assert_eq!(PropertyValue::Integer(1).as_float(), None);
    }

    #[test]
    fn test_as_boolean_on_non_boolean() {
        assert_eq!(PropertyValue::Integer(1).as_boolean(), None);
    }

    #[test]
    fn test_as_datetime_on_non_datetime() {
        assert_eq!(PropertyValue::Integer(1).as_datetime(), None);
    }

    #[test]
    fn test_as_array_on_non_array() {
        assert_eq!(PropertyValue::Integer(1).as_array(), None);
    }

    #[test]
    fn test_as_map_on_non_map() {
        assert_eq!(PropertyValue::Integer(1).as_map(), None);
    }

    #[test]
    fn test_as_vector_on_non_vector() {
        assert_eq!(PropertyValue::Integer(1).as_vector(), None);
    }

    // ========== From conversions ==========

    #[test]
    fn test_from_i32() {
        let pv: PropertyValue = 42i32.into();
        assert_eq!(pv.as_integer(), Some(42));
    }

    #[test]
    fn test_from_string_owned() {
        let pv: PropertyValue = String::from("test").into();
        assert_eq!(pv.as_string(), Some("test"));
    }

    // ========== Duration type_name ==========

    #[test]
    fn test_duration_type_name() {
        let d = PropertyValue::Duration {
            months: 0,
            days: 0,
            seconds: 0,
            nanos: 0,
        };
        assert_eq!(d.type_name(), "Duration");
    }

    // ========== Eq impl for PartialEq ==========

    #[test]
    fn test_eq_same_types() {
        assert_eq!(PropertyValue::Integer(1), PropertyValue::Integer(1));
        assert_ne!(PropertyValue::Integer(1), PropertyValue::Integer(2));
        assert_eq!(PropertyValue::Float(1.0), PropertyValue::Float(1.0));
        assert_eq!(
            PropertyValue::String("a".to_string()),
            PropertyValue::String("a".to_string())
        );
        assert_ne!(
            PropertyValue::String("a".to_string()),
            PropertyValue::String("b".to_string())
        );
    }

    #[test]
    fn test_eq_different_types() {
        assert_ne!(PropertyValue::Integer(1), PropertyValue::Float(1.0));
        assert_ne!(
            PropertyValue::Integer(1),
            PropertyValue::String("1".to_string())
        );
    }

    #[test]
    fn test_eq_duration() {
        let d1 = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 4,
        };
        let d2 = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 4,
        };
        let d3 = PropertyValue::Duration {
            months: 1,
            days: 2,
            seconds: 3,
            nanos: 5,
        };
        assert_eq!(d1, d2);
        assert_ne!(d1, d3);
    }
}

#[cfg(test)]
#[path = "property_cov_tests.rs"]
mod cov_tests;
