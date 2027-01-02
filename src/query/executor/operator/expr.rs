//! Scalar expression evaluation: operators, comparison and ordering, `EXISTS`
//! subqueries, comprehensions, `IN`, temporal helpers and points.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// Build a `Duration` with `nanos` carried into `seconds`.
///
/// `nanos` is a sub-second remainder in `0..1_000_000_000`, and every producer
/// of a `Duration` has to leave it that way. `duration()` already does -- it
/// combines seconds and nanos into one i128 total before splitting (#814) --
/// but duration *arithmetic* added the fields straight across, so adding a
/// duration to itself gave `nanos: 1000000006` and rendered as
/// `P25Y10M58DT67H56M26.1000000006S` where openCypher says
/// `...M27.000000006S`: one second short, with the missing second sitting
/// unrendered inside the nanoseconds field (#1001).
///
/// Months and days are *not* carried into each other or into seconds. Cypher
/// keeps the three groups separate on purpose -- a month is not 30 days and a
/// day is not always 86,400 seconds across a DST boundary -- so normalising
/// them would change answers rather than tidy them.
///
/// `i128` for the same reason `duration()` uses it: the nanosecond product
/// overflows `i64` past roughly 292 years.
pub(super) fn normalized_duration(months: i64, days: i64, seconds: i128, nanos: i128) -> PropertyValue {
    let total = seconds * 1_000_000_000 + nanos;
    // Truncating division, exactly as `duration()` does -- **not** floor
    // division. The two differ only for a negative total, and the difference
    // is not academic: flooring gives `{seconds: -1, nanos: 999_999_999}`,
    // which is the same instant but which the renderer, reading the sign off
    // each field, prints as `PT-1.999999999S` instead of `PT-0.000000001S`.
    // The representation carries the sign in `nanos`, and a normaliser that
    // does not follow that convention produces a correct value that renders
    // wrong.
    PropertyValue::Duration {
        months,
        days,
        seconds: (total / 1_000_000_000) as i64,
        nanos: (total % 1_000_000_000) as i32,
    }
}


/// Shared binary operator evaluation used by Project, Aggregate, and Sort operators
/// A 64-bit integer result that does not fit (Neo4j's 22003, "numeric value
/// out of range"). Wrapping arithmetic answered `9223372036854775807 + 1` with
/// `-9223372036854775808` in a release build and panicked in a debug one.
pub(super) fn int_out_of_range(l: i64, op: &str, r: i64) -> ExecutionError {
    ExecutionError::RuntimeError(format!("numeric value out of range: {l} {op} {r}"))
}

/// A float as Neo4j writes it, which is Java's `Double.toString` (#1241):
/// `1.0` keeps its `.0`, magnitudes from 10^-3 up to 10^7 are plain decimal,
/// and anything else is `d.dddE<n>` (`1.0E20`, `1.0E-4`). The digits are the
/// shortest that round-trip, as in both Rust and current Java. `toString()` and
/// `'a' + 1.5` both write floats through here.
pub(crate) fn java_double_string(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity".to_string() } else { "-Infinity".to_string() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".to_string() } else { "0.0".to_string() };
    }
    let a = f.abs();
    if (1e-3..1e7).contains(&a) {
        let s = f.to_string();
        if s.contains('.') { s } else { format!("{s}.0") }
    } else {
        let s = format!("{f:e}");
        let (mantissa, exp) = s.split_once('e').expect("`{:e}` always has an exponent");
        let mantissa = if mantissa.contains('.') { mantissa.to_string() } else { format!("{mantissa}.0") };
        format!("{mantissa}E{exp}")
    }
}

pub(in crate::query::executor) fn eval_binary_op(op: &BinaryOp, left: Value, right: Value) -> ExecutionResult<Value> {
    // Identity comparison for the three entity kinds (Cypher: n1 = n2, r1 = r2,
    // p1 = p2).
    //
    // Only *nodes* were handled, so `r = r` on a relationship and `p1 = p2` on
    // two paths raised "Binary op requires property values" -- an error from
    // the most ordinary comparison there is, and the reason `WITH a MATCH ...
    // WHERE a = b` could not be written at all (#860).
    if matches!(op, BinaryOp::Eq | BinaryOp::Ne) {
        let same = match (&left, &right) {
            (Value::NodeRef(a) | Value::Node(a, _), Value::NodeRef(b) | Value::Node(b, _)) => {
                Some(a == b)
            }
            (
                Value::EdgeRef(a, ..) | Value::Edge(a, _),
                Value::EdgeRef(b, ..) | Value::Edge(b, _),
            ) => Some(a == b),
            // Paths are equal when they visit the same nodes and traverse the
            // same relationships in the same order. The TCK's scenario is a
            // self-loop, where a path and its reverse have the identical node
            // sequence -- so structural equality is what it asks for, and a
            // direction-insensitive rule would be inventing something it does
            // not test.
            (
                Value::Path { nodes: n1, edges: e1 },
                Value::Path { nodes: n2, edges: e2 },
            ) => Some(n1 == n2 && e1 == e2),
            // An entity is never equal to a non-entity, and that is `false`
            // rather than an error or a null: the two are comparable, they
            // simply differ.
            (Value::NodeRef(_) | Value::Node(..) | Value::EdgeRef(..) | Value::Edge(..)
                | Value::Path { .. }, other)
            | (other, Value::NodeRef(_) | Value::Node(..) | Value::EdgeRef(..) | Value::Edge(..)
                | Value::Path { .. })
                if !matches!(other, Value::Property(PropertyValue::Null) | Value::Null) =>
            {
                Some(false)
            }
            // ...and an entity against null is null, like any comparison with
            // null. It fell through to the narrowing below and raised a
            // TypeError instead (#1565).
            (Value::NodeRef(_) | Value::Node(..) | Value::EdgeRef(..) | Value::Edge(..)
                | Value::Path { .. }, _)
            | (_, Value::NodeRef(_) | Value::Node(..) | Value::EdgeRef(..) | Value::Edge(..)
                | Value::Path { .. }) => {
                return Ok(Value::Property(PropertyValue::Null));
            }
            // A list that holds an entity cannot be narrowed to a property
            // list, so it is compared element by element, with the same
            // three-valued rule as `cypher_equals`: a pair that differs makes
            // the lists differ, otherwise a null pair makes the answer null.
            (Value::List(a), Value::List(_) | Value::Property(PropertyValue::Array(_)))
            | (Value::Property(PropertyValue::Array(_)), Value::List(a))
                if a.iter().any(|v| !matches!(v, Value::Property(_) | Value::Null)) =>
            {
                let items = |v: &Value| -> Vec<Value> {
                    match v {
                        Value::List(items) => items.clone(),
                        Value::Property(PropertyValue::Array(items)) => {
                            items.iter().cloned().map(Value::Property).collect()
                        }
                        _ => unreachable!("matched as a list above"),
                    }
                };
                let (l, r) = (items(&left), items(&right));
                if l.len() != r.len() {
                    Some(false)
                } else {
                    let mut unknown = false;
                    let mut differ = false;
                    for (x, y) in l.into_iter().zip(r) {
                        match eval_binary_op(&BinaryOp::Eq, x, y)? {
                            Value::Property(PropertyValue::Boolean(false)) => {
                                differ = true;
                                break;
                            }
                            Value::Property(PropertyValue::Boolean(true)) => {}
                            _ => unknown = true,
                        }
                    }
                    if differ {
                        Some(false)
                    } else if unknown {
                        return Ok(Value::Property(PropertyValue::Null));
                    } else {
                        Some(true)
                    }
                }
            }
            _ => None,
        };
        if let Some(eq) = same {
            return Ok(Value::Property(PropertyValue::Boolean(
                if matches!(op, BinaryOp::Eq) { eq } else { !eq }
            )));
        }
    }

    // Ordering an entity against anything is **null**, not an error.
    //
    // Cypher's rule is that comparing across types yields null except between
    // numbers, and a node, relationship or path is just another type that does
    // not order. Raising instead took down the whole query: `Comparison2`
    // builds a list of one value per type and compares every pair, so a single
    // `TypeError` on `node < ''` lost all 90 rows including the numeric pair
    // the scenario is actually about (#840).
    //
    // Only the ordering operators. `=` and `<>` on two entities are identity
    // and are handled above; arithmetic on an entity stays an error, because
    // there `null` really would hide a mistake.
    if matches!(op, BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge)
        && (!matches!(left, Value::Property(_) | Value::Null)
            || !matches!(right, Value::Property(_) | Value::Null))
    {
        return Ok(Value::Property(PropertyValue::Null));
    }

    // Concatenation, at the `Value` level, before either side is narrowed to a
    // `PropertyValue`.
    //
    // A list has two spellings: `Value::Property(PropertyValue::Array)`, which
    // the parser folds a literal into, and `Value::List`, which an expression
    // builds because a `PropertyValue` cannot hold an entity. `+` only
    // understood the first, so `[1,2] + [3]` worked and
    // `[a.list2[1], a.list2[0]] + a.list` raised "Binary op requires property
    // values" -- the same operator, on the same kind of thing, decided by how
    // the list happened to be written (#986).
    //
    // Doing it here rather than after narrowing also keeps a list of nodes
    // concatenable, which narrowing would have destroyed.
    if matches!(op, BinaryOp::Add) {
        let as_items = |v: &Value| -> Option<Vec<Value>> {
            match v {
                Value::List(items) => Some(items.clone()),
                Value::Property(PropertyValue::Array(items)) => {
                    Some(items.iter().cloned().map(Value::Property).collect())
                }
                _ => None,
            }
        };
        // ...and hand back the *narrower* spelling whenever it fits. Returning
        // `Value::List` unconditionally was correct arithmetic and a
        // regression anyway: `IN` and slicing read the `Array` spelling, so
        // `[1]+[2] IN [3]+[4]` and `… + […][1..3]` broke -- the mirror image
        // of the bug being fixed. A list of properties concatenates to a list
        // of properties; only an entity forces the wider spelling.
        let narrow = |items: Vec<Value>| -> Value {
            let props: Option<Vec<PropertyValue>> =
                items.iter().map(|v| v.as_property().cloned()).collect();
            match props {
                Some(p) => Value::Property(PropertyValue::Array(p)),
                None => Value::List(items),
            }
        };
        match (as_items(&left), as_items(&right)) {
            (Some(mut a), Some(b)) => {
                a.extend(b);
                return Ok(narrow(a));
            }
            // Cypher appends a non-list to a list and prepends one to a list.
            // Null is not appended: `[1] + null` is null, which the narrowing
            // below already yields, so it must not be caught here.
            (Some(mut a), None) if !right.is_null() => {
                a.push(right);
                return Ok(narrow(a));
            }
            (None, Some(b)) if !left.is_null() => {
                let mut out = vec![left];
                out.extend(b);
                return Ok(narrow(out));
            }
            _ => {}
        }
    }

    // A `Value::List` of plain values is the same list as the `Array` a
    // literal folds to, and is compared as one: `[1, x] = [1, 2]` raised a
    // TypeError only because `x` made it a `Value::List` (#1564). A list that
    // still holds an entity after this stays an error, as before.
    let narrow_list = |v: Value| -> Value {
        match v {
            Value::List(items) => {
                let props: Option<Vec<PropertyValue>> = items
                    .iter()
                    .map(|v| match v {
                        Value::Property(p) => Some(p.clone()),
                        Value::Null => Some(PropertyValue::Null),
                        _ => None,
                    })
                    .collect();
                match props {
                    Some(p) => Value::Property(PropertyValue::Array(p)),
                    None => Value::List(items),
                }
            }
            other => other,
        }
    };
    let (left, right) = (narrow_list(left), narrow_list(right));

    let left_prop = match left {
        Value::Property(p) => p,
        Value::Null => PropertyValue::Null,
        // The operator is named in backticks so the message says *where* as
        // well as what. It is also what lets the span machinery find it in the
        // query text -- an error that names no token can only be pointed at by
        // guessing (LANG-12).
        _ => return Err(ExecutionError::TypeError(format!(
            "`{}` needs a value on the left, and got a node, relationship or path. Use \
             one of its properties instead, e.g. `x.name`.",
            op.symbol()
        ))),
    };
    let right_prop = match right {
        Value::Property(p) => p,
        Value::Null => PropertyValue::Null,
        _ => return Err(ExecutionError::TypeError(format!(
            "`{}` needs a value on the right, and got a node, relationship or path. Use \
             one of its properties instead, e.g. `x.name`.",
            op.symbol()
        ))),
    };
    // Cypher's three-valued logic: any comparison with a null operand is *unknown*, not
    // true or false, and a WHERE treats unknown as "exclude". Evaluating `null <> 1` as
    // true kept every row whose property was simply absent — the opposite of what the
    // predicate asks. `IS NULL` / `IS NOT NULL` are postfix operators and unaffected;
    // they remain the way to test for absence.
    if matches!(
        op,
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
    ) && (matches!(left_prop, PropertyValue::Null) || matches!(right_prop, PropertyValue::Null))
    {
        return Ok(Value::Property(PropertyValue::Null));
    }

    // Two strings under a comparison: the same function the borrowed fast
    // path uses (`borrowed_str_comparison`), so the two cannot disagree.
    if let (PropertyValue::String(l), PropertyValue::String(r)) = (&left_prop, &right_prop) {
        if let Some(b) = str_comparison(op, l, r) {
            return Ok(Value::Property(PropertyValue::Boolean(b)));
        }
    }

    let result = match op {
        // Three-valued, because a null *inside* a list makes the comparison
        // unknown rather than false. The guard above only catches a null
        // operand; `[1] = [null]` has no null operand and was answering
        // `false` (#783).
        BinaryOp::Eq => match cypher_equals(&left_prop, &right_prop) {
            Some(v) => PropertyValue::Boolean(v),
            None => PropertyValue::Null,
        },
        BinaryOp::Ne => match cypher_equals(&left_prop, &right_prop) {
            Some(v) => PropertyValue::Boolean(!v),
            None => PropertyValue::Null,
        },
        BinaryOp::Pow => match (&left_prop, &right_prop) {
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => {
                // Cypher's `^` is float exponentiation even over integers:
                // `2 ^ 3` is 8.0, and `2 ^ -1` has to be 0.5 rather than 0.
                //
                // `as_float` returns `None` for an `Integer`, so it cannot be
                // used alone here -- doing that made `2 ^ 3` answer
                // "^ requires numeric operands".
                let numeric = |p: &PropertyValue| -> Option<f64> {
                    p.as_float().or_else(|| p.as_integer().map(|i| i as f64))
                };
                match (numeric(&left_prop), numeric(&right_prop)) {
                    (Some(base), Some(exp)) => PropertyValue::Float(base.powf(exp)),
                    _ => return Err(ExecutionError::TypeError("^ requires numeric operands".to_string())),
                }
            }
        },
        BinaryOp::Xor => match (&left_prop, &right_prop) {
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            (PropertyValue::Boolean(l), PropertyValue::Boolean(r)) => PropertyValue::Boolean(l != r),
            _ => return Err(ExecutionError::TypeError("XOR requires boolean operands".to_string())),
        },
        BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            // **NaN orders as false, not null.** `partial_cmp` returns `None`
            // for it, which this branch maps to null -- the same answer it
            // gives for two values that cannot be compared at all. Cypher
            // separates the two: incomparable is null, NaN is false, and all
            // four operators are false including `>=` against itself (#855).
            //
            // Only against another **number**. `0.0/0.0 < 'a'` is still null,
            // because comparing across types is null before NaN is considered
            // -- returning false there says "I compared them and they did not
            // order", which is a different claim. A blanket NaN rule cost one
            // scenario exactly that way.
            let is_nan = |p: &PropertyValue| matches!(p, PropertyValue::Float(f) if f.is_nan());
            let numeric = |p: &PropertyValue| {
                matches!(p, PropertyValue::Float(_) | PropertyValue::Integer(_))
            };
            if (is_nan(&left_prop) || is_nan(&right_prop))
                && numeric(&left_prop)
                && numeric(&right_prop)
            {
                return Ok(Value::Property(PropertyValue::Boolean(false)));
            }
            let cmp = cypher_ordering(&left_prop, &right_prop);
            match (op, cmp) {
                (BinaryOp::Lt, Some(std::cmp::Ordering::Less)) => PropertyValue::Boolean(true),
                (BinaryOp::Le, Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)) => PropertyValue::Boolean(true),
                (BinaryOp::Gt, Some(std::cmp::Ordering::Greater)) => PropertyValue::Boolean(true),
                (BinaryOp::Ge, Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)) => PropertyValue::Boolean(true),
                (_, None) => PropertyValue::Null,
                _ => PropertyValue::Boolean(false),
            }
        }
        // Cypher three-valued logic: false AND x → false, true AND null → null, etc.
        BinaryOp::And => match (&left_prop, &right_prop) {
            (PropertyValue::Boolean(l), PropertyValue::Boolean(r)) => PropertyValue::Boolean(*l && *r),
            (PropertyValue::Boolean(false), _) | (_, PropertyValue::Boolean(false)) => PropertyValue::Boolean(false),
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(ExecutionError::TypeError("AND requires booleans".to_string())),
        },
        BinaryOp::Or => match (&left_prop, &right_prop) {
            (PropertyValue::Boolean(l), PropertyValue::Boolean(r)) => PropertyValue::Boolean(*l || *r),
            (PropertyValue::Boolean(true), _) | (_, PropertyValue::Boolean(true)) => PropertyValue::Boolean(true),
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(ExecutionError::TypeError("OR requires booleans".to_string())),
        },
        BinaryOp::Add => match (&left_prop, &right_prop) {
            (PropertyValue::Integer(l), PropertyValue::Integer(r)) => PropertyValue::Integer(l.checked_add(*r).ok_or_else(|| int_out_of_range(*l, "+", *r))?),
            (PropertyValue::Float(l), PropertyValue::Float(r)) => PropertyValue::Float(l + r),
            (PropertyValue::Integer(l), PropertyValue::Float(r)) => PropertyValue::Float(*l as f64 + r),
            (PropertyValue::Float(l), PropertyValue::Integer(r)) => PropertyValue::Float(l + *r as f64),
            (PropertyValue::String(l), PropertyValue::String(r)) => PropertyValue::String(format!("{}{}", l, r)),
            // A string and a number concatenate, the number written as Neo4j
            // writes it: `'a' + 1` is "a1", `'a' + 1.0` is "a1.0" (#1241).
            (PropertyValue::String(l), PropertyValue::Integer(r)) => PropertyValue::String(format!("{l}{r}")),
            (PropertyValue::Integer(l), PropertyValue::String(r)) => PropertyValue::String(format!("{l}{r}")),
            (PropertyValue::String(l), PropertyValue::Float(r)) => PropertyValue::String(format!("{l}{}", java_double_string(*r))),
            (PropertyValue::Float(l), PropertyValue::String(r)) => PropertyValue::String(format!("{}{r}", java_double_string(*l))),
            // List concatenation, and appending or prepending a scalar. Cypher
            // defines all three for `+`; none of them worked (#578).
            (PropertyValue::Array(l), PropertyValue::Array(r)) => {
                let mut out = l.clone();
                out.extend(r.iter().cloned());
                PropertyValue::Array(out)
            }
            // Null is excluded here so the propagation arm below still governs
            // it. `[1,2] + null` appending a null element is arguably Cypher's
            // answer, but it is a judgement call and this is not the change to
            // make it in -- the existing rule is that any null operand makes the
            // result null (#457), and it stays.
            (PropertyValue::Array(l), scalar) if !matches!(scalar, PropertyValue::Null) => {
                let mut out = l.clone();
                out.push(scalar.clone());
                PropertyValue::Array(out)
            }
            (scalar, PropertyValue::Array(r)) if !matches!(scalar, PropertyValue::Null) => {
                let mut out = vec![scalar.clone()];
                out.extend(r.iter().cloned());
                PropertyValue::Array(out)
            }
            // DateTime + Duration
            (PropertyValue::DateTime(dt), PropertyValue::Duration { months, days, seconds, .. }) |
            (PropertyValue::Duration { months, days, seconds, .. }, PropertyValue::DateTime(dt)) => {
                add_duration_to_datetime(*dt, *months, *days, *seconds)
            }
            // Any of the five temporal types + Duration (#689). Without these
            // arms, teaching the constructors to produce real types would have
            // silently removed `datetime(...) + duration(...)`, which Cypher
            // requires and which the suite already covered.
            (t @ (PropertyValue::Date(_)
                | PropertyValue::LocalTime(_)
                | PropertyValue::Time { .. }
                | PropertyValue::LocalDateTime { .. }
                | PropertyValue::ZonedDateTime { .. }),
             PropertyValue::Duration { months, days, seconds, nanos })
            | (PropertyValue::Duration { months, days, seconds, nanos },
               t @ (PropertyValue::Date(_)
                | PropertyValue::LocalTime(_)
                | PropertyValue::Time { .. }
                | PropertyValue::LocalDateTime { .. }
                | PropertyValue::ZonedDateTime { .. })) => {
                shift_temporal(t, *months, *days, *seconds, *nanos as i64)?
            }
            // Duration + Duration
            (PropertyValue::Duration { months: m1, days: d1, seconds: s1, nanos: n1 },
             PropertyValue::Duration { months: m2, days: d2, seconds: s2, nanos: n2 }) => {
                normalized_duration(m1 + m2, d1 + d2, *s1 as i128 + *s2 as i128,
                                    *n1 as i128 + *n2 as i128)
            }
            // Cypher null propagation: any arithmetic with a null operand is null,
            // not an error. Without this, `p.a + p.missing` aborts the whole query --
            // and a property absent on some nodes is the ordinary state of a property
            // graph, not an exceptional one (#457). The logical and comparison operators
            // already propagate null this way; arithmetic was the outlier.
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => {
                return Err(operand_error(
                    "+",
                    "numeric or string",
                    &left_prop,
                    &right_prop,
                ))
            }
        },
        BinaryOp::Sub => match (&left_prop, &right_prop) {
            (PropertyValue::Integer(l), PropertyValue::Integer(r)) => PropertyValue::Integer(l.checked_sub(*r).ok_or_else(|| int_out_of_range(*l, "-", *r))?),
            (PropertyValue::Float(l), PropertyValue::Float(r)) => PropertyValue::Float(l - r),
            (PropertyValue::Integer(l), PropertyValue::Float(r)) => PropertyValue::Float(*l as f64 - r),
            (PropertyValue::Float(l), PropertyValue::Integer(r)) => PropertyValue::Float(l - *r as f64),
            // DateTime - Duration
            (PropertyValue::DateTime(dt), PropertyValue::Duration { months, days, seconds, .. }) => {
                add_duration_to_datetime(*dt, -*months, -*days, -*seconds)
            }
            (t @ (PropertyValue::Date(_)
                | PropertyValue::LocalTime(_)
                | PropertyValue::Time { .. }
                | PropertyValue::LocalDateTime { .. }
                | PropertyValue::ZonedDateTime { .. }),
             PropertyValue::Duration { months, days, seconds, nanos }) => {
                shift_temporal(t, -*months, -*days, -*seconds, -(*nanos as i64))?
            }
            // Two temporals of the same kind subtract to a Duration.
            (a @ (PropertyValue::Date(_)
                | PropertyValue::LocalTime(_)
                | PropertyValue::Time { .. }
                | PropertyValue::LocalDateTime { .. }
                | PropertyValue::ZonedDateTime { .. }),
             b @ (PropertyValue::Date(_)
                | PropertyValue::LocalTime(_)
                | PropertyValue::Time { .. }
                | PropertyValue::LocalDateTime { .. }
                | PropertyValue::ZonedDateTime { .. })) => temporal_difference(a, b)?,
            // DateTime - DateTime = Duration
            (PropertyValue::DateTime(a), PropertyValue::DateTime(b)) => {
                let diff_ms = a - b;
                let total_seconds = diff_ms / 1000;
                PropertyValue::Duration { months: 0, days: total_seconds / 86400, seconds: total_seconds % 86400, nanos: ((diff_ms % 1000) * 1_000_000) as i32 }
            }
            // Duration - Duration
            (PropertyValue::Duration { months: m1, days: d1, seconds: s1, nanos: n1 },
             PropertyValue::Duration { months: m2, days: d2, seconds: s2, nanos: n2 }) => {
                normalized_duration(m1 - m2, d1 - d2, *s1 as i128 - *s2 as i128,
                                    *n1 as i128 - *n2 as i128)
            }
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(operand_error("-", "numeric", &left_prop, &right_prop)),
        },
        BinaryOp::Mul => match (&left_prop, &right_prop) {
            // duration * number, either way round (#787).
            (PropertyValue::Duration { months, days, seconds, nanos }, n)
            | (n, PropertyValue::Duration { months, days, seconds, nanos })
                if matches!(n, PropertyValue::Integer(_) | PropertyValue::Float(_)) =>
            {
                let f = match n {
                    PropertyValue::Integer(i) => *i as f64,
                    PropertyValue::Float(f) => *f,
                    _ => unreachable!("guarded above"),
                };
                scale_duration(*months, *days, *seconds, *nanos, f)?
            }
            (PropertyValue::Integer(l), PropertyValue::Integer(r)) => PropertyValue::Integer(l.checked_mul(*r).ok_or_else(|| int_out_of_range(*l, "*", *r))?),
            (PropertyValue::Float(l), PropertyValue::Float(r)) => PropertyValue::Float(l * r),
            (PropertyValue::Integer(l), PropertyValue::Float(r)) => PropertyValue::Float(*l as f64 * r),
            (PropertyValue::Float(l), PropertyValue::Integer(r)) => PropertyValue::Float(l * *r as f64),
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(operand_error("*", "numeric", &left_prop, &right_prop)),
        },
        BinaryOp::Div => match (&left_prop, &right_prop) {
            // duration / number. Not commutative, so only this order.
            (PropertyValue::Duration { months, days, seconds, nanos }, n)
                if matches!(n, PropertyValue::Integer(_) | PropertyValue::Float(_)) =>
            {
                let f = match n {
                    PropertyValue::Integer(i) => *i as f64,
                    PropertyValue::Float(f) => *f,
                    _ => unreachable!("guarded above"),
                };
                if f == 0.0 {
                    return Err(ExecutionError::RuntimeError(
                        "cannot divide a duration by zero".to_string(),
                    ));
                }
                scale_duration(*months, *days, *seconds, *nanos, 1.0 / f)?
            }
            (PropertyValue::Integer(_), PropertyValue::Integer(0)) => {
                return Err(by_zero_error("Division", "/"))
            }
            (PropertyValue::Integer(l), PropertyValue::Integer(r)) => PropertyValue::Integer(
                l.checked_div(*r)
                    .ok_or_else(|| int_out_of_range(*l, "/", *r))?,
            ),
            (PropertyValue::Float(l), PropertyValue::Float(r)) => PropertyValue::Float(l / r),
            (PropertyValue::Integer(l), PropertyValue::Float(r)) => PropertyValue::Float(*l as f64 / r),
            (PropertyValue::Float(l), PropertyValue::Integer(r)) => PropertyValue::Float(l / *r as f64),
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(operand_error("/", "numeric", &left_prop, &right_prop)),
        },
        BinaryOp::Mod => match (&left_prop, &right_prop) {
            (PropertyValue::Integer(_), PropertyValue::Integer(0)) => {
                return Err(by_zero_error("Modulo", "%"))
            }
            (PropertyValue::Integer(l), PropertyValue::Integer(r)) => {
                PropertyValue::Integer(l.checked_rem(*r).unwrap_or(0))
            }
            (PropertyValue::Float(l), PropertyValue::Float(r)) => PropertyValue::Float(l % r),
            (PropertyValue::Integer(l), PropertyValue::Float(r)) => PropertyValue::Float(*l as f64 % r),
            (PropertyValue::Float(l), PropertyValue::Integer(r)) => PropertyValue::Float(l % *r as f64),
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(operand_error("%", "numeric", &left_prop, &right_prop)),
        },
        BinaryOp::StartsWith => string_position_op(StringPositionOp::StartsWith, &left_prop, &right_prop),
        BinaryOp::EndsWith => string_position_op(StringPositionOp::EndsWith, &left_prop, &right_prop),
        BinaryOp::Contains => string_position_op(StringPositionOp::Contains, &left_prop, &right_prop),
        BinaryOp::In => match eval_in_list(&left_prop, &right_prop) {
            Some(v) => v,
            None => return Err(in_needs_a_list(&right_prop)),
        },
        BinaryOp::RegexMatch => match (&left_prop, &right_prop) {
            (PropertyValue::String(text), PropertyValue::String(pattern)) => {
                let re = regex::Regex::new(pattern).map_err(|e| ExecutionError::RuntimeError(format!("Invalid regex: {}", e)))?;
                PropertyValue::Boolean(re.is_match(text))
            }
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => PropertyValue::Null,
            _ => return Err(ExecutionError::TypeError("=~ requires string operands".to_string())),
        },
    };
    Ok(Value::Property(result))
}

/// Shared unary operator evaluation
pub(super) fn eval_unary_op(op: &UnaryOp, val: Value) -> ExecutionResult<Value> {
    match op {
        UnaryOp::IsNull => {
            let is_null = matches!(val, Value::Null | Value::Property(PropertyValue::Null));
            Ok(Value::Property(PropertyValue::Boolean(is_null)))
        }
        UnaryOp::IsNotNull => {
            let is_null = matches!(val, Value::Null | Value::Property(PropertyValue::Null));
            Ok(Value::Property(PropertyValue::Boolean(!is_null)))
        }
        UnaryOp::Not => match val {
            Value::Property(PropertyValue::Boolean(b)) => Ok(Value::Property(PropertyValue::Boolean(!b))),
            Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
            _ => Err(ExecutionError::TypeError("NOT requires boolean".to_string())),
        },
        UnaryOp::Minus => match val {
            Value::Property(PropertyValue::Integer(i)) => i
                .checked_neg()
                .map(|n| Value::Property(PropertyValue::Integer(n)))
                .ok_or_else(|| ExecutionError::RuntimeError(format!("numeric value out of range: -({i})"))),
            Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(-f))),
            // -null is null, matching NOT above and the binary arithmetic ops (#457).
            Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
            other => Err(ExecutionError::TypeError(format!(
                "Negation requires a number, got {}",
                type_name_of(&other)
            ))),
        },
    }
}

/// Shared list/map indexing evaluation.
///
/// Takes the store because indexing a node or relationship by name reads a
/// property, which may live in the column store rather than inline (#673).
pub(super) fn eval_index(collection: Value, index: Value, store: &GraphStore) -> ExecutionResult<Value> {
    match (&collection, &index) {
        // Any value that reads as a list, so an all-float literal -- which
        // parses as a `Vector` -- indexes rather than returning null (#605).
        (Value::Property(p), Value::Property(PropertyValue::Integer(i)))
            if p.as_list_items().is_some() =>
        {
            let arr = p.as_list_items().unwrap();
            let idx = if *i < 0 { (arr.len() as i64 + *i) as usize } else { *i as usize };
            Ok(arr.get(idx).map(|v| Value::Property(v.clone())).unwrap_or(Value::Null))
        }
        (Value::Property(PropertyValue::Map(map)), Value::Property(PropertyValue::String(key))) => {
            Ok(map.get(key).map(|v| Value::Property(v.clone())).unwrap_or(Value::Null))
        }
        // A map holding entities — `{k: collect(a)}` (#670).
        (Value::Map(map), Value::Property(PropertyValue::String(key))) => {
            Ok(map.get(key).cloned().unwrap_or(Value::Null))
        }
        // A *list* holding entities — `[a, 1]` where `a` is a node. The
        // PropertyValue arm above cannot serve this: a PropertyValue list
        // cannot hold an entity, so such a list is a `Value::List` and
        // indexing it fell through to the catch-all and answered null.
        (Value::List(items), Value::Property(PropertyValue::Integer(i))) => {
            let idx = if *i < 0 { items.len() as i64 + *i } else { *i };
            if idx < 0 {
                return Ok(Value::Null);
            }
            Ok(items.get(idx as usize).cloned().unwrap_or(Value::Null))
        }
        // Indexing a *node or relationship* by name reads its property.
        // `startNode(r).id` desugars to `startNode(r)["id"]`, and without this
        // it answered null — parsing was only half the work, and the half that
        // fails silently (#673).
        (Value::Node(..) | Value::NodeRef(_) | Value::Edge(..) | Value::EdgeRef(..),
         Value::Property(PropertyValue::String(key))) => {
            Ok(Value::Property(collection.resolve_property(key, store)))
        }

        // Null in, null out — an unknown collection or index has an unknown
        // element, which is Cypher's answer and not an error.
        (Value::Null | Value::Property(PropertyValue::Null), _)
        | (_, Value::Null | Value::Property(PropertyValue::Null)) => Ok(Value::Null),

        // Everything else is a **type error**, not null (#789).
        //
        // The catch-all here used to answer null for every unhandled pair, so
        // `true[0]` and `[1,2]['x']` returned a value where Cypher raises. That
        // is the failure mode this codebase keeps producing: a wrong answer
        // that looks like a legitimate "no such element".
        //
        // The two cases are distinguished because the TCK does: indexing a
        // *non-list* is one error, indexing a list with a *non-integer* is
        // another, and reporting one for the other sends the reader to the
        // wrong operand.
        (Value::Property(p), _) if p.as_list_items().is_some() => {
            Err(list_index_error(&index))
        }
        (Value::List(_), _) => Err(list_index_error(&index)),
        (Value::Property(PropertyValue::Map(_)) | Value::Map(_), _) => {
            Err(ExecutionError::TypeError(format!(
                "a map key must be a string, not {}{}. A map is read by key name; use a \
                 string key instead, e.g. `map['name']`, or `keys(map)` to list them.",
                type_name_of(&index),
                quoted_literal(&index)
            )))
        }
        // `date('2024-05-06').year` -- component access on the result of an
        // expression rather than on a bound variable. Property access on a
        // variable already answered this; an expression came here instead and
        // was refused as "not a list or a map" (LANG-16). Routed to the same
        // function, so the two spellings cannot drift apart.
        (Value::Property(p), Value::Property(PropertyValue::String(component))) => {
            match crate::query::executor::record::temporal_property(p, component) {
                Some(v) => Ok(Value::Property(v)),
                // Names the field, so the span points at `.first` in
                // `n.name.first` rather than nowhere (DX-06).
                None => Err(ExecutionError::TypeError(format!(
                    "cannot index {} with `{component}`: it is not a node, relationship, map \
                     or temporal value, so it has no fields. Use the value itself instead, \
                     without `.{component}`.",
                    type_name_of(&collection)
                ))),
            }
        }
        _ => Err(ExecutionError::TypeError(format!(
            "cannot index {}: it is not a list or a map",
            type_name_of(&collection)
        ))),
    }
}

/// The refusal for a list indexed by something other than an integer. A string
/// index is quoted the way a query writes it: when it was a literal, the
/// error's span finds it and points there; when it came from a variable, the
/// value is still shown and no span is attached, since that text is not in the
/// query (DX-06).
pub(super) fn list_index_error(index: &Value) -> ExecutionError {
    let shown = match index {
        Value::Property(PropertyValue::String(s)) if !s.contains('\'') => format!(" (`'{s}'`)"),
        _ => String::new(),
    };
    ExecutionError::TypeError(format!(
        "a list index must be an integer, not {}{shown}. Use toInteger() to convert \
         it, e.g. `list[toInteger(i)]`.",
        type_name_of(index)
    ))
}

/// A value's type, for an error message that names the operand rather than
/// saying something went wrong somewhere.
/// The refusal for an arithmetic operator given operands it cannot combine:
/// names the operator and both types, and says how to make them combinable
/// (DX-06). The operator is backticked so the error's span points at it.
pub(super) fn operand_error(
    op: &str,
    accepts: &str,
    left: &PropertyValue,
    right: &PropertyValue,
) -> ExecutionError {
    ExecutionError::TypeError(format!(
        "`{op}` requires {accepts} operands, got {} and {}. Convert the other \
         side with toInteger(), toFloat() or toString() first.",
        left.type_name(),
        right.type_name()
    ))
}

/// The refusal for an integer `/` or `%` by zero, with the usual guard
/// (DX-06).
pub(super) fn by_zero_error(what: &str, op: &str) -> ExecutionError {
    ExecutionError::RuntimeError(format!(
        "{what} by zero: `{op}` with a divisor of 0. Use a guard instead, e.g. \
         `CASE WHEN d = 0 THEN null ELSE n {op} d END`."
    ))
}

/// The refusal for a `$name` no value was supplied for, saying how to supply
/// one on each surface (DX-06). Every place that resolves a parameter raises
/// this one, so the advice cannot differ between them. No quote sits inside
/// another, so `compat::Refusal::cause` blanks each name and groups every
/// unresolved parameter as one cause.
pub(crate) fn unresolved_parameter(name: &str) -> ExecutionError {
    ExecutionError::RuntimeError(format!(
        "Unresolved parameter: `${name}`. Supply it with the request: as key \
         `{name}` in the `params` object over HTTP, or as `{name} <value>` after the \
         query in GRAPH.QUERY over RESP. Or replace `${name}` with a literal value."
    ))
}

/// A property read of an entity this query already deleted (DX-06). Names the
/// read as written, `n.name`, which is what the span points at, and shows the
/// same read moved before the DELETE.
pub(super) fn deleted_read(entity: &str, variable: &str, property: &str) -> ExecutionError {
    ExecutionError::EntityNotFound(format!(
        "{entity} was deleted in this query and cannot be read: `{variable}.{property}` \
         comes after `{variable}` was deleted. Read what you need before the DELETE \
         instead, e.g. `WITH {variable}, {variable}.{property} AS v DETACH DELETE \
         {variable} RETURN v`."
    ))
}

/// A literal value, backticked, so an error quoting it can be pointed at the
/// place it is written. Only shapes that are spelled the same in a query; a
/// value that came from a variable is simply not found, and gets no span.
pub(super) fn quoted_literal(v: &Value) -> String {
    match v {
        Value::Property(PropertyValue::String(s)) if !s.contains('\'') => format!(" (`'{s}'`)"),
        Value::Property(PropertyValue::Integer(i)) => format!(" (`{i}`)"),
        Value::Property(PropertyValue::Boolean(b)) => format!(" (`{b}`)"),
        _ => String::new(),
    }
}

/// `IN` given something other than a list on its right (DX-06).
pub(super) fn in_needs_a_list(right: &PropertyValue) -> ExecutionError {
    ExecutionError::TypeError(format!(
        "IN requires a list on the right, and got {}{}. Use a list instead, even of \
         one value, e.g. `x IN ['a']`, or `=` to compare with a single value.",
        right.type_name(),
        quoted_literal(&Value::Property(right.clone()))
    ))
}

/// A numeric function given something that is not a number (DX-06). Starts
/// with the call, `sqrt()`, which is what the error's span points at.
pub(super) fn numeric_argument_error(function: &str, arg: &Value) -> ExecutionError {
    ExecutionError::TypeError(format!(
        "{function}() requires numeric: it takes a number, and was given {}{}. Use \
         toFloat() or toInteger() to convert it first, e.g. `{function}(toFloat(x))`.",
        type_name_of(arg),
        quoted_literal(arg)
    ))
}

pub(super) fn type_name_of(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Property(p) => p.type_name(),
        Value::Node(..) | Value::NodeRef(_) => "Node",
        Value::Edge(..) | Value::EdgeRef(..) => "Relationship",
        Value::Path { .. } => "Path",
        Value::List(_) => "List",
        Value::Map(_) => "Map",
    }
}

pub(super) fn eval_list_slice(collection: Value, start: Option<Value>, end: Option<Value>) -> ExecutionResult<Value> {
    // A bound that is present and **null** makes the whole slice null:
    // `[1,2,3][1..null]` is null, not `[2,3]` (#845).
    //
    // An *absent* bound is a different thing and still means "to the end":
    // `[1,2,3][1..]` is `[2,3]`. The two were indistinguishable here because
    // both arms fell through to the same `_` default, so a null bound was
    // silently read as an omitted one -- and the result is a perfectly good
    // list, which is why nothing downstream noticed.
    let is_null = |b: &Option<Value>| {
        matches!(b, Some(Value::Property(PropertyValue::Null)) | Some(Value::Null))
    };
    if is_null(&start) || is_null(&end) {
        return Ok(Value::Property(PropertyValue::Null));
    }
    // The `start..end` range of a list of `len` items, empty when it is.
    let range = |len: usize| -> std::ops::Range<usize> {
        let n = len as i64;
        let resolve_idx = |idx: i64| -> usize {
            let resolved = if idx < 0 { (n + idx).max(0) } else { idx.min(n) };
            resolved as usize
        };
        let s = match start {
            Some(Value::Property(PropertyValue::Integer(i))) => resolve_idx(i),
            _ => 0,
        };
        let e = match end {
            Some(Value::Property(PropertyValue::Integer(i))) => resolve_idx(i),
            _ => len,
        };
        if s >= e || s >= len { 0..0 } else { s..e.min(len) }
    };
    match collection {
        Value::Property(PropertyValue::Array(arr)) => {
            Ok(Value::Property(PropertyValue::Array(arr[range(arr.len())].to_vec())))
        }
        // A list built from an expression (`[x, 5, 6]`, `collect(n)`) is a
        // `Value::List`, which fell through to null here (#1563). As with `+`,
        // the slice comes back as the narrower `Array` whenever it fits.
        Value::List(items) => {
            let slice = &items[range(items.len())];
            let props: Option<Vec<PropertyValue>> =
                slice.iter().map(|v| v.as_property().cloned()).collect();
            Ok(match props {
                Some(p) => Value::Property(PropertyValue::Array(p)),
                None => Value::List(slice.to_vec()),
            })
        }
        _ => Ok(Value::Null),
    }
}


/// Read `<variable>.<property>` from a record.
///
/// One implementation, because there were **eight** and they had already
/// drifted: some error on an unbound variable, some read it as null. Adding
/// the `Value::Map` case to one of them fixed nothing, because the projection
/// path uses a different copy — which is how `WITH {k: collect(a)} AS m RETURN
/// m.k` still answered null after the "fix" (#670).
/// `VariableNotFound`, naming what the record does bind.
///
/// The list is what turns "you asked for something that is not there" into
/// "you asked for `node`; this row has `arrival`, `path`, `times`" -- which
/// for a procedure call is the difference between a five-second fix and a
/// run-long investigation.
pub(super) fn unbound(record: &Record, name: &str) -> ExecutionError {
    let in_scope = record.bound_variables();
    if in_scope.is_empty() {
        ExecutionError::VariableNotFound(name.to_string())
    } else {
        ExecutionError::VariableNotFoundInScope {
            name: name.to_string(),
            in_scope: in_scope.join(", "),
        }
    }
}

/// `op` applied to two strings, for the operators whose answer on two strings
/// is a boolean decided by the strings alone. `None` for any other operator.
///
/// The one definition of those rules for strings: `eval_binary_op` answers a
/// string pair through it, and so does the borrowed path below.
pub(super) fn str_comparison(op: &BinaryOp, l: &str, r: &str) -> Option<bool> {
    Some(match op {
        BinaryOp::Eq => l == r,
        BinaryOp::Ne => l != r,
        BinaryOp::Lt => l < r,
        BinaryOp::Le => l <= r,
        BinaryOp::Gt => l > r,
        BinaryOp::Ge => l >= r,
        BinaryOp::StartsWith => l.starts_with(r),
        BinaryOp::EndsWith => l.ends_with(r),
        BinaryOp::Contains => l.contains(r),
        _ => return None,
    })
}

/// `expr` as a string borrowed from where it already lives: a string literal
/// in the plan, or a node / relationship property held in a string column.
///
/// `None` whenever that is not the case -- another type, an absent value, a
/// value only in row storage, a deleted entity, a variable that is not a node
/// or relationship -- and the caller evaluates normally. A `Some` is the value
/// `read_property` would have returned: every read path consults the column
/// first, and a string column holds no nulls.
pub(super) fn borrowed_str<'a>(expr: &'a Expression, record: &'a Record, store: &'a GraphStore) -> Option<&'a str> {
    match expr {
        Expression::Literal(PropertyValue::String(s)) => Some(s.as_str()),
        Expression::Property { variable, property } => match record.get(variable)? {
            Value::NodeRef(id) | Value::Node(id, _) => {
                // A deleted node is an error in `read_property`, not a value.
                store.get_node(*id)?;
                let column = store.node_columns.column_id(property)?;
                // Asked first so a number column is not read twice: once here
                // for nothing, then again by the ordinary path.
                if !store.node_columns.is_str_column(column) {
                    return None;
                }
                store.node_columns.get_str_by_id(column, id.as_u64() as usize)
            }
            Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
                if !store.has_edge(*id) {
                    return None;
                }
                let column = store.edge_columns.column_id(property)?;
                if !store.edge_columns.is_str_column(column) {
                    return None;
                }
                store.edge_columns.get_str_by_id(column, id.as_u64() as usize)
            }
            _ => None,
        },
        _ => None,
    }
}

/// `left op right` without copying either string, when both sides are strings
/// that `borrowed_str` can reach and `op` is a string comparison.
///
/// `WHERE p.name = 'x'` copied the property out of its column and the literal
/// out of the plan, two allocator calls per row, only to compare them and drop
/// both (#750). `None` means "evaluate it the ordinary way".
pub(super) fn borrowed_str_comparison(
    op: &BinaryOp,
    left: &Expression,
    right: &Expression,
    record: &Record,
    store: &GraphStore,
) -> Option<bool> {
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
            | BinaryOp::StartsWith | BinaryOp::EndsWith | BinaryOp::Contains
    ) {
        return None;
    }
    // Only a string literal or a property can be borrowed; anything else
    // (`n.p > 500`, a parameter, a function) goes straight to the ordinary
    // path without touching a column.
    let borrowable = |e: &Expression| {
        matches!(e, Expression::Literal(PropertyValue::String(_)) | Expression::Property { .. })
    };
    if !borrowable(left) || !borrowable(right) {
        return None;
    }
    // Only with tiering on: otherwise no column can be cold, and this would
    // repeat the lookups below for every row of every string filter.
    if store.cold_string_cache().is_some() {
        if let Some(ans) = cold_str_literal_comparison(op, left, right, record, store) {
            return Some(ans);
        }
    }
    let l = borrowed_str(left, record, store)?;
    let r = borrowed_str(right, record, store)?;
    str_comparison(op, l, r)
}

/// Fast-path evaluation of `<prop> <op> <string-literal>` (or `<string-literal> <op> <prop>`)
/// when `<prop>` lives in a `Column::ColdString` column (`#2420`).
///
/// Uses the 16-byte German-string prefix header to reject mismatches in RAM
/// with zero `pread` disk I/O, and streams any required full-string scan reads
/// without polluting `HotStringCache`.
fn cold_str_literal_comparison(
    op: &BinaryOp,
    left: &Expression,
    right: &Expression,
    record: &Record,
    store: &GraphStore,
) -> Option<bool> {
    let (prop_expr, lit, prop_on_left) = match (left, right) {
        (
            p @ Expression::Property { .. },
            Expression::Literal(PropertyValue::String(s)),
        ) => (p, s.as_str(), true),
        (
            Expression::Literal(PropertyValue::String(s)),
            p @ Expression::Property { .. },
        ) => (p, s.as_str(), false),
        _ => return None,
    };
    let Expression::Property { variable, property } = prop_expr else {
        return None;
    };
    match record.get(variable)? {
        Value::NodeRef(id) | Value::Node(id, _) => {
            store.get_node(*id)?;
            let col_id = store.node_columns.column_id(property)?;
            let cold = store.node_columns.cold_str_column(col_id)?;
            cold.compare_with_literal(id.as_u64() as usize, prop_on_left, op, lit)
        }
        Value::EdgeRef(id, ..) | Value::Edge(id, _) => {
            if !store.has_edge(*id) {
                return None;
            }
            let col_id = store.edge_columns.column_id(property)?;
            let cold = store.edge_columns.cold_str_column(col_id)?;
            cold.compare_with_literal(id.as_u64() as usize, prop_on_left, op, lit)
        }
        _ => None,
    }
}

pub(super) fn read_property(
    record: &Record,
    variable: &str,
    property: &str,
    store: &GraphStore,
    missing_is_null: bool,
) -> ExecutionResult<Value> {
    let val = match record.get(variable) {
        Some(v) => v,
        None if missing_is_null => &Value::Null,
        None => return Err(unbound(record, variable)),
    };
    // A map holding entities cannot answer through `resolve_property`, which
    // returns a `PropertyValue` and so would degrade a node to null.
    if let Value::Map(entries) = val {
        return Ok(entries.get(property).cloned().unwrap_or(Value::Null));
    }
    // A property read of something the query has already deleted is an error,
    // not a null. `resolve_property` answers `null` for a missing entity, which
    // is also the honest answer for a property nobody set -- so `MATCH (n)
    // DELETE n RETURN n.num` was indistinguishable from reading an unset
    // property, and reported success (#905).
    match val {
        Value::NodeRef(id) | Value::Node(id, _) if store.get_node(*id).is_none() => {
            return Err(deleted_read(&format!("node {}", id.as_u64()), variable, property));
        }
        Value::EdgeRef(id, ..) | Value::Edge(id, _) if !store.has_edge(*id) => {
            return Err(deleted_read(&format!("relationship {}", id.as_u64()), variable, property));
        }
        _ => {}
    }
    Ok(Value::Property(val.resolve_property(property, store)))
}

/// Standalone expression evaluator usable from any operator
pub(crate) fn eval_expression(expr: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<Value> {
    match expr {
        Expression::Variable(var) => {
            record.get(var).cloned().ok_or_else(|| unbound(record, var))
        }
        Expression::Property { variable, property } => {
            read_property(record, variable, property, store, false)
        }
        // A collection literal whose elements are expressions. The
        // all-literal form never reaches here -- the grammar matches it as a
        // `PropertyValue` first -- so this is only the case that could not be
        // expressed before (#654).
        Expression::ListExpr(items) => Ok(Value::List(
            items.iter().map(|e| eval_expression(e, record, store)).collect::<ExecutionResult<Vec<_>>>()?,
        )),
        Expression::MapExpr(entries) => {
            let mut out = std::collections::BTreeMap::new();
            for (k, e) in entries {
                out.insert(k.clone(), eval_expression(e, record, store)?);
            }
            Ok(Value::Map(out))
        }
        Expression::Literal(lit) => Ok(Value::Property(lit.clone())),
        Expression::Binary { left, op, right } => {
            if let Some(b) = borrowed_str_comparison(op, left, right, record, store) {
                return Ok(Value::Property(PropertyValue::Boolean(b)));
            }
            let l = eval_expression(left, record, store)?;
            let r = eval_expression(right, record, store)?;
            eval_binary_op(op, l, r)
        }
        Expression::Unary { op, expr: e } => {
            let val = eval_expression(e, record, store)?;
            eval_unary_op(op, val)
        }
        Expression::Function { name, args, .. } => {
            let arg_vals: Vec<Value> = args.iter()
                .map(|a| eval_expression(a, record, store))
                .collect::<Result<_, _>>()?;
            eval_function(name, &arg_vals, Some(store))
        }
        Expression::Case { operand, when_clauses, else_result } => {
            eval_case(operand.as_deref(), when_clauses, else_result.as_deref(), |e| eval_expression(e, record, store))
        }
        Expression::Index { expr: e, index } => {
            let collection = eval_expression(e, record, store)?;
            let idx = eval_expression(index, record, store)?;
            eval_index(collection, idx, store)
        }
        Expression::ListSlice { expr: e, start, end } => {
            let collection = eval_expression(e, record, store)?;
            let s = match start { Some(s) => Some(eval_expression(s, record, store)?), None => None };
            let en = match end { Some(e) => Some(eval_expression(e, record, store)?), None => None };
            eval_list_slice(collection, s, en)
        }
        Expression::ExistsSubquery { pattern, where_clause, count, .. } => {
            eval_exists_subquery(pattern, where_clause.as_deref(), *count, record, store)
        }
        Expression::ListComprehension { variable, list_expr, filter, map_expr } => {
            eval_list_comprehension(variable, list_expr, filter.as_deref(), map_expr, record, store)
        }
        Expression::PredicateFunction { name, variable, list_expr, predicate } => {
            eval_predicate_function(name, variable, list_expr, predicate, record, store)
        }
        Expression::Reduce { accumulator, init, variable, list_expr, expression } => {
            eval_reduce(accumulator, init, variable, list_expr, expression, record, store)
        }
        Expression::PatternComprehension { pattern, filter, projection } => {
            eval_pattern_comprehension(pattern, filter.as_deref(), projection, record, store)
        }
        Expression::PathVariable(var) => {
            record.get(var).cloned().ok_or_else(|| unbound(record, var))
        }
        Expression::Parameter(name) => {
            // Parameters are resolved by substituting them with bound variables prefixed with `$`
            // The executor is responsible for binding params to `$name` before execution
            record.get(&format!("${}", name)).cloned()
                .ok_or_else(|| unresolved_parameter(name))
        }
    }
}

/// Hop ceiling for an unbounded variable-length pattern (`*`) inside an EXISTS
/// subquery. Bounded patterns use their own maximum. Traversal already
/// terminates through relationship isomorphism (no edge is reused within a
/// single path), so this is a guard against pathological fan-out rather than a
/// correctness requirement.
pub(super) const EXISTS_UNBOUNDED_MAX_HOPS: usize = 15;

/// Evaluate EXISTS { MATCH pattern WHERE cond }
///
/// The subquery is matched with the outer record's bindings held fixed: a
/// variable already bound by the outer query pins that position to exactly the
/// node it is bound to, instead of being matched freely. That is what makes
/// `NOT EXISTS { MATCH (a)-[:R]-(b) }` mean "these two specific nodes are not
/// connected" rather than "a has no R edge at all" — the latter is true for
/// almost every row in a dense graph and silently empties the result set.
///
/// Returns true as soon as one complete path matches and the inner WHERE holds
/// with every subquery variable bound.
/// Refuse a hierarchy function when there is no hierarchy to consult.
///
/// `subsumes()` used to answer **false** whenever no index covered its
/// arguments, on the stated reasoning that two nodes in no declared hierarchy
/// are not in a subsumption relation. That is right when hierarchies exist and
/// these nodes are outside them. It is a guess when *nothing* is declared, or
/// when every index is stale — and it is a guess shaped exactly like an answer:
/// on `c-[:BROADER]->b-[:BROADER]->a` the index and a plain traversal both say
/// three nodes are subsumed by `a`, and with no index `subsumes` said zero,
/// silently (#721).
///
/// There is no traversal fallback to offer, because without a declaration
/// there is no relationship type to walk — the hierarchy *is* the declaration.
/// So the honest answer is an error naming what is missing.
pub(super) fn require_a_hierarchy(store: &GraphStore, func: &str) -> ExecutionResult<()> {
    if store.hierarchy_index.any_usable() {
        return Ok(());
    }
    let detail = if store.hierarchy_index.is_empty() {
        "no hierarchy index is declared"
    } else {
        "every declared hierarchy index is stale or was declined"
    };
    Err(ExecutionError::RuntimeError(format!(
        "{func}(): {detail}. Declare one with `CREATE HIERARCHY INDEX <name> ON \
         ()-[:TYPE]->() ...`, REBUILD a stale one, or write the test as a \
         variable-length traversal."
    )))
}

/// What the pattern walker does with a complete match (#1235, #1243).
pub(super) enum MatchSink<'a> {
    /// `EXISTS { }`: stop at the first.
    First,
    /// `COUNT { }`: count every match.
    Count(&'a std::cell::Cell<i64>),
    /// A pattern comprehension: evaluate the projection on every match, with
    /// every variable the pattern bound.
    Collect {
        projection: &'a Expression,
        out: &'a std::cell::RefCell<Vec<Value>>,
    },
}

pub(super) fn eval_exists_subquery(
    pattern: &crate::query::ast::Pattern,
    where_clause: Option<&crate::query::ast::WhereClause>,
    count: bool,
    record: &Record,
    store: &GraphStore,
) -> ExecutionResult<Value> {
    let filter = where_clause.map(|wc| &wc.predicate);
    // `COUNT { ... }` (#1235): the same walk, counting every match instead of
    // stopping at the first.
    if count {
        let matches = std::cell::Cell::new(0i64);
        exists_start_paths(&pattern.paths, record, &[], filter, &MatchSink::Count(&matches), store)?;
        return Ok(Value::Property(PropertyValue::Integer(matches.get())));
    }
    let found = exists_start_paths(&pattern.paths, record, &[], filter, &MatchSink::First, store)?;
    Ok(Value::Property(PropertyValue::Boolean(found)))
}

/// Match `paths` as one match: the first from `record`'s bindings, and each
/// later one from the bindings the earlier ones made, with the WHERE evaluated
/// once every pattern has matched (#1244).
///
/// The patterns of an EXISTS are joined, not alternatives. Trying each on its
/// own and answering true when any matched made `EXISTS { (x)-[:T]->(),
/// (x)-[:U]->() }` hold for a node with either relationship, inverted `NOT
/// EXISTS` with it, and evaluated the WHERE before a later pattern had bound
/// its variables ("Variable not found"). Relationships already walked carry
/// into the next pattern: a relationship appears once in the subquery, as in
/// one MATCH clause (#1233).
///
/// `sink` says what a complete match does. `First` stops the walk (EXISTS).
/// `Count` adds one and goes on, returning `false` so no caller stops early
/// (`COUNT { }`, #1235). `Collect` evaluates a projection and goes on (a
/// pattern comprehension, #1243).
pub(super) fn exists_start_paths(
    paths: &[crate::query::ast::PathPattern],
    record: &Record,
    visited_edges: &[crate::graph::EdgeId],
    filter: Option<&Expression>,
    sink: &MatchSink<'_>,
    store: &GraphStore,
) -> ExecutionResult<bool> {
    let Some((path, rest)) = paths.split_first() else {
        let matched = match filter {
            Some(f) => matches!(
                eval_expression(f, record, store)?,
                Value::Property(PropertyValue::Boolean(true))
            ),
            None => true,
        };
        if !matched {
            return Ok(false);
        }
        return match sink {
            MatchSink::First => Ok(true),
            MatchSink::Count(c) => {
                c.set(c.get() + 1);
                Ok(false)
            }
            MatchSink::Collect { projection, out } => {
                let value = eval_expression(projection, record, store)?;
                out.borrow_mut().push(value);
                Ok(false)
            }
        };
    };
    // Candidate start nodes: pinned when the start variable is already bound
    // (by the outer query or an earlier pattern), otherwise every node
    // carrying the required label.
    let start_candidates: Vec<NodeId> = match path.start.variable.as_deref().and_then(|v| record.get(v)) {
        Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => vec![*id],
        // Bound to something that is not a node: this pattern, and so the
        // whole match, cannot hold.
        Some(_) => return Ok(false),
        None => match path.start.labels.first() {
            Some(label) => {
                let indexed = path.start.properties.as_ref().and_then(|props| {
                    props.iter().find_map(|(k, v)| {
                        if matches!(v, PropertyValue::Null) {
                            return None;
                        }
                        store
                            .property_index
                            .get_index(label, k)
                            .map(|idx| idx.read().unwrap().get(v))
                    })
                });
                match indexed {
                    Some(ids) => ids,
                    None => store.get_nodes_by_label(label).iter().map(|n| n.id).collect(),
                }
            }
            None => store.all_nodes().iter().map(|n| n.id).collect(),
        },
    };
    for start_id in start_candidates {
        if !exists_node_matches(store, start_id, &path.start) {
            continue;
        }
        let mut bindings = record.clone();
        if let Some(var) = path.start.variable.as_deref() {
            bindings.bind(var.to_string(), Value::NodeRef(start_id));
        }
        let path_start = (start_id, visited_edges.len());
        if exists_match_segment(path, 0, start_id, path_start, &bindings, visited_edges, filter, rest, sink, store)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check a node against a pattern's labels and inline property constraints.
pub(super) fn exists_node_matches(
    store: &GraphStore,
    id: NodeId,
    pat: &crate::query::ast::NodePattern,
) -> bool {
    let node = match store.get_node(id) {
        Some(n) => n,
        None => return false,
    };
    if !pat.labels.iter().all(|l| node.labels.contains(l)) {
        return false;
    }
    if let Some(props) = &pat.properties {
        // Columnar store first, sparse map as fallback. Reading only `node.properties`
        // made every inline constraint inside EXISTS { } fail on a columnar graph — and
        // after a snapshot import that map is *always* empty (ADR-021), so EXISTS matched
        // nothing at all on imported data while the equivalent WHERE inside the subquery
        // worked (#346).
        let idx = id.as_u64() as usize;
        let matches_all = props.iter().all(|(k, v)| {
            match store.node_columns.get_property(idx, k) {
                PropertyValue::Null => node.properties.get(k).is_some_and(|pv| pv == v),
                col => &col == v,
            }
        });
        if !matches_all {
            return false;
        }
    }
    true
}

/// Is the pinned-endpoint lookup in `exists_for_each_neighbor` on?
///
/// A kill switch, not a tuning knob. It exists so the change can be measured
/// against its own absence on one binary and one loaded graph, rather than
/// against a second build on a second load where the difference could be
/// anything. `SAMYAMA_EXISTS_PIN_LOOKUP=0` takes the walk.
pub(super) fn pinned_lookup_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SAMYAMA_EXISTS_PIN_LOOKUP").as_deref() != Ok("0"))
}

/// Visit the neighbours of `node` reachable by an edge matching `edge_pat`.
///
/// This used to build a `Vec<(Edge, NodeId)>`: it fetched **every** edge
/// incident to the node in the pattern's direction — all types, both
/// directions for `-[:R]-` — cloned each one whole (an owned `Edge` carries its
/// type string and its whole property map), and only then filtered by type and
/// applied the pinned-target check.
///
/// For LDBC IS7 that is `EXISTS { MATCH (op)-[:KNOWS]-(author) }` evaluated per
/// output row, where `op` is a Person with a few hundred incident edges of
/// which ~20 are `:KNOWS`, and exactly one can satisfy the pinned `author`. It
/// cost 95% of IS7 — 0.56 ms of 0.59 at SF1, and IS7 is 26.8 ms at SF10 against
/// FalkorDB's 0.66 on the same host (#618).
///
/// `ExpandOperator` has walked adjacency this way since #520; the `EXISTS`
/// evaluator simply never inherited it. Type ids are resolved once, the pin and
/// the isomorphism check run inside the walk, and the `Edge` is materialised
/// only for a survivor whose pattern actually needs it — an edge variable to
/// bind or an edge property to test.
///
/// `visit` returns `Ok(true)` to stop the walk; the return value says whether
/// it did.
pub(super) fn exists_for_each_neighbor(
    store: &GraphStore,
    node: NodeId,
    edge_pat: &crate::query::ast::EdgePattern,
    pinned_target: Option<NodeId>,
    visited_edges: &[crate::graph::EdgeId],
    mut visit: impl FnMut(crate::graph::EdgeId, NodeId) -> ExecutionResult<bool>,
) -> ExecutionResult<bool> {
    // `None` means "no type filter". A named type the graph has never seen
    // contributes no id, so the resolved set is empty and matches nothing --
    // which is correct, and is why the two cases are kept apart (#520).
    let type_ids: Option<Vec<u16>> = if edge_pat.types.is_empty() {
        None
    } else {
        Some(
            edge_pat
                .types
                .iter()
                .filter_map(|t| store.edge_type_id(&EdgeType::new(t.as_str())))
                .collect(),
        )
    };
    let type_filter = type_ids.as_deref();

    // Only a pattern that names edge properties needs the edge itself here.
    let edge_props = edge_pat.properties.as_ref();

    let mut stop = false;
    let mut err: Option<ExecutionError> = None;
    let mut keep = |eid: crate::graph::EdgeId, other: NodeId, stop: &mut bool, err: &mut Option<ExecutionError>| {
        if *stop || err.is_some() {
            return;
        }
        if let Some(target) = pinned_target {
            if other != target {
                return;
            }
        }
        if visited_edges.contains(&eid) {
            return;
        }
        if let Some(props) = edge_props {
            if !store.has_edge(eid)
                || !props.iter().all(|(k, v)| PropertyValue::matches_stored(store.edge_property(eid, k).as_ref(), v))
            {
                return;
            }
        }
        match visit(eid, other) {
            Ok(true) => *stop = true,
            Ok(false) => {}
            Err(e) => *err = Some(e),
        }
    };

    // A pinned far end makes this hop an existence test between two nodes that
    // are both already known, and such a test should not cost the degree of
    // either one. The walk below reads every neighbour of `node` and discards
    // all but `target`, which for BI-11 means reading a Tag's entire
    // popularity -- millions of HAS_TAG edges at SF10 -- to answer whether one
    // specific Post is among them. Looking the edge up instead makes the
    // answer independent of how popular either endpoint is (#1071).
    //
    // Direction is written relative to `node`, so an outgoing hop is looked up
    // from `node` and an incoming one from `target`.
    if let Some(target) = pinned_target.filter(|_| pinned_lookup_enabled()) {
        let mut probe = |from: NodeId, to: NodeId, stop: &mut bool, err: &mut Option<ExecutionError>| {
            store.for_each_edge_between_typed(from, to, type_filter, |eid| {
                keep(eid, target, stop, err);
                *stop || err.is_some()
            });
        };
        if matches!(edge_pat.direction, Direction::Outgoing | Direction::Both) {
            probe(node, target, &mut stop, &mut err);
        }
        // A self-relationship is incident to its node twice; under `Both` the
        // outgoing probe has already taken it, exactly as in the walk below.
        if matches!(edge_pat.direction, Direction::Incoming | Direction::Both)
            && !(matches!(edge_pat.direction, Direction::Both) && target == node)
        {
            probe(target, node, &mut stop, &mut err);
        }
        return match err {
            Some(e) => Err(e),
            None => Ok(stop),
        };
    }

    if matches!(edge_pat.direction, Direction::Outgoing | Direction::Both) {
        store.for_each_outgoing_neighbor(node, type_filter, |target, eid| {
            keep(eid, target, &mut stop, &mut err);
        });
    }
    if matches!(edge_pat.direction, Direction::Incoming | Direction::Both) {
        store.for_each_incoming_neighbor(node, type_filter, |source, eid| {
            // A self-relationship is incident to its node twice. Undirected
            // matching traverses each relationship once, so the outgoing walk
            // above has already taken it (#640).
            if matches!(edge_pat.direction, Direction::Both) && source == node {
                return;
            }
            keep(eid, source, &mut stop, &mut err);
        });
    }
    match err {
        Some(e) => Err(e),
        None => Ok(stop),
    }
}

/// Match `path.segments[seg_idx..]` starting from `current`. Once every segment
/// is consumed, the inner WHERE is evaluated with all subquery variables bound.
/// `rest` is the EXISTS's patterns after this one; the match continues into
/// them once this path is complete (#1244).
#[allow(clippy::too_many_arguments)]
pub(super) fn exists_match_segment(
    path: &crate::query::ast::PathPattern,
    seg_idx: usize,
    current: NodeId,
    path_start: (NodeId, usize),
    bindings: &Record,
    visited_edges: &[crate::graph::EdgeId],
    filter: Option<&Expression>,
    rest: &[crate::query::ast::PathPattern],
    sink: &MatchSink<'_>,
    store: &GraphStore,
) -> ExecutionResult<bool> {
    if seg_idx == path.segments.len() {
        // `p = (a)-...->(b)`: the path is complete, so bind it before the next
        // pattern, the WHERE or a projection reads it (#1243).
        if let Some(pv) = path.path_variable.as_deref() {
            let mut with_path = bindings.clone();
            with_path.bind(pv.to_string(), walked_path(store, path_start, visited_edges));
            return exists_start_paths(rest, &with_path, visited_edges, filter, sink, store);
        }
        return exists_start_paths(rest, bindings, visited_edges, filter, sink, store);
    }

    let segment = &path.segments[seg_idx];
    let (min_hops, max_hops) = match &segment.edge.length {
        Some(len) => (
            len.min.unwrap_or(1),
            len.max.unwrap_or(EXISTS_UNBOUNDED_MAX_HOPS),
        ),
        None => (1, 1),
    };

    exists_expand_hops(
        path, seg_idx, current, path_start, 0, min_hops, max_hops, bindings, visited_edges, filter, rest, sink, store,
    )
}

/// Expand a single segment, which spans several hops for a variable-length
/// pattern. Backtracks across every legal hop count in `min_hops..=max_hops`.
#[allow(clippy::too_many_arguments)]
pub(super) fn exists_expand_hops(
    path: &crate::query::ast::PathPattern,
    seg_idx: usize,
    current: NodeId,
    path_start: (NodeId, usize),
    depth: usize,
    min_hops: usize,
    max_hops: usize,
    bindings: &Record,
    visited_edges: &[crate::graph::EdgeId],
    filter: Option<&Expression>,
    rest: &[crate::query::ast::PathPattern],
    sink: &MatchSink<'_>,
    store: &GraphStore,
) -> ExecutionResult<bool> {
    let segment = &path.segments[seg_idx];

    // This hop count is a legal length for the segment — try to close it here.
    if depth >= min_hops && exists_node_matches(store, current, &segment.node) {
        // If this segment's variable is already bound — by the outer query or by
        // an earlier segment — the position must be that exact node.
        let pinned_ok = match segment.node.variable.as_deref().and_then(|v| bindings.get(v)) {
            Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => *id == current,
            Some(_) => false,
            None => true,
        };
        if pinned_ok {
            let mut next = bindings.clone();
            if let Some(var) = segment.node.variable.as_deref() {
                next.bind(var.to_string(), Value::NodeRef(current));
            }
            if exists_match_segment(
                path, seg_idx + 1, current, path_start, &next, visited_edges, filter, rest, sink, store,
            )? {
                return Ok(true);
            }
        }
    }

    if depth >= max_hops {
        return Ok(false);
    }

    // If the node this segment lands on is *already bound* and the segment is a
    // single hop, only that node can close it. Recursing into every neighbour
    // and rejecting them one level down is the same answer at O(degree) cost —
    // and it clones the binding record per neighbour to get there.
    //
    // LDBC BI-11 is the case that makes this matter: `(t)<-[:HAS_TAG]-(post)`
    // with `post` bound walks every node carrying that tag, ~250 of them on
    // SF1, for each of ~1.19M outer rows (#681).
    //
    // Restricted to single-hop segments deliberately: in a variable-length
    // segment the pin applies to the far end, not to the intermediate
    // positions this loop is walking through, so filtering here would cut off
    // legitimate paths.
    let pinned_target: Option<NodeId> = if max_hops == 1 {
        match segment.node.variable.as_deref().and_then(|v| bindings.get(v)) {
            Some(Value::NodeRef(id)) | Some(Value::Node(id, _)) => Some(*id),
            _ => None,
        }
    } else {
        None
    };

    // The pin and the isomorphism check happen inside the walk, before any
    // allocation: a neighbour that cannot close the segment costs a comparison
    // rather than an `Edge` clone and a record clone.
    exists_for_each_neighbor(
        store,
        current,
        &segment.edge,
        pinned_target,
        visited_edges,
        |eid, neighbor| {
            let mut next_visited = visited_edges.to_vec();
            next_visited.push(eid);

            let mut next = bindings.clone();
            if let Some(var) = segment.edge.variable.as_deref() {
                // Only a pattern that binds the edge needs it materialised --
                // as a reference: `get_edge` copied its whole property map to
                // hand over three fields (#1190).
                if let Some(r) = edge_ref(store, eid) {
                    next.bind(var.to_string(), r);
                }
            }

            exists_expand_hops(
                path,
                seg_idx,
                neighbor,
                path_start,
                depth + 1,
                min_hops,
                max_hops,
                &next,
                &next_visited,
                filter,
                rest,
                sink,
                store,
            )
        },
    )
}

/// The path a pattern walked: its start node, then each relationship in the
/// order it was taken and the node it led to. The walk appends as it goes, so
/// `visited_edges[from..]` are exactly this path's relationships (#1243).
pub(super) fn walked_path(store: &GraphStore, path_start: (NodeId, usize), visited_edges: &[crate::graph::EdgeId]) -> Value {
    let (start, from) = path_start;
    let edges: Vec<crate::graph::EdgeId> = visited_edges[from..].to_vec();
    let mut nodes = Vec::with_capacity(edges.len() + 1);
    let mut at = start;
    nodes.push(at);
    for &eid in &edges {
        if let Some((source, target)) = store.get_edge_endpoints(eid) {
            at = if source == at { target } else { source };
        }
        nodes.push(at);
    }
    Value::Path { nodes, edges }
}

/// Evaluate list comprehension: [x IN list WHERE cond | expr]
pub(super) fn eval_list_comprehension(
    variable: &str,
    list_expr: &Expression,
    filter: Option<&Expression>,
    map_expr: &Expression,
    record: &Record,
    store: &GraphStore,
) -> ExecutionResult<Value> {
    let list_val = eval_expression(list_expr, record, store)?;

    // `as_list_items` rather than an `Array` match: an all-float list literal
    // parses as a `Vector`, and returning the empty list for it made a
    // comprehension over one silently produce nothing (#605).
    // A list holding **entities** is a `Value::List`, not a `PropertyValue`
    // list — a PropertyValue list cannot hold a node or relationship. So
    // `[x IN [r, 1] | type(x)]` fell to the catch-all and returned `[]`:
    // an empty list where a TypeError belongs, and indistinguishable from a
    // comprehension that legitimately filtered everything out (#799).
    let items: Vec<Value> = match list_val {
        Value::Property(ref p) if p.as_list_items().is_some() => p
            .as_list_items()
            .unwrap()
            .into_iter()
            .map(Value::Property)
            .collect(),
        Value::List(items) => items,
        // Null in, null out. Anything else is not a list at all, and saying so
        // beats returning an empty one.
        Value::Null | Value::Property(PropertyValue::Null) => {
            return Ok(Value::Property(PropertyValue::Null))
        }
        other => {
            return Err(ExecutionError::TypeError(format!(
                "a list comprehension needs a list, not {}",
                type_name_of(&other)
            )))
        }
    };

    let mut result = Vec::new();
    for item in items {
        let mut inner_record = record.clone();
        inner_record.bind(variable.to_string(), item);

        // Apply filter
        if let Some(f) = filter {
            let cond = eval_expression(f, &inner_record, store)?;
            if !matches!(cond, Value::Property(PropertyValue::Boolean(true))) {
                continue;
            }
        }

        // Apply map expression
        result.push(eval_expression(map_expr, &inner_record, store)?);
    }

    // A projection that yields **entities** stays a `Value::List`.
    //
    // Every mapped value used to be forced into a `PropertyValue`, and anything
    // that is not one -- a node, a relationship, a path, a nested entity list --
    // became `Null`. So `[x IN collect(p) | head(nodes(x))]` answered
    // `[null, null]` where two nodes belong: a list of the right length, full of
    // nothing, which no caller can distinguish from a projection that
    // legitimately produced nulls (#863).
    //
    // #800 fixed the *input* side of this same distinction -- a list holding
    // entities is a `Value::List`, not a `PropertyValue` -- and left the output
    // side converting them away.
    //
    // A list of plain property values still comes back as `PropertyValue::Array`,
    // because that is what every existing caller of a comprehension expects and
    // what the storage layer can hold.
    if result.iter().all(|v| matches!(v, Value::Property(_))) {
        let props = result
            .into_iter()
            .map(|v| match v {
                Value::Property(p) => p,
                _ => unreachable!("checked above"),
            })
            .collect();
        return Ok(Value::Property(PropertyValue::Array(props)));
    }
    Ok(Value::List(result))
}

/// Evaluate predicate functions: all(x IN list WHERE pred), any(...), none(...), single(...)
pub(super) fn eval_predicate_function(
    name: &str,
    variable: &str,
    list_expr: &Expression,
    predicate: &Expression,
    record: &Record,
    store: &GraphStore,
) -> ExecutionResult<Value> {
    let list_val = eval_expression(list_expr, record, store)?;
    // A list that holds entities is a `Value::List`; only a list of plain
    // property values is a `PropertyValue`. Matching on the latter alone meant
    // `any(x IN nodes WHERE ...)` fell through to `false` for every quantifier,
    // silently — the caller gets a boolean it will branch on rather than an
    // error it would notice (Quantifier1-4, scenarios 8 and 9).
    let items: Vec<Value> = match list_val {
        Value::Property(ref p) if p.as_list_items().is_some() => p
            .as_list_items()
            .unwrap()
            .into_iter()
            .map(Value::Property)
            .collect(),
        Value::List(items) => items,
        _ => return Ok(Value::Property(PropertyValue::Boolean(false))),
    };

    // Quantifiers are **three-valued**: a predicate that evaluates to null on
    // some element makes the answer null unless the elements that *did* decide
    // already settle it (#826).
    //
    // Counting nulls as "not true" -- which is what tracking only `true_count`
    // does -- collapses the third value into `false`, and `false` is a
    // perfectly usable answer that the caller will branch on:
    //
    //     any(x IN [0, null] WHERE x = 2)     null, was false
    //     all(x IN [2, null] WHERE x = 2)     null, was false
    //     single(x IN [2, null] WHERE x = 2)  null, was true
    //
    // The last one is the worst of the three: it flips to the *opposite*
    // certainty rather than to a weaker one.
    let mut true_count = 0usize;
    let mut false_count = 0usize;
    let mut unknown = false;
    for item in &items {
        let mut inner_record = record.clone_with_capacity(1);
        inner_record.bind(variable.to_string(), item.clone());
        match eval_expression(predicate, &inner_record, store)? {
            Value::Property(PropertyValue::Boolean(true)) => true_count += 1,
            Value::Property(PropertyValue::Boolean(false)) => false_count += 1,
            Value::Property(PropertyValue::Null) | Value::Null => unknown = true,
            // A predicate that is neither boolean nor null keeps its existing
            // treatment. Cypher would raise here; making that change without a
            // scenario to check it against would be guessing.
            _ => false_count += 1,
        }
    }

    // Each quantifier has one outcome it can be *certain* of from a single
    // element. Reaching it beats an unknown; failing to reach it does not,
    // because the unknown elements could have supplied it.
    let decided = match name {
        "all" => (false_count > 0).then_some(false),
        "any" => (true_count > 0).then_some(true),
        "none" => (true_count > 0).then_some(false),
        // `single` is the one that can be settled by *either* certainty:
        // two trues rule it out no matter what the unknowns hold.
        "single" => (true_count > 1).then_some(false),
        _ => Some(false),
    };
    let result = match decided {
        Some(v) => PropertyValue::Boolean(v),
        None if unknown => PropertyValue::Null,
        None => PropertyValue::Boolean(match name {
            "all" => true,
            "any" => false,
            "none" => true,
            "single" => true_count == 1,
            _ => false,
        }),
    };
    Ok(Value::Property(result))
}

/// Evaluate reduce(acc = init, x IN list | expr)
pub(super) fn eval_reduce(
    accumulator: &str,
    init: &Expression,
    variable: &str,
    list_expr: &Expression,
    expression: &Expression,
    record: &Record,
    store: &GraphStore,
) -> ExecutionResult<Value> {
    let init_val = eval_expression(init, record, store)?;
    let list_val = eval_expression(list_expr, record, store)?;
    // See the note in `eval_list_comprehension`: an all-float list literal is a
    // `Vector`, and giving up here returned the seed unchanged (#605).
    //
    // A list holding **entities** is a `Value::List`, and it fell into the same
    // give-up arm: `reduce(acc = 0, x IN nodes(p) | acc + 1)` returned **0** for
    // a two-node path. The seed is a legitimate answer for an empty list, so
    // nothing distinguishes "nothing to fold" from "I did not recognise your
    // list" (#863).
    let items: Vec<Value> = match list_val {
        Value::Property(ref p) if p.as_list_items().is_some() => p
            .as_list_items()
            .unwrap()
            .into_iter()
            .map(Value::Property)
            .collect(),
        Value::List(items) => items,
        _ => return Ok(init_val),
    };

    let mut acc = init_val;
    for item in items {
        let mut inner_record = record.clone();
        inner_record.bind(accumulator.to_string(), acc);
        inner_record.bind(variable.to_string(), item);
        acc = eval_expression(expression, &inner_record, store)?;
    }
    Ok(acc)
}

/// Evaluate a pattern comprehension: `[(a)-[:REL]->(b) WHERE cond | expr]`.
///
/// The pattern is matched by the walker EXISTS and COUNT use, and the
/// projection is collected once per complete match (#1243). The comprehension
/// used to have a walker of its own that expanded one hop per segment from the
/// start node:
/// - a multi-hop pattern lost every later variable ("Variable not found");
/// - `*`, `*1..3` and `*3..3` were all one hop;
/// - a target the row had already bound was rebound;
/// - a named path held one relationship.
pub(super) fn eval_pattern_comprehension(
    pattern: &Pattern,
    filter: Option<&Expression>,
    projection: &Expression,
    record: &Record,
    store: &GraphStore,
) -> ExecutionResult<Value> {
    // `Vec<Value>`, not `Vec<PropertyValue>`: `[p = (n)-->() | p]` projects
    // *paths*, and a `PropertyValue` cannot hold one (#662).
    let out = std::cell::RefCell::new(Vec::new());
    exists_start_paths(&pattern.paths, record, &[], filter, &MatchSink::Collect { projection, out: &out }, store)?;
    let results = out.into_inner();

    // Kept as a `PropertyValue::Array` when every element is a scalar, which
    // is what it always was; only a comprehension projecting entities needs
    // the wider shape.
    if results.iter().all(|v| matches!(v, Value::Property(_))) {
        let scalars = results
            .into_iter()
            .map(|v| match v {
                Value::Property(p) => p,
                _ => PropertyValue::Null,
            })
            .collect();
        return Ok(Value::Property(PropertyValue::Array(scalars)));
    }
    Ok(Value::List(results))
}

/// Evaluate a boolean predicate expression standalone (for parallel batch filtering).
/// Creates a temporary FilterOperator per call — no shared mutable state.
pub fn eval_predicate_standalone(predicate: &Expression, record: &Record, store: &GraphStore) -> ExecutionResult<bool> {
    // NullScan: produces nothing, never called — just satisfies the OperatorBox type
    struct NullScan;
    impl PhysicalOperator for NullScan {
        fn next(&mut self, _: &GraphStore) -> ExecutionResult<Option<Record>> { Ok(None) }
        fn reset(&mut self) {}
    }
    let evaluator = FilterOperator::new(Box::new(NullScan), predicate.clone());
    evaluator.evaluate_predicate(record, store)
}

/// Extract a node id from an evaluated value, whether it arrived materialized or as a
/// late-materialization reference (ADR-012).
pub(super) fn value_node_id(v: &Value) -> Option<NodeId> {
    match v {
        Value::Node(id, _) => Some(*id),
        Value::NodeRef(id) => Some(*id),
        _ => None,
    }
}

/// `left IN right`, where `right` is any value that reads as a list.
///
/// Two things the previous `arr.contains(&left)` got wrong. It rejected a
/// `Vector`, which is what an all-float list literal parses as (#605). And it
/// compared with `PartialEq`, so `7.0 IN [7, 99]` was false even though
/// `p.score = 7` matches a float 7.0 -- `IN` disagreed with `=` about whether
/// an integer and a float can be equal.
pub(super) fn eval_in_list(left: &PropertyValue, right: &PropertyValue) -> Option<PropertyValue> {
    // `x IN null` is null, as any comparison with null is (TCK Null3 [4]).
    // Null is not a list, so it raised "IN requires a list on the right".
    if matches!(right, PropertyValue::Null) {
        return Some(PropertyValue::Null);
    }
    let items = right.as_list_items()?;
    let numeric = |p: &PropertyValue| -> Option<f64> {
        match p {
            PropertyValue::Integer(i) => Some(*i as f64),
            PropertyValue::Float(f) => Some(*f),
            _ => None,
        }
    };
    // Cypher's IN is three-valued, and the answers that are neither true nor
    // false are where it gets interesting:
    //
    //   null IN [null]            null   -- nothing can be known about it
    //   4 IN [1, null, 3]         null   -- the null might have been the 4
    //   1 IN [1, null]            true   -- a definite match wins regardless
    //   null IN []                false  -- nothing to compare with at all
    //   [1] IN [[1, null]]        false  -- different lengths cannot be equal
    //   [1, 2] IN [[null, 'foo']] false  -- position 1 settles it
    //
    // `PartialEq` on `PropertyValue` is derived, so `Null == Null` is `true`
    // and the first of these answered `true` while the second answered
    // `false`. Both are values a caller will branch on, which makes this worse
    // than an error (#647).
    //
    // The last two are why "does either side contain a null" is not the rule:
    // a null makes a comparison unknown only when the comparison would
    // otherwise have to look at it. A length mismatch, or a definite
    // difference at any other position, settles the answer without ever
    // reaching the null.

    /// Cypher equality, three-valued: `None` means unknown.
    fn eq3(a: &PropertyValue, b: &PropertyValue) -> Option<bool> {
        match (a, b) {
            (PropertyValue::Null, _) | (_, PropertyValue::Null) => None,
            (PropertyValue::Array(x), PropertyValue::Array(y)) => {
                if x.len() != y.len() {
                    return Some(false);
                }
                let mut unknown = false;
                for (i, j) in x.iter().zip(y.iter()) {
                    match eq3(i, j) {
                        // One definite difference is enough, whatever else the
                        // lists contain.
                        Some(false) => return Some(false),
                        None => unknown = true,
                        Some(true) => {}
                    }
                }
                if unknown { None } else { Some(true) }
            }
            (PropertyValue::Map(x), PropertyValue::Map(y)) => {
                if x.len() != y.len() || !x.keys().all(|k| y.contains_key(k)) {
                    return Some(false);
                }
                let mut unknown = false;
                for (key, xv) in x.iter() {
                    match y.get(key).map(|yv| eq3(xv, yv)) {
                        Some(Some(false)) | None => return Some(false),
                        Some(None) => unknown = true,
                        Some(Some(true)) => {}
                    }
                }
                if unknown { None } else { Some(true) }
            }
            _ => {
                if a == b {
                    return Some(true);
                }
                // 1 and 1.0 are the same number.
                let as_f64 = |p: &PropertyValue| -> Option<f64> {
                    match p {
                        PropertyValue::Integer(i) => Some(*i as f64),
                        PropertyValue::Float(f) => Some(*f),
                        _ => None,
                    }
                };
                Some(match (as_f64(a), as_f64(b)) {
                    (Some(x), Some(y)) => x == y,
                    _ => false,
                })
            }
        }
    }

    let mut unknown = false;
    for item in items.iter() {
        match eq3(left, item) {
            Some(true) => return Some(PropertyValue::Boolean(true)),
            Some(false) => {}
            None => unknown = true,
        }
    }

    // An empty list falls out of this as `false`, which is what Cypher says:
    // with nothing to compare against there is nothing undecidable.
    Some(if unknown {
        PropertyValue::Null
    } else {
        PropertyValue::Boolean(false)
    })
}

/// Property names in a stable order.
///
/// Lexicographic: stable, what a reader expects, and cheap over the handful of
/// keys a node or map has (#577).
/// Labels, sorted, as a list of strings.
///
/// `Node::labels` is a `HashSet`, whose iteration order varies per process
/// because `RandomState` seeds each one differently. Returning it raw made
/// `labels(n)` answer `['L','B']` on one run and `['B','L']` on the next for
/// the same node — two identical queries over identical data producing
/// different rows, which is the determinism requirement (LANG-14) failing in
/// the smallest possible way. It surfaced as a TCK scenario that passed or
/// failed depending on the run.
///
/// Sorted rather than insertion-ordered because insertion order is not
/// recorded anywhere: a set has no order to preserve, and inventing one that
/// survives a snapshot round trip would be a storage change. Sorted is
/// deterministic, and it is the same contract `keys()` already offers.
pub(super) fn sorted_labels(node: &crate::graph::Node) -> Vec<PropertyValue> {
    let mut labels: Vec<&str> = node.labels.iter().map(|l| l.as_str()).collect();
    labels.sort_unstable();
    labels.into_iter().map(|l| PropertyValue::String(l.to_string())).collect()
}

pub(super) fn sorted_keys(mut keys: Vec<PropertyValue>) -> Vec<PropertyValue> {
    keys.sort_by(|a, b| match (a, b) {
        (PropertyValue::String(x), PropertyValue::String(y)) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    });
    keys
}

/// Ordering between two property values, or `None` when Cypher cannot order
/// them.
///
/// Cypher orders numbers against numbers, strings against strings, booleans
/// against booleans, and temporal values against their own kind. Anything else
/// is *unknown* — `0 > 'x'` is null, not false and not an error (#607).
///
/// This deliberately does not reuse `PropertyValue`'s `Ord`. That order is
/// total by design because it backs the B-tree property index, so it answers
/// every comparison confidently, including the ones Cypher says have no
/// answer. Using it for a query-level comparison is what turned "unknown" into
/// a definite `false`.
pub(crate) fn cypher_ordering(left: &PropertyValue, right: &PropertyValue) -> Option<std::cmp::Ordering> {
    use PropertyValue::*;
    match (left, right) {
        (Integer(l), Integer(r)) => Some(l.cmp(r)),
        (Float(l), Float(r)) => l.partial_cmp(r),
        (Integer(l), Float(r)) => (*l as f64).partial_cmp(r),
        (Float(l), Integer(r)) => l.partial_cmp(&(*r as f64)),
        (String(l), String(r)) => Some(l.cmp(r)),
        (Boolean(l), Boolean(r)) => Some(l.cmp(r)),
        (DateTime(l), DateTime(r)) => Some(l.cmp(r)),
        // A timestamp against a raw epoch integer stays comparable: this is
        // long-standing behaviour here and the two are the same quantity.
        (DateTime(l), Integer(r)) | (Integer(l), DateTime(r)) => Some(l.cmp(r)),
        (
            Duration { months: m1, days: d1, seconds: s1, nanos: n1 },
            Duration { months: m2, days: d2, seconds: s2, nanos: n2 },
        ) => Some(m1.cmp(m2).then(d1.cmp(d2)).then(s1.cmp(s2)).then(n1.cmp(n2))),

        // The five temporal types compare within their own kind (#689).
        //
        // This function is a *second* comparison path -- `cypher_order` in
        // `graph::property` is the other -- and its `_ => None` fallthrough
        // meant every new temporal type silently compared as null the moment
        // the constructors started producing them. Nine `Temporal7` scenarios
        // that had been passing went red, which is the duplicated-evaluator
        // shape this codebase keeps producing: patching the copy in front of
        // you fixes nothing.
        // Lists order **lexicographically**, then by length: `[1, 0] >= [1]`
        // is true because the shared prefix is equal and the left is longer.
        // There was no arm for this at all, so every list comparison fell to
        // `_ => None` and answered null (#855).
        //
        // A null at a position that has to be compared makes the answer
        // undecidable, which is what `None` means here. It is not reached by a
        // list that is merely *longer* than the other: `[1, null] >= [1]` is
        // decided by the length, the null never compared.
        (Array(l), Array(r)) => {
            for (a, b) in l.iter().zip(r.iter()) {
                if matches!(a, Null) || matches!(b, Null) {
                    return None;
                }
                match cypher_ordering(a, b) {
                    Some(std::cmp::Ordering::Equal) => continue,
                    other => return other,
                }
            }
            Some(l.len().cmp(&r.len()))
        }
        (Date(l), Date(r)) => Some(l.cmp(r)),
        (LocalTime(l), LocalTime(r)) => Some(l.cmp(r)),
        (
            Time { nanos: n1, offset_seconds: o1 },
            Time { nanos: n2, offset_seconds: o2 },
        ) => Some(
            (n1 - (*o1 as i64) * 1_000_000_000).cmp(&(n2 - (*o2 as i64) * 1_000_000_000)),
        ),
        (LocalDateTime { secs: s1, nanos: n1 }, LocalDateTime { secs: s2, nanos: n2 }) => {
            Some(s1.cmp(s2).then(n1.cmp(n2)))
        }
        (
            ZonedDateTime { secs: s1, nanos: n1, .. },
            ZonedDateTime { secs: s2, nanos: n2, .. },
        ) => Some(s1.cmp(s2).then(n1.cmp(n2))),

        // Cross-kind temporal comparison is null in Cypher, not an ordering:
        // "is this date greater than that time" has no answer. Falls through
        // to `None` below, which is that null -- spelled out here because the
        // wildcard is exactly what hid the bug above.
        _ => None,
    }
}

/// `STARTS WITH` / `ENDS WITH` / `CONTAINS` over one pair of operands.
///
/// Two strings answer the question; anything else is null. Cypher does not
/// treat `1 STARTS WITH 'a'` as a caller error — the TCK asks for all 36
/// pairings from `[1, 3.14, true, [], {}, null]` and expects null for every
/// one (String8/9/10 scenario 8).
///
/// This exists because the comparison was implemented twice and both copies
/// had independently settled on raising instead. Both now call here.

/// The map a temporal constructor was handed, whichever shape it arrived in.
///
/// A map *literal* containing variables evaluates to `Value::Map`, not
/// `Value::Property(PropertyValue::Map)` — so `datetime({date: d, time: t})`
/// never matched the map arm and fell through to "requires a string or map
/// argument". That is 174 `Temporal3` scenarios: the selection form was
/// implemented and unreachable through the shape the executor actually
/// produces (#772).
pub(super) fn temporal_arg_map(v: &Value) -> Option<std::collections::HashMap<String, PropertyValue>> {
    match v {
        Value::Property(PropertyValue::Map(m)) => Some(m.clone()),
        Value::Map(entries) => {
            let mut out = std::collections::HashMap::new();
            for (k, val) in entries {
                match val {
                    Value::Property(p) => { out.insert(k.clone(), p.clone()); }
                    Value::Null => { out.insert(k.clone(), PropertyValue::Null); }
                    // A node or a path inside a temporal map is not something
                    // to coerce; leave it out so the component reader reports
                    // the missing field rather than inventing a value.
                    _ => {}
                }
            }
            Some(out)
        }
        _ => None,
    }
}

/// Days-since-epoch of any temporal value that has a date part.
///
/// `None` for `LocalTime`/`Time`, which genuinely have no date — the caller
/// turns that into a type error rather than substituting the epoch, because a
/// substituted 1970-01-01 reads as a real answer (#689).
pub(super) fn date_part_of(v: &PropertyValue) -> Option<i64> {
    match v {
        PropertyValue::Date(d) => Some(*d),
        PropertyValue::LocalDateTime { secs, .. } => Some(secs.div_euclid(86_400)),
        PropertyValue::ZonedDateTime { secs, offset_seconds, .. } => {
            Some((secs + *offset_seconds as i64).div_euclid(86_400))
        }
        PropertyValue::DateTime(ms) => Some(ms.div_euclid(86_400_000)),
        _ => None,
    }
}

/// Split a (days-since-epoch, nanoseconds-of-day) pair into the
/// (seconds, nanos) a `LocalDateTime` or `ZonedDateTime` stores.
///
/// Computing `days * 86_400 * 1_000_000_000` first **overflows i64**: that
/// product spans only about ±292 years from 1970, so `year: 1` silently became
/// 1754 and `year: 9999` became 1815. Well-formed date-times, wrapped.
///
/// Seconds are the wider unit and cover ±292 *billion* years, so the days go
/// through seconds and only the sub-day remainder is ever counted in
/// nanoseconds (#814).
pub(super) fn day_and_nanos_to_secs(days: i64, nanos_of_day: i64) -> (i64, u32) {
    let secs = days * 86_400 + nanos_of_day.div_euclid(1_000_000_000);
    (secs, nanos_of_day.rem_euclid(1_000_000_000) as u32)
}


/// Apply a map's date components on top of an already-selected date.
///
/// `{date: other, day: 28}` keeps `other`'s year and month and replaces the
/// day; `{date: other, ordinalDay: 28}` replaces the whole day-of-year, so it
/// moves the month too. The four spellings do not mix — naming `ordinalDay`
/// means the calendar fields are not consulted — which is why this dispatches
/// on which keys are present rather than defaulting each field.
pub(super) fn apply_date_overrides(
    base: i64,
    map: &std::collections::HashMap<String, PropertyValue>,
) -> Result<i64, ExecutionError> {
    use crate::graph::civil;
    const KEYS: &[&str] = &[
        "year", "month", "day", "ordinalDay", "week", "dayOfWeek", "quarter", "dayOfQuarter",
    ];
    if !KEYS.iter().any(|k| map.contains_key(*k)) {
        return Ok(base);
    }
    let (cur_year, cur_month, cur_day) = civil::civil_from_days(base);
    let g = |k: &str| map.get(k).and_then(|v| v.as_integer());
    // A component outside u32 is no valid month, week or day; 0 makes the
    // validated constructors refuse it rather than wrap it.
    let small = |v: i64| u32::try_from(v).unwrap_or(0);
    let year = g("year").unwrap_or(cur_year);

    let out = if let Some(ord) = g("ordinalDay") {
        civil::from_yo(year, small(ord))
            .ok_or_else(|| ExecutionError::RuntimeError(format!("invalid ordinalDay {ord}")))?
    } else if map.contains_key("week") || map.contains_key("dayOfWeek") {
        // In a week date the year is the **ISO week year**, which is not the
        // calendar year near a year boundary: 1816-12-30 is a Monday belonging
        // to 1817-W01, so `{date: date('1816-12-30'), week: 2}` is in January
        // 1817. Defaulting to `cur.year()` sent it to 1816-W02, eleven and a
        // half months early -- a real date, in the wrong year (#851).
        //
        // An explicit `year` still wins, and is likewise read as the week year:
        // `{date: date('1816-12-31'), year: 1817, week: 2}` is 1817-W02.
        let (cur_week_year, cur_week) = civil::iso_week(base);
        let week_year = g("year").unwrap_or(cur_week_year);
        let week = g("week").unwrap_or(cur_week as i64);
        let dow = g("dayOfWeek").unwrap_or(civil::weekday(base) as i64);
        civil::from_isoywd(week_year, small(week), small(dow))
            .ok_or_else(|| ExecutionError::RuntimeError(format!("invalid week date {week_year}-W{week}-{dow}")))?
    } else if map.contains_key("quarter") || map.contains_key("dayOfQuarter") {
        let q = g("quarter").unwrap_or(((cur_month - 1) / 3 + 1) as i64);
        // The day within the quarter defaults to the **current** one, exactly
        // as `week`/`dayOfWeek` above default from `cur`. Defaulting to 1 made
        // `{date: <1984-11-11>, quarter: 3}` answer 1984-07-01 instead of
        // 1984-08-11: an override that names one component silently reset two
        // others, and the result is a perfectly ordinary date (#838).
        let cur_quarter_start =
            civil::days_from_civil(cur_year, ((cur_month - 1) / 3) * 3 + 1, 1);
        let cur_day_of_quarter = base - cur_quarter_start + 1;
        let d = g("dayOfQuarter").unwrap_or(cur_day_of_quarter);
        let start = (1..=4)
            .contains(&q)
            .then(|| civil::from_ymd(year, ((q - 1) * 3 + 1) as u32, 1))
            .flatten()
            .ok_or_else(|| ExecutionError::RuntimeError(format!("invalid quarter {q}")))?;
        start
            .checked_add(d - 1)
            .ok_or_else(|| ExecutionError::RuntimeError(format!("invalid dayOfQuarter {d}")))?
    } else {
        let month = g("month").unwrap_or(cur_month as i64);
        let day = g("day").unwrap_or(cur_day as i64);
        civil::from_ymd(year, small(month), small(day))
            .ok_or_else(|| ExecutionError::RuntimeError(format!("invalid date {year}-{month}-{day}")))?
    };
    Ok(out)
}

/// Apply a map's clock components on top of an already-selected time.
///
/// Replaces only the fields named: `{time: t, second: 42}` keeps the hour,
/// minute and fraction from `t`. The three sub-second components are additive
/// with each other and together replace the selected fraction only if any is
/// given — the same rule `compose_date_and_time` uses, kept in one place so
/// the two cannot drift (#802).
pub(super) fn apply_time_overrides(
    base: i64,
    map: &std::collections::HashMap<String, PropertyValue>,
) -> i64 {
    let g = |k: &str| map.get(k).and_then(|v| v.as_integer());
    let mut hour = base / 3_600_000_000_000;
    let mut minute = base / 60_000_000_000 % 60;
    let mut second = base / 1_000_000_000 % 60;
    let mut sub = base % 1_000_000_000;
    if let Some(v) = g("hour") { hour = v; }
    if let Some(v) = g("minute") { minute = v; }
    if let Some(v) = g("second") { second = v; }
    if ["millisecond", "microsecond", "nanosecond"].iter().any(|k| map.contains_key(*k)) {
        sub = g("millisecond").unwrap_or(0) * 1_000_000
            + g("microsecond").unwrap_or(0) * 1_000
            + g("nanosecond").unwrap_or(0);
    }
    (hour * 3600 + minute * 60 + second) * 1_000_000_000 + sub
}



/// Nanoseconds-since-midnight of any temporal value that has a time part.
pub(super) fn time_part_of(v: &PropertyValue) -> Option<i64> {
    match v {
        PropertyValue::LocalTime(n) => Some(*n),
        PropertyValue::Time { nanos, .. } => Some(*nanos),
        PropertyValue::LocalDateTime { secs, nanos } => {
            Some(secs.rem_euclid(86_400) * 1_000_000_000 + *nanos as i64)
        }
        PropertyValue::ZonedDateTime { secs, nanos, offset_seconds, .. } => {
            let local = secs + *offset_seconds as i64;
            Some(local.rem_euclid(86_400) * 1_000_000_000 + *nanos as i64)
        }
        PropertyValue::DateTime(ms) => Some(ms.rem_euclid(86_400_000) * 1_000_000),
        _ => None,
    }
}

/// The date and time a composite constructor's map describes.
///
/// Handles both the component form (`{year, month, day, hour, ...}`) and the
/// *selection* form (`{date: d, time: t}`), which Cypher allows and which the
/// TCK's Temporal3 exercises heavily. A map may mix them: `{date: d, hour: 9}`
/// takes the date from `d` and the clock from the components.
pub(super) fn compose_date_and_time(
    map: &std::collections::HashMap<String, PropertyValue>,
) -> Result<(i64, i64), ExecutionError> {
    use crate::query::executor::temporal as tmp;

    // A selected value is the *base*; individual components then override
    // parts of it. `{date: d, time: t, second: 42}` keeps 12:31 from `t` and
    // replaces only the second -- reading the components as a whole clock
    // instead gives 00:00:42, which is a plausible-looking wrong answer.
    let base_date = map.get("date").or_else(|| map.get("datetime")).and_then(date_part_of);
    let base_time = map.get("time").or_else(|| map.get("datetime")).and_then(time_part_of);

    let mut days = match base_date {
        Some(d) => d,
        None if map.contains_key("year") => tmp::date_days(map)?,
        None => {
            return Err(ExecutionError::RuntimeError(
                "a date-time needs a date: give `year` or `date`".to_string(),
            ))
        }
    };

    // Date overrides on top of a selected date, through the same function
    // `date()` uses.
    //
    // This was a **second implementation** of the rule, and it tested for
    // `week`, `dayOfWeek`, `ordinalDay`, `quarter` and `dayOfQuarter` in its
    // condition and then handled only `year`/`month`/`day`. So
    // `localdatetime({date: date('1816-12-31'), week: 2})` entered the branch,
    // recomputed the same y/m/d it started with, and returned the date
    // unchanged -- a correct-looking value from an override that did nothing.
    //
    // Routing both through `apply_date_overrides` also gives the composite
    // constructors the week-year rule (#851) and the `quarter` fix (#838),
    // neither of which they had (#851).
    if base_date.is_some() {
        days = apply_date_overrides(days, map)?;
    }

    let clock_keys = ["hour", "minute", "second", "millisecond", "microsecond", "nanosecond"];
    let has_clock = clock_keys.iter().any(|k| map.contains_key(*k));
    let nanos = match (base_time, has_clock) {
        // Nothing selected: read the components as a whole clock.
        (None, _) => {
            if has_clock { tmp::time_of_day_nanos(map)? } else { 0 }
        }
        (Some(t), false) => t,
        // Selected *and* overridden: replace only the fields named.
        (Some(t), true) => {
            let mut hour = t / 3_600_000_000_000;
            let mut minute = t / 60_000_000_000 % 60;
            let mut second = t / 1_000_000_000 % 60;
            let mut sub = t % 1_000_000_000;
            if let Some(v) = map.get("hour").and_then(|v| v.as_integer()) { hour = v; }
            if let Some(v) = map.get("minute").and_then(|v| v.as_integer()) { minute = v; }
            if let Some(v) = map.get("second").and_then(|v| v.as_integer()) { second = v; }
            // The three sub-second fields are additive with each other, and
            // together replace the selected fraction only if any is given.
            if ["millisecond", "microsecond", "nanosecond"].iter().any(|k| map.contains_key(*k)) {
                let ms = map.get("millisecond").and_then(|v| v.as_integer()).unwrap_or(0);
                let us = map.get("microsecond").and_then(|v| v.as_integer()).unwrap_or(0);
                let ns = map.get("nanosecond").and_then(|v| v.as_integer()).unwrap_or(0);
                sub = ms * 1_000_000 + us * 1_000 + ns;
            }
            (hour * 3600 + minute * 60 + second) * 1_000_000_000 + sub
        }
    };
    Ok((days, nanos))
}

/// Seconds/nanos of a naive date-time string, with no zone.
///
/// Delegates to the ISO parsers so every spelling the date and time parsers
/// accept works here too — `20150721T21:40`, `2015-W30-2T214032.142`,
/// `2015-202T21:40:32`. The previous list of `chrono` format strings covered
/// four shapes out of the corpus's dozen (#775).
pub(super) fn parse_naive_date_time(s: &str) -> Result<(i64, u32), ExecutionError> {
    use crate::query::executor::temporal as tmp;
    let t = s.trim();
    let (date_part, time_part) = match t.split_once('T') {
        Some((d, ti)) => (d, Some(ti)),
        None => (t, None),
    };
    let days = tmp::parse_iso_date(date_part)?;
    let nanos = match time_part {
        Some(ti) if !ti.is_empty() => tmp::parse_iso_time(ti)?,
        _ => 0,
    };
    // Through seconds, never nanoseconds: days in nanoseconds overflow i64
    // ±292 years from 1970, and a date here may be ±999,999,999 years (#1009).
    Ok(day_and_nanos_to_secs(days, nanos))
}

/// The `PropertyValue` inside a `Value`, when there is one.
pub(super) fn value_as_property(v: &Value) -> Option<PropertyValue> {
    match v {
        Value::Property(p) => Some(p.clone()),
        _ => None,
    }
}

pub(super) fn string_position_op(
    op: StringPositionOp,
    left: &PropertyValue,
    right: &PropertyValue,
) -> PropertyValue {
    match (left, right) {
        (PropertyValue::String(l), PropertyValue::String(r)) => {
            let r = r.as_str();
            PropertyValue::Boolean(match op {
                StringPositionOp::StartsWith => l.starts_with(r),
                StringPositionOp::EndsWith => l.ends_with(r),
                StringPositionOp::Contains => l.contains(r),
            })
        }
        _ => PropertyValue::Null,
    }
}

#[derive(Clone, Copy)]
pub(super) enum StringPositionOp {
    StartsWith,
    EndsWith,
    Contains,
}

/// Functions that are asked *about* null and so must see it themselves.
///
/// Everything else propagates. Keeping the exceptions explicit — rather than
/// letting each arm decide — is what stops the rule from drifting apart again:
/// twenty-two TCK scenarios failed because twenty-two arms each answered the
/// question separately, and most answered it with a type error.
pub(super) const NULL_TOLERANT_FUNCTIONS: &[&str] = &["coalesce", "exists"];

/// Every variable name an expression reads.
///
/// Names only -- `a.num` contributes `a` -- because that is what a record is
/// keyed on. Used to decide which pre-projection bindings a `WITH ... ORDER BY`
/// has to carry (#970).
pub(super) fn collect_expression_names(expr: &Expression, out: &mut HashSet<String>) {
    match expr {
        Expression::Variable(v) | Expression::PathVariable(v) => {
            out.insert(v.clone());
        }
        Expression::Property { variable, .. } => {
            out.insert(variable.clone());
        }
        Expression::Binary { left, right, .. } => {
            collect_expression_names(left, out);
            collect_expression_names(right, out);
        }
        Expression::Unary { expr, .. } => collect_expression_names(expr, out),
        Expression::Function { args, .. } => {
            for a in args {
                collect_expression_names(a, out);
            }
        }
        Expression::ListExpr(items) => {
            for e in items {
                collect_expression_names(e, out);
            }
        }
        Expression::MapExpr(entries) => {
            for (_, e) in entries {
                collect_expression_names(e, out);
            }
        }
        Expression::Index { expr, index } => {
            collect_expression_names(expr, out);
            collect_expression_names(index, out);
        }
        Expression::ListSlice { expr, start, end } => {
            collect_expression_names(expr, out);
            for e in start.iter().chain(end.iter()) {
                collect_expression_names(e, out);
            }
        }
        Expression::Case { operand, when_clauses, else_result } => {
            for e in operand.iter().chain(else_result.iter()) {
                collect_expression_names(e, out);
            }
            for (w, t) in when_clauses {
                collect_expression_names(w, out);
                collect_expression_names(t, out);
            }
        }
        _ => {}
    }
}

/// Every function `eval_function` dispatches on.
///
/// Exists so an unknown name can be rejected at **compile time** rather than
/// producing an empty result at run time. `RETURN foo(a)` used to succeed with
/// zero rows -- a misspelled `lenght(x)` or `toLowerCase(s)` returned an empty
/// result set from a query that reported success, and the reader concluded
/// something about their data (#947).
///
/// Worse, the run-time error only fires on a row that reaches the expression,
/// so over an empty graph the call never ran and the query "succeeded". A
/// compile-time check does not depend on the data.
///
/// **One list, cross-checked both ways.** `tests/function_reachability.rs`
/// extracts the top-level arms straight from this file's dispatcher and
/// asserts the two sets are equal, so this list cannot drift into rejecting a
/// function that works, nor into accepting one that cannot run.
/// `tests/unknown_function.rs` also calls every name here and fails if any
/// reaches the dispatcher's `Unknown function` fallback.
///
/// **Only scalar functions.** Graph algorithms (`pagerank`, `wcc`, `pca`, ...)
/// are *procedures*, reached as `CALL algo.<name>(...)` and dispatched by
/// `AlgorithmOperator`, never by `eval_function`. They used to be listed here
/// as well, so `RETURN pagerank()` passed this check and failed only at run
/// time -- and over an empty graph, not at all, which is the case #947 exists
/// to prevent (#1456). The procedure surface does not need them:
/// `is_known_function` lets every dotted name through.
pub const KNOWN_FUNCTIONS: &[&str] = &[
    "abs", "acos", "asin", "atan", "atan2", "bitemporal.heldbefore", "ceil", "coalesce", "cos", "cosh", "cot",
    "date", "date.truncate", "datetime", "datetime.fromepoch",
    "datetime.fromepochmillis", "datetime.truncate", "degrees", "distance", "duration",
    "duration.between", "duration.indays", "duration.inmonths", "duration.inseconds",
    "duration_between", "e", "elementid", "endnode", "exists", "exp",
    "feature.value", "feature.vector", "floor",
    "haslabels", "haversin", "head", "hierarchy_lca", "hierarchy_rollup", "id",
    "isempty", "isnan", "keys", "labels", "last", "left", "length", "localdatetime",
    "localdatetime.truncate", "localtime", "localtime.truncate", "log", "log10",
    "ltrim", "nodes", "percentilecont", "percentiledisc", "pi", "point",
    "point.distance", "point.withinbbox", "properties", "radians", "rand", "randomuuid",
    "range", "relationships", "rels", "replace", "reverse", "right", "round", "rtrim",
    "series.avg", "series.last", "series.max", "series.min", "series.slope",
    "sign", "signal.kinematic", "signal.last", "signal.lasttimestamp", "signal.series",
    "signal.window", "sin", "sinh", "size", "split", "sqrt", "startnode", "stdev", "stdevp",
    "substring", "subsumes", "tail", "tan", "tanh", "temporal.within", "time", "time.truncate",
    "timestamp", "toboolean", "tobooleanornull", "tofloat", "tofloatornull", "toint",
    "tointeger", "tointegerornull", "tolower", "tolowercase", "tostring",
    "tostringornull", "toupper", "touppercase", "trim", "type", "valuetype",
    "vector.distance", "vector.muvera.encode", "vector.similarity.cosine",
    "vector.similarity.euclidean", "vector.similarity.maxsim", "vector.similarity.sparsedot",
    "vector_distance",
];

/// Is `name` a function this engine implements?
///
/// Case-insensitive, because Cypher's function names are. Aggregates are not
/// here -- they are dispatched by the planner into `AggregateOperator`, and
/// `validate.rs` checks them against `AGGREGATE_NAMES`.
///
/// **A namespaced name is always allowed.** `date.realtime`, `datetime.statement`
/// and friends are tolerated at run time -- several of them exist only to
/// propagate null -- and rejecting them at compile time turned 345 passing
/// scenarios into errors on the first attempt at this check. The name that
/// actually costs a user a debugging session is the un-namespaced typo
/// (`lenght`, `toLowerCase`), and that is what this catches. Narrower on
/// purpose: over-rejecting a valid query is the worse failure.
pub fn is_known_function(name: &str) -> bool {
    let lower = name.to_lowercase();
    lower.contains('.') || KNOWN_FUNCTIONS.contains(&lower.as_str()) || crate::udf::function(&lower).is_some()
}


/// Shared function evaluation for scalar functions (not aggregates)
/// A point, as the geospatial functions see one (NDS-04).
#[derive(Debug, Clone, Copy)]
pub(super) struct Point {
    pub(super) x: f64,
    pub(super) y: f64,
    /// True for WGS-84, where `x`/`y` are degrees of longitude/latitude and
    /// distance is measured along the surface of the earth.
    pub(super) geographic: bool,
}

/// Read a point out of a value.
///
/// Accepts what `point()` produces, and also a bare map carrying
/// `latitude`/`longitude` or `x`/`y`, because a point read back from a node is
/// the map that was stored and there is no separate type to check against.
pub(super) fn as_point(v: &Value, who: &str) -> ExecutionResult<Point> {
    let m = match v {
        Value::Property(PropertyValue::Map(m)) => m,
        _ => return Err(ExecutionError::TypeError(format!(
            "`{who}` takes points; got a value that is not one"))),
    };
    let num = |k: &str| -> Option<f64> {
        m.get(k).and_then(|v| match v {
            PropertyValue::Float(f) => Some(*f),
            PropertyValue::Integer(i) => Some(*i as f64),
            _ => None,
        })
    };
    // `crs`/`srid` decide, when they are there. A map that carries
    // latitude/longitude and nothing else is geographic by its key names --
    // which is the only signal available once the point has been stored and
    // read back.
    let geographic = match m.get("crs") {
        Some(PropertyValue::String(c)) => c.starts_with("wgs-84"),
        _ => match m.get("srid") {
            Some(PropertyValue::Integer(4326)) | Some(PropertyValue::Integer(4979)) => true,
            Some(PropertyValue::Integer(_)) => false,
            _ => num("latitude").is_some() && num("longitude").is_some(),
        },
    };
    let (x, y) = if geographic {
        match (num("longitude").or_else(|| num("x")), num("latitude").or_else(|| num("y"))) {
            (Some(x), Some(y)) => (x, y),
            _ => return Err(ExecutionError::TypeError(format!(
                "`{who}`: a geographic point needs `latitude` and `longitude`"))),
        }
    } else {
        match (num("x"), num("y")) {
            (Some(x), Some(y)) => (x, y),
            _ => return Err(ExecutionError::TypeError(format!(
                "`{who}`: a cartesian point needs `x` and `y`"))),
        }
    };
    Ok(Point { x, y, geographic })
}

/// Distance between two points.
///
/// Haversine on a sphere for geographic points, in **metres**; Euclidean for
/// cartesian ones, in whatever unit the coordinates were. Mixing the two is an
/// error rather than a number: the answer would be in no unit at all.
///
/// Haversine and not Vincenty: the earth is an ellipsoid and this treats it as
/// a sphere, which is wrong by up to ~0.5%. That is stated here rather than
/// implied to be exact, and it is the same approximation Neo4j's `distance`
/// documents for geographic points.
pub(super) fn point_distance(a: &Point, b: &Point) -> ExecutionResult<f64> {
    if a.geographic != b.geographic {
        return Err(ExecutionError::TypeError(
            "`point.distance` needs both points in the same coordinate system; \
             one is geographic and the other cartesian".to_string()));
    }
    if !a.geographic {
        return Ok(((a.x - b.x).powi(2) + (a.y - b.y).powi(2)).sqrt());
    }
    // The mean earth radius WGS-84 uses for a spherical approximation, and
    // the same function the point index sizes its boxes with (#1618), so an
    // indexed distance bound and this one cannot disagree.
    Ok(crate::index::point::haversine_m((a.x, a.y), (b.x, b.y)))
}

/// The fewest arguments each function can be called with.
///
/// **Calling one of these with too few arguments used to abort the process.**
/// `RETURN toUpper()` panicked on `args[0]` with "index out of bounds: the len
/// is 0 but the index is 0", which unwound the tokio worker and took the server
/// down -- and with no persistence configured, the whole in-memory graph with
/// it. Fourteen characters, over an HTTP endpoint that reads no credential
/// (#1328), from any caller.
///
/// A table rather than a guard in each of the 97 places that index `args`,
/// because the next function somebody adds will index them too. The table is
/// checked once before dispatch, and `tests/function_arity.rs` calls **every**
/// name in `KNOWN_FUNCTIONS` with zero to three arguments, so a new function
/// that needs a row and does not have one fails there rather than in
/// production.
///
/// A name absent from this table is unconstrained: aggregates, `rand()`, `pi()`
/// and the rest take what they take.
pub(super) const MIN_ARITY: &[(&str, usize)] = &[
    ("abs", 1),
    ("acos", 1),
    ("asin", 1),
    ("atan", 1),
    ("ceil", 1),
    ("cos", 1),
    ("cosh", 1),
    ("cot", 1),
    ("degrees", 1),
    ("distance", 1),
    ("elementid", 1),
    ("endnode", 1),
    ("exists", 1),
    ("exp", 1),
    ("floor", 1),
    ("haversin", 1),
    ("head", 1),
    ("id", 1),
    ("isempty", 1),
    ("isnan", 1),
    ("keys", 1),
    ("labels", 1),
    ("last", 1),
    ("left", 2),
    ("length", 1),
    ("log", 1),
    ("log10", 1),
    ("ltrim", 1),
    ("nodes", 1),
    ("point", 1),
    ("properties", 1),
    ("radians", 1),
    ("relationships", 1),
    ("rels", 1),
    ("reverse", 1),
    ("right", 2),
    ("round", 1),
    ("rtrim", 1),
    ("sign", 1),
    ("sin", 1),
    ("sinh", 1),
    ("size", 1),
    ("sqrt", 1),
    ("startnode", 1),
    ("tail", 1),
    ("tan", 1),
    ("tanh", 1),
    ("toboolean", 1),
    ("tobooleanornull", 1),
    ("tofloat", 1),
    ("tofloatornull", 1),
    ("toint", 1),
    ("tointeger", 1),
    ("tointegerornull", 1),
    ("tolower", 1),
    ("tolowercase", 1),
    ("tostring", 1),
    ("tostringornull", 1),
    ("toupper", 1),
    ("touppercase", 1),
    ("trim", 1),
    ("type", 1),
    ("valuetype", 1),
    ("atan2", 2),
    ("bitemporal.heldbefore", 2),
    ("haslabels", 2),
    ("point.distance", 2),
    ("point.withinbbox", 3),
    ("feature.value", 2),
    ("feature.vector", 2),
    ("series.avg", 2),
    ("series.last", 1),
    ("series.max", 2),
    ("series.min", 2),
    ("series.slope", 2),
    ("signal.kinematic", 1),
    ("signal.last", 2),
    ("signal.lasttimestamp", 2),
    ("signal.series", 2),
    ("signal.window", 4),
    ("temporal.within", 2),
    ("vector.similarity.cosine", 2),
    ("vector.similarity.euclidean", 2),
    ("vector.similarity.maxsim", 2),
    ("vector.similarity.sparsedot", 2),
    ("vector.muvera.encode", 2),
    ("vector.distance", 3),
    ("vector_distance", 3),
];

/// How many arguments this function needs at minimum, if it is constrained.
///
/// Case-insensitive, because `eval_function` is reached with the name as the
/// user typed it. A case-sensitive lookup guarded `toupper()` and left
/// `toUpper()` -- the spelling everybody actually writes -- still aborting the
/// process. The first version of the sweep test spelled every name in lower
/// case and passed against exactly that hole.
pub(super) fn min_arity(name: &str) -> Option<usize> {
    let lower = name.to_ascii_lowercase();
    MIN_ARITY.iter().find(|(n, _)| *n == lower).map(|(_, m)| *m)
}

/// Argument names shown in an arity refusal's "call it as" example.
pub(super) const ARGUMENT_PLACEHOLDERS: [&str; 4] = ["a", "b", "c", "d"];
