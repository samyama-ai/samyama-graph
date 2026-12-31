//! The Cypher function library (`eval_function`) and its helpers: string, list,
//! vector, duration and temporal-difference functions, and `CASE`.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

pub fn eval_function(name: &str, args: &[Value], store: Option<&GraphStore>) -> ExecutionResult<Value> {
    // Arity before dispatch. Every arm below is free to index `args` because
    // this ran first.
    if let Some(min) = min_arity(name) {
        if args.len() < min {
            return Err(ExecutionError::bad_argument(format!(
                "`{name}()` takes at least {min} argument{}; got {}. Use it as `{name}({})`.",
                if min == 1 { "" } else { "s" },
                args.len(),
                ARGUMENT_PLACEHOLDERS[..min.min(ARGUMENT_PLACEHOLDERS.len())].join(", ")
            )));
        }
    }

    let lowered = name.to_lowercase();

    // Null in, null out. In Cypher null means "unknown", so a question asked
    // about it has an unknown answer rather than being a caller error —
    // `labels(null)` is the row where an OPTIONAL MATCH did not match, and
    // raising there aborts a query Cypher answers with a null column.
    if !NULL_TOLERANT_FUNCTIONS.contains(&lowered.as_str())
        && args.iter().any(|a| matches!(a, Value::Null | Value::Property(PropertyValue::Null)))
    {
        return Ok(Value::Null);
    }

    match lowered.as_str() {
        // Hierarchy functions (ADR-035) — the direct surface for what the planner
        // rewrites cannot reach: an order test inside an arbitrary predicate, or a
        // roll-up in the middle of a larger projection.
        //
        //   subsumes(x, y)                  -- is x under y?
        //   subsumes(x, y, 'idx')           -- ...using a named hierarchy
        //   hierarchy_rollup(root, 'sum')   -- index-resident fold under root
        //   hierarchy_rollup(root, 'sum', 'idx')
        "subsumes" => {
            let store = store.ok_or_else(|| ExecutionError::RuntimeError(
                "subsumes() requires graph context".to_string()))?;
            if args.len() < 2 {
                return Err(ExecutionError::bad_argument(
                    "subsumes(child, ancestor[, index]) takes 2 or 3 arguments".to_string()));
            }
            let x = value_node_id(&args[0]).ok_or_else(|| ExecutionError::bad_argument(
                "subsumes(): first argument must be a node".to_string()))?;
            let y = value_node_id(&args[1]).ok_or_else(|| ExecutionError::bad_argument(
                "subsumes(): second argument must be a node".to_string()))?;
            let entry = match args.get(2) {
                Some(v) => {
                    let n = extract_string(v)?;
                    store.hierarchy_index.usable_named(&n).ok_or_else(|| {
                        ExecutionError::RuntimeError(format!(
                            "subsumes(): no usable hierarchy index named '{n}'                              (it may be stale — REBUILD it — or declined)"))
                    })?
                }
                None => match store.hierarchy_index.usable_containing(&[x, y]) {
                    Some(e) => e,
                    // Both nodes outside every hierarchy: they are not in a subsumption
                    // relation anyone declared, which is FALSE rather than an error --
                    // but only once there is a hierarchy to be outside of (#721).
                    None => {
                        require_a_hierarchy(store, "subsumes")?;
                        return Ok(Value::Property(PropertyValue::Boolean(false)));
                    }
                },
            };
            let guard = entry.read().unwrap();
            let answer = guard
                .index
                .as_ref()
                .and_then(|i| i.subsumes_ids(x, y))
                .unwrap_or(false);
            Ok(Value::Property(PropertyValue::Boolean(answer)))
        }
        "hierarchy_rollup" => {
            let store = store.ok_or_else(|| ExecutionError::RuntimeError(
                "hierarchy_rollup() requires graph context".to_string()))?;
            if args.len() < 2 {
                return Err(ExecutionError::bad_argument(
                    "hierarchy_rollup(root, op[, index]) takes 2 or 3 arguments".to_string()));
            }
            let root = value_node_id(&args[0]).ok_or_else(|| ExecutionError::bad_argument(
                "hierarchy_rollup(): first argument must be a node".to_string()))?;
            let op_name = extract_string(&args[1])?;
            let op = crate::index::hierarchy::RollupOp::parse(&op_name).ok_or_else(|| {
                ExecutionError::RuntimeError(format!(
                    "hierarchy_rollup(): unsupported aggregate '{op_name}': expected sum, count, min or max"))
            })?;
            let entry = match args.get(2) {
                Some(v) => {
                    let n = extract_string(v)?;
                    store.hierarchy_index.usable_named(&n).ok_or_else(|| {
                        ExecutionError::RuntimeError(format!(
                            "hierarchy_rollup(): no usable hierarchy index named '{n}'"))
                    })?
                }
                None => match store.hierarchy_index.usable_containing(&[root]) {
                    Some(e) => e,
                    // Null for a root outside every hierarchy; an error when
                    // there is no hierarchy at all (#721).
                    None => {
                        require_a_hierarchy(store, "hierarchy_rollup")?;
                        return Ok(Value::Property(PropertyValue::Null));
                    }
                },
            };
            let guard = entry.read().unwrap();
            let value = guard
                .index
                .as_ref()
                .and_then(|i| i.rollup_id(root, op))
                .unwrap_or(crate::index::hierarchy::RollupValue::Null);
            Ok(Value::Property(
                crate::query::executor::hierarchy_ops::rollup_to_property(value),
            ))
        }
        "hierarchy_lca" => {
            let store = store.ok_or_else(|| ExecutionError::RuntimeError(
                "hierarchy_lca() requires graph context".to_string()))?;
            if args.len() < 2 {
                return Err(ExecutionError::bad_argument(
                    "hierarchy_lca(a, b[, index]) takes 2 or 3 arguments".to_string()));
            }
            let a = value_node_id(&args[0]).ok_or_else(|| ExecutionError::bad_argument(
                "hierarchy_lca(): first argument must be a node".to_string()))?;
            let b = value_node_id(&args[1]).ok_or_else(|| ExecutionError::bad_argument(
                "hierarchy_lca(): second argument must be a node".to_string()))?;
            let entry = match args.get(2) {
                Some(v) => {
                    let n = extract_string(v)?;
                    store.hierarchy_index.usable_named(&n).ok_or_else(|| {
                        ExecutionError::RuntimeError(format!(
                            "hierarchy_lca(): no usable hierarchy index named '{n}'"))
                    })?
                }
                None => match store.hierarchy_index.usable_containing(&[a, b]) {
                    Some(e) => e,
                    // No common ancestor for two nodes outside every hierarchy;
                    // an error when there is no hierarchy at all (#721).
                    None => {
                        require_a_hierarchy(store, "hierarchy_lca")?;
                        return Ok(Value::Property(PropertyValue::Array(Vec::new())));
                    }
                },
            };
            let guard = entry.read().unwrap();
            // A DAG can have several incomparable lowest common ancestors, so this is a
            // list even when a tree would always yield exactly one.
            let ids = guard
                .index
                .as_ref()
                .and_then(|i| i.lowest_common_ancestors_ids(a, b))
                .unwrap_or_default();
            Ok(Value::Property(PropertyValue::Array(
                ids.into_iter()
                    .map(|id| PropertyValue::Integer(id.as_u64() as i64))
                    .collect(),
            )))
        }
        // String functions
        "toupper" | "touppercase" => {
            let s = extract_string(&args[0])?;
            Ok(Value::Property(PropertyValue::String(s.to_uppercase())))
        }
        "tolower" | "tolowercase" => {
            let s = extract_string(&args[0])?;
            Ok(Value::Property(PropertyValue::String(s.to_lowercase())))
        }
        "trim" => {
            let s = extract_string(&args[0])?;
            Ok(Value::Property(PropertyValue::String(s.trim().to_string())))
        }
        "split" => {
            if args.len() < 2 {
                return Err(ExecutionError::RuntimeError(
                    "split() requires 2 arguments: split(string, delimiter)".to_string(),
                ));
            }
            let s = extract_string(&args[0])?;
            let delim = extract_string(&args[1])?;
            // Cypher splits on an empty delimiter into single characters; Rust's
            // split("") would additionally yield empty strings at both ends.
            let parts: Vec<PropertyValue> = if delim.is_empty() {
                s.chars().map(|c| PropertyValue::String(c.to_string())).collect()
            } else {
                s.split(delim.as_str())
                    .map(|p| PropertyValue::String(p.to_string()))
                    .collect()
            };
            Ok(Value::Property(PropertyValue::Array(parts)))
        }
        "ltrim" => {
            let s = extract_string(&args[0])?;
            Ok(Value::Property(PropertyValue::String(s.trim_start().to_string())))
        }
        "rtrim" => {
            let s = extract_string(&args[0])?;
            Ok(Value::Property(PropertyValue::String(s.trim_end().to_string())))
        }
        "replace" => {
            if args.len() < 3 { return Err(ExecutionError::RuntimeError("replace() requires 3 arguments".to_string())); }
            let s = extract_string(&args[0])?;
            let from = extract_string(&args[1])?;
            let to = extract_string(&args[2])?;
            Ok(Value::Property(PropertyValue::String(s.replace(&from, &to))))
        }
        "substring" => {
            if args.len() < 2 { return Err(ExecutionError::bad_argument("substring() requires at least 2 arguments".to_string())); }
            let s = extract_string(&args[0])?;
            // A negative start or length is refused, as Neo4j does. Cast to
            // usize it wrapped: `substring('abc', -1)` answered "" (#1241).
            let start = extract_int(&args[1])?;
            if start < 0 {
                return Err(ExecutionError::bad_argument(format!("substring() cannot handle a negative start index: {start}")));
            }
            let start = start as usize;
            let chars: Vec<char> = s.chars().collect();
            if start >= chars.len() {
                return Ok(Value::Property(PropertyValue::String(String::new())));
            }
            let result = if args.len() >= 3 {
                let len = extract_int(&args[2])?;
                if len < 0 {
                    return Err(ExecutionError::bad_argument(format!("substring() cannot handle a negative length: {len}")));
                }
                let len = len as usize;
                chars[start..std::cmp::min(start + len, chars.len())].iter().collect()
            } else {
                chars[start..].iter().collect()
            };
            Ok(Value::Property(PropertyValue::String(result)))
        }
        "left" => {
            let s = extract_string(&args[0])?;
            let n = extract_int(&args[1])?;
            if n < 0 {
                return Err(ExecutionError::bad_argument(format!("left() cannot handle a negative length: {n}")));
            }
            let n = n as usize;
            Ok(Value::Property(PropertyValue::String(s.chars().take(n).collect())))
        }
        "right" => {
            let s = extract_string(&args[0])?;
            let n = extract_int(&args[1])?;
            if n < 0 {
                return Err(ExecutionError::bad_argument(format!("right() cannot handle a negative length: {n}")));
            }
            let n = n as usize;
            let chars: Vec<char> = s.chars().collect();
            let start = chars.len().saturating_sub(n);
            Ok(Value::Property(PropertyValue::String(chars[start..].iter().collect())))
        }
        // Cypher's reverse() takes a list as well as a string, and this took
        // only a string -- `reverse([1,2,3])` answered
        // `TypeError("Expected string argument")` (#578).
        "reverse" => match &args[0] {
            Value::Property(p) if p.as_list_items().is_some() => {
                let mut reversed = p.as_list_items().unwrap();
                reversed.reverse();
                Ok(Value::Property(PropertyValue::Array(reversed)))
            }
            Value::Property(PropertyValue::Null) | Value::Null => {
                Ok(Value::Property(PropertyValue::Null))
            }
            other => {
                let text = extract_string(other)?;
                Ok(Value::Property(PropertyValue::String(text.chars().rev().collect())))
            }
        },
        "tostring" => {
            let val = &args[0];
            let s = match val {
                Value::Property(PropertyValue::String(s)) => s.clone(),
                Value::Property(PropertyValue::Integer(i)) => i.to_string(),
                Value::Property(PropertyValue::Float(f)) => java_double_string(*f),
                Value::Property(PropertyValue::Boolean(b)) => b.to_string(),
                Value::Property(PropertyValue::DateTime(millis)) => {
                    use chrono::TimeZone;
                    chrono::Utc.timestamp_millis_opt(*millis).single()
                        .map(|dt| dt.to_rfc3339())
                        .unwrap_or_else(|| format!("DateTime({})", millis))
                }
                // Through the one function that owns the format (#769). The old
                // `P{}M{}DT{}S` emitted `P0M0DT0S` for a zero duration where
                // Cypher writes `PT0S`, and dropped nanoseconds entirely.
                Value::Property(p @ PropertyValue::Duration { .. }) => p.to_cypher_string(),
                // The five temporal types render through the one function that
                // owns the format, so `toString()` and the TCK harness cannot
                // disagree about what a value looks like (#689).
                Value::Property(p @ PropertyValue::Date(_))
                | Value::Property(p @ PropertyValue::LocalTime(_))
                | Value::Property(p @ PropertyValue::Time { .. })
                | Value::Property(p @ PropertyValue::LocalDateTime { .. })
                | Value::Property(p @ PropertyValue::ZonedDateTime { .. }) => p.to_cypher_string(),
                Value::Null | Value::Property(PropertyValue::Null) => "null".to_string(),
                _ => return Err(ExecutionError::TypeError("Cannot convert to string".to_string())),
            };
            Ok(Value::Property(PropertyValue::String(s)))
        }
        "tointeger" | "toint" => {
            match &args[0] {
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(*i))),
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(*f as i64))),
                // Cypher yields null for a string it cannot parse, rather than
                // failing the query. Erroring made `toInteger` unusable for the
                // thing it is mostly used for -- checking whether input is a
                // number at all (#606).
                // A string holding a **float** converts too, truncating:
                // `toInteger('2.9')` is 2, the same as `toInteger(2.9)`. Only
                // `parse::<i64>()` was tried, so it answered null -- the same
                // null it gives for `'foo'`, which is the answer that means
                // "not a number at all" (#885).
                Value::Property(PropertyValue::String(s)) => Ok(Value::Property(
                    s.trim()
                        .parse::<i64>()
                        .ok()
                        .or_else(|| {
                            s.trim().parse::<f64>().ok().filter(|f| f.is_finite()).map(|f| f as i64)
                        })
                        .map(PropertyValue::Integer)
                        .unwrap_or(PropertyValue::Null),
                )),
                Value::Null | Value::Property(PropertyValue::Null) => {
                    Ok(Value::Property(PropertyValue::Null))
                }
                _ => Err(ExecutionError::TypeError("Cannot convert to integer".to_string())),
            }
        }
        "tofloat" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(*f))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Float(*i as f64))),
                // Null rather than an error, as with `toInteger` (#606).
                Value::Property(PropertyValue::String(s)) => Ok(Value::Property(
                    s.parse::<f64>().map(PropertyValue::Float).unwrap_or(PropertyValue::Null),
                )),
                Value::Null | Value::Property(PropertyValue::Null) => {
                    Ok(Value::Property(PropertyValue::Null))
                }
                _ => Err(ExecutionError::TypeError("Cannot convert to float".to_string())),
            }
        }
        // Size/length
        "size" | "length" => {
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => Ok(Value::Property(PropertyValue::Integer(s.len() as i64))),
                Value::Path { edges, .. } => Ok(Value::Property(PropertyValue::Integer(edges.len() as i64))),
                // A list of entities -- what a variable-length relationship
                // variable binds -- is a list, and `size()` counts it (#652).
                Value::List(items) => Ok(Value::Property(PropertyValue::Integer(items.len() as i64))),
                Value::Property(p) if p.as_list_items().is_some() => Ok(Value::Property(
                    PropertyValue::Integer(p.as_list_items().unwrap().len() as i64),
                )),
                _ => Err(ExecutionError::TypeError("size() requires string, list, or path".to_string())),
            }
        }
        // Path functions.
        //
        // These return the nodes and relationships themselves. They used to
        // return their **integer ids**, because a `PropertyValue::Array`
        // cannot hold an entity -- so `nodes(p)` answered `[1, 2]` where
        // Cypher answers `[(:A), (:B)]`, and anything reading a property off
        // an element got nothing (#652).
        "nodes" => {
            match &args[0] {
                Value::Path { nodes, .. } => Ok(Value::List(
                    nodes.iter().map(|id| Value::NodeRef(*id)).collect(),
                )),
                _ => Err(ExecutionError::TypeError("nodes() requires a path".to_string())),
            }
        }
        "relationships" | "rels" => {
            match &args[0] {
                Value::Path { edges, .. } => Ok(Value::List(
                    edges
                        .iter()
                        .map(|id| match store.and_then(|s| s.get_edge(*id)) {
                            Some(e) => Value::EdgeRef(*id, e.source, e.target, e.edge_type.clone()),
                            None => Value::Null,
                        })
                        .collect(),
                )),
                _ => Err(ExecutionError::TypeError("relationships() requires a path".to_string())),
            }
        }
        // Math functions
        "abs" => {
            match &args[0] {
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(i.abs()))),
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(f.abs()))),
                _ => Err(numeric_argument_error("abs", &args[0])),
            }
        }
        "ceil" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(f.ceil() as i64))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(*i))),
                _ => Err(numeric_argument_error("ceil", &args[0])),
            }
        }
        "floor" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(f.floor() as i64))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(*i))),
                _ => Err(numeric_argument_error("floor", &args[0])),
            }
        }
        "round" => {
            if args.len() >= 2 {
                // CY-23: round(x, precision) — e.g. round(3.14159, 2) → 3.14
                let v = extract_float(&args[0])?;
                let precision = extract_float(&args[1])? as i32;
                let factor = 10f64.powi(precision);
                Ok(Value::Property(PropertyValue::Float((v * factor).round() / factor)))
            } else {
                match &args[0] {
                    Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(f.round() as i64))),
                    Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(*i))),
                    _ => Err(numeric_argument_error("round", &args[0])),
                }
            }
        }
        "sqrt" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(f.sqrt()))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Float((*i as f64).sqrt()))),
                _ => Err(numeric_argument_error("sqrt", &args[0])),
            }
        }
        "sign" => {
            match &args[0] {
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(i.signum()))),
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(if *f > 0.0 { 1 } else if *f < 0.0 { -1 } else { 0 }))),
                _ => Err(numeric_argument_error("sign", &args[0])),
            }
        }
        "log" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(f.ln()))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Float((*i as f64).ln()))),
                _ => Err(numeric_argument_error("log", &args[0])),
            }
        }
        "exp" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(f.exp()))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Float((*i as f64).exp()))),
                _ => Err(numeric_argument_error("exp", &args[0])),
            }
        }
        "rand" => Ok(Value::Property(PropertyValue::Float(statement_rng::next_f64()))),
        "timestamp" => {
            let ts = statement_clock::now().timestamp_millis();
            Ok(Value::Property(PropertyValue::Integer(ts)))
        }
        // Type/meta functions
        "coalesce" => {
            // Neo4j refuses `coalesce()` outright; answering null hid the typo (#1241).
            if args.is_empty() {
                return Err(ExecutionError::bad_argument("coalesce() requires at least one argument".to_string()));
            }
            for arg in args {
                if !matches!(arg, Value::Null | Value::Property(PropertyValue::Null)) {
                    return Ok(arg.clone());
                }
            }
            Ok(Value::Null)
        }
        "head" => {
            match &args[0] {
                Value::Property(p) if p.as_list_items().is_some() => Ok(p
                    .as_list_items()
                    .unwrap()
                    .first()
                    .map(|v| Value::Property(v.clone()))
                    .unwrap_or(Value::Null)),
                // A list that holds entities is a Value::List, not a
                // PropertyValue list — see eval_index.
                Value::List(items) => Ok(items.first().cloned().unwrap_or(Value::Null)),
                _ => Err(ExecutionError::TypeError("head() requires list".to_string())),
            }
        }
        "last" => {
            match &args[0] {
                Value::Property(p) if p.as_list_items().is_some() => Ok(p
                    .as_list_items()
                    .unwrap()
                    .last()
                    .map(|v| Value::Property(v.clone()))
                    .unwrap_or(Value::Null)),
                Value::List(items) => Ok(items.last().cloned().unwrap_or(Value::Null)),
                _ => Err(ExecutionError::TypeError("last() requires list".to_string())),
            }
        }
        "tail" => {
            match &args[0] {
                Value::Property(PropertyValue::Array(arr)) => {
                    let tail: Vec<PropertyValue> = arr.iter().skip(1).cloned().collect();
                    Ok(Value::Property(PropertyValue::Array(tail)))
                }
                Value::List(items) => {
                    Ok(Value::List(items.iter().skip(1).cloned().collect()))
                }
                _ => Err(ExecutionError::TypeError("tail() requires list".to_string())),
            }
        }
        // Meta functions — work on nodes/edges
        "id" => {
            match &args[0] {
                Value::NodeRef(id) | Value::Node(id, _) => Ok(Value::Property(PropertyValue::Integer(id.as_u64() as i64))),
                Value::EdgeRef(id, ..) | Value::Edge(id, _) => Ok(Value::Property(PropertyValue::Integer(id.as_u64() as i64))),
                _ => Err(ExecutionError::TypeError("id() requires node or edge".to_string())),
            }
        }
        // `n:A:B` as a value, produced by the parser's postfix label check.
        // True when the node carries *every* named label; null when the
        // subject is null, following Cypher's three-valued logic. On a
        // relationship the same syntax is a type test -- see below.
        "haslabels" => {
            let wanted: Vec<String> = match &args[1] {
                Value::Property(PropertyValue::Array(items)) => items
                    .iter()
                    .filter_map(|v| match v {
                        PropertyValue::String(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => return Err(ExecutionError::TypeError("hasLabels expects a label list".into())),
            };
            // On a relationship, `r:T` is a **type** test, and Cypher allows
            // it: `MATCH ()-[r]->() RETURN r:T2` asks whether this
            // relationship is a T2. We raised a TypeError and killed the query
            // (#914).
            //
            // A relationship has exactly one type, so a multi-label test is
            // false rather than an error -- `r:A:B` asks for something no
            // relationship can be, which is a question with an answer.
            let edge_type = match &args[0] {
                Value::Edge(_, e) => Some(e.edge_type.as_str().to_string()),
                Value::EdgeRef(_, _, _, ty) => Some(ty.as_str().to_string()),
                _ => None,
            };
            if let Some(ty) = edge_type {
                let matches = wanted.len() == 1 && wanted[0] == ty;
                return Ok(Value::Property(PropertyValue::Boolean(matches)));
            }
            let node = match &args[0] {
                Value::Node(_, n) => Some((**n).clone()),
                Value::NodeRef(id) => {
                    let s = store.ok_or_else(|| {
                        ExecutionError::RuntimeError("hasLabels on NodeRef requires store".into())
                    })?;
                    s.get_node(*id).cloned()
                }
                Value::Property(PropertyValue::Null) => {
                    return Ok(Value::Property(PropertyValue::Null))
                }
                _ => {
                    return Err(ExecutionError::TypeError(
                        "a label test requires a node or a relationship".to_string(),
                    ))
                }
            };
            let Some(node) = node else {
                return Ok(Value::Property(PropertyValue::Null));
            };
            let has_all = wanted
                .iter()
                .all(|w| node.labels.iter().any(|l| l.as_str() == w));
            Ok(Value::Property(PropertyValue::Boolean(has_all)))
        }
        "labels" => {
            match &args[0] {
                Value::Node(_, node) => {
                    Ok(Value::Property(PropertyValue::Array(sorted_labels(node))))
                }
                Value::NodeRef(id) => {
                    let s = store.ok_or_else(|| ExecutionError::RuntimeError("labels() on NodeRef requires store".to_string()))?;
                    let node = s.get_node(*id).ok_or_else(|| ExecutionError::RuntimeError(format!("Node {} not found", id.as_u64())))?;
                    Ok(Value::Property(PropertyValue::Array(sorted_labels(node))))
                }
                other => Err(ExecutionError::TypeError(format!(
                    "labels() requires a node, and was given {}{}. Use it on a node \
                     instead, e.g. `MATCH (n) RETURN labels(n)`.",
                    type_name_of(other),
                    quoted_literal(other)
                ))),
            }
        }
        "type" => {
            match &args[0] {
                Value::Edge(_, edge) => {
                    Ok(Value::Property(PropertyValue::String(edge.edge_type.as_str().to_string())))
                }
                Value::EdgeRef(_, _, _, et) => {
                    Ok(Value::Property(PropertyValue::String(et.as_str().to_string())))
                }
                _ => Err(ExecutionError::TypeError("type() requires an edge".to_string())),
            }
        }
        // Sorted, because the underlying maps are `HashMap`s and Rust seeds
        // their hasher randomly *per process* -- so this returned a different
        // order on every run of the same query over the same data. Cypher does
        // not specify an order, which makes any particular one conformant; it
        // does not make a *different one each time* acceptable. A result that
        // cannot be diffed, cached or compared across versions undermines
        // Axiom 3 at the level of the answer rather than the timing (#577).
        "keys" => {
            match &args[0] {
                Value::Node(id, node) => {
                    // Properties live in row storage *and* in the columnar store, and a
                    // snapshot import populates only the latter -- so reading
                    // `node.properties` alone reported an imported node as having no
                    // properties at all, even while `n.name` returned a value (#333).
                    let keys: Vec<PropertyValue> = match store {
                        Some(s) => s
                            .node_properties_full(*id)
                            .keys()
                            .map(|k| PropertyValue::String(k.clone()))
                            .collect(),
                        None => node
                            .properties
                            .keys()
                            .map(|k| PropertyValue::String(k.clone()))
                            .collect(),
                    };
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                Value::NodeRef(id) => {
                    let s = store.ok_or_else(|| ExecutionError::RuntimeError("keys() on NodeRef requires store".to_string()))?;
                    if s.get_node(*id).is_none() {
                        return Err(ExecutionError::RuntimeError(format!("Node {} not found", id.as_u64())));
                    }
                    let keys: Vec<PropertyValue> = s
                        .node_properties_full(*id)
                        .keys()
                        .map(|k| PropertyValue::String(k.clone()))
                        .collect();
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                Value::Edge(_, edge) => {
                    let keys: Vec<PropertyValue> = edge.properties.keys()
                        .map(|k| PropertyValue::String(k.clone()))
                        .collect();
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                Value::EdgeRef(eid, _, _, _) => {
                    let s = store.ok_or_else(|| ExecutionError::RuntimeError("keys() on EdgeRef requires store".to_string()))?;
                    let edge = s.get_edge(*eid).ok_or_else(|| ExecutionError::RuntimeError(format!("Edge {} not found", eid.as_u64())))?;
                    let keys: Vec<PropertyValue> = edge.properties.keys()
                        .map(|k| PropertyValue::String(k.clone()))
                        .collect();
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                // keys() over a map *value* -- the row `LOAD CSV WITH HEADERS` and
                // `LOAD PARQUET` bind, or a map literal holding a variable.
                Value::Map(m) => {
                    let keys: Vec<PropertyValue> =
                        m.keys().map(|k| PropertyValue::String(k.clone())).collect();
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                // keys() over a map property. Cypher defines keys() on maps as
                // well as nodes and edges, and without this a map property can
                // be stored and read whole but never enumerated (#452).
                Value::Property(PropertyValue::Map(m)) => {
                    let keys: Vec<PropertyValue> = m
                        .keys()
                        .map(|k| PropertyValue::String(k.clone()))
                        .collect();
                    Ok(Value::Property(PropertyValue::Array(sorted_keys(keys))))
                }
                _ => Err(ExecutionError::TypeError("keys() requires a node, edge, or map".to_string())),
            }
        }
        "exists" => {
            let is_null = matches!(&args[0], Value::Null | Value::Property(PropertyValue::Null));
            Ok(Value::Property(PropertyValue::Boolean(!is_null)))
        }
        // startNode/endNode — return source/target node of an edge
        "startnode" => {
            match &args[0] {
                Value::Edge(_, edge) => Ok(Value::NodeRef(edge.source)),
                Value::EdgeRef(_, src, _, _) => Ok(Value::NodeRef(*src)),
                _ => Err(ExecutionError::TypeError("startNode() requires an edge".to_string())),
            }
        }
        "endnode" => {
            match &args[0] {
                Value::Edge(_, edge) => Ok(Value::NodeRef(edge.target)),
                Value::EdgeRef(_, _, tgt, _) => Ok(Value::NodeRef(*tgt)),
                _ => Err(ExecutionError::TypeError("endNode() requires an edge".to_string())),
            }
        }
        // range() — generate integer list
        "range" => {
            if args.len() < 2 { return Err(ExecutionError::bad_argument("range() requires at least 2 arguments".to_string())); }
            let start = extract_int(&args[0])?;
            let end = extract_int(&args[1])?;
            let step = if args.len() >= 3 { extract_int(&args[2])? } else { 1 };
            if step == 0 {
                return Err(ExecutionError::bad_argument(
                    "range() step cannot be 0: a list that never moves would never reach its \
                     end. Use a non-zero step instead, e.g. `range(1, 10, 1)`, or a negative \
                     one to count down."
                        .to_string(),
                ));
            }
            let mut result = Vec::new();
            let mut i = start;
            if step > 0 {
                while i <= end {
                    result.push(PropertyValue::Integer(i));
                    i += step;
                }
            } else {
                while i >= end {
                    result.push(PropertyValue::Integer(i));
                    i += step;
                }
            }
            Ok(Value::Property(PropertyValue::Array(result)))
        }
        // date/datetime/duration constructors
        // The five temporal constructors (#689). Each produces its own type
        // now; before this they all produced `PropertyValue::DateTime(millis)`,
        // so `date()`, `time()` and `localdatetime()` were indistinguishable
        // once evaluated and nanoseconds were destroyed at construction.
        "date" => {
            use crate::query::executor::temporal as tmp;
            if args.is_empty() {
                let days = statement_clock::now().timestamp().div_euclid(86_400);
                return Ok(Value::Property(PropertyValue::Date(days)));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    Ok(Value::Property(tmp::parse_date(s)?))
                }
                Value::Map(_) | Value::Property(PropertyValue::Map(_)) => {
                    let map = &temporal_arg_map(&args[0]).expect("matched a map arm");
                    // Selection: `date({date: d})` takes the date part of
                    // another temporal — and any *other* component in the map
                    // then overrides part of it. `{date: other, day: 28}` keeps
                    // the year and month and replaces only the day.
                    //
                    // This returned the selected date unchanged, so every
                    // override was silently discarded (#802). The composite
                    // constructors already layer overrides this way; `date()`
                    // has its own path and did not.
                    if let Some(src) = map.get("date").or_else(|| map.get("datetime")) {
                        if let Some(base) = date_part_of(src) {
                            return Ok(Value::Property(PropertyValue::Date(
                                apply_date_overrides(base, map)?,
                            )));
                        }
                    }
                    Ok(Value::Property(PropertyValue::Date(tmp::date_days(map)?)))
                }
                Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                Value::Property(PropertyValue::Date(d)) => {
                    Ok(Value::Property(PropertyValue::Date(*d)))
                }
                other => match value_as_property(other).and_then(|p| date_part_of(&p)) {
                    Some(d) => Ok(Value::Property(PropertyValue::Date(d))),
                    None => Err(ExecutionError::TypeError(
                        "date() requires a string, a map, or a temporal value".to_string(),
                    )),
                },
            }
        }
        "localtime" => {
            use crate::query::executor::temporal as tmp;
            if args.is_empty() {
                let now = statement_clock::now();
                let nanos = now.timestamp().rem_euclid(86_400) * 1_000_000_000
                    + now.timestamp_subsec_nanos() as i64;
                return Ok(Value::Property(PropertyValue::LocalTime(nanos)));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    let (nanos, _) = tmp::parse_time_parts(s)?;
                    Ok(Value::Property(PropertyValue::LocalTime(nanos)))
                }
                Value::Map(_) | Value::Property(PropertyValue::Map(_)) => {
                    let map = &temporal_arg_map(&args[0]).expect("matched a map arm");
                    // A selected time, with any clock components in the map
                    // layered on top — the same rule `date()` needs (#802).
                    if let Some(src) = map.get("time").or_else(|| map.get("datetime")) {
                        if let Some(n) = time_part_of(src) {
                            return Ok(Value::Property(PropertyValue::LocalTime(
                                apply_time_overrides(n, map),
                            )));
                        }
                    }
                    Ok(Value::Property(PropertyValue::LocalTime(tmp::time_of_day_nanos(map)?)))
                }
                Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                other => match value_as_property(other).and_then(|p| time_part_of(&p)) {
                    Some(n) => Ok(Value::Property(PropertyValue::LocalTime(n))),
                    None => Err(ExecutionError::TypeError(
                        "localtime() requires a string, a map, or a temporal value".to_string(),
                    )),
                },
            }
        }
        "time" => {
            use crate::query::executor::temporal as tmp;
            if args.is_empty() {
                let now = statement_clock::now();
                let nanos = now.timestamp().rem_euclid(86_400) * 1_000_000_000
                    + now.timestamp_subsec_nanos() as i64;
                return Ok(Value::Property(PropertyValue::Time { nanos, offset_seconds: 0 }));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    let (nanos, off) = tmp::parse_time_parts(s)?;
                    Ok(Value::Property(PropertyValue::Time {
                        nanos,
                        offset_seconds: off.unwrap_or(0),
                    }))
                }
                Value::Map(_) | Value::Property(PropertyValue::Map(_)) => {
                    let map = &temporal_arg_map(&args[0]).expect("matched a map arm");
                    let named = match map.get("timezone").and_then(|v| v.as_string()) {
                        Some(tz) => Some(tmp::parse_timezone(&tz)?.0),
                        None => None,
                    };
                    if let Some(src) = map.get("time").or_else(|| map.get("datetime")) {
                        if let Some(n) = time_part_of(src) {
                            // Selecting a time from a zoned value **inherits its
                            // offset**. Defaulting to 0 relabelled 12:00+01:00 as
                            // 12:00Z -- a different instant, rendered as a
                            // perfectly good time (#838).
                            let src_offset = offset_seconds_of(src);
                            let from = src_offset.unwrap_or(0);
                            // A `timezone` given alongside a **zoned** source
                            // converts the instant rather than renaming the
                            // offset: `{time: <12:00+01:00>, timezone: '+05:00'}`
                            // is 16:00+05:00, the same moment read elsewhere.
                            // Overrides apply after the conversion, so
                            // `second: 42` on that gives 16:00:42+05:00.
                            //
                            // A **local** source has no instant to convert
                            // from, so the timezone labels its clock and leaves
                            // it where it is:
                            // `{time: localtime('12:31'), timezone: '+05:00'}`
                            // is 12:31+05:00, not 16:31. Converting
                            // unconditionally gets the zoned rows right and
                            // these four wrong -- the same asymmetry as #821,
                            // one constructor over.
                            let to = named.unwrap_or(from);
                            let shifted = if src_offset.is_some() {
                                (n + (to - from) as i64 * 1_000_000_000)
                                    .rem_euclid(86_400 * 1_000_000_000)
                            } else {
                                n
                            };
                            return Ok(Value::Property(PropertyValue::Time {
                                nanos: apply_time_overrides(shifted, map),
                                offset_seconds: to,
                            }));
                        }
                    }
                    // Built from components, `timezone` names the offset the
                    // clock is *in*; there is no source instant to convert.
                    Ok(Value::Property(PropertyValue::Time {
                        nanos: tmp::time_of_day_nanos(map)?,
                        offset_seconds: named.unwrap_or(0),
                    }))
                }
                Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                other => match value_as_property(other) {
                    // `time(<zoned value>)` keeps the value's own offset (#838).
                    Some(p) => match time_part_of(&p) {
                        Some(n) => Ok(Value::Property(PropertyValue::Time {
                            nanos: n,
                            offset_seconds: offset_seconds_of(&p).unwrap_or(0),
                        })),
                        None => Err(ExecutionError::TypeError(
                            "time() requires a string, a map, or a temporal value".to_string(),
                        )),
                    },
                    None => Err(ExecutionError::TypeError(
                        "time() requires a string, a map, or a temporal value".to_string(),
                    )),
                },
            }
        }
        "localdatetime" => {
            if args.is_empty() {
                let now = statement_clock::now();
                return Ok(Value::Property(PropertyValue::LocalDateTime {
                    secs: now.timestamp(),
                    nanos: now.timestamp_subsec_nanos(),
                }));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    let (secs, nanos) = parse_naive_date_time(s)?;
                    Ok(Value::Property(PropertyValue::LocalDateTime { secs, nanos }))
                }
                Value::Map(_) | Value::Property(PropertyValue::Map(_)) => {
                    let map = &temporal_arg_map(&args[0]).expect("matched a map arm");
                    crate::query::executor::temporal::reject_unknown_map(map)?;
                    let (d, t) = compose_date_and_time(map)?;
                    let (secs, nanos) = day_and_nanos_to_secs(d, t);
                    Ok(Value::Property(PropertyValue::LocalDateTime { secs, nanos }))
                }
                Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                // A bare temporal value: take its date and time parts.
                // `date()` and `time()` already accepted this; the composite
                // constructors did not, so `localdatetime(other)` was a type
                // error for every `other` the TCK hands it (#772).
                Value::Property(p) if date_part_of(p).is_some() => {
                    let d = date_part_of(p).unwrap_or(0);
                    let t = time_part_of(p).unwrap_or(0);
                    let (secs, nanos) = day_and_nanos_to_secs(d, t);
                    Ok(Value::Property(PropertyValue::LocalDateTime { secs, nanos }))
                }
                _ => Err(ExecutionError::TypeError(
                    "localdatetime() requires a string, a map, or a temporal value".to_string(),
                )),
            }
        }
        "datetime" => {
            use crate::query::executor::temporal as tmp;
            if args.is_empty() {
                let now = statement_clock::now();
                return Ok(Value::Property(PropertyValue::ZonedDateTime {
                    secs: now.timestamp(),
                    nanos: now.timestamp_subsec_nanos(),
                    offset_seconds: 0,
                    zone: None,
                }));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    use crate::query::executor::temporal as tmp;
                    // `2015-07-21T21:40:32.142+02:00[Europe/Stockholm]` carries
                    // an offset *and* a zone, and they are not redundant: the
                    // offset is what the value had when written, the zone is
                    // the rule it follows. Either may also appear alone.
                    let (body, zone_name) = tmp::split_zone_suffix(s);
                    let (clock, explicit_offset) = match body.rsplit_once('T') {
                        Some(_) | None => {
                            // Reuse the offset splitter, which knows not to
                            // mistake a date dash for an offset sign.
                            let (c, o) = tmp::parse_datetime_offset(body)?;
                            (c, o)
                        }
                    };
                    let (secs_naive, nanos) = parse_naive_date_time(clock)?;
                    let local_days = secs_naive.div_euclid(86_400);
                    let local_nanos = secs_naive.rem_euclid(86_400) * 1_000_000_000 + nanos as i64;

                    let (offset_seconds, zone) = match zone_name {
                        Some(z) => {
                            let spec = tmp::parse_timezone_spec(z)?;
                            // A zone suffix wins over a written offset for the
                            // *rule*, but the written offset is authoritative
                            // for the instant it recorded -- keep it when given.
                            let off = explicit_offset
                                .map(Ok)
                                .unwrap_or_else(|| tmp::resolve_offset(&spec, local_days, local_nanos))?;
                            (off, tmp::zone_name(&spec))
                        }
                        None => (explicit_offset.unwrap_or(0), None),
                    };
                    let utc = secs_naive - offset_seconds as i64;
                    Ok(Value::Property(PropertyValue::ZonedDateTime {
                        secs: utc,
                        nanos,
                        offset_seconds,
                        zone,
                    }))
                }
                Value::Map(_) | Value::Property(PropertyValue::Map(_)) => {
                    let map = &temporal_arg_map(&args[0]).expect("matched a map arm");
                    crate::query::executor::temporal::reject_unknown_map(map)?;
                    // An epoch is a complete specification on its own, and is
                    // handled first: without this the map fell through to the
                    // component defaults and returned 1970-01-01 *silently*,
                    // which reads as a plausible date rather than a failure
                    // (#595).
                    if let Some(millis) = map.get("epochMillis").and_then(|v| v.as_integer()) {
                        return Ok(Value::Property(PropertyValue::ZonedDateTime {
                            secs: millis.div_euclid(1000),
                            nanos: (millis.rem_euclid(1000) * 1_000_000) as u32,
                            offset_seconds: 0,
                            zone: None,
                        }));
                    }
                    if let Some(secs) = map.get("epochSeconds").and_then(|v| v.as_integer()) {
                        return Ok(Value::Property(PropertyValue::ZonedDateTime {
                            secs,
                            nanos: 0,
                            offset_seconds: 0,
                            zone: None,
                        }));
                    }
                    let spec = match map.get("timezone").and_then(|v| v.as_string()) {
                        Some(tz) => Some(tmp::parse_timezone_spec(&tz)?),
                        None => None,
                    };
                    let (d, t) = compose_date_and_time(map)?;
                    // Seconds, not nanoseconds: the nanosecond product spans
                    // only ±292 years from 1970 and wraps for anything outside
                    // 1678..2262 (#814).
                    let (local_secs, local_nanos) = day_and_nanos_to_secs(d, t);
                    // A named zone has no single offset -- Europe/Stockholm is
                    // +01:00 in October and +02:00 in July -- so it is resolved
                    // against *this* local date, not at parse time (#767).
                    let (offset_seconds, zone) = match &spec {
                        Some(sp) => (
                            tmp::resolve_offset(sp, d as i64, t)?,
                            tmp::zone_name(sp),
                        ),
                        // No target zone given: a **zoned source keeps its
                        // own**. Defaulting to UTC re-labelled the value —
                        // `datetime({datetime: s})` turned `12:00+02:00` into
                        // `12:00Z`, the same wall clock two hours earlier.
                        // Found by a test written for the re-zoning case, which
                        // is the neighbouring behaviour (#809).
                        None => match map.get("datetime").or_else(|| map.get("time")) {
                            Some(PropertyValue::ZonedDateTime { offset_seconds, zone, .. }) => {
                                // The *zone* is inherited; its **offset is not**.
                                // A named zone has no single offset, and the
                                // selection has just moved the date --
                                // `{date: <a March date>, time: <an October
                                // datetime in Europe/Stockholm>}` is a summer
                                // date, so the answer is +02:00 and not the
                                // source's wintertime +01:00. Copying the
                                // offset carried a value derived from a date
                                // that is no longer the date (#1006).
                                match zone {
                                    Some(name) => {
                                        let sp = tmp::parse_timezone_spec(name)?;
                                        (tmp::resolve_offset(&sp, d as i64, t)?, zone.clone())
                                    }
                                    // A bare offset has no date to depend on.
                                    None => (*offset_seconds, None),
                                }
                            }
                            Some(PropertyValue::Time { offset_seconds, .. }) => (*offset_seconds, None),
                            _ => (0, None),
                        },
                    };
                    // Selecting a **zoned** source into a different zone
                    // converts the instant rather than copying the wall clock:
                    // 12:00 in Europe/Stockholm (+01:00) is 11:00 UTC, which is
                    // 01:00 in Pacific/Honolulu (-10:00) — not 12:00.
                    //
                    // The components are read as local time in the *target*
                    // zone only when the source had no zone of its own. With a
                    // zoned source the same reading is an instant, and treating
                    // it as local time shifts every value by the difference
                    // between the two offsets (#809).
                    //
                    // The source's offset is **re-resolved at the selected
                    // date** for the same reason the inherited one above is: a
                    // named zone's offset is a function of the date, and the
                    // selection has moved it. Reading the stored +01:00 of an
                    // October value while placing it on a March date undid the
                    // wrong hour and landed the instant one hour out (#1006).
                    let source_offset = match map.get("datetime").or_else(|| map.get("time")) {
                        Some(PropertyValue::ZonedDateTime { offset_seconds, zone, .. }) => {
                            match zone {
                                Some(name) => {
                                    let sp = tmp::parse_timezone_spec(name)?;
                                    Some(tmp::resolve_offset(&sp, d as i64, t)?)
                                }
                                None => Some(*offset_seconds),
                            }
                        }
                        Some(PropertyValue::Time { offset_seconds, .. }) => Some(*offset_seconds),
                        _ => None,
                    };
                    // The components describe local time; store the instant.
                    let utc_secs = match source_offset {
                        // A re-zoning: the reading is already the source's wall
                        // clock, so undo *its* offset, not the target's.
                        Some(src) if spec.is_some() => local_secs - src as i64,
                        _ => local_secs - offset_seconds as i64,
                    };
                    Ok(Value::Property(PropertyValue::ZonedDateTime {
                        secs: utc_secs,
                        nanos: local_nanos,
                        offset_seconds,
                        zone,
                    }))
                }
                Value::Property(PropertyValue::Null) => Ok(Value::Property(PropertyValue::Null)),
                // A bare temporal value. A value with no zone of its own is
                // read as UTC, which is what Cypher specifies for widening a
                // local value into a zoned one.
                Value::Property(p) if date_part_of(p).is_some() => {
                    let off = match p {
                        PropertyValue::ZonedDateTime { offset_seconds, .. } => *offset_seconds,
                        _ => 0,
                    };
                    let zone = match p {
                        PropertyValue::ZonedDateTime { zone, .. } => zone.clone(),
                        _ => None,
                    };
                    let d = date_part_of(p).unwrap_or(0);
                    let t = time_part_of(p).unwrap_or(0);
                    let (local_secs, nanos) = day_and_nanos_to_secs(d, t);
                    Ok(Value::Property(PropertyValue::ZonedDateTime {
                        secs: local_secs - off as i64,
                        nanos,
                        offset_seconds: off,
                        zone,
                    }))
                }
                _ => Err(ExecutionError::TypeError(
                    "datetime() requires a string, a map, or a temporal value".to_string(),
                )),
            }
        }
        "duration" => {
            if args.is_empty() {
                return Err(ExecutionError::RuntimeError("duration() requires an argument".to_string()));
            }
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => {
                    parse_iso_duration(s)
                }
                Value::Property(PropertyValue::Map(map)) => {
                    // Every component may be **fractional**, and the fraction
                    // carries into the next smaller unit (#829):
                    //
                    //     duration({months: 0.75})   ->  P22DT19H51M49.5S
                    //     duration({weeks: 2.5})     ->  P17DT12H
                    //     duration({months: 5, days: 1.5})  ->  P5M1DT12H
                    //
                    // `as_integer()` returns `None` for a float, so each of
                    // these silently became zero: `duration({months: 0.75})`
                    // was `PT0S`, a well-formed duration nothing downstream
                    // could question. (#787 was the same shape, one component
                    // over.)
                    let num = |key: &str| -> f64 {
                        map.get(key)
                            .and_then(|v| v.as_integer().map(|i| i as f64).or_else(|| v.as_float()))
                            .unwrap_or(0.0)
                    };
                    // A mean Gregorian month is 365.2425/12 days, which is
                    // **exactly 2,629,746 seconds**. Carrying in seconds rather
                    // than in days keeps the arithmetic on integers-as-floats:
                    // 0.75 months is 1,972,309.5s exactly, where 0.75 x
                    // 30.436875 days is not exactly representable and lands a
                    // hundred nanoseconds short of the expected 49.5S.
                    const SECS_PER_MEAN_MONTH: f64 = 2_629_746.0;

                    let months_f = num("years") * 12.0 + num("months");
                    let months = months_f.trunc();
                    // A month's fraction becomes whole days first, then time --
                    // 0.75 months is 22 days *and* 19:51:49.5, not 22.83 days.
                    let month_carry_secs = (months_f - months) * SECS_PER_MEAN_MONTH;
                    let carry_days = (month_carry_secs / 86_400.0).trunc();
                    let month_rem_secs = month_carry_secs - carry_days * 86_400.0;

                    let days_f = num("days") + num("weeks") * 7.0 + carry_days;
                    let days = days_f.trunc();

                    let secs_f = num("hours") * 3600.0
                        + num("minutes") * 60.0
                        + num("seconds")
                        + (days_f - days) * 86_400.0
                        + month_rem_secs;
                    let secs = secs_f.trunc();

                    // Sub-second components are additive with each other and
                    // with whatever fell out of the seconds (#787).
                    let nanos_f = num("milliseconds") * 1_000_000.0
                        + num("microseconds") * 1_000.0
                        + num("nanoseconds")
                        + (secs_f - secs) * 1_000_000_000.0;
                    // Ties to even: `.round()` goes half away from zero, which
                    // biases an exact `...000.5` upward every time.
                    let nanos_total = nanos_f.round_ties_even() as i64;

                    // Combine seconds and nanoseconds into one total **before**
                    // splitting, then split truncating toward zero. Neither
                    // split alone is right, and each looks right on the cases
                    // the other gets wrong:
                    //
                    //   {seconds: 2, milliseconds: -1}  is PT1.999S
                    //     truncating in place: (2s, -1ms)   mixed signs
                    //     Euclidean:           (1s, +999ms) correct
                    //
                    //   {nanoseconds: -1}               is PT-0.000000001S
                    //     truncating in place: (0s, -1ns)   correct
                    //     Euclidean:           (-1s, +999999999ns) mixed signs
                    //
                    // The invariant (#806) is that the components share the
                    // sign of the **total**, so the total is what has to be
                    // formed first. i128 because seconds can be large and the
                    // nanosecond product overflows i64 past ~292 years (#814).
                    let total_nanos = secs as i128 * 1_000_000_000 + nanos_total as i128;
                    Ok(Value::Property(PropertyValue::Duration {
                        months: months as i64,
                        days: days as i64,
                        seconds: (total_nanos / 1_000_000_000) as i64,
                        nanos: (total_nanos % 1_000_000_000) as i32,
                    }))
                }
                _ => Err(ExecutionError::TypeError("duration() requires string or map argument".to_string())),
            }
        }
        // duration component accessors
        // `<type>.truncate(unit, value, map)` for all five namespaces (#769).
        // The namespace names the *result* type, so `date.truncate` over a
        // datetime returns a Date.
        // `datetime.fromepoch(seconds, nanoseconds)` and
        // `datetime.fromepochmillis(millis)`. Both name an instant in UTC, so
        // the result is a `ZonedDateTime` at offset 0 with no zone id --
        // an epoch has no locality to attach.
        //
        // Nanoseconds are carried whole rather than folded into the seconds:
        // `datetime.fromepoch(416779, 999999999)` is
        // 1970-01-05T19:46:19.999999999Z, which no millisecond-based
        // representation can express (#1003).
        "datetime.fromepoch" | "datetime.fromepochmillis" => {
            let want = if lowered == "datetime.fromepoch" { 2 } else { 1 };
            if args.len() != want {
                return Err(ExecutionError::RuntimeError(format!(
                    "{name}() requires {want} argument(s)"
                )));
            }
            let (secs, nanos) = if want == 2 {
                (extract_int(&args[0])?, extract_int(&args[1])?)
            } else {
                let millis = extract_int(&args[0])?;
                // `div_euclid`, not `/`: a negative epoch millisecond is a real
                // instant before 1970, and truncating toward zero would place
                // it in the wrong second with a negative nanosecond remainder.
                (millis.div_euclid(1_000), millis.rem_euclid(1_000) * 1_000_000)
            };
            if !(0..1_000_000_000).contains(&nanos) {
                return Err(ExecutionError::RuntimeError(
                    "nanoseconds must be in 0..1000000000".to_string(),
                ));
            }
            Ok(Value::Property(PropertyValue::ZonedDateTime {
                secs,
                nanos: nanos as u32,
                offset_seconds: 0,
                zone: None,
            }))
        }
        "date.truncate" | "time.truncate" | "localtime.truncate"
        | "localdatetime.truncate" | "datetime.truncate" => {
            if args.len() < 2 {
                return Err(ExecutionError::RuntimeError(format!("{lowered}() requires a unit and a temporal value")));
            }
            let unit = match &args[0] {
                Value::Property(PropertyValue::String(u)) => u.clone(),
                _ => return Err(ExecutionError::TypeError(
                    "the first argument of truncate() is the unit, as a string".to_string(),
                )),
            };
            let value = match &args[1] {
                Value::Property(PropertyValue::Null) | Value::Null => {
                    return Ok(Value::Property(PropertyValue::Null))
                }
                Value::Property(p) => p.clone(),
                _ => return Err(ExecutionError::TypeError(
                    "truncate() needs a temporal value".to_string(),
                )),
            };
            let empty = std::collections::HashMap::new();
            let overrides = match args.get(2) {
                Some(Value::Property(PropertyValue::Map(m))) => m.clone(),
                _ => empty,
            };
            let target = lowered.split('.').next().unwrap_or("date");
            Ok(Value::Property(crate::query::executor::temporal::truncate(
                target, &unit, &value, &overrides,
            )?))
        }
        // `duration.inSeconds/inDays/inMonths(a, b)` — the difference between
        // two temporals, expressed in one unit. `duration.between` was already
        // implemented; these three were not, and all four were unreachable from
        // Cypher until the grammar learned to parse a dotted name.
        "duration.inseconds" | "duration.indays" | "duration.inmonths" => {
            if args.len() < 2 {
                return Err(ExecutionError::RuntimeError(format!("{lowered}() requires 2 arguments")));
            }
            let (a, b) = match (&args[0], &args[1]) {
                (Value::Property(PropertyValue::Null), _) | (_, Value::Property(PropertyValue::Null))
                | (Value::Null, _) | (_, Value::Null) => {
                    return Ok(Value::Property(PropertyValue::Null))
                }
                (Value::Property(a), Value::Property(b)) => (a.clone(), b.clone()),
                _ => return Err(ExecutionError::TypeError(format!("{lowered}() needs two temporal values"))),
            };
            // `duration.inX(lhs, rhs)` is **rhs - lhs**, the same orientation
            // as `duration.between`: the duration you would add to `lhs` to
            // reach `rhs`. This had the operands the other way round, so every
            // result carried the wrong sign -- and half the TCK rows expect a
            // negative answer, so it looked correct on exactly the half that
            // happened to be positive (#775).
            // `inMonths` needs the **calendar** month count, so it uses the
            // calendar difference; `inDays` and `inSeconds` want elapsed time
            // and use the plain one. Dividing an elapsed day count by 30 gave
            // `P11M29D...` where `P1Y` belongs — 12 months' worth of days that
            // never became a year, because 365 / 30 is 12.16 and the truncation
            // lands one month short (#812).
            let diff = if lowered == "duration.inmonths" {
                temporal_difference_calendar(&b, &a)?
            } else {
                temporal_difference(&b, &a)?
            };
            let (months, days, seconds, nanos) = match diff {
                PropertyValue::Duration { months, days, seconds, nanos } => (months, days, seconds, nanos),
                _ => (0, 0, 0, 0),
            };
            Ok(Value::Property(match lowered.as_str() {
                // Each truncates to its own unit and **discards** the
                // remainder, rather than rounding it: `inDays` of 30 hours is
                // one day, not one and a quarter.
                "duration.inseconds" => PropertyValue::Duration {
                    months: 0, days: 0, seconds: days * 86_400 + seconds, nanos,
                },
                "duration.indays" => PropertyValue::Duration {
                    months: 0, days: days + seconds / 86_400, seconds: 0, nanos: 0,
                },
                _ => PropertyValue::Duration {
                    months, days: 0, seconds: 0, nanos: 0,
                },
            }))
        }
        "duration_between" | "duration.between" => {
            if args.len() < 2 { return Err(ExecutionError::RuntimeError("duration.between() requires 2 arguments".to_string())); }
            // Accepts any two temporals, not only the legacy millisecond
            // `DateTime`. It matched that one variant alone, so the moment the
            // constructors started returning real types (#689) every
            // `duration.between(date(...), date(...))` became a type error --
            // and the grammar fix (#769) that finally made this function
            // reachable from Cypher exposed exactly that on 20 scenarios.
            //
            // Argument order is (from, to): `between(a, b)` is b - a.
            match (&args[0], &args[1]) {
                (Value::Property(a), Value::Property(b)) => {
                    Ok(Value::Property(temporal_difference_calendar(b, a).map_err(|_| {
                        ExecutionError::TypeError(
                            "duration.between() requires two temporal arguments".to_string(),
                        )
                    })?))
                }
                _ => Err(ExecutionError::TypeError("duration.between() requires two temporal arguments".to_string())),
            }
        }
        // CY-20: properties() — return all properties as a map
        "properties" => {
            match &args[0] {
                Value::Node(id, node) => {
                    // See keys(): row storage alone is incomplete after a snapshot import.
                    let props = match store {
                        Some(s) => s.node_properties_full(*id),
                        None => node.properties.clone(),
                    };
                    Ok(Value::Property(PropertyValue::Map(props)))
                }
                Value::NodeRef(id) => {
                    let s = store.ok_or_else(|| ExecutionError::RuntimeError("properties() on NodeRef requires store".to_string()))?;
                    if s.get_node(*id).is_none() {
                        return Err(ExecutionError::RuntimeError(format!("Node {} not found", id.as_u64())));
                    }
                    Ok(Value::Property(PropertyValue::Map(s.node_properties_full(*id))))
                }
                Value::Edge(_, edge) => {
                    Ok(Value::Property(PropertyValue::Map(edge.properties.clone())))
                }
                Value::EdgeRef(eid, _, _, _) => {
                    let s = store.ok_or_else(|| ExecutionError::RuntimeError("properties() on EdgeRef requires store".to_string()))?;
                    let edge = s.get_edge(*eid).ok_or_else(|| ExecutionError::RuntimeError(format!("Edge {} not found", eid.as_u64())))?;
                    Ok(Value::Property(PropertyValue::Map(edge.properties.clone())))
                }
                Value::Property(PropertyValue::Map(m)) => Ok(Value::Property(PropertyValue::Map(m.clone()))),
                Value::Null => Ok(Value::Null),
                _ => Err(ExecutionError::TypeError("properties() requires a node, edge, or map".to_string())),
            }
        }
        // CY-21: isEmpty() — check if collection/string/map is empty
        "isempty" => {
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => Ok(Value::Property(PropertyValue::Boolean(s.is_empty()))),
                Value::Property(PropertyValue::Array(a)) => Ok(Value::Property(PropertyValue::Boolean(a.is_empty()))),
                Value::Property(PropertyValue::Map(m)) => Ok(Value::Property(PropertyValue::Boolean(m.is_empty()))),
                Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Null),
                _ => Err(ExecutionError::TypeError("isEmpty() requires a string, list, or map".to_string())),
            }
        }
        // CY-18: percentileCont / percentileDisc
        "percentilecont" => {
            if args.len() < 2 {
                return Err(ExecutionError::RuntimeError("percentileCont requires 2 arguments".to_string()));
            }
            // This is an aggregation function — handled in GroupByOperator, not here.
            // Scalar fallback for single-value case:
            Ok(args[0].clone())
        }
        "percentiledisc" => {
            if args.len() < 2 {
                return Err(ExecutionError::RuntimeError("percentileDisc requires 2 arguments".to_string()));
            }
            Ok(args[0].clone())
        }
        // CY-19: stDev / stDevP
        "stdev" | "stdevp" => {
            // Aggregation function — handled in GroupByOperator.
            // Scalar fallback:
            Ok(Value::Property(PropertyValue::Float(0.0)))
        }
        // CY-17: Trigonometric functions
        "sin" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.sin()))) }
        "cos" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.cos()))) }
        "tan" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.tan()))) }
        "cot" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(1.0 / v.tan()))) }
        "asin" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.asin()))) }
        "acos" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.acos()))) }
        "atan" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.atan()))) }
        "atan2" => {
            let y = extract_float(&args[0])?;
            let x = extract_float(&args[1])?;
            Ok(Value::Property(PropertyValue::Float(y.atan2(x))))
        }
        "sinh" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.sinh()))) }
        "cosh" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.cosh()))) }
        "tanh" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.tanh()))) }
        "degrees" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.to_degrees()))) }
        "radians" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.to_radians()))) }
        "pi" => Ok(Value::Property(PropertyValue::Float(std::f64::consts::PI))),
        "haversin" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float((1.0 - v.cos()) / 2.0))) }

        // --- Geospatial (NDS-04) ---------------------------------------
        //
        // A point is a `Map` with `x`, `y`, an optional `z`, `srid` and `crs`,
        // and -- for a geographic point -- `latitude`/`longitude` as aliases of
        // `y`/`x`. Deliberately not a new `PropertyValue` variant: every match
        // over that enum would have to grow an arm, snapshots and the columnar
        // store would need a new encoding, and none of it changes what a query
        // can express. A point written to a node round-trips today because a
        // map already does.
        //
        // The cost of that choice is honest and worth stating: a point is not
        // distinguishable from any other map with these keys, so there is no
        // type error waiting for someone who passes the wrong map, and no
        // spatial index (`CREATE POINT INDEX` is still refused).
        "point" => {
            let m = match &args[0] {
                Value::Property(PropertyValue::Map(m)) => m,
                _ => return Err(ExecutionError::TypeError(
                    "`point()` takes a map: point({latitude: 12.9, longitude: 77.6}) \
                     or point({x: 1.0, y: 2.0})".to_string())),
            };
            let num = |k: &str| -> Option<f64> {
                m.get(k).and_then(|v| match v {
                    PropertyValue::Float(f) => Some(*f),
                    PropertyValue::Integer(i) => Some(*i as f64),
                    _ => None,
                })
            };
            let (x, y, geographic) = match (num("longitude"), num("latitude")) {
                (Some(lon), Some(lat)) => {
                    if !(-180.0..=180.0).contains(&lon) {
                        return Err(ExecutionError::TypeError(format!(
                            "`longitude` must be between -180 and 180; got {lon}")));
                    }
                    if !(-90.0..=90.0).contains(&lat) {
                        return Err(ExecutionError::TypeError(format!(
                            "`latitude` must be between -90 and 90; got {lat}")));
                    }
                    (lon, lat, true)
                }
                _ => match (num("x"), num("y")) {
                    (Some(x), Some(y)) => (x, y, false),
                    // Refused rather than defaulted. A point silently at the
                    // origin is a wrong answer that looks like a right one.
                    _ => return Err(ExecutionError::TypeError(
                        "`point()` needs either `latitude` and `longitude`, or `x` \
                         and `y`".to_string())),
                },
            };
            let mut out = std::collections::HashMap::new();
            out.insert("x".to_string(), PropertyValue::Float(x));
            out.insert("y".to_string(), PropertyValue::Float(y));
            if let Some(z) = num("z").or_else(|| num("height")) {
                out.insert("z".to_string(), PropertyValue::Float(z));
            }
            if geographic {
                out.insert("longitude".to_string(), PropertyValue::Float(x));
                out.insert("latitude".to_string(), PropertyValue::Float(y));
                let three_d = out.contains_key("z");
                out.insert("srid".to_string(),
                           PropertyValue::Integer(if three_d { 4979 } else { 4326 }));
                out.insert("crs".to_string(), PropertyValue::String(
                    if three_d { "wgs-84-3d" } else { "wgs-84" }.to_string()));
            } else {
                let three_d = out.contains_key("z");
                out.insert("srid".to_string(),
                           PropertyValue::Integer(if three_d { 9157 } else { 7203 }));
                out.insert("crs".to_string(), PropertyValue::String(
                    if three_d { "cartesian-3d" } else { "cartesian" }.to_string()));
            }
            Ok(Value::Property(PropertyValue::Map(out)))
        }
        "point.distance" | "distance" => {
            let a = as_point(&args[0], "point.distance")?;
            let b = as_point(&args[1], "point.distance")?;
            Ok(Value::Property(PropertyValue::Float(point_distance(&a, &b)?)))
        }
        // `x WITHIN d` (NDS-03b, #1665): `x` lies in `[now - d, now]`. A
        // list is a series, true when any sample does; a sample is a time or a
        // `[time, value, ...]` list. Three-valued like every comparison: an
        // undecidable sample (null, or a time that does not compare with now)
        // makes a "no" into null, never into a silent false.
        "temporal.within" => {
            let window = match &args[1] {
                Value::Null | Value::Property(PropertyValue::Null) => return Ok(Value::Null),
                Value::Property(d @ PropertyValue::Duration { .. }) => d.clone(),
                other => {
                    return Err(ExecutionError::TypeError(format!(
                        "WITHIN takes a duration on its right, e.g. `x WITHIN duration({{days: 7}})`; \
                         got {other:?}"
                    )))
                }
            };
            let now = eval_function("datetime", &[], store)?;
            let since = eval_binary_op(&BinaryOp::Sub, now.clone(), Value::Property(window))?;
            let in_window = |t: Value| -> ExecutionResult<Option<bool>> {
                let after = eval_binary_op(&BinaryOp::Ge, t.clone(), since.clone())?;
                let before = eval_binary_op(&BinaryOp::Le, t, now.clone())?;
                Ok(match (after, before) {
                    (Value::Property(PropertyValue::Boolean(a)), Value::Property(PropertyValue::Boolean(b))) => Some(a && b),
                    _ => None,
                })
            };
            let sample_time = |v: &PropertyValue| -> Value {
                match v {
                    PropertyValue::Array(xs) => xs.first().cloned().map(Value::Property).unwrap_or(Value::Null),
                    other => Value::Property(other.clone()),
                }
            };
            let answer = match &args[0] {
                Value::Null | Value::Property(PropertyValue::Null) => None,
                Value::Property(PropertyValue::Array(samples)) => {
                    let mut unknown = false;
                    let mut hit = false;
                    for s in samples {
                        match in_window(sample_time(s))? {
                            Some(true) => {
                                hit = true;
                                break;
                            }
                            Some(false) => {}
                            None => unknown = true,
                        }
                    }
                    if hit { Some(true) } else if unknown { None } else { Some(false) }
                }
                other => in_window(other.clone())?,
            };
            Ok(answer.map_or(Value::Null, |b| Value::Property(PropertyValue::Boolean(b))))
        }
        // `bitemporal.heldBefore(r, system[, from, to])`: whether `r` said
        // something valid in `[from, to]`, believed at `system`, that a later
        // write has since replaced (#2653). `AS OF ... SYSTEM ...` calls it.
        "bitemporal.heldbefore" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError(
                    "bitemporal.heldBefore() requires graph context".to_string(),
                )
            })?;
            let id = match &args[0] {
                Value::Edge(id, _) | Value::EdgeRef(id, ..) => *id,
                Value::Null | Value::Property(PropertyValue::Null) => return Ok(Value::Null),
                _ => {
                    return Err(ExecutionError::TypeError(
                        "bitemporal.heldBefore() requires a relationship".to_string(),
                    ))
                }
            };
            let mut at = Vec::with_capacity(3);
            for v in &args[1..] {
                match v {
                    Value::Property(pv) => at.push(crate::graph::bitemporal::property_to_instant_ns(pv)),
                    _ => at.push(None),
                }
            }
            let held = match at.as_slice() {
                [Some(sys)] => store.bitemporal.held_before(id, None, *sys),
                [Some(sys), Some(from), Some(to)] => {
                    store.bitemporal.held_before(id, Some((*from, *to)), *sys)
                }
                // A time that is no instant is not a time anything held at.
                _ => false,
            };
            Ok(Value::Property(PropertyValue::Boolean(held)))
        }
        // Entity Signal & Kinematic Overlay functions (NDS-03b, #2646):
        //   signal.last(entity, 'channel')
        //   signal.lastTimestamp(entity, 'channel')
        //   signal.series(entity, 'channel')
        //   signal.window(entity, 'channel', duration, 'avg'|'max'|'min'|'slope'|'sum'|'count'[, anchor])
        //   signal.kinematic(entity)
        "signal.last" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError("signal.last() requires graph context".to_string())
            })?;
            let entity = extract_signal_entity(&args[0], "signal.last")?;
            let channel = extract_string(&args[1])?;
            match store.signals.last_sample(entity, &channel) {
                Some(sample) => Ok(Value::Property(signal_scalar_to_property(sample.value))),
                None => Ok(Value::Null),
            }
        }
        "signal.lasttimestamp" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError(
                    "signal.lastTimestamp() requires graph context".to_string(),
                )
            })?;
            let entity = extract_signal_entity(&args[0], "signal.lastTimestamp")?;
            let channel = extract_string(&args[1])?;
            match store.signals.last_sample(entity, &channel) {
                Some(sample) => Ok(Value::Property(epoch_ms_to_zoned_datetime(
                    sample.timestamp_ms,
                ))),
                None => Ok(Value::Null),
            }
        }
        "signal.series" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError("signal.series() requires graph context".to_string())
            })?;
            let entity = extract_signal_entity(&args[0], "signal.series")?;
            let channel = extract_string(&args[1])?;
            let samples = store.signals.series_samples(entity, &channel);
            let arr: Vec<PropertyValue> = samples
                .into_iter()
                .map(|s| {
                    PropertyValue::Array(vec![
                        epoch_ms_to_zoned_datetime(s.timestamp_ms),
                        signal_scalar_to_property(s.value),
                    ])
                })
                .collect();
            Ok(Value::Property(PropertyValue::Array(arr)))
        }
        "signal.window" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError("signal.window() requires graph context".to_string())
            })?;
            let entity = extract_signal_entity(&args[0], "signal.window")?;
            let channel = extract_string(&args[1])?;
            let window_ms = extract_duration_ms(&args[2], "signal.window")?;
            let op_str = extract_string(&args[3])?;
            let op = crate::graph::signals::SignalWindowOp::parse(&op_str)
                .map_err(ExecutionError::bad_argument)?;
            let anchor_ms = match args.get(4) {
                Some(v) => Some(extract_timestamp_ms(v, "signal.window")?),
                None => None,
            };
            match store
                .signals
                .window_aggregate(entity, &channel, window_ms, op, anchor_ms)
            {
                Some(val) => Ok(Value::Property(PropertyValue::Float(val))),
                None => Ok(Value::Null),
            }
        }
        "signal.kinematic" => {
            let store = store.ok_or_else(|| {
                ExecutionError::RuntimeError(
                    "signal.kinematic() requires graph context".to_string(),
                )
            })?;
            let entity_id = extract_kinematic_entity_id(&args[0], "signal.kinematic")?;
            match store.signals.kinematic_state(entity_id) {
                Some(k) => {
                    let mut out = HashMap::with_capacity(5);
                    out.insert(
                        "carrier_edge_id".to_string(),
                        PropertyValue::Integer(k.carrier_edge_id.as_u64() as i64),
                    );
                    out.insert(
                        "progress_alpha".to_string(),
                        PropertyValue::Float(k.progress_alpha as f64),
                    );
                    out.insert(
                        "velocity".to_string(),
                        PropertyValue::Float(k.velocity as f64),
                    );
                    out.insert(
                        "heading_deg".to_string(),
                        PropertyValue::Float(k.heading_deg as f64),
                    );
                    out.insert(
                        "updated_at_ms".to_string(),
                        PropertyValue::Integer(k.updated_at_ms),
                    );
                    Ok(Value::Property(PropertyValue::Map(out)))
                }
                None => Ok(Value::Null),
            }
        }
        // Inline `[[timestamp, value], ...]` series aggregations (NDS-03b).
        "series.last" => eval_inline_series_last(&args[0]),
        "series.avg" | "series.max" | "series.min" | "series.slope" => {
            let op = match lowered.as_str() {
                "series.avg" => crate::graph::signals::SignalWindowOp::Avg,
                "series.max" => crate::graph::signals::SignalWindowOp::Max,
                "series.min" => crate::graph::signals::SignalWindowOp::Min,
                _ => crate::graph::signals::SignalWindowOp::Slope,
            };
            let window_ms = extract_duration_ms(&args[1], &lowered)?;
            eval_inline_series_window(&args[0], window_ms, op, &lowered)
        }
        "point.withinbbox" => {
            let p = as_point(&args[0], "point.withinBBox")?;
            let ll = as_point(&args[1], "point.withinBBox")?;
            let ur = as_point(&args[2], "point.withinBBox")?;
            if p.geographic != ll.geographic || p.geographic != ur.geographic {
                return Err(ExecutionError::TypeError(
                    "`point.withinBBox` needs three points in the same coordinate \
                     system".to_string()));
            }
            let inside = p.x >= ll.x && p.x <= ur.x && p.y >= ll.y && p.y <= ur.y;
            Ok(Value::Property(PropertyValue::Boolean(inside)))
        }
        // A materialized feature's value for one entity (ML-13, #1768), read
        // per row: `MATCH (c:Customer) RETURN c.name, feature.value('spend', c)`.
        // `feature.vector(['a', 'b'], c)` is the entity's feature vector, in
        // the order named. Both read the latest materialization; null for an
        // entity a feature has no value for. See `feature_ops`.
        "feature.value" | "feature.vector" => {
            let store = store.ok_or_else(|| ExecutionError::RuntimeError(format!(
                "{name}() requires graph context")))?;
            let who = if lowered == "feature.value" { "feature.value" } else { "feature.vector" };
            let names = crate::query::executor::feature_ops::feature_names(&args[0], who)?;
            if who == "feature.value" && names.len() != 1 {
                return Err(ExecutionError::bad_argument(format!(
                    "feature.value takes one feature name; for several, call \
                     feature.vector({names:?}, n)")));
            }
            let Some(id) = crate::query::executor::feature_ops::entity_id(&args[1]) else {
                return Err(ExecutionError::bad_argument(format!(
                    "{who}: the entity must be a node or its integer id, got {:?}", args[1])));
            };
            let values = store.features.lookup(&names, id)
                .map_err(|e| ExecutionError::bad_argument(e.to_string()))?;
            if who == "feature.value" {
                Ok(Value::Property(values.into_iter().next().flatten().unwrap_or(PropertyValue::Null)))
            } else {
                Ok(crate::query::executor::feature_ops::value_list(values))
            }
        }
        // Neo4j 5's vector functions (#1980). The similarities are the
        // `score` of `db.index.vector.queryNodes` for the same pair, from the
        // same kernels: higher is better, in [0, 1].
        "vector.similarity.cosine" => {
            let (a, b) = vector_pair(&args[0], &args[1], "vector.similarity.cosine")?;
            if is_zero_vector(&a) || is_zero_vector(&b) {
                // A zero vector has no direction: not valid for cosine.
                return Ok(Value::Null);
            }
            let metric = crate::vector::DistanceMetric::Cosine;
            Ok(Value::Property(PropertyValue::Float(metric.score(metric.distance(&a, &b)))))
        }
        "vector.similarity.euclidean" => {
            let (a, b) = vector_pair(&args[0], &args[1], "vector.similarity.euclidean")?;
            let metric = crate::vector::DistanceMetric::L2;
            Ok(Value::Property(PropertyValue::Float(metric.score(metric.distance(&a, &b)))))
        }
        // Late-interaction (ColBERT) scoring over multi-vectors (#1978): for
        // each query token, its best match among the document's tokens, summed.
        // Not in Neo4j. Raw dot or cosine, not the [0, 1] rescale of the
        // functions above: a MaxSim is a sum, so it has no fixed range anyway.
        "vector.similarity.maxsim" => {
            let who = "vector.similarity.maxSim";
            let query = multi_vector_arg(&args[0], who)?;
            let doc = multi_vector_arg(&args[1], who)?;
            if query[0].len() != doc[0].len() {
                return Err(ExecutionError::bad_argument(format!(
                    "`{who}()` takes query and document tokens of the same dimension; \
                     got {} and {}",
                    query[0].len(),
                    doc[0].len()
                )));
            }
            let cosine = match args.get(2) {
                None => false,
                Some(Value::Property(PropertyValue::String(m))) => {
                    match m.to_ascii_uppercase().as_str() {
                        "DOT" => false,
                        "COSINE" => true,
                        other => {
                            return Err(ExecutionError::bad_argument(format!(
                                "`{who}()`: unknown metric '{other}'; expected DOT or COSINE"
                            )))
                        }
                    }
                }
                Some(_) => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{who}()` takes the metric as a string, DOT or COSINE"
                    )))
                }
            };
            if cosine && query.iter().chain(&doc).any(|t| is_zero_vector(t)) {
                // As `vector.similarity.cosine`: a zero token has no direction.
                return Ok(Value::Null);
            }
            Ok(Value::Property(PropertyValue::Float(max_sim(&query, &doc, cosine))))
        }
        // The inner product of two sparse vectors (#1978), the scoring of
        // learned sparse retrievers such as SPLADE. Not in Neo4j.
        "vector.similarity.sparsedot" => {
            let who = "vector.similarity.sparseDot";
            let (a, b) = (sparse_vector_arg(&args[0], who)?, sparse_vector_arg(&args[1], who)?);
            Ok(Value::Property(PropertyValue::Float(sparse_dot(&a, &b))))
        }
        // A MUVERA fixed-dimensional encoding of a multi-vector (#1978): one
        // vector whose inner product with another side's encoding estimates
        // MaxSim, so a multi-vector can go in an ordinary vector index for
        // candidate generation. Rerank with `vector.similarity.maxSim`.
        "vector.muvera.encode" => {
            let who = "vector.muvera.encode";
            let tokens = multi_vector_arg(&args[0], who)?;
            use crate::vector::muvera::{encode, Params, Role};
            let role = match &args[1] {
                Value::Property(PropertyValue::String(r)) => match r.to_ascii_uppercase().as_str() {
                    "QUERY" => Role::Query,
                    "DOCUMENT" => Role::Document,
                    other => {
                        return Err(ExecutionError::bad_argument(format!(
                            "`{who}()`: unknown role '{other}'; expected QUERY or DOCUMENT"
                        )))
                    }
                },
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{who}()` takes the role as a string, QUERY or DOCUMENT"
                    )))
                }
            };
            let mut params = Params::default();
            match args.get(2) {
                None => {}
                Some(Value::Property(PropertyValue::Map(options))) => {
                    for (key, value) in options {
                        let n = match value {
                            PropertyValue::Integer(i) if *i >= 0 => *i as u64,
                            _ => {
                                return Err(ExecutionError::bad_argument(format!(
                                    "`{who}()`: option `{key}` must be a non-negative integer"
                                )))
                            }
                        };
                        let small = || usize::try_from(n).unwrap_or(usize::MAX);
                        match key.as_str() {
                            "bits" => params.bits = small(),
                            "projection" => params.projection = small(),
                            "repetitions" => params.repetitions = small(),
                            "seed" => params.seed = n,
                            other => {
                                return Err(ExecutionError::bad_argument(format!(
                                    "`{who}()`: unknown option `{other}`; expected bits, \
                                     projection, repetitions or seed"
                                )))
                            }
                        }
                    }
                }
                Some(_) => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{who}()` takes its options as a map, such as \
                         {{bits: 4, projection: 8, repetitions: 8, seed: 0}}"
                    )))
                }
            }
            let encoded = encode(&tokens, role, &params)
                .map_err(|e| ExecutionError::bad_argument(format!("`{who}()`: {e}")))?;
            Ok(Value::Property(PropertyValue::Vector(encoded)))
        }
        // A distance, lower is better, by the metric named in the third
        // argument -- Neo4j's `vector_distance`, under both spellings.
        "vector.distance" | "vector_distance" => {
            let (a, b) = vector_pair(&args[0], &args[1], name)?;
            let metric = match &args[2] {
                Value::Property(PropertyValue::String(m)) => m.to_ascii_uppercase(),
                _ => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{name}()` takes the metric as a string, one of {}",
                        VECTOR_DISTANCE_METRICS.join(", ")
                    )))
                }
            };
            use crate::vector::DistanceMetric as M;
            let d = match metric.as_str() {
                "EUCLIDEAN" => M::L2.distance(&a, &b) as f64,
                // No index kernel reports these two; computed here, in f64.
                "EUCLIDEAN_SQUARED" => a
                    .iter()
                    .zip(&b)
                    .map(|(x, y)| (*x as f64 - *y as f64).powi(2))
                    .sum(),
                "MANHATTAN" => a.iter().zip(&b).map(|(x, y)| (*x as f64 - *y as f64).abs()).sum(),
                "COSINE" => {
                    if is_zero_vector(&a) || is_zero_vector(&b) {
                        return Ok(Value::Null);
                    }
                    M::Cosine.distance(&a, &b) as f64
                }
                // The inner-product kernel reports `1 - a.b`; Neo4j's DOT
                // distance is `-(a.b)`.
                "DOT" => M::InnerProduct.distance(&a, &b) as f64 - 1.0,
                "HAMMING" => a.iter().zip(&b).filter(|(x, y)| x != y).count() as f64,
                other => {
                    return Err(ExecutionError::bad_argument(format!(
                        "`{name}()`: unknown metric '{other}'; expected one of {}",
                        VECTOR_DISTANCE_METRICS.join(", ")
                    )))
                }
            };
            Ok(Value::Property(PropertyValue::Float(d)))
        }
        // CY-22: Math constants & minor functions
        "e" => Ok(Value::Property(PropertyValue::Float(std::f64::consts::E))),
        "log10" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Float(v.log10()))) }
        "isnan" => { let v = extract_float(&args[0])?; Ok(Value::Property(PropertyValue::Boolean(v.is_nan()))) }
        // CY-24: elementId()
        "elementid" => {
            match &args[0] {
                Value::NodeRef(id) | Value::Node(id, _) => Ok(Value::Property(PropertyValue::String(format!("node:{}", id.as_u64())))),
                Value::EdgeRef(id, ..) | Value::Edge(id, _) => Ok(Value::Property(PropertyValue::String(format!("edge:{}", id.as_u64())))),
                _ => Err(ExecutionError::TypeError("elementId() requires a node or edge".to_string())),
            }
        }
        // CY-25: randomUUID()
        "randomuuid" => {
            use std::time::{SystemTime, UNIX_EPOCH};
            let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            // A seeded statement draws the bits from its seed, so an export
            // that mints ids rebuilds with the same ones (ML-08, #1747).
            let seed = statement_rng::seeded_u128().unwrap_or(t.as_nanos());
            // Simple v4-like UUID (not cryptographically secure, but unique enough)
            let uuid = format!("{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
                (seed & 0xFFFFFFFF) as u32,
                ((seed >> 32) & 0xFFFF) as u16,
                ((seed >> 48) & 0x0FFF) as u16,
                (0x8000 | ((seed >> 60) & 0x3FFF)) as u16,
                (seed >> 76) as u64 ^ (seed & 0xFFFFFFFFFFFF) as u64,
            );
            Ok(Value::Property(PropertyValue::String(uuid)))
        }
        // CY-26: valueType()
        "valuetype" => {
            let type_name = match &args[0] {
                Value::Property(PropertyValue::Integer(_)) => "INTEGER",
                Value::Property(PropertyValue::Float(_)) => "FLOAT",
                Value::Property(PropertyValue::String(_)) => "STRING",
                Value::Property(PropertyValue::Boolean(_)) => "BOOLEAN",
                Value::Property(PropertyValue::Array(_)) => "LIST",
                Value::Property(PropertyValue::Map(_)) => "MAP",
                Value::Property(PropertyValue::Null) => "NULL",
                Value::NodeRef(_) | Value::Node(_, _) => "NODE",
                Value::EdgeRef(..) | Value::Edge(_, _) => "RELATIONSHIP",
                Value::Path { .. } => "PATH",
                Value::Null => "NULL",
                _ => "ANY",
            };
            Ok(Value::Property(PropertyValue::String(type_name.to_string())))
        }
        // CY-27: toBoolean and OrNull variants
        "toboolean" => {
            match &args[0] {
                Value::Property(PropertyValue::Boolean(b)) => Ok(Value::Property(PropertyValue::Boolean(*b))),
                Value::Property(PropertyValue::String(s)) => match s.to_lowercase().as_str() {
                    "true" => Ok(Value::Property(PropertyValue::Boolean(true))),
                    "false" => Ok(Value::Property(PropertyValue::Boolean(false))),
                    // A string that is not a boolean converts to null, not to
                    // an error: `toBoolean('')` is a *question* about the
                    // string, and "no" is an answer. Erroring killed the whole
                    // query -- `UNWIND [null, '', ' tru '] AS x RETURN
                    // toBoolean(x)` returned nothing at all rather than three
                    // nulls (#907).
                    _ => Ok(Value::Property(PropertyValue::Null)),
                },
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Boolean(*i != 0))),
                Value::Null | Value::Property(PropertyValue::Null) => Ok(Value::Null),
                _ => Err(ExecutionError::TypeError("toBoolean() requires a boolean, string, or integer".to_string())),
            }
        }
        "tobooleanornull" => {
            match &args[0] {
                Value::Property(PropertyValue::Boolean(b)) => Ok(Value::Property(PropertyValue::Boolean(*b))),
                Value::Property(PropertyValue::String(s)) => match s.to_lowercase().as_str() {
                    "true" => Ok(Value::Property(PropertyValue::Boolean(true))),
                    "false" => Ok(Value::Property(PropertyValue::Boolean(false))),
                    _ => Ok(Value::Null),
                },
                _ => Ok(Value::Null),
            }
        }
        "tointegerornull" => {
            match &args[0] {
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Integer(*i))),
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Integer(*f as i64))),
                Value::Property(PropertyValue::String(s)) => Ok(s.parse::<i64>().map(|i| Value::Property(PropertyValue::Integer(i))).unwrap_or(Value::Null)),
                _ => Ok(Value::Null),
            }
        }
        "tofloatornull" => {
            match &args[0] {
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::Float(*f))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::Float(*i as f64))),
                Value::Property(PropertyValue::String(s)) => Ok(s.parse::<f64>().map(|f| Value::Property(PropertyValue::Float(f))).unwrap_or(Value::Null)),
                _ => Ok(Value::Null),
            }
        }
        "tostringornull" => {
            match &args[0] {
                Value::Property(PropertyValue::String(s)) => Ok(Value::Property(PropertyValue::String(s.clone()))),
                Value::Property(PropertyValue::Integer(i)) => Ok(Value::Property(PropertyValue::String(i.to_string()))),
                Value::Property(PropertyValue::Float(f)) => Ok(Value::Property(PropertyValue::String(f.to_string()))),
                Value::Property(PropertyValue::Boolean(b)) => Ok(Value::Property(PropertyValue::String(b.to_string()))),
                _ => Ok(Value::Null),
            }
        }
        // Last, so a built-in always wins; registering a built-in's name is
        // refused anyway (LANG-10, #1674).
        _ if crate::udf::function(name).is_some() => {
            crate::udf::function(name).expect("checked").call(args)
        }
        _ => Err(ExecutionError::RuntimeError(format!(
            "Unknown function: `{name}`.{}",
            crate::query::suggest::closest(name, KNOWN_FUNCTIONS.iter().copied())
                .map_or_else(String::new, |known| format!(" Did you mean `{known}()`?"))
        ))),
    }
}

/// Helper: extract string from Value
pub(super) fn extract_string(val: &Value) -> ExecutionResult<String> {
    match val {
        Value::Property(PropertyValue::String(s)) => Ok(s.clone()),
        _ => Err(ExecutionError::TypeError("Expected string argument".to_string())),
    }
}

fn signal_scalar_to_property(s: crate::graph::signals::SignalScalar) -> PropertyValue {
    match s {
        crate::graph::signals::SignalScalar::Integer(i) => PropertyValue::Integer(i),
        crate::graph::signals::SignalScalar::Float(f) => PropertyValue::Float(f),
    }
}

fn epoch_ms_to_zoned_datetime(ts_ms: i64) -> PropertyValue {
    PropertyValue::ZonedDateTime {
        secs: ts_ms.div_euclid(1_000),
        nanos: (ts_ms.rem_euclid(1_000) as u32) * 1_000_000,
        offset_seconds: 0,
        zone: None,
    }
}

fn extract_signal_entity(
    val: &Value,
    who: &str,
) -> ExecutionResult<crate::graph::signals::SignalEntity> {
    match val {
        Value::Node(id, _) | Value::NodeRef(id) => {
            Ok(crate::graph::signals::SignalEntity::Node(*id))
        }
        Value::Edge(id, _) | Value::EdgeRef(id, ..) => {
            Ok(crate::graph::signals::SignalEntity::Edge(*id))
        }
        Value::Property(PropertyValue::Integer(i)) if *i >= 0 => {
            Ok(crate::graph::signals::SignalEntity::Node(NodeId::new(*i as u64)))
        }
        other => Err(ExecutionError::TypeError(format!(
            "`{who}()` expects a node, relationship, or non-negative entity id as first argument; got {other:?}"
        ))),
    }
}

fn extract_kinematic_entity_id(val: &Value, who: &str) -> ExecutionResult<u64> {
    match val {
        Value::Node(id, _) | Value::NodeRef(id) => Ok(id.as_u64()),
        // Not a relationship: its id would be read as a node's.
        Value::Property(PropertyValue::Integer(i)) if *i >= 0 => Ok(*i as u64),
        other => Err(ExecutionError::TypeError(format!(
            "`{who}()` expects a node or a non-negative node id; got {other:?}"
        ))),
    }
}

fn extract_duration_ms(val: &Value, who: &str) -> ExecutionResult<i64> {
    match val {
        Value::Property(PropertyValue::Duration {
            months,
            days,
            seconds,
            nanos,
        }) => {
            let total_days = months.saturating_mul(30).saturating_add(*days);
            let ms = total_days
                .saturating_mul(86_400_000)
                .saturating_add(seconds.saturating_mul(1_000))
                .saturating_add((*nanos as i64) / 1_000_000);
            if ms < 0 {
                return Err(ExecutionError::bad_argument(format!(
                    "`{who}()` window duration must be non-negative"
                )));
            }
            Ok(ms)
        }
        Value::Property(PropertyValue::Integer(ms)) if *ms >= 0 => Ok(*ms),
        other => Err(ExecutionError::TypeError(format!(
            "`{who}()` expects a Cypher duration (e.g. `duration('PT5M')`), got {other:?}"
        ))),
    }
}

fn extract_property_timestamp_ms(pv: &PropertyValue, who: &str) -> ExecutionResult<i64> {
    match pv {
        PropertyValue::ZonedDateTime { secs, nanos, .. }
        | PropertyValue::LocalDateTime { secs, nanos } => {
            Ok(secs.saturating_mul(1_000) + (*nanos as i64) / 1_000_000)
        }
        PropertyValue::DateTime(ms) | PropertyValue::Integer(ms) => Ok(*ms),
        PropertyValue::Float(ms) if ms.is_finite() => Ok(*ms as i64),
        PropertyValue::String(s) => chrono::DateTime::parse_from_rfc3339(s)
            .map(|dt| dt.timestamp_millis())
            .map_err(|e| {
                ExecutionError::TypeError(format!(
                    "`{who}()`: unable to parse timestamp {s:?}: {e}"
                ))
            }),
        other => Err(ExecutionError::TypeError(format!(
            "`{who}()` expected a datetime or epoch-ms timestamp, got {other:?}"
        ))),
    }
}

fn extract_timestamp_ms(val: &Value, who: &str) -> ExecutionResult<i64> {
    match val {
        Value::Property(pv) => extract_property_timestamp_ms(pv, who),
        other => Err(ExecutionError::TypeError(format!(
            "`{who}()` expected a datetime or epoch-ms timestamp, got {other:?}"
        ))),
    }
}

fn parse_inline_series_ring(
    val: &Value,
    who: &str,
) -> ExecutionResult<crate::graph::signals::SignalRingBuffer> {
    let items: Vec<PropertyValue> = match val {
        Value::Property(PropertyValue::Array(xs)) => xs.clone(),
        Value::List(xs) => xs
            .iter()
            .map(|v| match v {
                Value::Property(p) => Ok(p.clone()),
                other => Err(ExecutionError::TypeError(format!(
                    "`{who}()` series element must be a `[timestamp, value]` pair, got {other:?}"
                ))),
            })
            .collect::<ExecutionResult<Vec<_>>>()?,
        other => {
            return Err(ExecutionError::TypeError(format!(
                "`{who}()` expects a series list `[[timestamp, value], ...]`, got {other:?}"
            )))
        }
    };

    let mut ring =
        crate::graph::signals::SignalRingBuffer::with_capacity(items.len().max(4));
    for (idx, item) in items.iter().enumerate() {
        let pair = match item {
            PropertyValue::Array(p) if p.len() >= 2 => p,
            PropertyValue::Vector(v) if v.len() >= 2 => {
                ring.push(
                    crate::graph::signals::SignalSample {
                        timestamp_ms: v[0] as i64,
                        value: crate::graph::signals::SignalScalar::Float(v[1] as f64),
                    },
                    (idx + 1) as u64,
                );
                continue;
            }
            other => {
                return Err(ExecutionError::TypeError(format!(
                    "`{who}()` series element #{idx} must be `[timestamp, value]`, got {other:?}"
                )))
            }
        };
        let ts_ms = extract_property_timestamp_ms(&pair[0], who)?;
        let scalar = match &pair[1] {
            PropertyValue::Integer(i) => crate::graph::signals::SignalScalar::Integer(*i),
            PropertyValue::Float(f) if f.is_finite() => {
                crate::graph::signals::SignalScalar::Float(*f)
            }
            other => {
                return Err(ExecutionError::TypeError(format!(
                    "`{who}()` series value #{idx} must be numeric, got {other:?}"
                )))
            }
        };
        ring.push(
            crate::graph::signals::SignalSample {
                timestamp_ms: ts_ms,
                value: scalar,
            },
            (idx + 1) as u64,
        );
    }
    Ok(ring)
}

fn eval_inline_series_last(val: &Value) -> ExecutionResult<Value> {
    let ring = parse_inline_series_ring(val, "series.last")?;
    match ring.latest() {
        Some(s) => Ok(Value::Property(signal_scalar_to_property(s.value))),
        None => Ok(Value::Null),
    }
}

fn eval_inline_series_window(
    val: &Value,
    window_ms: i64,
    op: crate::graph::signals::SignalWindowOp,
    who: &str,
) -> ExecutionResult<Value> {
    let ring = parse_inline_series_ring(val, who)?;
    match ring.aggregate_window(window_ms, op, None) {
        Some(v) => Ok(Value::Property(PropertyValue::Float(v))),
        None => Ok(Value::Null),
    }
}

/// The metrics `vector.distance` takes, as Neo4j names them.
pub(super) const VECTOR_DISTANCE_METRICS: &[&str] =
    &["EUCLIDEAN", "EUCLIDEAN_SQUARED", "MANHATTAN", "COSINE", "DOT", "HAMMING"];

/// A vector argument of the `vector.*` functions (#1980): a non-empty list
/// of finite numbers.
pub(super) fn vector_arg(v: &Value, who: &str) -> ExecutionResult<Vec<f32>> {
    let vector = match v {
        Value::Property(pv) => pv.to_vector(),
        Value::List(items) => items
            .iter()
            .map(|item| match item {
                Value::Property(PropertyValue::Float(f)) => Some(*f as f32),
                Value::Property(PropertyValue::Integer(i)) => Some(*i as f32),
                _ => None,
            })
            .collect(),
        _ => None,
    };
    match vector {
        Some(v) if !v.is_empty() && v.iter().all(|x| x.is_finite()) => Ok(v),
        _ => Err(ExecutionError::TypeError(format!(
            "`{who}()` takes vectors: non-empty lists of finite numbers"
        ))),
    }
}

/// Two vectors of the same dimension, as every `vector.*` function needs.
pub(super) fn vector_pair(a: &Value, b: &Value, who: &str) -> ExecutionResult<(Vec<f32>, Vec<f32>)> {
    let (a, b) = (vector_arg(a, who)?, vector_arg(b, who)?);
    if a.len() != b.len() {
        return Err(ExecutionError::bad_argument(format!(
            "`{who}()` takes two vectors of the same dimension; got {} and {}",
            a.len(),
            b.len()
        )));
    }
    Ok((a, b))
}

pub(super) fn is_zero_vector(v: &[f32]) -> bool {
    v.iter().all(|x| *x == 0.0)
}

/// A multi-vector argument of `vector.similarity.maxSim` (#1978): a non-empty
/// list of vectors (one per token), all of one dimension. Either a list
/// literal of lists or a stored property holding one.
pub(super) fn multi_vector_arg(v: &Value, who: &str) -> ExecutionResult<Vec<Vec<f32>>> {
    let bad = || {
        ExecutionError::TypeError(format!(
            "`{who}()` takes multi-vectors: non-empty lists of vectors, \
             such as [[0.1, 0.2], [0.3, 0.4]]"
        ))
    };
    let token = |t: Option<Vec<f32>>| match t {
        Some(t) if !t.is_empty() && t.iter().all(|x| x.is_finite()) => Ok(t),
        _ => Err(bad()),
    };
    let tokens = match v {
        Value::List(items) => items
            .iter()
            .map(|item| match item {
                Value::Property(pv) => token(pv.to_vector()),
                Value::List(_) => vector_arg(item, who).map_err(|_| bad()),
                _ => Err(bad()),
            })
            .collect::<ExecutionResult<Vec<_>>>()?,
        Value::Property(PropertyValue::Array(items)) => items
            .iter()
            .map(|item| token(item.to_vector()))
            .collect::<ExecutionResult<Vec<_>>>()?,
        _ => return Err(bad()),
    };
    if tokens.is_empty() {
        return Err(bad());
    }
    let dim = tokens[0].len();
    if let Some(t) = tokens.iter().find(|t| t.len() != dim) {
        return Err(ExecutionError::bad_argument(format!(
            "`{who}()` takes tokens of the same dimension; got {dim} and {}",
            t.len()
        )));
    }
    Ok(tokens)
}

/// ColBERT's MaxSim: the sum over query tokens of the best dot product (or
/// cosine) against any document token. In f64. No token may be zero when
/// `cosine` is set; the caller checks.
pub(super) fn max_sim(query: &[Vec<f32>], doc: &[Vec<f32>], cosine: bool) -> f64 {
    let dot = |a: &[f32], b: &[f32]| -> f64 {
        a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum()
    };
    let norm = |a: &[f32]| dot(a, a).sqrt();
    let doc_norms: Vec<f64> = doc.iter().map(|d| norm(d)).collect();
    query
        .iter()
        .map(|q| {
            let qn = norm(q);
            doc.iter()
                .zip(&doc_norms)
                .map(|(d, dn)| if cosine { dot(q, d) / (qn * dn) } else { dot(q, d) })
                .fold(f64::NEG_INFINITY, f64::max)
        })
        .sum()
}

/// A sparse vector argument of `vector.similarity.sparseDot` (#1978), as
/// `(dimension, weight)` pairs sorted by dimension. Two spellings:
///
/// * `{indices: [3, 17], values: [0.5, 1.2]}` -- Qdrant's, parallel lists;
/// * `{`3`: 0.5, `17`: 1.2}` -- a map from dimension to weight. Cypher map keys
///   are strings, so each key must read as a non-negative integer.
///
/// Dimensions are non-negative integers, each at most once; weights are
/// finite numbers. An empty map is the empty vector, whose product with
/// anything is 0.
pub(super) fn sparse_vector_arg(v: &Value, who: &str) -> ExecutionResult<Vec<(u64, f64)>> {
    let bad = |why: &str| {
        ExecutionError::bad_argument(format!(
            "`{who}()` takes sparse vectors, {{indices: [..], values: [..]}} or \
             {{`<dimension>`: weight, ..}}; {why}"
        ))
    };
    let entries: Vec<(String, Value)> = match v {
        Value::Map(m) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        Value::Property(PropertyValue::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), Value::Property(v.clone())))
            .collect(),
        _ => return Err(bad("got something that is not a map")),
    };
    let weight = |w: &Value| match w {
        Value::Property(PropertyValue::Float(f)) if f.is_finite() => Some(*f),
        Value::Property(PropertyValue::Integer(i)) => Some(*i as f64),
        _ => None,
    };
    let list = |l: &Value| -> Option<Vec<Value>> {
        match l {
            Value::List(items) => Some(items.clone()),
            Value::Property(PropertyValue::Array(items)) => {
                Some(items.iter().cloned().map(Value::Property).collect())
            }
            Value::Property(PropertyValue::Vector(items)) => Some(
                items
                    .iter()
                    .map(|f| Value::Property(PropertyValue::Float(*f as f64)))
                    .collect(),
            ),
            _ => None,
        }
    };
    let has = |k: &str| entries.iter().any(|(key, _)| key == k);
    let mut pairs: Vec<(u64, f64)> = if entries.len() == 2 && has("indices") && has("values") {
        let get = |k: &str| entries.iter().find(|(key, _)| key == k).map(|(_, v)| v).unwrap();
        let indices = list(get("indices")).ok_or_else(|| bad("`indices` is not a list"))?;
        let values = list(get("values")).ok_or_else(|| bad("`values` is not a list"))?;
        if indices.len() != values.len() {
            return Err(bad(&format!(
                "`indices` has {} entries and `values` {}",
                indices.len(),
                values.len()
            )));
        }
        indices
            .iter()
            .zip(&values)
            .map(|(i, w)| {
                let i = match i {
                    Value::Property(PropertyValue::Integer(i)) if *i >= 0 => *i as u64,
                    _ => return Err(bad("an index is not a non-negative integer")),
                };
                let w = weight(w).ok_or_else(|| bad("a value is not a finite number"))?;
                Ok((i, w))
            })
            .collect::<ExecutionResult<_>>()?
    } else {
        entries
            .iter()
            .map(|(k, w)| {
                let i = k.parse::<u64>().map_err(|_| {
                    bad(&format!("key '{k}' is not a non-negative integer dimension"))
                })?;
                let w = weight(w).ok_or_else(|| {
                    bad(&format!("the weight of '{k}' is not a finite number"))
                })?;
                Ok((i, w))
            })
            .collect::<ExecutionResult<_>>()?
    };
    pairs.sort_by_key(|(i, _)| *i);
    if let Some(w) = pairs.windows(2).find(|w| w[0].0 == w[1].0) {
        return Err(bad(&format!("dimension {} appears twice", w[0].0)));
    }
    Ok(pairs)
}

/// The inner product of two sparse vectors sorted by dimension: a merge.
pub(super) fn sparse_dot(a: &[(u64, f64)], b: &[(u64, f64)]) -> f64 {
    let (mut i, mut j, mut sum) = (0, 0, 0.0);
    while i < a.len() && j < b.len() {
        match a[i].0.cmp(&b[j].0) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                sum += a[i].1 * b[j].1;
                i += 1;
                j += 1;
            }
        }
    }
    sum
}

/// Helper: extract integer from Value
pub(super) fn extract_int(val: &Value) -> ExecutionResult<i64> {
    match val {
        Value::Property(PropertyValue::Integer(i)) => Ok(*i),
        _ => Err(ExecutionError::TypeError("Expected integer argument".to_string())),
    }
}

/// Helper: extract float from Value (with integer promotion)
pub(super) fn extract_float(val: &Value) -> ExecutionResult<f64> {
    match val {
        Value::Property(PropertyValue::Float(f)) => Ok(*f),
        Value::Property(PropertyValue::Integer(i)) => Ok(*i as f64),
        _ => Err(ExecutionError::TypeError("Expected numeric argument".to_string())),
    }
}

/// Add duration components to a DateTime (millis timestamp)

/// `duration * number` and `duration / number`.
///
/// Scaling a duration is not scaling three independent numbers. The TCK pins
/// the rule:
///
/// ```text
/// P12Y5M14DT16H13M10.000000001S * 0.5  ->  P6Y2M22DT13H21M8S
/// ```
///
/// 149 months halved is 74.5, and the half **carries into days at 30 days per
/// month** — 14 days becomes 22. Hours do *not* carry into days: the input's
/// 16h doubles to `32H` and stays there, because a day is not always 24 hours
/// once zones are involved and Cypher declines to assume it is.
///
/// So months and the days-and-below part scale separately, with one carry
/// between them and none below.
pub(super) fn scale_duration(
    months: i64,
    days: i64,
    seconds: i64,
    nanos: i32,
    factor: f64,
) -> Result<PropertyValue, ExecutionError> {
    if !factor.is_finite() {
        return Err(ExecutionError::RuntimeError(
            "cannot scale a duration by a non-finite number".to_string(),
        ));
    }
    // The mean Gregorian month: 365.2425 / 12. **Not 30.**
    //
    // Derived from the TCK rather than assumed. `P12Y5M14DT16H13M10S * 0.5`
    // is `P6Y2M22DT13H21M8S`, and reaching 13:21:08 from a half-month carry
    // requires 30.4369 days per month; 30 gives 08:06:35, which is a
    // plausible-looking wrong answer.
    const DAYS_PER_MONTH: f64 = 365.2425 / 12.0;

    let scaled_months = months as f64 * factor;
    let whole_months = scaled_months.trunc();
    let carry_days = (scaled_months - whole_months) * DAYS_PER_MONTH;

    // Days and the sub-day part scale separately: a day is not always 24 hours
    // once zones are involved, so Cypher does not carry hours into days.
    // Doubling 14D16H gives `28DT32H`, not `29DT8H` -- normalising looks
    // tidier and is wrong.
    let scaled_days = days as f64 * factor + carry_days;
    let whole_days = scaled_days.trunc();
    let day_remainder_nanos = (scaled_days - whole_days) * 86_400.0 * 1e9;

    // The sub-second part in integers where it can be. A float round-trip of
    // (seconds * 1e9 + nanos) loses the last nanosecond at these magnitudes --
    // it rendered `8.000000001S` where the TCK expects `8S`.
    let sub_day_exact = (seconds as i128) * 1_000_000_000 + nanos as i128;
    // Each part is rounded **before** they are added, not after. Adding first
    // then rounding turns 29195000000000.5 + 18873000000000.027 into one extra
    // nanosecond, and the TCK's halving case expects exactly `8S`. Two roundings
    // of well-conditioned quantities beat one rounding of their sum here,
    // because the .5 and the .027 are independent artefacts.
    let scaled_sub = if factor == factor.trunc() && factor.abs() < 1e15 {
        // An integral factor multiplies exactly, with no float involved.
        sub_day_exact * (factor as i128)
    } else {
        // Ties to **even**, not away from zero. `58390000000001 * 0.5` is
        // exactly `...000.5`, and `.round()` takes it up to `...001` where the
        // TCK expects `8S` with no fraction. Half-away-from-zero also biases
        // every exact tie upward, which accumulates; banker's rounding does
        // not, and is what the reference agrees with.
        (sub_day_exact as f64 * factor).round_ties_even() as i128
    };
    let sub_day = scaled_sub + day_remainder_nanos.round_ties_even() as i128;

    Ok(PropertyValue::Duration {
        months: whole_months as i64,
        days: whole_days as i64,
        seconds: (sub_day / 1_000_000_000) as i64,
        nanos: (sub_day % 1_000_000_000) as i32,
    })
}

/// Nanoseconds since the epoch that a temporal value denotes, and a way back.
///
/// `Date` is midnight and `LocalTime`/`Time` have no date, so these are the
/// only two functions that decide what "the same value, shifted" means. Keeping
/// that decision in one place is the point: the shift used to be written inline
/// per operator, which is how `+` and `-` came to disagree about whether months
/// were calendar months.
/// The zone a value carries, if it carries one.
///
/// A `ZonedDateTime` may name a *region* whose offset depends on the moment it
/// is applied to — `Europe/Stockholm` is +02:00 in summer and +01:00 in winter
/// — so the name is kept rather than collapsed to the stored offset. A `Time`
/// only ever carries a fixed offset.
///
/// The legacy `DateTime` is deliberately absent: it exists for snapshot
/// compatibility and is already read as UTC everywhere.
/// The UTC offset a value carries, if it carries one.
///
/// A `LocalTime` or `LocalDateTime` has none; a `Date` has none. Only the two
/// zoned types answer, and the caller decides what "none" means -- inheriting
/// zero and inheriting nothing are different (#838).
pub(super) fn offset_seconds_of(v: &PropertyValue) -> Option<i32> {
    match v {
        PropertyValue::Time { offset_seconds, .. }
        | PropertyValue::ZonedDateTime { offset_seconds, .. } => Some(*offset_seconds),
        PropertyValue::DateTime(_) => Some(0),
        _ => None,
    }
}

pub(super) fn zone_of(v: &PropertyValue) -> Option<crate::query::executor::temporal::TzSpec> {
    use crate::query::executor::temporal::{parse_timezone_spec, TzSpec};
    match v {
        PropertyValue::ZonedDateTime { zone, offset_seconds, .. } => Some(
            zone.as_deref()
                .and_then(|z| parse_timezone_spec(z).ok())
                .unwrap_or(TzSpec::Offset(*offset_seconds)),
        ),
        PropertyValue::Time { offset_seconds, .. } => Some(TzSpec::Offset(*offset_seconds)),
        _ => None,
    }
}

/// Both values as instants, with an unzoned value read **in the other's zone**.
///
/// Cypher does not compare a local temporal against a zoned one by treating the
/// local one as UTC. The local one is placed in the zoned one's zone, and only
/// then are the two instants compared:
///
/// ```text
/// duration.between(localdatetime('2015-07-21T21:40:32.142'),
///                  datetime('2015-07-21T21:40:32.142+0100'))   ->  PT0S
/// ```
///
/// Reading the left side as UTC gives `PT1H`. Every wrong answer in this class
/// was off by exactly one offset, which is why it looked like a sign or
/// rounding bug rather than a missing rule.
///
/// Two consequences that are easy to miss:
///
///   * **A value with no date borrows the other's.** `duration.between` of a
///     `time` and a `datetime` compares them on the datetime's day — otherwise
///     the time-of-day sits at the epoch and the answer is decades.
///   * **DST is resolved at the local side's own wall clock**, not the zoned
///     side's. On 2017-10-29 Stockholm falls back at 03:00, so a local
///     midnight is still +02:00 while 04:00 is already +01:00:
///
/// ```text
/// duration.between(localdatetime({year: 2017, month: 10, day: 29, hour: 0}),
///                  datetime({year: 2017, month: 10, day: 29, hour: 4,
///                            timezone: 'Europe/Stockholm'}))    ->  PT5H
/// ```
///
/// `PT5H`, not the `PT4H` the wall clocks suggest. That one hour is the whole
/// reason this cannot be done by subtracting local readings (#821).
///
/// Returns `None` when neither side is zoned, leaving the existing local-only
/// paths untouched.
pub(super) fn zone_aligned_instants(a: &PropertyValue, b: &PropertyValue) -> Option<(i128, i128)> {
    use crate::query::executor::temporal::resolve_offset;
    let (za, zb) = (zone_of(a), zone_of(b));
    if za.is_none() && zb.is_none() {
        return None;
    }
    let (da, db) = (date_part_of(a), date_part_of(b));
    // A date-less value borrows the other's day. When neither has one — two
    // `time`s — the day is arbitrary and cancels.
    let (day_a, day_b) = (da.or(db).unwrap_or(0), db.or(da).unwrap_or(0));
    // A clock-less value is midnight, which is what a bare `date` means.
    let (ta, tb) = (time_part_of(a).unwrap_or(0), time_part_of(b).unwrap_or(0));
    let instant = |own: &Option<_>, other: &Option<_>, day: i64, nanos_of_day: i64| {
        // Own zone first; the other's only when there is none of one's own.
        let spec: Option<crate::query::executor::temporal::TzSpec> =
            own.clone().or_else(|| other.clone());
        let offset = match &spec {
            Some(s) => resolve_offset(s, day, nanos_of_day).ok()?,
            None => 0,
        };
        // Seconds carry the day, so a far-off year cannot overflow the way a
        // nanosecond product does (#814).
        let secs = day as i128 * 86_400 + nanos_of_day.div_euclid(1_000_000_000) as i128
            - offset as i128;
        Some(secs * 1_000_000_000 + nanos_of_day.rem_euclid(1_000_000_000) as i128)
    };
    Some((
        instant(&za, &zb, day_a, ta)?,
        instant(&zb, &za, day_b, tb)?,
    ))
}

/// A `Value` as something a property can hold, or `None` if it cannot.
///
/// The distinction that matters is `Value::List` versus
/// `PropertyValue::Array`. `eval_expression` produces the latter only when
/// every element was already a literal, so `{xs: [date('1984-10-11')]}` --
/// or `[1 + 1]`, or `[abs(-1)]` -- arrives as a `Value::List`.
///
/// Five write paths each tested for `Value::Property` separately and each got
/// this wrong in its own way: two raised "refers to a variable that is not
/// bound here" about a query with no variables in it, one raised "must be a
/// scalar" about a list, and the relationship path **silently stored nothing**
/// -- `CREATE ()-[:R {xs: [date(...)]}]->()` succeeded with `xs` null (#831).
///
/// `Value::Null` is deliberately not handled here: the paths disagree about
/// whether an unbound variable is an error or a null property, and that
/// disagreement is theirs to keep.
pub(super) fn storable_property(v: &Value) -> Option<PropertyValue> {
    match v {
        // A list literal reaches here already folded into an `Array`, so the
        // element check has to look *inside* it: `[{num: 1}]` arrives as
        // `Array([Map(..)])` and was stored whole, giving a node a property no
        // Cypher expression can produce (#975).
        Value::Property(p) if !property_is_storable(p) => None,
        Value::Property(p) => Some(p.clone()),
        // A list built in the query rather than folded by the parser. Each
        // element is checked as a *list element*, which is stricter than as a
        // property in its own right: a bare map may be stored (NDS-08), a map
        // inside a list may not.
        Value::List(items) => items
            .iter()
            .map(|i| match i {
                Value::Property(PropertyValue::Map(_)) | Value::Map(_) => None,
                other => storable_property(other),
            })
            .collect::<Option<Vec<_>>>()
            .map(PropertyValue::Array),
        // A property can hold neither an entity nor a map.
        _ => None,
    }
}

/// Can this value be a property?
///
/// A property is a scalar or a list of scalars. A **map** is neither, at any
/// depth: `SET a.maplist = [{num: 1}]` must raise a TypeError rather than
/// storing something `properties(a)` can hand back but no query can build.
///
/// A bare map is left alone here. Storing one is a documented extension
/// (NDS-08, nested map properties) rather than an accident, and turning that
/// off is a decision this fix is not entitled to make; the TCK scenario is
/// about a list *containing* one.
pub(super) fn property_is_storable(p: &PropertyValue) -> bool {
    match p {
        PropertyValue::Array(items) => items
            .iter()
            .all(|i| !matches!(i, PropertyValue::Map(_)) && property_is_storable(i)),
        _ => true,
    }
}

pub(super) fn temporal_epoch_nanos(v: &PropertyValue) -> Option<i128> {
    match v {
        PropertyValue::Date(d) => Some(*d as i128 * 86_400 * 1_000_000_000),
        PropertyValue::LocalTime(n) => Some(*n as i128),
        PropertyValue::Time { nanos, offset_seconds } => {
            Some(*nanos as i128 - *offset_seconds as i128 * 1_000_000_000)
        }
        PropertyValue::LocalDateTime { secs, nanos } => {
            Some(*secs as i128 * 1_000_000_000 + *nanos as i128)
        }
        PropertyValue::ZonedDateTime { secs, nanos, .. } => {
            Some(*secs as i128 * 1_000_000_000 + *nanos as i128)
        }
        PropertyValue::DateTime(ms) => Some(*ms as i128 * 1_000_000),
        _ => None,
    }
}

/// Shift a temporal value by a duration, keeping its own type.
///
/// Months are calendar months, so they are applied to the date rather than as
/// a fixed number of seconds -- adding one month to 31 January is 28 February,
/// not 3 March. Days and below are exact.
pub(super) fn shift_temporal(
    v: &PropertyValue,
    months: i64,
    days: i64,
    seconds: i64,
    nanos: i64,
) -> Result<PropertyValue, ExecutionError> {
    // A `Date` has no clock, so a duration's **sub-day part is dropped** rather
    // than applied — and dropped *before* the components are combined.
    //
    // `days: -14` with a `+15h49m` remainder combines to -13.34 days, and
    // truncating that gives -13: one day off, because the fractional part
    // belongs to the clock the date does not have. Keeping the days field and
    // discarding the rest gives -14, which is what the calendar arithmetic
    // means.
    //
    // Addition looked correct throughout — a positive remainder truncates back
    // to the same day — so this only showed up on subtraction and on
    // mixed-sign durations (#817).
    let drop_sub_day = matches!(v, PropertyValue::Date(_));
    // A time of day has no calendar, so a duration's **date part is dropped**:
    // months and days cannot move a clock. This is the mirror of the rule
    // above, and it is why `localtime('12:31:14') + duration({months: 1,
    // days: -14, hours: 16})` is a time sixteen hours later and not an error
    // (#853).
    let drop_date_part = matches!(v, PropertyValue::LocalTime(_) | PropertyValue::Time { .. });
    let exact = if drop_sub_day {
        // Only the *sub-day remainder* is dropped, not the whole seconds
        // field. A duration's seconds can hold entire days -- `P25Y10M58D` +
        // `T67H56M27S` is 67 hours, nearly three days of them -- and those days
        // are calendar days a date can move by. Discarding the field wholesale
        // lost them: `date('1984-10-11') + duration({...})` answered 1997-10-10
        // where openCypher says 1997-10-11, and the subtraction missed by a day
        // the other way (#1001).
        //
        // The whole days come out by truncation toward zero, which is what
        // keeps #817 intact: there, `days: -14` with a `+15h49m` remainder
        // yields zero whole days, so `days` stays -14 rather than becoming the
        // -13 that combining and then truncating produced.
        let whole_days_in_seconds =
            (seconds as i128 * 1_000_000_000 + nanos as i128) / (86_400 * 1_000_000_000);
        (days as i128 + whole_days_in_seconds) * 86_400 * 1_000_000_000
    } else if drop_date_part {
        seconds as i128 * 1_000_000_000 + nanos as i128
    } else {
        days as i128 * 86_400 * 1_000_000_000
            + seconds as i128 * 1_000_000_000
            + nanos as i128
    };
    let months = if drop_date_part { 0 } else { months };

    // Calendar months first, on whatever date part the value has.
    let month_shift_nanos = if months == 0 {
        0i128
    } else {
        let day0 = match v {
            PropertyValue::Date(d) => *d,
            PropertyValue::LocalDateTime { secs, .. } => secs.div_euclid(86_400),
            PropertyValue::ZonedDateTime { secs, offset_seconds, .. } => {
                (secs + *offset_seconds as i64).div_euclid(86_400)
            }
            // A time of day has no calendar to move.
            _ => return Err(ExecutionError::TypeError(
                "cannot add months to a value with no date part".to_string(),
            )),
        };
        // Clamp the day into the target month, which is what a calendar month
        // shift means: 31 Jan + 1 month is 28/29 Feb.
        let shifted = crate::graph::civil::shift_months_clamped(day0, months)
            .ok_or_else(|| ExecutionError::RuntimeError("date out of range".into()))?;
        ((shifted - day0) as i128) * 86_400 * 1_000_000_000
    };

    // A date-time in a **named** zone has no single offset, so the shift
    // cannot be done on the instant alone (#824). Calendar parts -- months and
    // days -- move the local date-time, and the offset is then re-resolved from
    // the zone at the new local time; the clock parts are exact and move the
    // instant. That is java.time's split, which Neo4j follows:
    //
    //   2017-10-29T00:00+02:00[Europe/Stockholm] + P1D  = 2017-10-30T00:00+01:00
    //   2017-10-29T00:00+02:00[Europe/Stockholm] + PT24H = 2017-10-29T23:00+01:00
    //
    // Shifting the instant and keeping the old offset gave
    // 2017-10-30T00:00+02:00 -- an offset Stockholm does not have that day, so
    // the value read one instant by its zone name and another by its offset.
    if let PropertyValue::ZonedDateTime { secs, nanos: sub, offset_seconds, zone: Some(name) } = v {
        if let Ok(crate::query::executor::temporal::TzSpec::Named(tz)) =
            crate::query::executor::temporal::parse_timezone_spec(name)
        {
            const NS: i128 = 1_000_000_000;
            const DAY: i128 = 86_400 * NS;
            let local = (*secs as i128 + *offset_seconds as i128) * NS + *sub as i128;
            let calendar = if drop_date_part { 0 } else { days as i128 * DAY };
            let new_local = local + month_shift_nanos + calendar;
            let spec = crate::query::executor::temporal::TzSpec::Named(tz);
            let off = crate::query::executor::temporal::resolve_offset(
                &spec,
                new_local.div_euclid(DAY) as i64,
                new_local.rem_euclid(DAY) as i64,
            )?;
            let instant = new_local - off as i128 * NS + seconds as i128 * NS + nanos as i128;
            let utc = chrono::DateTime::from_timestamp(
                instant.div_euclid(NS) as i64,
                instant.rem_euclid(NS) as u32,
            )
            .ok_or_else(|| ExecutionError::RuntimeError("date-time out of range".into()))?
            .naive_utc();
            use chrono::{Offset as _, TimeZone as _};
            let offset_now = tz.offset_from_utc_datetime(&utc).fix().local_minus_utc();
            return Ok(PropertyValue::ZonedDateTime {
                secs: instant.div_euclid(NS) as i64,
                nanos: instant.rem_euclid(NS) as u32,
                offset_seconds: offset_now,
                zone: Some(name.clone()),
            });
        }
    }

    let total = temporal_epoch_nanos(v)
        .ok_or_else(|| ExecutionError::TypeError("not a temporal value".to_string()))?
        + month_shift_nanos
        + exact;
    Ok(rebuild_temporal_like(v, total))
}

/// Put an epoch-nanosecond total back into the same type it came from, so a
/// `Date` plus a duration is still a `Date`.
pub(super) fn rebuild_temporal_like(like: &PropertyValue, total_nanos: i128) -> PropertyValue {
    const DAY: i128 = 86_400 * 1_000_000_000;
    match like {
        PropertyValue::Date(_) => PropertyValue::Date(total_nanos.div_euclid(DAY) as i64),
        PropertyValue::LocalTime(_) => {
            PropertyValue::LocalTime(total_nanos.rem_euclid(DAY) as i64)
        }
        PropertyValue::Time { offset_seconds, .. } => PropertyValue::Time {
            nanos: (total_nanos + *offset_seconds as i128 * 1_000_000_000).rem_euclid(DAY) as i64,
            offset_seconds: *offset_seconds,
        },
        PropertyValue::LocalDateTime { .. } => PropertyValue::LocalDateTime {
            secs: total_nanos.div_euclid(1_000_000_000) as i64,
            nanos: total_nanos.rem_euclid(1_000_000_000) as u32,
        },
        PropertyValue::ZonedDateTime { offset_seconds, zone, .. } => PropertyValue::ZonedDateTime {
            secs: total_nanos.div_euclid(1_000_000_000) as i64,
            nanos: total_nanos.rem_euclid(1_000_000_000) as u32,
            offset_seconds: *offset_seconds,
            zone: zone.clone(),
        },
        _ => PropertyValue::DateTime((total_nanos / 1_000_000) as i64),
    }
}

/// `a - b` for two temporals: the duration between them.
/// `a - b` for two temporals, in **calendar** components.
///
/// ```text
/// duration.between(date('1984-10-11'), date('2015-06-24'))  ->  P30Y8M13D
/// ```
///
/// Not `P11213D`. Cypher counts whole months first and leaves the remainder in
/// days, because a month has no fixed length — the answer must be the one you
/// get by *counting off* years and months on a calendar, not by dividing
/// elapsed time.
///
/// The `-` operator on two temporals stays a plain elapsed difference
/// (`temporal_difference` below); only `duration.between` is calendar-aware.
/// That split is Cypher's, and collapsing the two would make the same
/// subtraction disagree with itself depending on which spelling was used
/// (#804).
pub(super) fn temporal_difference_calendar(
    a: &PropertyValue,
    b: &PropertyValue,
) -> Result<PropertyValue, ExecutionError> {
    use crate::graph::civil;

    // Only the components the two values **share** are compared. A date has no
    // time and a time has no date, so `duration.between(date(...),
    // localtime('16:30'))` is `PT16H30M` — the clock difference alone, with the
    // date side contributing nothing.
    //
    // Treating the missing part as zero instead gave `P-5396DT-7H-30M`: the
    // date's midnight measured against a time of day, which is a real duration
    // between two instants that were never comparable (#807).
    // A value with **no** temporal parts at all is not a temporal value, and
    // is rejected before any of the shared-component logic below. That is
    // different from a date having no clock: `duration.between("a", dt)` must
    // fail, while `duration.between(date, localtime)` must not. Defaulting a
    // missing part to zero conflated the two and made the string case answer
    // (#807).
    for v in [a, b] {
        if date_part_of(v).is_none() && time_part_of(v).is_none() {
            return Err(ExecutionError::TypeError(format!(
                "duration.between() needs temporal values, not {}",
                v.type_name()
            )));
        }
    }

    let (da, db) = (date_part_of(a), date_part_of(b));
    if let Some(shared) = shared_component_difference(a, b) {
        let _ = (da, db);
        return shared;
    }
    let (Some(da), Some(db)) = (da, db) else {
        return temporal_difference(a, b);
    };
    if let Some(d) = named_zone_calendar_difference(a, b)? {
        return Ok(d);
    }

    // Within one month the calendar answer *is* the elapsed one, and the plain
    // form gives it in the shape the TCK wants: `PT6H`, not `P0M0DT6H`. Going
    // through the month arithmetic for these produced four regressions —
    // correct values, wrong shape, which a diff reports as breakage.
    //
    // The threshold is a differing (year, month), not a day count: 31 Jan to
    // 1 Feb is one day apart and *does* cross a month.
    let (start, end) = (db, da);
    let (start_y, start_m, _) = civil::civil_from_days(start);
    let (end_y, end_m, _) = civil::civil_from_days(end);
    if (start_y, start_m) == (end_y, end_m) {
        return temporal_difference(a, b);
    }
    // The clock parts must be compared as **instants** when both sides carry an
    // offset, exactly as in the time-only path (#807). `time_part_of` returns
    // the local wall clock, which is right for rendering and wrong here:
    // 21:40:36.143+0200 and 21:40:32.142+0100 read as 4ms apart locally and are
    // really 59m55.999s apart, so the borrow fired and stole a month —
    // `P11M` where `P1Y` belongs (#812).
    let both_zoned = matches!(
        (a, b),
        (PropertyValue::ZonedDateTime { .. }, PropertyValue::ZonedDateTime { .. })
    );
    let clock = |v: &PropertyValue| -> i64 {
        let local = time_part_of(v).unwrap_or(0);
        match v {
            PropertyValue::ZonedDateTime { offset_seconds, .. } if both_zoned => {
                local - *offset_seconds as i64 * 1_000_000_000
            }
            _ => local,
        }
    };
    let (ta, tb) = (clock(a), clock(b));

    // Whole months, then leftover days, then the clock. Borrowing works as it
    // does on paper: if the clock difference is negative, one day is not yet
    // complete; if the day count then goes negative, one month is not either.
    let mut months = (end_y - start_y) * 12 + (end_m as i64 - start_m as i64);
    // The clock difference keeps its own sign; it is only borrowed into days
    // when the *whole* result is positive. Borrowing unconditionally produced
    // `P-28DT2H19M27.858S` where `P-27DT-21H-40M-32.142S` was expected — the
    // same instant pair, with the components disagreeing in sign, which is the
    // one thing a duration's components may not do (#775 again, one level up).
    let nanos = ta - tb;
    let forward = da > db || (da == db && nanos >= 0);
    let (mut nanos, mut day_adjust) = if nanos < 0 && forward {
        (nanos + 86_400 * 1_000_000_000, -1i64)
    } else if nanos > 0 && !forward {
        (nanos - 86_400 * 1_000_000_000, 1i64)
    } else {
        (nanos, 0i64)
    };
    let _ = &mut nanos;
    let _ = &mut day_adjust;
    let mut days = end - shift_months_clamped(start, months)? + day_adjust;
    // Borrow toward zero, not toward negative infinity. Going **backwards**, a
    // partial month stays as days rather than becoming a whole negative month
    // plus positive days: 2015-07-21 back to 2015-06-24 is `P-27D`, not
    // `P-1M3D`. Both describe the same instant pair and only one is what
    // Cypher writes.
    if months > 0 && days < 0 {
        months -= 1;
        days = end - shift_months_clamped(start, months)? + day_adjust;
    } else if months < 0 && days > 0 {
        months += 1;
        days = end - shift_months_clamped(start, months)? + day_adjust;
    }

    Ok(PropertyValue::Duration {
        months,
        days,
        // Truncating, not Euclidean — the same trap #775 fixed in
        // `temporal_difference` and that I reintroduced here. `div_euclid`
        // floors toward negative infinity, so -78032.142s splits into
        // (-78033s, +858ms) and renders `-33.858S` where `-32.142S` belongs.
        // A duration's components must share a sign.
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    })
}

/// `duration.between` across an offset change in a named zone (#825).
///
/// java.time's rule, which Neo4j follows: months and days are counted on the
/// local date-times, and the remainder is measured on the instant after
/// adding them to the start with the offset re-resolved there. Counting days
/// as 86,400 s of elapsed time made Stockholm's 25-hour 2017-10-29 `P1DT1H`,
/// and `start + P1DT1H` is an hour past the end.
///
/// `None` -- the existing path -- unless one named zone is involved and its
/// offset differs between the two ends. Where the offsets agree, local and
/// elapsed time agree and so do the two answers; two fixed offsets stay
/// elapsed time, as they do in Neo4j.
pub(super) fn named_zone_calendar_difference(
    a: &PropertyValue,
    b: &PropertyValue,
) -> Result<Option<PropertyValue>, ExecutionError> {
    use crate::query::executor::temporal::{resolve_offset, TzSpec};
    use chrono::{Offset as _, TimeZone as _};
    const NS: i128 = 1_000_000_000;
    const DAY: i128 = 86_400 * NS;

    let tz = match (zone_of(a), zone_of(b)) {
        (Some(TzSpec::Named(x)), Some(TzSpec::Named(y))) if x == y => x,
        (Some(TzSpec::Named(x)), None) | (None, Some(TzSpec::Named(x))) => x,
        _ => return Ok(None),
    };
    let Some((na, nb)) = zone_aligned_instants(a, b) else {
        return Ok(None);
    };
    let offset_at = |instant: i128| -> Option<i128> {
        let secs = i64::try_from(instant.div_euclid(NS)).ok()?;
        let utc = chrono::DateTime::from_timestamp(secs, 0)?.naive_utc();
        Some(tz.offset_from_utc_datetime(&utc).fix().local_minus_utc() as i128)
    };
    let (Some(oa), Some(ob)) = (offset_at(na), offset_at(nb)) else {
        return Ok(None);
    };
    if oa == ob {
        return Ok(None);
    }

    // The calendar count runs on the two ends as local date-times.
    let (local_a, local_b) = (na + oa * NS, nb + ob * NS);
    let as_local = |l: i128| -> Option<PropertyValue> {
        Some(PropertyValue::LocalDateTime {
            secs: i64::try_from(l.div_euclid(NS)).ok()?,
            nanos: l.rem_euclid(NS) as u32,
        })
    };
    let (Some(la), Some(lb)) = (as_local(local_a), as_local(local_b)) else {
        return Ok(None);
    };
    let PropertyValue::Duration { months, days, seconds, nanos } =
        temporal_difference_calendar(&la, &lb)?
    else {
        return Ok(None);
    };

    // start + months + days on the local calendar, then its offset.
    let out_of_range = || ExecutionError::RuntimeError("date out of range".into());
    let start_date = i64::try_from(local_b.div_euclid(DAY)).map_err(|_| out_of_range())?;
    let mid_day = shift_months_clamped(start_date, months)?
        .checked_add(days)
        .ok_or_else(out_of_range)?;
    let mid_time = local_b.rem_euclid(DAY);
    let mid_offset = match resolve_offset(&TzSpec::Named(tz), mid_day, mid_time as i64) {
        Ok(o) => o as i128,
        // A local time in a spring-forward gap does not exist. java.time moves
        // it later by the gap, which is the offset from *before* the gap; the
        // local time read with the later offset is an instant before it.
        Err(_) => match offset_at(mid_day as i128 * DAY + mid_time - oa.max(ob) * NS) {
            Some(o) => o,
            None => return Ok(None),
        },
    };
    let rem = seconds as i128 * NS + nanos as i128 - (oa - mid_offset) * NS;
    Ok(Some(PropertyValue::Duration {
        months,
        days,
        seconds: (rem / NS) as i64,
        nanos: (rem % NS) as i32,
    }))
}

/// Move a date by whole months, clamping the day into the target month —
/// 31 January plus one month is 28 February.
pub(super) fn shift_months_clamped(days: i64, months: i64) -> Result<i64, ExecutionError> {
    crate::graph::civil::shift_months_clamped(days, months)
        .ok_or_else(|| ExecutionError::RuntimeError("date out of range".into()))
}

/// Only the components two temporals **share**, when one of them has no date.
///
/// A date has no time and a time has no date, so
/// `duration.between(date(...), localtime('16:30'))` is `PT16H30M` — the clock
/// difference alone, with the date side contributing nothing. Treating the
/// missing part as zero instead gave `P-5396DT-7H-30M`: a real duration between
/// two instants that were never comparable (#807).
///
/// Returns `None` when **both** sides carry a date, which is the ordinary case
/// the callers handle themselves.
///
/// This lived inside `temporal_difference_calendar`, so `duration.between` had
/// the rule and `duration.inDays`/`inSeconds` did not — the same difference
/// measured two ways disagreed by fifteen years, and only on the mixed pairs
/// (#849).
pub(super) fn shared_component_difference(
    a: &PropertyValue,
    b: &PropertyValue,
) -> Option<Result<PropertyValue, ExecutionError>> {
    if date_part_of(a).is_some() && date_part_of(b).is_some() {
        return None;
    }
    // Both sides have a clock and at least one carries a zone: they are real
    // instants on a shared day, and only that treatment gets the
    // daylight-saving rows right (#821). A side with no clock at all -- a bare
    // `date` against a `localtime` -- falls through to the reading below,
    // since there is no instant to compare.
    if time_part_of(a).is_some() && time_part_of(b).is_some() {
        if let Some((na, nb)) = zone_aligned_instants(a, b) {
            let diff = na - nb;
            return Some(Ok(PropertyValue::Duration {
                months: 0,
                days: 0,
                seconds: (diff / 1_000_000_000) as i64,
                nanos: (diff % 1_000_000_000) as i32,
            }));
        }
    }
    // Neither side is zoned: compare the local readings. A date's clock is
    // midnight.
    let (ta, tb) = (
        time_part_of(a).unwrap_or(0),
        time_part_of(b).unwrap_or(0),
    );
    let diff = ta - tb;
    Some(Ok(PropertyValue::Duration {
        months: 0,
        days: 0,
        seconds: diff / 1_000_000_000,
        nanos: (diff % 1_000_000_000) as i32,
    }))
}

pub(super) fn temporal_difference(
    a: &PropertyValue,
    b: &PropertyValue,
) -> Result<PropertyValue, ExecutionError> {
    // Only the shared components, when one side has no date (#807). This lived
    // in the calendar function alone, so `duration.between` had the rule and
    // `duration.inDays`/`inSeconds` did not (#849).
    if let Some(shared) = shared_component_difference(a, b) {
        return shared;
    }
    // When either side carries a zone the other is read in it, rather than as
    // UTC (#821).
    let (na, nb) = match zone_aligned_instants(a, b) {
        Some(pair) => pair,
        None => match (temporal_epoch_nanos(a), temporal_epoch_nanos(b)) {
            (Some(x), Some(y)) => (x, y),
            _ => return Err(ExecutionError::TypeError("not temporal values".to_string())),
        },
    };
    let diff = na - nb;
    // Truncating division, not Euclidean. `div_euclid`/`rem_euclid` floor
    // toward negative infinity, so a difference of -0.4s split into
    // (seconds, nanos) becomes (-1, +600_000_000) and renders as `PT-1.6S`
    // instead of `PT-0.4S`. The components of a duration must share a sign;
    // `/` and `%` truncate toward zero and do (#775).
    let secs_total = (diff / 1_000_000_000) as i64;
    Ok(PropertyValue::Duration {
        months: 0,
        days: secs_total / 86_400,
        seconds: secs_total % 86_400,
        nanos: (diff % 1_000_000_000) as i32,
    })
}

pub(super) fn add_duration_to_datetime(dt_millis: i64, months: i64, days: i64, seconds: i64) -> PropertyValue {
    use chrono::{Datelike, Months, Duration, TimeZone};
    let dt = chrono::Utc.timestamp_millis_opt(dt_millis).single();
    match dt {
        Some(mut datetime) => {
            // Add months
            if months > 0 {
                if let Some(d) = datetime.checked_add_months(Months::new(months as u32)) {
                    datetime = d;
                }
            } else if months < 0 {
                if let Some(d) = datetime.checked_sub_months(Months::new((-months) as u32)) {
                    datetime = d;
                }
            }
            // Add days and seconds
            let total_secs = days * 86400 + seconds;
            if let Some(d) = datetime.checked_add_signed(Duration::seconds(total_secs)) {
                datetime = d;
            }
            PropertyValue::DateTime(datetime.timestamp_millis())
        }
        None => PropertyValue::Null,
    }
}

/// ISO 8601's alternative duration form: `P<date>T<time>`, where the date is
/// `YYYY-MM-DD` (or `YYYYMMDD`) and the time is `hh:mm:ss[.fff]` (or `hhmmss`).
///
/// Returns `None` when the input is not in that shape, so the unit scanner
/// keeps every string it already handled. The two forms are mutually
/// exclusive -- one has unit letters and the other has separators -- so a
/// shape test is enough to route between them and neither needs to know about
/// the other.
///
/// The fields are durations, not calendar positions: the year field may exceed
/// any real year and the month field is a count of months, so no date
/// validation applies.
pub(super) fn parse_extended_duration(date_part: &str, time_part: &str) -> Option<Value> {
    /// `a-b-c` with every field all digits, or one run of `n` digits split
    /// into fixed-width fields.
    fn fields(s: &str, widths: [usize; 3]) -> Option<[i128; 3]> {
        let parts: Vec<&str> = if s.contains('-') || s.contains(':') {
            s.split(|c| c == '-' || c == ':').collect()
        } else {
            if s.len() != widths.iter().sum::<usize>() {
                return None;
            }
            let (a, b) = s.split_at(widths[0]);
            let (b, c) = b.split_at(widths[1]);
            vec![a, b, c]
        };
        if parts.len() != 3 || parts.iter().any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit())) {
            return None;
        }
        let mut out = [0i128; 3];
        for (i, p) in parts.iter().enumerate() {
            out[i] = p.parse::<i128>().ok()?;
        }
        Some(out)
    }

    // A fraction is allowed only on the seconds, and only in the time half.
    let (time_head, frac) = match time_part.split_once(|c| c == '.' || c == ',') {
        Some((h, f)) if f.bytes().all(|b| b.is_ascii_digit()) && !f.is_empty() => (h, f),
        Some(_) => return None,
        None => (time_part, ""),
    };

    let [years, months_f, days] = fields(date_part, [4, 2, 2])?;
    let [hours, minutes, seconds] = if time_head.is_empty() {
        [0, 0, 0]
    } else {
        fields(time_head, [2, 2, 2])?
    };
    // A bare date with no `T` is ambiguous against the unit form only in ways
    // the digit test already excludes, but an empty date is not a duration.
    if date_part.is_empty() {
        return None;
    }

    const NPS: i128 = 1_000_000_000;
    let mut nanos = frac
        .chars()
        .chain(std::iter::repeat('0'))
        .take(9)
        .fold(0i128, |acc, c| acc * 10 + c.to_digit(10).unwrap_or(0) as i128);
    nanos += (hours * 3600 + minutes * 60 + seconds) * NPS;

    Some(Value::Property(PropertyValue::Duration {
        months: (years * 12 + months_f) as i64,
        days: days as i64,
        seconds: (nanos / NPS) as i64,
        nanos: (nanos % NPS) as i32,
    }))
}

/// Parse ISO 8601 duration string (e.g. "P1Y2M3DT4H5M6S")
/// Parse an ISO-8601 duration, with **per-component signs** (#853).
///
/// `toString` renders a mixed-sign duration as `P1DT-0.001S`, and Cypher
/// requires `duration(toString(d)) = d`. The old scanner accepted only digits
/// and `.` into its number buffer, so a `-` was silently skipped and the value
/// came back positive -- a round trip that returned a *different duration* and
/// reported success.
///
/// It also computed the fraction as `(val - val.floor()) * 1e9` in `f64`, so
/// `PT-2.001S` came back as `PT2.000999999S`: wrong sign and one nanosecond
/// short. The fraction is now read from its digits, which is exact.
///
/// Time components are summed in nanoseconds and split once at the end, so the
/// result's seconds and nanoseconds share the sign of their total (#806).
pub(super) fn parse_iso_duration(s: &str) -> ExecutionResult<Value> {
    let text = s.trim();
    if !text.starts_with('P') && !text.starts_with('p') {
        return Err(ExecutionError::RuntimeError(format!("Invalid duration format: {}", s)));
    }
    let rest = &text[1..];
    let (date_part, time_part) = match rest.find(|c: char| c == 'T' || c == 't') {
        Some(idx) => (&rest[..idx], &rest[idx + 1..]),
        None => (rest, ""),
    };

    // ISO 8601's *alternative* duration form, which spells the components as a
    // date and a clock rather than with unit letters:
    //
    //     P2012-02-02T14:37:21.545   ==   P2012Y2M2DT14H37M21.545S
    //
    // The unit scanner below cannot read it -- there are no units to read, and
    // its `-` handling is a per-component sign, so the separators looked like
    // signs on empty numbers and the whole string scanned to zero. `duration()`
    // returned `PT0S` for a perfectly valid duration, with no error (#1005).
    if let Some(v) = parse_extended_duration(date_part, time_part) {
        return Ok(v);
    }

    const NPS: i128 = 1_000_000_000;
    // A mean Gregorian month is exactly 2,629,746 seconds (#829).
    const MEAN_MONTH_NANOS: i128 = 2_629_746 * NPS;

    let mut months: i128 = 0;
    let mut days: i128 = 0;
    let mut time_nanos: i128 = 0;

    /// One component: an optional sign, digits, an optional fraction, a unit.
    ///
    /// Returns the value scaled to `unit_nanos`, exactly -- the fraction is
    /// read from its digits rather than through a float, so `.001` is a
    /// million nanoseconds and not 999,999.
    fn scaled(sign: i128, int_digits: &str, frac_digits: &str, unit_nanos: i128) -> i128 {
        let whole: i128 = int_digits.parse().unwrap_or(0);
        let mut out = whole * unit_nanos;
        if !frac_digits.is_empty() {
            let num: i128 = frac_digits.parse().unwrap_or(0);
            let denom = 10i128.checked_pow(frac_digits.len() as u32).unwrap_or(1);
            out += num * unit_nanos / denom;
        }
        sign * out
    }

    let mut scan = |section: &str, is_time: bool| -> Result<(), ExecutionError> {
        let mut sign: i128 = 1;
        let mut int_digits = String::new();
        let mut frac_digits = String::new();
        let mut in_fraction = false;
        for ch in section.chars() {
            match ch {
                '-' if int_digits.is_empty() && frac_digits.is_empty() => sign = -1,
                '+' if int_digits.is_empty() && frac_digits.is_empty() => sign = 1,
                '.' | ',' => in_fraction = true,
                c if c.is_ascii_digit() => {
                    if in_fraction { frac_digits.push(c) } else { int_digits.push(c) }
                }
                unit => {
                    // Years, weeks and a fractional month or day contribute to
                    // the next unit down, using the same constants the map
                    // constructor derives (#829).
                    match unit {
                        'Y' | 'y' => months += scaled(sign, &int_digits, &frac_digits, 12),
                        // A week's fraction carries into the day and then into
                        // the clock, like a day's does: `P2.5W` is 17 days and
                        // 12 hours, not 17 days. Scaling straight to whole days
                        // truncated the half away (#885).
                        'W' | 'w' => {
                            let total =
                                scaled(sign, &int_digits, &frac_digits, NPS * 86_400 * 7);
                            days += total / (NPS * 86_400);
                            time_nanos += total % (NPS * 86_400);
                        }
                        'D' | 'd' if !is_time => {
                            let total = scaled(sign, &int_digits, &frac_digits, NPS * 86_400);
                            days += total / (NPS * 86_400);
                            time_nanos += total % (NPS * 86_400);
                        }
                        'M' | 'm' if !is_time => {
                            let total = scaled(sign, &int_digits, &frac_digits, MEAN_MONTH_NANOS);
                            months += total / MEAN_MONTH_NANOS;
                            let rem = total % MEAN_MONTH_NANOS;
                            days += rem / (NPS * 86_400);
                            time_nanos += rem % (NPS * 86_400);
                        }
                        'H' | 'h' => time_nanos += scaled(sign, &int_digits, &frac_digits, NPS * 3600),
                        'M' | 'm' => time_nanos += scaled(sign, &int_digits, &frac_digits, NPS * 60),
                        'S' | 's' => time_nanos += scaled(sign, &int_digits, &frac_digits, NPS),
                        _ => {}
                    }
                    sign = 1;
                    int_digits.clear();
                    frac_digits.clear();
                    in_fraction = false;
                }
            }
        }
        Ok(())
    };
    scan(date_part, false)?;
    scan(time_part, true)?;

    Ok(Value::Property(PropertyValue::Duration {
        months: months as i64,
        days: days as i64,
        seconds: (time_nanos / NPS) as i64,
        nanos: (time_nanos % NPS) as i32,
    }))
}

/// Shared CASE expression evaluation
pub(super) fn eval_case<F>(
    operand: Option<&Expression>,
    when_clauses: &[(Expression, Expression)],
    else_result: Option<&Expression>,
    eval_fn: F,
) -> ExecutionResult<Value>
where
    F: Fn(&Expression) -> ExecutionResult<Value>,
{
    if let Some(op_expr) = operand {
        // Simple CASE: CASE expr WHEN val THEN result
        let op_val = eval_fn(op_expr)?;
        for (when_expr, then_expr) in when_clauses {
            let when_val = eval_fn(when_expr)?;
            if op_val == when_val {
                return eval_fn(then_expr);
            }
        }
    } else {
        // Searched CASE: CASE WHEN condition THEN result
        for (when_expr, then_expr) in when_clauses {
            let when_val = eval_fn(when_expr)?;
            if matches!(when_val, Value::Property(PropertyValue::Boolean(true))) {
                return eval_fn(then_expr);
            }
        }
    }
    // ELSE clause or NULL
    if let Some(else_expr) = else_result {
        eval_fn(else_expr)
    } else {
        Ok(Value::Null)
    }
}
