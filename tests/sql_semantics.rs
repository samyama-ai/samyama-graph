//! SQL semantics of the read-only frontend against an independent oracle (#2383, #2384).
//!
//! `sql_pgq_differential.rs` compares the frontend with this engine's own Cypher, on
//! queries that qualify every column. This file has what that corpus lacks: unqualified
//! names, subqueries over the same table, alias reuse, windows inside expressions,
//! mixed set operators, `USING`, and `ORDER BY` on expressions. The expected rows are
//! literals produced by SQLite 3.46.1 over the same tables. SQLite gives `UNION` and
//! `INTERSECT` equal precedence, so for those the standard grouping was spelled out to
//! it as a derived table.

use samyama::graph::{GraphStore, NodeId, PropertyValue};
use samyama::query::{error_code, Value};
use samyama::sql::execute_sql;

fn text(s: &str) -> PropertyValue {
    PropertyValue::String(s.into())
}

fn add(store: &mut GraphStore, label: &str, props: &[(&str, PropertyValue)]) -> NodeId {
    let id = store.create_node(label);
    for (k, v) in props {
        store.set_node_property("default", id, *k, v.clone()).unwrap();
    }
    id
}

fn store() -> GraphStore {
    let mut g = GraphStore::new();
    let mut people = Vec::new();
    for (name, country, age) in [
        ("Ann", "US", Some(30)),
        ("Bob", "US", Some(40)),
        ("Cat", "DE", Some(40)),
        ("Dan", "DE", Some(25)),
        ("Eve", "JP", None),
    ] {
        let mut props = vec![("name", text(name)), ("country", text(country))];
        props.extend(age.map(|a| ("age", PropertyValue::Integer(a))));
        people.push(add(&mut g, "Person", &props));
    }
    for (name, country, size) in [("Acme", "US", 100), ("Bolt", "FR", 20)] {
        let size = PropertyValue::Integer(size);
        add(&mut g, "Company", &[("name", text(name)), ("country", text(country)), ("size", size)]);
    }
    for (s, t) in [(0, 1), (0, 2), (1, 2)] {
        g.create_edge(people[s], people[t], "KNOWS").unwrap();
    }
    for (tag, v) in [
        ("i10", PropertyValue::Integer(10)),
        ("s5", text("5")),
        ("i9", PropertyValue::Integer(9)),
        ("s10", text("10")),
        ("f9_5", PropertyValue::Float(9.5)),
        ("s9", text("9")),
    ] {
        add(&mut g, "Mix", &[("tag", text(tag)), ("v", v)]);
    }
    g
}

fn rows(g: &GraphStore, sql: &str) -> Result<Vec<String>, String> {
    let people = g.node_ids_by_label(&"Person".into(), None);
    let first = people.iter().map(|id| id.as_u64()).min().unwrap_or(0) as i64;
    let batch = execute_sql(sql, g).map_err(|e| e.to_string())?;
    Ok(batch
        .records
        .iter()
        .map(|r| {
            let cells: Vec<String> = batch
                .columns
                .iter()
                .map(|c| match r.get(c) {
                    None | Some(Value::Null) => "NULL".into(),
                    // The oracle's ids start at 0.
                    Some(Value::Property(PropertyValue::Integer(i))) if c == "_node_id" => {
                        (i - first).to_string()
                    }
                    Some(Value::Property(PropertyValue::Integer(i))) => i.to_string(),
                    Some(Value::Property(PropertyValue::Float(f))) => format!("{f:.6}"),
                    Some(Value::Property(PropertyValue::String(s))) => s.clone(),
                    Some(other) => format!("{other:?}"),
                })
                .collect();
            cells.join("|")
        })
        .collect())
}

/// `(sql, ordered, rows)`; the rows of an unordered query are sorted.
type Case = (&'static str, bool, &'static [&'static str]);

fn check(cases: &[Case]) {
    let g = store();
    let mut wrong = Vec::new();
    for (sql, ordered, want) in cases {
        let got = rows(&g, sql).map(|mut r| {
            if !ordered {
                r.sort();
            }
            r
        });
        if got.as_deref() != Ok(&want.iter().map(|s| s.to_string()).collect::<Vec<_>>()[..]) {
            wrong.push(format!("{sql}\n  want {want:?}\n  got  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {} wrong:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
}

#[test]
fn subqueries_resolve_inner_names_first() {
    check(&[
        (r#"SELECT name FROM Person WHERE age = (SELECT MAX(age) FROM Person)"#, false, &["Bob", "Cat"]),
        (r#"SELECT name FROM Person WHERE age IN (SELECT age FROM Person WHERE country = 'US')"#, false, &["Ann", "Bob", "Cat"]),
        (r#"SELECT p.name FROM Person p WHERE p.age = (SELECT MIN(p.age) FROM Person p)"#, false, &["Dan"]),
        (r#"SELECT name FROM Person WHERE country IN (SELECT country FROM Company)"#, false, &["Ann", "Bob"]),
        (r#"SELECT name FROM Person WHERE country NOT IN (SELECT country FROM Company)"#, false, &["Cat", "Dan", "Eve"]),
        (r#"WITH old AS (SELECT name FROM Person WHERE age >= 40) SELECT name FROM Person WHERE name IN (SELECT * FROM old)"#, false, &["Bob", "Cat"]),
        (r#"SELECT name FROM Person p WHERE EXISTS (SELECT 1 FROM Company WHERE country = p.country)"#, false, &["Ann", "Bob"]),
        (r#"SELECT name, (SELECT COUNT(*) FROM KNOWS WHERE _src_id = Person._node_id) AS deg FROM Person"#, false, &["Ann|2", "Bob|1", "Cat|0", "Dan|0", "Eve|0"]),
        (r#"SELECT name FROM Person p WHERE age > (SELECT AVG(age) FROM Person q WHERE q.country = p.country)"#, false, &["Bob", "Cat"]),
        (r#"SELECT country, COUNT(*) AS n FROM Person GROUP BY country HAVING COUNT(*) > (SELECT COUNT(*) FROM Company WHERE size > 50)"#, false, &["DE|2", "US|2"]),
    ]);
}

#[test]
fn a_select_alias_does_not_change_a_later_item() {
    check(&[
        (r#"SELECT age + 1 AS age, age * 2 AS dbl FROM Person"#, false, &["26|50", "31|60", "41|80", "41|80", "NULL|NULL"]),
        (r#"SELECT name AS country, country AS name FROM Person"#, false, &["Ann|US", "Bob|US", "Cat|DE", "Dan|DE", "Eve|JP"]),
        (r#"SELECT country, COUNT(*) AS age, SUM(age) AS total FROM Person GROUP BY country"#, false, &["DE|2|65", "JP|1|NULL", "US|2|70"]),
    ]);
}

#[test]
fn a_window_function_may_stand_inside_an_expression() {
    check(&[
        (r#"SELECT name, age * 100 / SUM(age) OVER () AS pct FROM Person"#, false, &["Ann|22", "Bob|29", "Cat|29", "Dan|18", "Eve|NULL"]),
        (r#"SELECT name, ROW_NUMBER() OVER (ORDER BY name) + 10 AS rn FROM Person"#, false, &["Ann|11", "Bob|12", "Cat|13", "Dan|14", "Eve|15"]),
        (r#"SELECT name, COALESCE(SUM(age) OVER (PARTITION BY country), 0) AS s FROM Person"#, false, &["Ann|70", "Bob|70", "Cat|65", "Dan|65", "Eve|0"]),
        (r#"SELECT name, CASE WHEN COUNT(*) OVER (PARTITION BY country) BETWEEN 2 AND 9 THEN 'many' ELSE 'one' END AS k FROM Person"#, false, &["Ann|many", "Bob|many", "Cat|many", "Dan|many", "Eve|one"]),
        (r#"SELECT name, SUM(age) OVER (ORDER BY age) AS run FROM Person WHERE age IS NOT NULL"#, false, &["Ann|55", "Bob|135", "Cat|135", "Dan|25"]),
        (r#"SELECT name FROM Person ORDER BY ROW_NUMBER() OVER (ORDER BY name DESC)"#, true, &["Eve", "Dan", "Cat", "Bob", "Ann"]),
    ]);
}

#[test]
fn intersect_binds_tighter_than_union_and_except() {
    check(&[
        (r#"SELECT country FROM Person UNION SELECT country FROM Company INTERSECT SELECT country FROM Person WHERE country = 'US'"#, false, &["DE", "JP", "US"]),
        (r#"SELECT name FROM Person WHERE age = 40 UNION ALL SELECT name FROM Company INTERSECT SELECT name FROM Company WHERE size > 50"#, false, &["Acme", "Bob", "Cat"]),
        (r#"SELECT country FROM Person EXCEPT SELECT country FROM Company UNION SELECT country FROM Company"#, false, &["DE", "FR", "JP", "US"]),
    ]);
}

#[test]
fn order_by_takes_expressions_and_hidden_columns() {
    check(&[
        (r#"SELECT country, COUNT(*) AS n FROM Person GROUP BY country ORDER BY COUNT(*) DESC, country"#, true, &["DE|2", "US|2", "JP|1"]),
        (r#"SELECT country FROM Person GROUP BY country ORDER BY SUM(age) DESC NULLS LAST"#, true, &["US", "DE", "JP"]),
        (r#"SELECT DISTINCT p.country FROM Person p ORDER BY p.country DESC"#, true, &["US", "JP", "DE"]),
        (r#"SELECT name FROM Person ORDER BY age DESC NULLS LAST, name DESC"#, true, &["Cat", "Bob", "Ann", "Dan", "Eve"]),
        (r#"SELECT name, 0 - age AS age FROM Person WHERE age IS NOT NULL ORDER BY age, name"#, true, &["Bob|-40", "Cat|-40", "Ann|-30", "Dan|-25"]),
        (r#"SELECT name AS n FROM Person UNION SELECT name FROM Company ORDER BY n DESC LIMIT 3"#, true, &["Eve", "Dan", "Cat"]),
        (r#"SELECT p._node_id, COUNT(*) AS d FROM Person p JOIN KNOWS k ON p._node_id = k._src_id GROUP BY p._node_id ORDER BY p._node_id DESC"#, true, &["1|1", "0|2"]),
    ]);
}

#[test]
fn joins_merge_using_columns_and_resolve_unqualified_names() {
    check(&[
        (r#"SELECT country, p.name, c.name FROM Person p FULL JOIN Company c USING (country)"#, false, &["DE|Cat|NULL", "DE|Dan|NULL", "FR|NULL|Bolt", "JP|Eve|NULL", "US|Ann|Acme", "US|Bob|Acme"]),
        (r#"SELECT country, c.name FROM Person p RIGHT JOIN Company c USING (country)"#, false, &["FR|Bolt", "US|Acme", "US|Acme"]),
        (r#"SELECT p.name, c.size FROM Person p LEFT JOIN Company c ON p.country = c.country AND size > 500"#, false, &["Ann|NULL", "Bob|NULL", "Cat|NULL", "Dan|NULL", "Eve|NULL"]),
        (r#"SELECT p.name, size FROM Person p JOIN Company c ON p.country = c.country"#, false, &["Ann|100", "Bob|100"]),
    ]);
}

#[test]
fn group_by_matches_its_columns_however_they_are_spelled() {
    check(&[
        (r#"SELECT p.country, COUNT(*) FROM Person p GROUP BY country"#, false, &["DE|2", "JP|1", "US|2"]),
        (r#"SELECT p._node_id, p.name, COUNT(*) FROM Person p JOIN KNOWS k ON p._node_id = k._src_id GROUP BY p._node_id, p.name"#, false, &["0|Ann|2", "1|Bob|1"]),
        (r#"SELECT country || '!' AS x, COUNT(*) FROM Person GROUP BY country || '!'"#, false, &["DE!|2", "JP!|1", "US!|2"]),
        (r#"SELECT 9223372036854775807 % -1 AS a, (-9223372036854775807 - 1) % -1 AS b"#, false, &["0|0"]),
    ]);
}

#[test]
fn mixed_types_sort_numbers_then_text() {
    check(&[
        ("SELECT tag FROM Mix ORDER BY v", true, &["i9", "f9_5", "i10", "s10", "s5", "s9"]),
        ("SELECT tag FROM Mix ORDER BY v DESC", true, &["s9", "s5", "s10", "i10", "f9_5", "i9"]),
    ]);
}

/// Enough rows to leave `sort_by`'s insertion sort, which never notices a cycle.
#[test]
fn sorting_many_mixed_values_does_not_panic() {
    let mut g = GraphStore::new();
    for i in 0..600i64 {
        let n = (i * 7919) % 601;
        let v = match i % 3 {
            0 => PropertyValue::Integer(n),
            1 => text(&n.to_string()),
            _ => PropertyValue::Float(if n == 5 { f64::NAN } else { n as f64 / 2.0 }),
        };
        add(&mut g, "M", &[("v", v)]);
    }
    let got = execute_sql("SELECT v FROM M ORDER BY v", &g).unwrap();
    let is_text =
        |v: Option<&Value>| matches!(v, Some(Value::Property(PropertyValue::String(_))));
    let first_text = got.records.iter().position(|r| is_text(r.get("v"))).unwrap();
    assert_eq!(first_text, 400);
    assert!(got.records[400..].iter().all(|r| is_text(r.get("v"))));
}

#[test]
fn integer_overflow_is_an_error_not_a_panic() {
    let g = store();
    let min = "(-9223372036854775807 - 1)";
    for sql in [
        format!("SELECT {min} / -1 AS x"),
        format!("SELECT ABS({min}) AS x"),
        format!("SELECT -{min} AS x"),
    ] {
        let e = execute_sql(&sql, &g).expect_err(&sql);
        assert_eq!(e.code, error_code::RUNTIME, "{sql}: {e}");
    }
    assert_eq!(rows(&g, &format!("SELECT {min} % -1 AS x")).unwrap(), ["0"]);
}

#[test]
fn names_that_cannot_be_resolved_are_errors() {
    let g = store();
    let unbound = error_code::VARIABLE_NOT_BOUND;
    for (sql, code) in [
        ("SELECT nmae FROM Person", unbound),
        ("SELECT p.nmae FROM Person p", unbound),
        ("SELECT name FROM Person WHERE cuontry = 'US'", unbound),
        ("SELECT name FROM Person ORDER BY agee", unbound),
        ("SELECT name FROM Person ORDER BY 2", error_code::BAD_ARGUMENT),
        ("SELECT country, COUNT(*) FROM Person GROUP BY cuontry", unbound),
        ("SELECT COUNT(*) FROM Person HAVING MAX(agee) > 1", unbound),
        ("SELECT k.since FROM KNOWS k", unbound),
        ("SELECT name FROM Person WHERE EXISTS (SELECT 1 FROM KNOWS WHERE _src = 1)", unbound),
        ("SELECT name FROM Person UNION SELECT name FROM Company ORDER BY age", unbound),
        ("SELECT DISTINCT name FROM Person ORDER BY age", error_code::CLAUSE_CONFLICT),
        ("SELECT p.name FROM Person p, Company c WHERE country = 'US'", error_code::SEMANTIC),
    ] {
        match execute_sql(sql, &g) {
            Err(e) => assert_eq!(e.code, code, "{sql}: {e}"),
            Ok(b) => panic!("`{sql}` returned {} rows", b.records.len()),
        }
    }
}

#[test]
fn a_column_outside_group_by_and_aggregates_is_refused() {
    let g = store();
    for sql in [
        "SELECT name, COUNT(*) FROM Person GROUP BY country",
        "SELECT name, COUNT(*) FROM Person",
        "SELECT * FROM Person GROUP BY country",
        "SELECT country FROM Person GROUP BY country HAVING age > 30",
        "SELECT country FROM Person GROUP BY country ORDER BY age",
        "SELECT country, (SELECT COUNT(*) FROM Company c WHERE c.name = p.name) FROM Person p GROUP BY country",
    ] {
        let e = execute_sql(sql, &g).expect_err(sql);
        assert_eq!(e.code, error_code::AGGREGATE_MISUSE, "{sql}: {e}");
    }
    // `_node_id` identifies the row, so each group has one value of every column.
    assert_eq!(
        rows(&g, "SELECT p.name, COUNT(*) FROM Person p JOIN KNOWS k ON p._node_id = k._src_id GROUP BY p._node_id ORDER BY p.name").unwrap(),
        ["Ann|2", "Bob|1"]
    );
}

/// The catalog samples 64 members of a view. A property only later members have must
/// still be found by name, on nodes and edges, and be `NULL` on a padded row.
#[test]
fn a_property_past_the_schema_sample_is_not_unknown() {
    let mut g = GraphStore::new();
    let ids: Vec<NodeId> = (0..100)
        .map(|i| add(&mut g, "N", &[("i", PropertyValue::Integer(i))]))
        .collect();
    g.set_node_property("default", ids[90], "late", text("x")).unwrap();
    for i in 0..99 {
        let e = g.create_edge(ids[i], ids[i + 1], "NEXT").unwrap();
        if i == 80 {
            g.set_edge_property_sparse(e, "late", PropertyValue::Integer(7));
        }
    }
    let one = |sql: &str| rows(&g, sql).unwrap();
    assert_eq!(one("SELECT i FROM N WHERE late = 'x'"), ["90"]);
    assert_eq!(one("SELECT COUNT(*) FROM NEXT WHERE late = 7"), ["1"]);
    assert_eq!(
        one("SELECT a.i, b.late FROM N a LEFT JOIN N b ON a.i + 1 = b.i WHERE a.i >= 98 ORDER BY a.i"),
        ["98|NULL", "99|NULL"]
    );
}
