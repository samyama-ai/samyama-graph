//! A SQL statement may not end the server (#2383). A stack overflow aborts the whole
//! test process, so these are on their own.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::error_code;
use samyama::sql::execute_sql;

/// A tokio worker's stack, which is what a request is parsed and run on.
const WORKER_STACK: usize = 2 * 1024 * 1024;

fn on_worker_stack(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap();
}

fn people(n: i64) -> GraphStore {
    let mut g = GraphStore::new();
    for i in 0..n {
        let id = g.create_node("P");
        g.set_node_property("default", id, "x", PropertyValue::Integer(i)).unwrap();
    }
    g
}

#[test]
fn deep_and_long_statements_are_refused_not_fatal() {
    on_worker_stack(|| {
        let g = people(1);
        let n = 20_000;
        for sql in [
            format!("SELECT {}1{} AS x", "(".repeat(n), ")".repeat(n)),
            format!("SELECT {}TRUE AS x", "NOT ".repeat(n)),
            format!("SELECT {}1 AS x", "- ".repeat(n)),
            format!("SELECT {}1{} AS x", "ABS(".repeat(n), ")".repeat(n)),
            format!("SELECT {}1{} AS x", "(SELECT ".repeat(n), ")".repeat(n)),
            format!("SELECT * FROM {}P{} t", "(SELECT * FROM ".repeat(n), ")".repeat(n)),
            format!("SELECT 1{} AS x", " + 1".repeat(n)),
            format!("SELECT 'a'{} AS x", " || 'a'".repeat(n)),
            format!("SELECT 1{} AS x", "::INT".repeat(n)),
            format!("SELECT x FROM P WHERE x{}", " = 1".repeat(n)),
            format!("SELECT 1 AS x{}", " UNION ALL SELECT 1".repeat(n)),
            format!("SELECT 1 AS x{}", " INTERSECT SELECT 1".repeat(n)),
        ] {
            let e = execute_sql(&sql, &g).expect_err(&sql[..40]);
            assert_eq!(e.code, error_code::SYNTAX, "{}...: {e}", &sql[..40]);
        }
    });
}

/// The other side of the limits: what they admit has to run in the same stack, in a
/// debug build, whose frames are the largest.
#[test]
fn statements_just_inside_the_limits_run() {
    on_worker_stack(|| {
        let g = people(3);
        // Generated filters are long `OR` lists, which cost no depth.
        let ors = vec!["x = 1"; 20_000].join(" OR ");
        assert_eq!(execute_sql(&format!("SELECT x FROM P WHERE {ors}"), &g).unwrap().len(), 1);

        let sum = format!("1{}", " + 1".repeat(120));
        let parens = format!("{}{sum}{}", "(".repeat(28), ")".repeat(28));
        assert_eq!(execute_sql(&format!("SELECT {parens} AS x"), &g).unwrap().len(), 1);

        let key = format!("x{}", " + 1".repeat(120));
        let grouped = format!("SELECT {key}, COUNT(*) FROM P GROUP BY {key} ORDER BY {key}, -({key})");
        assert_eq!(execute_sql(&grouped, &g).unwrap().len(), 3);

        let unions = " UNION ALL SELECT 1".repeat(120);
        assert_eq!(execute_sql(&format!("SELECT 1 AS x{unions}"), &g).unwrap().len(), 121);

        // Each level is a query and an expression, so 15 levels are 30 of the 32.
        let (open, close) = ("(SELECT MAX(x) + ".repeat(14), " FROM P)".repeat(14));
        let nested = format!("SELECT {open}{}{close} AS x", format!("0{}", " + 0".repeat(80)));
        assert_eq!(execute_sql(&nested, &people(1)).unwrap().len(), 1);
    });
}
