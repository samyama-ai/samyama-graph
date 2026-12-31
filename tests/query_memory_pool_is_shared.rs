//! #2276: the HTTP and RESP servers each build their own `QueryEngine`.
//! `SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP` is one cap for the server, so engines
//! that take it from the environment must draw on one pool.
//!
//! Its own file: the variable is read once per process.

use std::time::Duration;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{BoundParams, QueryEngine};

const ROWS: usize = 20_000;

#[test]
fn engines_configured_from_the_environment_share_one_cap() {
    std::env::set_var("SAMYAMA_IN_FLIGHT_QUERY_MEMORY_CAP", "1200000");
    let mut g = GraphStore::new();
    for i in 0..ROWS {
        let id = g.create_node("P");
        g.set_node_property("default", id, "i", PropertyValue::Integer(i as i64)).unwrap();
    }
    let (http, resp) = (QueryEngine::new(), QueryEngine::new());
    let read = |engine: &QueryEngine, limit, on_rows: &mut dyn FnMut()| {
        engine.execute_streaming_with_params_within(
            "MATCH (a:P) RETURN a.i",
            &g,
            &BoundParams::new(),
            ROWS,
            &mut |_, _| {
                on_rows();
                Ok(())
            },
            limit,
        )
        .map(|_| ())
        .map_err(|e| e.to_string())
    };
    let soon = Some(Duration::from_millis(300));

    // The first engine's query is in flight, holding its reservation, while
    // another connection runs one on the second engine.
    let mut second = None;
    read(&http, None, &mut || {
        second = Some(std::thread::scope(|s| s.spawn(|| read(&resp, soon, &mut || {})).join().unwrap()));
    })
    .unwrap();
    let refused = second.unwrap().expect_err("the second engine had a cap of its own");
    assert!(refused.contains("in-flight memory capacity"), "{refused}");
    read(&resp, soon, &mut || {}).unwrap();
}
