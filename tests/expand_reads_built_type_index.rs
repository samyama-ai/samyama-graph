//! A single-hop typed expand reads a per-type index that is already built,
//! from its first input row (#1066).
//!
//! LDBC IS3 is `MATCH (p:Person {id: $id})-[:KNOWS]-(friend:Person)`: one
//! anchor row, one undirected expand. `ExpandOperator` asked for the type index
//! only after 512 input rows, so a one-row expand never used it and
//! type-checked every incident edge of `p`, of every type and in both
//! directions, to keep the `KNOWS` ones -- even when the store already held the
//! exact `KNOWS` lists. These tests pin the answer first, then the cost as a
//! ratio against a low-degree anchor measured in the same process.

use samyama::graph::{EdgeType, GraphStore, NodeId, PropertyValue};
use samyama::query::executor::{QueryExecutor, Value};
use samyama::query::parser::parse_query;

fn person(store: &mut GraphStore, id: i64) -> NodeId {
    let n = store.create_node("Person");
    store
        .set_node_property("default", n, "id".to_string(), PropertyValue::Integer(id))
        .unwrap();
    n
}

/// Sorted, not deduplicated: a self-loop taken twice must show as a repeat.
fn friend_ids(store: &GraphStore, anchor: i64) -> Vec<i64> {
    let cypher =
        format!("MATCH (p:Person {{id: {anchor}}})-[:KNOWS]-(friend:Person) RETURN friend.id AS f");
    let query = parse_query(&cypher).expect("parse");
    let mut ids: Vec<i64> = QueryExecutor::new(store)
        .execute(&query)
        .unwrap()
        .records
        .iter()
        .map(|r| match r.get("f") {
            Some(Value::Property(PropertyValue::Integer(i))) => *i,
            other => panic!("{other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn build_knows_index(store: &GraphStore) {
    let t = store
        .edge_type_id(&EdgeType::new("KNOWS"))
        .expect("KNOWS exists");
    assert!(
        store.type_adjacency(t, true).is_some(),
        "outgoing KNOWS index builds"
    );
    assert!(
        store.type_adjacency(t, false).is_some(),
        "incoming KNOWS index builds"
    );
}

/// A hub with `KNOWS` edges in both directions, a self-loop, a `KNOWS` edge to
/// a node that is not a `Person`, and `noise` edges of another type each way.
fn hub_graph(noise: usize) -> (GraphStore, NodeId) {
    let mut store = GraphStore::new();
    let hub = person(&mut store, 1);
    let quiet = person(&mut store, 2);
    let friends: Vec<NodeId> = (0..6).map(|i| person(&mut store, 100 + i)).collect();
    let robot = store.create_node("Robot");
    for (i, &f) in friends.iter().enumerate() {
        // Half written outward, half inward: an undirected walk needs both.
        if i % 2 == 0 {
            store.create_edge(hub, f, "KNOWS").unwrap();
            store.create_edge(quiet, f, "KNOWS").unwrap();
        } else {
            store.create_edge(f, hub, "KNOWS").unwrap();
            store.create_edge(f, quiet, "KNOWS").unwrap();
        }
    }
    store.create_edge(hub, hub, "KNOWS").unwrap();
    store.create_edge(hub, robot, "KNOWS").unwrap();
    let sink = store.create_node("Post");
    for _ in 0..noise {
        store.create_edge(hub, sink, "LIKES").unwrap();
        store.create_edge(sink, hub, "HAS_CREATOR").unwrap();
    }
    (store, hub)
}

#[test]
fn the_answer_is_the_same_with_and_without_the_index() {
    let (store, _) = hub_graph(50);
    let walked = friend_ids(&store, 1);
    // Six friends either way round, plus the hub itself once through its
    // self-loop; the Robot is not a Person.
    let expected = vec![1, 100, 101, 102, 103, 104, 105];
    assert_eq!(walked, expected);

    build_knows_index(&store);
    assert_eq!(
        friend_ids(&store, 1),
        walked,
        "the indexed read must match the walk"
    );
    assert_eq!(friend_ids(&store, 2), (100..106).collect::<Vec<i64>>());
}

#[test]
fn an_edge_created_after_the_index_is_still_found() {
    // The store drops its type indexes on a write. The expand peeks per row
    // rather than holding one, so it cannot serve the edges as they were.
    let (mut store, hub) = hub_graph(10);
    build_knows_index(&store);
    let before = friend_ids(&store, 1);

    let late = person(&mut store, 999);
    store.create_edge(late, hub, "KNOWS").unwrap();

    let after = friend_ids(&store, 1);
    assert!(
        after.contains(&999),
        "a KNOWS edge created after the build is missing: {after:?}"
    );
    assert_eq!(after.len(), before.len() + 1);
}

/// Total time to run `cypher` `reps` times, after one untimed run.
fn repeat(store: &GraphStore, cypher: &str, reps: u32) -> std::time::Duration {
    let query = parse_query(cypher).expect("parse");
    let _ = QueryExecutor::new(store).execute(&query).unwrap();
    let started = std::time::Instant::now();
    for _ in 0..reps {
        let batch = QueryExecutor::new(store).execute(&query).unwrap();
        std::hint::black_box(batch.records.len());
    }
    started.elapsed()
}

#[test]
fn a_built_index_makes_the_anchor_degree_irrelevant() {
    // The hub carries 80,000 edges of other types; the quiet node carries
    // none. Both have the same six KNOWS friends. With the KNOWS index built,
    // expanding from either reads six entries per side, so the two should cost
    // the same. Walking the hub's adjacency instead -- what a one-row expand
    // did before -- type-checks 80,000 edges per query and is many times the
    // quiet node's cost.
    //
    // A ratio between two anchors in one process, not a wall-clock bound: the
    // profile and the machine cancel out (see CLAUDE.md, #587).
    const NOISE: usize = 40_000;
    const REPS: u32 = 60;

    let (store, _) = hub_graph(NOISE);
    build_knows_index(&store);

    let hub = "MATCH (p:Person {id: 1})-[:KNOWS]-(friend:Person) RETURN friend.id AS f";
    let quiet = "MATCH (p:Person {id: 2})-[:KNOWS]-(friend:Person) RETURN friend.id AS f";
    assert_eq!(friend_ids(&store, 1).len(), 7, "the answer first");

    // Best of three, so one descheduled run on a shared CI host cannot fail it.
    let ratio = (0..3)
        .map(|_| {
            let t_quiet = repeat(&store, quiet, REPS);
            let t_hub = repeat(&store, hub, REPS);
            t_hub.as_secs_f64() / t_quiet.as_secs_f64().max(1e-9)
        })
        .fold(f64::INFINITY, f64::min);

    assert!(
        ratio < 4.0,
        "an anchor with 80,000 non-KNOWS edges cost {ratio:.1}x one with none, \
         with the KNOWS index built -- the expand is walking the adjacency \
         instead of reading the index"
    );
}
