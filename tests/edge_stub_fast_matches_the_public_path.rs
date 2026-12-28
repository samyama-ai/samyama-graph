//! `GraphStore::reserve_edges` and `create_edge_stub_fast` produce a store
//! observationally identical to `create_edge_stub` (#2525).

use samyama::graph::{EdgeId, EdgeType, GraphStore, NodeId, PropertyValue};
use samyama::query::QueryEngine;

fn populate_nodes(store: &mut GraphStore) -> (Vec<NodeId>, Vec<NodeId>, Vec<NodeId>) {
    let mut taxa = Vec::new();
    for i in 0..8i64 {
        let n = store.create_node_stub("Taxon");
        store.set_column_property(n, "code", PropertyValue::String(format!("T{i}")));
        store.set_column_property(n, "works_count", PropertyValue::Integer(10 * (i + 1)));
        taxa.push(n);
    }
    let mut works = Vec::new();
    for i in 0..40i64 {
        let n = store.create_node_stub("Work");
        store.set_column_property(n, "year", PropertyValue::Integer(2000 + (i % 25)));
        works.push(n);
    }
    let mut authors = Vec::new();
    for i in 0..12i64 {
        let n = store.create_node_stub("Author");
        store.set_column_property(n, "name", PropertyValue::String(format!("Author-{i}")));
        authors.push(n);
    }
    (taxa, works, authors)
}

fn edge_plan(
    taxa: &[NodeId],
    works: &[NodeId],
    authors: &[NodeId],
) -> Vec<(NodeId, NodeId, &'static str)> {
    let mut edges = Vec::new();
    // Hierarchy tree edges
    for i in 1..taxa.len() {
        edges.push((taxa[i], taxa[(i - 1) / 2], "IS_A"));
    }
    // Work -> Taxon assignments
    for (idx, &w) in works.iter().enumerate() {
        edges.push((w, taxa[idx % taxa.len()], "HAS_TOPIC"));
    }
    // Dense citation edges (including multi-hop chains and fan-in hubs)
    for i in 0..works.len() {
        let a = works[i];
        let b = works[(i + 1) % works.len()];
        let c = works[(i * 7 + 3) % works.len()];
        if a != b {
            edges.push((a, b, "CITES"));
        }
        if a != c {
            edges.push((a, c, "CITES"));
        }
    }
    // Author -> Work edges (including parallel contribution roles)
    for (idx, &w) in works.iter().enumerate() {
        let auth = authors[idx % authors.len()];
        edges.push((auth, w, "AUTHORED"));
        if idx % 10 == 0 {
            edges.push((auth, w, "AUTHORED"));
        }
    }
    edges
}

fn assert_stores_equivalent(public_store: &GraphStore, fast_store: &GraphStore, max_edge_id: u64) {
    assert_eq!(public_store.node_count(), fast_store.node_count());
    assert_eq!(public_store.edge_count(), fast_store.edge_count());

    let edge_types = [
        EdgeType::new("IS_A"),
        EdgeType::new("HAS_TOPIC"),
        EdgeType::new("CITES"),
        EdgeType::new("AUTHORED"),
    ];

    for raw_node in 0..public_store.node_count() as u64 {
        let nid = NodeId::new(raw_node);
        let mut pub_out = public_store.get_outgoing_edge_targets(nid);
        let mut fast_out = fast_store.get_outgoing_edge_targets(nid);
        pub_out.sort_by_key(|(eid, _, _, _)| eid.as_u64());
        fast_out.sort_by_key(|(eid, _, _, _)| eid.as_u64());
        assert_eq!(pub_out, fast_out, "outgoing mismatch at {nid:?}");

        let mut pub_in = public_store.get_incoming_edge_sources(nid);
        let mut fast_in = fast_store.get_incoming_edge_sources(nid);
        pub_in.sort_by_key(|(eid, _, _, _)| eid.as_u64());
        fast_in.sort_by_key(|(eid, _, _, _)| eid.as_u64());
        assert_eq!(pub_in, fast_in, "incoming mismatch at {nid:?}");

        for et in &edge_types {
            assert_eq!(
                public_store.outgoing_degree_for_type(nid, et),
                fast_store.outgoing_degree_for_type(nid, et),
                "outgoing degree mismatch for {nid:?} on {et:?}"
            );
            assert_eq!(
                public_store.incoming_degree_for_type(nid, et),
                fast_store.incoming_degree_for_type(nid, et),
                "incoming degree mismatch for {nid:?} on {et:?}"
            );
        }
    }

    for raw_eid in 0..max_edge_id {
        let eid = EdgeId::new(raw_eid);
        assert_eq!(
            public_store.get_edge_endpoints(eid),
            fast_store.get_edge_endpoints(eid),
            "endpoints mismatch for {eid:?}"
        );
        assert_eq!(
            public_store.get_edge_type(eid),
            fast_store.get_edge_type(eid),
            "edge_type mismatch for {eid:?}"
        );
    }

    let engine = QueryEngine::new();
    for q in [
        "MATCH ()-[r:CITES]->() RETURN count(r) AS c",
        "MATCH ()-[r:HAS_TOPIC]->() RETURN count(r) AS c",
        "MATCH ()-[r:AUTHORED]->() RETURN count(r) AS c",
        "MATCH (w:Work)-[:HAS_TOPIC]->(t:Taxon) RETURN t.code AS code, count(w) AS c ORDER BY c DESC, code ASC",
        "MATCH (w1:Work)-[:CITES]->(w2:Work)-[:HAS_TOPIC]->(t:Taxon {code: 'T0'}) RETURN count(w1) AS n",
    ] {
        let pub_res = engine.execute(q, public_store).expect(q);
        let fast_res = engine.execute(q, fast_store).expect(q);
        let rows = |b: &samyama::query::RecordBatch| -> Vec<Vec<Option<samyama::query::Value>>> {
            b.records
                .iter()
                .map(|r| b.columns.iter().map(|c| r.get(c).cloned()).collect())
                .collect()
        };
        assert_eq!(pub_res.columns, fast_res.columns, "columns mismatch on `{q}`");
        assert_eq!(rows(&pub_res), rows(&fast_res), "Cypher mismatch on `{q}`");
    }
}

#[test]
fn create_edge_stub_fast_matches_create_edge_stub_before_and_after_compaction() {
    let mut public_store = GraphStore::new();
    let (p_taxa, p_works, p_authors) = populate_nodes(&mut public_store);
    let plan = edge_plan(&p_taxa, &p_works, &p_authors);

    let mut fast_store = GraphStore::new();
    let (_f_taxa, _f_works, _f_authors) = populate_nodes(&mut fast_store);
    let isa = fast_store.intern_edge_type(&EdgeType::new("IS_A"));
    let has_topic = fast_store.intern_edge_type(&EdgeType::new("HAS_TOPIC"));
    let cites = fast_store.intern_edge_type(&EdgeType::new("CITES"));
    let authored = fast_store.intern_edge_type(&EdgeType::new("AUTHORED"));
    fast_store.reserve_edges(plan.len() + 16);

    let mid = plan.len() / 2;
    for (idx, &(src, dst, kind)) in plan.iter().enumerate() {
        let e1 = public_store.create_edge_stub(src, dst, kind).unwrap();
        let tid = match kind {
            "IS_A" => isa,
            "HAS_TOPIC" => has_topic,
            "CITES" => cites,
            "AUTHORED" => authored,
            other => unreachable!("{other}"),
        };
        let e2 = fast_store.create_edge_stub_fast(src, dst, tid);
        assert_eq!(e1, e2);

        // Exercise multi-segment compaction midway through bulk ingestion, just
        // like `openalex_citations_2b` compacts every 450M edges.
        if idx == mid {
            public_store.compact_adjacency();
            fast_store.compact_adjacency();
        }
    }

    // Equivalence while half-frozen + half-buffered (before finish_bulk_load)
    assert_stores_equivalent(&public_store, &fast_store, plan.len() as u64);

    // Equivalence after full finish_bulk_load + shrink_to_fit
    public_store.finish_bulk_load();
    public_store.shrink_to_fit();
    fast_store.finish_bulk_load();
    fast_store.shrink_to_fit();
    assert_stores_equivalent(&public_store, &fast_store, plan.len() as u64);
}

#[test]
fn create_edge_stub_fast_invalidates_cached_statistics_and_type_adjacency() {
    let mut store = GraphStore::new();
    let a = store.create_node_stub("Work");
    let b = store.create_node_stub("Work");
    let c = store.create_node_stub("Work");
    let cites = store.intern_edge_type(&EdgeType::new("CITES"));

    store.create_edge_stub_fast(a, b, cites);
    store.finish_bulk_load();

    // Populate statistics cache and per-type adjacency cache via ANALYZE + typed traversal.
    let engine = QueryEngine::new();
    engine.execute("ANALYZE", &store).unwrap();
    assert!(store.has_cached_statistics());
    let before = engine
        .execute("MATCH (x:Work)-[:CITES]->(y:Work) RETURN count(y) AS n", &store)
        .unwrap();
    assert_eq!(
        before.records[0].get("n"),
        Some(&samyama::query::Value::Property(PropertyValue::Integer(1)))
    );

    // Append another edge via create_edge_stub_fast without calling finish_bulk_load:
    // statistics_cache and type_adj must both be invalidated immediately!
    store.create_edge_stub_fast(b, c, cites);
    assert!(
        !store.has_cached_statistics(),
        "create_edge_stub_fast must invalidate cached statistics"
    );
    let after = engine
        .execute("MATCH (x:Work)-[:CITES]->(y:Work) RETURN count(y) AS n", &store)
        .unwrap();
    assert_eq!(
        after.records[0].get("n"),
        Some(&samyama::query::Value::Property(PropertyValue::Integer(2))),
        "stale type_adj cache must not hide the new fast stub edge"
    );
}

#[test]
#[should_panic(expected = "out of range")]
fn create_edge_stub_fast_panics_on_uninterned_type_id() {
    let mut store = GraphStore::new();
    let a = store.create_node_stub("Work");
    let b = store.create_node_stub("Work");
    let _ = store.create_edge_stub_fast(a, b, 42);
}
