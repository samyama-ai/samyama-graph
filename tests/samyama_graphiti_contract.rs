//! Real-engine OpenCypher, HNSW Vector, BM25 Full-Text, Bi-Temporal Contradiction,
//! and `.sgsnap` Snapshot Persistence verification for `samyama_graphiti` (#2657).
//!
//! Statements of the kind `sdk/python/samyama_graphiti/driver.py` sends, written
//! out by hand and run on the engine. The driver itself, and the statements
//! `graphiti-core` builds, are run on the engine by
//! `sdk/python/tests/test_graphiti_core_embedded.py`.

use samyama::graph::{GraphStore, PropertyValue};
use samyama::query::{QueryEngine, Value};
use samyama::snapshot::{export_tenant, import_tenant};

#[test]
fn graphiti_cypher_contract_hnsw_bm25_bitemporal_and_sgsnap_roundtrip() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // 1. Provision Graphiti B-Tree, BM25 Full-Text, and HNSW Cosine Vector indexes.
    for ddl in [
        "CREATE INDEX ON :Entity(uuid)",
        "CREATE INDEX ON :Entity(group_id)",
        "CREATE INDEX ON :Entity(name)",
        "CREATE INDEX ON :Episodic(uuid)",
        "CREATE INDEX ON :Episodic(group_id)",
        "CREATE FULLTEXT INDEX episode_content FOR (e:Episodic) ON EACH [e.content, e.source_description]",
        "CREATE FULLTEXT INDEX node_name_and_summary FOR (n:Entity) ON EACH [n.name, n.summary]",
        "CREATE VECTOR INDEX entity_name_embedding FOR (n:Entity) ON (n.name_embedding) OPTIONS {dimensions: 4, similarity: 'cosine', kind: 'hnsw'}",
    ] {
        engine.execute_mut(ddl, &mut store, "default").unwrap();
    }

    // 2. Episode 1 (valid_at = 2026-01-10): Apollo deployed in Mumbai.
    for stmt in [
        "MERGE (ep:Episodic {uuid: 'ep-1'}) \
         SET ep.name = 'incident-review-1', \
             ep.content = 'Apollo transit routing runs in Mumbai on Samyama Rust.', \
             ep.source_description = 'ops-log', ep.group_id = 'ops', \
             ep.valid_at = '2026-01-10T00:00:00Z', ep.created_at = '2026-01-10T00:05:00Z'",
        "MERGE (n:Entity {uuid: 'ent-apollo'}) \
         SET n.`name` = 'Apollo', n.`group_id` = 'ops', \
             n.`summary` = 'Real-time transit routing graph service on Samyama Rust', \
             n.`name_embedding` = [0.95, 0.05, 0.0, 0.0], \
             n.created_at = '2026-01-10T00:05:00Z', n:`Service`",
        "MERGE (n:Entity {uuid: 'ent-mumbai'}) \
         SET n.`name` = 'Mumbai', n.`group_id` = 'ops', \
             n.`summary` = 'West India metro region', \
             n.`name_embedding` = [0.0, 0.95, 0.05, 0.0], \
             n.created_at = '2026-01-10T00:05:00Z', n:`Region`",
        "MATCH (ep:Episodic {uuid: 'ep-1'}), (n:Entity {uuid: 'ent-apollo'}) \
         MERGE (ep)-[m:MENTIONS {uuid: 'm-1'}]->(n) \
         SET m.group_id = 'ops', m.created_at = '2026-01-10T00:05:00Z'",
        "MATCH (s:Entity {uuid: 'ent-apollo'}), (t:Entity {uuid: 'ent-mumbai'}) \
         CREATE (s)-[r:RELATES_TO {uuid: 'fact-1', name: 'DEPLOYED_IN', \
             fact: 'Apollo is deployed in Mumbai', group_id: 'ops', \
             valid_at: '2026-01-10T00:00:00Z', invalid_at: null, \
             created_at: '2026-01-10T00:05:00Z', expired_at: null, \
             episodes: ['ep-1']}]->(t)",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap();
    }

    // 3. Episode 2 (valid_at = 2026-06-01): Contradicting fact supersedes Mumbai -> Bengaluru.
    let active = engine
        .execute(
            "MATCH (s:Entity {uuid: 'ent-apollo'})-[r:RELATES_TO {name: 'DEPLOYED_IN', group_id: 'ops'}]->(t:Entity) \
             WHERE r.invalid_at IS NULL \
             RETURN r.uuid AS uuid, t.uuid AS target_uuid, r.fact AS fact",
            &store,
        )
        .unwrap();
    assert_eq!(active.records.len(), 1);

    for stmt in [
        "MERGE (n:Entity {uuid: 'ent-blr'}) \
         SET n.`name` = 'Bengaluru', n.`group_id` = 'ops', \
             n.`summary` = 'South India cloud hub', \
             n.`name_embedding` = [0.0, 0.05, 0.95, 0.0], \
             n.created_at = '2026-06-01T00:05:00Z', n:`Region`",
        "MATCH (:Entity)-[r:RELATES_TO {uuid: 'fact-1'}]->(:Entity) \
         SET r.invalid_at = '2026-06-01T00:00:00Z', r.expired_at = '2026-06-01T00:05:00Z'",
        "MATCH (s:Entity {uuid: 'ent-apollo'}), (t:Entity {uuid: 'ent-blr'}) \
         CREATE (s)-[r:RELATES_TO {uuid: 'fact-2', name: 'DEPLOYED_IN', \
             fact: 'Apollo is deployed in Bengaluru', group_id: 'ops', \
             valid_at: '2026-06-01T00:00:00Z', invalid_at: null, \
             created_at: '2026-06-01T00:05:00Z', expired_at: null, \
             episodes: ['ep-2']}]->(t)",
    ] {
        engine.execute_mut(stmt, &mut store, "default").unwrap();
    }

    // 4. Verify bi-temporal point-in-time queries (March vs July 2026).
    let march = engine
        .execute(
            "MATCH (s:Entity)-[r:RELATES_TO {group_id: 'ops'}]->(t:Entity) \
             WHERE r.valid_at <= '2026-03-01T00:00:00Z' \
               AND (r.invalid_at IS NULL OR r.invalid_at > '2026-03-01T00:00:00Z') \
               AND r.created_at <= '2026-03-01T00:00:00Z' \
               AND (r.expired_at IS NULL OR r.expired_at > '2026-03-01T00:00:00Z') \
             RETURN t.name AS target",
            &store,
        )
        .unwrap();
    assert_eq!(march.records.len(), 1);
    assert_eq!(
        march.records[0].get("target"),
        Some(&Value::Property(PropertyValue::String("Mumbai".to_string())))
    );

    let july = engine
        .execute(
            "MATCH (s:Entity)-[r:RELATES_TO {group_id: 'ops'}]->(t:Entity) \
             WHERE r.valid_at <= '2026-07-01T00:00:00Z' \
               AND (r.invalid_at IS NULL OR r.invalid_at > '2026-07-01T00:00:00Z') \
               AND r.expired_at IS NULL \
             RETURN t.name AS target",
            &store,
        )
        .unwrap();
    assert_eq!(july.records.len(), 1);
    assert_eq!(
        july.records[0].get("target"),
        Some(&Value::Property(PropertyValue::String("Bengaluru".to_string())))
    );

    // 5. Verify native BM25 full-text search (across both `node_name_and_summary` on `n.name`
    //    and `node_name_and_summary.summary` on `n.summary`) & HNSW cosine vector search.
    let bm25_name = engine
        .execute(
            "CALL db.index.fulltext.queryNodes('node_name_and_summary', 'Apollo', 5) \
             YIELD node, score \
             WHERE node.group_id = 'ops' \
             RETURN node.uuid AS uuid, score ORDER BY score DESC",
            &store,
        )
        .unwrap();
    assert_eq!(bm25_name.records.len(), 1);
    assert_eq!(
        bm25_name.records[0].get("uuid"),
        Some(&Value::Property(PropertyValue::String("ent-apollo".to_string())))
    );

    let bm25_summary = engine
        .execute(
            "CALL db.index.fulltext.queryNodes('node_name_and_summary.summary', 'transit routing', 5) \
             YIELD node, score \
             WHERE node.group_id = 'ops' \
             RETURN node.uuid AS uuid, score ORDER BY score DESC",
            &store,
        )
        .unwrap();
    assert_eq!(bm25_summary.records.len(), 1);
    assert_eq!(
        bm25_summary.records[0].get("uuid"),
        Some(&Value::Property(PropertyValue::String("ent-apollo".to_string())))
    );

    let vec_hits = engine
        .execute(
            "CALL db.index.vector.queryNodes('entity_name_embedding', 3, [0.96, 0.04, 0.0, 0.0]) \
             YIELD node, score \
             WHERE node.group_id = 'ops' \
             RETURN node.uuid AS uuid, score ORDER BY score DESC",
            &store,
        )
        .unwrap();
    assert!(!vec_hits.records.is_empty());
    assert_eq!(
        vec_hits.records[0].get("uuid"),
        Some(&Value::Property(PropertyValue::String("ent-apollo".to_string())))
    );

    // 6. Verify portable zero-server `.sgsnap` persistence round-trip.
    let mut snap_bytes = Vec::new();
    let export_stats = export_tenant(&store, &mut snap_bytes).unwrap();
    assert!(export_stats.node_count >= 4);

    let mut restored = GraphStore::new();
    let import_stats = import_tenant(&mut restored, snap_bytes.as_slice()).unwrap();
    assert_eq!(import_stats.node_count, export_stats.node_count);

    let post_restore = engine
        .execute(
            "MATCH (s:Entity {uuid: 'ent-apollo'})-[r:RELATES_TO]->(t:Entity) \
             WHERE r.invalid_at IS NULL RETURN t.name AS target",
            &restored,
        )
        .unwrap();
    assert_eq!(post_restore.records.len(), 1);
    assert_eq!(
        post_restore.records[0].get("target"),
        Some(&Value::Property(PropertyValue::String("Bengaluru".to_string())))
    );
}
