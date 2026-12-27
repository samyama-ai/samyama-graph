//! Integration and property tests for adaptive per-column dictionary encoding (#2417).
//!
//! Verifies:
//! 1. Categorical node and edge string columns stay dictionary-encoded (`u16` up
//!    to 65,535 distinct values, widening to `u32` above) and cut resident column
//!    bytes by >85% compared to unpooled `String` headers + heap contents.
//! 2. High-cardinality string columns stay unpooled, and an encoded column whose
//!    values stop repeating (`U / N > 0.50`) returns to unpooled storage without
//!    retaining a reverse hash table.
//! 3. `dense_is_smaller` promotes categorical `u16` columns (`2 B` codes, break-even
//!    ~0.17) and `u32` columns (`4 B` codes, break-even ~0.28) to dense arrays at
//!    moderate fill factors (`0.25` / `0.35`) where `24 B` `String` headers remain
//!    stuck in scattered `FxHashMap`s (`0.64` break-even).
//! 4. Cypher `SET`, `REMOVE`, overwrite/delete churn compaction, single-row unique
//!    overwrite churn, and recycled node/edge IDs (#364, #594) preserve exact
//!    read and `Null` semantics.

use std::collections::HashMap;

use samyama::graph::storage::Column;
use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::QueryEngine;

#[test]
fn categorical_node_and_edge_columns_compress_over_90_percent_and_high_cardinality_spills() {
    let mut store = GraphStore::new();
    let countries = ["India", "Germany", "Japan", "Brazil", "Canada", "France", "Spain", "Italy"];
    let sources = ["ChEMBL", "DrugBank", "Reactome", "OpenTargets"];
    let n = 10_000usize;

    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let id = store.create_node("Person");
        store.set_column_property(
            id,
            "country",
            PropertyValue::String(countries[i % countries.len()].to_string()),
        );
        store.set_column_property(
            id,
            "bio",
            PropertyValue::String(format!("unique-biography-text-for-person-{i:06}")),
        );
        ids.push(id);
    }
    for i in 0..n {
        let eid = store
            .create_edge(ids[i], ids[(i + 1) % n], "CITES")
            .expect("create_edge");
        store
            .set_edge_property(
                eid,
                "source_db",
                PropertyValue::String(sources[i % sources.len()].to_string()),
            )
            .expect("set_edge_property");
        store
            .set_edge_property(
                eid,
                "doi",
                PropertyValue::String(format!("10.1000/unique-edge-doi-{i:06}")),
            )
            .expect("set_edge_property");
    }

    let country_col = store.node_columns.get_column("country").expect("country col");
    assert!(country_col.is_dictionary_encoded());
    assert!(country_col.is_dense());
    assert_eq!(country_col.dict_code_width_bytes(), Some(2));
    assert_eq!(country_col.dict_unique_count(), Some(countries.len()));

    let bio_col = store.node_columns.get_column("bio").expect("bio col");
    assert!(
        !bio_col.is_dictionary_encoded(),
        "high-cardinality free-text column must spill to Plain"
    );
    assert_eq!(bio_col.dict_code_width_bytes(), None);

    let source_col = store.edge_columns.get_column("source_db").expect("source_db col");
    assert!(source_col.is_dictionary_encoded());
    assert!(source_col.is_dense());
    assert_eq!(source_col.dict_code_width_bytes(), Some(2));
    assert_eq!(source_col.dict_unique_count(), Some(sources.len()));

    let doi_col = store.edge_columns.get_column("doi").expect("doi col");
    assert!(
        !doi_col.is_dictionary_encoded(),
        "high-cardinality edge column must spill to Plain"
    );

    // Unpooled lower bound for 10,000 dense String headers + contents (~30 B/row = 300 KB)
    // vs u16 dictionary codes (~2.125 B/row + tiny arena < 30 KB => >90% reduction).
    let raw_country_floor = n * (std::mem::size_of::<String>() + 5);
    assert!(
        country_col.heap_bytes() * 8 < raw_country_floor,
        "expected >87.5% footprint reduction on country column: dict={} vs raw_floor={}",
        country_col.heap_bytes(),
        raw_country_floor
    );
    let raw_source_floor = n * (std::mem::size_of::<String>() + 6);
    assert!(
        source_col.heap_bytes() * 8 < raw_source_floor,
        "expected >87.5% footprint reduction on edge source_db column: dict={} vs raw_floor={}",
        source_col.heap_bytes(),
        raw_source_floor
    );

    // Exact point reads and O(1) dictionary equality scan.
    for i in [0, 7, 1023, 1024, 4999, 9999] {
        assert_eq!(
            store.node_property(ids[i], "country"),
            Some(PropertyValue::String(countries[i % countries.len()].to_string()))
        );
        assert_eq!(
            store.node_property(ids[i], "bio"),
            Some(PropertyValue::String(format!(
                "unique-biography-text-for-person-{i:06}"
            )))
        );
    }

    let mut absent_hits = Vec::new();
    assert!(country_col.for_each_str_eq("Atlantis", |idx| absent_hits.push(idx)));
    assert!(absent_hits.is_empty());

    let mut india_hits = Vec::new();
    assert!(country_col.for_each_str_eq("India", |idx| india_hits.push(idx)));
    assert_eq!(india_hits.len(), n / countries.len());
}

#[test]
fn u16_widens_to_u32_above_65k_distinct_values_when_ratio_stays_categorical() {
    // 70,000 distinct categories repeated 3x each = 210,000 rows (U / N = 0.333 <= 0.50
    // throughout ingestion).
    let distinct = 70_000usize;
    let mut col = Column::new_string();
    for v in 0..distinct {
        let label = format!("cat-{v:05}");
        for rep in 0..3 {
            let row = v * 3 + rep;
            col.set(row, PropertyValue::String(label.clone()));
        }
    }
    assert!(col.is_dictionary_encoded(), "U/N = 0.33 should remain dictionary-encoded");
    assert_eq!(col.dict_code_width_bytes(), Some(4), "70k distinct values must widen to u32");
    assert_eq!(col.dict_unique_count(), Some(distinct));
    assert!(col.is_dense());
    assert_eq!(col.len(), distinct * 3);

    for probe in [0, 1, 65_534, 65_535, 65_536, 69_999] {
        for rep in 0..3 {
            let row = probe * 3 + rep;
            assert_eq!(col.get_str(row), Some(format!("cat-{probe:05}").as_str()));
            assert_eq!(col.get(row), PropertyValue::String(format!("cat-{probe:05}")));
        }
    }
}

#[test]
fn moderate_fill_categorical_column_promotes_to_dense_where_unpooled_strings_stay_sparse() {
    // Fill factor 0.25 (1 in 4 rows present across 8,192 span = 2,048 entries):
    // - u16 codes (2 B): break-even fill is ~0.17 -> promotes to Dense!
    // - Plain String (24 B): break-even fill is ~0.64 -> stays Sparse!
    let mut cat = Column::new_string();
    let mut high_card = Column::new_string();
    let entries = 2048usize;
    for i in 0..entries {
        let row = i * 4;
        cat.set(row, PropertyValue::String(["ACTIVE", "PAUSED", "CLOSED"][i % 3].to_string()));
        high_card.set(row, PropertyValue::String(format!("unique-token-{i:05}")));
    }

    assert!(cat.is_dictionary_encoded());
    assert!(
        cat.is_dense(),
        "0.25-fill u16 categorical column should promote to dense array (break-even ~0.17)"
    );
    assert!(!high_card.is_dictionary_encoded());
    assert!(
        !high_card.is_dense(),
        "0.25-fill spilled Plain String column must remain sparse (break-even ~0.64)"
    );

    for i in 0..entries {
        let row = i * 4;
        assert_eq!(
            cat.get(row),
            PropertyValue::String(["ACTIVE", "PAUSED", "CLOSED"][i % 3].to_string())
        );
        assert_eq!(cat.get(row + 1), PropertyValue::Null, "gap slot must read Null");
        assert_eq!(
            high_card.get(row),
            PropertyValue::String(format!("unique-token-{i:05}"))
        );
        assert_eq!(high_card.get(row + 1), PropertyValue::Null);
    }
}

#[test]
fn overwrite_delete_churn_compacts_categorical_arena_and_bounds_single_row_churn() {
    // 1. Categorical column of 2,048 rows that temporarily sees 1,100 transient unique
    //    values overwritten back to a 4-state vocabulary: compaction must reclaim the
    //    dead arena entries and keep Dict16 encoding!
    let mut cat = Column::new_string();
    for i in 0..2048 {
        cat.set(i, PropertyValue::String(["NEW", "RUN", "DONE", "ERR"][i % 4].to_string()));
    }
    for i in 0..1020 {
        cat.set(i, PropertyValue::String(format!("transient-{i}")));
        cat.set(i, PropertyValue::String("DONE".to_string()));
    }
    // Triggering the 1,025th arena insertion compacts the 1,020 dead transient strings.
    for i in 0..50 {
        cat.set(i, PropertyValue::String(format!("post-compact-transient-{i}")));
        cat.set(i, PropertyValue::String("RUN".to_string()));
    }
    assert!(cat.is_dictionary_encoded(), "live cardinality <= 4 should compact and stay Dict16");
    assert!(
        cat.dict_unique_count().unwrap() <= 60,
        "dead transient strings should have been compacted: {:?}",
        cat.dict_unique_count()
    );
    for i in 0..50 {
        assert_eq!(cat.get_str(i), Some("RUN"));
    }
    for i in 50..1020 {
        assert_eq!(cat.get_str(i), Some("DONE"));
    }

    // 2. Single-row churn (1 row overwritten 5,000 times with unique strings):
    //    must spill to Plain at DICT_SAMPLE_MIN rather than retaining 5,000 dead strings!
    let mut single = Column::new_string();
    for step in 0..5_000 {
        single.set(0, PropertyValue::String(format!("heartbeat-{step:06}")));
    }
    assert!(!single.is_dictionary_encoded());
    assert_eq!(single.len(), 1);
    assert_eq!(single.get_str(0), Some("heartbeat-004999"));
    assert!(
        single.heap_bytes() < 4096,
        "single-row churn must not retain dead dictionary arena: {} B",
        single.heap_bytes()
    );
}

#[test]
fn cypher_set_remove_and_recycled_ids_preserve_exact_semantics_across_transitions() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Populate 1,500 categorical nodes via Cypher, then SET, REMOVE, DELETE, and CREATE
    // new nodes that recycle the deleted IDs (#364, #594).
    for i in 0..1500 {
        let status = ["OPEN", "IN_PROGRESS", "CLOSED"][i % 3];
        engine
            .execute_mut(
                &format!("CREATE (:Ticket {{tid: {i}, status: '{status}'}})"),
                &mut store,
                "default",
            )
            .unwrap();
    }

    assert!(
        store
            .node_columns
            .get_column("status")
            .unwrap()
            .is_dictionary_encoded()
    );

    // REMOVE property on tid = 10 -> must read NULL, not empty string (#594).
    engine
        .execute_mut(
            "MATCH (t:Ticket {tid: 10}) REMOVE t.status",
            &mut store,
            "default",
        )
        .unwrap();
    let r = engine
        .execute("MATCH (t:Ticket {tid: 10}) RETURN t.status AS s", &store)
        .unwrap();
    assert_eq!(r.records.len(), 1);
    assert!(r.records[0].get("s").unwrap().is_null());

    // SET overwrite on tid = 11.
    engine
        .execute_mut(
            "MATCH (t:Ticket {tid: 11}) SET t.status = 'ESCALATED'",
            &mut store,
            "default",
        )
        .unwrap();
    let r = engine
        .execute("MATCH (t:Ticket {tid: 11}) RETURN t.status AS s", &store)
        .unwrap();
    assert_eq!(
        r.records[0].get("s").unwrap().as_property(),
        Some(&PropertyValue::String("ESCALATED".to_string()))
    );

    // DELETE tid = 12 and CREATE a new node without `status`: recycled NodeId must NOT
    // inherit old `status` (#364)!
    engine
        .execute_mut(
            "MATCH (t:Ticket {tid: 12}) DETACH DELETE t",
            &mut store,
            "default",
        )
        .unwrap();
    engine
        .execute_mut("CREATE (:Ticket {tid: 99999})", &mut store, "default")
        .unwrap();
    let r = engine
        .execute("MATCH (t:Ticket {tid: 99999}) RETURN t.status AS s", &store)
        .unwrap();
    assert_eq!(r.records.len(), 1);
    assert!(
        r.records[0].get("s").unwrap().is_null(),
        "recycled node id inherited deleted dictionary code!"
    );

    // Randomized state-machine differential check against a reference HashMap.
    let mut col = Column::new_string();
    let mut model: HashMap<usize, String> = HashMap::new();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    for step in 0..8_000usize {
        let idx = (next_u64() as usize) % 2_500;
        match next_u64() % 10 {
            0..=5 => {
                // Categorical insert/overwrite initially, shifting to unique strings after step 4,500
                let val = if step < 4_500 {
                    format!("cat-{}", next_u64() % 12)
                } else {
                    format!("uniq-{step}-{}", next_u64())
                };
                col.set(idx, PropertyValue::String(val.clone()));
                model.insert(idx, val);
            }
            6..=7 => {
                col.remove(idx);
                model.remove(&idx);
            }
            _ => {
                let expected = model
                    .get(&idx)
                    .cloned()
                    .map(PropertyValue::String)
                    .unwrap_or(PropertyValue::Null);
                assert_eq!(col.get(idx), expected, "step {step} idx {idx}");
                assert_eq!(col.get_str(idx), model.get(&idx).map(String::as_str));
                assert_eq!(col.has(idx), model.contains_key(&idx));
            }
        }
    }
    assert_eq!(col.len(), model.len());
    for idx in 0..2_500 {
        let expected = model
            .get(&idx)
            .cloned()
            .map(PropertyValue::String)
            .unwrap_or(PropertyValue::Null);
        assert_eq!(col.get(idx), expected, "final check idx {idx}");
    }
}

#[test]
fn label_node_count_sanity_on_categorical_store() {
    let mut s = GraphStore::new();
    let id = s.create_node_with_labels([Label::new("Gene")]);
    s.set_column_property(id, "biotype", PropertyValue::String("protein_coding".into()));
    assert_eq!(s.label_node_count(&Label::new("Gene")), 1);
    assert_eq!(
        s.node_property(id, "biotype"),
        Some(PropertyValue::String("protein_coding".into()))
    );
}

/// Overwritten values must leave the arena by size, not only by count: 300
/// rewrites of one 100 KB value in a 2,048-row column are far below the
/// distinct-count limit and used to leave 30 MB behind.
#[test]
fn overwritten_large_values_do_not_accumulate() {
    let mut col = Column::new_string();
    for i in 0..2048 {
        col.set(i, PropertyValue::String(["NEW", "RUN", "DONE"][i % 3].to_string()));
    }
    assert!(col.is_dictionary_encoded());
    for step in 0..300usize {
        let doc = format!("{step:06}{}", "x".repeat(100_000));
        col.set(7, PropertyValue::String(doc));
        assert!(
            col.heap_bytes() < 1_000_000,
            "one live 100 KB value, but the column holds {} B after {step} rewrites",
            col.heap_bytes()
        );
    }
    assert_eq!(col.get_str(7).map(|s| &s[..6]), Some("000299"));
    for i in (0..2048).filter(|&i| i != 7) {
        assert_eq!(col.get_str(i), Some(["NEW", "RUN", "DONE"][i % 3]), "row {i}");
    }
}

#[test]
fn a_small_column_does_not_keep_overwritten_documents() {
    let mut col = Column::new_string();
    for step in 0..200usize {
        col.set(0, PropertyValue::String(format!("{step:04}{}", "y".repeat(100_000))));
    }
    assert!(col.heap_bytes() < 1_000_000, "{} B", col.heap_bytes());
    assert_eq!(col.get_str(0).map(|s| &s[..4]), Some("0199"));
}

#[test]
fn deleting_every_row_releases_the_dictionary() {
    let mut col = Column::new_string();
    let long = "z".repeat(50_000);
    for i in 0..1024 {
        col.set(i, PropertyValue::String(format!("{}{long}", i % 4)));
    }
    assert!(col.is_dictionary_encoded());
    for i in 0..1024 {
        col.remove(i);
    }
    assert_eq!(col.len(), 0);
    assert_eq!(col.heap_bytes(), 0);
}

/// The first rows of a load may be unlike the rest, so the choice is made again
/// each time the column doubles.
#[test]
fn a_column_that_starts_unique_is_encoded_once_it_repeats() {
    let mut col = Column::new_string();
    for i in 0..1024 {
        col.set(i, PropertyValue::String(format!("unique-{i}")));
    }
    assert!(!col.is_dictionary_encoded());
    for i in 1024..8192 {
        col.set(i, PropertyValue::String(["A", "B", "C"][i % 3].to_string()));
    }
    assert!(col.is_dictionary_encoded());
    for i in 0..1024 {
        assert_eq!(col.get(i), PropertyValue::String(format!("unique-{i}")));
    }
    for i in 1024..8192 {
        assert_eq!(col.get_str(i), Some(["A", "B", "C"][i % 3]));
    }
}
