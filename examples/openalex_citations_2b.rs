//! OpenAlex-Citations-2B Large-Scale Benchmark Runner (`OA2B-01` .. `OA2B-12`, #2525).
//!
//! Loads the binary shards produced by `scripts/openalex/stage_citations_2b.py`
//! (`taxonomy.json`, `shard_XXXX.nodes.bin`, `shard_XXXX.edges.bin`) into
//! Samyama Graph using `mimalloc`, `create_node_stub`, `set_column_property`,
//! `reserve_edges`, `create_edge_stub_fast`, segmented `compact_adjacency`, and
//! parallel `finish_bulk_load`.
//!
//! Builds the `HierarchyIndex` (`nested-set` + Fenwick) over the 4,798-node
//! OpenAlex taxonomy (`Domain -> Field -> Subfield -> Topic`) and executes
//! the 12-query `OpenAlex-Citations-2B` benchmark suite at >2 Billion edges.
//!
//! Pass `--synthetic` to synthesize an in-memory OpenAlex-shaped fixture and
//! execute all 12 queries without external shard files. When invoked with no
//! `--synthetic` flag and no shards at `--data-dir`, prints `SKIP:` and exits 0
//! cleanly for `scripts/verify-sweep.sh`.

#[global_allocator]
static GLOBAL: samyama::allocator::Shipped = samyama::allocator::SHIPPED;

use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::PathBuf;
use std::time::Instant;

use rustc_hash::FxHashMap;
use serde_json::json;

use samyama::graph::{EdgeType, GraphStore, NodeId, PropertyValue};
use samyama::index::hierarchy::{HierarchySpec, RollupOp};
use samyama::query::QueryEngine;

fn read_proc_rss_gb() -> (f64, f64) {
    let mut vm_rss_kb = 0u64;
    let mut vm_hwm_kb = 0u64;
    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                vm_rss_kb = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                vm_hwm_kb = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
            }
        }
    }
    (
        vm_rss_kb as f64 / (1024.0 * 1024.0),
        vm_hwm_kb as f64 / (1024.0 * 1024.0),
    )
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn populate_synthetic(store: &mut GraphStore) -> (usize, usize, usize, usize, usize) {
    let isa_type_id = store.intern_edge_type(&EdgeType::new("IS_A"));
    let has_topic_type_id = store.intern_edge_type(&EdgeType::new("HAS_TOPIC"));
    let cites_type_id = store.intern_edge_type(&EdgeType::new("CITES"));
    store.reserve_edges(2_048);

    let taxa_specs = [
        ("D3", "Physical Sciences", 0i64, 5000i64),
        ("F17", "Computer Science", 1, 2000),
        ("F26", "Mathematics", 1, 1500),
        ("SF1702", "Artificial Intelligence", 2, 1200),
        ("SF2601", "Algebra", 2, 800),
        ("T10001", "Graph Databases", 3, 400),
        ("T10028", "Foundation Models", 3, 800),
        ("T26001", "Group Theory", 3, 800),
    ];
    let mut by_code: FxHashMap<&str, NodeId> = FxHashMap::default();
    for (code, name, level, wc) in taxa_specs {
        let nid = store.create_node_stub("Taxon");
        store.set_column_property(nid, "code", PropertyValue::String(code.into()));
        store.set_column_property(nid, "name", PropertyValue::String(name.into()));
        store.set_column_property(nid, "level", PropertyValue::Integer(level));
        store.set_column_property(nid, "works_count", PropertyValue::Integer(wc));
        store.set_column_property(nid, "cited_by_count", PropertyValue::Integer(wc * 3));
        by_code.insert(code, nid);
    }

    let isa_pairs = [
        ("F17", "D3"),
        ("F26", "D3"),
        ("SF1702", "F17"),
        ("SF2601", "F26"),
        ("T10001", "SF1702"),
        ("T10028", "SF1702"),
        ("T26001", "SF2601"),
    ];
    for (child, parent) in isa_pairs {
        store.create_edge_stub_fast(by_code[child], by_code[parent], isa_type_id);
    }

    let leaf_topics = [by_code["T10001"], by_code["T10028"], by_code["T26001"]];
    let mut works = Vec::with_capacity(200);
    for i in 0..200usize {
        let w = store.create_node_stub("Work");
        store.set_column_property(w, "year", PropertyValue::Integer(2015 + (i % 10) as i64));
        store.create_edge_stub_fast(w, leaf_topics[i % leaf_topics.len()], has_topic_type_id);
        works.push(w);
    }
    let mut n_cites = 0usize;
    for i in 0..works.len() {
        let a = works[i];
        let b = works[(i + 1) % works.len()];
        let c = works[(i * 5 + 3) % works.len()];
        store.create_edge_stub_fast(a, b, cites_type_id);
        n_cites += 1;
        if a != c {
            store.create_edge_stub_fast(a, c, cites_type_id);
            n_cites += 1;
        }
    }
    (taxa_specs.len(), works.len(), isa_pairs.len(), works.len(), n_cites)
}

fn main() {
    let mut data_dir = PathBuf::from("/mnt/oa2b");
    let mut out_json: Option<PathBuf> = None;
    let mut max_edges: usize = 2_100_000_000;
    let mut compact_every: usize = 450_000_000;
    let mut reps: usize = 5;
    let mut synthetic = false;

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--data-dir" => data_dir = PathBuf::from(args.next().expect("--data-dir value")),
            "--out-json" => out_json = Some(PathBuf::from(args.next().expect("--out-json value"))),
            "--max-edges" => max_edges = args.next().unwrap().parse().unwrap(),
            "--compact-every" => compact_every = args.next().unwrap().parse().unwrap(),
            "--reps" => reps = args.next().unwrap().parse().unwrap(),
            "--synthetic" => synthetic = true,
            other => panic!("unknown arg: {other}"),
        }
    }

    let tax_path = data_dir.join("taxonomy.json");
    if !synthetic && !tax_path.exists() {
        println!(
            "SKIP: OpenAlex-Citations-2B shards not found at {} (pass --data-dir <dir> or --synthetic)",
            data_dir.display()
        );
        return;
    }

    let t_start = Instant::now();
    let mut store = GraphStore::new();
    let mut total_edges: usize = 0;
    let mut n_taxon = 0usize;
    let mut n_works = 0usize;
    let mut n_isa_edges = 0usize;
    let mut n_topic_edges = 0usize;
    let mut n_cites_edges = 0usize;

    if synthetic {
        let (nt, nw, ni, nh, nc) = populate_synthetic(&mut store);
        n_taxon = nt;
        n_works = nw;
        n_isa_edges = ni;
        n_topic_edges = nh;
        n_cites_edges = nc;
        total_edges = ni + nh + nc;
    } else {
        let mut buffered_since_compact: usize = 0;

        // 1. Load Taxonomy (`taxonomy.json`)
        let tax_val: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&tax_path).expect("read taxonomy.json"))
                .expect("parse taxonomy.json");

        let mut taxon_by_code: FxHashMap<String, NodeId> = FxHashMap::default();
        let mut topic_by_u16: Vec<Option<NodeId>> = vec![None; 65536];

        for item in tax_val["nodes"].as_array().expect("taxonomy nodes") {
            let code = item["code"].as_str().unwrap().to_string();
            let num = item["num"].as_u64().unwrap() as usize;
            let name = item["name"].as_str().unwrap().to_string();
            let level = item["level"].as_i64().unwrap();
            let works_count = item["works_count"].as_i64().unwrap();
            let cited_by_count = item["cited_by_count"].as_i64().unwrap();

            let nid = store.create_node_stub("Taxon");
            store.set_column_property(nid, "code", PropertyValue::String(code.clone()));
            store.set_column_property(nid, "name", PropertyValue::String(name));
            store.set_column_property(nid, "level", PropertyValue::Integer(level));
            store.set_column_property(nid, "works_count", PropertyValue::Integer(works_count));
            store.set_column_property(
                nid,
                "cited_by_count",
                PropertyValue::Integer(cited_by_count),
            );

            if level == 3 && num < 65536 {
                topic_by_u16[num] = Some(nid);
            }
            taxon_by_code.insert(code, nid);
            n_taxon += 1;
        }

        let isa_type_id = store.intern_edge_type(&EdgeType::new("IS_A"));
        let has_topic_type_id = store.intern_edge_type(&EdgeType::new("HAS_TOPIC"));
        let cites_type_id = store.intern_edge_type(&EdgeType::new("CITES"));
        store.reserve_edges(max_edges + 1024);

        for pair in tax_val["edges"].as_array().expect("taxonomy edges") {
            let child = pair[0].as_str().unwrap();
            let parent = pair[1].as_str().unwrap();
            if let (Some(&cn), Some(&pn)) = (taxon_by_code.get(child), taxon_by_code.get(parent)) {
                store.create_edge_stub_fast(cn, pn, isa_type_id);
                total_edges += 1;
                n_isa_edges += 1;
            }
        }
        eprintln!(
            "[phase 1] Loaded {} Taxon nodes and {} IS_A edges in {:.2}s",
            n_taxon,
            n_isa_edges,
            t_start.elapsed().as_secs_f64()
        );

        let mut node_shards: Vec<PathBuf> = fs::read_dir(&data_dir)
            .expect("read data_dir")
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|s| s.ends_with(".nodes.bin"))
            })
            .collect();
        node_shards.sort();

        let mut edge_shards: Vec<PathBuf> = fs::read_dir(&data_dir)
            .expect("read data_dir")
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|s| s.ends_with(".edges.bin"))
            })
            .collect();
        edge_shards.sort();

        // 2. Load Work nodes + HAS_TOPIC edges from `.nodes.bin`
        let t_nodes = Instant::now();
        let mut work_map: FxHashMap<u64, NodeId> =
            FxHashMap::with_capacity_and_hasher(180_000_000, Default::default());
        let mut buf = [0u8; 16 * 8192];

        for (s_idx, shard_path) in node_shards.iter().enumerate() {
            let mut rdr =
                BufReader::with_capacity(4 * 1024 * 1024, File::open(shard_path).unwrap());
            loop {
                let mut read_bytes = 0usize;
                while read_bytes < buf.len() {
                    match rdr.read(&mut buf[read_bytes..]) {
                        Ok(0) => break,
                        Ok(n) => read_bytes += n,
                        Err(e) => panic!("read error: {e}"),
                    }
                }
                if read_bytes == 0 {
                    break;
                }
                let recs = read_bytes / 16;
                for i in 0..recs {
                    let off = i * 16;
                    let w_id = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
                    let year = u16::from_le_bytes(buf[off + 8..off + 10].try_into().unwrap());
                    let topic_u16 =
                        u16::from_le_bytes(buf[off + 10..off + 12].try_into().unwrap());
                    let _cited_by =
                        u32::from_le_bytes(buf[off + 12..off + 16].try_into().unwrap());

                    if work_map.contains_key(&w_id) {
                        continue;
                    }
                    let nid = store.create_node_stub("Work");
                    work_map.insert(w_id, nid);
                    n_works += 1;

                    store.set_column_property(nid, "year", PropertyValue::Integer(year as i64));
                    if topic_u16 > 0 {
                        if let Some(tid) = topic_by_u16[topic_u16 as usize] {
                            store.create_edge_stub_fast(nid, tid, has_topic_type_id);
                            total_edges += 1;
                            n_topic_edges += 1;
                            buffered_since_compact += 1;
                        }
                    }
                }
            }
            if (s_idx + 1) % 100 == 0 || s_idx + 1 == node_shards.len() {
                let (rss, hwm) = read_proc_rss_gb();
                eprintln!(
                    "[phase 2] {}/{} node shards | Works={} | HAS_TOPIC={} | {:.1}s | RSS={:.1} GiB (HWM={:.1} GiB)",
                    s_idx + 1,
                    node_shards.len(),
                    n_works,
                    n_topic_edges,
                    t_nodes.elapsed().as_secs_f64(),
                    rss,
                    hwm
                );
            }
        }

        if buffered_since_compact >= compact_every {
            let tc = Instant::now();
            store.compact_adjacency();
            eprintln!(
                "[compact] Compacted {} HAS_TOPIC edges in {:.2}s",
                buffered_since_compact,
                tc.elapsed().as_secs_f64()
            );
            buffered_since_compact = 0;
        }

        // 3. Load CITES edges from `.edges.bin`
        let t_edges = Instant::now();
        let mut last_src_w: u64 = u64::MAX;
        let mut last_sn: NodeId = NodeId::new(0);
        'outer: for (s_idx, shard_path) in edge_shards.iter().enumerate() {
            let mut rdr =
                BufReader::with_capacity(4 * 1024 * 1024, File::open(shard_path).unwrap());
            loop {
                let mut read_bytes = 0usize;
                while read_bytes < buf.len() {
                    match rdr.read(&mut buf[read_bytes..]) {
                        Ok(0) => break,
                        Ok(n) => read_bytes += n,
                        Err(e) => panic!("read error: {e}"),
                    }
                }
                if read_bytes == 0 {
                    break;
                }
                let recs = read_bytes / 16;
                for i in 0..recs {
                    let off = i * 16;
                    let src_w = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
                    let dst_w = u64::from_le_bytes(buf[off + 8..off + 16].try_into().unwrap());
                    if src_w == 0 || dst_w == 0 || src_w == dst_w {
                        continue;
                    }
                    let sn = if src_w == last_src_w {
                        last_sn
                    } else {
                        let n = match work_map.get(&src_w) {
                            Some(&n) => n,
                            None => {
                                let n = store.create_node_stub("Work");
                                work_map.insert(src_w, n);
                                n_works += 1;
                                n
                            }
                        };
                        last_src_w = src_w;
                        last_sn = n;
                        n
                    };
                    let dn = match work_map.get(&dst_w) {
                        Some(&n) => n,
                        None => {
                            let n = store.create_node_stub("Work");
                            work_map.insert(dst_w, n);
                            n_works += 1;
                            n
                        }
                    };
                    store.create_edge_stub_fast(sn, dn, cites_type_id);
                    total_edges += 1;
                    n_cites_edges += 1;
                    buffered_since_compact += 1;

                    if buffered_since_compact >= compact_every {
                        let tc = Instant::now();
                        store.compact_adjacency();
                        let (rss, hwm) = read_proc_rss_gb();
                        eprintln!(
                            "[compact] Compacted segment ({} edges buffered) in {:.2}s | total_edges={} | RSS={:.1} GiB (HWM={:.1} GiB)",
                            buffered_since_compact,
                            tc.elapsed().as_secs_f64(),
                            total_edges,
                            rss,
                            hwm
                        );
                        buffered_since_compact = 0;
                    }

                    if total_edges >= max_edges {
                        break 'outer;
                    }
                }
            }
            if (s_idx + 1) % 100 == 0 || s_idx + 1 == edge_shards.len() {
                let (rss, hwm) = read_proc_rss_gb();
                eprintln!(
                    "[phase 3] {}/{} edge shards | Works={} | CITES={} | total_edges={} | {:.1}s | RSS={:.1} GiB (HWM={:.1} GiB)",
                    s_idx + 1,
                    edge_shards.len(),
                    n_works,
                    n_cites_edges,
                    total_edges,
                    t_edges.elapsed().as_secs_f64(),
                    rss,
                    hwm
                );
            }
        }
        drop(work_map);
    }

    let t_fin = Instant::now();
    eprintln!(
        "[finish] Running finish_bulk_load() on {} nodes and {} edges...",
        store.node_count(),
        total_edges
    );
    store.finish_bulk_load();
    store.shrink_to_fit();
    let finish_sec = t_fin.elapsed().as_secs_f64();
    let load_sec = t_start.elapsed().as_secs_f64();
    let (rss_after_load, hwm_after_load) = read_proc_rss_gb();
    let bytes_per_edge =
        (hwm_after_load * 1024.0 * 1024.0 * 1024.0) / (total_edges.max(1) as f64);

    eprintln!(
        "[done load] nodes={} (Taxon={}, Work={}), edges={} (IS_A={}, HAS_TOPIC={}, CITES={}) | load={:.1}s (finish={:.1}s) | RSS={:.2} GiB | Peak HWM={:.2} GiB ({:.1} B/edge)",
        store.node_count(),
        n_taxon,
        n_works,
        total_edges,
        n_isa_edges,
        n_topic_edges,
        n_cites_edges,
        load_sec,
        finish_sec,
        rss_after_load,
        hwm_after_load,
        bytes_per_edge
    );

    // 4. Create Taxon property index + HierarchyIndex (nested-set + Fenwick)
    let engine = QueryEngine::new();
    engine
        .execute_mut("CREATE INDEX ON :Taxon(code)", &mut store, "default")
        .unwrap();
    engine
        .execute_mut("CREATE INDEX ON :Taxon(level)", &mut store, "default")
        .unwrap();

    let th = Instant::now();
    let mgr = std::sync::Arc::clone(&store.hierarchy_index);
    let info = mgr
        .create(
            &store,
            HierarchySpec::new("openalex_taxon", vec![EdgeType::new("IS_A")])
                .with_measure(None, "works_count", vec![RollupOp::Sum, RollupOp::Count]),
        )
        .expect("openalex_taxon hierarchy");
    let h_ms = th.elapsed().as_secs_f64() * 1000.0;
    eprintln!(
        "[hierarchy] {} — {} nodes, {:.2} B/node, build {:.2} ms",
        info.encoding.unwrap_or("declined"),
        info.nodes,
        info.structural_bytes as f64 / info.nodes.max(1) as f64,
        h_ms
    );

    // 5. Execute 12-Query OpenAlex-Citations-2B Benchmark Suite
    let queries: Vec<(&str, &str, &str)> = vec![
        (
            "OA2B-01",
            "Taxon Subtree Count (D3 Physical Sciences)",
            "MATCH (t:Taxon {code: \"D3\"}) RETURN hierarchy_rollup(t, \"count\") AS n",
        ),
        (
            "OA2B-02",
            "Taxon Subtree Count (F17 Computer Science)",
            "MATCH (t:Taxon {code: \"F17\"}) RETURN hierarchy_rollup(t, \"count\") AS n",
        ),
        (
            "OA2B-03",
            "Taxon Global Works Roll-Up (D3 Physical Sciences)",
            "MATCH (t:Taxon {code: \"D3\"}) RETURN hierarchy_rollup(t, \"sum\") AS v",
        ),
        (
            "OA2B-04",
            "Taxon Global Works Roll-Up (F17 Computer Science)",
            "MATCH (t:Taxon {code: \"F17\"}) RETURN hierarchy_rollup(t, \"sum\") AS v",
        ),
        (
            "OA2B-05",
            "Taxon Global Works Roll-Up (SF1702 AI Subfield)",
            "MATCH (t:Taxon {code: \"SF1702\"}) RETURN hierarchy_rollup(t, \"sum\") AS v",
        ),
        (
            "OA2B-06",
            "Taxon Ancestor Walk (T10001 -> Root Domain)",
            "MATCH (t:Taxon {code: \"T10001\"})-[:IS_A*1..4]->(a:Taxon) RETURN a.code AS code, a.name AS name",
        ),
        (
            "OA2B-07",
            "Corpus Works in AI Subfield Subtree (SF1702)",
            "MATCH (r:Taxon {code: \"SF1702\"})<-[:IS_A*0..1]-(t:Taxon)<-[:HAS_TOPIC]-(w:Work) RETURN count(w) AS n",
        ),
        (
            "OA2B-08",
            "Corpus Works in Computer Science Subtree (F17)",
            "MATCH (r:Taxon {code: \"F17\"})<-[:IS_A*0..2]-(t:Taxon)<-[:HAS_TOPIC]-(w:Work) RETURN count(w) AS n",
        ),
        (
            "OA2B-09",
            "Corpus Works in Mathematics Subtree (F26)",
            "MATCH (r:Taxon {code: \"F26\"})<-[:IS_A*0..2]-(t:Taxon)<-[:HAS_TOPIC]-(w:Work) RETURN count(w) AS n",
        ),
        (
            "OA2B-10",
            "Top-10 Topics by Assigned Corpus Works",
            "MATCH (w:Work)-[:HAS_TOPIC]->(t:Taxon) RETURN t.code AS code, count(w) AS c ORDER BY c DESC LIMIT 10",
        ),
        (
            "OA2B-11",
            "Direct Citing Works of Top AI Topic (T10028)",
            "MATCH (t:Taxon {code: \"T10028\"})<-[:HAS_TOPIC]-(w:Work) RETURN count(w) AS n",
        ),
        (
            "OA2B-12",
            "2-Hop Citation Expansion from Topic T10028 Sample",
            "MATCH (t:Taxon {code: \"T10028\"})<-[:HAS_TOPIC]-(w1:Work)-[:CITES]->(w2:Work) RETURN count(w2) AS n",
        ),
    ];

    let mut q_results = Vec::new();
    eprintln!(
        "\n{:<10} {:<50} {:>12}  {}",
        "Query", "Description", "Median (ms)", "First Row"
    );
    eprintln!("{}", "-".repeat(100));

    for (qid, desc, cypher) in &queries {
        let _ = engine.execute(cypher, &store);
        let mut times = Vec::with_capacity(reps);
        let mut rows = 0usize;
        let mut first_val = String::new();
        for _ in 0..reps {
            let tq = Instant::now();
            match engine.execute(cypher, &store) {
                Ok(res) => {
                    times.push(tq.elapsed().as_secs_f64() * 1000.0);
                    rows = res.records.len();
                    if let Some(rec) = res.records.first() {
                        first_val = res
                            .columns
                            .iter()
                            .filter_map(|c| rec.get(c).map(|v| format!("{v:?}")))
                            .collect::<Vec<_>>()
                            .join(", ");
                    }
                }
                Err(e) => {
                    eprintln!("  [ERR] {qid}: {e}");
                    times.push(-1.0);
                    break;
                }
            }
        }
        let med = median(&mut times);
        eprintln!("{:<10} {:<50} {:>9.3} ms  {} (rows={})", qid, desc, med, first_val, rows);
        q_results.push(json!({
            "id": qid,
            "description": desc,
            "cypher": cypher,
            "median_ms": (med * 1000.0).round() / 1000.0,
            "rows": rows,
            "first_row": first_val,
        }));
    }

    let (rss_final, hwm_final) = read_proc_rss_gb();
    let out = json!({
        "suite": "OpenAlex-Citations-2B",
        "engine": "samyama-graph",
        "synthetic": synthetic,
        "allocator": samyama::allocator::NAME,
        "nodes": store.node_count(),
        "taxon_nodes": n_taxon,
        "work_nodes": n_works,
        "edges": total_edges,
        "is_a_edges": n_isa_edges,
        "has_topic_edges": n_topic_edges,
        "cites_edges": n_cites_edges,
        "load_seconds": (load_sec * 100.0).round() / 100.0,
        "finish_bulk_load_seconds": (finish_sec * 100.0).round() / 100.0,
        "rss_gib": (rss_final * 100.0).round() / 100.0,
        "peak_hwm_gib": (hwm_final * 100.0).round() / 100.0,
        "bytes_per_edge": (bytes_per_edge * 10.0).round() / 10.0,
        "hierarchy_encoding": info.encoding.unwrap_or("declined"),
        "hierarchy_build_ms": (h_ms * 100.0).round() / 100.0,
        "queries": q_results,
    });

    if let Some(out_path) = out_json.or_else(|| (!synthetic).then(|| PathBuf::from("openalex-citations-2b-results.json"))) {
        if let Some(parent) = out_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let _ = fs::create_dir_all(parent);
        }
        fs::write(&out_path, serde_json::to_string_pretty(&out).unwrap()).unwrap();
        eprintln!("[wrote] {}", out_path.display());
    }
}
