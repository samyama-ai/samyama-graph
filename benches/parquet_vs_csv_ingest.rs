//! `LOAD PARQUET` against `LOAD CSV` on the same rows (#2101).
//!
//! The issue asks for Parquet ingest measured against the equivalent CSV.
//! Two shapes: plain columns (an id, a name, a score), and the same with a
//! 64-d embedding. In CSV an embedding is text: the query has to split and
//! convert it (`[x IN split(row.emb, ';') | toFloat(x)]`), and what arrives is
//! an array of floats, not a vector. From Parquet it arrives as a `Vector`.
//! Then edges: the same `KNOWS` file read both ways, matched by an indexed id.
//! Last, the whole graph: one `db.lakehouse.project` mapping (part 2) against
//! the equivalent `LOAD CSV` statements. Rows/s there counts nodes + edges.
//!
//! `cargo bench --bench parquet_vs_csv_ingest -- [--rows 100000]`
//!
//! Release only, quiet host, calibration line first (#529).

use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, FixedSizeListArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{Field, Float32Type, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use samyama::graph::GraphStore;
use samyama::query::csv_source::set_import_root;
use samyama::query::QueryEngine;

#[path = "common/bench_setup.rs"]
mod bench_setup;

const DIMS: usize = 64;

fn emb(i: usize) -> Vec<f32> {
    (0..DIMS).map(|d| ((i * 31 + d * 7) % 101) as f32 / 101.0).collect()
}

fn write_parquet(path: &std::path::Path, batch: &RecordBatch) {
    let mut w = ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

fn files(dir: &std::path::Path, rows: usize) {
    let ids: Vec<i64> = (0..rows as i64).collect();
    let names: Vec<String> = (0..rows).map(|i| format!("person {i}")).collect();
    let scores: Vec<f64> = (0..rows).map(|i| (i % 1000) as f64 / 10.0).collect();
    let fixed = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..rows).map(|i| Some(emb(i).into_iter().map(Some).collect::<Vec<_>>())),
        DIMS as i32,
    );
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(ids.clone()))),
        ("name", Arc::new(StringArray::from(names.clone()))),
        ("score", Arc::new(Float64Array::from(scores.clone()))),
        ("emb", Arc::new(fixed)),
    ];
    let schema = Schema::new(cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), false)).collect::<Vec<_>>());
    write_parquet(&dir.join("people.parquet"), &RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|(_, a)| a).collect()).unwrap());

    let mut csv = std::io::BufWriter::new(std::fs::File::create(dir.join("people.csv")).unwrap());
    writeln!(csv, "id,name,score,emb").unwrap();
    for i in 0..rows {
        let e: Vec<String> = emb(i).iter().map(|x| x.to_string()).collect();
        writeln!(csv, "{},{},{},{}", ids[i], names[i], scores[i], e.join(";")).unwrap();
    }
    drop(csv);

    // Three edges per person.
    let (src, dst): (Vec<i64>, Vec<i64>) = (0..rows as i64)
        .flat_map(|i| (1..=3).map(move |k| (i, (i * 7 + k) % rows as i64)))
        .unzip();
    let schema = Schema::new(vec![Field::new("src", arrow::datatypes::DataType::Int64, false), Field::new("dst", arrow::datatypes::DataType::Int64, false)]);
    write_parquet(
        &dir.join("knows.parquet"),
        &RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(src.clone())), Arc::new(Int64Array::from(dst.clone()))]).unwrap(),
    );
    let mut csv = std::io::BufWriter::new(std::fs::File::create(dir.join("knows.csv")).unwrap());
    writeln!(csv, "src,dst").unwrap();
    for (s, d) in src.iter().zip(&dst) {
        writeln!(csv, "{s},{d}").unwrap();
    }
}

fn time(engine: &QueryEngine, store: &mut GraphStore, q: &str) -> f64 {
    let t = Instant::now();
    engine.execute_mut(q, store, "default").unwrap_or_else(|e| panic!("{q}: {e}"));
    t.elapsed().as_secs_f64()
}

fn main() {
    bench_setup::init();
    let args: Vec<String> = std::env::args().collect();
    let rows: usize = args
        .iter()
        .position(|a| a == "--rows")
        .and_then(|i| args.get(i + 1))
        .map_or(100_000, |v| v.parse().expect("--rows takes a number"));
    let calibration = bench_setup::report_calibration();
    let dir = tempfile::tempdir().unwrap();
    files(dir.path(), rows);
    set_import_root(Some(dir.path())).unwrap();
    let engine = QueryEngine::new();

    let shapes = [
        (
            "nodes, 3 plain columns",
            "LOAD PARQUET FROM 'people.parquet' AS row CREATE (:P {id: row.id, name: row.name, score: row.score})",
            "LOAD CSV WITH HEADERS FROM 'people.csv' AS row CREATE (:P {id: toInteger(row.id), name: row.name, score: toFloat(row.score)})",
        ),
        (
            "nodes + 64-d embedding",
            "LOAD PARQUET FROM 'people.parquet' AS row CREATE (:P {id: row.id, name: row.name, score: row.score, emb: row.emb})",
            "LOAD CSV WITH HEADERS FROM 'people.csv' AS row CREATE (:P {id: toInteger(row.id), name: row.name, score: toFloat(row.score), emb: [x IN split(row.emb, ';') | toFloat(x)]})",
        ),
    ];
    println!("\n{rows} rows\n\n| ingest | Parquet s | CSV s | Parquet rows/s | CSV rows/s | Parquet / CSV |\n|---|---:|---:|---:|---:|---:|");
    for (what, pq, csv) in shapes {
        let p = time(&engine, &mut GraphStore::new(), pq);
        let c = time(&engine, &mut GraphStore::new(), csv);
        println!("| {what} | {p:.2} | {c:.2} | {:.0} | {:.0} | {:.2}x faster |", rows as f64 / p, rows as f64 / c, c / p);
    }

    // Edges: each store gets the same nodes first (untimed), then the edges.
    let edges = rows * 3;
    let mut timed = Vec::new();
    for q in [
        // `WITH row` before the MATCH: without it the planner scans every
        // pair of nodes per row instead of looking each end up by its index,
        // for LOAD CSV and LOAD PARQUET alike (a planner issue of its own).
        "LOAD PARQUET FROM 'knows.parquet' AS row WITH row MATCH (a:P {id: row.src}), (b:P {id: row.dst}) CREATE (a)-[:KNOWS]->(b)",
        "LOAD CSV WITH HEADERS FROM 'knows.csv' AS row WITH row MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) CREATE (a)-[:KNOWS]->(b)",
    ] {
        let mut store = GraphStore::new();
        time(&engine, &mut store, "LOAD PARQUET FROM 'people.parquet' AS row CREATE (:P {id: row.id})");
        time(&engine, &mut store, "CREATE INDEX ON :P(id)");
        timed.push(time(&engine, &mut store, q));
        assert_eq!(store.edge_count(), edges, "{q}");
    }
    let (p, c) = (timed[0], timed[1]);
    println!("| {edges} edges by indexed id | {p:.2} | {c:.2} | {:.0} | {:.0} | {:.2}x faster |", edges as f64 / p, edges as f64 / c, c / p);

    // The whole graph at once (#2101 part 2): one projection mapping
    // against the equivalent LOAD CSV statements (nodes, an index, edges).
    let mapping = samyama::lakehouse::Mapping::parse(
        "nodes:\n  - {file: people.parquet, label: P, id: id, properties: [id, name, score]}\n\
         edges:\n  - {file: knows.parquet, type: KNOWS, source: {label: P, column: src}, target: {label: P, column: dst}}\n",
    )
    .unwrap();
    let mut store = GraphStore::new();
    let t = Instant::now();
    let done = samyama::lakehouse::project(&mut store, "default", &mapping, &samyama::lakehouse::beside(dir.path())).unwrap();
    let p = t.elapsed().as_secs_f64();
    assert_eq!((done.nodes_projected, done.edges_projected), (rows, edges));
    let mut store = GraphStore::new();
    let c = time(&engine, &mut store, "LOAD CSV WITH HEADERS FROM 'people.csv' AS row CREATE (:P {id: toInteger(row.id), name: row.name, score: toFloat(row.score)})")
        + time(&engine, &mut store, "CREATE INDEX ON :P(id)")
        + time(
            &engine,
            &mut store,
            "LOAD CSV WITH HEADERS FROM 'knows.csv' AS row WITH row MATCH (a:P {id: toInteger(row.src)}), (b:P {id: toInteger(row.dst)}) CREATE (a)-[:KNOWS]->(b)",
        );
    assert_eq!(store.edge_count(), edges);
    let total = rows + edges;
    println!(
        "| projection: {rows} nodes + {edges} edges, one mapping | {p:.2} | {c:.2} | {:.0} | {:.0} | {:.2}x faster |",
        total as f64 / p,
        total as f64 / c,
        c / p
    );

    set_import_root(None).unwrap();
    bench_setup::report_drift(calibration);
}
