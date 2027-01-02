//! Table-to-graph projection from Parquet (#2101 part 2): one mapping, many
//! files, nodes and relationships, all or nothing -- from the library, from
//! `CALL db.lakehouse.project`, and from `samyama import parquet`.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, FixedSizeListArray, Int64Array, StringArray};
use arrow::datatypes::{Field, Float32Type, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::lakehouse::{beside, project, Mapping};
use samyama::query::csv_source::set_import_root;
use samyama::query::QueryEngine;

fn write(path: &Path, cols: Vec<(&str, ArrayRef)>) {
    let schema = Schema::new(cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect::<Vec<_>>());
    let batch = RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    let mut w = ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// people (3, with an embedding), cities (2), lives_in and knows edges.
fn tables(dir: &Path) {
    let emb = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        vec![Some(vec![Some(1.0), Some(0.0)]), Some(vec![Some(0.0), Some(1.0)]), Some(vec![Some(0.7), Some(0.7)])],
        2,
    );
    write(
        &dir.join("people.parquet"),
        vec![
            ("person_id", Arc::new(Int64Array::from(vec![1, 2, 3]))),
            ("name", Arc::new(StringArray::from(vec!["Asha", "Ravi", "Meera"]))),
            ("secret", Arc::new(StringArray::from(vec!["x", "y", "z"]))),
            ("emb", Arc::new(emb)),
        ],
    );
    write(
        &dir.join("cities.parquet"),
        vec![("code", Arc::new(StringArray::from(vec!["HYD", "BLR"]))), ("name", Arc::new(StringArray::from(vec!["Hyderabad", "Bengaluru"])))],
    );
    write(
        &dir.join("lives_in.parquet"),
        vec![
            ("person", Arc::new(Int64Array::from(vec![1, 2, 3]))),
            ("city", Arc::new(StringArray::from(vec!["HYD", "BLR", "HYD"]))),
            ("since", Arc::new(Int64Array::from(vec![2019, 2021, 2015]))),
        ],
    );
    write(
        &dir.join("knows.parquet"),
        vec![("src", Arc::new(Int64Array::from(vec![1, 2, 3]))), ("dst", Arc::new(Int64Array::from(vec![2, 3, 99])))],
    );
}

const YAML: &str = r#"
nodes:
  - file: people.parquet
    label: Person
    id: person_id
    properties: [person_id, name, emb]
    rename: {person_id: id}
  - file: cities.parquet
    label: City
    id: code
edges:
  - file: lives_in.parquet
    type: LIVES_IN
    source: {label: Person, column: person}
    target: {label: City, column: code_of_city}
"#;

fn mapping() -> Mapping {
    // lives_in names its city column `city`.
    Mapping::parse(&YAML.replace("code_of_city", "city")).unwrap()
}

fn count(store: &GraphStore, q: &str) -> i64 {
    let b = QueryEngine::new().execute(q, store).unwrap_or_else(|e| panic!("{q}: {e}"));
    samyama::snapshot::results::rows_json(&b)[0]["c"].as_i64().unwrap()
}

#[test]
fn a_mapping_projects_nodes_and_relationships_with_their_types() {
    let dir = tempfile::tempdir().unwrap();
    tables(dir.path());
    let mut g = GraphStore::new();
    let done = project(&mut g, "default", &mapping(), &beside(dir.path())).unwrap();
    assert_eq!((done.nodes_projected, done.edges_projected, done.edges_skipped, done.files), (5, 3, 0, 3));

    assert_eq!(count(&g, "MATCH (p:Person) RETURN count(p) AS c"), 3);
    assert_eq!(count(&g, "MATCH (:Person)-[r:LIVES_IN]->(:City {code: 'HYD'}) RETURN count(r) AS c"), 2);
    assert_eq!(count(&g, "MATCH (:Person {name: 'Ravi'})-[r:LIVES_IN {since: 2021}]->(:City {name: 'Bengaluru'}) RETURN count(r) AS c"), 1);

    let asha = g.get_nodes_by_label(&Label::new("Person")).into_iter().find(|n| g.node_property(n.id, "name") == Some(PropertyValue::String("Asha".into()))).unwrap();
    assert_eq!(g.node_property(asha.id, "id"), Some(PropertyValue::Integer(1)), "renamed");
    assert_eq!(g.node_property(asha.id, "person_id"), None, "renamed, not copied");
    assert_eq!(g.node_property(asha.id, "secret"), None, "only the listed properties");
    assert_eq!(g.node_property(asha.id, "emb"), Some(PropertyValue::Vector(vec![1.0, 0.0])), "an embedding is a vector");
}

#[test]
fn a_missing_end_refuses_everything_or_is_skipped_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    tables(dir.path());
    let knows = |on_missing: &str| {
        Mapping::parse(&format!(
            "nodes:\n  - {{file: people.parquet, label: Person, id: person_id}}\nedges:\n  - {{file: knows.parquet, type: KNOWS, source: {{label: Person, column: src}}, target: {{label: Person, column: dst}}, on_missing: {on_missing}}}\n"
        ))
        .unwrap()
    };
    // Person 99 does not exist: by default the whole projection is refused,
    // and the nodes it had made are gone.
    let mut g = GraphStore::new();
    let e = project(&mut g, "default", &knows("fail"), &beside(dir.path())).unwrap_err().to_string();
    assert!(e.contains("knows.parquet") && e.contains("99") && e.contains("on_missing: skip"), "{e}");
    assert_eq!((g.node_count(), g.edge_count()), (0, 0), "all or nothing");

    let done = project(&mut g, "default", &knows("skip"), &beside(dir.path())).unwrap();
    assert_eq!((done.edges_projected, done.edges_skipped), (2, 1));
}

#[test]
fn bad_mappings_and_tables_are_refused_by_name_and_leave_nothing() {
    let dir = tempfile::tempdir().unwrap();
    tables(dir.path());
    // A duplicate key.
    write(&dir.path().join("dupes.parquet"), vec![("k", Arc::new(Int64Array::from(vec![1, 1])))]);
    let cases = [
        ("nodes: []", "no node tables"),
        ("nodes:\n  - {file: people.parquet, label: Person, id: person_id, colour: red}", "unknown field `colour`"),
        ("nodes:\n  - {file: people.parquet, label: Person, id: nope}", "has no column nope"),
        ("nodes:\n  - {file: missing.parquet, label: Person, id: person_id}", "no such file"),
        ("nodes:\n  - {file: dupes.parquet, label: K, id: k}", "appears twice"),
        (
            "nodes:\n  - {file: people.parquet, label: Person, id: person_id}\n  - {file: cities.parquet, label: Person, id: code}",
            "two node tables have label Person",
        ),
        (
            "nodes:\n  - {file: people.parquet, label: Person, id: person_id}\nedges:\n  - {file: knows.parquet, type: KNOWS, source: {label: Ghost, column: src}, target: {label: Person, column: dst}}",
            "refers to label Ghost",
        ),
    ];
    for (yaml, says) in cases {
        let mut g = GraphStore::new();
        let e = Mapping::parse(yaml)
            .and_then(|m| project(&mut g, "default", &m, &beside(dir.path())))
            .unwrap_err()
            .to_string();
        assert!(e.contains(says), "{yaml}: {e}");
        assert_eq!(g.node_count(), 0, "{yaml}: nothing left behind");
    }
}

#[test]
fn the_procedure_uses_the_import_directory_and_the_cli_writes_a_snapshot() {
    // One test: the import root is process-global (as in load_csv.rs).
    let dir = tempfile::tempdir().unwrap();
    tables(dir.path());
    let engine = QueryEngine::new();
    let call = "CALL db.lakehouse.project({nodes: [{file: 'people.parquet', label: 'Person', id: 'person_id'}, \
                {file: 'cities.parquet', label: 'City', id: 'code'}], \
                edges: [{file: 'lives_in.parquet', type: 'LIVES_IN', source: {label: 'Person', column: 'person'}, \
                target: {label: 'City', column: 'city'}}]}) \
                YIELD nodes_projected, edges_projected, files RETURN nodes_projected, edges_projected, files";

    set_import_root(None).unwrap();
    let mut g = GraphStore::new();
    let e = engine.execute_mut(call, &mut g, "default").unwrap_err().to_string();
    assert!(e.contains("db.lakehouse.project is disabled"), "{e}");

    set_import_root(Some(dir.path())).unwrap();
    let b = engine.execute_mut(call, &mut g, "default").unwrap();
    let row = &samyama::snapshot::results::rows_json(&b)[0];
    assert_eq!((row["nodes_projected"].as_i64(), row["edges_projected"].as_i64(), row["files"].as_i64()), (Some(5), Some(3), Some(3)));
    let outside = engine
        .execute_mut(
            "CALL db.lakehouse.project({nodes: [{file: '../../etc/hosts', label: 'X', id: 'a'}]})",
            &mut GraphStore::new(),
            "default",
        )
        .unwrap_err()
        .to_string();
    assert!(outside.contains("db.lakehouse.project"), "{outside}");
    let bad = engine.execute_mut("CALL db.lakehouse.project('people.parquet')", &mut GraphStore::new(), "default").unwrap_err().to_string();
    assert!(bad.contains("must be a map"), "{bad}");
    set_import_root(None).unwrap();

    // The CLI: the mapping's files are beside it, and the output restores.
    std::fs::write(dir.path().join("graph.yaml"), YAML.replace("code_of_city", "city")).unwrap();
    let out = dir.path().join("graph.sgsnap");
    let run = std::process::Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args(["import", "parquet", "--mapping"])
        .arg(dir.path().join("graph.yaml"))
        .arg("--out")
        .arg(&out)
        .output()
        .unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!((printed["nodes_projected"].as_i64(), printed["edges_projected"].as_i64()), (Some(5), Some(3)));
    let mut restored = GraphStore::new();
    samyama::snapshot::import_tenant(&mut restored, std::fs::File::open(&out).unwrap()).unwrap();
    assert_eq!((restored.node_count(), restored.edge_count()), (5, 3));

    let bad = std::process::Command::new(env!("CARGO_BIN_EXE_samyama"))
        .args(["import", "parquet", "--mapping", "/no/such/mapping.yaml", "--out", "/tmp/x.sgsnap"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(66));
    let usage = std::process::Command::new(env!("CARGO_BIN_EXE_samyama")).args(["import", "csv"]).output().unwrap();
    assert_eq!(usage.status.code(), Some(2));
}
