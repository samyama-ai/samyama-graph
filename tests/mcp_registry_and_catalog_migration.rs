//! Verifies that the MCP Registry manifest (`server.json`) matches the crate
//! version and that `.sgqueries` catalogs produced by `samyama mcp convert-config`
//! deserialize cleanly into [`samyama::snapshot::verify::QueryCatalog`] and
//! pass [`samyama::snapshot::verify::validate_entry_shape`] (#2523).

use samyama::snapshot::verify::{validate_entry_shape, QueryCatalog, CATALOG_FORMAT};

#[test]
fn server_json_matches_workspace_version_and_mcp_registry_contract() {
    let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/server.json"))
        .expect("server.json should exist at repository root");
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("server.json must be valid JSON");

    let crate_version = env!("CARGO_PKG_VERSION");
    assert_eq!(doc["name"], "ai.samyama/samyama-graph");
    assert_eq!(doc["version"], crate_version);

    let pkgs = doc["packages"].as_array().expect("packages array");
    assert_eq!(pkgs.len(), 1);
    assert_eq!(pkgs[0]["registryType"], "pypi");
    assert_eq!(pkgs[0]["identifier"], "samyama");
    assert_eq!(pkgs[0]["version"], crate_version);
    assert_eq!(pkgs[0]["runtimeHint"], "uvx");
    assert_eq!(pkgs[0]["transport"]["type"], "stdio");
    assert_eq!(pkgs[0]["packageArguments"][0]["value"], "mcp");

    let remotes = doc["remotes"].as_array().expect("remotes array");
    assert_eq!(remotes.len(), 1);
    assert_eq!(remotes[0]["type"], "streamable-http");
}

#[test]
fn converted_custom_tools_sgqueries_passes_engine_catalog_validation() {
    // Representative output of `samyama mcp convert-config` from legacy YAML custom_tools.
    let converted_json = r#"{
      "format": "samyama.queries/1",
      "generated_by": "samyama mcp convert-config",
      "provenance": "authored",
      "publishable": false,
      "tenant": "clinical",
      "entries": [
        {
          "id": "find_trials_for_drug",
          "question": "Find clinical trials testing a named drug",
          "paraphrases": [],
          "difficulty": "medium",
          "cypher": "MATCH (t:Trial)-[:TESTS_DRUG]->(d:Drug {name: $drug_name}) WHERE t.phase >= $min_phase RETURN t.nct_id LIMIT 10",
          "rows": 1,
          "hash": "a1b2c3d4e5f60718",
          "unanswerable": false,
          "params": [
            { "name": "drug_name", "type": "string", "sample": "Cardiostat" },
            { "name": "min_phase", "type": "int", "sample": 2 }
          ],
          "work": 100
        }
      ]
    }"#;

    let catalog: QueryCatalog =
        serde_json::from_str(converted_json).expect("must deserialize as QueryCatalog");
    assert_eq!(catalog.format, CATALOG_FORMAT);
    assert_eq!(catalog.entries.len(), 1);
    let entry = &catalog.entries[0];
    validate_entry_shape(&entry.id, &entry.cypher, &entry.params)
        .expect("converted entry must pass validate_entry_shape with bound $params and static LIMIT");
}
