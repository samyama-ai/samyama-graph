//! The surveillance loader says where every row belongs (#1609).
//!
//! Two defects in the published `surveillance.sgsnap`, both from the loader:
//!
//! - **64 of 234 countries had no `IN_REGION` edge.** `country_regions.json`
//!   left them out, although the GHO country list the loader already reads
//!   names each one's WHO region (`ParentCode`). Per-region questions dropped
//!   them silently: Bahamas, Moldova, Samoa, Tuvalu.
//! - **Aggregates loaded as if they were countries.** GHO puts WHO-region,
//!   world and income-group figures in the same series as countries, with the
//!   area code where a country code would be. They became 2,323 disease
//!   reports, 550 coverage rows and 14,647 indicators with no edge and nothing
//!   saying what they were, counted by any average over "all reports".
//!
//! The fixture is a small data folder in GHO's own shapes, with one of each
//! case.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use samyama_sdk::{GraphStore, NodeId, PropertyValue};

#[path = "../examples/common/surveillance_common.rs"]
mod surveillance_common;

fn write(dir: &Path, name: &str, value: serde_json::Value) {
    fs::write(dir.join(name), serde_json::to_string(&value).unwrap()).unwrap();
}

fn record(area: &str, code: &str, year: i64, value: f64) -> serde_json::Value {
    serde_json::json!({
        "SpatialDim": area, "TimeDim": year, "NumericValue": value,
        "IndicatorCode": code, "IndicatorName": format!("{code} name"),
    })
}

/// IND (mapped), IDN (mapped to SEAR, ParentCode WPR), BHS (unmapped,
/// ParentCode AMR), HKG (no region anywhere).
fn fixture() -> (tempfile::TempDir, GraphStore, surveillance_common::LoadResult) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "countries.json", serde_json::json!([
        {"Code": "IND", "Title": "India", "ParentCode": "SEAR"},
        {"Code": "IDN", "Title": "Indonesia", "ParentCode": "WPR"},
        {"Code": "BHS", "Title": "Bahamas", "ParentCode": "AMR"},
        {"Code": "HKG", "Title": "China, Hong Kong SAR", "ParentCode": null},
    ]));
    write(d, "regions.json", serde_json::json!([
        {"Code": "SEAR", "Title": "South-East Asia"},
        {"Code": "WPR", "Title": "Western Pacific"},
        {"Code": "AMR", "Title": "Americas"},
    ]));
    write(d, "country_regions.json", serde_json::json!({"IND": "SEAR", "IDN": "SEAR"}));
    write(d, "diseases.json", serde_json::json!([{"IndicatorCode": "MAL", "IndicatorName": "Malaria"}]));
    let areas = ["IND", "SEAR", "GLOBAL", "WB_LI", "UNSDG_X"];
    write(d, "disease_data.json", areas.iter().map(|a| record(a, "MAL", 2020, 1.0)).collect());
    write(d, "vaccine_data.json", areas.iter().map(|a| record(a, "DTP3", 2020, 90.0)).collect());
    write(d, "health_data.json", areas.iter().map(|a| record(a, "LE", 2020, 70.0)).collect());

    let mut g = GraphStore::new();
    let result = surveillance_common::load_dataset(&mut g, d).unwrap();
    (dir, g, result)
}

fn string(g: &GraphStore, id: NodeId, key: &str) -> Option<String> {
    match g.node_property(id, key) {
        Some(PropertyValue::String(s)) => Some(s),
        _ => None,
    }
}

fn by(g: &GraphStore, label: &str, key: &str) -> HashMap<String, NodeId> {
    g.all_nodes()
        .into_iter()
        .filter(|n| n.labels.iter().any(|l| l.as_str() == label))
        .filter_map(|n| string(g, n.id, key).map(|v| (v, n.id)))
        .collect()
}

/// The `who_code` of the region a country is linked to, if any.
fn region_of(g: &GraphStore, country: NodeId) -> Option<String> {
    let regions: Vec<String> = g
        .get_outgoing_edges(country)
        .into_iter()
        .filter(|e| e.edge_type.as_str() == "IN_REGION")
        .filter_map(|e| string(g, e.target, "who_code"))
        .collect();
    assert!(regions.len() <= 1, "one region at most: {regions:?}");
    regions.into_iter().next()
}

#[test]
fn every_country_with_a_known_region_is_placed_in_it() {
    let (_dir, g, result) = fixture();
    let countries = by(&g, "Country", "iso_code");
    assert_eq!(region_of(&g, countries["IND"]).as_deref(), Some("SEAR"));
    // Not in country_regions.json: placed by the GHO ParentCode.
    assert_eq!(region_of(&g, countries["BHS"]).as_deref(), Some("AMR"));
    // In both and they disagree: the file, fetched with the data, wins.
    assert_eq!(region_of(&g, countries["IDN"]).as_deref(), Some("SEAR"));
    // No WHO region in either source: none invented.
    assert_eq!(region_of(&g, countries["HKG"]), None);
    assert_eq!(result.regions_from_parent_code, 1);
}

#[test]
fn every_row_says_which_kind_of_area_it_is_for() {
    let (_dir, g, result) = fixture();
    let want = [
        ("IND", "country"),
        ("SEAR", "who_region"),
        ("GLOBAL", "global"),
        ("WB_LI", "income_group"),
        ("UNSDG_X", "other_aggregate"),
    ];
    for label in ["DiseaseReport", "VaccineCoverage", "HealthIndicator"] {
        let rows = by(&g, label, "area_code");
        assert_eq!(rows.len(), want.len(), "{label}: one row per area");
        for (area, scope) in want {
            assert_eq!(string(&g, rows[area], "scope").as_deref(), Some(scope), "{label} {area}");
        }
    }
    // Four aggregates in each of the three series.
    assert_eq!(result.aggregate_nodes, 12);
}

#[test]
fn country_and_who_region_rows_are_linked_from_their_area() {
    let (_dir, g, _) = fixture();
    let countries = by(&g, "Country", "iso_code");
    let regions = by(&g, "Region", "who_code");
    for (label, edge) in [
        ("DiseaseReport", "REPORTED"),
        ("VaccineCoverage", "HAS_COVERAGE"),
        ("HealthIndicator", "HAS_INDICATOR"),
    ] {
        let rows = by(&g, label, "area_code");
        let owners = |row: NodeId| -> Vec<NodeId> {
            g.get_incoming_edges(row)
                .into_iter()
                .filter(|e| e.edge_type.as_str() == edge)
                .map(|e| e.source)
                .collect()
        };
        assert_eq!(owners(rows["IND"]), vec![countries["IND"]], "{label}");
        assert_eq!(owners(rows["SEAR"]), vec![regions["SEAR"]], "{label}");
        // The world and income groups have no node to hang from; their scope
        // says what they are instead.
        for area in ["GLOBAL", "WB_LI", "UNSDG_X"] {
            assert!(owners(rows[area]).is_empty(), "{label} {area}");
        }
    }
}

#[test]
fn a_row_scoped_country_always_has_its_country() {
    let (_dir, g, _) = fixture();
    for n in g.all_nodes() {
        if string(&g, n.id, "scope").as_deref() == Some("country") {
            assert!(!g.get_incoming_edges(n.id).is_empty(), "a country row with no country");
        }
    }
}

#[test]
fn a_sex_breakdown_is_three_rows_that_say_which_is_which() {
    // India's 2021 life expectancy, as GHO publishes it: one value per sex.
    // The published snapshot held these as three rows with one id and no way
    // to tell them apart, so an average over them was meaningless.
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "countries.json", serde_json::json!([{"Code": "IND", "Title": "India", "ParentCode": "SEAR"}]));
    let row = |sex: &str, v: f64| {
        serde_json::json!({
            "SpatialDim": "IND", "TimeDim": 2021, "NumericValue": v,
            "IndicatorCode": "WHOSIS_000001", "IndicatorName": "Life expectancy at birth (years)",
            "Dim1Type": "SEX", "Dim1": sex, "Dim2Type": null, "Dim2": null,
        })
    };
    write(d, "health_data.json", serde_json::json!([
        row("SEX_BTSX", 68.1), row("SEX_MLE", 66.5), row("SEX_FMLE", 69.9),
        // An indicator with no breakdown keeps its id as before.
        {"SpatialDim": "IND", "TimeDim": 2021, "NumericValue": 1.0, "IndicatorCode": "PLAIN", "IndicatorName": "plain"},
    ]));
    let mut g = GraphStore::new();
    surveillance_common::load_dataset(&mut g, d).unwrap();

    let rows = by(&g, "HealthIndicator", "id");
    assert_eq!(rows.len(), 4, "four distinct ids: {:?}", rows.keys().collect::<Vec<_>>());
    let breakdown = |id: &str| string(&g, rows[id], "breakdown");
    assert_eq!(breakdown("HI-IND-WHOSIS_000001-2021-SEX_MLE").as_deref(), Some("SEX=SEX_MLE"));
    assert_eq!(breakdown("HI-IND-WHOSIS_000001-2021-SEX_FMLE").as_deref(), Some("SEX=SEX_FMLE"));
    assert_eq!(breakdown("HI-IND-WHOSIS_000001-2021-SEX_BTSX").as_deref(), Some("SEX=SEX_BTSX"));
    assert_eq!(breakdown("HI-IND-PLAIN-2021"), None);
}

#[test]
fn a_value_given_only_as_text_is_kept() {
    // GHO leaves `NumericValue` empty on most cholera case records and puts
    // the number in `Value` alone. Reading only `NumericValue` dropped 2,253
    // of 2,469, so the series seemed to start in 2011.
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write(d, "countries.json", serde_json::json!([{"Code": "IND", "Title": "India"}]));
    write(d, "diseases.json", serde_json::json!([{"IndicatorCode": "CHOLERA_0000000001", "IndicatorName": "cases"}]));
    let rec = |year: i64, numeric: Option<f64>, text: &str| {
        serde_json::json!({
            "SpatialDim": "IND", "TimeDim": year, "NumericValue": numeric, "Value": text,
            "IndicatorCode": "CHOLERA_0000000001",
        })
    };
    write(d, "disease_data.json", serde_json::json!([
        rec(1950, None, "15980"),
        rec(1951, None, "1 234"),
        rec(1952, Some(7.0), "7"),
        rec(1953, None, "No data"),
        rec(1954, None, "45 [40-50]"),
    ]));
    let mut g = GraphStore::new();
    surveillance_common::load_dataset(&mut g, d).unwrap();
    let rows = by(&g, "DiseaseReport", "id");
    let value = |y: i64| g.node_property(rows[&format!("DR-IND-CHOLERA_0000000001-{y}")], "value");
    assert_eq!(value(1950), Some(PropertyValue::Float(15980.0)));
    assert_eq!(value(1951), Some(PropertyValue::Float(1234.0)));
    assert_eq!(value(1952), Some(PropertyValue::Float(7.0)));
    // Not a number: no row, as before, rather than a guess.
    assert_eq!(rows.len(), 3);
}
