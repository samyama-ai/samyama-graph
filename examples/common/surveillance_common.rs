//! Disease Surveillance KG data loading utilities.
//!
//! Loads WHO GHO data (countries, regions, diseases, disease reports,
//! vaccine coverage) into GraphStore via direct API calls.
//!
//! Source: WHO Global Health Observatory OData API
//! Data format: Pre-downloaded JSON files

#![allow(dead_code)]

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use samyama_sdk::{GraphStore, NodeId, PropertyValue};
use serde::Deserialize;

pub type Error = Box<dyn std::error::Error>;

// ============================================================================
// DATA STRUCTURES
// ============================================================================

#[derive(Deserialize)]
pub struct Country {
    #[serde(rename = "Code")]
    pub code: String,
    #[serde(rename = "Title")]
    pub title: String,
    /// The WHO region the GHO country dimension puts it in (`"AMR"`), when
    /// it has one. Read as the fallback for `country_regions.json` (#1609).
    #[serde(rename = "ParentCode", default)]
    pub parent_code: Option<String>,
}

#[derive(Deserialize)]
pub struct Region {
    #[serde(rename = "Code")]
    pub code: String,
    #[serde(rename = "Title")]
    pub title: String,
}

#[derive(Deserialize)]
pub struct Disease {
    #[serde(rename = "IndicatorCode")]
    pub indicator_code: String,
    #[serde(rename = "IndicatorName")]
    pub indicator_name: String,
}

#[derive(Deserialize)]
pub struct DataRecord {
    #[serde(rename = "SpatialDim")]
    pub spatial_dim: Option<String>,
    #[serde(rename = "TimeDim", deserialize_with = "deserialize_string_or_int")]
    pub time_dim: Option<String>,
    #[serde(rename = "NumericValue")]
    pub numeric_value: Option<f64>,
    /// The value as GHO displays it. Some series leave `NumericValue` empty
    /// and carry the number only here: 2,253 of the 2,469 cholera case
    /// records, which is why "cases" seemed to begin in 2011 (#1609).
    #[serde(rename = "Value", default)]
    pub value: Option<String>,
    #[serde(rename = "IndicatorCode")]
    pub indicator_code: Option<String>,
    #[serde(rename = "IndicatorName")]
    pub indicator_name: Option<String>,
    /// GHO's breakdown dimensions: `Dim1Type: "SEX"`, `Dim1: "SEX_MLE"`.
    /// Without them one country-year of a sex-disaggregated indicator is
    /// three rows with one id and nothing to tell them apart (#1609).
    #[serde(rename = "Dim1Type", default)]
    pub dim1_type: Option<String>,
    #[serde(rename = "Dim1", default)]
    pub dim1: Option<String>,
    #[serde(rename = "Dim2Type", default)]
    pub dim2_type: Option<String>,
    #[serde(rename = "Dim2", default)]
    pub dim2: Option<String>,
    #[serde(rename = "Dim3Type", default)]
    pub dim3_type: Option<String>,
    #[serde(rename = "Dim3", default)]
    pub dim3: Option<String>,
}

impl DataRecord {
    /// `NumericValue`, or else `Value` when it is a plain number (`"15980"`,
    /// `"1 234"`). Anything else -- a range, "No data" -- is no value.
    pub fn number(&self) -> Option<f64> {
        if self.numeric_value.is_some() {
            return self.numeric_value;
        }
        let text: String = self.value.as_deref()?.chars().filter(|c| !c.is_whitespace()).collect();
        let plain = !text.is_empty()
            && text.chars().all(|c| c.is_ascii_digit() || c == '.' || c == '-')
            && text.chars().any(|c| c.is_ascii_digit());
        if plain {
            text.parse().ok()
        } else {
            None
        }
    }

    /// The breakdown this value is for, as `SEX=SEX_MLE; AGEGROUP=...`, or
    /// `None` for a value with no breakdown (#1609).
    pub fn breakdown(&self) -> Option<String> {
        let parts: Vec<String> = [
            (&self.dim1_type, &self.dim1),
            (&self.dim2_type, &self.dim2),
            (&self.dim3_type, &self.dim3),
        ]
        .into_iter()
        .filter_map(|(t, v)| match (t.as_deref(), v.as_deref()) {
            (Some(t), Some(v)) if !t.is_empty() && !v.is_empty() => Some(format!("{t}={v}")),
            (None | Some(""), Some(v)) if !v.is_empty() => Some(v.to_string()),
            _ => None,
        })
        .collect();
        (!parts.is_empty()).then(|| parts.join("; "))
    }

    /// The breakdown's values for an id suffix: `-SEX_MLE`, or empty.
    fn id_suffix(&self) -> String {
        [&self.dim1, &self.dim2, &self.dim3]
            .into_iter()
            .filter_map(|v| v.as_deref().filter(|v| !v.is_empty()))
            .map(|v| format!("-{v}"))
            .collect()
    }
}

fn deserialize_string_or_int<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de;
    struct StringOrInt;
    impl<'de> de::Visitor<'de> for StringOrInt {
        type Value = Option<String>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a string or integer")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    deserializer.deserialize_any(StringOrInt)
}

// ============================================================================
// LOAD RESULT
// ============================================================================

pub struct LoadResult {
    pub country_nodes: usize,
    pub region_nodes: usize,
    pub disease_nodes: usize,
    pub disease_report_nodes: usize,
    pub vaccine_coverage_nodes: usize,
    pub health_indicator_nodes: usize,
    /// Countries placed in a region by the GHO `ParentCode` because
    /// `country_regions.json` had no entry for them (#1609).
    pub regions_from_parent_code: usize,
    /// Report, coverage and indicator rows for an area that is not a country:
    /// a WHO region, the world, an income group (#1609).
    pub aggregate_nodes: usize,
    pub total_nodes: usize,
    pub total_edges: usize,
}

// ============================================================================
// FORMATTING
// ============================================================================

pub fn format_num(n: usize) -> String {
    let s = n.to_string();
    let mut result = String::new();
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(c);
    }
    result.chars().rev().collect()
}

pub fn format_duration(d: Duration) -> String {
    let secs = d.as_secs_f64();
    if secs < 1.0 {
        format!("{:.0}ms", secs * 1000.0)
    } else if secs < 60.0 {
        format!("{:.1}s", secs)
    } else {
        let mins = (secs / 60.0).floor() as u64;
        let rem = secs - (mins as f64 * 60.0);
        format!("{}m {:.1}s", mins, rem)
    }
}

fn clean_str(s: &str) -> String {
    s.replace('"', "").replace('\n', " ").replace('\r', "")
}

// ============================================================================
// MAIN LOADER
// ============================================================================

/// What kind of area a GHO `SpatialDim` names (#1609).
///
/// GHO publishes regional, world and income-group aggregates in the same
/// series as the countries, with the area code where a country code would
/// be. Loaded as if they were countries, they became rows with no owner --
/// 2,323 disease reports, 550 coverage rows and 14,647 indicators in the
/// published snapshot -- that any average over "all reports" counted as data
/// points. Every row now says which kind it is.
pub fn scope_of(
    area: &str,
    country_map: &HashMap<String, NodeId>,
    region_map: &HashMap<String, NodeId>,
) -> &'static str {
    if country_map.contains_key(area) {
        "country"
    } else if region_map.contains_key(area) {
        "who_region"
    } else if area == "GLOBAL" {
        "global"
    } else if area.starts_with("WB_") {
        "income_group"
    } else {
        "other_aggregate"
    }
}

/// Mark a row with its area, and link it from the country or WHO region it
/// belongs to with `edge_type`. True when an edge was made.
fn attach_area(
    graph: &mut GraphStore,
    row: NodeId,
    rec: &DataRecord,
    area: &str,
    country_map: &HashMap<String, NodeId>,
    region_map: &HashMap<String, NodeId>,
    edge_type: &str,
) -> bool {
    let scope = scope_of(area, country_map, region_map);
    if let Some(n) = graph.get_node_mut(row) {
        n.set_property("scope", PropertyValue::String(scope.to_string()));
        n.set_property("area_code", PropertyValue::String(area.to_string()));
        if let Some(b) = rec.breakdown() {
            n.set_property("breakdown", PropertyValue::String(b));
        }
    }
    let owner = country_map.get(area).or_else(|| region_map.get(area));
    match owner {
        Some(&owner) => graph.create_edge(owner, row, edge_type).is_ok(),
        None => false,
    }
}

pub fn load_dataset(graph: &mut GraphStore, data_dir: &Path) -> Result<LoadResult, Error> {
    let mut country_map: HashMap<String, NodeId> = HashMap::new();
    let mut disease_map: HashMap<String, NodeId> = HashMap::new();

    let mut country_nodes = 0;
    let mut region_nodes = 0;
    let mut disease_nodes = 0;
    let mut report_nodes = 0;
    let mut vaccine_nodes = 0;
    let mut health_nodes = 0;
    let mut total_edges = 0;

    // Indexes are created via Cypher after loading

    // ── Countries ──
    let mut country_parent: HashMap<String, String> = HashMap::new();
    let countries_path = data_dir.join("countries.json");
    if countries_path.exists() {
        let data = fs::read_to_string(&countries_path)?;
        let countries: Vec<Country> = serde_json::from_str(&data)?;
        for c in &countries {
            if c.code.is_empty() || c.title.is_empty() {
                continue;
            }
            let id = graph.create_node("Country");
            if let Some(n) = graph.get_node_mut(id) {
                n.set_property("iso_code", PropertyValue::String(c.code.clone()));
                n.set_property("name", PropertyValue::String(clean_str(&c.title)));
            }
            country_map.insert(c.code.clone(), id);
            if let Some(parent) = c.parent_code.as_deref().filter(|p| !p.is_empty()) {
                country_parent.insert(c.code.clone(), parent.to_string());
            }
            country_nodes += 1;
        }
        eprintln!("    Countries: {}", format_num(country_nodes));
    }

    // ── Regions ──
    let regions_path = data_dir.join("regions.json");
    let mut region_map: HashMap<String, NodeId> = HashMap::new();
    if regions_path.exists() {
        let data = fs::read_to_string(&regions_path)?;
        let regions: Vec<Region> = serde_json::from_str(&data)?;
        for r in &regions {
            let id = graph.create_node("Region");
            if let Some(n) = graph.get_node_mut(id) {
                n.set_property("who_code", PropertyValue::String(r.code.clone()));
                n.set_property("name", PropertyValue::String(clean_str(&r.title)));
            }
            region_map.insert(r.code.clone(), id);
            region_nodes += 1;
        }
        eprintln!("    Regions: {}", format_num(region_nodes));
    }

    // ── Country → Region edges ──
    //
    // `country_regions.json` first, then the GHO country dimension's own
    // `ParentCode` for a country the file leaves out (#1609). The published
    // snapshot left 64 of 234 countries with no region -- Bahamas, Moldova,
    // Samoa among them -- so every per-region question silently dropped
    // them. The file stays first: it was fetched with the data, and the one
    // place the two disagree (Indonesia, which WHO moved from SEAR to WPR in
    // 2025) is a change of membership the data predates.
    let mut cr_map: HashMap<String, String> = HashMap::new();
    let cr_path = data_dir.join("country_regions.json");
    if cr_path.exists() {
        let data = fs::read_to_string(&cr_path)?;
        cr_map = serde_json::from_str(&data)?;
    }
    let mut regions_from_parent_code = 0;
    {
        let mut cr_edges = 0;
        let mut isos: Vec<&String> = country_map.keys().collect();
        isos.sort();
        for iso in isos {
            let (who_code, fallback) = match cr_map.get(iso) {
                Some(code) => (Some(code), false),
                None => (country_parent.get(iso), true),
            };
            if let (Some(&country_id), Some(&region_id)) =
                (country_map.get(iso), who_code.and_then(|c| region_map.get(c)))
            {
                let _ = graph.create_edge(country_id, region_id, "IN_REGION");
                cr_edges += 1;
                if fallback {
                    regions_from_parent_code += 1;
                }
            }
        }
        total_edges += cr_edges;
        eprintln!(
            "    IN_REGION edges: {} ({} from the GHO ParentCode)",
            format_num(cr_edges),
            format_num(regions_from_parent_code)
        );
    }
    let mut aggregate_nodes = 0;

    // ── Diseases ──
    let diseases_path = data_dir.join("diseases.json");
    if diseases_path.exists() {
        let data = fs::read_to_string(&diseases_path)?;
        let diseases: Vec<Disease> = serde_json::from_str(&data)?;
        for d in &diseases {
            if d.indicator_code.is_empty() {
                continue;
            }
            let id = graph.create_node("Disease");
            if let Some(n) = graph.get_node_mut(id) {
                n.set_property(
                    "indicator_code",
                    PropertyValue::String(d.indicator_code.clone()),
                );
                n.set_property(
                    "name",
                    PropertyValue::String(clean_str(&d.indicator_name)),
                );
            }
            disease_map.insert(d.indicator_code.clone(), id);
            disease_nodes += 1;
        }
        eprintln!("    Diseases: {}", format_num(disease_nodes));
    }

    // ── Disease Reports ──
    let disease_data_path = data_dir.join("disease_data.json");
    if disease_data_path.exists() {
        let data = fs::read_to_string(&disease_data_path)?;
        let records: Vec<DataRecord> = serde_json::from_str(&data)?;
        let mut reported_edges = 0;
        let mut report_of_edges = 0;

        for rec in &records {
            let country = match &rec.spatial_dim {
                Some(c) if !c.is_empty() => c.as_str(),
                _ => continue,
            };
            let year = match &rec.time_dim {
                Some(y) if !y.is_empty() => y.as_str(),
                _ => continue,
            };
            let value = match rec.number() {
                Some(v) => v,
                None => continue,
            };
            let indicator = match &rec.indicator_code {
                Some(i) if !i.is_empty() => i.as_str(),
                _ => continue,
            };

            let rid = format!("DR-{}-{}-{}{}", country, indicator, year, rec.id_suffix());
            let report_id = graph.create_node("DiseaseReport");
            if let Some(n) = graph.get_node_mut(report_id) {
                n.set_property("id", PropertyValue::String(rid));
                if let Ok(y) = year.parse::<i64>() {
                    n.set_property("year", PropertyValue::Integer(y));
                }
                n.set_property("value", PropertyValue::Float(value));
            }
            report_nodes += 1;

            // REPORTED edge (Country or WHO region → DiseaseReport)
            if attach_area(graph, report_id, rec, country, &country_map, &region_map, "REPORTED") {
                reported_edges += 1;
            }
            if scope_of(country, &country_map, &region_map) != "country" {
                aggregate_nodes += 1;
            }

            // REPORT_OF edge (DiseaseReport → Disease)
            if let Some(&disease_id) = disease_map.get(indicator) {
                let _ = graph.create_edge(report_id, disease_id, "REPORT_OF");
                report_of_edges += 1;
            }
        }
        total_edges += reported_edges + report_of_edges;
        eprintln!(
            "    Disease reports: {} nodes, {} REPORTED, {} REPORT_OF",
            format_num(report_nodes),
            format_num(reported_edges),
            format_num(report_of_edges)
        );
    }

    // ── Vaccine Coverage ──
    let vaccine_path = data_dir.join("vaccine_data.json");
    if vaccine_path.exists() {
        let data = fs::read_to_string(&vaccine_path)?;
        let records: Vec<DataRecord> = serde_json::from_str(&data)?;
        let mut cov_edges = 0;

        for rec in &records {
            let country = match &rec.spatial_dim {
                Some(c) if !c.is_empty() => c.as_str(),
                _ => continue,
            };
            let year = match &rec.time_dim {
                Some(y) if !y.is_empty() => y.as_str(),
                _ => continue,
            };
            let value = match rec.number() {
                Some(v) => v,
                None => continue,
            };
            let antigen = rec
                .indicator_name
                .as_deref()
                .unwrap_or("")
                .to_string();

            let vid = format!(
                "VC-{}-{}-{}{}",
                country,
                rec.indicator_code.as_deref().unwrap_or(""),
                year,
                rec.id_suffix()
            );
            let vc_id = graph.create_node("VaccineCoverage");
            if let Some(n) = graph.get_node_mut(vc_id) {
                n.set_property("id", PropertyValue::String(vid));
                if let Ok(y) = year.parse::<i64>() {
                    n.set_property("year", PropertyValue::Integer(y));
                }
                n.set_property("coverage_pct", PropertyValue::Float(value));
                if !antigen.is_empty() {
                    n.set_property("antigen", PropertyValue::String(clean_str(&antigen)));
                }
            }
            vaccine_nodes += 1;

            if attach_area(graph, vc_id, rec, country, &country_map, &region_map, "HAS_COVERAGE") {
                cov_edges += 1;
            }
            if scope_of(country, &country_map, &region_map) != "country" {
                aggregate_nodes += 1;
            }
        }
        total_edges += cov_edges;
        eprintln!(
            "    Vaccine coverage: {} nodes, {} edges",
            format_num(vaccine_nodes),
            format_num(cov_edges)
        );
    }

    // ── Health Indicators ──
    let health_path = data_dir.join("health_data.json");
    if health_path.exists() {
        let data = fs::read_to_string(&health_path)?;
        let records: Vec<DataRecord> = serde_json::from_str(&data)?;
        let mut hi_edges = 0;

        for rec in &records {
            let country = match &rec.spatial_dim {
                Some(c) if !c.is_empty() => c.as_str(),
                _ => continue,
            };
            let year = match &rec.time_dim {
                Some(y) if !y.is_empty() => y.as_str(),
                _ => continue,
            };
            let value = match rec.number() {
                Some(v) => v,
                None => continue,
            };
            let indicator_code = rec.indicator_code.as_deref().unwrap_or("");
            let indicator_name = rec.indicator_name.as_deref().unwrap_or("");

            let hid = format!("HI-{}-{}-{}{}", country, indicator_code, year, rec.id_suffix());
            let hi_id = graph.create_node("HealthIndicator");
            if let Some(n) = graph.get_node_mut(hi_id) {
                n.set_property("id", PropertyValue::String(hid));
                n.set_property(
                    "indicator_code",
                    PropertyValue::String(indicator_code.to_string()),
                );
                n.set_property(
                    "name",
                    PropertyValue::String(clean_str(indicator_name)),
                );
                if let Ok(y) = year.parse::<i64>() {
                    n.set_property("year", PropertyValue::Integer(y));
                }
                n.set_property("value", PropertyValue::Float(value));
            }
            health_nodes += 1;

            if attach_area(graph, hi_id, rec, country, &country_map, &region_map, "HAS_INDICATOR") {
                hi_edges += 1;
            }
            if scope_of(country, &country_map, &region_map) != "country" {
                aggregate_nodes += 1;
            }
        }
        total_edges += hi_edges;
        eprintln!(
            "    Health indicators: {} nodes, {} edges",
            format_num(health_nodes),
            format_num(hi_edges)
        );
    }

    let total_nodes =
        country_nodes + region_nodes + disease_nodes + report_nodes + vaccine_nodes + health_nodes;

    Ok(LoadResult {
        country_nodes,
        region_nodes,
        disease_nodes,
        disease_report_nodes: report_nodes,
        vaccine_coverage_nodes: vaccine_nodes,
        health_indicator_nodes: health_nodes,
        regions_from_parent_code,
        aggregate_nodes,
        total_nodes,
        total_edges,
    })
}
