//! Time-to-ready for an LDBC SNB extract: load + index + statistics (#1662).
//!
//! PERF-15 asks for SF10 ready to answer queries in at most 300 s. This module
//! does the bookkeeping for `ldbc_benchmark --time-to-ready`: it works out
//! which scale factor the extract actually is, and it refuses to call a run on
//! anything but SF10 the PERF-15 result. The CH-LOAD-01 note on the issue says
//! why that refusal matters: "An SF1 number is not a weaker PERF-15". It is a
//! different measurement, and a report that let it stand in would be wrong
//! about which one it holds.

// Only `ldbc_benchmark` and its test use this; the probes that include
// `ldbc_common` for its loader do not.
#![allow(dead_code)]

use std::path::Path;
use std::time::Duration;

use super::{Error, LoadResult};

/// The PERF-15 target, in seconds.
pub const TARGET_SECONDS: f64 = 300.0;

/// The scale factor PERF-15 is defined on.
pub const TARGET_SCALE: &str = "10";

/// `Person` rows by scale factor in LDBC SNB Interactive v1 datagen output
/// (CsvBasic). Persons are the anchor because every other entity count is
/// derived from them, and the person file is the smallest dynamic file to
/// count.
///
/// Matching is within [`PERSON_TOLERANCE`], so only the order of magnitude has
/// to be right to tell SF1 from SF10. A count that matches nothing is reported
/// as unrecognised rather than rounded to the nearest entry.
pub const PERSONS_BY_SCALE: &[(&str, usize)] = &[
    ("0.1", 1_528),
    ("1", 9_892),
    ("3", 24_328),
    ("10", 65_645),
    ("30", 165_430),
    ("100", 448_626),
    ("300", 1_128_066),
];

/// Relative distance from a table entry still taken as that scale factor.
pub const PERSON_TOLERANCE: f64 = 0.05;

/// The scale factor whose person count is within tolerance of `persons`.
pub fn scale_from_persons(persons: usize) -> Option<&'static str> {
    PERSONS_BY_SCALE.iter().find_map(|&(sf, expected)| {
        let d = (persons as f64 - expected as f64).abs() / expected as f64;
        (d <= PERSON_TOLERANCE).then_some(sf)
    })
}

/// The scale factor a directory name claims, as in
/// `social_network-sf10-CsvBasic-LongDateFormatter`. Checked against the data,
/// never trusted on its own: a renamed or mislabelled directory is exactly
/// how the wrong extract gets measured.
pub fn scale_from_dir_name(dir: &Path) -> Option<String> {
    for comp in dir.components().rev() {
        let name = comp.as_os_str().to_string_lossy().to_ascii_lowercase();
        let mut rest = name.as_str();
        while let Some(pos) = rest.find("sf") {
            let preceded_ok = pos == 0 || !rest.as_bytes()[pos - 1].is_ascii_alphanumeric();
            let tail = &rest[pos + 2..];
            let digits: String = tail
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '.')
                .collect();
            let digits = digits.trim_end_matches('.');
            if preceded_ok && !digits.is_empty() {
                return Some(digits.to_string());
            }
            rest = tail;
        }
    }
    None
}

/// Rows in the extract's person file, header excluded.
pub fn count_persons(data_dir: &Path) -> Result<usize, Error> {
    use std::io::BufRead;
    let path = data_dir.join("dynamic/person_0_0.csv");
    let f = std::fs::File::open(&path)
        .map_err(|e| format!("cannot count persons in {}: {}", path.display(), e))?;
    let mut n = 0usize;
    for line in std::io::BufReader::new(f).lines().skip(1) {
        if !line?.is_empty() {
            n += 1;
        }
    }
    Ok(n)
}

/// What the extract is, and whether a run on it may be called PERF-15.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScaleCheck {
    pub persons: usize,
    pub from_persons: Option<&'static str>,
    pub from_dir_name: Option<String>,
}

impl ScaleCheck {
    pub fn new(persons: usize, data_dir: &Path) -> Self {
        Self {
            persons,
            from_persons: scale_from_persons(persons),
            from_dir_name: scale_from_dir_name(data_dir),
        }
    }

    /// The scale factor the run is reported under: the one the data shows.
    pub fn detected(&self) -> Option<&'static str> {
        self.from_persons
    }

    /// `None` if this run is the PERF-15 measurement, else why not.
    pub fn perf15_refusal(&self) -> Option<String> {
        match (self.from_persons, self.from_dir_name.as_deref()) {
            (Some(TARGET_SCALE), None) | (Some(TARGET_SCALE), Some(TARGET_SCALE)) => None,
            (Some(TARGET_SCALE), Some(named)) => Some(format!(
                "the data has the SF10 person count but the directory says SF{named}; \
                 resolve which extract this is before reporting it"
            )),
            (Some(sf), _) => Some(format!(
                "this extract is SF{sf} ({} persons), not SF10; its time-to-ready is \
                 an SF{sf} figure and does not stand in for PERF-15",
                self.persons
            )),
            (None, _) => Some(format!(
                "{} persons matches no known LDBC SNB scale factor",
                self.persons
            )),
        }
    }
}

/// Every timed stage of one time-to-ready run.
pub struct Stages<'a> {
    pub load: &'a LoadResult,
    pub index: Duration,
    pub statistics: Duration,
    pub indexes_built: usize,
}

impl Stages<'_> {
    pub fn total(&self) -> Duration {
        self.load.load_time() + self.index + self.statistics
    }
}

fn rate(n: usize, d: Duration) -> f64 {
    let s = d.as_secs_f64();
    if s > 0.0 {
        n as f64 / s
    } else {
        0.0
    }
}

fn round3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

/// The machine-readable record of a run, one JSON object.
///
/// `sf10_time_to_ready_seconds` is `null` unless the run is the PERF-15
/// measurement, and so is `pass`; `time_to_ready_seconds` and `scale_factor`
/// always say what was measured, so an SF1 run is reported as an SF1 run
/// instead of disappearing.
pub fn report_json(
    stages: &Stages<'_>,
    check: &ScaleCheck,
    parser_threads: usize,
) -> serde_json::Value {
    use serde_json::json;
    let total = stages.total().as_secs_f64();
    let refusal = check.perf15_refusal();
    let eligible = refusal.is_none();
    let l = stages.load;
    let files: Vec<serde_json::Value> = l
        .files
        .iter()
        .map(|f| {
            json!({
                "file": f.file,
                "kind": f.kind,
                "name": f.name,
                "rows": f.rows,
                "skipped": f.skipped,
                "seconds": round3(f.wall.as_secs_f64()),
                "rows_per_second": round3(rate(f.rows, f.wall)),
                "read_parse_busy_seconds": f.split.map(|s| round3(s.read_parse.as_secs_f64())),
                "apply_busy_seconds": f.split.map(|s| round3(s.apply.as_secs_f64())),
            })
        })
        .collect();
    json!({
        "measurement": "sf10_time_to_ready_seconds",
        "sf10_time_to_ready_seconds": if eligible { Some(round3(total)) } else { None },
        "target_seconds": TARGET_SECONDS,
        "pass": if eligible { Some(total <= TARGET_SECONDS) } else { None },
        "perf15_eligible": eligible,
        "perf15_refusal": refusal,
        "time_to_ready_seconds": round3(total),
        "scale_factor": check.detected(),
        "scale_factor_from_dir_name": check.from_dir_name,
        "persons": check.persons,
        "nodes": l.total_nodes,
        "edges": l.total_edges,
        "load_path": l.path.name(),
        "parser_threads": parser_threads,
        "stages_seconds": {
            "load": round3(l.load_time().as_secs_f64()),
            "load_nodes": round3(l.nodes_time.as_secs_f64()),
            "load_multi_value_attrs": round3(l.attrs_time.as_secs_f64()),
            "load_edges": round3(l.edges_time.as_secs_f64()),
            "compact_adjacency": l.compact_time.map(|d| round3(d.as_secs_f64())),
            "index": round3(stages.index.as_secs_f64()),
            "statistics": round3(stages.statistics.as_secs_f64()),
        },
        "indexes_built": stages.indexes_built,
        "nodes_per_second": round3(rate(l.total_nodes, l.nodes_time)),
        "edges_per_second": round3(rate(l.total_edges, l.edges_time)),
        "files": files,
        "engine_version": env!("CARGO_PKG_VERSION"),
    })
}

// The `harness = false` benches that include this compile it under
// `cfg(test)` with every `#[test]` removed, which leaves the imports unused.
#[cfg(test)]
#[allow(unused_imports)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn person_counts_identify_the_scale_factor() {
        assert_eq!(scale_from_persons(9_892), Some("1"));
        assert_eq!(scale_from_persons(65_645), Some("10"));
        assert_eq!(scale_from_persons(66_000), Some("10"));
        assert_eq!(scale_from_persons(40_000), None);
        assert_eq!(scale_from_persons(0), None);
    }

    #[test]
    fn dir_names_are_read_but_only_whole_tokens() {
        let p = PathBuf::from("/d/social_network-sf10-CsvBasic-LongDateFormatter");
        assert_eq!(scale_from_dir_name(&p).as_deref(), Some("10"));
        let p = PathBuf::from("/data/ldbc-sf0.1/social_network-CsvBasic");
        assert_eq!(scale_from_dir_name(&p).as_deref(), Some("0.1"));
        assert_eq!(scale_from_dir_name(&PathBuf::from("/data/csf1x/x")), None);
        assert_eq!(scale_from_dir_name(&PathBuf::from("/data/plain")), None);
    }

    #[test]
    fn only_an_sf10_extract_is_the_perf15_result() {
        let sf10 = ScaleCheck::new(65_645, &PathBuf::from("/d/social_network-sf10-CsvBasic"));
        assert_eq!(sf10.perf15_refusal(), None);
        let unnamed = ScaleCheck::new(65_645, &PathBuf::from("/d/extract"));
        assert_eq!(unnamed.perf15_refusal(), None);

        let sf1 = ScaleCheck::new(9_892, &PathBuf::from("/d/social_network-sf1-CsvBasic"));
        assert!(sf1.perf15_refusal().unwrap().contains("SF1"));

        // Named SF10 but holding SF1 data: the data wins, and it is refused.
        let renamed = ScaleCheck::new(9_892, &PathBuf::from("/d/social_network-sf10-CsvBasic"));
        assert_eq!(renamed.detected(), Some("1"));
        assert!(renamed.perf15_refusal().is_some());

        // SF10 data under an SF1 name: not called PERF-15 until resolved.
        let mislabelled = ScaleCheck::new(65_645, &PathBuf::from("/d/social_network-sf1-CsvBasic"));
        assert!(mislabelled.perf15_refusal().is_some());
    }
}
