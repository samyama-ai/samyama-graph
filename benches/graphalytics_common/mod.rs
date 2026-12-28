//! LDBC Graphalytics edge-list dataset loader.
//!
//! Parses the standard Graphalytics file format:
//!   - Vertex file:  one vertex ID per line
//!   - Edge file:    "source|target" or "source|target|weight" per line
//!     (also supports space-delimited, as used by official example datasets)
//!
//! Builds a `samyama_graph_algorithms::GraphView` directly without going through
//! the main GraphStore, so the benchmark measures pure algorithm time.

use samyama_graph_algorithms::GraphView;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

/// Metadata about a loaded graph.
pub struct GraphInfo {
    pub name: String,
    pub directed: bool,
    pub vertex_count: usize,
    pub edge_count: usize,
}

/// Result of loading a Graphalytics dataset.
pub struct LoadedGraph {
    pub view: GraphView,
    pub info: GraphInfo,
}

/// Algorithm parameters parsed from a `.properties` file.
#[derive(Default)]
pub struct DatasetProperties {
    pub directed: Option<bool>,
    pub bfs_source: Option<u64>,
    pub sssp_source: Option<u64>,
    pub pr_damping: Option<f64>,
    pub pr_iterations: Option<usize>,
    pub cdlp_max_iterations: Option<usize>,
    /// `meta.vertices` and `meta.edges`: the counts the dataset's class is
    /// computed from (ALGO-08, #1687).
    pub vertices: Option<u64>,
    pub edges: Option<u64>,
    /// `algorithms`: the algorithms this dataset defines, upper-cased (`BFS`,
    /// `PR`, ...). An unweighted graph lists no `SSSP`: it has no reference
    /// output for it, and that is not a failure.
    pub algorithms: Option<Vec<String>>,
}


/// Parse a Graphalytics `.properties` file for algorithm parameters.
pub fn parse_properties(path: &Path) -> DatasetProperties {
    let mut props = DatasetProperties::default();

    let file = match File::open(path) {
        Ok(f) => f,
        Err(_) => return props,
    };

    let reader = BufReader::new(file);
    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        let line = line.trim().to_string();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            let value = value.trim();

            if key.ends_with(".directed") {
                props.directed = value.parse().ok();
            } else if key.ends_with(".bfs.source-vertex") {
                props.bfs_source = value.parse().ok();
            } else if key.ends_with(".sssp.source-vertex") {
                props.sssp_source = value.parse().ok();
            } else if key.ends_with(".pr.damping-factor") {
                props.pr_damping = value.parse().ok();
            } else if key.ends_with(".pr.num-iterations") {
                props.pr_iterations = value.parse().ok();
            } else if key.ends_with(".cdlp.max-iterations") {
                props.cdlp_max_iterations = value.parse().ok();
            } else if key.ends_with(".meta.vertices") {
                props.vertices = value.parse().ok();
            } else if key.ends_with(".meta.edges") {
                props.edges = value.parse().ok();
            } else if key.ends_with(".algorithms") {
                props.algorithms = Some(
                    value
                        .split(',')
                        .map(|a| a.trim().to_uppercase())
                        .filter(|a| !a.is_empty())
                        .collect(),
                );
            }
        }
    }

    props
}

/// Load expected validation output for an algorithm.
/// Returns a map from vertex ID to the expected value string.
pub fn load_validation(data_dir: &Path, dataset: &str, algo: &str) -> Option<HashMap<u64, String>> {
    // Try: <data_dir>/<dataset>/<dataset>-<ALGO>
    let dataset_dir = data_dir.join(dataset);
    let path = dataset_dir.join(format!("{}-{}", dataset, algo));

    if !path.exists() {
        return None;
    }

    let file = File::open(&path).ok()?;
    let reader = BufReader::new(file);
    let mut result = HashMap::new();

    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() >= 2 {
            if let Ok(id) = parts[0].parse::<u64>() {
                result.insert(id, parts[1].to_string());
            }
        }
    }

    if result.is_empty() {
        None
    } else {
        Some(result)
    }
}

/// Load a Graphalytics dataset from vertex and edge files.
///
/// The vertex file contains one vertex ID (u64) per line.
/// The edge file contains rows: `source|target[|weight]` or `source target [weight]`.
///
/// If `directed` is false, each edge is stored in both directions.
pub fn load_graphalytics_dataset(
    vertex_path: &Path,
    edge_path: &Path,
    directed: bool,
    dataset_name: &str,
) -> Result<LoadedGraph, Box<dyn std::error::Error>> {
    // ── Phase 1: Load vertices ──────────────────────────────────────────
    let mut node_ids: Vec<u64> = Vec::new();

    if vertex_path.exists() {
        let file = File::open(vertex_path)?;
        let reader = BufReader::new(file);
        for line_result in reader.lines() {
            let line = line_result?;
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with('%') {
                continue;
            }
            let id: u64 = line
                .parse()
                .map_err(|e| format!("Failed to parse vertex ID '{}': {}", line, e))?;
            node_ids.push(id);
        }
    }

    // ── Phase 2: Load edges ─────────────────────────────────────────────
    struct RawEdge {
        source: u64,
        target: u64,
        weight: f64,
    }

    let mut raw_edges: Vec<RawEdge> = Vec::new();
    let mut has_weights = false;

    if edge_path.exists() {
        let file = File::open(edge_path)?;
        let reader = BufReader::new(file);
        for line_result in reader.lines() {
            let line = line_result?;
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with('%') {
                continue;
            }

            // Try pipe delimiter first, then whitespace
            let parts: Vec<&str> = if line.contains('|') {
                line.split('|').collect()
            } else {
                line.split_whitespace().collect()
            };

            if parts.len() < 2 {
                continue;
            }

            let source: u64 = parts[0]
                .parse()
                .map_err(|e| format!("Failed to parse source ID '{}': {}", parts[0], e))?;
            let target: u64 = parts[1]
                .parse()
                .map_err(|e| format!("Failed to parse target ID '{}': {}", parts[1], e))?;

            let weight = if parts.len() >= 3 {
                has_weights = true;
                parts[2].parse::<f64>().unwrap_or(1.0)
            } else {
                1.0
            };

            raw_edges.push(RawEdge {
                source,
                target,
                weight,
            });
        }
    }

    // ── Phase 3: Discover all vertex IDs ────────────────────────────────
    // If vertex file was empty or missing, infer vertices from edges.
    if node_ids.is_empty() {
        let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
        for e in &raw_edges {
            seen.insert(e.source);
            seen.insert(e.target);
        }
        node_ids = seen.into_iter().collect();
        node_ids.sort();
    }

    // ── Phase 4: Build index mappings ───────────────────────────────────
    let node_count = node_ids.len();
    let mut node_to_index: HashMap<u64, usize> = HashMap::with_capacity(node_count);
    let mut index_to_node: Vec<u64> = Vec::with_capacity(node_count);

    for (idx, &nid) in node_ids.iter().enumerate() {
        node_to_index.insert(nid, idx);
        index_to_node.push(nid);
    }

    // ── Phase 5: Build adjacency lists ──────────────────────────────────
    let mut outgoing: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    let mut incoming: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    let mut weights_out: Vec<Vec<f64>> = if has_weights {
        vec![Vec::new(); node_count]
    } else {
        Vec::new()
    };

    let mut edge_count = 0usize;

    for e in &raw_edges {
        let Some(&src_idx) = node_to_index.get(&e.source) else {
            continue;
        };
        let Some(&tgt_idx) = node_to_index.get(&e.target) else {
            continue;
        };

        outgoing[src_idx].push(tgt_idx);
        incoming[tgt_idx].push(src_idx);
        if has_weights {
            weights_out[src_idx].push(e.weight);
        }
        edge_count += 1;

        if !directed {
            // Add reverse edge for undirected graphs
            outgoing[tgt_idx].push(src_idx);
            incoming[src_idx].push(tgt_idx);
            if has_weights {
                weights_out[tgt_idx].push(e.weight);
            }
            edge_count += 1;
        }
    }

    // ── Phase 6: Build GraphView via from_adjacency_list ────────────────
    let weight_vecs = if has_weights { Some(weights_out) } else { None };

    let view = GraphView::from_adjacency_list(
        node_count,
        index_to_node,
        node_to_index,
        outgoing,
        incoming,
        weight_vecs,
    );

    let info = GraphInfo {
        name: dataset_name.to_string(),
        directed,
        vertex_count: node_count,
        edge_count,
    };

    Ok(LoadedGraph { view, info })
}

/// Attempt to auto-detect whether a dataset is directed or undirected
/// based on the dataset name convention or properties file.
pub fn is_directed(dataset_name: &str) -> bool {
    let lower = dataset_name.to_lowercase();
    if lower.contains("undirected") {
        false
    } else if lower.contains("directed") {
        true
    } else {
        // Known S-size datasets from LDBC Graphalytics
        match dataset_name {
            "datagen-7_5-fb" | "datagen-7_6-fb" | "datagen-8_0-fb" | "datagen-8_1-fb"
            | "datagen-8_4-fb" | "datagen-8_5-fb" | "datagen-8_9-fb" | "datagen-9_0-fb"
            | "datagen-9_1-fb" | "datagen-9_4-fb" | "dota-league" | "graph500-22"
            | "graph500-23" | "graph500-24" | "graph500-25" | "graph500-26" => false,
            // wiki-Talk, cit-Patents, twitter-*, kgs, etc. are directed
            _ => true,
        }
    }
}

/// Find the vertex, edge, and properties file paths for a given dataset.
///
/// Looks for standard Graphalytics naming:
///   - `<dataset>.v`  or `<dataset>.vertices`
///   - `<dataset>.e`  or `<dataset>.edges`
///   - `<dataset>.properties`
pub fn find_dataset_files(
    data_dir: &Path,
    dataset: &str,
) -> Result<(std::path::PathBuf, std::path::PathBuf), Box<dyn std::error::Error>> {
    let dataset_dir = data_dir.join(dataset);

    // Try inside a subdirectory named after the dataset
    let candidates_v = [
        dataset_dir.join(format!("{}.v", dataset)),
        dataset_dir.join(format!("{}.vertices", dataset)),
        // Also try directly in data_dir
        data_dir.join(format!("{}.v", dataset)),
        data_dir.join(format!("{}.vertices", dataset)),
    ];

    let candidates_e = [
        dataset_dir.join(format!("{}.e", dataset)),
        dataset_dir.join(format!("{}.edges", dataset)),
        data_dir.join(format!("{}.e", dataset)),
        data_dir.join(format!("{}.edges", dataset)),
    ];

    let vertex_path = candidates_v
        .iter()
        .find(|p| p.exists())
        .cloned()
        .ok_or_else(|| {
            format!(
                "Vertex file not found. Tried:\n  {}",
                candidates_v
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join("\n  ")
            )
        })?;

    let edge_path = candidates_e
        .iter()
        .find(|p| p.exists())
        .cloned()
        .ok_or_else(|| {
            format!(
                "Edge file not found. Tried:\n  {}",
                candidates_e
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join("\n  ")
            )
        })?;

    Ok((vertex_path, edge_path))
}

/// Find the properties file for a dataset (if it exists).
pub fn find_properties_file(data_dir: &Path, dataset: &str) -> Option<std::path::PathBuf> {
    let candidates = [
        data_dir
            .join(dataset)
            .join(format!("{}.properties", dataset)),
        data_dir.join(format!("{}.properties", dataset)),
    ];
    candidates.iter().find(|p| p.exists()).cloned()
}

// ============================================================================
// FORMATTING HELPERS
// ============================================================================

pub fn format_num(n: usize) -> String {
    let s = n.to_string();
    let mut result = String::new();
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(ch);
    }
    result.chars().rev().collect()
}

pub fn format_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs_f64();
    if secs < 0.001 {
        format!("{:.0}us", secs * 1_000_000.0)
    } else if secs < 1.0 {
        format!("{:.2}ms", secs * 1000.0)
    } else {
        format!("{:.3}s", secs)
    }
}

// ============================================================================
// SCALE AND SIZE CLASS (ALGO-08, #1687)
// ============================================================================

/// The LDBC Graphalytics size classes and their scale ranges `[from, to)`.
///
/// Graphalytics defines a graph's *scale* as `log10(vertices + edges)`,
/// rounded to one decimal, and groups scales into classes half a decade wide.
/// The class is computed from the dataset, never taken from its name or from a
/// hand-kept list: the list this runner used to call "S" held one S graph, one
/// XS and one 2XS.
pub const SIZE_CLASSES: &[(&str, f64, f64)] = &[
    ("2XS", 6.5, 7.0),
    ("XS", 7.0, 7.5),
    ("S", 7.5, 8.0),
    ("M", 8.0, 8.5),
    ("L", 8.5, 9.0),
    ("XL", 9.0, 9.5),
    ("2XL", 9.5, 10.0),
];

/// A graph's Graphalytics scale: `log10(vertices + edges)` to one decimal.
pub fn scale(vertices: u64, edges: u64) -> f64 {
    let raw = ((vertices + edges).max(1) as f64).log10();
    (raw * 10.0).round() / 10.0
}

/// The size class of a scale, or `None` below 2XS (the example graphs) or
/// above 2XL.
pub fn size_class(scale: f64) -> Option<&'static str> {
    // Compared in tenths, so 7.5 is S and not, by a rounding error, XS.
    let tenths = (scale * 10.0).round() as i64;
    SIZE_CLASSES
        .iter()
        .find(|(_, from, to)| {
            tenths >= (from * 10.0).round() as i64 && tenths < (to * 10.0).round() as i64
        })
        .map(|(name, _, _)| *name)
}

/// The position of a class name in [`SIZE_CLASSES`], case-insensitive.
pub fn class_rank(class: &str) -> Option<usize> {
    SIZE_CLASSES
        .iter()
        .position(|(name, _, _)| name.eq_ignore_ascii_case(class))
}

/// The largest class covered: the largest class in which at least one dataset
/// ran and every dataset of that class validated every algorithm it defines.
///
/// `runs` holds `(class, validated)` per dataset; a dataset with no class (an
/// example graph) covers nothing. A class with one failing dataset is not
/// covered, however many others pass, so the answer cannot be bought by
/// running more of the graphs that work.
pub fn scale_covered(runs: &[(Option<&str>, bool)]) -> Option<&'static str> {
    SIZE_CLASSES
        .iter()
        .rev()
        .map(|(name, _, _)| *name)
        .find(|name| {
            let of_class: Vec<bool> = runs
                .iter()
                .filter(|(c, _)| *c == Some(*name))
                .map(|(_, ok)| *ok)
                .collect();
            !of_class.is_empty() && of_class.iter().all(|ok| *ok)
        })
}

// ============================================================================
// REPEATED TIMINGS (EVAL-11, #1010)
// ============================================================================

/// Every timing of one algorithm over `--runs` runs, in run order.
///
/// A single number cannot be weighed: a median of one run and a median of
/// three are different claims, and a report that keeps only the middle value
/// cannot tell them apart. This keeps every run, so the report can state how
/// many runs there were and how far apart they landed (EVAL-11, #1010).
#[derive(Debug, Clone, PartialEq)]
pub struct Timings(Vec<std::time::Duration>);

impl Timings {
    /// The timings of at least one run; `None` for none, which is not a
    /// measurement.
    pub fn new(samples: Vec<std::time::Duration>) -> Option<Self> {
        if samples.is_empty() { None } else { Some(Self(samples)) }
    }

    /// How many runs were timed.
    pub fn n(&self) -> usize {
        self.0.len()
    }

    pub fn min(&self) -> std::time::Duration {
        *self.0.iter().min().expect("Timings is never empty")
    }

    pub fn max(&self) -> std::time::Duration {
        *self.0.iter().max().expect("Timings is never empty")
    }

    /// The middle timing; with an even count, the mean of the two middle
    /// ones, as Python's `statistics.median` computes it.
    pub fn median(&self) -> std::time::Duration {
        let mut sorted = self.0.clone();
        sorted.sort();
        let mid = sorted.len() / 2;
        if sorted.len() % 2 == 1 {
            sorted[mid]
        } else {
            (sorted[mid - 1] + sorted[mid]) / 2
        }
    }

    /// Every timing, in run order.
    pub fn samples(&self) -> &[std::time::Duration] {
        &self.0
    }

    /// `n=3, min 1.20ms, max 1.31ms`; a single run says `n=1` and no range,
    /// because one run has none.
    pub fn describe(&self) -> String {
        if self.n() == 1 {
            "n=1".to_string()
        } else {
            format!(
                "n={}, min {}, max {}",
                self.n(),
                format_duration(self.min()),
                format_duration(self.max()),
            )
        }
    }
}

/// Run `f` `runs` times, timing each run on its own, and return the last
/// run's result with every timing.
///
/// Each result is dropped outside the timed window, so freeing a large answer
/// is not counted as part of computing the next one.
pub fn timed<T>(runs: usize, mut f: impl FnMut() -> T) -> (T, Timings) {
    assert!(runs > 0, "runs must be at least 1");
    let mut samples = Vec::with_capacity(runs);
    let mut last = None;
    for _ in 0..runs {
        let start = std::time::Instant::now();
        let out = f();
        samples.push(start.elapsed());
        last = Some(out);
    }
    (
        last.expect("runs > 0"),
        Timings::new(samples).expect("runs > 0"),
    )
}

/// The value of `--runs`: 1 when absent, otherwise a positive whole number.
pub fn parse_runs(arg: Option<&str>) -> Result<usize, String> {
    match arg {
        None => Ok(1),
        Some(s) => match s.trim().parse::<usize>() {
            Ok(0) => Err("--runs must be at least 1: zero runs measure nothing".to_string()),
            Ok(n) => Ok(n),
            Err(_) => Err(format!("--runs must be a positive whole number, not {s:?}")),
        },
    }
}
