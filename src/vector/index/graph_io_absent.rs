//! Stands in for `graph_io` in a build without the `hnsw` feature: there is no
//! graph to write, and one written by another build is refused, which is the
//! caller's cue to rebuild from the vector list.

use super::{DistanceMetric, HnswParams, Quantization, VectorError, VectorIndex, VectorResult};
use std::path::Path;

/// The names stay known, so a checkpoint another build wrote is still tidied.
pub(crate) const GRAPH_SUFFIXES: [&str; 3] = [
    ".topology.ids",
    ".topology.hnsw.graph",
    ".topology.hnsw.data",
];

impl VectorIndex {
    pub(crate) fn dump_graph(&self, _dir: &Path, _name: &str) -> VectorResult<()> {
        Ok(())
    }

    pub(crate) fn load_graph(
        _dir: &Path,
        _name: &str,
        _dimensions: usize,
        _metric: DistanceMetric,
        _quantization: Quantization,
        _params: HnswParams,
    ) -> VectorResult<Self> {
        Err(VectorError::IndexError(
            "this build cannot read an HNSW graph: it was compiled without the `hnsw` feature".into(),
        ))
    }
}
