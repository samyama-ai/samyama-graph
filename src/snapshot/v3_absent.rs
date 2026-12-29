//! `.sgsnap` v3 in a build without the `arrow` feature (the Edge build, #1623).
//!
//! v3 stores the graph as Parquet ([`v3`](https://github.com/samyama-ai/samyama-graph/blob/dev/src/snapshot/v3.rs)),
//! and this build has no Parquet code. It still *recognises* a v3 file, so
//! reading one is refused by name rather than misread as a gzip v2 stream,
//! and writing one is refused the same way. v2 is unaffected.

use std::io::{Read, Write};

use super::{ExportStats, SnapshotHeader};
use crate::graph::GraphStore;

/// The format version a v3 file carries in its header.
pub const VERSION: u32 = 3;

/// The archive member a v3 file starts with.
pub const MANIFEST_NAME: &str = "manifest.json";

fn refusal(what: &str) -> Box<dyn std::error::Error> {
    format!(
        "{what} a .sgsnap v3 (Parquet) snapshot is not in this build: it was built without the \
         `arrow` feature, as the Edge build is; use a v2 snapshot, or a build with default features"
    )
    .into()
}

/// Is `head` -- the first bytes of a file, at least 512 of them when there are
/// that many -- a v3 snapshot? The same test the full build makes: a ustar
/// archive whose first member is the manifest.
pub fn looks_like_v3(head: &[u8]) -> bool {
    head.len() >= 265
        && &head[257..262] == b"ustar"
        && head[..100].split(|&b| b == 0).next() == Some(MANIFEST_NAME.as_bytes())
}

/// Refused: writing v3 needs Parquet.
pub fn export_with(
    _store: &GraphStore,
    _writer: impl Write,
    _include_agent_memory: bool,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    Err(refusal("writing"))
}

/// Refused: writing v3 needs Parquet.
pub fn export_with_catalog(
    _store: &GraphStore,
    _writer: impl Write,
    _include_agent_memory: bool,
    _catalog: Option<&super::verify::QueryCatalog>,
) -> Result<ExportStats, Box<dyn std::error::Error>> {
    Err(refusal("writing"))
}

/// Refused: editing a v3 header rewrites the archive, which needs its reader.
pub fn edit_header(
    _reader: impl Read,
    _writer: impl Write,
    _edit: impl FnOnce(
        &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<SnapshotHeader, Box<dyn std::error::Error>> {
    Err(refusal("editing"))
}

/// Never constructed: [`LineReader::new`] refuses, so a v3 file is not read.
pub struct LineReader<R>(std::marker::PhantomData<R>);

impl<R: Read> LineReader<R> {
    pub fn new(_reader: R) -> std::io::Result<Self> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            refusal("reading").to_string(),
        ))
    }
}

impl<R: Read> Read for LineReader<R> {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        unreachable!("LineReader::new refuses in a build without `arrow`")
    }
}
