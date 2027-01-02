//! Parallel parse, serial apply: the first step of ADR-036 (#1662).
//!
//! `GraphStore` mutation is `&mut self`, so the store has one writer by
//! construction and no amount of worker threads on the existing API writes
//! nodes or edges in parallel. What *can* run in parallel is everything before
//! the write: reading the file, splitting lines and fields, parsing integers,
//! building property values and -- for edges -- resolving both LDBC ids to
//! `NodeId`s through the id maps, which are read-only once the node phase is
//! over.
//!
//! So a reader thread pulls the file in chunks of whole lines, parses each
//! chunk with rayon, and hands the parsed rows through a bounded channel to
//! the caller's thread, which applies them with **the same store calls, in the
//! same order** as the serial loader in `mod.rs`. That is what makes the
//! result identical rather than merely equivalent: same `NodeId`s, same
//! `EdgeId`s, same properties, same adjacency. `tests/ldbc_parallel_load.rs`
//! holds the two paths to that.
//!
//! The channel holds at most [`QUEUE_DEPTH`] parsed chunks, so memory stays
//! bounded however far the parser runs ahead of the writer (ADR-036 §3).

// The probes that include `ldbc_common` load serially and use none of this.
#![allow(dead_code)]

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, IsTerminal, Read};
use std::path::Path;
use std::sync::mpsc::sync_channel;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use samyama_sdk::{GraphStore, NodeId, PropertyValue};

use super::{format_num, parse_edge_id, Error};

/// Bytes of input per parsed chunk. Large enough that rayon's split overhead
/// is noise, small enough that [`QUEUE_DEPTH`] chunks in flight stay well
/// under a gigabyte even for `comment_0_0.csv`.
pub const DEFAULT_CHUNK_BYTES: usize = 8 << 20;

/// Parsed chunks the reader may hold ahead of the writer.
pub const QUEUE_DEPTH: usize = 4;

/// Where the time in one file went.
///
/// `read_parse` is reader-thread busy time and `apply` is writer-thread busy
/// time. They overlap, so they do not sum to the file's wall-clock time: if
/// `apply` is close to the wall-clock time the writer is the bottleneck and
/// more parser threads buy nothing, which is the question ADR-036 asks
/// profiling to answer before anything else is built.
#[derive(Debug, Clone, Copy, Default)]
pub struct Split {
    pub read_parse: Duration,
    pub apply: Duration,
}

/// Rows written and rows skipped from one file.
#[derive(Debug, Clone, Copy, Default)]
pub struct Counts {
    pub written: usize,
    pub skipped: usize,
}

/// Read the next run of whole lines, about `chunk_bytes` long.
///
/// `None` at end of file. A chunk always ends on a newline (or at EOF), so no
/// line is split across two chunks.
fn next_chunk(reader: &mut BufReader<File>, chunk_bytes: usize) -> io::Result<Option<String>> {
    let mut buf = Vec::with_capacity(chunk_bytes + 4096);
    reader
        .by_ref()
        .take(chunk_bytes as u64)
        .read_to_end(&mut buf)?;
    if buf.is_empty() {
        return Ok(None);
    }
    if buf.last() != Some(&b'\n') {
        reader.read_until(b'\n', &mut buf)?;
    }
    // `BufRead::lines` -- what the serial path reads with -- fails on invalid
    // UTF-8 as well, so this is the same contract, not a stricter one.
    String::from_utf8(buf)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Open `path` and read its header line, without the line terminator.
fn open_with_header(path: &Path) -> Result<(BufReader<File>, String), Error> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut header = String::new();
    if reader.read_line(&mut header)? == 0 {
        return Err("Empty file".into());
    }
    while header.ends_with('\n') || header.ends_with('\r') {
        header.pop();
    }
    Ok((reader, header))
}

/// Run `parse` over every line of the file on the rayon pool and `apply` over
/// each parsed chunk on the calling thread, in file order.
fn pipeline<R, P, A>(
    mut reader: BufReader<File>,
    chunk_bytes: usize,
    parse: P,
    mut apply: A,
) -> Result<Split, Error>
where
    R: Send,
    P: Fn(&str) -> Result<R, String> + Sync,
    A: FnMut(Vec<R>) -> Result<(), Error>,
{
    let mut split = Split::default();
    let parse = &parse;
    std::thread::scope(|s| -> Result<(), Error> {
        let (tx, rx) = sync_channel::<Result<(Vec<R>, Duration), String>>(QUEUE_DEPTH);
        let reader_thread = s.spawn(move || loop {
            let t = Instant::now();
            let chunk = match next_chunk(&mut reader, chunk_bytes) {
                Ok(Some(c)) => c,
                Ok(None) => break,
                Err(e) => {
                    let _ = tx.send(Err(e.to_string()));
                    break;
                }
            };
            // `par_lines` strips `\n` and `\r\n` exactly as `BufRead::lines`
            // does, and `collect` into a `Vec` keeps line order.
            let parsed: Result<Vec<R>, String> = chunk
                .par_lines()
                .filter(|l| !l.is_empty())
                .map(parse)
                .collect();
            let msg = parsed.map(|rows| (rows, t.elapsed()));
            let failed = msg.is_err();
            // The writer has hung up only if it failed; it reports that.
            if tx.send(msg).is_err() || failed {
                break;
            }
        });
        let mut result = Ok(());
        for msg in rx.iter() {
            match msg {
                Ok((rows, parse_time)) => {
                    split.read_parse += parse_time;
                    let t = Instant::now();
                    if let Err(e) = apply(rows) {
                        result = Err(e);
                        break;
                    }
                    split.apply += t.elapsed();
                }
                Err(e) => {
                    result = Err(e.into());
                    break;
                }
            }
        }
        // Dropping the receiver unblocks a reader waiting on a full channel.
        drop(rx);
        reader_thread
            .join()
            .map_err(|_| "LDBC reader thread panicked")?;
        result
    })?;
    Ok(split)
}

/// [`super::load_nodes`], parsed in parallel and applied serially.
pub fn load_nodes<F>(
    path: &Path,
    label: &str,
    graph: &mut GraphStore,
    id_map: &mut HashMap<i64, NodeId>,
    parse_props: F,
    chunk_bytes: usize,
) -> Result<(Counts, Split), Error>
where
    F: Fn(&[&str], &[&str]) -> Vec<(&'static str, PropertyValue)> + Sync,
{
    if !path.exists() {
        eprintln!("  WARNING: {} not found, skipping", path.display());
        return Ok(Default::default());
    }
    let (reader, header) = open_with_header(path)?;
    let headers: Vec<&str> = header.split('|').collect();
    let id_col = headers
        .iter()
        .position(|h| *h == "id")
        .ok_or_else(|| format!("No 'id' column in {}", path.display()))?;

    let headers = &headers;
    let parse_props = &parse_props;
    let mut count = 0usize;
    let split = pipeline(
        reader,
        chunk_bytes,
        |line| {
            let fields: Vec<&str> = line.split('|').collect();
            if fields.len() <= id_col {
                return Ok(None);
            }
            let ldbc_id: i64 = fields[id_col].parse().map_err(|e| format!("{e}"))?;
            Ok(Some((ldbc_id, parse_props(headers, &fields))))
        },
        |rows| {
            id_map.reserve(rows.len());
            // Exactly the calls, and the order, of the serial loader.
            for (ldbc_id, props) in rows.into_iter().flatten() {
                let node_id = graph.create_node(label);
                for (key, val) in props {
                    let _ = graph.set_node_property("default", node_id, key.to_string(), val);
                }
                let _ = graph.set_node_property(
                    "default",
                    node_id,
                    "id".to_string(),
                    PropertyValue::Integer(ldbc_id),
                );
                id_map.insert(ldbc_id, node_id);
                count += 1;
            }
            if io::stderr().is_terminal() {
                eprint!(
                    "\r  {:16} {:>12} nodes...          ",
                    label,
                    format_num(count)
                );
            }
            Ok(())
        },
    )?;
    Ok((
        Counts {
            written: count,
            skipped: 0,
        },
        split,
    ))
}

/// One parsed edge row.
enum EdgeRow {
    /// Both endpoints resolved.
    Edge(NodeId, NodeId, Vec<(&'static str, PropertyValue)>),
    /// An id that does not parse or names no loaded node.
    Skip,
    /// Fewer than two fields: ignored, and not counted as skipped.
    Short,
}

/// [`super::load_edges`], parsed and resolved in parallel and applied serially.
pub fn load_edges<F>(
    path: &Path,
    edge_type: &str,
    graph: &mut GraphStore,
    src_map: &HashMap<i64, NodeId>,
    tgt_map: &HashMap<i64, NodeId>,
    parse_props: F,
    chunk_bytes: usize,
) -> Result<(Counts, Split), Error>
where
    F: Fn(&[&str], &[&str]) -> Vec<(&'static str, PropertyValue)> + Sync,
{
    if !path.exists() {
        eprintln!("  WARNING: {} not found, skipping", path.display());
        return Ok(Default::default());
    }
    let (reader, header) = open_with_header(path)?;
    let headers: Vec<&str> = header.split('|').collect();

    let headers = &headers;
    let parse_props = &parse_props;
    let mut counts = Counts::default();
    let split = pipeline(
        reader,
        chunk_bytes,
        |line| {
            let fields: Vec<&str> = line.split('|').collect();
            if fields.len() < 2 {
                return Ok(EdgeRow::Short);
            }
            // The id-map lookups are the part of the serial loop that does not
            // need the store, and at SF10 they are two random probes into maps
            // of millions per edge -- so they move here, off the writer.
            let resolve = |s: &str, map: &HashMap<i64, NodeId>| {
                parse_edge_id(s).and_then(|id| map.get(&id).copied())
            };
            Ok(
                match (resolve(fields[0], src_map), resolve(fields[1], tgt_map)) {
                    (Some(s), Some(t)) => EdgeRow::Edge(s, t, parse_props(headers, &fields)),
                    _ => EdgeRow::Skip,
                },
            )
        },
        |rows| {
            for row in rows {
                match row {
                    EdgeRow::Edge(src, tgt, props) => {
                        match graph.create_edge(src, tgt, edge_type) {
                            Ok(edge_id) => {
                                graph.set_edge_properties_sparse(edge_id, props);
                                counts.written += 1;
                            }
                            Err(_) => counts.skipped += 1,
                        }
                    }
                    EdgeRow::Skip => counts.skipped += 1,
                    EdgeRow::Short => {}
                }
            }
            if counts.written > 0 && io::stderr().is_terminal() {
                eprint!(
                    "\r  {:42} {:>12} edges...          ",
                    edge_type,
                    format_num(counts.written)
                );
            }
            Ok(())
        },
    )?;
    if counts.skipped > 0 {
        eprintln!(
            "  (skipped {} rows for {})",
            format_num(counts.skipped),
            edge_type
        );
    }
    Ok((counts, split))
}
