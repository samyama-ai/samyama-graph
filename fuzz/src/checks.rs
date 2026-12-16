//! The properties the fuzz targets and the property tests check (#2206).
//!
//! One file, two callers. `fuzz/fuzz_targets/*.rs` call these through the
//! `samyama-fuzz` crate, and `tests/fuzz_properties.rs` includes this file with
//! `#[path]`, so an input the fuzzer finds replays under plain `cargo test`
//! (drop it into `fuzz/regressions/<target>/`) and a property test exercises
//! exactly the code a fuzz target does.
//!
//! Every function takes arbitrary bytes and must **return**: an `Err` from the
//! engine is a correct answer to garbage, a panic is not. The only `assert!`s
//! here are properties of a value the engine itself accepted (the RESP round
//! trip), never of the input.
//!
//! # Known failures
//!
//! [`known`] names the inputs that reach a defect this suite has already found
//! and that is not fixed yet. Each entry is as narrow as the defect, says what
//! it is, and has an `#[ignore]`d test in `tests/fuzz_properties.rs` that
//! reproduces it. They are skipped rather than allowed to fail so the fuzzer
//! keeps looking for the *next* defect instead of rediscovering this one every
//! night; when the defect is fixed, the entry and the `#[ignore]` go together.

use bytes::BytesMut;
use samyama::protocol::RespValue;

/// The key the encrypted-snapshot target imports with. A fixed key, so a
/// crashing input replays; the fuzzer cannot forge a frame under it, so what
/// this reaches is everything before authentication.
pub const SNAPSHOT_KEY: [u8; 32] = [0x5a; 32];

/// Cypher: parse, and plan what parses against an empty store.
///
/// Planning only. Executing arbitrary queries would let the fuzzer find
/// `UNWIND range(1, 1e12)` and report a slow input as a hang.
pub fn cypher(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Ok(query) = samyama::query::parse_query(text) else {
        return;
    };
    let store = samyama::graph::GraphStore::new();
    let _ = samyama::query::executor::planner::QueryPlanner::new().plan(&query, &store);
}

/// SPARQL: parse, and evaluate what parses over an empty RDF store.
pub fn sparql(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if samyama::sparql::SparqlParser::parse(text).is_err() {
        return;
    }
    let engine = samyama::sparql::SparqlEngine::new(samyama::rdf::RdfStore::new());
    let _ = engine.query(text);
}

/// Turtle, N-Triples and RDF/XML: every parser, on the same bytes.
pub fn rdf(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    use samyama::rdf::{RdfFormat, RdfParser};
    for format in [RdfFormat::Turtle, RdfFormat::NTriples, RdfFormat::RdfXml] {
        let _ = RdfParser::parse(text, format);
    }
}

/// RESP framing: decode frames until the decoder stops, and check that every
/// value it returns survives an encode/decode round trip.
pub fn resp(data: &[u8]) {
    if known::resp(data).is_some() {
        return;
    }
    let mut buf = BytesMut::from(data);
    // Each `Ok(Some)` consumes at least one byte, so this terminates; the
    // bound is a guard against that ever stopping being true.
    for _ in 0..=data.len() {
        match RespValue::decode(&mut buf) {
            Ok(Some(value)) => resp_round_trip(&value),
            Ok(None) | Err(_) => break,
        }
    }
}

/// Whether `value` can be written to the wire and read back as itself.
///
/// A simple string or error containing CR or LF cannot: the encoder escapes
/// them (they would end the line), which is deliberate and documented on
/// `escape_line`. Everything else must come back unchanged.
pub fn resp_representable(value: &RespValue) -> bool {
    match value {
        RespValue::SimpleString(s) | RespValue::Error(s) => !s.contains(['\r', '\n']),
        RespValue::Array(items) => items.iter().all(resp_representable),
        _ => true,
    }
}

/// `decode(encode(v)) == v`, consuming exactly the encoding; and no strict
/// prefix of the encoding decodes to anything or consumes a byte, which is
/// what lets the server hold a frame that arrived in two reads.
pub fn resp_round_trip(value: &RespValue) {
    if !resp_representable(value) {
        return;
    }
    let mut wire = Vec::new();
    value
        .encode(&mut wire)
        .expect("encoding into a Vec cannot fail");

    let mut buf = BytesMut::from(&wire[..]);
    let back = RespValue::decode(&mut buf);
    match back {
        Ok(Some(ref v)) => assert_eq!(
            v, value,
            "RESP round trip changed the value; wire: {wire:?}"
        ),
        other => panic!("RESP did not decode its own encoding {wire:?}: {other:?}"),
    }
    assert!(
        buf.is_empty(),
        "decoding {wire:?} left {} byte(s) behind",
        buf.len()
    );

    for cut in 0..wire.len() {
        let mut part = BytesMut::from(&wire[..cut]);
        match RespValue::decode(&mut part) {
            Ok(None) | Err(samyama::protocol::RespError::Incomplete) => {}
            other => panic!(
                "a {cut}-byte prefix of {wire:?} decoded as {other:?}; a frame that has \
                 not fully arrived must wait for the rest"
            ),
        }
        assert_eq!(
            part.len(),
            cut,
            "an incomplete frame must not be consumed: {wire:?}"
        );
    }
}

/// `.sgsnap` import of raw bytes, sniffed as plain or encrypted the way the
/// server sniffs an upload.
pub fn sgsnap(data: &[u8]) {
    if known::sgsnap(data).is_some() {
        return;
    }
    let mut store = samyama::graph::GraphStore::new();
    let _ = samyama::snapshot::import_tenant_maybe_encrypted(&mut store, data, Some(&SNAPSHOT_KEY));
}

/// `.sgsnap` import of `body` as the decompressed JSON lines.
///
/// Raw bytes almost never survive gzip's checks, so [`sgsnap`] alone spends
/// the fuzzer's time on flate2. Compressing first puts it on the importer.
pub fn sgsnap_body(body: &[u8]) {
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(body).expect("gzip into a Vec cannot fail");
    let bytes = gz.finish().expect("gzip into a Vec cannot fail");
    let mut store = samyama::graph::GraphStore::new();
    let _ = samyama::snapshot::import_tenant(&mut store, &bytes[..]);
}

/// Inputs that reach a defect already found and not yet fixed. See the module
/// documentation for why these are skipped and what has to happen to each.
pub mod known {
    /// The RESP header lines at the start of a frame or after a CRLF:
    /// `(type byte, the number that follows)`. Conservative: bytes inside a
    /// bulk payload that happen to look like a header are included, which can
    /// only skip more, never less.
    fn resp_headers(data: &[u8]) -> impl Iterator<Item = (u8, &str)> + '_ {
        (0..data.len()).filter_map(move |i| {
            if i > 0 && !(i >= 2 && &data[i - 2..i] == b"\r\n") {
                return None;
            }
            let kind = data[i];
            if kind != b'$' && kind != b'*' {
                return None;
            }
            let rest = &data[i + 1..];
            let end = rest.windows(2).position(|w| w == b"\r\n")?;
            Some((kind, std::str::from_utf8(&rest[..end]).ok()?))
        })
    }

    /// `Some(reason)` when `data` contains a RESP header that reaches a known
    /// decoder defect.
    pub fn resp(data: &[u8]) -> Option<&'static str> {
        let mut declared_elements: u64 = 0;
        for (kind, number) in resp_headers(data) {
            match kind {
                // KNOWN FAILURE (#2206, R1): `$-2\r\n`. The length is parsed as
                // i64, only -1 is special-cased, and any other negative is cast
                // to usize: `len + 2` overflows (a panic in debug) and in
                // release the slice `buf[..len]` is out of bounds (a panic
                // too). One malformed header from any client panics the
                // connection's task.
                b'$' => {
                    if matches!(number.parse::<i64>(), Ok(n) if n < -1) {
                        return Some("R1: a bulk-string length below -1 panics the decoder");
                    }
                }
                // KNOWN FAILURE (#2206, R2): `*<huge>\r\n`. The array decoder
                // calls `Vec::with_capacity(len)` with the header's length
                // before reading a single element, so a 22-byte header asks for
                // `usize::MAX` elements (a `capacity overflow` panic) and
                // `*100000000\r\n` for gigabytes. Nested headers each reserve
                // while the outer one is still open, so it is their sum that
                // counts. The threshold is where the reservations pass ~24 MB;
                // below it they are merely wasteful.
                b'*' => {
                    if let Ok(n) = number.parse::<u64>() {
                        declared_elements = declared_elements.saturating_add(n);
                    }
                }
                _ => {}
            }
        }
        if declared_elements > 1_000_000 {
            return Some("R2: an array header preallocates its declared length");
        }
        None
    }

    /// The `[u32 LE length]` words of an encrypted snapshot's frames, with
    /// their offsets, walked from the header for as long as the bytes last.
    pub fn encrypted_frame_lengths(data: &[u8]) -> Vec<(usize, u32)> {
        // magic (12) + per-file prefix (8), then `[len][sealed]` repeated.
        const HEADER: usize = 20;
        let mut out = Vec::new();
        if !samyama::snapshot::encryption::looks_encrypted(data) {
            return out;
        }
        let mut at = HEADER;
        while at + 4 <= data.len() {
            let len = u32::from_le_bytes(data[at..at + 4].try_into().expect("4 bytes"));
            out.push((at, len));
            at = at.saturating_add(4).saturating_add(len as usize);
        }
        out
    }

    /// The largest frame [`EncryptingWriter`] writes: 64 KiB of plaintext and
    /// the 16-byte Poly1305 tag.
    ///
    /// [`EncryptingWriter`]: samyama::snapshot::encryption::EncryptingWriter
    pub const MAX_SEALED_FRAME: u32 = 64 * 1024 + 16;

    /// `Some(reason)` when `data` reaches a known snapshot-import defect.
    pub fn sgsnap(data: &[u8]) -> Option<&'static str> {
        // KNOWN FAILURE (#2206, S1): an encrypted snapshot's frame length is
        // trusted before the frame is authenticated. `DecryptingReader`
        // allocates `vec![0u8; len]` for whatever u32 the file holds, so one
        // flipped bit in a length word -- no key needed -- asks for up to
        // 4 GiB before `read_exact` finds the file is short. No writer ever
        // emits a frame over `MAX_SEALED_FRAME`.
        if encrypted_frame_lengths(data)
            .iter()
            .any(|&(_, len)| len > MAX_SEALED_FRAME)
        {
            return Some("S1: an encrypted frame length is allocated before it is authenticated");
        }
        None
    }

    /// The length words of a WAL file, with their offsets, walked from the
    /// start for as long as the bytes last.
    pub fn wal_record_lengths(data: &[u8]) -> Vec<(usize, u32)> {
        const FORMAT_FLAG: u32 = 0x8000_0000;
        let mut out = Vec::new();
        let mut at = 0usize;
        while at + 4 <= data.len() {
            let word = u32::from_le_bytes(data[at..at + 4].try_into().expect("4 bytes"));
            let len = word & !FORMAT_FLAG;
            out.push((at, len));
            at = at.saturating_add(4).saturating_add(len as usize);
        }
        out
    }

    /// `Some(reason)` when a WAL file's bytes reach a known replay defect.
    pub fn wal(data: &[u8]) -> Option<&'static str> {
        // KNOWN FAILURE (#2206, W1): `Wal::replay` does `buf.resize(len, 0)`
        // for the length word it read, before reading the body. A damaged
        // length word -- one flipped bit in the top byte -- makes replay
        // zero-fill up to 2 GiB before `read_exact` finds the file is short
        // and treats it as a torn tail. The threshold is where that passes
        // 16 MiB; no record this engine writes comes near it.
        if wal_record_lengths(data)
            .iter()
            .any(|&(at, len)| len > 16 * 1024 * 1024 && at + 4 + len as usize > data.len())
        {
            return Some("W1: a WAL length word is zero-filled before the body is read");
        }
        None
    }
}
