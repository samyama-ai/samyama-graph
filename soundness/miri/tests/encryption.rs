//! `src/snapshot/encryption.rs` under Miri (#2206): its own unit tests, which
//! the `#[path]` include brings along, plus the cases around the one `unsafe`
//! block -- `EncryptingWriter::finish` moves `inner` out with `ptr::read` and
//! then `mem::forget`s the writer.

#[path = "../../../src/snapshot/encryption.rs"]
#[allow(dead_code)]
mod encryption;

use encryption::{DecryptingReader, EncryptingWriter};
use std::io::{Read, Write};

const KEY: [u8; 32] = [9; 32];

fn open(sealed: &[u8]) -> Vec<u8> {
    let mut r = DecryptingReader::new(&sealed[12..], &KEY, &sealed[..12]).expect("header");
    let mut out = Vec::new();
    r.read_to_end(&mut out).expect("authentic");
    out
}

#[test]
fn finish_moves_out_an_inner_writer_that_owns_heap_memory() {
    // `Vec<u8>` as the inner writer: if `ptr::read` + `forget` duplicated or
    // dropped it, Miri reports a double free or a use after free here.
    let mut w = EncryptingWriter::new(Vec::with_capacity(7), &KEY).unwrap();
    w.write_all(b"rows").unwrap();
    let sealed = w.finish().unwrap();
    assert_eq!(open(&sealed), b"rows");
}

#[test]
fn finish_after_writes_that_fill_a_frame_exactly() {
    let data = vec![1u8; 64 * 1024];
    let mut w = EncryptingWriter::new(Vec::new(), &KEY).unwrap();
    w.write_all(&data).unwrap();
    let sealed = w.finish().unwrap();
    assert_eq!(open(&sealed), data);
}

#[test]
#[ignore = "known failure M1 (#2206): finish() with nothing written leaks the frame buffer"]
fn known_m1_finish_with_nothing_written_frees_the_frame_buffer() {
    // KNOWN FAILURE (#2206, M1). `new` reserves `Vec::with_capacity(FRAME)`
    // (64 KiB) for the frame buffer. `finish` only `take`s that buffer when it
    // is non-empty, and then `mem::forget(self)` forgets the writer -- so when
    // nothing was written, the 64 KiB reservation is never freed. Miri's leak
    // check reports it at exit, failing the whole binary, which is why this is
    // ignored rather than left to fail: `cargo miri test -- --ignored` runs it.
    let w = EncryptingWriter::new(Vec::new(), &KEY).unwrap();
    let sealed = w.finish().unwrap();
    assert!(open(&sealed).is_empty());
}
