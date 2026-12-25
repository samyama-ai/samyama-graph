//! Frame-of-reference bit-packed storage for dense integer and date columns,
//! with a zone map per block (#2489).
//!
//! A dense `Int` or `DateTime` column used to hold a `Vec<i64>`: eight bytes a
//! row whatever the values were. An `age` between 0 and 120 and a
//! `creationDate` inside a few days of its neighbours both paid for 64 bits.
//!
//! Here the dense span is cut into blocks of [`BLOCK_ROWS`] rows. Each block
//! stores a reference value and a bit width, and every row as its offset from
//! the reference in that many bits. The width is a power of two (0, 1, 2, 4,
//! 8, 16, 32 or 64), so a lane never straddles a `u64` word and a read is one
//! shift and one mask. A block whose rows all hold the same value takes no
//! words at all.
//!
//! A write that does not fit its block's frame widens that one block in place:
//! the block is re-encoded at the narrowest width that holds every present
//! value plus the new one. Other blocks are untouched. Widths only double, so
//! a block is re-encoded at most a handful of times during a load.
//!
//! Each block also carries a zone map: the smallest and largest value present
//! and how many rows are present. A range scan skips every block whose zone
//! does not meet the range ([`IntData::for_each_in_range`]), and `MIN`/`MAX`
//! read the zones rather than the rows ([`IntData::min_max`]).
//!
//! # Zones are bounds, and say when they are exact
//!
//! Overwriting or removing a block's smallest or largest value could make the
//! zone exact again only by decoding the whole block, and doing that on every
//! such write makes `SET n.x = n.x + 1` over a column quadratic per block. So
//! the zone is left wide and marked inexact instead. A wide zone is still a
//! correct filter -- it can only make a scan look at a block it could have
//! skipped -- and `min_max` decodes the inexact blocks rather than trusting
//! them. The next re-encode of the block makes its zone exact again.
//!
//! # What decides dense or sparse
//!
//! Unchanged by this module: the same [`dense_is_smaller`] rule as the other
//! columns, at eight bytes an element. A packed slot is never larger than a
//! `Vec<i64>` slot, so the rule is conservative here; lowering the break-even
//! fill to match the packed width is left for later.

use super::columnar::{bit, clear_bit, dense_is_smaller, set_bit, PROMOTE_MIN_ENTRIES};
use rustc_hash::FxHashMap;

/// Rows per block. A zone map entry and a frame are kept per block.
pub const BLOCK_ROWS: usize = 1024;

/// Presence words per block, at one bit a row.
const BLOCK_PRESENT_WORDS: usize = BLOCK_ROWS / 64;

/// The element size the dense-or-sparse rule is asked about. See the module
/// docs: the unpacked size, so the decision is the one an `i64` column made.
const DECIDE_ELEM_BYTES: usize = std::mem::size_of::<i64>();

/// What one block's zone map says about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Zone {
    /// No present value is smaller. Equal to one when `exact`.
    pub min: i64,
    /// No present value is larger. Equal to one when `exact`.
    pub max: i64,
    /// Present rows in the block.
    pub present: usize,
    /// Whether `min` and `max` are values present in the block, rather than
    /// only bounds on them.
    pub exact: bool,
}

#[derive(Debug, Clone)]
struct Block {
    /// The value an all-zero lane decodes to.
    reference: i64,
    /// Zone map lower bound.
    min: i64,
    /// Zone map upper bound.
    max: i64,
    /// `BLOCK_ROWS * width` bits. Empty when `width` is 0.
    words: Box<[u64]>,
    /// Present rows, at most `BLOCK_ROWS`.
    count: u16,
    /// Bits a lane: 0, 1, 2, 4, 8, 16, 32 or 64.
    width: u8,
    /// Whether `min` and `max` are present values rather than bounds.
    exact: bool,
}

#[inline]
fn lane_mask(width: u8) -> u64 {
    if width >= 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    }
}

/// The narrowest supported width that holds offsets `0..=range`.
fn width_for(range: u64) -> u8 {
    if range == 0 {
        return 0;
    }
    let bits = 64 - range.leading_zeros();
    bits.next_power_of_two() as u8
}

/// `hi - lo` as an unsigned distance. Never overflows: the distance between
/// two `i64`s fits in a `u64`.
#[inline]
fn distance(lo: i64, hi: i64) -> u64 {
    (hi as i128 - lo as i128) as u64
}

/// The presence words covering block `b`.
#[inline]
fn block_present(present: &[u64], b: usize) -> &[u64] {
    let start = (b * BLOCK_PRESENT_WORDS).min(present.len());
    let end = ((b + 1) * BLOCK_PRESENT_WORDS).min(present.len());
    &present[start..end]
}

impl Block {
    fn empty() -> Self {
        Block {
            reference: 0,
            min: i64::MAX,
            max: i64::MIN,
            words: Box::default(),
            count: 0,
            width: 0,
            exact: true,
        }
    }

    /// A block holding one value, at width 0.
    fn single(v: i64) -> Self {
        Block {
            reference: v,
            min: v,
            max: v,
            words: Box::default(),
            count: 0,
            width: 0,
            exact: true,
        }
    }

    #[inline]
    fn decode(&self, i: usize) -> i64 {
        if self.width == 0 {
            return self.reference;
        }
        let bit = i * self.width as usize;
        let off = (self.words[bit >> 6] >> (bit & 63)) & lane_mask(self.width);
        self.reference.wrapping_add(off as i64)
    }

    /// Decode every lane into `out`. An absent lane decodes to some value
    /// inside the frame; only the presence bits say which rows are real.
    fn decode_all(&self, out: &mut [i64; BLOCK_ROWS]) {
        if self.width == 0 {
            out.fill(self.reference);
            return;
        }
        let width = self.width as usize;
        let mask = lane_mask(self.width);
        for (lanes, &word) in out.chunks_exact_mut(64 / width).zip(self.words.iter()) {
            for (i, slot) in lanes.iter_mut().enumerate() {
                *slot = self.reference.wrapping_add(((word >> (i * width)) & mask) as i64);
            }
        }
    }

    /// Write `v`'s offset into lane `i`. The caller has made sure it fits.
    #[inline]
    fn encode(&mut self, i: usize, v: i64) {
        if self.width == 0 {
            debug_assert_eq!(v, self.reference, "a width-0 block holds one value");
            return;
        }
        let bit = i * self.width as usize;
        let shift = bit & 63;
        let mask = lane_mask(self.width) << shift;
        let off = v.wrapping_sub(self.reference) as u64;
        let word = &mut self.words[bit >> 6];
        *word = (*word & !mask) | ((off << shift) & mask);
    }

    #[inline]
    fn fits(&self, v: i64) -> bool {
        let off = v as i128 - self.reference as i128;
        off >= 0 && off as u128 <= lane_mask(self.width) as u128
    }

    /// The exact zone, decoding the block if its stored one is only a bound.
    fn exact_bounds(&self, present: &[u64]) -> Option<(i64, i64)> {
        if self.count == 0 {
            return None;
        }
        if self.exact {
            return Some((self.min, self.max));
        }
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for i in 0..BLOCK_ROWS {
            if bit(present, i) {
                let v = self.decode(i);
                lo = lo.min(v);
                hi = hi.max(v);
            }
        }
        Some((lo, hi))
    }

    /// Re-encode at the narrowest width holding every present value and
    /// `incoming`, which the caller writes next. Makes the zone exact.
    fn widen(&mut self, present: &[u64], incoming: i64) {
        let mut values = [0i64; BLOCK_ROWS];
        let mut lo = incoming;
        let mut hi = incoming;
        for (i, slot) in values.iter_mut().enumerate() {
            if bit(present, i) {
                let v = self.decode(i);
                *slot = v;
                lo = lo.min(v);
                hi = hi.max(v);
            }
        }
        self.reference = lo;
        self.width = width_for(distance(lo, hi));
        self.words = vec![0u64; BLOCK_PRESENT_WORDS * self.width as usize].into_boxed_slice();
        // Absent lanes stay zero, which decodes to the reference: a value
        // inside the frame, as an absent lane's always is.
        for (i, &v) in values.iter().enumerate() {
            if bit(present, i) {
                self.encode(i, v);
            }
        }
        self.min = lo;
        self.max = hi;
        self.exact = true;
    }
}

/// A dense integer span, bit-packed a block at a time.
///
/// Rows `base .. base + span`, with a presence bit per row so that an absent
/// row reads as absent rather than as the block's reference value.
#[derive(Debug, Clone)]
pub struct PackedInts {
    base: usize,
    span: usize,
    blocks: Vec<Block>,
    /// One bit per slot, `present[i / 64] & (1 << (i % 64))`.
    present: Vec<u64>,
    /// Present slots, kept rather than counted for the same reason as in
    /// `ColumnData::Dense`.
    count: usize,
}

impl PackedInts {
    /// An empty span `base .. base + span`.
    pub fn with_span(base: usize, span: usize) -> Self {
        let mut p = PackedInts {
            base,
            span: 0,
            blocks: Vec::new(),
            present: Vec::new(),
            count: 0,
        };
        p.grow_to(span);
        p
    }

    pub fn base(&self) -> usize {
        self.base
    }

    /// Slots covered, present or not.
    pub fn span(&self) -> usize {
        self.span
    }

    /// Present slots.
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[inline]
    fn slot(&self, idx: usize) -> Option<usize> {
        let slot = idx.checked_sub(self.base)?;
        (slot < self.span).then_some(slot)
    }

    #[inline]
    pub fn get(&self, idx: usize) -> Option<i64> {
        let slot = self.slot(idx)?;
        if !bit(&self.present, slot) {
            return None;
        }
        Some(self.blocks[slot / BLOCK_ROWS].decode(slot % BLOCK_ROWS))
    }

    /// Extend the span upward to `new_span` slots. Never shrinks.
    ///
    /// `Vec::resize` reserves geometrically, so extending by one row at a
    /// time, as a load does, is amortised O(1).
    fn grow_to(&mut self, new_span: usize) {
        if new_span <= self.span {
            return;
        }
        self.span = new_span;
        self.blocks
            .resize_with(new_span.div_ceil(BLOCK_ROWS), Block::empty);
        self.present.resize(new_span.div_ceil(64), 0);
    }

    /// Store `v` at a slot inside the span.
    fn set_slot(&mut self, slot: usize, v: i64) {
        let (b, i) = (slot / BLOCK_ROWS, slot % BLOCK_ROWS);
        let was_present = bit(&self.present, slot);
        let block = &mut self.blocks[b];
        if block.count == 0 {
            *block = Block::single(v);
        } else {
            if was_present {
                let old = block.decode(i);
                if old != v && (old == block.min || old == block.max) {
                    block.exact = false;
                }
            }
            if !block.fits(v) {
                block.widen(block_present(&self.present, b), v);
            }
        }
        block.encode(i, v);
        block.min = block.min.min(v);
        block.max = block.max.max(v);
        if !was_present {
            block.count += 1;
            set_bit(&mut self.present, slot);
            self.count += 1;
        }
    }

    /// Clear a row. Returns whether it was present.
    pub fn remove(&mut self, idx: usize) -> bool {
        let Some(slot) = self.slot(idx) else {
            return false;
        };
        if !bit(&self.present, slot) {
            return false;
        }
        clear_bit(&mut self.present, slot);
        self.count -= 1;
        let (b, i) = (slot / BLOCK_ROWS, slot % BLOCK_ROWS);
        let block = &mut self.blocks[b];
        block.count -= 1;
        if block.count == 0 {
            // Give the words back. A block nobody is in costs only its header.
            *block = Block::empty();
            return true;
        }
        let old = block.decode(i);
        // Clear the lane, not only the bit: node ids are recycled, and a value
        // left behind is how deleted data reappeared on new nodes (#364).
        let reference = block.reference;
        block.encode(i, reference);
        if old == block.min || old == block.max {
            block.exact = false;
        }
        true
    }

    /// A copy of this span moved down to `new_base`, covering `new_span` slots.
    fn rebased(&self, new_base: usize, new_span: usize) -> Self {
        let mut next = PackedInts::with_span(new_base, new_span);
        self.for_each(|idx, v| next.set_slot(idx - new_base, v));
        next
    }

    /// Visit every present `(row index, value)` pair in row order.
    pub fn for_each(&self, mut visit: impl FnMut(usize, i64)) {
        for (b, block) in self.blocks.iter().enumerate() {
            if block.count == 0 {
                continue;
            }
            self.visit_block(b, block, &mut visit);
        }
    }

    /// Visit each block that has a present row as `(first row, values,
    /// present)`, decoded into one reused buffer. The last block is cut at the
    /// span. This is what the vectorized kernels read (#1688).
    pub fn for_each_block(&self, mut visit: impl FnMut(usize, &[i64], &[u64])) {
        let mut values = [0i64; BLOCK_ROWS];
        for (b, block) in self.blocks.iter().enumerate() {
            if block.count == 0 {
                continue;
            }
            block.decode_all(&mut values);
            let first = b * BLOCK_ROWS;
            let rows = (self.span - first).min(BLOCK_ROWS);
            visit(self.base + first, &values[..rows], block_present(&self.present, b));
        }
    }

    #[inline]
    fn visit_block(&self, b: usize, block: &Block, visit: &mut impl FnMut(usize, i64)) {
        let first = b * BLOCK_ROWS;
        for (w, &word) in block_present(&self.present, b).iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let i = w * 64 + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                visit(self.base + first + i, block.decode(i));
            }
        }
    }

    /// The zone map, one entry per block in row order. A block with nothing
    /// present has `present == 0` and bounds that meet no range.
    pub fn zones(&self) -> impl Iterator<Item = Zone> + '_ {
        self.blocks.iter().map(|b| Zone {
            min: b.min,
            max: b.max,
            present: b.count as usize,
            exact: b.exact,
        })
    }

    /// Visit every present row whose value is in `lo..=hi`, skipping blocks
    /// the zone map rules out. Returns how many blocks were decoded.
    pub fn for_each_in_range(&self, lo: i64, hi: i64, mut visit: impl FnMut(usize, i64)) -> usize {
        let mut decoded = 0;
        for (b, block) in self.blocks.iter().enumerate() {
            if block.count == 0 || block.max < lo || block.min > hi {
                continue;
            }
            decoded += 1;
            if lo <= block.min && block.max <= hi {
                // Every present row matches: no comparison needed.
                self.visit_block(b, block, &mut visit);
            } else {
                self.visit_block(b, block, &mut |idx, v| {
                    if lo <= v && v <= hi {
                        visit(idx, v);
                    }
                });
            }
        }
        decoded
    }

    /// The smallest and largest present value, from the zone map. Blocks
    /// whose zone is only a bound are decoded.
    pub fn min_max(&self) -> Option<(i64, i64)> {
        let mut out: Option<(i64, i64)> = None;
        for (b, block) in self.blocks.iter().enumerate() {
            if let Some((lo, hi)) = block.exact_bounds(block_present(&self.present, b)) {
                out = Some(match out {
                    Some((l, h)) => (l.min(lo), h.max(hi)),
                    None => (lo, hi),
                });
            }
        }
        out
    }

    /// Resident bytes at capacity.
    pub fn heap_bytes(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<Block>()
            + self
                .blocks
                .iter()
                .map(|b| b.words.len() * std::mem::size_of::<u64>())
                .sum::<usize>()
            + self.present.capacity() * std::mem::size_of::<u64>()
    }
}

/// How an `Int` or `DateTime` column stores its values: scattered rows in a
/// hash map, or a contiguous band bit-packed in blocks.
///
/// The counterpart of `ColumnData<i64>`, with the same dense-or-sparse rule
/// and the same transitions; only the dense form differs.
#[derive(Debug, Clone)]
pub enum IntData {
    Sparse(FxHashMap<usize, i64>),
    Packed(PackedInts),
}

impl Default for IntData {
    fn default() -> Self {
        IntData::Sparse(FxHashMap::default())
    }
}

impl IntData {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn get(&self, idx: usize) -> Option<i64> {
        match self {
            IntData::Sparse(m) => m.get(&idx).copied(),
            IntData::Packed(p) => p.get(idx),
        }
    }

    pub fn has(&self, idx: usize) -> bool {
        self.get(idx).is_some()
    }

    pub fn len(&self) -> usize {
        match self {
            IntData::Sparse(m) => m.len(),
            IntData::Packed(p) => p.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_dense(&self) -> bool {
        matches!(self, IntData::Packed(_))
    }

    pub fn remove(&mut self, idx: usize) {
        match self {
            IntData::Sparse(m) => {
                m.remove(&idx);
            }
            IntData::Packed(p) => {
                p.remove(idx);
            }
        }
    }

    pub fn set(&mut self, idx: usize, value: i64) {
        let IntData::Packed(p) = self else {
            if let IntData::Sparse(m) = self {
                m.insert(idx, value);
            }
            self.maybe_promote();
            return;
        };
        let base = p.base();
        if idx >= base && idx - base < p.span() {
            p.set_slot(idx - base, value);
            return;
        }
        // Outside the span: the same rule as `ColumnData::set`. Extend while
        // the wider span is still smaller than a map, otherwise go sparse.
        let entries = p.len() + 1;
        if idx >= base {
            let new_span = idx - base + 1;
            if dense_is_smaller(new_span, entries, DECIDE_ELEM_BYTES) {
                p.grow_to(new_span);
                p.set_slot(idx - base, value);
                return;
            }
        } else {
            let new_span = base + p.span() - idx;
            if dense_is_smaller(new_span, entries, DECIDE_ELEM_BYTES) {
                let mut next = p.rebased(idx, new_span);
                next.set_slot(0, value);
                *p = next;
                return;
            }
        }
        self.demote_to_sparse();
        if let IntData::Sparse(m) = self {
            m.insert(idx, value);
        }
    }

    fn demote_to_sparse(&mut self) {
        let IntData::Packed(p) = self else { return };
        let mut m = FxHashMap::default();
        m.reserve(p.len());
        p.for_each(|idx, v| {
            m.insert(idx, v);
        });
        *self = IntData::Sparse(m);
    }

    /// Consider promoting a sparse column to packed. Same schedule as
    /// `ColumnData::maybe_promote`: only when the length crosses a power of
    /// two at or above `PROMOTE_MIN_ENTRIES`, so the scan to decide is
    /// amortised O(1) per insert.
    fn maybe_promote(&mut self) {
        let IntData::Sparse(m) = self else { return };
        let len = m.len();
        if len < PROMOTE_MIN_ENTRIES || !len.is_power_of_two() {
            return;
        }
        let (Some(&min), Some(&max)) = (m.keys().min(), m.keys().max()) else {
            return;
        };
        let span = max - min + 1;
        if !dense_is_smaller(span, len, DECIDE_ELEM_BYTES) {
            return;
        }
        let mut p = PackedInts::with_span(min, span);
        for (&idx, &v) in m.iter() {
            p.set_slot(idx - min, v);
        }
        *self = IntData::Packed(p);
    }

    /// Visit every present `(row index, value)` pair.
    pub fn for_each(&self, mut visit: impl FnMut(usize, i64)) {
        match self {
            IntData::Sparse(m) => {
                for (&idx, &v) in m {
                    visit(idx, v);
                }
            }
            IntData::Packed(p) => p.for_each(visit),
        }
    }

    /// Visit every present row whose value is in `lo..=hi`. A packed column
    /// skips the blocks its zone map rules out.
    pub fn for_each_in_range(&self, lo: i64, hi: i64, mut visit: impl FnMut(usize, i64)) {
        match self {
            IntData::Sparse(m) => {
                for (&idx, &v) in m {
                    if lo <= v && v <= hi {
                        visit(idx, v);
                    }
                }
            }
            IntData::Packed(p) => {
                p.for_each_in_range(lo, hi, visit);
            }
        }
    }

    /// The smallest and largest present value. A packed column answers from
    /// its zone map.
    pub fn min_max(&self) -> Option<(i64, i64)> {
        match self {
            IntData::Sparse(m) => {
                let lo = *m.values().min()?;
                let hi = *m.values().max()?;
                Some((lo, hi))
            }
            IntData::Packed(p) => p.min_max(),
        }
    }

    /// Resident bytes at capacity.
    pub fn heap_bytes(&self) -> usize {
        match self {
            IntData::Sparse(m) => {
                m.capacity() * (std::mem::size_of::<usize>() + std::mem::size_of::<i64>() + 1)
            }
            IntData::Packed(p) => p.heap_bytes(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A small deterministic generator, so a failure reproduces.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    #[test]
    fn width_is_the_narrowest_power_of_two_that_holds_the_range() {
        assert_eq!(width_for(0), 0);
        assert_eq!(width_for(1), 1);
        assert_eq!(width_for(2), 2);
        assert_eq!(width_for(3), 2);
        assert_eq!(width_for(4), 4);
        assert_eq!(width_for(15), 4);
        assert_eq!(width_for(16), 8);
        assert_eq!(width_for(120), 8);
        assert_eq!(width_for(255), 8);
        assert_eq!(width_for(256), 16);
        assert_eq!(width_for(u32::MAX as u64), 32);
        assert_eq!(width_for(u32::MAX as u64 + 1), 64);
        assert_eq!(width_for(u64::MAX), 64);
    }

    #[test]
    fn every_width_round_trips_its_extremes() {
        for width in [1u8, 2, 4, 8, 16, 32, 64] {
            let mut b = Block::single(-5);
            b.width = width;
            b.words = vec![0u64; BLOCK_PRESENT_WORDS * width as usize].into_boxed_slice();
            let top = b.reference.wrapping_add(lane_mask(width) as i64);
            for i in 0..BLOCK_ROWS {
                b.encode(i, if i % 2 == 0 { top } else { b.reference });
            }
            for i in 0..BLOCK_ROWS {
                let want = if i % 2 == 0 { top } else { b.reference };
                assert_eq!(b.decode(i), want, "width {width} lane {i}");
            }
            let mut all = [0i64; BLOCK_ROWS];
            b.decode_all(&mut all);
            for (i, &v) in all.iter().enumerate() {
                assert_eq!(v, b.decode(i), "decode_all, width {width} lane {i}");
            }
        }
    }

    #[test]
    fn blocks_visit_the_rows_a_row_walk_does() {
        // A span that ends mid-block, one block with nothing in it, and
        // blocks of different widths.
        const SPAN: usize = 4 * BLOCK_ROWS + 37;
        let mut p = PackedInts::with_span(100, SPAN);
        for slot in (0..SPAN).filter(|s| s % 5 != 0 && s / BLOCK_ROWS != 2) {
            let scale = [1, 1_000, 0, i64::MAX / 4096, 7][slot / BLOCK_ROWS];
            p.set_slot(slot, (slot % 1024) as i64 * scale - 3);
        }
        let mut want = Vec::new();
        p.for_each(|row, v| want.push((row, v)));
        let mut got = Vec::new();
        let mut firsts = Vec::new();
        p.for_each_block(|first, values, present| {
            firsts.push((first, values.len()));
            for (i, &v) in values.iter().enumerate() {
                if bit(present, i) {
                    got.push((first + i, v));
                }
            }
        });
        assert_eq!(got, want);
        assert_eq!(
            firsts,
            [(100, 1024), (1124, 1024), (3172, 1024), (4196, 37)],
            "the empty block is skipped and the last is cut at the span"
        );
    }

    #[test]
    fn a_random_mix_of_writes_and_removes_matches_a_plain_model() {
        // The codec against the simplest thing that could be right: a
        // Vec<Option<i64>>. Values mix narrow and full-range ones so blocks
        // widen, and removes empty some blocks entirely.
        const SPAN: usize = 5 * BLOCK_ROWS + 37;
        let mut rng = Rng(0x2489_2489);
        let mut packed = PackedInts::with_span(100, SPAN);
        let mut model: Vec<Option<i64>> = vec![None; SPAN];
        for step in 0..40_000 {
            let slot = rng.below(SPAN as u64) as usize;
            match rng.below(10) {
                0..=1 => {
                    packed.remove(100 + slot);
                    model[slot] = None;
                }
                2 => {
                    let v = rng.next() as i64; // anything, including the extremes' neighbourhood
                    packed.set_slot(slot, v);
                    model[slot] = Some(v);
                }
                3 => {
                    let v = if rng.below(2) == 0 {
                        i64::MIN
                    } else {
                        i64::MAX
                    };
                    packed.set_slot(slot, v);
                    model[slot] = Some(v);
                }
                _ => {
                    let v = 1_000 + rng.below(120) as i64;
                    packed.set_slot(slot, v);
                    model[slot] = Some(v);
                }
            }
            if step % 4_999 == 0 {
                for (s, want) in model.iter().enumerate() {
                    assert_eq!(packed.get(100 + s), *want, "slot {s} after step {step}");
                }
            }
        }
        for (s, want) in model.iter().enumerate() {
            assert_eq!(packed.get(100 + s), *want, "slot {s}");
        }
        assert_eq!(packed.len(), model.iter().filter(|v| v.is_some()).count());
        assert_eq!(packed.get(99), None, "below the base");
        assert_eq!(packed.get(100 + SPAN), None, "past the span");

        let mut seen = Vec::new();
        packed.for_each(|idx, v| seen.push((idx, v)));
        let want: Vec<_> = model
            .iter()
            .enumerate()
            .filter_map(|(s, v)| v.map(|v| (100 + s, v)))
            .collect();
        assert_eq!(seen, want, "for_each visits present rows in row order");

        let present: Vec<i64> = model.iter().flatten().copied().collect();
        let want = present
            .iter()
            .min()
            .map(|lo| (*lo, *present.iter().max().unwrap()));
        assert_eq!(packed.min_max(), want);

        // Every zone is a valid bound on its block, exact or not.
        for (b, zone) in packed.zones().enumerate() {
            let rows = &model[b * BLOCK_ROWS..((b + 1) * BLOCK_ROWS).min(SPAN)];
            let vals: Vec<i64> = rows.iter().flatten().copied().collect();
            assert_eq!(zone.present, vals.len(), "block {b}");
            for v in &vals {
                assert!(
                    zone.min <= *v && *v <= zone.max,
                    "block {b}: {v} outside {zone:?}"
                );
            }
            if zone.exact && !vals.is_empty() {
                assert_eq!(zone.min, *vals.iter().min().unwrap(), "block {b}");
                assert_eq!(zone.max, *vals.iter().max().unwrap(), "block {b}");
            }
        }
    }

    #[test]
    fn an_out_of_range_write_widens_only_its_own_block() {
        let mut p = PackedInts::with_span(0, 3 * BLOCK_ROWS);
        for i in 0..3 * BLOCK_ROWS {
            p.set_slot(i, (i % 100) as i64);
        }
        let narrow = p.heap_bytes();
        p.set_slot(BLOCK_ROWS + 5, i64::MAX);
        assert_eq!(p.get(BLOCK_ROWS + 5), Some(i64::MAX));
        for i in 0..3 * BLOCK_ROWS {
            if i != BLOCK_ROWS + 5 {
                assert_eq!(p.get(i), Some((i % 100) as i64), "row {i}");
            }
        }
        let widths: Vec<u8> = p.blocks.iter().map(|b| b.width).collect();
        assert_eq!(widths, vec![8, 64, 8]);
        assert_eq!(p.heap_bytes() - narrow, BLOCK_ROWS * (64 - 8) / 8);
    }

    #[test]
    fn a_block_of_one_value_takes_no_words() {
        let mut p = PackedInts::with_span(0, BLOCK_ROWS);
        for i in 0..BLOCK_ROWS {
            p.set_slot(i, 42);
        }
        assert_eq!(p.blocks[0].width, 0);
        assert!(p.blocks[0].words.is_empty());
        assert_eq!(p.get(17), Some(42));
    }

    #[test]
    fn emptying_a_block_frees_its_words_and_clears_its_zone() {
        let mut p = PackedInts::with_span(0, 2 * BLOCK_ROWS);
        for i in 0..2 * BLOCK_ROWS {
            p.set_slot(i, i as i64 * 1_000);
        }
        for i in 0..BLOCK_ROWS {
            assert!(p.remove(i));
        }
        assert!(!p.remove(0), "already gone");
        assert!(p.blocks[0].words.is_empty());
        let zones: Vec<Zone> = p.zones().collect();
        assert_eq!(zones[0].present, 0);
        assert_eq!(
            p.min_max(),
            Some((
                BLOCK_ROWS as i64 * 1_000,
                (2 * BLOCK_ROWS as i64 - 1) * 1_000
            ))
        );
        // The slot is reusable, with a fresh frame.
        p.set_slot(3, -7);
        assert_eq!(p.get(3), Some(-7));
        assert_eq!(p.get(4), None);
    }

    #[test]
    fn a_range_scan_skips_blocks_the_zone_map_rules_out() {
        // Timestamps in load order, a minute apart: each block covers a
        // disjoint window, which is the shape `creationDate` has.
        const BLOCKS: usize = 20;
        let t0 = 1_262_304_000_000i64;
        let minute = 60_000i64;
        let mut p = PackedInts::with_span(0, BLOCKS * BLOCK_ROWS);
        for i in 0..BLOCKS * BLOCK_ROWS {
            p.set_slot(i, t0 + i as i64 * minute);
        }
        let lo = t0 + (5 * BLOCK_ROWS as i64 + 10) * minute;
        let hi = t0 + (7 * BLOCK_ROWS as i64 - 1) * minute;
        let mut rows = Vec::new();
        let decoded = p.for_each_in_range(lo, hi, |idx, _| rows.push(idx));
        assert_eq!(decoded, 2, "only blocks 5 and 6 meet the range");
        assert_eq!(
            rows,
            (5 * BLOCK_ROWS + 10..7 * BLOCK_ROWS).collect::<Vec<_>>()
        );

        assert_eq!(
            p.for_each_in_range(t0 - 10, t0 - 1, |_, _| panic!("nothing is that early")),
            0
        );
        assert_eq!(
            p.min_max(),
            Some((t0, t0 + (BLOCKS * BLOCK_ROWS) as i64 * minute - minute))
        );
    }

    #[test]
    fn min_max_stays_exact_after_the_extremes_are_overwritten() {
        let mut p = PackedInts::with_span(0, BLOCK_ROWS);
        for i in 0..BLOCK_ROWS {
            p.set_slot(i, i as i64);
        }
        p.set_slot(0, 500); // was the minimum
        p.set_slot(BLOCK_ROWS - 1, 600); // was the maximum
        let zone = p.zones().next().unwrap();
        assert!(!zone.exact, "the zone is now only a bound");
        assert!(zone.min <= 1 && zone.max >= BLOCK_ROWS as i64 - 2);
        assert_eq!(p.min_max(), Some((1, BLOCK_ROWS as i64 - 2)));
        p.remove(1);
        assert_eq!(p.min_max(), Some((2, BLOCK_ROWS as i64 - 2)));
    }

    #[test]
    fn narrow_values_cost_a_fraction_of_an_unpacked_column() {
        // Ratios against the unpacked layout's own cost, 8 bytes a value and a
        // presence bit, not absolute sizes.
        const N: usize = 64 * BLOCK_ROWS;
        let unpacked = N * 8 + N / 8;

        let mut ages = IntData::new();
        let mut dates = IntData::new();
        for i in 0..N {
            ages.set(i, (i * 7 % 121) as i64);
            dates.set(i, 1_262_304_000_000 + i as i64 * 60_000);
        }
        assert!(ages.is_dense() && dates.is_dense());
        let (a, d) = (ages.heap_bytes(), dates.heap_bytes());
        assert!(
            a * 4 < unpacked,
            "ages: {a} B against {unpacked} B unpacked"
        );
        assert!(
            d * 3 < unpacked * 2,
            "dates: {d} B against {unpacked} B unpacked"
        );
    }

    #[test]
    fn int_data_keeps_the_dense_or_sparse_decisions_of_an_i64_column() {
        let mut col = IntData::new();
        for i in 0..2048 {
            col.set(i, i as i64);
        }
        assert!(col.is_dense());
        col.set(2048, -1);
        assert!(col.is_dense(), "one row past the end is still dense");
        col.set(50_000_000, 7);
        assert!(!col.is_dense(), "one far-away row demotes");
        assert_eq!(col.get(50_000_000), Some(7));
        assert_eq!(col.get(2048), Some(-1));
        assert_eq!(col.get(0), Some(0));
        assert_eq!(col.len(), 2050);

        let mut sparse = IntData::new();
        for i in 0..2048 {
            sparse.set(i * 50, i as i64);
        }
        assert!(!sparse.is_dense());
        assert_eq!(sparse.min_max(), Some((0, 2047)));
        let mut hits = 0;
        sparse.for_each_in_range(10, 19, |_, _| hits += 1);
        assert_eq!(hits, 10);
    }

    #[test]
    fn int_data_grows_below_its_base() {
        let base = 10_000;
        let mut col = IntData::new();
        for i in 0..2048 {
            col.set(base + i, i as i64);
        }
        assert!(col.is_dense());
        col.set(base - 1, -1);
        assert!(col.is_dense());
        assert_eq!(col.get(base - 1), Some(-1));
        assert_eq!(col.get(base), Some(0));
        assert_eq!(col.get(base + 2047), Some(2047));
        assert_eq!(col.get(base - 2), None);
        assert_eq!(col.len(), 2049);
        assert_eq!(col.min_max(), Some((-1, 2047)));
    }
}
