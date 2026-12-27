//! Adaptive per-column dictionary encoding for node and edge string columns (#2417).
//!
//! Low- and medium-cardinality string properties (`gender`, `status`, `country`,
//! `browserUsed`, `source_db`, ontology prefixes) repeat a small vocabulary across
//! thousands or millions of rows. Storing an owned 24-byte `String` header plus a
//! separate heap allocation per row costs ~40–54 B/row under `mimalloc` (ADR-038)
//! and requires a 0.64 fill factor before `dense_is_smaller` promotes the column
//! out of a scattered `FxHashMap`.
//!
//! [`StringData`] starts every string column unpooled and encodes it once it is
//! large enough to matter and known to repeat:
//! - Each time a plain column's length reaches a power of two at or above
//!   [`DICT_SAMPLE_MIN`], up to [`SAMPLE_ROWS`] rows are sampled. No repeated value
//!   in the sample means the column stays as it is, so a unique column (names,
//!   DOIs, free text) never hashes its rows. Otherwise the column is encoded, if
//!   its distinct values are at most 40% of its rows.
//! - Unique UTF-8 strings live contiguously in a single `bytes: String` arena
//!   indexed by `offsets: Vec<u32>` and deduplicated by a local open-addressed
//!   `u32` hash table (hashing `&[u8]` slices with `FxHasher` — zero per-string
//!   heap allocations).
//! - Row slots use `ColumnData<u16>` (`2.125 B/slot` dense, break-even fill ~0.17)
//!   up to `65,536` distinct values, widening in place to `ColumnData<u32>`
//!   (`4.125 B/slot` dense, break-even fill ~0.28) if a still-repetitive column
//!   needs more.
//! - Values no row holds any more are dropped from the arena when the distinct
//!   count passes half the rows, or when the arena passes twice the bytes that
//!   were live at the last check plus a floor of one byte per row or
//!   [`COMPACT_FLOOR_BYTES`], whichever is larger. Dead bytes are therefore
//!   bounded by live bytes plus that floor.
//! - An encoded column whose live values stop repeating (`U / N > 0.50`) goes
//!   back to unpooled `ColumnData<String>`.

use std::hash::{Hash, Hasher};

use rustc_hash::{FxHashMap, FxHashSet, FxHasher};

use super::columnar::{bit, dense_is_smaller, set_bit, ColumnData};

/// Rows a column needs before it is considered for encoding, and distinct
/// entries an encoded one needs before the `U / N > 0.50` fallback applies
/// (#2417). Matches `PROMOTE_MIN_ENTRIES`.
pub const DICT_SAMPLE_MIN: usize = 1024;

/// Rows looked at when deciding whether a plain column repeats at all.
const SAMPLE_ROWS: usize = 128;

/// Arena bytes below which overwritten values are not worth reclaiming.
const COMPACT_FLOOR_BYTES: usize = 64 * 1024;

const EMPTY_BUCKET: u32 = u32::MAX;

#[inline]
fn fx_hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = FxHasher::default();
    bytes.hash(&mut hasher);
    hasher.finish()
}

/// Contiguous per-column UTF-8 dictionary arena with slice-hashed deduplication.
#[derive(Debug, Clone, Default)]
pub struct StringArena {
    /// Concatenated UTF-8 bytes of all interned strings.
    bytes: String,
    /// Byte offsets into `bytes`: string `id` occupies `offsets[id]..offsets[id + 1]`.
    /// Empty until the first string is interned so an empty column allocates 0 bytes.
    offsets: Vec<u32>,
    /// Power-of-two open-addressed hash table mapping `fx_hash_bytes(s)` -> `id`
    /// (`EMPTY_BUCKET` = unoccupied). Load factor is kept `<= 0.5`.
    buckets: Vec<u32>,
    /// Arena size at which dead entries are next looked for.
    reclaim_at: usize,
}

impl StringArena {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn unique_len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.bytes.capacity()
            + self.offsets.capacity() * std::mem::size_of::<u32>()
            + self.buckets.capacity() * std::mem::size_of::<u32>()
    }

    #[inline]
    pub fn get(&self, code: u32) -> &str {
        let idx = code as usize;
        &self.bytes[self.offsets[idx] as usize..self.offsets[idx + 1] as usize]
    }

    /// The code of `s`, or the empty bucket where it would go. `buckets` must
    /// not be empty.
    #[inline]
    fn probe(&self, s: &str, hash: u64) -> Result<u32, usize> {
        let mask = self.buckets.len() - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let code = self.buckets[pos];
            if code == EMPTY_BUCKET {
                return Err(pos);
            }
            if self.get(code) == s {
                return Ok(code);
            }
            pos = (pos + 1) & mask;
        }
    }

    #[inline]
    pub fn lookup(&self, s: &str) -> Option<u32> {
        self.lookup_hashed(s, fx_hash_bytes(s.as_bytes()))
    }

    #[inline]
    fn lookup_hashed(&self, s: &str, hash: u64) -> Option<u32> {
        if self.buckets.is_empty() {
            return None;
        }
        self.probe(s, hash).ok()
    }

    /// Intern `s`, returning its `u32` dictionary code, or `None` if the arena
    /// would exceed `u32` byte/entry limits.
    pub fn intern(&mut self, s: &str) -> Option<u32> {
        self.intern_hashed(s, fx_hash_bytes(s.as_bytes()))
    }

    fn intern_hashed(&mut self, s: &str, hash: u64) -> Option<u32> {
        let next_id = self.unique_len();
        if (next_id + 1).saturating_mul(2) > self.buckets.len() {
            self.grow_buckets();
        }
        let pos = match self.probe(s, hash) {
            Ok(code) => return Some(code),
            Err(pos) => pos,
        };
        if next_id >= (EMPTY_BUCKET - 1) as usize {
            return None;
        }
        let new_end = self.bytes.len().checked_add(s.len())?;
        if new_end > u32::MAX as usize {
            return None;
        }
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.bytes.push_str(s);
        self.offsets.push(new_end as u32);
        let id = next_id as u32;
        self.buckets[pos] = id;
        Some(id)
    }

    #[inline]
    fn over_reclaim(&self, incoming: usize) -> bool {
        self.bytes.len() + incoming > self.reclaim_at
    }

    fn grow_buckets(&mut self) {
        let new_cap = (self.buckets.len() * 2).max(8);
        let mut next_buckets = vec![EMPTY_BUCKET; new_cap];
        let mask = new_cap - 1;
        for id in 0..self.unique_len() as u32 {
            let mut pos = (fx_hash_bytes(self.get(id).as_bytes()) as usize) & mask;
            while next_buckets[pos] != EMPTY_BUCKET {
                pos = (pos + 1) & mask;
            }
            next_buckets[pos] = id;
        }
        self.buckets = next_buckets;
    }
}

/// Adaptive string column backing: `Dict16` -> `Dict32` -> `Plain` (#2417).
#[derive(Debug, Clone)]
pub enum StringData {
    /// Dictionary-encoded with 2-byte (`u16`) codes (`<= 65,535` distinct values).
    Dict16 {
        dict: StringArena,
        codes: ColumnData<u16>,
    },
    /// Dictionary-encoded with 4-byte (`u32`) codes (`> 65,535` distinct values
    /// while `U / N <= 0.50`).
    Dict32 {
        dict: StringArena,
        codes: ColumnData<u32>,
    },
    /// Unpooled string column for high-cardinality text (`U / N > 0.50`).
    Plain(ColumnData<String>),
}

impl Default for StringData {
    fn default() -> Self {
        Self::new()
    }
}

impl StringData {
    pub fn new() -> Self {
        StringData::Plain(ColumnData::new())
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            StringData::Dict16 { dict, codes } => {
                dict.heap_bytes() + codes.heap_bytes(std::mem::size_of::<u16>(), |_| 0)
            }
            StringData::Dict32 { dict, codes } => {
                dict.heap_bytes() + codes.heap_bytes(std::mem::size_of::<u32>(), |_| 0)
            }
            StringData::Plain(col) => {
                col.heap_bytes(std::mem::size_of::<String>(), |s: &String| s.len())
            }
        }
    }

    #[inline]
    pub fn is_dictionary_encoded(&self) -> bool {
        matches!(self, StringData::Dict16 { .. } | StringData::Dict32 { .. })
    }

    #[inline]
    pub fn dict_unique_count(&self) -> Option<usize> {
        match self {
            StringData::Dict16 { dict, .. } | StringData::Dict32 { dict, .. } => {
                Some(dict.unique_len())
            }
            StringData::Plain(_) => None,
        }
    }

    #[inline]
    pub fn code_width_bytes(&self) -> Option<usize> {
        match self {
            StringData::Dict16 { .. } => Some(2),
            StringData::Dict32 { .. } => Some(4),
            StringData::Plain(_) => None,
        }
    }

    #[inline]
    pub fn get_str(&self, idx: usize) -> Option<&str> {
        match self {
            StringData::Dict16 { dict, codes } => codes.get(idx).map(|&c| dict.get(c as u32)),
            StringData::Dict32 { dict, codes } => codes.get(idx).map(|&c| dict.get(c)),
            StringData::Plain(col) => col.get(idx).map(|s| s.as_str()),
        }
    }

    #[inline]
    pub fn get_owned(&self, idx: usize) -> Option<String> {
        self.get_str(idx).map(|s| s.to_owned())
    }

    #[inline]
    pub fn has(&self, idx: usize) -> bool {
        match self {
            StringData::Dict16 { codes, .. } => codes.has(idx),
            StringData::Dict32 { codes, .. } => codes.has(idx),
            StringData::Plain(col) => col.has(idx),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            StringData::Dict16 { codes, .. } => codes.len(),
            StringData::Dict32 { codes, .. } => codes.len(),
            StringData::Plain(col) => col.len(),
        }
    }

    #[inline]
    pub fn is_dense(&self) -> bool {
        match self {
            StringData::Dict16 { codes, .. } => matches!(codes, ColumnData::Dense { .. }),
            StringData::Dict32 { codes, .. } => matches!(codes, ColumnData::Dense { .. }),
            StringData::Plain(col) => matches!(col, ColumnData::Dense { .. }),
        }
    }

    pub fn remove(&mut self, idx: usize) {
        let emptied = match self {
            StringData::Dict16 { codes, .. } => {
                codes.remove(idx);
                codes.len() == 0
            }
            StringData::Dict32 { codes, .. } => {
                codes.remove(idx);
                codes.len() == 0
            }
            StringData::Plain(col) => {
                col.remove(idx);
                false
            }
        };
        // No row is left to hold any dictionary entry.
        if emptied {
            *self = StringData::new();
        }
    }

    pub fn for_each(&self, mut visit: impl FnMut(usize, &str)) {
        match self {
            StringData::Dict16 { dict, codes } => {
                codes.for_each(|idx, &c| visit(idx, dict.get(c as u32)));
            }
            StringData::Dict32 { dict, codes } => {
                codes.for_each(|idx, &c| visit(idx, dict.get(c)));
            }
            StringData::Plain(col) => {
                col.for_each(|idx, s| visit(idx, s.as_str()));
            }
        }
    }

    /// Visit every row equal to `needle`. On dictionary-encoded columns, resolves
    /// `needle` once in O(1) — returning immediately without scanning rows when
    /// `needle` is absent from the dictionary, and comparing integer codes
    /// otherwise (#2417, PERF-05).
    pub fn for_each_eq(&self, needle: &str, mut visit: impl FnMut(usize)) {
        match self {
            StringData::Dict16 { dict, codes } => {
                let Some(code32) = dict.lookup(needle) else {
                    return;
                };
                let target = code32 as u16;
                codes.for_each(|idx, &c| {
                    if c == target {
                        visit(idx);
                    }
                });
            }
            StringData::Dict32 { dict, codes } => {
                let Some(target) = dict.lookup(needle) else {
                    return;
                };
                codes.for_each(|idx, &c| {
                    if c == target {
                        visit(idx);
                    }
                });
            }
            StringData::Plain(col) => {
                col.for_each(|idx, s| {
                    if s == needle {
                        visit(idx);
                    }
                });
            }
        }
    }

    pub fn set(&mut self, idx: usize, val: String) {
        // The value is hashed once here and the hash is passed down.
        let (hash, crowded, reclaim) = match self {
            StringData::Plain(col) => {
                let before = col.len();
                col.set(idx, val);
                let len = col.len();
                if len > before && len >= DICT_SAMPLE_MIN && len.is_power_of_two() {
                    self.maybe_encode();
                }
                return;
            }
            StringData::Dict16 { dict, codes } => {
                let hash = fx_hash_bytes(val.as_bytes());
                if let Some(code) = dict.lookup_hashed(&val, hash) {
                    codes.set(idx, code as u16);
                    return;
                }
                let entries = codes.len() + usize::from(!codes.has(idx));
                (hash, crowded(dict, entries), dict.over_reclaim(val.len()))
            }
            StringData::Dict32 { dict, codes } => {
                let hash = fx_hash_bytes(val.as_bytes());
                if let Some(code) = dict.lookup_hashed(&val, hash) {
                    codes.set(idx, code);
                    return;
                }
                let entries = codes.len() + usize::from(!codes.has(idx));
                (hash, crowded(dict, entries), dict.over_reclaim(val.len()))
            }
        };
        if crowded {
            self.compact_or_spill(self.len() + usize::from(!self.has(idx)));
        } else if reclaim {
            // The value being replaced is dead already; leave it out of the count.
            match self {
                StringData::Dict16 { codes, .. } => codes.remove(idx),
                StringData::Dict32 { codes, .. } => codes.remove(idx),
                StringData::Plain(_) => {}
            }
            self.reclaim_dead_bytes();
        }
        self.insert_new(idx, val, hash);
    }

    /// Store a value the dictionary does not hold yet.
    fn insert_new(&mut self, idx: usize, val: String, hash: u64) {
        if let StringData::Dict16 { dict, .. } = self {
            if dict.unique_len() > u16::MAX as usize {
                self.widen_to_u32();
            }
        }
        match self {
            StringData::Dict16 { dict, codes } => {
                if let Some(code) = dict.intern_hashed(&val, hash) {
                    codes.set(idx, code as u16);
                    return;
                }
            }
            StringData::Dict32 { dict, codes } => {
                if let Some(code) = dict.intern_hashed(&val, hash) {
                    codes.set(idx, code);
                    return;
                }
            }
            StringData::Plain(_) => {}
        }
        // Already plain, or the arena reached its 4 GiB limit.
        self.spill_to_plain();
        if let StringData::Plain(col) = self {
            col.set(idx, val);
        }
    }

    /// Encode a plain column whose values repeat. See the module docs for when.
    fn maybe_encode(&mut self) {
        let StringData::Plain(col) = self else { return };
        if !sample_repeats(col) {
            return;
        }
        let entries = col.len();
        let mut dict = StringArena::new();
        let mut rows: Vec<(usize, u32)> = Vec::with_capacity(entries);
        let mut repeats = true;
        col.for_each(|idx, s| {
            if repeats {
                match dict.intern(s) {
                    Some(code) => rows.push((idx, code)),
                    None => repeats = false,
                }
                repeats = repeats && dict.unique_len() * 5 <= entries * 2;
            }
        });
        if !repeats {
            return;
        }
        dict.reclaim_at = reclaim_threshold(dict.bytes.len(), entries);
        *self = if dict.unique_len() <= u16::MAX as usize + 1 {
            StringData::Dict16 { dict, codes: codes_from_rows(rows, |c| c as u16) }
        } else {
            StringData::Dict32 { dict, codes: codes_from_rows(rows, |c| c) }
        };
    }

    /// Count the arena bytes rows still refer to, and rebuild the arena when at
    /// least half of it is dead.
    fn reclaim_dead_bytes(&mut self) {
        let (_, live_bytes) = self.live();
        let entries = self.len();
        let (StringData::Dict16 { dict, .. } | StringData::Dict32 { dict, .. }) = self else {
            return;
        };
        if live_bytes * 2 <= dict.bytes.len() {
            self.compact();
        } else {
            dict.reclaim_at = reclaim_threshold(live_bytes, entries);
        }
    }

    /// Distinct values some row holds, and their total bytes.
    fn live(&self) -> (usize, usize) {
        let (StringData::Dict16 { dict, .. } | StringData::Dict32 { dict, .. }) = self else {
            return (0, 0);
        };
        let mut used = vec![false; dict.unique_len()];
        let (mut unique, mut bytes) = (0usize, 0usize);
        let mut mark = |code: u32| {
            if let Some(seen) = used.get_mut(code as usize) {
                if !*seen {
                    *seen = true;
                    unique += 1;
                    bytes += dict.get(code).len();
                }
            }
        };
        match self {
            StringData::Dict16 { codes, .. } => codes.for_each(|_, &c| mark(u32::from(c))),
            StringData::Dict32 { codes, .. } => codes.for_each(|_, &c| mark(c)),
            StringData::Plain(_) => {}
        }
        (unique, bytes)
    }

    /// Widen `Dict16` -> `Dict32` in place, moving `StringArena` without copying it.
    fn widen_to_u32(&mut self) {
        let taken = std::mem::replace(self, StringData::Plain(ColumnData::new()));
        let StringData::Dict16 { dict, codes } = taken else {
            *self = taken;
            return;
        };
        let widened = match codes {
            ColumnData::Sparse(m) => {
                let mut out =
                    FxHashMap::with_capacity_and_hasher(m.len(), Default::default());
                for (k, v) in m {
                    out.insert(k, u32::from(v));
                }
                ColumnData::Sparse(out)
            }
            ColumnData::Dense {
                base,
                values,
                present,
                count,
            } => {
                if dense_is_smaller(values.len(), count, std::mem::size_of::<u32>()) {
                    ColumnData::Dense {
                        base,
                        values: values.into_iter().map(u32::from).collect(),
                        present,
                        count,
                    }
                } else {
                    let mut out =
                        FxHashMap::with_capacity_and_hasher(count, Default::default());
                    for (slot, v) in values.into_iter().enumerate() {
                        if bit(&present, slot) {
                            out.insert(base + slot, u32::from(v));
                        }
                    }
                    ColumnData::Sparse(out)
                }
            }
        };
        *self = StringData::Dict32 {
            dict,
            codes: widened,
        };
    }

    /// Reclaim dead dictionary entries after heavy overwrite/delete churn if live
    /// cardinality is still categorical (`<= 0.50` and >= 25% dead codes), or
    /// spill one-way to `Plain` when the column is genuinely high-cardinality.
    fn compact_or_spill(&mut self, next_entries: usize) {
        let Some(arena_unique) = self.dict_unique_count() else { return };
        let (live_unique, _) = self.live();

        // Keep dictionary encoding only when the column has at least DICT_SAMPLE_MIN
        // live entries, live cardinality is genuinely low ((live_unique + 1) / next_entries <= 0.5),
        // and compaction reclaims at least 25% of the arena's distinct entries (guaranteeing
        // amortised O(1) maintenance).
        if next_entries < DICT_SAMPLE_MIN
            || (live_unique + 1) * 2 > next_entries
            || live_unique * 4 > arena_unique * 3
        {
            self.spill_to_plain();
            return;
        }
        self.compact();
    }

    /// Rebuild the arena from the values rows still hold.
    fn compact(&mut self) {
        let entries = self.len();
        let taken = std::mem::replace(self, StringData::Plain(ColumnData::new()));
        match taken {
            StringData::Dict16 { dict, codes } => {
                let mut new_dict = StringArena::new();
                let mut remap = vec![u16::MAX; dict.unique_len()];
                let new_codes = remap_codes_16(codes, &dict, &mut new_dict, &mut remap);
                new_dict.reclaim_at = reclaim_threshold(new_dict.bytes.len(), entries);
                *self = StringData::Dict16 {
                    dict: new_dict,
                    codes: new_codes,
                };
            }
            StringData::Dict32 { dict, codes } => {
                let mut new_dict = StringArena::new();
                let mut remap = vec![u32::MAX; dict.unique_len()];
                let new_codes = remap_codes_32(codes, &dict, &mut new_dict, &mut remap);
                new_dict.reclaim_at = reclaim_threshold(new_dict.bytes.len(), entries);
                *self = StringData::Dict32 {
                    dict: new_dict,
                    codes: new_codes,
                };
            }
            StringData::Plain(p) => *self = StringData::Plain(p),
        }
    }

    /// Materialize the column into unpooled `ColumnData<String>`, choosing
    /// `Dense` vs `Sparse` according to `dense_is_smaller(..., 24)`.
    pub fn spill_to_plain(&mut self) {
        if matches!(self, StringData::Plain(_)) {
            return;
        }
        let taken = std::mem::replace(self, StringData::Plain(ColumnData::new()));
        let plain = match taken {
            StringData::Dict16 { dict, codes } => materialize_plain(
                codes,
                |c| dict.get(u32::from(c)).to_owned(),
            ),
            StringData::Dict32 { dict, codes } => materialize_plain(
                codes,
                |c| dict.get(c).to_owned(),
            ),
            StringData::Plain(col) => col,
        };
        *self = StringData::Plain(plain);
    }
}

/// Whether one more distinct value would leave more than half the rows distinct.
#[inline]
fn crowded(dict: &StringArena, entries: usize) -> bool {
    let unique = dict.unique_len() + 1;
    (entries >= DICT_SAMPLE_MIN || unique >= DICT_SAMPLE_MIN) && unique * 2 > entries
}

/// Arena size at which to look for dead bytes again. Looking costs one pass over
/// the rows, so at least that many bytes must arrive first.
#[inline]
fn reclaim_threshold(live_bytes: usize, entries: usize) -> usize {
    live_bytes
        .saturating_mul(2)
        .saturating_add(entries.max(COMPACT_FLOOR_BYTES))
}

/// Whether any value repeats among [`SAMPLE_ROWS`] rows: a short run of
/// neighbours plus rows scattered over the column, so both `aaabbb` and `abcabc`
/// orders are seen.
fn sample_repeats(col: &ColumnData<String>) -> bool {
    let mut seen: FxHashSet<&str> =
        FxHashSet::with_capacity_and_hasher(SAMPLE_ROWS, Default::default());
    match col {
        ColumnData::Sparse(m) => m.values().take(SAMPLE_ROWS).any(|s| !seen.insert(s)),
        ColumnData::Dense { values, present, .. } => {
            let mut rows = FxHashSet::with_capacity_and_hasher(SAMPLE_ROWS, Default::default());
            (0..SAMPLE_ROWS).any(|i| {
                let slot = if i < SAMPLE_ROWS / 4 {
                    i
                } else {
                    i.wrapping_mul(2_654_435_761) % values.len().max(1)
                };
                slot < values.len()
                    && bit(present, slot)
                    && rows.insert(slot)
                    && !seen.insert(&values[slot])
            })
        }
    }
}

fn codes_from_rows<C: Copy + Clone + Default>(
    rows: Vec<(usize, u32)>,
    narrow: impl Fn(u32) -> C,
) -> ColumnData<C> {
    let min = rows.iter().map(|r| r.0).min().unwrap_or(0);
    let max = rows.iter().map(|r| r.0).max().unwrap_or(0);
    let span = max - min + 1;
    if !dense_is_smaller(span, rows.len(), std::mem::size_of::<C>()) {
        return ColumnData::Sparse(rows.into_iter().map(|(i, c)| (i, narrow(c))).collect());
    }
    let count = rows.len();
    let mut values = vec![C::default(); span];
    let mut present = vec![0u64; span.div_ceil(64)];
    for (idx, code) in rows {
        values[idx - min] = narrow(code);
        set_bit(&mut present, idx - min);
    }
    ColumnData::Dense { base: min, values, present, count }
}

fn remap_codes_16(
    codes: ColumnData<u16>,
    old_dict: &StringArena,
    new_dict: &mut StringArena,
    remap: &mut [u16],
) -> ColumnData<u16> {
    let mut map_one = |old_c: u16| -> u16 {
        let slot = old_c as usize;
        if remap[slot] == u16::MAX {
            let id = new_dict
                .intern(old_dict.get(u32::from(old_c)))
                .expect("compacted arena fits in u16") as u16;
            remap[slot] = id;
        }
        remap[slot]
    };
    match codes {
        ColumnData::Sparse(mut m) => {
            for val in m.values_mut() {
                *val = map_one(*val);
            }
            ColumnData::Sparse(m)
        }
        ColumnData::Dense {
            base,
            mut values,
            present,
            count,
        } => {
            for (slot, val) in values.iter_mut().enumerate() {
                if bit(&present, slot) {
                    *val = map_one(*val);
                }
            }
            ColumnData::Dense {
                base,
                values,
                present,
                count,
            }
        }
    }
}

fn remap_codes_32(
    codes: ColumnData<u32>,
    old_dict: &StringArena,
    new_dict: &mut StringArena,
    remap: &mut [u32],
) -> ColumnData<u32> {
    let mut map_one = |old_c: u32| -> u32 {
        let slot = old_c as usize;
        if remap[slot] == u32::MAX {
            let id = new_dict
                .intern(old_dict.get(old_c))
                .expect("compacted arena fits in u32");
            remap[slot] = id;
        }
        remap[slot]
    };
    match codes {
        ColumnData::Sparse(mut m) => {
            for val in m.values_mut() {
                *val = map_one(*val);
            }
            ColumnData::Sparse(m)
        }
        ColumnData::Dense {
            base,
            mut values,
            present,
            count,
        } => {
            for (slot, val) in values.iter_mut().enumerate() {
                if bit(&present, slot) {
                    *val = map_one(*val);
                }
            }
            ColumnData::Dense {
                base,
                values,
                present,
                count,
            }
        }
    }
}

fn materialize_plain<C: Copy>(
    codes: ColumnData<C>,
    decode: impl Fn(C) -> String,
) -> ColumnData<String> {
    match codes {
        ColumnData::Sparse(m) => {
            let mut out = FxHashMap::with_capacity_and_hasher(m.len(), Default::default());
            for (idx, code) in m {
                out.insert(idx, decode(code));
            }
            ColumnData::Sparse(out)
        }
        ColumnData::Dense {
            base,
            values,
            present,
            count,
        } => {
            if dense_is_smaller(values.len(), count, std::mem::size_of::<String>()) {
                let mut out_vals = vec![String::new(); values.len()];
                for (slot, code) in values.into_iter().enumerate() {
                    if bit(&present, slot) {
                        out_vals[slot] = decode(code);
                    }
                }
                ColumnData::Dense {
                    base,
                    values: out_vals,
                    present,
                    count,
                }
            } else {
                let mut out = FxHashMap::with_capacity_and_hasher(count, Default::default());
                for (slot, code) in values.into_iter().enumerate() {
                    if bit(&present, slot) {
                        out.insert(base + slot, decode(code));
                    }
                }
                ColumnData::Sparse(out)
            }
        }
    }
}
