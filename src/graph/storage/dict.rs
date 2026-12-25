//! Adaptive per-column dictionary encoding for node and edge string columns (#2417).
//!
//! Low- and medium-cardinality string properties (`gender`, `status`, `country`,
//! `browserUsed`, `source_db`, ontology prefixes) repeat a small vocabulary across
//! thousands or millions of rows. Storing an owned 24-byte `String` header plus a
//! separate heap allocation per row costs ~40–54 B/row under `mimalloc` (ADR-038)
//! and requires a 0.64 fill factor before `dense_is_smaller` promotes the column
//! out of a scattered `FxHashMap`.
//!
//! [`StringData`] starts every string column dictionary-encoded:
//! - Unique UTF-8 strings live contiguously in a single `bytes: Vec<u8>` arena
//!   indexed by `offsets: Vec<u32>` and deduplicated by a local open-addressed
//!   `u32` hash table (hashing `&[u8]` slices with `FxHasher` — zero per-string
//!   heap allocations).
//! - Row slots use `ColumnData<u16>` (`2.125 B/slot` dense, break-even fill ~0.17)
//!   up to `65,535` distinct values, widening in place to `ColumnData<u32>`
//!   (`4.125 B/slot` dense, break-even fill ~0.28) if a still-repetitive column
//!   crosses `u16::MAX`.
//! - Once a column reaches [`DICT_SAMPLE_MIN`] entries (or distinct arena entries)
//!   with unique ratio `U / N > 0.50`, [`StringData`] compacts dead overwritten
//!   entries if live cardinality is still low, or automatically spills one-way to
//!   unpooled `ColumnData<String>` so high-cardinality free-text columns (`U ≈ N`)
//!   pay zero dictionary or hash-table overhead.

use std::hash::{Hash, Hasher};

use rustc_hash::{FxHashMap, FxHasher};

use super::columnar::{bit, dense_is_smaller, ColumnData};

/// Minimum row/dictionary sample size before evaluating the `U / N > 0.50`
/// cardinality fallback (#2417). Matches `PROMOTE_MIN_ENTRIES`.
pub const DICT_SAMPLE_MIN: usize = 1024;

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
    bytes: Vec<u8>,
    /// Byte offsets into `bytes`: string `id` occupies `offsets[id]..offsets[id + 1]`.
    /// Empty until the first string is interned so an empty column allocates 0 bytes.
    offsets: Vec<u32>,
    /// Power-of-two open-addressed hash table mapping `fx_hash_bytes(s)` -> `id`
    /// (`EMPTY_BUCKET` = unoccupied). Load factor is kept `<= 0.5`.
    buckets: Vec<u32>,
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
        self.bytes.len()
            + self.offsets.capacity() * std::mem::size_of::<u32>()
            + self.buckets.capacity() * std::mem::size_of::<u32>()
    }

    #[inline]
    fn get_bytes(&self, code: u32) -> &[u8] {
        let idx = code as usize;
        let start = self.offsets[idx] as usize;
        let end = self.offsets[idx + 1] as usize;
        &self.bytes[start..end]
    }

    #[inline]
    pub fn get(&self, code: u32) -> &str {
        // Every interned slice comes from a valid `&str`.
        std::str::from_utf8(self.get_bytes(code)).unwrap_or("")
    }

    #[inline]
    pub fn lookup(&self, s: &str) -> Option<u32> {
        if self.buckets.is_empty() {
            return None;
        }
        let target = s.as_bytes();
        let mask = self.buckets.len() - 1;
        let mut pos = (fx_hash_bytes(target) as usize) & mask;
        loop {
            let slot = self.buckets[pos];
            if slot == EMPTY_BUCKET {
                return None;
            }
            if self.get_bytes(slot) == target {
                return Some(slot);
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Intern `s`, returning its `u32` dictionary code, or `None` if the arena
    /// would exceed `u32` byte/entry limits.
    pub fn intern(&mut self, s: &str) -> Option<u32> {
        if let Some(existing) = self.lookup(s) {
            return Some(existing);
        }
        let next_id = self.unique_len();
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
        if (next_id + 1).saturating_mul(2) > self.buckets.len() {
            self.grow_buckets();
        }
        self.bytes.extend_from_slice(s.as_bytes());
        self.offsets.push(new_end as u32);

        let id = next_id as u32;
        let mask = self.buckets.len() - 1;
        let mut pos = (fx_hash_bytes(s.as_bytes()) as usize) & mask;
        while self.buckets[pos] != EMPTY_BUCKET {
            pos = (pos + 1) & mask;
        }
        self.buckets[pos] = id;
        Some(id)
    }

    fn grow_buckets(&mut self) {
        let new_cap = (self.buckets.len() * 2).max(8);
        let mut next_buckets = vec![EMPTY_BUCKET; new_cap];
        let mask = new_cap - 1;
        for id in 0..self.unique_len() as u32 {
            let slice = self.get_bytes(id);
            let mut pos = (fx_hash_bytes(slice) as usize) & mask;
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
        StringData::Dict16 {
            dict: StringArena::new(),
            codes: ColumnData::new(),
        }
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
        match self {
            StringData::Dict16 { codes, .. } => codes.remove(idx),
            StringData::Dict32 { codes, .. } => codes.remove(idx),
            StringData::Plain(col) => col.remove(idx),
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
        match self {
            StringData::Plain(col) => {
                col.set(idx, val);
                return;
            }
            StringData::Dict16 { dict, codes } => {
                if let Some(code) = dict.lookup(&val) {
                    codes.set(idx, code as u16);
                    return;
                }
                let next_entries = codes.len() + usize::from(!codes.has(idx));
                let next_unique = dict.unique_len() + 1;
                if (next_entries >= DICT_SAMPLE_MIN || next_unique >= DICT_SAMPLE_MIN)
                    && next_unique * 2 > next_entries
                {
                    self.compact_or_spill(next_entries);
                    self.insert_post_maintenance(idx, val);
                    return;
                }
                if dict.unique_len() > u16::MAX as usize {
                    self.widen_to_u32();
                    self.insert_post_maintenance(idx, val);
                    return;
                }
                match dict.intern(&val) {
                    Some(code) if code <= u16::MAX as u32 => {
                        codes.set(idx, code as u16);
                        return;
                    }
                    Some(_) => {
                        // Crossed 65,535 -> 65,536 on this insert.
                        self.widen_to_u32();
                        if let StringData::Dict32 { dict, codes } = self {
                            if let Some(c) = dict.lookup(&val) {
                                codes.set(idx, c);
                                return;
                            }
                        }
                    }
                    None => {}
                }
            }
            StringData::Dict32 { dict, codes } => {
                if let Some(code) = dict.lookup(&val) {
                    codes.set(idx, code);
                    return;
                }
                let next_entries = codes.len() + usize::from(!codes.has(idx));
                let next_unique = dict.unique_len() + 1;
                if (next_entries >= DICT_SAMPLE_MIN || next_unique >= DICT_SAMPLE_MIN)
                    && next_unique * 2 > next_entries
                {
                    self.compact_or_spill(next_entries);
                    self.insert_post_maintenance(idx, val);
                    return;
                }
                if let Some(code) = dict.intern(&val) {
                    codes.set(idx, code);
                    return;
                }
            }
        }
        // Arena 4 GiB limit reached: fall back to Plain.
        self.spill_to_plain();
        if let StringData::Plain(col) = self {
            col.set(idx, val);
        }
    }

    fn insert_post_maintenance(&mut self, idx: usize, val: String) {
        match self {
            StringData::Plain(col) => col.set(idx, val),
            StringData::Dict16 { dict, codes } => {
                if dict.unique_len() > u16::MAX as usize {
                    self.widen_to_u32();
                    self.insert_post_maintenance(idx, val);
                    return;
                }
                match dict.intern(&val) {
                    Some(code) if code <= u16::MAX as u32 => codes.set(idx, code as u16),
                    Some(_) => {
                        self.widen_to_u32();
                        if let StringData::Dict32 { dict, codes } = self {
                            if let Some(c) = dict.lookup(&val) {
                                codes.set(idx, c);
                            }
                        }
                    }
                    None => {
                        self.spill_to_plain();
                        if let StringData::Plain(col) = self {
                            col.set(idx, val);
                        }
                    }
                }
            }
            StringData::Dict32 { dict, codes } => match dict.intern(&val) {
                Some(code) => codes.set(idx, code),
                None => {
                    self.spill_to_plain();
                    if let StringData::Plain(col) = self {
                        col.set(idx, val);
                    }
                }
            },
        }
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
        let (arena_unique, live_unique) = match self {
            StringData::Dict16 { dict, codes } => {
                let u = dict.unique_len();
                let mut used = vec![false; u];
                let mut live = 0usize;
                codes.for_each(|_, &c| {
                    let slot = c as usize;
                    if slot < u && !used[slot] {
                        used[slot] = true;
                        live += 1;
                    }
                });
                (u, live)
            }
            StringData::Dict32 { dict, codes } => {
                let u = dict.unique_len();
                let mut used = vec![false; u];
                let mut live = 0usize;
                codes.for_each(|_, &c| {
                    let slot = c as usize;
                    if slot < u && !used[slot] {
                        used[slot] = true;
                        live += 1;
                    }
                });
                (u, live)
            }
            StringData::Plain(_) => return,
        };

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

        let taken = std::mem::replace(self, StringData::Plain(ColumnData::new()));
        match taken {
            StringData::Dict16 { dict, codes } => {
                let mut new_dict = StringArena::new();
                let mut remap = vec![u16::MAX; dict.unique_len()];
                let new_codes = remap_codes_16(codes, &dict, &mut new_dict, &mut remap);
                *self = StringData::Dict16 {
                    dict: new_dict,
                    codes: new_codes,
                };
            }
            StringData::Dict32 { dict, codes } => {
                let mut new_dict = StringArena::new();
                let mut remap = vec![u32::MAX; dict.unique_len()];
                let new_codes = remap_codes_32(codes, &dict, &mut new_dict, &mut remap);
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
