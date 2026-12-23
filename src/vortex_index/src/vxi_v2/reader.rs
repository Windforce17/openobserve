// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! High-bandwidth, zero-Vortex reader for `.vxi` Format Version 2 (`layout_gen = 3`).
//!
//! Supports BOTH standalone opening (`open_mem` / `open_ranged`) AND zero-duplicate-RTT
//! construction from `VixContainer`'s already-parsed `BlobHandle`s (`from_container_blobs`)
//! so `VixReader` reuses the single 128 KiB tail fetch alongside `SidecarMeta`, `data_footer_v1`,
//! and `o2-vix-bloom-v1`!

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    ops::Range,
    sync::{Arc, OnceLock},
};

use arrow::buffer::{BooleanBuffer, Buffer, MutableBuffer};
use bytes::Bytes;
#[cfg(test)]
use memchr::memmem;
use parking_lot::RwLock;
#[cfg(test)]
use puffin::{
    FOOTER_PAYLOAD_SIZE_SIZE, FOOTER_SIZE, MAGIC, MAGIC_SIZE,
    reader::parse_puffin_footer_from_bytes,
};
use zstd::bulk::Decompressor;

#[cfg(test)]
use super::{
    BLOB_TAG_DICT_BLOCKS_V2, BLOB_TAG_DICT_V3, BLOB_TAG_PLIST_V2,
    BLOB_TAG_TERMS_DIR_V2, BLOB_TAG_TERMS_V2, BLOB_TYPE_DICT_BLOCKS_V2, BLOB_TYPE_DICT_V3,
    BLOB_TYPE_PLIST_V2, BLOB_TYPE_TERMS_DIR_V2, BLOB_TYPE_TERMS_V2, LAYOUT_GEN_VXI_V2,
    VXI_V2_EAGER_TAIL_BYTES,
    dict_v2::scan_dict_block,
    postings_v2::{PostingV2Cursor, intersect_two_postings_v2},
};
use super::{
    BITSET_CHUNK_ROWS,
    dict_v2::{
        DictV2Index, decompress_dict_block, lookup_in_dict_block,
        scan_dict_block_while,
    },
    postings_v2::{
        BitsetChunkTag, PostingV2Header, count_posting_v2_filtered, decode_posting_v2_all,
        decode_posting_v2_complement, decode_skip_span, intersect_posting_v2_into_bitset,
        intersect_posting_v2_or_into_bitset, intersect_posting_v2_with_sorted,
        parse_posting_v2_header, posting_v2_complement_len,
        posting_v2_header_len, skip_span_ranges_for_targets, subtract_posting_v2_from_bitset,
        subtract_posting_v2_from_sorted, union_posting_v2_into_bitset,
    },
    terms_v2::{DecodedSlotBlock, PostingSlot, TermsV2Dir, decode_doc_count_block},
};
#[cfg(test)]
use crate::{
    bloom::BloomSectionEntry,
    container::{
        BLOB_TAG_BLOOM, BLOB_TYPE_BLOOM, FieldEntry, PROP_BLOOM_SECTIONS, PROP_FIELDS,
        PROP_LAYOUT_GEN, PROP_ROW_COUNT, PROP_TERM_COUNT,
    },
};
#[cfg(test)]
use crate::source::compact_bytes;
use crate::{
    bloom::{FileBloom, parse_file_blooms},
    container::BlobHandle,
    error::{Result, VixError},
    sbbf::{
        BLOCK_BYTES as SBBF_BLOCK_BYTES, block_index as sbbf_block_index,
        check_block as sbbf_check_block, hash_value as sbbf_hash_value,
    },
    source::{
        VixRangeSource, acquire_decode_permit, block_fetch, block_fetch_many_sparse,
        check_read_cancelled,
    },
};

const MAX_TERMS_DIR_RAW_BYTES: usize = 128 * 1024 * 1024;
const DICT_CACHE_CAP: usize = 128;
const DOC_COUNT_CACHE_CAP: usize = 256;
const SLOT_CACHE_CAP: usize = 128;

/// Result of `VxiV2Reader::eval_contains_with_bail`.
#[cfg(test)]
#[derive(Debug)]
pub enum ContainsEvalOutcome {
    /// No dictionary term matched (exact 0 hits, zero postings read).
    Empty,
    /// Estimated hit ratio exceeded `max_doc_ratio` — bailed out with ZERO `plist` I/O.
    BailedToDataScan {
        matched_terms: usize,
        estimated_docs: u64,
    },
    /// Exact matching sorted, deduplicated `doc_id`s from `.vxi` v2.
    Matched(Vec<u32>),
}

/// Handle returned by [`VxiV2Reader::open_plist_v2_for_ordinal`] for `VixReader::single_term_plist_cursor`.
pub enum V2PlistHandle {
    Memory {
        record: Bytes,
        doc_count: u64,
        row_count: u32,
    },
    Ranged {
        source: Arc<dyn VixRangeSource>,
        range: Range<u64>,
        prefix: Bytes,
        header: PostingV2Header,
        doc_count: u64,
        row_count: u32,
    },
}

/// Whole-input decoded metadata loaded once per v2 input during compaction `merge_indexes`.
pub struct VxiV2MergeTable {
    pub doc_counts: Vec<u32>,
    pub slot_blocks: Vec<Arc<DecodedSlotBlock>>,
    pub block_ordinals: u64,
    pub plist_bytes: Bytes,
    pub dict_blocks_bytes: Bytes,
    pub row_count: u32,
}

impl VxiV2MergeTable {
    #[inline]
    pub fn doc_count(&self, ordinal: u64) -> u32 {
        self.doc_counts[ordinal as usize]
    }

    /// Decode `ordinal`'s doc_ids (or detect dense-all) directly into `out`.
    /// Returns `Ok(true)` if the term is `DenseAll` (`0..row_count`) and `out` was left untouched;
    /// returns `Ok(false)` after appending all ascending `u32` doc_ids into `out`.
    pub fn decode_ordinal_raw(&self, ordinal: u64, out: &mut Vec<u32>) -> Result<bool> {
        let blk = (ordinal / self.block_ordinals) as usize;
        let off = (ordinal % self.block_ordinals) as usize;
        let sb = self
            .slot_blocks
            .get(blk)
            .ok_or_else(|| VixError::Malformed("vxi_v2 merge slot block OOB".into()))?;
        let dc = self.doc_count(ordinal);
        match sb.slot(off)? {
            PostingSlot::DenseAll => Ok(true),
            PostingSlot::Single(d) => {
                out.push(d);
                Ok(false)
            }
            PostingSlot::Pair(d0, d1) => {
                out.push(d0);
                out.push(d1);
                Ok(false)
            }
            PostingSlot::Inline { offset, len } => {
                out.extend(sb.decode_inline(offset, len, dc as usize)?);
                Ok(false)
            }
            PostingSlot::ExternalPlist { offset, len } => {
                let s = usize::try_from(offset)
                    .map_err(|_| VixError::Malformed("vxi_v2 merge plist offset overflow".into()))?;
                let slice = match len {
                    Some(l) => {
                        let e = s
                            .checked_add(l as usize)
                            .ok_or_else(|| VixError::Malformed("plist slice overflow".into()))?;
                        self.plist_bytes.get(s..e).ok_or_else(|| {
                            VixError::Malformed("vxi_v2 merge plist slice OOB".into())
                        })?
                    }
                    None => {
                        let hdr = self.plist_bytes.get(s..s + 4).ok_or_else(|| {
                            VixError::Malformed("vxi_v2 merge plist len prefix OOB".into())
                        })?;
                        let l = u32::from_le_bytes(hdr.try_into().unwrap()) as usize;
                        let e = (s + 4)
                            .checked_add(l)
                            .ok_or_else(|| VixError::Malformed("plist slice overflow".into()))?;
                        self.plist_bytes.get(s + 4..e).ok_or_else(|| {
                            VixError::Malformed("vxi_v2 merge plist slice OOB".into())
                        })?
                    }
                };
                out.extend(decode_posting_v2_all(slice, self.row_count)?);
                Ok(false)
            }
        }
    }
}

/// Bounded FIFO cache for decompressed blocks (never grows unbounded on cached `VixReader`s).
struct BoundedBlockCache<V> {
    map: HashMap<usize, (Arc<V>, usize)>,
    order: VecDeque<usize>,
    cap: usize,
    bytes: usize,
}

impl<V> BoundedBlockCache<V> {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            cap,
            bytes: 0,
        }
    }

    fn get(&self, key: usize) -> Option<Arc<V>> {
        self.map.get(&key).map(|(v, _)| Arc::clone(v))
    }

    /// Insert `(key, val)` charging `item_bytes` and subtracting any FIFO-evicted bytes
    /// against `memory` (while holding the cache lock, so concurrent inserts stay exact).
    /// Returns `(stored, grew)` so the caller can invoke `memory.notify()` AFTER dropping the lock.
    fn insert(
        &mut self,
        key: usize,
        val: Arc<V>,
        item_bytes: usize,
        memory: Option<&crate::reader::ReaderMemory>,
    ) -> (Arc<V>, bool) {
        if let Some((existing, _)) = self.map.get(&key) {
            return (Arc::clone(existing), false);
        }
        self.map.insert(key, (Arc::clone(&val), item_bytes));
        self.order.push_back(key);
        self.bytes = self.bytes.saturating_add(item_bytes);
        let mut evicted_bytes = 0usize;
        while self.order.len() > self.cap {
            if let Some(evict) = self.order.pop_front()
                && let Some((_, old_bytes)) = self.map.remove(&evict)
            {
                self.bytes = self.bytes.saturating_sub(old_bytes);
                evicted_bytes = evicted_bytes.saturating_add(old_bytes);
            }
        }
        if let Some(mem) = memory {
            if item_bytes > 0 {
                mem.add(item_bytes);
            }
            if evicted_bytes > 0 {
                mem.subtract(evicted_bytes);
            }
        }
        (val, item_bytes > evicted_bytes)
    }

    fn clear(&mut self) -> usize {
        let prev = self.bytes;
        self.map.clear();
        self.order.clear();
        self.bytes = 0;
        prev
    }
}

/// Unified bounds-checked blob region supporting in-memory slices, standalone tail-cached ranged
/// objects, and `VixContainer`'s `BlobHandle`s.
enum BlobRegion {
    Empty,
    Mem(Bytes),
    RangedWindow {
        source: Arc<dyn VixRangeSource>,
        base: u64,
        len: u64,
        /// Optional eager-tail slice covering `[tail_start..tail_start + tail_bytes.len()]` in
        /// absolute object coordinates. Dropped on `VxiV2Reader::demote()`.
        tail: Option<(u64, Bytes)>,
    },
}

impl BlobRegion {
    fn from_handle(handle: Option<BlobHandle>) -> Self {
        match handle {
            None => Self::Empty,
            Some(BlobHandle::Mem(b)) => Self::Mem(b),
            Some(BlobHandle::Ranged(r)) => {
                let base = r.range.start;
                let len = r.range.end.saturating_sub(r.range.start);
                if let Some((raw_source, tail_start, tail_bytes)) = r.source.unwrap_retained_tail() {
                    let tail_end = tail_start.saturating_add(tail_bytes.len() as u64);
                    // Retain the eager-tail copy ONLY when the whole blob landed inside the
                    // tail (small files stay 0-IO while hot and drop it on `demote()`). Drop
                    // partial straddling tails (~500-768 KiB suffixes of multi-MB blobs)
                    // immediately at open since `dict_v3`/`terms_dir_v2` are already parsed.
                    let tail = (tail_start <= base && tail_end >= r.range.end)
                        .then_some((tail_start, tail_bytes));
                    Self::RangedWindow {
                        source: raw_source,
                        base,
                        len,
                        tail,
                    }
                } else {
                    Self::RangedWindow {
                        source: Arc::clone(&r.source),
                        base,
                        len,
                        tail: None,
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn from_standalone_mem(data: &Bytes, range: Range<u64>) -> Result<Self> {
        if range.start >= range.end {
            return Ok(Self::Empty);
        }
        let s = usize::try_from(range.start)
            .map_err(|_| VixError::Malformed("vxi_v2 mem range start overflow".into()))?;
        let e = usize::try_from(range.end)
            .map_err(|_| VixError::Malformed("vxi_v2 mem range end overflow".into()))?;
        if e > data.len() {
            return Err(VixError::Malformed("vxi_v2 blob range OOB".into()));
        }
        Ok(Self::Mem(data.slice(s..e)))
    }

    #[cfg(test)]
    fn from_standalone_ranged(
        source: Arc<dyn VixRangeSource>,
        range: Range<u64>,
        tail_start: u64,
        tail_bytes: Bytes,
    ) -> Result<Self> {
        if range.start >= range.end {
            return Ok(Self::Empty);
        }
        if range.end > source.len() {
            return Err(VixError::Malformed("vxi_v2 ranged blob OOB".into()));
        }
        let tail_end = tail_start.saturating_add(tail_bytes.len() as u64);
        if range.start >= tail_start && range.end <= tail_end {
            let s = (range.start - tail_start) as usize;
            let e = (range.end - tail_start) as usize;
            // Compact to just this blob's bytes and retain `source` so `demote()` can drop
            // the copy and fall back to ranged fetches without pinning the whole tail buffer.
            return Ok(Self::RangedWindow {
                source,
                base: range.start,
                len: range.end - range.start,
                tail: Some((range.start, compact_bytes(tail_bytes.slice(s..e)))),
            });
        }
        Ok(Self::RangedWindow {
            source,
            base: range.start,
            len: range.end - range.start,
            tail: None,
        })
    }

    fn retained_bytes(&self, include_mem: bool, seen_sources: &mut HashSet<usize>) -> usize {
        match self {
            Self::Empty => 0,
            Self::Mem(b) => {
                if include_mem && !b.is_empty() {
                    b.len() + crate::reader::RETAINED_BYTES_OVERHEAD
                } else {
                    0
                }
            }
            Self::RangedWindow { source, tail, .. } => {
                let mut bytes = tail
                    .as_ref()
                    .map_or(0, |(_, b)| b.len() + crate::reader::RETAINED_BYTES_OVERHEAD);
                let ptr = Arc::as_ptr(source) as *const () as usize;
                if seen_sources.insert(ptr) {
                    bytes = bytes.saturating_add(source.retained_bytes());
                }
                bytes
            }
        }
    }

    fn drop_retained_tail(&mut self, seen_sources: &mut HashSet<usize>) -> usize {
        match self {
            Self::RangedWindow { source, tail, .. } => {
                let mut released = tail
                    .take()
                    .map_or(0, |(_, b)| b.len() + crate::reader::RETAINED_BYTES_OVERHEAD);
                if let Some((raw_source, _, _)) = source.unwrap_retained_tail() {
                    let ptr = Arc::as_ptr(source) as *const () as usize;
                    let before = source.retained_bytes();
                    *source = raw_source;
                    let after = source.retained_bytes();
                    if seen_sources.insert(ptr) {
                        released = released.saturating_add(before.saturating_sub(after));
                    }
                }
                released
            }
            Self::Empty | Self::Mem(_) => 0,
        }
    }

    fn len(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Mem(b) => b.len() as u64,
            Self::RangedWindow { len, .. } => *len,
        }
    }

    fn fetch_range(&self, rel: Range<u64>) -> Result<Bytes> {
        if rel.start >= rel.end {
            return Ok(Bytes::new());
        }
        if rel.end > self.len() {
            return Err(VixError::Malformed(format!(
                "vxi_v2 fetch_range {}..{} exceeds blob len {}",
                rel.start,
                rel.end,
                self.len()
            )));
        }
        match self {
            Self::Empty => Err(VixError::Malformed("vxi_v2 fetch on empty blob".into())),
            Self::Mem(b) => Ok(b.slice(rel.start as usize..rel.end as usize)),
            Self::RangedWindow {
                source, base, tail, ..
            } => {
                let abs_s = base
                    .checked_add(rel.start)
                    .ok_or_else(|| VixError::Malformed("vxi_v2 abs range overflow".into()))?;
                let abs_e = base
                    .checked_add(rel.end)
                    .ok_or_else(|| VixError::Malformed("vxi_v2 abs range overflow".into()))?;
                if let Some((t_start, t_bytes)) = tail {
                    let t_end = t_start.saturating_add(t_bytes.len() as u64);
                    if abs_s >= *t_start && abs_e <= t_end {
                        return Ok(t_bytes.slice((abs_s - *t_start) as usize..(abs_e - *t_start) as usize));
                    }
                }
                block_fetch(source.as_ref(), abs_s..abs_e)
            }
        }
    }

    fn fetch_many(&self, rels: Vec<Range<u64>>, max_gap: u64) -> Result<Vec<Bytes>> {
        if rels.is_empty() {
            return Ok(Vec::new());
        }
        let my_len = self.len();
        for r in &rels {
            if r.start < r.end && r.end > my_len {
                return Err(VixError::Malformed(format!(
                    "vxi_v2 fetch_many {}..{} exceeds blob len {my_len}",
                    r.start, r.end
                )));
            }
        }
        match self {
            Self::Empty => Ok(vec![Bytes::new(); rels.len()]),
            Self::Mem(b) => Ok(rels
                .into_iter()
                .map(|r| {
                    if r.start < r.end {
                        b.slice(r.start as usize..r.end as usize)
                    } else {
                        Bytes::new()
                    }
                })
                .collect()),
            Self::RangedWindow {
                source, base, tail, ..
            } => {
                let mut results = vec![Bytes::new(); rels.len()];
                let mut miss_pos = Vec::new();
                let mut miss_ranges = Vec::new();
                for (i, r) in rels.into_iter().enumerate() {
                    if r.start >= r.end {
                        continue;
                    }
                    let abs_s = base
                        .checked_add(r.start)
                        .ok_or_else(|| VixError::Malformed("vxi_v2 abs range overflow".into()))?;
                    let abs_e = base
                        .checked_add(r.end)
                        .ok_or_else(|| VixError::Malformed("vxi_v2 abs range overflow".into()))?;
                    if let Some((t_start, t_bytes)) = tail {
                        let t_end = t_start.saturating_add(t_bytes.len() as u64);
                        if abs_s >= *t_start && abs_e <= t_end {
                            results[i] = t_bytes
                                .slice((abs_s - *t_start) as usize..(abs_e - *t_start) as usize);
                            continue;
                        }
                    }
                    miss_pos.push(i);
                    miss_ranges.push(abs_s..abs_e);
                }
                if !miss_ranges.is_empty() {
                    let fetched = block_fetch_many_sparse(source.as_ref(), miss_ranges, max_gap)?;
                    for (pos, bytes) in miss_pos.into_iter().zip(fetched) {
                        results[pos] = bytes;
                    }
                }
                Ok(results)
            }
        }
    }

    fn all_bytes(&self) -> Result<Bytes> {
        let len = self.len();
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.fetch_range(0..len)
    }

    fn ranged_source_and_base(&self) -> Option<(Arc<dyn VixRangeSource>, u64)> {
        match self {
            Self::RangedWindow { source, base, .. } => Some((Arc::clone(source), *base)),
            _ => None,
        }
    }
}

/// Reader for `.vxi` Format Version 2 (`layout_gen = 3`).
enum FieldLookup {
    Shared(crate::sidecar_meta::FieldTable),
    #[cfg(test)]
    Owned(HashMap<String, u16>),
}

impl FieldLookup {
    fn get(&self, field: &str) -> Option<u16> {
        match self {
            Self::Shared(table) => table
                .iter()
                .enumerate()
                .find(|(_, entry)| entry.name == field)
                .and_then(|(idx, _)| u16::try_from(idx).ok()),
            #[cfg(test)]
            Self::Owned(map) => map.get(field).copied(),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            // Owned by `VixReader` and charged once in `VixReader::initialize_memory`.
            Self::Shared(_) => 0,
            #[cfg(test)]
            Self::Owned(map) => {
                crate::reader::hash_table_bytes::<(String, u16)>(map.capacity())
                    + map.keys().map(String::capacity).sum::<usize>()
            }
        }
    }
}

pub struct VxiV2Reader {
    row_count: u32,
    term_count: u32,
    fields: FieldLookup,
    dict_index: DictV2Index,
    terms_dir: TermsV2Dir,
    plist_region: BlobRegion,
    dict_blocks_region: BlobRegion,
    terms_region: BlobRegion,
    bloom_region: Option<BlobRegion>,
    has_bloom_sections_prop: bool,
    bloom_sections: HashMap<String, (u64, u32)>,
    blooms: RwLock<Option<HashMap<String, FileBloom>>>,
    dict_block_cache: RwLock<BoundedBlockCache<Vec<u8>>>,
    doc_count_cache: RwLock<BoundedBlockCache<Vec<u32>>>,
    slot_block_cache: RwLock<BoundedBlockCache<DecodedSlotBlock>>,
    memory: OnceLock<Arc<crate::reader::ReaderMemory>>,
}

impl VxiV2Reader {
    /// Construct directly from `VixContainer`'s already-parsed `BlobHandle`s (ZERO extra tail RTTs
    /// when `dict_v3` and `terms_dir_v2` landed inside `parse_container_ranged`'s eager tail).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_container_blobs(
        row_count: u64,
        term_count: u64,
        fields: crate::sidecar_meta::FieldTable,
        dict_v3: Option<BlobHandle>,
        terms_dir_v2: Option<BlobHandle>,
        dict_blocks_v2: Option<BlobHandle>,
        terms_v2: Option<BlobHandle>,
        plist_v2: Option<BlobHandle>,
    ) -> Result<Self> {
        let row_count_u32 = u32::try_from(row_count)
            .map_err(|_| VixError::Malformed(format!("vxi_v2 row_count {row_count} exceeds u32")))?;
        let term_count_u32 = u32::try_from(term_count)
            .map_err(|_| VixError::Malformed(format!("vxi_v2 term_count {term_count} exceeds u32")))?;

        let (dict_bytes, dir_bytes) = match (dict_v3, terms_dir_v2) {
            (Some(BlobHandle::Ranged(dr)), Some(BlobHandle::Ranged(tr)))
                if Arc::ptr_eq(&dr.source, &tr.source) =>
            {
                let fetched = block_fetch_many_sparse(
                    dr.source.as_ref(),
                    vec![dr.range.clone(), tr.range.clone()],
                    64 * 1024,
                )?;
                (Some(fetched[0].clone()), Some(fetched[1].clone()))
            }
            (d, t) => (
                d.map(|h| h.bytes()).transpose()?,
                t.map(|h| h.bytes()).transpose()?,
            ),
        };

        let dict_index = match dict_bytes {
            Some(b) if !b.is_empty() => DictV2Index::parse_zstd(&b)?,
            _ => DictV2Index::empty(),
        };
        let terms_dir = match dir_bytes {
            Some(td) if td.len() >= 4 => {
                let dir_raw_len = u32::from_le_bytes(td[0..4].try_into().unwrap()) as usize;
                if dir_raw_len > MAX_TERMS_DIR_RAW_BYTES {
                    return Err(VixError::Malformed(format!(
                        "terms_v2 dir raw_len {dir_raw_len} exceeds cap"
                    )));
                }
                let _dir_mem = crate::source::current_reader_memory_if_present()
                    .map(|mem| mem.reserve(dir_raw_len))
                    .transpose()?;
                let raw = zstd::bulk::decompress(&td[4..], dir_raw_len)
                    .map_err(|e| VixError::Malformed(format!("terms_v2 dir zstd: {e}")))?;
                TermsV2Dir::parse(&raw)?
            }
            _ => TermsV2Dir {
                term_count: 0,
                block_ordinals: super::TERMS_V2_BLOCK_ORDINALS as u32,
                doc_count_blocks: Vec::new(),
                slot_blocks: Vec::new(),
            },
        };

        if term_count_u32 > 0 {
            if dict_index.blocks.is_empty() {
                return Err(VixError::Malformed("vxi_v2 dict_v3 has no blocks for non-empty index".into()));
            }
            if terms_dir.term_count != term_count_u32 {
                return Err(VixError::Malformed(format!(
                    "vxi_v2 terms_dir term_count {} != header {term_count_u32}",
                    terms_dir.term_count
                )));
            }
        }

        Ok(Self {
            row_count: row_count_u32,
            term_count: term_count_u32,
            fields: FieldLookup::Shared(fields),
            dict_index,
            terms_dir,
            plist_region: BlobRegion::from_handle(plist_v2),
            dict_blocks_region: BlobRegion::from_handle(dict_blocks_v2),
            terms_region: BlobRegion::from_handle(terms_v2),
            bloom_region: None,
            has_bloom_sections_prop: true,
            bloom_sections: HashMap::new(),
            blooms: RwLock::new(None),
            dict_block_cache: RwLock::new(BoundedBlockCache::new(DICT_CACHE_CAP)),
            doc_count_cache: RwLock::new(BoundedBlockCache::new(DOC_COUNT_CACHE_CAP)),
            slot_block_cache: RwLock::new(BoundedBlockCache::new(SLOT_CACHE_CAP)),
            memory: OnceLock::new(),
        })
    }

    /// Open from an in-memory `.vxi` v2 buffer.
    #[cfg(test)]
    pub fn open_mem(data: Bytes) -> Result<Self> {
        Self::open_standalone(None, Some(data.clone()), data.len() as u64, 0, data)
    }

    /// 1-RTT fat-tail ranged open of a standalone `.vxi` v2 sidecar.
    #[cfg(test)]
    pub fn open_ranged(source: Arc<dyn VixRangeSource>) -> Result<Self> {
        let total = source.len();
        if total < MAGIC_SIZE * 2 + FOOTER_SIZE {
            return Err(VixError::Malformed(format!(
                "vxi_v2 too small: {total} bytes"
            )));
        }
        let mut tail_start = total.saturating_sub(VXI_V2_EAGER_TAIL_BYTES);
        let mut tail = block_fetch(source.as_ref(), tail_start..total)?;
        if tail.len() < FOOTER_SIZE as usize
            || tail[tail.len() - MAGIC_SIZE as usize..] != MAGIC
        {
            return Err(VixError::Malformed("vxi_v2 puffin tail magic mismatch".into()));
        }
        let payload_size = u64::from(u32::from_le_bytes(
            tail[tail.len() - FOOTER_SIZE as usize
                ..tail.len() - FOOTER_SIZE as usize + FOOTER_PAYLOAD_SIZE_SIZE as usize]
                .try_into()
                .unwrap(),
        ));
        let footer_region = MAGIC_SIZE
            .checked_add(payload_size)
            .and_then(|v| v.checked_add(FOOTER_SIZE))
            .ok_or_else(|| VixError::Malformed("vxi_v2 footer_region overflow".into()))?;
        if footer_region > total {
            return Err(VixError::Malformed("vxi_v2 footer_region exceeds file len".into()));
        }
        if footer_region > tail.len() as u64 {
            let new_start = total
                .checked_sub(footer_region)
                .ok_or_else(|| VixError::Malformed("vxi_v2 footer start underflow".into()))?;
            let prefix = block_fetch(source.as_ref(), new_start..tail_start)?;
            let mut merged = Vec::with_capacity(prefix.len() + tail.len());
            merged.extend_from_slice(&prefix);
            merged.extend_from_slice(&tail);
            tail = Bytes::from(merged);
            tail_start = new_start;
        }
        Self::open_standalone(Some(source), None, total, tail_start, tail)
    }

    #[cfg(test)]
    fn open_standalone(
        ranged_source: Option<Arc<dyn VixRangeSource>>,
        mem_data: Option<Bytes>,
        total: u64,
        tail_start: u64,
        tail: Bytes,
    ) -> Result<Self> {
        let puffin = parse_puffin_footer_from_bytes(&tail)
            .map_err(|e| VixError::Malformed(format!("vxi_v2 puffin footer: {e:#}")))?;
        let layout_gen = puffin.properties.get(PROP_LAYOUT_GEN).map(String::as_str);
        if layout_gen != Some(LAYOUT_GEN_VXI_V2) {
            return Err(VixError::UnsupportedFormat(format!(
                "expected vxi_v2 layout_gen={LAYOUT_GEN_VXI_V2}, got {layout_gen:?}"
            )));
        }
        let row_count: u32 = puffin
            .properties
            .get(PROP_ROW_COUNT)
            .ok_or_else(|| VixError::Malformed("vxi_v2 missing row_count".into()))?
            .parse()
            .map_err(|_| VixError::Malformed("vxi_v2 bad row_count".into()))?;
        let term_count: u32 = puffin
            .properties
            .get(PROP_TERM_COUNT)
            .ok_or_else(|| VixError::Malformed("vxi_v2 missing term_count".into()))?
            .parse()
            .map_err(|_| VixError::Malformed("vxi_v2 bad term_count".into()))?;

        let mut fields_by_name = HashMap::new();
        if let Some(fields_json) = puffin.properties.get(PROP_FIELDS) {
            let entries: Vec<FieldEntry> = serde_json::from_str(fields_json)?;
            for (idx, e) in entries.into_iter().enumerate() {
                if let Ok(fid) = u16::try_from(idx) {
                    fields_by_name.insert(e.name, fid);
                }
            }
        }
        let mut bloom_sections = HashMap::new();
        let mut has_bloom_sections_prop = false;
        if let Some(sec_json) = puffin.properties.get(PROP_BLOOM_SECTIONS)
            && let Ok(entries) = serde_json::from_str::<Vec<BloomSectionEntry>>(sec_json)
        {
            has_bloom_sections_prop = true;
            for (field, body_off, num_blocks, _) in entries {
                if num_blocks > 0 {
                    bloom_sections.insert(field, (body_off, num_blocks));
                }
            }
        }

        let mut plist_range = 0..0u64;
        let mut dict_blocks_range = 0..0u64;
        let mut terms_range = 0..0u64;
        let mut terms_dir_range = 0..0u64;
        let mut dict_range = 0..0u64;
        let mut bloom_range = None;
        for b in &puffin.blobs {
            let end = b
                .offset
                .checked_add(b.length)
                .ok_or_else(|| VixError::Malformed("vxi_v2 blob length overflow".into()))?;
            if end > total {
                return Err(VixError::Malformed("vxi_v2 blob extends past EOF".into()));
            }
            let r = b.offset..end;
            let tag = b.properties.get("blob_tag").map(String::as_str);
            match (tag, b.blob_type.as_str()) {
                (Some(BLOB_TAG_PLIST_V2), BLOB_TYPE_PLIST_V2) => plist_range = r,
                (Some(BLOB_TAG_DICT_BLOCKS_V2), BLOB_TYPE_DICT_BLOCKS_V2) => dict_blocks_range = r,
                (Some(BLOB_TAG_TERMS_V2), BLOB_TYPE_TERMS_V2) => terms_range = r,
                (Some(BLOB_TAG_TERMS_DIR_V2), BLOB_TYPE_TERMS_DIR_V2) => terms_dir_range = r,
                (Some(BLOB_TAG_DICT_V3), BLOB_TYPE_DICT_V3) => dict_range = r,
                (Some(BLOB_TAG_BLOOM), BLOB_TYPE_BLOOM) => bloom_range = Some(r),
                _ => {}
            }
        }

        let make_region = |range: Range<u64>| -> Result<BlobRegion> {
            if let Some(ref data) = mem_data {
                BlobRegion::from_standalone_mem(data, range)
            } else {
                BlobRegion::from_standalone_ranged(
                    Arc::clone(ranged_source.as_ref().unwrap()),
                    range,
                    tail_start,
                    tail.clone(),
                )
            }
        };

        // Load `dict_v3` and `terms_dir_v2` in at most 1 batched RTT (0 extra RTTs if inside tail!).
        let has_dict = dict_range.start < dict_range.end;
        let has_terms_dir = terms_dir_range.start + 4 < terms_dir_range.end;
        let (dict_bytes, dir_bytes) = if let Some(ref data) = mem_data {
            (
                has_dict.then(|| data.slice(dict_range.start as usize..dict_range.end as usize)),
                has_terms_dir
                    .then(|| data.slice(terms_dir_range.start as usize..terms_dir_range.end as usize)),
            )
        } else {
            let src = ranged_source.as_ref().unwrap();
            let tail_end = tail_start.saturating_add(tail.len() as u64);
            let mut want = Vec::with_capacity(2);
            let mut d_out = None;
            let mut t_out = None;
            if has_dict {
                if dict_range.start >= tail_start && dict_range.end <= tail_end {
                    d_out = Some(
                        tail.slice((dict_range.start - tail_start) as usize..(dict_range.end - tail_start) as usize),
                    );
                } else {
                    want.push((0usize, dict_range.clone()));
                }
            }
            if has_terms_dir {
                if terms_dir_range.start >= tail_start && terms_dir_range.end <= tail_end {
                    t_out = Some(tail.slice(
                        (terms_dir_range.start - tail_start) as usize
                            ..(terms_dir_range.end - tail_start) as usize,
                    ));
                } else {
                    want.push((1usize, terms_dir_range.clone()));
                }
            }
            if !want.is_empty() {
                let ranges: Vec<Range<u64>> = want.iter().map(|(_, r)| r.clone()).collect();
                let fetched = block_fetch_many_sparse(src.as_ref(), ranges, 64 * 1024)?;
                for ((which, _), bytes) in want.into_iter().zip(fetched) {
                    if which == 0 {
                        d_out = Some(bytes);
                    } else {
                        t_out = Some(bytes);
                    }
                }
            }
            (d_out, t_out)
        };

        let dict_index = match dict_bytes {
            Some(b) => DictV2Index::parse_zstd(&b)?,
            None => DictV2Index::empty(),
        };
        let terms_dir = match dir_bytes {
            Some(td) if td.len() >= 4 => {
                let dir_raw_len = u32::from_le_bytes(td[0..4].try_into().unwrap()) as usize;
                if dir_raw_len > MAX_TERMS_DIR_RAW_BYTES {
                    return Err(VixError::Malformed(format!(
                        "terms_v2 dir raw_len {dir_raw_len} exceeds cap"
                    )));
                }
                let _dir_mem = crate::source::current_reader_memory_if_present()
                    .map(|mem| mem.reserve(dir_raw_len))
                    .transpose()?;
                let raw = zstd::bulk::decompress(&td[4..], dir_raw_len)
                    .map_err(|e| VixError::Malformed(format!("terms_v2 dir zstd: {e}")))?;
                TermsV2Dir::parse(&raw)?
            }
            _ => TermsV2Dir {
                term_count: 0,
                block_ordinals: super::TERMS_V2_BLOCK_ORDINALS as u32,
                doc_count_blocks: Vec::new(),
                slot_blocks: Vec::new(),
            },
        };

        Ok(Self {
            row_count,
            term_count,
            fields: FieldLookup::Owned(fields_by_name),
            dict_index,
            terms_dir,
            plist_region: make_region(plist_range)?,
            dict_blocks_region: make_region(dict_blocks_range)?,
            terms_region: make_region(terms_range)?,
            bloom_region: bloom_range.map(make_region).transpose()?,
            has_bloom_sections_prop,
            bloom_sections,
            blooms: RwLock::new(None),
            dict_block_cache: RwLock::new(BoundedBlockCache::new(DICT_CACHE_CAP)),
            doc_count_cache: RwLock::new(BoundedBlockCache::new(DOC_COUNT_CACHE_CAP)),
            slot_block_cache: RwLock::new(BoundedBlockCache::new(SLOT_CACHE_CAP)),
            memory: OnceLock::new(),
        })
    }

    pub(crate) fn track_memory(&self, memory: Arc<crate::reader::ReaderMemory>) {
        let _ = self.memory.set(memory);
    }

    fn reserve_memory(&self, bytes: usize) -> Result<Option<crate::reader::PendingMemory>> {
        if bytes == 0 {
            return Ok(None);
        }
        match self.memory.get() {
            Some(mem) => mem.reserve(bytes).map(Some),
            None => Ok(None),
        }
    }

    pub fn row_count(&self) -> u32 {
        self.row_count
    }

    pub fn term_count(&self) -> u32 {
        self.term_count
    }

    pub fn field_id(&self, field: &str) -> Option<u16> {
        self.fields.get(field)
    }

    pub fn dict_index(&self) -> &DictV2Index {
        &self.dict_index
    }

    pub fn terms_dir(&self) -> &TermsV2Dir {
        &self.terms_dir
    }

    pub fn field_compressed_dict_bytes(&self, fid: u16) -> u64 {
        self.dict_index.field_compressed_bytes(fid)
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes_with_mode(true)
    }

    pub(crate) fn retained_bytes_with_mode(&self, include_mem_regions: bool) -> usize {
        let mut seen_sources = HashSet::new();
        let region_bytes = [
            Some(&self.plist_region),
            Some(&self.dict_blocks_region),
            Some(&self.terms_region),
            self.bloom_region.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(|r| r.retained_bytes(include_mem_regions, &mut seen_sources))
        .sum::<usize>();
        let bloom_sections_bytes =
            crate::reader::hash_table_bytes::<(String, (u64, u32))>(self.bloom_sections.capacity())
                + self
                    .bloom_sections
                    .keys()
                    .map(String::capacity)
                    .sum::<usize>();
        let blooms_bytes = self.blooms.read().as_ref().map_or(0, Self::blooms_map_bytes);
        self.dict_index.memory_size()
            + self.terms_dir.memory_size()
            + self.fields.heap_bytes()
            + bloom_sections_bytes
            + blooms_bytes
            + region_bytes
            + self.dict_block_cache.read().bytes
            + self.doc_count_cache.read().bytes
            + self.slot_block_cache.read().bytes
    }

    fn blooms_map_bytes(map: &HashMap<String, FileBloom>) -> usize {
        crate::reader::hash_table_bytes::<(String, FileBloom)>(map.capacity())
            + map
                .iter()
                .map(|(k, b)| {
                    k.capacity()
                        + b.field.capacity()
                        + b.bytes.len()
                        + crate::reader::RETAINED_BYTES_OVERHEAD
                })
                .sum::<usize>()
    }

    pub fn clear_caches(&self) -> usize {
        self.dict_block_cache.write().clear()
            + self.doc_count_cache.write().clear()
            + self.slot_block_cache.write().clear()
    }

    /// Release all re-fetchable caches AND eager-tail copies held by `BlobRegion`s.
    /// Returns the exact bytes released (matching `retained_bytes_with_mode`).
    pub fn demote(&mut self) -> usize {
        let mut released = self.clear_caches();
        if let Some(blooms) = self.blooms.get_mut().take() {
            released = released.saturating_add(Self::blooms_map_bytes(&blooms));
        }
        let mut seen_sources = HashSet::new();
        for region in [
            Some(&mut self.plist_region),
            Some(&mut self.dict_blocks_region),
            Some(&mut self.terms_region),
            self.bloom_region.as_mut(),
        ]
        .into_iter()
        .flatten()
        {
            released = released.saturating_add(region.drop_retained_tail(&mut seen_sources));
        }
        released
    }

    #[cfg(test)]
    fn composite_key(fid: u16, token: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(2 + token.len());
        key.extend_from_slice(&fid.to_be_bytes());
        key.extend_from_slice(token);
        key
    }

    /// Optional bloom check: returns `false` if the bloom filter PROVES `token` is absent.
    pub fn bloom_may_contain(&self, field: &str, token: &[u8]) -> Result<bool> {
        let Some(region) = self.bloom_region.as_ref() else {
            return Ok(true);
        };
        if let Some(&(body_off, num_blocks)) = self.bloom_sections.get(field) {
            let hash = sbbf_hash_value(token);
            let bidx = sbbf_block_index(hash, num_blocks) as u64;
            let rel = body_off
                .checked_add(bidx.saturating_mul(SBBF_BLOCK_BYTES as u64))
                .ok_or_else(|| VixError::Malformed("bloom offset overflow".into()))?;
            let bytes = region.fetch_range(rel..rel + SBBF_BLOCK_BYTES as u64)?;
            if bytes.len() == SBBF_BLOCK_BYTES {
                let block: &[u8; SBBF_BLOCK_BYTES] = bytes.as_ref().try_into().unwrap();
                return Ok(sbbf_check_block(block, hash));
            }
        }
        if self.has_bloom_sections_prop {
            return Ok(true);
        }
        if self.blooms.read().is_none() {
            let bytes = region.all_bytes()?;
            let parsed = parse_file_blooms(&bytes)?;
            let mut map = HashMap::with_capacity(parsed.len());
            for b in parsed {
                map.insert(b.field.clone(), b);
            }
            let added = {
                let mut slot = self.blooms.write();
                if slot.is_none() {
                    let sz = Self::blooms_map_bytes(&map);
                    *slot = Some(map);
                    sz
                } else {
                    0
                }
            };
            if added > 0
                && let Some(mem) = self.memory.get()
            {
                mem.add(added);
                mem.notify();
            }
        }
        let guard = self.blooms.read();
        if let Some(map) = guard.as_ref()
            && let Some(fb) = map.get(field)
        {
            let hash = sbbf_hash_value(token);
            let bidx = sbbf_block_index(hash, fb.num_blocks) as usize;
            let off = bidx * SBBF_BLOCK_BYTES;
            if let Some(slice) = fb.bytes.get(off..off + SBBF_BLOCK_BYTES) {
                let block: &[u8; SBBF_BLOCK_BYTES] = slice.try_into().unwrap();
                return Ok(sbbf_check_block(block, hash));
            }
        }
        Ok(true)
    }

    /// Batch-fetch and cache any missing `dict_blocks_v2` blocks in ONE parallel `fetch_many` RTT.
    /// Decompression runs WITHOUT holding the cache write lock!
    fn load_dict_blocks(&self, block_ids: &[usize]) -> Result<Vec<Arc<Vec<u8>>>> {
        let mut out: Vec<Option<Arc<Vec<u8>>>> = vec![None; block_ids.len()];
        let mut missing_unique: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        {
            let cache = self.dict_block_cache.read();
            for (i, &bid) in block_ids.iter().enumerate() {
                if bid >= self.dict_index.blocks.len() {
                    return Err(VixError::Malformed(format!("dict_v2 block {bid} OOB")));
                }
                if let Some(hit) = cache.get(bid) {
                    out[i] = Some(hit);
                } else {
                    missing_unique.entry(bid).or_default().push(i);
                }
            }
        }
        if !missing_unique.is_empty() {
            check_read_cancelled()?;
            let bids: Vec<usize> = missing_unique.keys().copied().collect();
            let ranges: Vec<Range<u64>> = bids
                .iter()
                .map(|&bid| {
                    let m = &self.dict_index.blocks[bid];
                    m.blocks_offset..m.blocks_offset + u64::from(m.comp_len)
                })
                .collect();
            let fetched = self.dict_blocks_region.fetch_many(ranges, 64 * 1024)?;
            let est_raw_bytes: usize = bids
                .iter()
                .fold(0usize, |acc, &bid| {
                    acc.saturating_add(self.dict_index.blocks[bid].raw_len as usize)
                });
            let _batch_mem = self.reserve_memory(est_raw_bytes)?;
            let mut dec = Decompressor::new()
                .map_err(|e| VixError::Malformed(format!("dict_v2 zstd dec: {e}")))?;
            let mut scratch = Vec::with_capacity(72 * 1024);
            let mut decoded_pairs = Vec::with_capacity(bids.len());
            for (bid, comp) in bids.into_iter().zip(fetched) {
                check_read_cancelled()?;
                let m = &self.dict_index.blocks[bid];
                let raw = decompress_dict_block(&comp, m, &mut dec, &mut scratch)?;
                let v = raw.to_vec();
                let sz = v.capacity();
                decoded_pairs.push((bid, Arc::new(v), sz));
            }
            let mem = self.memory.get().map(Arc::as_ref);
            let mut grew = false;
            {
                let mut cache = self.dict_block_cache.write();
                for (bid, arc, sz) in decoded_pairs {
                    let (stored, item_grew) = cache.insert(bid, arc, sz, mem);
                    grew |= item_grew;
                    for slot in missing_unique.remove(&bid).unwrap() {
                        out[slot] = Some(Arc::clone(&stored));
                    }
                }
            }
            if grew && let Some(mem) = mem {
                mem.notify();
            }
        }
        Ok(out.into_iter().map(Option::unwrap).collect())
    }

    /// Exact lookup of a pre-encoded composite key `{fid u16 BE}{token}` -> `Option<ordinal>`.
    pub fn lookup_exact_key(&self, key: &[u8]) -> Result<Option<u64>> {
        if self.term_count == 0 {
            return Ok(None);
        }
        let Some(bid) = self.dict_index.find_block(key)? else {
            return Ok(None);
        };
        let blocks = self.load_dict_blocks(&[bid])?;
        let Some(local_idx) = lookup_in_dict_block(&blocks[0], key)? else {
            return Ok(None);
        };
        let ord = u64::from(self.dict_index.blocks[bid].first_ordinal) + u64::from(local_idx);
        if ord >= u64::from(self.term_count) {
            return Err(VixError::Malformed("dict_v2 resolved ordinal OOB".into()));
        }
        Ok(Some(ord))
    }

    /// Check if `key` is PROVABLY absent using ONLY already-cached dict blocks (0 I/O).
    /// Returns `Ok(true)` if provably absent, `Ok(false)` if present or block not cached.
    pub fn cached_key_misses(&self, key: &[u8]) -> Result<bool> {
        if self.term_count == 0 {
            return Ok(true);
        }
        let Some(bid) = self.dict_index.find_block(key)? else {
            return Ok(true);
        };
        let cached = self.dict_block_cache.read().get(bid);
        let Some(raw) = cached else {
            return Ok(false);
        };
        Ok(lookup_in_dict_block(&raw, key)?.is_none())
    }

    /// Exact point lookup of one `(field, token)` -> `Option<ordinal>`.
    #[cfg(test)]
    pub fn lookup_exact(&self, field: &str, token: &[u8]) -> Result<Option<u64>> {
        let Some(fid) = self.field_id(field) else {
            return Ok(None);
        };
        let key = Self::composite_key(fid, token);
        self.lookup_exact_key(&key)
    }

    /// Batched exact lookup for multiple `(field, token)` keys in ONE single `fetch_many` RTT.
    #[cfg(test)]
    pub fn lookup_exact_batch(&self, terms: &[(&str, &[u8])]) -> Result<Vec<Option<u64>>> {
        let mut results = vec![None; terms.len()];
        let mut plan: Vec<(usize, Vec<u8>, usize)> = Vec::new();
        for (i, &(field, token)) in terms.iter().enumerate() {
            let Some(fid) = self.field_id(field) else {
                continue;
            };
            let key = Self::composite_key(fid, token);
            if let Some(bid) = self.dict_index.find_block(&key)? {
                plan.push((i, key, bid));
            }
        }
        if plan.is_empty() {
            return Ok(results);
        }
        let bids: Vec<usize> = plan.iter().map(|p| p.2).collect();
        let blocks = self.load_dict_blocks(&bids)?;
        for ((orig_idx, key, bid), raw) in plan.into_iter().zip(blocks) {
            if let Some(local_idx) = lookup_in_dict_block(&raw, &key)? {
                results[orig_idx] = Some(
                    u64::from(self.dict_index.blocks[bid].first_ordinal) + u64::from(local_idx),
                );
            }
        }
        Ok(results)
    }

    /// Batched exact lookup for arbitrary `(leaf_idx, key)` pairs (used by `VixReader::resolve_points_in`).
    pub fn resolve_composite_keys_batch(
        &self,
        queries: &[(usize, Vec<u8>)],
        out_len: usize,
    ) -> Result<Vec<Vec<u64>>> {
        let mut out = vec![Vec::new(); out_len];
        if self.term_count == 0 || queries.is_empty() {
            return Ok(out);
        }
        let mut plan: Vec<(usize, &Vec<u8>, usize)> = Vec::with_capacity(queries.len());
        for (leaf_idx, key) in queries {
            check_read_cancelled()?;
            if let Some(bid) = self.dict_index.find_block(key)? {
                plan.push((*leaf_idx, key, bid));
            }
        }
        if plan.is_empty() {
            return Ok(out);
        }
        let bids: Vec<usize> = plan.iter().map(|p| p.2).collect();
        let blocks = self.load_dict_blocks(&bids)?;
        for ((leaf_idx, key, bid), raw) in plan.into_iter().zip(blocks) {
            check_read_cancelled()?;
            if let Some(local_idx) = lookup_in_dict_block(&raw, key)? {
                let ord = u64::from(self.dict_index.blocks[bid].first_ordinal) + u64::from(local_idx);
                if ord >= u64::from(self.term_count) {
                    return Err(VixError::Malformed("dict_v2 point ordinal OOB".into()));
                }
                out[leaf_idx].push(ord);
            }
        }
        Ok(out)
    }

    /// Estimate compressed bytes of distinct `dict_blocks_v2` blocks touched by `keys` (0 I/O).
    pub fn planned_point_bytes_for_keys(&self, keys: &[Vec<u8>], cap: u64) -> Result<u64> {
        if self.term_count == 0 || keys.is_empty() {
            return Ok(0);
        }
        let mut seen = std::collections::HashSet::new();
        let mut bytes = 0u64;
        for key in keys {
            if let Some(bid) = self.dict_index.find_block(key)?
                && seen.insert(bid)
            {
                bytes = bytes.saturating_add(u64::from(self.dict_index.blocks[bid].comp_len));
                if bytes > cap {
                    break;
                }
            }
        }
        Ok(bytes)
    }

    /// Stream all keys in `[lower, upper]` / `[lower, upper)` in strictly ascending order
    /// (used by `VixReader::scan_key_range` for Prefix, Contains, Regex, Fuzzy, FullText,
    /// `field_string_value_terms`, etc.).
    pub fn scan_key_range(
        &self,
        lower: &[u8],
        upper: Option<(&[u8], bool)>,
        mut on_key: impl FnMut(&[u8], u64) -> bool,
    ) -> Result<()> {
        if self.term_count == 0 || self.dict_index.blocks.is_empty() {
            return Ok(());
        }
        let start = self.dict_index.find_block(lower)?.unwrap_or(0);
        let mut last = match upper {
            Some((bound, _)) => self.dict_index.find_block(bound)?.unwrap_or(start).max(start),
            None => self.dict_index.blocks.len().saturating_sub(1),
        }
        .min(self.dict_index.blocks.len().saturating_sub(1));
        if let Some((bound, inclusive)) = upper
            && !self.dict_index.block_starts_before(last, bound, inclusive)?
        {
            if last == 0 {
                return Ok(());
            }
            last -= 1;
        }
        if start > last {
            return Ok(());
        }

        // Batch-fetch in bounded 8 MiB compressed windows without polluting point-lookup cache!
        const WINDOW_COMP_BYTES: u64 = 8 * 1024 * 1024;
        const WINDOW_MAX_BLOCKS: usize = 256;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("dict_v2 scan zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(72 * 1024);

        let mut cur = start;
        let mut done = false;
        while cur <= last && !done {
            check_read_cancelled()?;
            let mut win_end = cur;
            let mut win_bytes = 0u64;
            let mut ranges = Vec::new();
            while win_end <= last && (win_end - cur) < WINDOW_MAX_BLOCKS {
                let m = &self.dict_index.blocks[win_end];
                let clen = u64::from(m.comp_len);
                if win_end > cur && win_bytes.saturating_add(clen) > WINDOW_COMP_BYTES {
                    break;
                }
                win_bytes = win_bytes.saturating_add(clen);
                ranges.push(m.blocks_offset..m.blocks_offset + clen);
                win_end += 1;
            }
            let fetched = self.dict_blocks_region.fetch_many(ranges, 1024 * 1024)?;
            let _win_mem = self.reserve_memory(win_bytes as usize)?;
            for (offset_idx, comp) in fetched.into_iter().enumerate() {
                check_read_cancelled()?;
                let b = cur + offset_idx;
                let m = &self.dict_index.blocks[b];
                let raw = decompress_dict_block(&comp, m, &mut dec, &mut scratch)?;
                let first_ord = u64::from(m.first_ordinal);
                scan_dict_block_while(raw, |local_idx, key| {
                    if key < lower {
                        return true;
                    }
                    if let Some((bound, inclusive)) = upper
                        && ((inclusive && key > bound) || (!inclusive && key >= bound))
                    {
                        done = true;
                        return false;
                    }
                    if !on_key(key, first_ord + u64::from(local_idx)) {
                        done = true;
                        return false;
                    }
                    true
                })?;
                if done {
                    break;
                }
            }
            cur = win_end;
        }
        Ok(())
    }

    /// Global ordinal of the first key `>= target` (or `term_count` if all keys `< target`).
    pub fn ordinal_lower_bound(&self, target: &[u8]) -> Result<u64> {
        if self.term_count == 0 || self.dict_index.blocks.is_empty() {
            return Ok(0);
        }
        let Some(bid) = self.dict_index.find_block(target)? else {
            return Ok(0);
        };
        let blocks = self.load_dict_blocks(&[bid])?;
        let first_ord = u64::from(self.dict_index.blocks[bid].first_ordinal);
        let mut found: Option<u64> = None;
        scan_dict_block_while(&blocks[0], |local_idx, key| {
            if key >= target {
                found = Some(first_ord + u64::from(local_idx));
                false
            } else {
                true
            }
        })?;
        if let Some(ord) = found {
            return Ok(ord);
        }
        Ok(self
            .dict_index
            .blocks
            .get(bid + 1)
            .map_or(u64::from(self.term_count), |m| u64::from(m.first_ordinal)))
    }

    /// Resolve dictionary keys of ascending `ordinals`, enforcing an optional byte budget.
    pub fn keys_for_ordinals(
        &self,
        ordinals: &[u64],
        max_bytes: Option<usize>,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        if ordinals.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let block_count = self.dict_index.blocks.len();
        if block_count == 0 {
            return Err(VixError::Malformed("dict_v3 has no blocks".into()));
        }
        let block_of = |ordinal: u64| -> usize {
            let mut lo = 0usize;
            let mut hi = block_count;
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if u64::from(self.dict_index.blocks[mid].first_ordinal) <= ordinal {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            lo
        };
        let mut groups: Vec<(usize, Range<usize>)> = Vec::new();
        for (i, &ord) in ordinals.iter().enumerate() {
            if ord >= u64::from(self.term_count) {
                return Err(VixError::OrdinalOutOfRange {
                    ordinal: ord,
                    term_count: u64::from(self.term_count),
                });
            }
            let b = block_of(ord);
            match groups.last_mut() {
                Some((gb, span)) if *gb == b => span.end = i + 1,
                _ => groups.push((b, i..i + 1)),
            }
        }
        let bids: Vec<usize> = groups.iter().map(|(b, _)| *b).collect();
        let blocks = self.load_dict_blocks(&bids)?;
        let mut keys: Vec<Vec<u8>> = Vec::with_capacity(ordinals.len());
        let mut key_bytes = keys.capacity() * std::mem::size_of::<Vec<u8>>();
        if max_bytes.is_some_and(|limit| key_bytes > limit) {
            return Ok(None);
        }
        for ((b, span), raw) in groups.into_iter().zip(blocks) {
            check_read_cancelled()?;
            let first_ord = u64::from(self.dict_index.blocks[b].first_ordinal);
            let wanted = &ordinals[span];
            let mut next = 0usize;
            let mut over_budget = false;
            scan_dict_block_while(&raw, |pos, key| {
                while next < wanted.len() && first_ord + u64::from(pos) == wanted[next] {
                    if max_bytes.is_some_and(|limit| key.len() > limit.saturating_sub(key_bytes)) {
                        over_budget = true;
                        return false;
                    }
                    key_bytes += key.len();
                    keys.push(key.to_vec());
                    next += 1;
                }
                next < wanted.len()
            })?;
            if over_budget {
                return Ok(None);
            }
            if next != wanted.len() {
                return Err(VixError::Malformed(format!(
                    "dict_v2 block {b} ended before resolving {} of {} ordinals",
                    wanted.len() - next,
                    wanted.len()
                )));
            }
        }
        Ok(Some(keys))
    }

    /// Stream `doc_count` values across contiguous ordinal range `range` in 4,096-ordinal blocks.
    pub fn scan_doc_count_range(
        &self,
        range: Range<u64>,
        mut on_slice: impl FnMut(&[u32]) -> Result<()>,
    ) -> Result<()> {
        if range.start >= range.end {
            return Ok(());
        }
        if range.end > u64::from(self.term_count) {
            return Err(VixError::OrdinalOutOfRange {
                ordinal: range.end - 1,
                term_count: u64::from(self.term_count),
            });
        }
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let first_blk = (range.start / bsize) as usize;
        let last_blk = ((range.end - 1) / bsize) as usize;
        if last_blk >= self.terms_dir.doc_count_blocks.len() {
            return Err(VixError::Malformed("doc_count range block OOB".into()));
        }
        // Fetch touched doc_count blocks in bounded batches.
        const BATCH_BLKS: usize = 256;
        let mut cur = first_blk;
        while cur <= last_blk {
            check_read_cancelled()?;
            let end_blk = (cur + BATCH_BLKS - 1).min(last_blk);
            let ranges: Vec<Range<u64>> = (cur..=end_blk)
                .map(|blk| {
                    let m = &self.terms_dir.doc_count_blocks[blk];
                    m.offset..m.offset + u64::from(m.len)
                })
                .collect();
            let fetched = self.terms_region.fetch_many(ranges, 256 * 1024)?;
            for (offset_i, bytes) in fetched.into_iter().enumerate() {
                check_read_cancelled()?;
                let blk = cur + offset_i;
                let m = &self.terms_dir.doc_count_blocks[blk];
                let decoded = decode_doc_count_block(&bytes, m.count as usize)?;
                let blk_ord_start = (blk as u64) * bsize;
                let slice_lo = range.start.saturating_sub(blk_ord_start) as usize;
                let slice_hi = (range.end - blk_ord_start).min(decoded.len() as u64) as usize;
                on_slice(&decoded[slice_lo..slice_hi])?;
            }
            cur = end_blk + 1;
        }
        Ok(())
    }

    /// O(1) `doc_count` lookup for arbitrary ordinals — touches ONLY `BitPacker4x` `doc_count`
    /// blocks (~1-4 KiB per 4,096 terms), NEVER reads `posting_slot` blocks or `plist_v2`.
    pub fn read_doc_counts(&self, ordinals: &[u64]) -> Result<Vec<u64>> {
        if ordinals.is_empty() {
            return Ok(Vec::new());
        }
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let mut local_dc: HashMap<usize, Arc<Vec<u32>>> = HashMap::new();
        let mut needed: Vec<usize> = Vec::new();
        {
            let cache = self.doc_count_cache.read();
            for &ord in ordinals {
                if ord >= u64::from(self.term_count) {
                    return Err(VixError::OrdinalOutOfRange {
                        ordinal: ord,
                        term_count: u64::from(self.term_count),
                    });
                }
                let blk = (ord / bsize) as usize;
                if blk >= self.terms_dir.doc_count_blocks.len() {
                    return Err(VixError::Malformed(format!("doc_count block {blk} OOB")));
                }
                if let Some(hit) = cache.get(blk) {
                    local_dc.entry(blk).or_insert(hit);
                } else {
                    needed.push(blk);
                }
            }
        }
        if !needed.is_empty() {
            check_read_cancelled()?;
            needed.sort_unstable();
            needed.dedup();
            let ranges: Vec<Range<u64>> = needed
                .iter()
                .map(|&blk| {
                    let m = &self.terms_dir.doc_count_blocks[blk];
                    m.offset..m.offset + u64::from(m.len)
                })
                .collect();
            let fetched = self.terms_region.fetch_many(ranges, 64 * 1024)?;
            let est_dc_bytes: usize = needed.iter().fold(0usize, |acc, &blk| {
                acc.saturating_add(
                    (self.terms_dir.doc_count_blocks[blk].count as usize)
                        .saturating_mul(std::mem::size_of::<u32>()),
                )
            });
            let _batch_mem = self.reserve_memory(est_dc_bytes)?;
            let mut decoded_pairs = Vec::with_capacity(needed.len());
            for (blk, bytes) in needed.into_iter().zip(fetched) {
                check_read_cancelled()?;
                let m = &self.terms_dir.doc_count_blocks[blk];
                let decoded = decode_doc_count_block(&bytes, m.count as usize)?;
                let sz = decoded.capacity() * std::mem::size_of::<u32>();
                let arc = Arc::new(decoded);
                local_dc.insert(blk, Arc::clone(&arc));
                decoded_pairs.push((blk, arc, sz));
            }
            if decoded_pairs.len() <= DOC_COUNT_CACHE_CAP / 2 {
                let mem = self.memory.get().map(Arc::as_ref);
                let mut grew = false;
                {
                    let mut cache = self.doc_count_cache.write();
                    for (blk, arc, sz) in decoded_pairs {
                        let (_, item_grew) = cache.insert(blk, arc, sz, mem);
                        grew |= item_grew;
                    }
                }
                if grew && let Some(mem) = mem {
                    mem.notify();
                }
            }
        }
        let mut out = Vec::with_capacity(ordinals.len());
        for &ord in ordinals {
            let blk = (ord / bsize) as usize;
            let off = (ord % bsize) as usize;
            let arr = local_dc.get(&blk).ok_or_else(|| {
                VixError::Malformed(format!("doc_count block {blk} missing after load"))
            })?;
            let v = *arr
                .get(off)
                .ok_or_else(|| VixError::Malformed("doc_count in-block offset OOB".into()))?;
            if v > self.row_count {
                return Err(VixError::Malformed(format!(
                    "doc_count {v} exceeds row_count {}",
                    self.row_count
                )));
            }
            out.push(u64::from(v));
        }
        Ok(out)
    }

    #[cfg(test)]
    fn load_slot_blocks(&self, block_ids: &[usize]) -> Result<Vec<Arc<DecodedSlotBlock>>> {
        let mut out: Vec<Option<Arc<DecodedSlotBlock>>> = vec![None; block_ids.len()];
        let mut missing: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        {
            let cache = self.slot_block_cache.read();
            for (i, &bid) in block_ids.iter().enumerate() {
                if bid >= self.terms_dir.slot_blocks.len() {
                    return Err(VixError::Malformed(format!("slot block {bid} OOB")));
                }
                if let Some(hit) = cache.get(bid) {
                    out[i] = Some(hit);
                } else {
                    missing.entry(bid).or_default().push(i);
                }
            }
        }
        if !missing.is_empty() {
            check_read_cancelled()?;
            let bids: Vec<usize> = missing.keys().copied().collect();
            let ranges: Vec<Range<u64>> = bids
                .iter()
                .map(|&bid| {
                    let m = &self.terms_dir.slot_blocks[bid];
                    m.offset..m.offset + u64::from(m.comp_len)
                })
                .collect();
            let fetched = self.terms_region.fetch_many(ranges, 64 * 1024)?;
            let est_sl_bytes: usize = bids.iter().fold(0usize, |acc, &bid| {
                acc.saturating_add(self.terms_dir.slot_blocks[bid].raw_len as usize)
            });
            let _batch_mem = self.reserve_memory(est_sl_bytes)?;
            let mut dec = Decompressor::new()
                .map_err(|e| VixError::Malformed(format!("terms_v2 slot zstd dec: {e}")))?;
            let mut decoded_pairs = Vec::with_capacity(bids.len());
            for (bid, bytes) in bids.into_iter().zip(fetched) {
                check_read_cancelled()?;
                let m = &self.terms_dir.slot_blocks[bid];
                let decoded = DecodedSlotBlock::decode(&bytes, m, &mut dec)?;
                let sz = decoded.memory_size();
                decoded_pairs.push((bid, Arc::new(decoded), sz));
            }
            let mem = self.memory.get().map(Arc::as_ref);
            let mut grew = false;
            {
                let mut cache = self.slot_block_cache.write();
                for (bid, arc, sz) in decoded_pairs {
                    let (stored, item_grew) = cache.insert(bid, arc, sz, mem);
                    grew |= item_grew;
                    for pos in missing.remove(&bid).unwrap() {
                        out[pos] = Some(Arc::clone(&stored));
                    }
                }
            }
            if grew && let Some(mem) = mem {
                mem.notify();
            }
        }
        Ok(out.into_iter().map(Option::unwrap).collect())
    }

    /// Resolve external `plist_v2` relative byte range from a `PostingSlot::ExternalPlist`.
    fn resolve_external_range(&self, offset: u64, len: Option<u32>) -> Result<Range<u64>> {
        let range = match len {
            Some(l) => {
                let end = offset
                    .checked_add(u64::from(l))
                    .ok_or_else(|| VixError::Malformed("plist_v2 range overflow".into()))?;
                offset..end
            }
            None => {
                let hdr_end = offset
                    .checked_add(4)
                    .ok_or_else(|| VixError::Malformed("plist_v2 hdr overflow".into()))?;
                let hdr = self.plist_region.fetch_range(offset..hdr_end)?;
                if hdr.len() < 4 {
                    return Err(VixError::Malformed("plist_v2 len prefix truncated".into()));
                }
                let l = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
                let end = hdr_end
                    .checked_add(u64::from(l))
                    .ok_or_else(|| VixError::Malformed("plist_v2 payload overflow".into()))?;
                hdr_end..end
            }
        };
        if range.end > self.plist_region.len() {
            return Err(VixError::Malformed(format!(
                "plist_v2 range {}..{} exceeds blob len {}",
                range.start,
                range.end,
                self.plist_region.len()
            )));
        }
        Ok(range)
    }

    /// Read all matching `doc_id`s for a single `ordinal`.
    pub fn read_postings_for_ordinal(&self, ordinal: u64) -> Result<Vec<u32>> {
        if ordinal >= u64::from(self.term_count) {
            return Err(VixError::OrdinalOutOfRange {
                ordinal,
                term_count: u64::from(self.term_count),
            });
        }
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let in_blk = (ordinal % bsize) as usize;
        let (counts, slots) = self.load_doc_counts_and_slots_batched(&[ordinal])?;
        let dc = counts[0] as usize;
        let sb = &slots[0];
        match sb.slot(in_blk)? {
            PostingSlot::Single(d) => Ok(vec![d]),
            PostingSlot::Pair(d0, d1) => Ok(vec![d0, d1]),
            PostingSlot::DenseAll => {
                let _mem = self.reserve_memory((self.row_count as usize).saturating_mul(4))?;
                Ok((0..self.row_count).collect())
            }
            PostingSlot::Inline { offset, len } => sb.decode_inline(offset, len, dc),
            PostingSlot::ExternalPlist { offset, len } => {
                let range = self.resolve_external_range(offset, len)?;
                let bytes = self.plist_region.fetch_range(range)?;
                let _bytes_mem = self.reserve_memory(bytes.len())?;
                let _out_mem = self.reserve_memory(dc.saturating_mul(4))?;
                let _decode = acquire_decode_permit()?;
                decode_posting_v2_all(&bytes, self.row_count)
            }
        }
    }

    /// Open a `V2PlistHandle` for `VixReader::single_term_plist_cursor` when `ordinal` is backed
    /// by an external `plist_v2` posting (returns `Ok(None)` for small inline/in-slot/dense-all terms
    /// so the caller uses the cheap direct bitmap path).
    pub fn open_plist_v2_for_ordinal(&self, ordinal: u64) -> Result<Option<V2PlistHandle>> {
        if ordinal >= u64::from(self.term_count) {
            return Ok(None);
        }
        let (counts, slots) = self.load_doc_counts_and_slots_batched(&[ordinal])?;
        let doc_count = counts[0];
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let slot = slots[0].slot((ordinal % bsize) as usize)?;
        let PostingSlot::ExternalPlist { offset, len } = slot else {
            return Ok(None);
        };
        let rel = self.resolve_external_range(offset, len)?;
        if let Some((source, base)) = self.plist_region.ranged_source_and_base() {
            let abs = (base + rel.start)..(base + rel.end);
            let total_len = (rel.end - rel.start) as usize;
            let probe_len = total_len.min(64 * 1024);
            let mut prefix = self.plist_region.fetch_range(rel.start..rel.start + probe_len as u64)?;
            let header_len = posting_v2_header_len(&prefix)?;
            if header_len > total_len {
                return Err(VixError::Malformed("plist_v2 header exceeds record len".into()));
            }
            if header_len > prefix.len() {
                let rest = self
                    .plist_region
                    .fetch_range(rel.start + prefix.len() as u64..rel.start + header_len as u64)?;
                let mut full = Vec::with_capacity(header_len);
                full.extend_from_slice(&prefix);
                full.extend_from_slice(&rest);
                prefix = Bytes::from(full);
            }
            let header = parse_posting_v2_header(&prefix)?;
            Ok(Some(V2PlistHandle::Ranged {
                source,
                range: abs,
                prefix,
                header,
                doc_count,
                row_count: self.row_count,
            }))
        } else {
            let record = self.plist_region.fetch_range(rel)?;
            // Validate header eagerly.
            let _ = parse_posting_v2_header(&record)?;
            Ok(Some(V2PlistHandle::Memory {
                record,
                doc_count,
                row_count: self.row_count,
            }))
        }
    }

    /// Return the encoded byte length of `ordinal`'s postings (for test assertions).
    #[cfg(test)]
    pub fn debug_postings_len_for_ordinal(&self, ordinal: u64) -> Result<usize> {
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let blk = (ordinal / bsize) as usize;
        let in_blk = (ordinal % bsize) as usize;
        let sb = &self.load_slot_blocks(&[blk])?[0];
        Ok(match sb.slot(in_blk)? {
            PostingSlot::DenseAll => 0,
            PostingSlot::Single(_) => 4,
            PostingSlot::Pair(_, _) => 8,
            PostingSlot::Inline { len, .. } => len as usize,
            PostingSlot::ExternalPlist { offset, len } => {
                let r = self.resolve_external_range(offset, len)?;
                (r.end - r.start) as usize
            }
        })
    }

    /// Load BOTH `doc_count` blocks AND `posting_slot` blocks for `ordinals` in ONE single
    /// batched `fetch_many` RTT. Decompression runs WITHOUT holding cache write locks.
    fn load_doc_counts_and_slots_batched(
        &self,
        ordinals: &[u64],
    ) -> Result<(Vec<u64>, Vec<Arc<DecodedSlotBlock>>)> {
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let mut local_dc: HashMap<usize, Arc<Vec<u32>>> = HashMap::new();
        let mut local_sl: HashMap<usize, Arc<DecodedSlotBlock>> = HashMap::new();
        let mut miss_dc: Vec<usize> = Vec::new();
        let mut miss_sl: Vec<usize> = Vec::new();
        {
            let dc_cache = self.doc_count_cache.read();
            let sl_cache = self.slot_block_cache.read();
            for &ord in ordinals {
                if ord >= u64::from(self.term_count) {
                    return Err(VixError::OrdinalOutOfRange {
                        ordinal: ord,
                        term_count: u64::from(self.term_count),
                    });
                }
                let blk = (ord / bsize) as usize;
                if blk >= self.terms_dir.doc_count_blocks.len()
                    || blk >= self.terms_dir.slot_blocks.len()
                {
                    return Err(VixError::Malformed(format!("terms_v2 block {blk} OOB")));
                }
                if let Some(hit) = dc_cache.get(blk) {
                    local_dc.entry(blk).or_insert(hit);
                } else {
                    miss_dc.push(blk);
                }
                if let Some(hit) = sl_cache.get(blk) {
                    local_sl.entry(blk).or_insert(hit);
                } else {
                    miss_sl.push(blk);
                }
            }
        }
        miss_dc.sort_unstable();
        miss_dc.dedup();
        miss_sl.sort_unstable();
        miss_sl.dedup();
        if !miss_dc.is_empty() || !miss_sl.is_empty() {
            check_read_cancelled()?;
            let mut ranges = Vec::with_capacity(miss_dc.len() + miss_sl.len());
            for &blk in &miss_dc {
                let m = &self.terms_dir.doc_count_blocks[blk];
                ranges.push(m.offset..m.offset + u64::from(m.len));
            }
            for &blk in &miss_sl {
                let m = &self.terms_dir.slot_blocks[blk];
                ranges.push(m.offset..m.offset + u64::from(m.comp_len));
            }
            let mut fetched = self.terms_region.fetch_many(ranges, 128 * 1024)?;
            let est_dc_bytes: usize = miss_dc.iter().fold(0usize, |acc, &blk| {
                acc.saturating_add(
                    (self.terms_dir.doc_count_blocks[blk].count as usize)
                        .saturating_mul(std::mem::size_of::<u32>()),
                )
            });
            let est_sl_bytes: usize = miss_sl.iter().fold(0usize, |acc, &blk| {
                acc.saturating_add(self.terms_dir.slot_blocks[blk].raw_len as usize)
            });
            let _batch_mem = self.reserve_memory(est_dc_bytes.saturating_add(est_sl_bytes))?;
            let sl_bytes = fetched.split_off(miss_dc.len());
            let mut dec_dc = Vec::with_capacity(miss_dc.len());
            for (blk, bytes) in miss_dc.into_iter().zip(fetched) {
                check_read_cancelled()?;
                let m = &self.terms_dir.doc_count_blocks[blk];
                let d = decode_doc_count_block(&bytes, m.count as usize)?;
                let sz = d.capacity() * std::mem::size_of::<u32>();
                let arc = Arc::new(d);
                local_dc.insert(blk, Arc::clone(&arc));
                dec_dc.push((blk, arc, sz));
            }
            let mut dec_sl = Vec::with_capacity(miss_sl.len());
            if !miss_sl.is_empty() {
                let mut dec = Decompressor::new()
                    .map_err(|e| VixError::Malformed(format!("terms_v2 slot zstd dec: {e}")))?;
                for (blk, bytes) in miss_sl.into_iter().zip(sl_bytes) {
                    check_read_cancelled()?;
                    let m = &self.terms_dir.slot_blocks[blk];
                    let d = DecodedSlotBlock::decode(&bytes, m, &mut dec)?;
                    let sz = d.memory_size();
                    let arc = Arc::new(d);
                    local_sl.insert(blk, Arc::clone(&arc));
                    dec_sl.push((blk, arc, sz));
                }
            }
            let mem = self.memory.get().map(Arc::as_ref);
            let mut grew = false;
            if !dec_dc.is_empty() && dec_dc.len() <= DOC_COUNT_CACHE_CAP / 2 {
                let mut dc_cache = self.doc_count_cache.write();
                for (blk, arc, sz) in dec_dc {
                    let (_, item_grew) = dc_cache.insert(blk, arc, sz, mem);
                    grew |= item_grew;
                }
            }
            if !dec_sl.is_empty() && dec_sl.len() <= SLOT_CACHE_CAP / 2 {
                let mut sl_cache = self.slot_block_cache.write();
                for (blk, arc, sz) in dec_sl {
                    let (_, item_grew) = sl_cache.insert(blk, arc, sz, mem);
                    grew |= item_grew;
                }
            }
            if grew && let Some(mem) = mem {
                mem.notify();
            }
        }
        let mut counts = Vec::with_capacity(ordinals.len());
        let mut slots = Vec::with_capacity(ordinals.len());
        for &ord in ordinals {
            let blk = (ord / bsize) as usize;
            let off = (ord % bsize) as usize;
            let dc_arr = local_dc
                .get(&blk)
                .ok_or_else(|| VixError::Malformed("doc_count block missing".into()))?;
            let dc = *dc_arr
                .get(off)
                .ok_or_else(|| VixError::Malformed("doc_count offset OOB".into()))?;
            if dc > self.row_count {
                return Err(VixError::Malformed(format!(
                    "doc_count {dc} exceeds row_count {}",
                    self.row_count
                )));
            }
            let sb = local_sl
                .get(&blk)
                .ok_or_else(|| VixError::Malformed("slot block missing".into()))?;
            counts.push(u64::from(dc));
            slots.push(Arc::clone(sb));
        }
        Ok((counts, slots))
    }

    /// Union postings of `ordinals` into a `BooleanBuffer` of length `row_count`.
    pub fn postings_union_into(
        &self,
        ordinals: &[u64],
        allow_dense_shortcut: bool,
    ) -> Result<BooleanBuffer> {
        let len = self.row_count as usize;
        if ordinals.is_empty() {
            return Ok(BooleanBuffer::new_unset(len));
        }
        let (counts, slot_blocks) = self.load_doc_counts_and_slots_batched(ordinals)?;
        let bsize = u64::from(self.terms_dir.block_ordinals);

        let mut saw_dense = false;
        let mut ext_ranges: Vec<Range<u64>> = Vec::new();
        let mut decoded_slots = Vec::with_capacity(ordinals.len());
        for ((&ord, &dc), sb) in ordinals.iter().zip(counts.iter()).zip(slot_blocks.iter()) {
            let slot = sb.slot((ord % bsize) as usize)?;
            if matches!(slot, PostingSlot::DenseAll) || (dc == u64::from(self.row_count) && dc > 0) {
                saw_dense = true;
            }
            if (!saw_dense || !allow_dense_shortcut)
                && let PostingSlot::ExternalPlist { offset, len } = slot
            {
                ext_ranges.push(self.resolve_external_range(offset, len)?);
            }
            decoded_slots.push(slot);
        }
        if saw_dense && allow_dense_shortcut {
            return Ok(BooleanBuffer::new_set(len));
        }

        let fetched_ext = if ext_ranges.is_empty() {
            Vec::new()
        } else {
            self.plist_region.fetch_many(ext_ranges, 256 * 1024)?
        };
        let fetched_bytes: usize = fetched_ext.iter().map(Bytes::len).sum();
        let _ext_mem = self.reserve_memory(fetched_bytes)?;

        // Fast path for a single high-density complement posting: decode only the tiny absent
        // list and clear those bits from an all-ones output buffer without allocating a scratch
        // `Vec<u64>` bitmap or expanding `0..row_count`.
        let sparse_cap = (len / 64).max(256);
        if !saw_dense
            && ordinals.len() == 1
            && matches!(decoded_slots[0], PostingSlot::ExternalPlist { .. })
            && let Some(bytes) = fetched_ext.first()
            && let Some(absent_len) = posting_v2_complement_len(bytes)
            && (absent_len as usize) <= sparse_cap
        {
            let _absent_mem = self.reserve_memory((absent_len as usize).saturating_mul(4))?;
            let _out_mem = self.reserve_memory(len.div_ceil(8))?;
            let _decode = acquire_decode_permit()?;
            if let Some(absent) = decode_posting_v2_complement(bytes, self.row_count, sparse_cap)? {
                return complement_to_boolean_buffer(&absent, len);
            }
        }

        let n_words = len.div_ceil(64);
        let bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
        let mut bits = vec![0u64; n_words];
        let mut ext_iter = fetched_ext.into_iter();
        {
            let _decode = acquire_decode_permit()?;
            for (((&dc, slot), sb), idx) in counts
                .iter()
                .zip(decoded_slots.iter())
                .zip(slot_blocks.iter())
                .zip(0usize..)
            {
                if idx.is_multiple_of(256) {
                    check_read_cancelled()?;
                }
                match *slot {
                    PostingSlot::DenseAll => {}
                    PostingSlot::Single(d) => {
                        if d >= self.row_count {
                            return Err(VixError::Malformed("postings doc id OOB".into()));
                        }
                        let i = d as usize;
                        bits[i >> 6] |= 1u64 << (i & 63);
                    }
                    PostingSlot::Pair(d0, d1) => {
                        if d0 >= self.row_count || d1 >= self.row_count {
                            return Err(VixError::Malformed("postings doc id OOB".into()));
                        }
                        let i0 = d0 as usize;
                        let i1 = d1 as usize;
                        bits[i0 >> 6] |= 1u64 << (i0 & 63);
                        bits[i1 >> 6] |= 1u64 << (i1 & 63);
                    }
                    PostingSlot::Inline { offset, len } => {
                        for d in sb.decode_inline(offset, len, dc as usize)? {
                            if d >= self.row_count {
                                return Err(VixError::Malformed("postings doc id OOB".into()));
                            }
                            let i = d as usize;
                            bits[i >> 6] |= 1u64 << (i & 63);
                        }
                    }
                    PostingSlot::ExternalPlist { .. } => {
                        let bytes = ext_iter.next().ok_or_else(|| {
                            VixError::Malformed("missing fetched plist_v2".into())
                        })?;
                        union_posting_v2_into_bitset(&bytes, self.row_count, &mut bits)?;
                    }
                }
            }
        }
        drop(ext_iter);
        drop(_ext_mem);
        let _out_mem = self.reserve_memory(len.div_ceil(8))?;
        let out = if saw_dense {
            BooleanBuffer::new_set(len)
        } else {
            bitset_to_boolean_buffer(&bits, len)
        };
        drop(bits);
        drop(bits_mem);
        Ok(out)
    }

    /// Count per-ordinal hits inside `filter`, returning `(unfiltered_sum, per_ordinal_filtered_counts)`
    /// for `VixReader::field_value_counts_filtered_inner`.
    pub fn count_ordinals_filtered(
        &self,
        ordinals: &[u64],
        filter: &BooleanBuffer,
    ) -> Result<(u64, Vec<u64>)> {
        if ordinals.is_empty() {
            return Ok((0, Vec::new()));
        }
        let (counts, slot_blocks) = self.load_doc_counts_and_slots_batched(ordinals)?;
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let mut unfiltered_sum = 0u64;
        let mut ext_ranges = Vec::new();
        let mut slots = Vec::with_capacity(ordinals.len());
        for ((&ord, &dc), sb) in ordinals.iter().zip(counts.iter()).zip(slot_blocks.iter()) {
            unfiltered_sum = unfiltered_sum.saturating_add(dc);
            let slot = sb.slot((ord % bsize) as usize)?;
            if let PostingSlot::ExternalPlist { offset, len } = slot {
                ext_ranges.push(self.resolve_external_range(offset, len)?);
            }
            slots.push(slot);
        }
        let fetched = if ext_ranges.is_empty() {
            Vec::new()
        } else {
            self.plist_region.fetch_many(ext_ranges, 256 * 1024)?
        };
        let fetched_bytes: usize = fetched.iter().map(Bytes::len).sum();
        let _ext_mem = self.reserve_memory(fetched_bytes)?;
        let _decode = acquire_decode_permit()?;
        let mut ext_iter = fetched.into_iter();
        let filter_ones = filter.count_set_bits() as u64;
        let mut filtered = Vec::with_capacity(ordinals.len());
        for ((&dc, slot), sb) in counts.iter().zip(slots.iter()).zip(slot_blocks.iter()) {
            check_read_cancelled()?;
            let hits = match *slot {
                PostingSlot::DenseAll => filter_ones,
                PostingSlot::Single(d) => u64::from(filter.value(d as usize)),
                PostingSlot::Pair(d0, d1) => {
                    u64::from(filter.value(d0 as usize)) + u64::from(filter.value(d1 as usize))
                }
                PostingSlot::Inline { offset, len } => {
                    let mut h = 0u64;
                    for d in sb.decode_inline(offset, len, dc as usize)? {
                        if filter.value(d as usize) {
                            h += 1;
                        }
                    }
                    h
                }
                PostingSlot::ExternalPlist { .. } => {
                    let bytes = ext_iter
                        .next()
                        .ok_or_else(|| VixError::Malformed("missing fetched plist_v2".into()))?;
                    count_posting_v2_filtered(&bytes, self.row_count, filter)?
                }
            };
            filtered.push(hits);
        }
        Ok((unfiltered_sum, filtered))
    }

    /// Intersect arbitrary resolved AND leaves (each leaf is a sorted list of ordinals whose
    /// union represents that conjunct) for `VixReader::intersect_leaves`.
    pub fn intersect_ordinal_leaves(&self, leaves: &[&[u64]]) -> Result<Option<BooleanBuffer>> {
        if leaves.is_empty() {
            return Ok(None);
        }
        if leaves.iter().any(|l| l.is_empty()) {
            return Ok(Some(BooleanBuffer::new_unset(self.row_count as usize)));
        }

        // Collect all unique ordinals across all leaves and fetch doc_counts + slots in ONE RTT!
        let mut all_ords: Vec<u64> = leaves.iter().flat_map(|l| l.iter().copied()).collect();
        all_ords.sort_unstable();
        all_ords.dedup();
        let (all_counts, all_slot_blocks) = self.load_doc_counts_and_slots_batched(&all_ords)?;
        let bsize = u64::from(self.terms_dir.block_ordinals);

        // Map ordinal -> index in `all_ords`.
        let ord_idx = |ord: u64| -> usize {
            all_ords
                .binary_search(&ord)
                .expect("ordinal present in deduped union")
        };

        // Rank leaves by estimated upper-bound doc_count (ignoring dense-all leaves).
        let mut ranked: Vec<(usize, u64)> = Vec::with_capacity(leaves.len());
        for (li, leaf) in leaves.iter().enumerate() {
            let mut sum_dc = 0u64;
            let mut is_dense = false;
            for &ord in *leaf {
                let pos = ord_idx(ord);
                let dc = all_counts[pos];
                let slot = all_slot_blocks[pos].slot((ord % bsize) as usize)?;
                if matches!(slot, PostingSlot::DenseAll) || (dc == u64::from(self.row_count) && dc > 0)
                {
                    is_dense = true;
                    break;
                }
                sum_dc = sum_dc.saturating_add(dc);
            }
            if !is_dense {
                if sum_dc == 0 {
                    return Ok(Some(BooleanBuffer::new_unset(self.row_count as usize)));
                }
                ranked.push((li, sum_dc));
            }
        }
        if ranked.is_empty() {
            return Ok(None);
        }
        ranked.sort_by_key(|x| x.1);

        // Fast single-leaf path -> union directly.
        if ranked.len() == 1 {
            let bm = self.postings_union_into(leaves[ranked[0].0], true)?;
            return Ok(Some(bm));
        }

        // Batch-fetch external plists for the driving leaf PLUS any compact subsequent leaves
        // fitting within 512 KiB in ONE `plist_region.fetch_many` RTT, while keeping large
        // multi-MiB subsequent leaves lazy for ranged skip-span probing or early zero-hit exit.
        const EAGER_PLIST_BATCH_BUDGET: u64 = 512 * 1024;
        const MULTI_LEAF_PROBE_MAX: usize = 16;
        const COMPACT_DENSE_TO_SPARSE_MAX: usize = 8_192;

        let n_rows = self.row_count as usize;
        let n_words = n_rows.div_ceil(64);
        // Keep `Sparse` / `Complement` strictly smaller than half a dense `row_count`-bit bitmap.
        let sparse_cap = (n_rows / 64).max(256);

        let mut eager_ords: Vec<u64> = Vec::new();
        let mut eager_ranges: Vec<Range<u64>> = Vec::new();
        let mut seen_eager = std::collections::HashSet::new();
        let mut eager_subsequent_bytes = 0u64;
        for (rank_pos, &(li, _)) in ranked.iter().enumerate() {
            let leaf = leaves[li];
            if rank_pos == 0 {
                for &ord in leaf {
                    let pos = ord_idx(ord);
                    if let PostingSlot::ExternalPlist { offset, len } =
                        all_slot_blocks[pos].slot((ord % bsize) as usize)?
                        && seen_eager.insert(ord)
                    {
                        eager_ords.push(ord);
                        eager_ranges.push(self.resolve_external_range(offset, len)?);
                    }
                }
            } else {
                let mut leaf_ords: Vec<(u64, Range<u64>)> = Vec::new();
                let mut leaf_bytes = 0u64;
                let mut over_budget = false;
                for &ord in leaf {
                    if seen_eager.contains(&ord) {
                        continue;
                    }
                    let pos = ord_idx(ord);
                    if let PostingSlot::ExternalPlist { offset, len } =
                        all_slot_blocks[pos].slot((ord % bsize) as usize)?
                    {
                        let r = self.resolve_external_range(offset, len)?;
                        leaf_bytes = leaf_bytes.saturating_add(r.end - r.start);
                        if eager_subsequent_bytes.saturating_add(leaf_bytes)
                            > EAGER_PLIST_BATCH_BUDGET
                        {
                            over_budget = true;
                            break;
                        }
                        leaf_ords.push((ord, r));
                    }
                }
                if !over_budget {
                    eager_subsequent_bytes = eager_subsequent_bytes.saturating_add(leaf_bytes);
                    for (ord, r) in leaf_ords {
                        if seen_eager.insert(ord) {
                            eager_ords.push(ord);
                            eager_ranges.push(r);
                        }
                    }
                }
            }
        }

        let mut preloaded_ext: HashMap<u64, Bytes> = HashMap::with_capacity(eager_ords.len());
        let mut preloaded_bytes = 0usize;
        if !eager_ranges.is_empty() {
            let fetched = self.plist_region.fetch_many(eager_ranges, 256 * 1024)?;
            for (ord, bytes) in eager_ords.into_iter().zip(fetched) {
                preloaded_bytes = preloaded_bytes.saturating_add(bytes.len());
                preloaded_ext.insert(ord, bytes);
            }
        }
        let preloaded_mem = self.reserve_memory(preloaded_bytes)?;

        enum CandidateSet {
            Sparse {
                ids: Vec<u32>,
                _mem: Option<crate::reader::PendingMemory>,
            },
            Complement {
                absent: Vec<u32>,
                _mem: Option<crate::reader::PendingMemory>,
            },
            Dense {
                bits: Vec<u64>,
                count: usize,
                _mem: Option<crate::reader::PendingMemory>,
            },
        }

        impl CandidateSet {
            fn is_empty(&self, n_rows: usize) -> bool {
                match self {
                    Self::Sparse { ids, .. } => ids.is_empty(),
                    Self::Complement { absent, .. } => absent.len() >= n_rows,
                    Self::Dense { count, .. } => *count == 0,
                }
            }
        }

        let fetch_leaf_externals = |leaf: &[u64],
                                    preloaded: &HashMap<u64, Bytes>|
         -> Result<(HashMap<u64, Bytes>, Option<crate::reader::PendingMemory>)> {
            let mut ext_ords = Vec::new();
            let mut ext_ranges = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for &ord in leaf {
                if preloaded.contains_key(&ord) || !seen.insert(ord) {
                    continue;
                }
                let pos = ord_idx(ord);
                if let PostingSlot::ExternalPlist { offset, len } =
                    all_slot_blocks[pos].slot((ord % bsize) as usize)?
                {
                    ext_ords.push(ord);
                    ext_ranges.push(self.resolve_external_range(offset, len)?);
                }
            }
            if ext_ranges.is_empty() {
                return Ok((HashMap::new(), None));
            }
            let fetched = self.plist_region.fetch_many(ext_ranges, 256 * 1024)?;
            let mut bytes_total = 0usize;
            let mut map = HashMap::with_capacity(ext_ords.len());
            for (ord, b) in ext_ords.into_iter().zip(fetched) {
                bytes_total = bytes_total.saturating_add(b.len());
                map.insert(ord, b);
            }
            let mem = self.reserve_memory(bytes_total)?;
            Ok((map, mem))
        };

        let decode_sparse_leaf = |leaf: &[u64],
                                  est_dc: u64,
                                  preloaded: &HashMap<u64, Bytes>,
                                  leaf_ext: &HashMap<u64, Bytes>|
         -> Result<(Vec<u32>, Option<crate::reader::PendingMemory>)> {
            let mem = self.reserve_memory((est_dc as usize).saturating_mul(4))?;
            let _decode = acquire_decode_permit()?;
            if leaf.len() == 1 {
                let ord = leaf[0];
                let pos = ord_idx(ord);
                let dc = all_counts[pos];
                let sb = &all_slot_blocks[pos];
                let ids = match sb.slot((ord % bsize) as usize)? {
                    PostingSlot::DenseAll => (0..self.row_count).collect(),
                    PostingSlot::Single(d) => vec![d],
                    PostingSlot::Pair(d0, d1) => vec![d0, d1],
                    PostingSlot::Inline { offset, len } => {
                        sb.decode_inline(offset, len, dc as usize)?
                    }
                    PostingSlot::ExternalPlist { .. } => {
                        let bytes = preloaded
                            .get(&ord)
                            .or_else(|| leaf_ext.get(&ord))
                            .ok_or_else(|| VixError::Malformed("missing fetched plist_v2".into()))?;
                        if bytes.first().copied()
                            == Some(super::postings_v2::POSTING_CODEC_DENSE_ALL)
                            || posting_v2_complement_len(bytes).is_some()
                        {
                            let _extra = self.reserve_memory(n_rows.saturating_mul(4))?;
                        }
                        decode_posting_v2_all(bytes, self.row_count)?
                    }
                };
                return Ok((ids, mem));
            }
            let mut ids = Vec::with_capacity(est_dc as usize);
            for (idx, &ord) in leaf.iter().enumerate() {
                if idx.is_multiple_of(256) {
                    check_read_cancelled()?;
                }
                let pos = ord_idx(ord);
                let dc = all_counts[pos];
                let sb = &all_slot_blocks[pos];
                match sb.slot((ord % bsize) as usize)? {
                    PostingSlot::DenseAll => return Ok(((0..self.row_count).collect(), mem)),
                    PostingSlot::Single(d) => ids.push(d),
                    PostingSlot::Pair(d0, d1) => {
                        ids.push(d0);
                        ids.push(d1);
                    }
                    PostingSlot::Inline { offset, len } => {
                        ids.extend(sb.decode_inline(offset, len, dc as usize)?);
                    }
                    PostingSlot::ExternalPlist { .. } => {
                        let bytes = preloaded
                            .get(&ord)
                            .or_else(|| leaf_ext.get(&ord))
                            .ok_or_else(|| VixError::Malformed("missing fetched plist_v2".into()))?;
                        if bytes.first().copied()
                            == Some(super::postings_v2::POSTING_CODEC_DENSE_ALL)
                            || posting_v2_complement_len(bytes).is_some()
                        {
                            let _extra = self.reserve_memory(n_rows.saturating_mul(4))?;
                        }
                        ids.extend(decode_posting_v2_all(bytes, self.row_count)?);
                    }
                }
            }
            ids.sort_unstable();
            ids.dedup();
            Ok((ids, mem))
        };

        let build_dense_from_leaf = |leaf: &[u64],
                                     preloaded: &HashMap<u64, Bytes>,
                                     leaf_ext: &HashMap<u64, Bytes>|
         -> Result<CandidateSet> {
            let bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
            let _decode = acquire_decode_permit()?;
            let mut bits = vec![0u64; n_words];
            for (idx, &ord) in leaf.iter().enumerate() {
                if idx.is_multiple_of(256) {
                    check_read_cancelled()?;
                }
                let pos = ord_idx(ord);
                let dc = all_counts[pos];
                let sb = &all_slot_blocks[pos];
                match sb.slot((ord % bsize) as usize)? {
                    PostingSlot::DenseAll => {
                        bits.fill(u64::MAX);
                        if let Some(last) = bits.last_mut()
                            && !n_rows.is_multiple_of(64)
                        {
                            *last = (1u64 << (n_rows % 64)) - 1;
                        }
                        return Ok(CandidateSet::Dense {
                            bits,
                            count: n_rows,
                            _mem: bits_mem,
                        });
                    }
                    PostingSlot::Single(d) => {
                        let i = d as usize;
                        if i >= n_rows {
                            return Err(VixError::Malformed("postings doc id OOB".into()));
                        }
                        bits[i >> 6] |= 1u64 << (i & 63);
                    }
                    PostingSlot::Pair(d0, d1) => {
                        for d in [d0, d1] {
                            let i = d as usize;
                            if i >= n_rows {
                                return Err(VixError::Malformed("postings doc id OOB".into()));
                            }
                            bits[i >> 6] |= 1u64 << (i & 63);
                        }
                    }
                    PostingSlot::Inline { offset, len } => {
                        for d in sb.decode_inline(offset, len, dc as usize)? {
                            let i = d as usize;
                            if i >= n_rows {
                                return Err(VixError::Malformed("postings doc id OOB".into()));
                            }
                            bits[i >> 6] |= 1u64 << (i & 63);
                        }
                    }
                    PostingSlot::ExternalPlist { .. } => {
                        let bytes = preloaded
                            .get(&ord)
                            .or_else(|| leaf_ext.get(&ord))
                            .ok_or_else(|| VixError::Malformed("missing fetched plist_v2".into()))?;
                        union_posting_v2_into_bitset(bytes, self.row_count, &mut bits)?;
                    }
                }
            }
            let count = bits.iter().map(|w| w.count_ones() as usize).sum();
            Ok(CandidateSet::Dense {
                bits,
                count,
                _mem: bits_mem,
            })
        };

        // Initialize candidate set from the smallest driving leaf `ranked[0]` using the
        // most compact exact representation (`Complement`, `Sparse`, or streaming `Dense`).
        let driver = leaves[ranked[0].0];
        let driver_dc = ranked[0].1;
        let empty_ext: HashMap<u64, Bytes> = HashMap::new();
        let mut cand = if driver.len() == 1
            && let Some(bytes) = preloaded_ext.get(&driver[0])
            && let Some(absent_len) = posting_v2_complement_len(bytes)
            && (absent_len as usize) <= sparse_cap
        {
            let absent_mem = self.reserve_memory((absent_len as usize).saturating_mul(4))?;
            let _decode = acquire_decode_permit()?;
            let absent = decode_posting_v2_complement(bytes, self.row_count, sparse_cap)?
                .ok_or_else(|| {
                    VixError::Malformed("plist_v2 complement header/payload mismatch".into())
                })?;
            CandidateSet::Complement {
                absent,
                _mem: absent_mem,
            }
        } else if driver_dc <= sparse_cap as u64 {
            let (ids, mem) = decode_sparse_leaf(driver, driver_dc, &preloaded_ext, &empty_ext)?;
            CandidateSet::Sparse { ids, _mem: mem }
        } else {
            build_dense_from_leaf(driver, &preloaded_ext, &empty_ext)?
        };

        if cand.is_empty(n_rows) {
            return Ok(Some(BooleanBuffer::new_unset(self.row_count as usize)));
        }

        // Lazily allocated secondary bitmap, only ever needed when intersecting a multi-ordinal
        // leaf against a `Dense` candidate set.
        let mut next_bits_buf: Option<(Vec<u64>, Option<crate::reader::PendingMemory>)> = None;

        for (step, &(li, leaf_sum_dc)) in ranked[1..].iter().enumerate() {
            check_read_cancelled()?;
            if cand.is_empty(n_rows) {
                break;
            }
            let leaf = leaves[li];
            let has_more_leaves = step + 1 < ranked.len() - 1;

            // Fast paths for `Sparse` and `Complement` candidates that avoid allocating a dense
            // bitmap; if the current leaf requires dense bitset evaluation, promote `cand` to
            // `Dense` and fall through to the streaming dense intersector below.
            match cand {
                CandidateSet::Sparse { ids, _mem: ids_mem } => {
                    let use_probe = leaf.len() == 1
                        || (leaf.len() <= MULTI_LEAF_PROBE_MAX
                            && ids.len() <= COMPACT_DENSE_TO_SPARSE_MAX
                            && (leaf.len() as u64).saturating_mul(ids.len() as u64) <= leaf_sum_dc);
                    if use_probe {
                        if leaf.len() == 1 {
                            let ord = leaf[0];
                            let pos = ord_idx(ord);
                            let dc = all_counts[pos];
                            let sb = &all_slot_blocks[pos];
                            let (next, next_mem) = match sb.slot((ord % bsize) as usize)? {
                                PostingSlot::DenseAll => {
                                    cand = CandidateSet::Sparse { ids, _mem: ids_mem };
                                    continue;
                                }
                                PostingSlot::Single(d) => {
                                    let v = if ids.binary_search(&d).is_ok() {
                                        vec![d]
                                    } else {
                                        Vec::new()
                                    };
                                    (v, None)
                                }
                                PostingSlot::Pair(d0, d1) => {
                                    let mut v = Vec::with_capacity(2);
                                    if ids.binary_search(&d0).is_ok() {
                                        v.push(d0);
                                    }
                                    if ids.binary_search(&d1).is_ok() {
                                        v.push(d1);
                                    }
                                    (v, None)
                                }
                                PostingSlot::Inline { offset, len } => {
                                    let inline_ids = sb.decode_inline(offset, len, dc as usize)?;
                                    (intersect_sorted_u32(&ids, &inline_ids), None)
                                }
                                PostingSlot::ExternalPlist { offset, len } => {
                                    let mem = self.reserve_memory(ids.len().saturating_mul(4))?;
                                    if let Some(bytes) = preloaded_ext.get(&ord) {
                                        let _decode = acquire_decode_permit()?;
                                        let v = intersect_posting_v2_with_sorted(
                                            &ids,
                                            bytes,
                                            self.row_count,
                                        )?;
                                        (v, mem)
                                    } else {
                                        let r = self.resolve_external_range(offset, len)?;
                                        let v = self.intersect_external_ranged(r, &ids)?;
                                        (v, mem)
                                    }
                                }
                            };
                            drop(ids);
                            drop(ids_mem);
                            cand = CandidateSet::Sparse {
                                ids: next,
                                _mem: next_mem,
                            };
                            continue;
                        } else {
                            // Small multi-ordinal leaf (e.g. `IN (2..16)` or numeric tag/string
                            // `Or`): probe `ids` against each ordinal via skip-spans / bitset.
                            let est_survived = leaf
                                .len()
                                .saturating_mul(ids.len())
                                .min(leaf_sum_dc as usize);
                            let survived_mem =
                                self.reserve_memory(est_survived.saturating_mul(4))?;
                            let mut survived = Vec::new();
                            for &ord in leaf {
                                check_read_cancelled()?;
                                let pos = ord_idx(ord);
                                let dc = all_counts[pos];
                                let sb = &all_slot_blocks[pos];
                                match sb.slot((ord % bsize) as usize)? {
                                    PostingSlot::DenseAll => {
                                        survived = ids.clone();
                                        break;
                                    }
                                    PostingSlot::Single(d) => {
                                        if ids.binary_search(&d).is_ok() {
                                            survived.push(d);
                                        }
                                    }
                                    PostingSlot::Pair(d0, d1) => {
                                        if ids.binary_search(&d0).is_ok() {
                                            survived.push(d0);
                                        }
                                        if ids.binary_search(&d1).is_ok() {
                                            survived.push(d1);
                                        }
                                    }
                                    PostingSlot::Inline { offset, len } => {
                                        let inline_ids =
                                            sb.decode_inline(offset, len, dc as usize)?;
                                        survived.extend(intersect_sorted_u32(&ids, &inline_ids));
                                    }
                                    PostingSlot::ExternalPlist { offset, len } => {
                                        if let Some(bytes) = preloaded_ext.get(&ord) {
                                            let _decode = acquire_decode_permit()?;
                                            survived.extend(intersect_posting_v2_with_sorted(
                                                &ids,
                                                bytes,
                                                self.row_count,
                                            )?);
                                        } else {
                                            let r = self.resolve_external_range(offset, len)?;
                                            survived
                                                .extend(self.intersect_external_ranged(r, &ids)?);
                                        }
                                    }
                                }
                            }
                            survived.sort_unstable();
                            survived.dedup();
                            drop(ids);
                            drop(ids_mem);
                            cand = CandidateSet::Sparse {
                                ids: survived,
                                _mem: survived_mem,
                            };
                            continue;
                        }
                    }
                    // Large multi-ordinal leaf -> promote `Sparse` into `Dense` bitset.
                    let bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
                    let mut bits = vec![0u64; n_words];
                    let mut count = 0usize;
                    for d in ids {
                        let i = d as usize;
                        if i >= n_rows {
                            return Err(VixError::Malformed("postings doc id OOB".into()));
                        }
                        let mask = 1u64 << (i & 63);
                        if bits[i >> 6] & mask == 0 {
                            bits[i >> 6] |= mask;
                            count += 1;
                        }
                    }
                    drop(ids_mem);
                    cand = CandidateSet::Dense {
                        bits,
                        count,
                        _mem: bits_mem,
                    };
                }
                CandidateSet::Complement {
                    absent,
                    _mem: absent_mem,
                } => {
                    if leaf.len() == 1 {
                        let ord = leaf[0];
                        let pos = ord_idx(ord);
                        let dc = all_counts[pos];
                        let sb = &all_slot_blocks[pos];
                        match sb.slot((ord % bsize) as usize)? {
                            PostingSlot::DenseAll => {
                                cand = CandidateSet::Complement {
                                    absent,
                                    _mem: absent_mem,
                                };
                                continue;
                            }
                            PostingSlot::Single(d) => {
                                if d >= self.row_count {
                                    return Err(VixError::Malformed("postings doc id OOB".into()));
                                }
                                let v = if absent.binary_search(&d).is_err() {
                                    vec![d]
                                } else {
                                    Vec::new()
                                };
                                drop(absent);
                                drop(absent_mem);
                                cand = CandidateSet::Sparse { ids: v, _mem: None };
                                continue;
                            }
                            PostingSlot::Pair(d0, d1) => {
                                if d0 >= self.row_count || d1 >= self.row_count {
                                    return Err(VixError::Malformed("postings doc id OOB".into()));
                                }
                                let mut v = Vec::with_capacity(2);
                                if absent.binary_search(&d0).is_err() {
                                    v.push(d0);
                                }
                                if absent.binary_search(&d1).is_err() {
                                    v.push(d1);
                                }
                                drop(absent);
                                drop(absent_mem);
                                cand = CandidateSet::Sparse { ids: v, _mem: None };
                                continue;
                            }
                            PostingSlot::Inline { offset, len } => {
                                let inline_ids = sb.decode_inline(offset, len, dc as usize)?;
                                let filtered = diff_sorted_u32(&inline_ids, &absent);
                                drop(absent);
                                drop(absent_mem);
                                cand = CandidateSet::Sparse {
                                    ids: filtered,
                                    _mem: None,
                                };
                                continue;
                            }
                            PostingSlot::ExternalPlist { offset, len } => {
                                let (fetched_owned, _fetched_mem) =
                                    if preloaded_ext.contains_key(&ord) {
                                        (None, None)
                                    } else {
                                        let r = self.resolve_external_range(offset, len)?;
                                        let b = self.plist_region.fetch_range(r)?;
                                        let m = self.reserve_memory(b.len())?;
                                        (Some(b), m)
                                    };
                                let bytes: &Bytes = fetched_owned
                                    .as_ref()
                                    .or_else(|| preloaded_ext.get(&ord))
                                    .ok_or_else(|| {
                                        VixError::Malformed("missing fetched plist_v2".into())
                                    })?;

                                // Complement ∩ Complement = Complement(absent_a ∪ absent_b): stays
                                // KiB-sized without ever allocating a `Vec<u32>` or dense bitmap!
                                if let Some(other_len) = posting_v2_complement_len(bytes)
                                    && (other_len as usize) <= sparse_cap
                                {
                                    let other_mem = self
                                        .reserve_memory((other_len as usize).saturating_mul(4))?;
                                    let merged_mem = self.reserve_memory(
                                        absent
                                            .len()
                                            .saturating_add(other_len as usize)
                                            .saturating_mul(4),
                                    )?;
                                    let merged = {
                                        let _decode = acquire_decode_permit()?;
                                        let other_absent = decode_posting_v2_complement(
                                            bytes,
                                            self.row_count,
                                            sparse_cap,
                                        )?
                                        .ok_or_else(|| {
                                            VixError::Malformed(
                                                "plist_v2 complement header/payload mismatch"
                                                    .into(),
                                            )
                                        })?;
                                        union_sorted_u32(&absent, &other_absent)
                                    };
                                    drop(other_mem);
                                    drop(absent);
                                    drop(absent_mem);
                                    if merged.len() <= sparse_cap {
                                        cand = CandidateSet::Complement {
                                            absent: merged,
                                            _mem: merged_mem,
                                        };
                                    } else {
                                        let bits_mem =
                                            self.reserve_memory(n_words.saturating_mul(8))?;
                                        let mut bits = vec![u64::MAX; n_words];
                                        if let Some(last) = bits.last_mut()
                                            && !n_rows.is_multiple_of(64)
                                        {
                                            *last = (1u64 << (n_rows % 64)) - 1;
                                        }
                                        for d in merged {
                                            let i = d as usize;
                                            if i < n_rows {
                                                bits[i >> 6] &= !(1u64 << (i & 63));
                                            }
                                        }
                                        drop(merged_mem);
                                        let count =
                                            bits.iter().map(|w| w.count_ones() as usize).sum();
                                        cand = CandidateSet::Dense {
                                            bits,
                                            count,
                                            _mem: bits_mem,
                                        };
                                    }
                                    continue;
                                }

                                // Complement ∩ Sparse = Sparse(present \ absent).
                                if dc <= sparse_cap as u64
                                    && bytes.first().copied()
                                        != Some(super::postings_v2::POSTING_CODEC_DENSE_ALL)
                                    && posting_v2_complement_len(bytes).is_none()
                                {
                                    let tmp_mem =
                                        self.reserve_memory((dc as usize).saturating_mul(4))?;
                                    let out_mem =
                                        self.reserve_memory((dc as usize).saturating_mul(4))?;
                                    let filtered = {
                                        let _decode = acquire_decode_permit()?;
                                        let ids = decode_posting_v2_all(bytes, self.row_count)?;
                                        diff_sorted_u32(&ids, &absent)
                                    };
                                    drop(tmp_mem);
                                    drop(absent);
                                    drop(absent_mem);
                                    cand = CandidateSet::Sparse {
                                        ids: filtered,
                                        _mem: out_mem,
                                    };
                                    continue;
                                }

                                // Complement ∩ Medium/High-density ExternalPlist -> stream into a
                                // single `Dense` bitmap and clear `absent` bits in place.
                                let bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
                                let (bits, count) = {
                                    let _decode = acquire_decode_permit()?;
                                    let mut bits = vec![0u64; n_words];
                                    union_posting_v2_into_bitset(bytes, self.row_count, &mut bits)?;
                                    for &d in &absent {
                                        let i = d as usize;
                                        if i < n_rows {
                                            bits[i >> 6] &= !(1u64 << (i & 63));
                                        }
                                    }
                                    let count = bits.iter().map(|w| w.count_ones() as usize).sum();
                                    (bits, count)
                                };
                                drop(absent);
                                drop(absent_mem);
                                cand = CandidateSet::Dense {
                                    bits,
                                    count,
                                    _mem: bits_mem,
                                };
                                continue;
                            }
                        }
                    }
                    if leaf_sum_dc <= sparse_cap as u64 {
                        let (leaf_ext, _leaf_ext_mem) =
                            fetch_leaf_externals(leaf, &preloaded_ext)?;
                        let (ids, ids_mem) =
                            decode_sparse_leaf(leaf, leaf_sum_dc, &preloaded_ext, &leaf_ext)?;
                        let out_mem = self.reserve_memory(ids.len().saturating_mul(4))?;
                        let filtered = diff_sorted_u32(&ids, &absent);
                        drop(ids);
                        drop(ids_mem);
                        drop(absent);
                        drop(absent_mem);
                        cand = CandidateSet::Sparse {
                            ids: filtered,
                            _mem: out_mem,
                        };
                        continue;
                    }
                    // Large multi-ordinal leaf against `Complement`: materialize `Dense` once
                    // (fill 1s, clear `absent`) and fall through to streaming dense intersection.
                    let bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
                    let mut bits = vec![u64::MAX; n_words];
                    if let Some(last) = bits.last_mut()
                        && !n_rows.is_multiple_of(64)
                    {
                        *last = (1u64 << (n_rows % 64)) - 1;
                    }
                    for d in absent {
                        let i = d as usize;
                        if i < n_rows {
                            bits[i >> 6] &= !(1u64 << (i & 63));
                        }
                    }
                    drop(absent_mem);
                    let count = bits.iter().map(|w| w.count_ones() as usize).sum();
                    cand = CandidateSet::Dense {
                        bits,
                        count,
                        _mem: bits_mem,
                    };
                }
                CandidateSet::Dense { .. } => {}
            }

            // Dense streaming intersection (zero `decode_posting_v2_all` materialization).
            let (leaf_ext, _leaf_ext_mem) = fetch_leaf_externals(leaf, &preloaded_ext)?;
            if let CandidateSet::Dense {
                ref mut bits,
                ref mut count,
                ..
            } = cand
            {
                if leaf.len() == 1 {
                    let ord = leaf[0];
                    let pos = ord_idx(ord);
                    let dc = all_counts[pos];
                    let sb = &all_slot_blocks[pos];
                    match sb.slot((ord % bsize) as usize)? {
                        PostingSlot::DenseAll => {}
                        PostingSlot::Single(d) => {
                            let i = d as usize;
                            if i >= n_rows {
                                return Err(VixError::Malformed("postings doc id OOB".into()));
                            }
                            let hit = (bits[i >> 6] & (1u64 << (i & 63))) != 0;
                            next_bits_buf = None;
                            cand = CandidateSet::Sparse {
                                ids: if hit { vec![d] } else { Vec::new() },
                                _mem: None,
                            };
                            continue;
                        }
                        PostingSlot::Pair(d0, d1) => {
                            let mut v = Vec::with_capacity(2);
                            for d in [d0, d1] {
                                let i = d as usize;
                                if i >= n_rows {
                                    return Err(VixError::Malformed("postings doc id OOB".into()));
                                }
                                if (bits[i >> 6] & (1u64 << (i & 63))) != 0 {
                                    v.push(d);
                                }
                            }
                            next_bits_buf = None;
                            cand = CandidateSet::Sparse { ids: v, _mem: None };
                            continue;
                        }
                        PostingSlot::Inline { offset, len } => {
                            let inline_ids = sb.decode_inline(offset, len, dc as usize)?;
                            let mut v = Vec::with_capacity(inline_ids.len());
                            for d in inline_ids {
                                let i = d as usize;
                                if i >= n_rows {
                                    return Err(VixError::Malformed("postings doc id OOB".into()));
                                }
                                if (bits[i >> 6] & (1u64 << (i & 63))) != 0 {
                                    v.push(d);
                                }
                            }
                            next_bits_buf = None;
                            cand = CandidateSet::Sparse { ids: v, _mem: None };
                            continue;
                        }
                        PostingSlot::ExternalPlist { .. } => {
                            let bytes = preloaded_ext
                                .get(&ord)
                                .or_else(|| leaf_ext.get(&ord))
                                .ok_or_else(|| {
                                    VixError::Malformed("missing fetched plist_v2".into())
                                })?;
                            let _decode = acquire_decode_permit()?;
                            *count = intersect_posting_v2_into_bitset(bytes, self.row_count, bits)?;
                        }
                    }
                } else {
                    if next_bits_buf.is_none() {
                        let mem = self.reserve_memory(n_words.saturating_mul(8))?;
                        next_bits_buf = Some((vec![0u64; n_words], mem));
                    }
                    let (next_bits, _) = next_bits_buf.as_mut().unwrap();
                    next_bits.fill(0);
                    {
                        let _decode = acquire_decode_permit()?;
                        for (idx, &ord) in leaf.iter().enumerate() {
                            if idx.is_multiple_of(256) {
                                check_read_cancelled()?;
                            }
                            let pos = ord_idx(ord);
                            let dc = all_counts[pos];
                            let sb = &all_slot_blocks[pos];
                            match sb.slot((ord % bsize) as usize)? {
                                PostingSlot::DenseAll => {
                                    next_bits.copy_from_slice(bits);
                                    break;
                                }
                                PostingSlot::Single(d) => {
                                    let i = d as usize;
                                    if i < n_rows {
                                        let mask = 1u64 << (i & 63);
                                        if (bits[i >> 6] & mask) != 0 {
                                            next_bits[i >> 6] |= mask;
                                        }
                                    }
                                }
                                PostingSlot::Pair(d0, d1) => {
                                    for d in [d0, d1] {
                                        let i = d as usize;
                                        if i < n_rows {
                                            let mask = 1u64 << (i & 63);
                                            if (bits[i >> 6] & mask) != 0 {
                                                next_bits[i >> 6] |= mask;
                                            }
                                        }
                                    }
                                }
                                PostingSlot::Inline { offset, len } => {
                                    for d in sb.decode_inline(offset, len, dc as usize)? {
                                        let i = d as usize;
                                        if i < n_rows {
                                            let mask = 1u64 << (i & 63);
                                            if (bits[i >> 6] & mask) != 0 {
                                                next_bits[i >> 6] |= mask;
                                            }
                                        }
                                    }
                                }
                                PostingSlot::ExternalPlist { .. } => {
                                    let bytes = preloaded_ext
                                        .get(&ord)
                                        .or_else(|| leaf_ext.get(&ord))
                                        .ok_or_else(|| {
                                            VixError::Malformed("missing fetched plist_v2".into())
                                        })?;
                                    intersect_posting_v2_or_into_bitset(
                                        bytes,
                                        self.row_count,
                                        bits,
                                        next_bits,
                                    )?;
                                }
                            }
                        }
                    }
                    let next_count: usize = next_bits.iter().map(|w| w.count_ones() as usize).sum();
                    std::mem::swap(bits, next_bits);
                    *count = next_count;
                }
            }
            drop(leaf_ext);
            drop(_leaf_ext_mem);

            // If a dense intersection shrank to a tiny candidate set and more leaves remain,
            // compact back to `Sparse` and release the dense bitsets so subsequent large lazy
            // leaves can use O(|ids|) ranged skip-span probes.
            if has_more_leaves
                && let CandidateSet::Dense { count, .. } = &cand
                && *count > 0
                && *count <= COMPACT_DENSE_TO_SPARSE_MAX
                && let CandidateSet::Dense { bits, count, _mem } = cand
            {
                let ids_mem = self.reserve_memory(count.saturating_mul(4))?;
                let mut ids = Vec::with_capacity(count);
                for (wi, &word) in bits.iter().enumerate() {
                    let mut w = word;
                    let base = (wi * 64) as u32;
                    while w != 0 {
                        let tz = w.trailing_zeros();
                        let doc = base + tz;
                        if (doc as usize) < n_rows {
                            ids.push(doc);
                        }
                        w &= w - 1;
                    }
                }
                drop(bits);
                drop(_mem);
                next_bits_buf = None;
                cand = CandidateSet::Sparse { ids, _mem: ids_mem };
            }
        }

        // Release scratch buffers before reserving the output Arrow bitmap.
        drop(next_bits_buf);
        drop(preloaded_ext);
        drop(preloaded_mem);

        if cand.is_empty(n_rows) {
            return Ok(Some(BooleanBuffer::new_unset(n_rows)));
        }
        let _out_mem = self.reserve_memory(n_rows.div_ceil(8))?;
        let bm = match cand {
            CandidateSet::Sparse { ids, .. } => sparse_to_boolean_buffer(&ids, n_rows)?,
            CandidateSet::Complement { absent, .. } => {
                complement_to_boolean_buffer(&absent, n_rows)?
            }
            CandidateSet::Dense { bits, .. } => bitset_to_boolean_buffer(&bits, n_rows),
        };
        Ok(Some(bm))
    }

    /// Load all term metadata + `plist_v2` + `dict_blocks_v2` in 3 contiguous reads for compaction merge.
    pub fn load_all_for_merge(&self) -> Result<VxiV2MergeTable> {
        let term_count = self.term_count as usize;
        if term_count == 0 {
            return Ok(VxiV2MergeTable {
                doc_counts: Vec::new(),
                slot_blocks: Vec::new(),
                block_ordinals: u64::from(self.terms_dir.block_ordinals),
                plist_bytes: Bytes::new(),
                dict_blocks_bytes: Bytes::new(),
                row_count: self.row_count,
            });
        }
        let terms_all = self.terms_region.all_bytes()?;
        let mut doc_counts = Vec::with_capacity(term_count);
        for m in &self.terms_dir.doc_count_blocks {
            check_read_cancelled()?;
            let s = m.offset as usize;
            let e = s + m.len as usize;
            let slice = terms_all
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("vxi_v2 merge doc_count block OOB".into()))?;
            let decoded = decode_doc_count_block(slice, m.count as usize)?;
            for &dc in &decoded {
                if dc > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {dc} exceeds row_count {}",
                        self.row_count
                    )));
                }
            }
            doc_counts.extend_from_slice(&decoded);
        }
        if doc_counts.len() != term_count {
            return Err(VixError::Malformed(format!(
                "vxi_v2 terms has {} rows, expected {term_count}",
                doc_counts.len()
            )));
        }

        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("vxi_v2 merge slot zstd dec: {e}")))?;
        let mut slot_blocks = Vec::with_capacity(self.terms_dir.slot_blocks.len());
        for m in &self.terms_dir.slot_blocks {
            check_read_cancelled()?;
            let s = m.offset as usize;
            let e = s + m.comp_len as usize;
            let slice = terms_all
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("vxi_v2 merge slot block OOB".into()))?;
            slot_blocks.push(Arc::new(DecodedSlotBlock::decode(slice, m, &mut dec)?));
        }

        let plist_bytes = self.plist_region.all_bytes()?;
        let dict_blocks_bytes = self.dict_blocks_region.all_bytes()?;
        Ok(VxiV2MergeTable {
            doc_counts,
            slot_blocks,
            block_ordinals: u64::from(self.terms_dir.block_ordinals),
            plist_bytes,
            dict_blocks_bytes,
            row_count: self.row_count,
        })
    }

    /// Stream every `(composite_key, doc_count, doc_ids)` in global ordinal order for `VixReader::for_each_term`.
    pub fn for_each_term_raw(
        &self,
        on_term: &mut dyn FnMut(&[u8], u64, &[u32]) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        if self.term_count == 0 {
            return Ok(());
        }
        let table = self.load_all_for_merge()?;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("vxi_v2 walk zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(72 * 1024);
        let mut ids = Vec::new();
        let mut dense_buf: Option<Vec<u32>> = None;
        let mut seen = 0u64;

        for m in &self.dict_index.blocks {
            check_read_cancelled()?;
            let s = m.blocks_offset as usize;
            let e = s + m.comp_len as usize;
            let comp = table
                .dict_blocks_bytes
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("vxi_v2 walk dict block OOB".into()))?;
            let raw = decompress_dict_block(comp, m, &mut dec, &mut scratch)?;
            let first_ord = u64::from(m.first_ordinal);
            let mut cb_err: Option<anyhow::Error> = None;
            scan_dict_block_while(raw, |local_idx, key| {
                if let Err(e) = check_read_cancelled() {
                    cb_err = Some(e.into());
                    return false;
                }
                let ord = first_ord + u64::from(local_idx);
                if ord >= u64::from(self.term_count) {
                    cb_err = Some(VixError::Malformed("vxi_v2 walk ordinal OOB".into()).into());
                    return false;
                }
                let dc = u64::from(table.doc_count(ord));
                ids.clear();
                match table.decode_ordinal_raw(ord, &mut ids) {
                    Ok(true) => {
                        let dense = dense_buf.get_or_insert_with(|| (0..self.row_count).collect());
                        if let Err(e) = on_term(key, dc, dense) {
                            cb_err = Some(e);
                            return false;
                        }
                    }
                    Ok(false) => {
                        if ids.len() as u64 != dc {
                            cb_err = Some(
                                VixError::Malformed(format!(
                                    "vxi_v2 term doc_count {dc} != decoded {}",
                                    ids.len()
                                ))
                                .into(),
                            );
                            return false;
                        }
                        if let Err(e) = on_term(key, dc, &ids) {
                            cb_err = Some(e);
                            return false;
                        }
                    }
                    Err(e) => {
                        cb_err = Some(e.into());
                        return false;
                    }
                }
                seen += 1;
                true
            })?;
            if let Some(e) = cb_err {
                return Err(e);
            }
        }
        if seen != u64::from(self.term_count) {
            return Err(VixError::Malformed(format!(
                "vxi_v2 for_each_term visited {seen} terms, expected {}",
                self.term_count
            ))
            .into());
        }
        Ok(())
    }

    /// Ranged skip-span probe of a large external `plist_v2` against sorted `candidates`.
    fn intersect_external_ranged(
        &self,
        rel_range: Range<u64>,
        candidates: &[u32],
    ) -> Result<Vec<u32>> {
        self.probe_external_ranged(rel_range, candidates, true)
    }

    /// Ranged skip-span subtraction (`candidates \ posting`) of a large external `plist_v2`.
    fn subtract_external_ranged(
        &self,
        rel_range: Range<u64>,
        candidates: &[u32],
    ) -> Result<Vec<u32>> {
        self.probe_external_ranged(rel_range, candidates, false)
    }

    fn probe_external_ranged(
        &self,
        rel_range: Range<u64>,
        candidates: &[u32],
        keep_matching: bool,
    ) -> Result<Vec<u32>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let total_len = (rel_range.end - rel_range.start) as usize;
        if total_len <= 64 * 1024 {
            let full = self.plist_region.fetch_range(rel_range)?;
            let _decode = acquire_decode_permit()?;
            return if keep_matching {
                intersect_posting_v2_with_sorted(candidates, &full, self.row_count)
            } else {
                subtract_posting_v2_from_sorted(candidates, &full, self.row_count)
            };
        }
        let probe_len = total_len.min(16 * 1024);
        let mut head = self
            .plist_region
            .fetch_range(rel_range.start..rel_range.start + probe_len as u64)?;
        let header_bytes_needed = posting_v2_header_len(&head)?;
        if header_bytes_needed > total_len {
            return Err(VixError::Malformed("plist_v2 header > total_len".into()));
        }
        if header_bytes_needed > head.len() {
            head = self
                .plist_region
                .fetch_range(rel_range.start..rel_range.start + header_bytes_needed as u64)?;
        }
        let header = parse_posting_v2_header(&head)?;
        match header {
            PostingV2Header::DenseAll => Ok(if keep_matching {
                candidates.to_vec()
            } else {
                Vec::new()
            }),
            PostingV2Header::ChunkedBitset {
                row_count,
                chunk_tags,
                chunk_offsets,
                ..
            } => {
                let mut touched_chunks: Vec<usize> = Vec::new();
                for &id in candidates {
                    let c = (id as usize) / BITSET_CHUNK_ROWS;
                    if chunk_tags.get(c) == Some(&BitsetChunkTag::Raw)
                        && touched_chunks.last().copied() != Some(c)
                    {
                        touched_chunks.push(c);
                    }
                }
                let total = row_count as usize;
                let mut chunk_map: HashMap<usize, Bytes> =
                    HashMap::with_capacity(touched_chunks.len());
                if !touched_chunks.is_empty() {
                    let mut ranges = Vec::with_capacity(touched_chunks.len());
                    for &c in &touched_chunks {
                        let chunk_rows =
                            BITSET_CHUNK_ROWS.min(total.saturating_sub(c * BITSET_CHUNK_ROWS));
                        let nbytes = chunk_rows.div_ceil(8) as u64;
                        let s = rel_range.start + chunk_offsets[c] as u64;
                        ranges.push(s..s + nbytes);
                    }
                    let fetched = self.plist_region.fetch_many(ranges, 64 * 1024)?;
                    for (c, bytes) in touched_chunks.into_iter().zip(fetched) {
                        chunk_map.insert(c, bytes);
                    }
                }
                let _decode = acquire_decode_permit()?;
                let mut out = Vec::with_capacity(candidates.len().min(4096));
                for &id in candidates {
                    let c = (id as usize) / BITSET_CHUNK_ROWS;
                    let matched = match chunk_tags
                        .get(c)
                        .copied()
                        .unwrap_or(BitsetChunkTag::Empty)
                    {
                        BitsetChunkTag::Empty => false,
                        BitsetChunkTag::All => true,
                        BitsetChunkTag::Raw => {
                            let local = (id as usize) % BITSET_CHUNK_ROWS;
                            let byte = *chunk_map
                                .get(&c)
                                .and_then(|b| b.get(local >> 3))
                                .ok_or_else(|| {
                                    VixError::Malformed("plist_v2 ranged bitset byte OOB".into())
                                })?;
                            ((byte >> (local & 7)) & 1) != 0
                        }
                    };
                    if matched == keep_matching {
                        out.push(id);
                    }
                }
                Ok(out)
            }
            PostingV2Header::BitPackSkip {
                complement,
                list_count,
                ref skips,
                ..
            } => {
                if list_count == 0 {
                    return Ok(if complement == keep_matching {
                        candidates.to_vec()
                    } else {
                        Vec::new()
                    });
                }
                let spans = skip_span_ranges_for_targets(&header, total_len, candidates)
                    .ok_or_else(|| VixError::Malformed("plist_v2 invalid skip ranges".into()))?;
                if spans.is_empty() {
                    return Ok(if complement == keep_matching {
                        candidates.to_vec()
                    } else {
                        Vec::new()
                    });
                }
                let total_span_bytes: usize = spans.iter().map(|(_, r)| r.end - r.start).sum();
                if total_span_bytes * 100 >= total_len * 60 {
                    let full = self.plist_region.fetch_range(rel_range)?;
                    let _decode = acquire_decode_permit()?;
                    return if keep_matching {
                        intersect_posting_v2_with_sorted(candidates, &full, self.row_count)
                    } else {
                        subtract_posting_v2_from_sorted(candidates, &full, self.row_count)
                    };
                }
                let ranges: Vec<Range<u64>> = spans
                    .iter()
                    .map(|(_, r)| (rel_range.start + r.start as u64)..(rel_range.start + r.end as u64))
                    .collect();
                let fetched = self.plist_region.fetch_many(ranges, 32 * 1024)?;
                let mut span_map: HashMap<usize, Bytes> = HashMap::with_capacity(spans.len());
                for ((span_idx, _), bytes) in spans.into_iter().zip(fetched) {
                    span_map.insert(span_idx, bytes);
                }
                let _decode = acquire_decode_permit()?;
                let mut out = Vec::with_capacity(candidates.len().min(4096));
                let mut decoded_span = Vec::with_capacity(super::PLIST_V2_SKIP_DOCS);
                let mut cur_span: Option<usize> = None;
                for (ci, &target) in candidates.iter().enumerate() {
                    if ci.is_multiple_of(4096) {
                        check_read_cancelled()?;
                    }
                    let span = skips.partition_point(|s| s.last_doc_id < target);
                    if cur_span != Some(span) {
                        let slice = span_map
                            .get(&span)
                            .ok_or_else(|| VixError::Malformed("missing fetched skip span".into()))?;
                        decode_skip_span(slice, span, list_count, skips, &mut decoded_span)?;
                        cur_span = Some(span);
                    }
                    let present = decoded_span.binary_search(&target).is_ok();
                    if (present ^ complement) == keep_matching {
                        out.push(target);
                    }
                }
                Ok(out)
            }
        }
    }

    /// Subtract the union of `neg_ords` postings from an existing non-empty `acc` bitmap
    /// (`acc \ ⋃ post(ord)`), using zero-I/O inline slots first, ranged skip-span / bitset-chunk
    /// probing for sparse `acc`, and streaming in-place bitset subtraction for dense `acc`.
    pub fn subtract_ordinals_from_bitmap(
        &self,
        acc: &BooleanBuffer,
        neg_ords: &[u64],
    ) -> Result<BooleanBuffer> {
        let n_rows = self.row_count as usize;
        if neg_ords.is_empty() {
            return Ok(acc.clone());
        }
        let cand_count = acc.count_set_bits();
        if cand_count == 0 {
            return Ok(BooleanBuffer::new_unset(n_rows));
        }
        for &ord in neg_ords {
            if ord >= u64::from(self.term_count) {
                return Err(VixError::OrdinalOutOfRange {
                    ordinal: ord,
                    term_count: u64::from(self.term_count),
                });
            }
        }

        let (counts, slot_blocks) = self.load_doc_counts_and_slots_batched(neg_ords)?;
        let bsize = u64::from(self.terms_dir.block_ordinals);

        // Separate zero-IO inline slots from external plists; short-circuit immediately on DenseAll.
        enum InlineSlot {
            Single(u32),
            Pair(u32, u32),
            Inline {
                block_idx: usize,
                offset: u32,
                len: u32,
                doc_count: usize,
            },
        }
        let mut inline_items: Vec<InlineSlot> = Vec::new();
        let mut ext_items: Vec<(u64, Range<u64>)> = Vec::new();
        for (idx, (&ord, &dc)) in neg_ords.iter().zip(counts.iter()).enumerate() {
            let slot = slot_blocks[idx].slot((ord % bsize) as usize)?;
            if matches!(slot, PostingSlot::DenseAll)
                || (dc == u64::from(self.row_count) && dc > 0)
            {
                return Ok(BooleanBuffer::new_unset(n_rows));
            }
            if dc == 0 {
                continue;
            }
            match slot {
                PostingSlot::DenseAll => unreachable!("checked above"),
                PostingSlot::Single(d) => inline_items.push(InlineSlot::Single(d)),
                PostingSlot::Pair(d0, d1) => inline_items.push(InlineSlot::Pair(d0, d1)),
                PostingSlot::Inline { offset, len } => inline_items.push(InlineSlot::Inline {
                    block_idx: idx,
                    offset,
                    len,
                    doc_count: dc as usize,
                }),
                PostingSlot::ExternalPlist { offset, len } => {
                    let r = self.resolve_external_range(offset, len)?;
                    ext_items.push((r.end - r.start, r));
                }
            }
        }
        if inline_items.is_empty() && ext_items.is_empty() {
            return Ok(acc.clone());
        }

        let sparse_cap = (n_rows / 64).max(256);
        if cand_count <= sparse_cap {
            let _cand_mem = self.reserve_memory(cand_count.saturating_mul(4))?;
            let mut candidates: Vec<u32> = acc.set_indices().map(|i| i as u32).collect();
            if !inline_items.is_empty() {
                let inline_doc_total: usize = inline_items
                    .iter()
                    .map(|item| match *item {
                        InlineSlot::Single(_) => 1,
                        InlineSlot::Pair(_, _) => 2,
                        InlineSlot::Inline { doc_count, .. } => doc_count,
                    })
                    .sum();
                let _excl_mem = self.reserve_memory(inline_doc_total.saturating_mul(4))?;
                let mut excluded: Vec<u32> = Vec::with_capacity(inline_doc_total);
                let push_checked = |d: u32, excluded: &mut Vec<u32>| -> Result<()> {
                    if (d as usize) >= n_rows {
                        return Err(VixError::Malformed("postings doc id OOB".into()));
                    }
                    excluded.push(d);
                    Ok(())
                };
                for item in &inline_items {
                    match *item {
                        InlineSlot::Single(d) => push_checked(d, &mut excluded)?,
                        InlineSlot::Pair(d0, d1) => {
                            push_checked(d0, &mut excluded)?;
                            push_checked(d1, &mut excluded)?;
                        }
                        InlineSlot::Inline {
                            block_idx,
                            offset,
                            len,
                            doc_count,
                        } => {
                            for d in slot_blocks[block_idx].decode_inline(
                                offset, len, doc_count,
                            )? {
                                push_checked(d, &mut excluded)?;
                            }
                        }
                    }
                }
                excluded.sort_unstable();
                excluded.dedup();
                candidates = diff_sorted_u32(&candidates, &excluded);
                if candidates.is_empty() {
                    return Ok(BooleanBuffer::new_unset(n_rows));
                }
            }

            if !ext_items.is_empty() {
                // Sort ascending by encoded byte length: tiny `ComplementBitPack4xSkip` (high-freq
                // terms) and compact plists run first, shrinking `candidates` fastest at minimal I/O.
                ext_items.sort_by_key(|(len, _)| *len);
                candidates = self.subtract_ext_items_sparse(candidates, &ext_items)?;
            }
            return sparse_to_boolean_buffer(&candidates, n_rows);
        }

        // Dense `acc`: stream-subtract in-place into a mutable bitset (zero Vec<u32> expansion).
        let n_words = n_rows.div_ceil(64);
        let _bits_mem = self.reserve_memory(n_words.saturating_mul(8))?;
        let mut bits = boolean_buffer_to_bitset(acc, n_rows);
        let mut remaining = cand_count;
        let clear_doc = |d: u32, bits: &mut [u64], remaining: &mut usize| -> Result<()> {
            let i = d as usize;
            if i >= n_rows {
                return Err(VixError::Malformed("postings doc id OOB".into()));
            }
            let mask = 1u64 << (i & 63);
            if bits[i >> 6] & mask != 0 {
                bits[i >> 6] &= !mask;
                *remaining -= 1;
            }
            Ok(())
        };
        for item in &inline_items {
            match *item {
                InlineSlot::Single(d) => clear_doc(d, &mut bits, &mut remaining)?,
                InlineSlot::Pair(d0, d1) => {
                    clear_doc(d0, &mut bits, &mut remaining)?;
                    clear_doc(d1, &mut bits, &mut remaining)?;
                }
                InlineSlot::Inline {
                    block_idx,
                    offset,
                    len,
                    doc_count,
                } => {
                    for d in slot_blocks[block_idx].decode_inline(offset, len, doc_count)? {
                        clear_doc(d, &mut bits, &mut remaining)?;
                    }
                }
            }
            if remaining == 0 {
                return Ok(BooleanBuffer::new_unset(n_rows));
            }
        }

        if !ext_items.is_empty() {
            ext_items.sort_by_key(|(len, _)| *len);
            // Process compact external postings (`<= 64 KiB`, e.g. tiny high-frequency
            // `ComplementBitPack4xSkip`) before large `> 64 KiB` postings so that if compact
            // exclusions crush `remaining` below `sparse_cap`, the remaining large postings
            // transition to ranged skip-span / bitset-chunk probing instead of full fetches.
            const COMPACT_DENSE_SPLIT: u64 = 64 * 1024;
            const DENSE_BATCH_BYTES: u64 = 4 * 1024 * 1024;
            let split = ext_items.partition_point(|(len, _)| *len <= COMPACT_DENSE_SPLIT);
            let mut pos = 0usize;
            while pos < ext_items.len() && remaining > 0 {
                check_read_cancelled()?;
                if pos >= split && remaining <= sparse_cap {
                    let _cand_mem = self.reserve_memory(remaining.saturating_mul(4))?;
                    let mut candidates = Vec::with_capacity(remaining);
                    for (wi, &word) in bits.iter().enumerate() {
                        let mut w = word;
                        let base = wi * 64;
                        while w != 0 {
                            let tz = w.trailing_zeros() as usize;
                            let row = base + tz;
                            if row < n_rows {
                                candidates.push(row as u32);
                            }
                            w &= w - 1;
                        }
                    }
                    candidates = self.subtract_ext_items_sparse(candidates, &ext_items[pos..])?;
                    return sparse_to_boolean_buffer(&candidates, n_rows);
                }
                let limit_pos = if pos < split { split } else { ext_items.len() };
                let mut batch_ranges: Vec<Range<u64>> = Vec::new();
                let mut batch_bytes = 0u64;
                while pos < limit_pos {
                    let (rlen, ref r) = ext_items[pos];
                    if !batch_ranges.is_empty()
                        && batch_bytes.saturating_add(rlen) > DENSE_BATCH_BYTES
                    {
                        break;
                    }
                    batch_bytes = batch_bytes.saturating_add(rlen);
                    batch_ranges.push(r.clone());
                    pos += 1;
                }
                let fetched = self.plist_region.fetch_many(batch_ranges, 256 * 1024)?;
                let fetched_bytes: usize = fetched.iter().map(Bytes::len).sum();
                let _fetched_mem = self.reserve_memory(fetched_bytes)?;
                let _decode = acquire_decode_permit()?;
                for bytes in &fetched {
                    check_read_cancelled()?;
                    remaining = subtract_posting_v2_from_bitset(bytes, self.row_count, &mut bits)?;
                    if remaining == 0 {
                        return Ok(BooleanBuffer::new_unset(n_rows));
                    }
                }
            }
        }
        Ok(bitset_to_boolean_buffer(&bits, n_rows))
    }

    /// Subtract sorted external `plist_v2` ranges from a sparse sorted `candidates` vector:
    /// batch compact ranges (`<= 64 KiB`, up to 512 KiB) in 1 RTT, then lazily probe large
    /// ranges via skip-span / bitset-chunk partial reads.
    fn subtract_ext_items_sparse(
        &self,
        mut candidates: Vec<u32>,
        ext_items: &[(u64, Range<u64>)],
    ) -> Result<Vec<u32>> {
        const EAGER_SUBTRACT_ITEM_MAX: u64 = 64 * 1024;
        const EAGER_SUBTRACT_BUDGET: u64 = 512 * 1024;
        let mut eager_ranges: Vec<Range<u64>> = Vec::new();
        let mut eager_bytes = 0u64;
        let mut lazy_ranges: Vec<Range<u64>> = Vec::new();
        for &(rlen, ref r) in ext_items {
            if rlen <= EAGER_SUBTRACT_ITEM_MAX
                && eager_bytes.saturating_add(rlen) <= EAGER_SUBTRACT_BUDGET
            {
                eager_bytes = eager_bytes.saturating_add(rlen);
                eager_ranges.push(r.clone());
            } else {
                lazy_ranges.push(r.clone());
            }
        }
        if !eager_ranges.is_empty() {
            let fetched = self.plist_region.fetch_many(eager_ranges, 256 * 1024)?;
            let total_fetched: usize = fetched.iter().map(Bytes::len).sum();
            let _fetched_mem = self.reserve_memory(total_fetched)?;
            let _decode = acquire_decode_permit()?;
            for bytes in &fetched {
                check_read_cancelled()?;
                candidates = subtract_posting_v2_from_sorted(&candidates, bytes, self.row_count)?;
                if candidates.is_empty() {
                    return Ok(Vec::new());
                }
            }
        }
        for range in lazy_ranges {
            check_read_cancelled()?;
            if candidates.is_empty() {
                break;
            }
            candidates = self.subtract_external_ranged(range, &candidates)?;
        }
        Ok(candidates)
    }

    /// Evaluate a conjunction of exact `(field, token)` terms with optional `limit` early-stop.
    #[cfg(test)]
    pub fn intersect_exact_terms(
        &self,
        terms: &[(&str, &[u8])],
        limit: Option<usize>,
    ) -> Result<Vec<u32>> {
        if terms.is_empty() || limit == Some(0) {
            return Ok(Vec::new());
        }
        let ords_opt = self.lookup_exact_batch(terms)?;
        let mut ords = Vec::with_capacity(ords_opt.len());
        for o in ords_opt {
            match o {
                Some(ord) => ords.push(ord),
                None => return Ok(Vec::new()),
            }
        }
        if ords.len() == 1 {
            let mut ids = self.read_postings_for_ordinal(ords[0])?;
            if let Some(lim) = limit {
                ids.truncate(lim);
            }
            return Ok(ids);
        }

        let (counts, slot_blocks_unsorted) = self.load_doc_counts_and_slots_batched(&ords)?;
        let bsize = u64::from(self.terms_dir.block_ordinals);
        let mut items: Vec<(u64, u64, PostingSlot, Arc<DecodedSlotBlock>)> =
            Vec::with_capacity(ords.len());
        for ((ord, dc), sb) in ords.into_iter().zip(counts).zip(slot_blocks_unsorted) {
            let slot = sb.slot((ord % bsize) as usize)?;
            items.push((ord, dc, slot, sb));
        }
        items.sort_by_key(|x| x.1);
        if items[0].1 == 0 {
            return Ok(Vec::new());
        }

        if let Some(lim) = limit
            && items.len() == 2
            && items[0].1 > 4_096
            && let (
                PostingSlot::ExternalPlist {
                    offset: off0,
                    len: len0,
                },
                PostingSlot::ExternalPlist {
                    offset: off1,
                    len: len1,
                },
            ) = (&items[0].2, &items[1].2)
        {
            let r0 = self.resolve_external_range(*off0, *len0)?;
            let r1 = self.resolve_external_range(*off1, *len1)?;
            let fetched = self.plist_region.fetch_many(vec![r0, r1], 64 * 1024)?;
            let _decode = acquire_decode_permit()?;
            let mut c0 = PostingV2Cursor::from_plist(&fetched[0], self.row_count)?;
            let mut c1 = PostingV2Cursor::from_plist(&fetched[1], self.row_count)?;
            return intersect_two_postings_v2(&mut c0, &mut c1, Some(lim));
        }

        const EAGER_PLIST_BATCH_MAX: u32 = 512 * 1024;
        let mut eager_idx: Vec<usize> = Vec::new();
        let mut eager_ranges: Vec<Range<u64>> = Vec::new();
        for (idx, item) in items.iter().enumerate() {
            if let PostingSlot::ExternalPlist { offset, len } = item.2
                && (idx == 0 || len.is_some_and(|l| l <= EAGER_PLIST_BATCH_MAX))
            {
                eager_idx.push(idx);
                eager_ranges.push(self.resolve_external_range(offset, len)?);
            }
        }
        let mut eager_bytes: HashMap<usize, Bytes> = HashMap::with_capacity(eager_idx.len());
        if !eager_ranges.is_empty() {
            let fetched = self.plist_region.fetch_many(eager_ranges, 64 * 1024)?;
            for (idx, bytes) in eager_idx.into_iter().zip(fetched) {
                eager_bytes.insert(idx, bytes);
            }
        }

        let mut candidates = match &items[0].2 {
            PostingSlot::Single(d) => vec![*d],
            PostingSlot::Pair(d0, d1) => vec![*d0, *d1],
            PostingSlot::DenseAll => {
                let _mem = self.reserve_memory((self.row_count as usize).saturating_mul(4))?;
                (0..self.row_count).collect()
            }
            PostingSlot::Inline { offset, len } => {
                items[0].3.decode_inline(*offset, *len, items[0].1 as usize)?
            }
            PostingSlot::ExternalPlist { .. } => {
                let _mem = self.reserve_memory((items[0].1 as usize).saturating_mul(4))?;
                let _decode = acquire_decode_permit()?;
                decode_posting_v2_all(&eager_bytes[&0], self.row_count)?
            }
        };
        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        for (i, item) in items.iter().enumerate().skip(1) {
            if candidates.is_empty() {
                break;
            }
            let dc = item.1;
            candidates = match &item.2 {
                PostingSlot::DenseAll => candidates,
                PostingSlot::Single(d) => {
                    if candidates.binary_search(d).is_ok() {
                        vec![*d]
                    } else {
                        Vec::new()
                    }
                }
                PostingSlot::Pair(d0, d1) => {
                    let mut next = Vec::with_capacity(2);
                    if candidates.binary_search(d0).is_ok() {
                        next.push(*d0);
                    }
                    if candidates.binary_search(d1).is_ok() {
                        next.push(*d1);
                    }
                    next
                }
                PostingSlot::Inline { offset, len } => {
                    let ids = item.3.decode_inline(*offset, *len, dc as usize)?;
                    intersect_sorted_u32(&candidates, &ids)
                }
                PostingSlot::ExternalPlist { offset, len } => {
                    if let Some(bytes) = eager_bytes.get(&i) {
                        let _decode = acquire_decode_permit()?;
                        intersect_posting_v2_with_sorted(&candidates, bytes, self.row_count)?
                    } else {
                        let range = self.resolve_external_range(*offset, *len)?;
                        self.intersect_external_ranged(range, &candidates)?
                    }
                }
            };
        }
        if let Some(lim) = limit {
            candidates.truncate(lim);
        }
        Ok(candidates)
    }

    /// Bounded-parallel `dict_blocks_v2` SIMD `memmem` substring walk + 0-plist `doc_count`
    /// cost-based bail-out.
    #[cfg(test)]
    pub fn eval_contains_with_bail(
        &self,
        field: &str,
        needle: &[u8],
        case_insensitive: bool,
        max_doc_ratio: f64,
        threads: usize,
    ) -> Result<ContainsEvalOutcome> {
        let Some(fid) = self.field_id(field) else {
            return Ok(ContainsEvalOutcome::Empty);
        };
        let Some(block_range) = self.dict_index.field_block_range(fid) else {
            return Ok(ContainsEvalOutcome::Empty);
        };
        if block_range.is_empty() {
            return Ok(ContainsEvalOutcome::Empty);
        }

        let n_blocks = block_range.len();
        let ranges: Vec<Range<u64>> = block_range
            .clone()
            .map(|bid| {
                let m = &self.dict_index.blocks[bid];
                m.blocks_offset..m.blocks_offset + u64::from(m.comp_len)
            })
            .collect();
        let fetched = self.dict_blocks_region.fetch_many(ranges, 2 * 1024 * 1024)?;

        // Bound threads to avoid OS thread-storms when many files run concurrently.
        let worker_count = if n_blocks < 8 {
            1
        } else if threads > 0 {
            threads.min(n_blocks)
        } else {
            std::thread::available_parallelism()
                .map_or(2, usize::from)
                .min(4)
                .min(n_blocks)
        };

        let needle_lower: Vec<u8> = if case_insensitive {
            needle.iter().map(u8::to_ascii_lowercase).collect()
        } else {
            needle.to_vec()
        };

        let scan_slice = |metas: &[super::DictV2BlockMeta], comp_slice: &[Bytes]| -> Result<Vec<u64>> {
            let mut dec = Decompressor::new()
                .map_err(|e| VixError::Malformed(format!("dict_v2 parallel zstd: {e}")))?;
            let mut scratch = Vec::with_capacity(72 * 1024);
            let mut lowered = Vec::with_capacity(256);
            let finder = memmem::Finder::new(&needle_lower);
            let mut local = Vec::new();
            for (m, comp) in metas.iter().zip(comp_slice.iter()) {
                check_read_cancelled()?;
                let raw = decompress_dict_block(comp, m, &mut dec, &mut scratch)?;
                let first_ord = u64::from(m.first_ordinal);
                scan_dict_block(raw, |local_idx, key| {
                    if key.len() <= 2 {
                        return;
                    }
                    let token = &key[2..];
                    if token == [0x00, 0xFF, 0xFF] || crate::numeric::is_numeric_value_token(token) {
                        return;
                    }
                    let hit = if needle_lower.is_empty() {
                        true
                    } else if case_insensitive {
                        lowered.clear();
                        lowered.extend(token.iter().map(u8::to_ascii_lowercase));
                        finder.find(&lowered).is_some()
                    } else {
                        finder.find(token).is_some()
                    };
                    if hit {
                        local.push(first_ord + u64::from(local_idx));
                    }
                })?;
            }
            Ok(local)
        };

        let mut matched_ords: Vec<u64> = if worker_count <= 1 {
            scan_slice(&self.dict_index.blocks[block_range.clone()], &fetched)?
        } else {
            let per_t = n_blocks.div_ceil(worker_count);
            let mut acc = Vec::new();
            std::thread::scope(|s| -> Result<()> {
                let mut handles = Vec::with_capacity(worker_count);
                for t in 0..worker_count {
                    let lo = t * per_t;
                    if lo >= n_blocks {
                        break;
                    }
                    let hi = (lo + per_t).min(n_blocks);
                    let metas =
                        &self.dict_index.blocks[block_range.start + lo..block_range.start + hi];
                    let comp_slice = &fetched[lo..hi];
                    handles.push(s.spawn(move || scan_slice(metas, comp_slice)));
                }
                for h in handles {
                    let part = h
                        .join()
                        .map_err(|_| VixError::Malformed("dict_v2 parallel scan panic".into()))??;
                    acc.extend(part);
                }
                Ok(())
            })?;
            acc
        };

        if matched_ords.is_empty() {
            return Ok(ContainsEvalOutcome::Empty);
        }
        matched_ords.sort_unstable();

        let doc_counts = self.read_doc_counts(&matched_ords)?;
        let estimated_docs: u64 = doc_counts.iter().copied().sum();
        let max_docs = ((self.row_count as f64) * max_doc_ratio).max(1.0) as u64;
        if estimated_docs > max_docs {
            return Ok(ContainsEvalOutcome::BailedToDataScan {
                matched_terms: matched_ords.len(),
                estimated_docs,
            });
        }

        let bsize = u64::from(self.terms_dir.block_ordinals);
        let blk_ids: Vec<usize> = matched_ords.iter().map(|&o| (o / bsize) as usize).collect();
        let slot_blocks = self.load_slot_blocks(&blk_ids)?;

        let mut all_docs: Vec<u32> = Vec::with_capacity(estimated_docs.min(1_048_576) as usize);
        let mut ext_ranges: Vec<Range<u64>> = Vec::new();
        for ((&ord, &dc), sb) in matched_ords
            .iter()
            .zip(doc_counts.iter())
            .zip(slot_blocks.iter())
        {
            match sb.slot((ord % bsize) as usize)? {
                PostingSlot::Single(d) => all_docs.push(d),
                PostingSlot::Pair(d0, d1) => {
                    all_docs.push(d0);
                    all_docs.push(d1);
                }
                PostingSlot::DenseAll => {
                    return Ok(ContainsEvalOutcome::Matched((0..self.row_count).collect()));
                }
                PostingSlot::Inline { offset, len } => {
                    all_docs.extend(sb.decode_inline(offset, len, dc as usize)?);
                }
                PostingSlot::ExternalPlist { offset, len } => {
                    ext_ranges.push(self.resolve_external_range(offset, len)?);
                }
            }
        }
        if !ext_ranges.is_empty() {
            let fetched = self.plist_region.fetch_many(ext_ranges, 256 * 1024)?;
            let _mem = self.reserve_memory((estimated_docs as usize).saturating_mul(4))?;
            let _decode = acquire_decode_permit()?;
            for bytes in fetched {
                all_docs.extend(decode_posting_v2_all(&bytes, self.row_count)?);
            }
        }
        all_docs.sort_unstable();
        all_docs.dedup();
        Ok(ContainsEvalOutcome::Matched(all_docs))
    }
}

fn intersect_sorted_u32(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

fn union_sorted_u32(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len().saturating_add(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        let v = match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                let x = a[i];
                i += 1;
                x
            }
            std::cmp::Ordering::Greater => {
                let x = b[j];
                j += 1;
                x
            }
            std::cmp::Ordering::Equal => {
                let x = a[i];
                i += 1;
                j += 1;
                x
            }
        };
        if out.last().copied() != Some(v) {
            out.push(v);
        }
    }
    for &x in &a[i..] {
        if out.last().copied() != Some(x) {
            out.push(x);
        }
    }
    for &x in &b[j..] {
        if out.last().copied() != Some(x) {
            out.push(x);
        }
    }
    out
}

fn diff_sorted_u32(present: &[u32], absent: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(present.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < present.len() && j < absent.len() {
        match present[i].cmp(&absent[j]) {
            std::cmp::Ordering::Less => {
                out.push(present[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&present[i..]);
    out
}

pub(crate) fn bitset_to_boolean_buffer(bits: &[u64], n_rows: usize) -> BooleanBuffer {
    let n_bytes = n_rows.div_ceil(8);
    let mut buf = MutableBuffer::with_capacity(n_bytes);
    let full_words = n_bytes / 8;
    for &w in &bits[..full_words] {
        buf.extend_from_slice(&w.to_le_bytes());
    }
    let rem_bytes = n_bytes % 8;
    if rem_bytes > 0 {
        let last = bits[full_words].to_le_bytes();
        buf.extend_from_slice(&last[..rem_bytes]);
    }
    let rem_bits = n_rows & 7;
    if rem_bits != 0
        && let Some(last) = buf.as_slice_mut().last_mut()
    {
        *last &= (1u8 << rem_bits) - 1;
    }
    BooleanBuffer::new(Buffer::from(buf), 0, n_rows)
}

pub(crate) fn boolean_buffer_to_bitset(bm: &BooleanBuffer, n_rows: usize) -> Vec<u64> {
    let n_words = n_rows.div_ceil(64);
    let mut bits = vec![0u64; n_words];
    if bm.offset() == 0 {
        let src = bm.values();
        let effective_rows = bm.len().min(n_rows);
        let n_bytes = effective_rows.div_ceil(8).min(src.len());
        let full_words = n_bytes / 8;
        for w in 0..full_words {
            bits[w] = u64::from_le_bytes(src[w * 8..w * 8 + 8].try_into().unwrap());
        }
        let rem = n_bytes % 8;
        if rem > 0 {
            let mut tail = [0u8; 8];
            tail[..rem].copy_from_slice(&src[full_words * 8..full_words * 8 + rem]);
            bits[full_words] = u64::from_le_bytes(tail);
        }
        if !effective_rows.is_multiple_of(64) && effective_rows > 0 {
            let last_word = (effective_rows - 1) / 64;
            bits[last_word] &= (1u64 << (effective_rows % 64)) - 1;
        }
    } else {
        for idx in bm.set_indices() {
            if idx < n_rows {
                bits[idx >> 6] |= 1u64 << (idx & 63);
            }
        }
    }
    bits
}

fn sparse_to_boolean_buffer(ids: &[u32], n_rows: usize) -> Result<BooleanBuffer> {
    let n_bytes = n_rows.div_ceil(8);
    let mut buf = MutableBuffer::from_len_zeroed(n_bytes);
    let dst = buf.as_slice_mut();
    for &d in ids {
        let idx = d as usize;
        if idx >= n_rows {
            return Err(VixError::Malformed("postings doc id OOB".into()));
        }
        dst[idx >> 3] |= 1u8 << (idx & 7);
    }
    Ok(BooleanBuffer::new(Buffer::from(buf), 0, n_rows))
}

fn complement_to_boolean_buffer(absent: &[u32], n_rows: usize) -> Result<BooleanBuffer> {
    let n_bytes = n_rows.div_ceil(8);
    let mut buf = MutableBuffer::with_capacity(n_bytes);
    buf.resize(n_bytes, 0xFF);
    let dst = buf.as_slice_mut();
    let rem_bits = n_rows & 7;
    if rem_bits != 0
        && let Some(last) = dst.last_mut()
    {
        *last = (1u8 << rem_bits) - 1;
    }
    for &d in absent {
        let idx = d as usize;
        if idx >= n_rows {
            return Err(VixError::Malformed("postings doc id OOB".into()));
        }
        dst[idx >> 3] &= !(1u8 << (idx & 7));
    }
    Ok(BooleanBuffer::new(Buffer::from(buf), 0, n_rows))
}
