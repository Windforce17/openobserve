// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Compressed block term dictionary (`o2-vix-dictblocks-v2` + `o2-vix-dict-v3`).
//!
//! Improvements over `dict_blocks` v1:
//! 1. Every ~64 KiB block is compressed independently with `zstd-1` (~55-65% smaller on
//!    high-cardinality traces/APISIX; still 1-RTT O(1) point lookup via `(offset, comp_len)`).
//! 2. Every block appends a lightweight `u32` restart table every 16 keys so in-block
//!    point lookup binary-searches restarts and scans <= 16 entries instead of linearly
//!    scanning all ~2,000 keys in a 64 KiB block.
//! 3. `dict_v3` stores exact `(blocks_offset: u64, first_ordinal: u32, comp_len: u32, raw_len: u32, flags: u8)`
//!    per block plus per-field `(field_id, first_block, block_end)` spans for O(1) field scoping
//!    and multi-core parallel `dict_blocks` SIMD substring walking.

use std::ops::Range;

use zstd::bulk::{Compressor, Decompressor};

use super::{
    DICT_V2_BLOCK_RESTART_INTERVAL, DICT_V2_BLOCK_TARGET_BYTES, DICT_V3_INDEX_RESTART_INTERVAL,
    VXI_V2_ZSTD_LEVEL,
};
use crate::error::{Result, VixError};

const BLOCK_FLAG_ZSTD: u8 = 1 << 0;
const DICT_V3_MAGIC: &[u8; 4] = b"O2D3";
const MAX_DICT_V3_RAW_BYTES: usize = 256 * 1024 * 1024;

#[inline]
fn write_varint(out: &mut Vec<u8>, mut v: usize) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

#[inline]
fn read_varint(data: &[u8], pos: &mut usize) -> Result<usize> {
    let mut out = 0usize;
    let mut shift = 0u32;
    loop {
        let b = *data
            .get(*pos)
            .ok_or_else(|| VixError::Malformed("dict_v2 varint truncated".into()))?;
        *pos += 1;
        out |= usize::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(out);
        }
        shift += 7;
        if shift > 56 {
            return Err(VixError::Malformed("dict_v2 varint overflow".into()));
        }
    }
}

#[inline]
fn shared_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= n {
        let x = u64::from_le_bytes(a[i..i + 8].try_into().unwrap())
            ^ u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
        if x != 0 {
            return i + (x.trailing_zeros() / 8) as usize;
        }
        i += 8;
    }
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

/// Metadata for one compressed block inside `o2-vix-dictblocks-v2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DictV2BlockMeta {
    pub blocks_offset: u64,
    pub first_ordinal: u32,
    pub comp_len: u32,
    pub raw_len: u32,
    pub flags: u8,
}

/// Per-field block span inside `o2-vix-dictblocks-v2` (sorted by `field_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DictV2FieldSpan {
    pub field_id: u16,
    pub first_block: u32,
    pub block_end: u32,
}

/// Closed per-range dictionary part produced by parallel workers before stitching.
pub struct DictV2Part {
    pub blocks_blob: Vec<u8>,
    pub meta: Vec<DictV2BlockMeta>,
    pub first_keys: Vec<Vec<u8>>,
    pub field_spans: Vec<DictV2FieldSpan>,
    pub term_count: u32,
    pub first_key: Vec<u8>,
    pub last_key: Vec<u8>,
}

/// Streaming builder for `o2-vix-dictblocks-v2` + `o2-vix-dict-v3`.
pub struct DictV2Builder {
    blocks_blob: Vec<u8>,
    meta: Vec<DictV2BlockMeta>,
    first_keys: Vec<Vec<u8>>,
    field_spans: Vec<DictV2FieldSpan>,

    cur_raw: Vec<u8>,
    cur_restarts: Vec<u32>,
    cur_prev: Vec<u8>,
    cur_count: u32,
    cur_first_ordinal: u32,
    cur_first_key: Vec<u8>,
    cur_field_id: Option<u16>,
    next_ordinal: u32,
    first_key: Vec<u8>,
    last_key: Vec<u8>,

    compressor: Compressor<'static>,
}

impl DictV2Builder {
    pub fn new() -> Result<Self> {
        let compressor = Compressor::new(VXI_V2_ZSTD_LEVEL)
            .map_err(|e| VixError::Writer(format!("dict_v2 zstd init: {e}")))?;
        Ok(Self {
            blocks_blob: Vec::new(),
            meta: Vec::new(),
            first_keys: Vec::new(),
            field_spans: Vec::new(),
            cur_raw: Vec::with_capacity(DICT_V2_BLOCK_TARGET_BYTES + 4096),
            cur_restarts: Vec::with_capacity(256),
            cur_prev: Vec::new(),
            cur_count: 0,
            cur_first_ordinal: 0,
            cur_first_key: Vec::new(),
            cur_field_id: None,
            next_ordinal: 0,
            first_key: Vec::new(),
            last_key: Vec::new(),
            compressor,
        })
    }

    /// Push the next strictly ascending composite key `{fid u16 BE}{token}`.
    pub fn push_key(&mut self, key: &[u8]) -> Result<u32> {
        if self.next_ordinal > 0 && key <= self.last_key.as_slice() {
            return Err(VixError::Writer(
                "dict_v2 keys must be strictly ascending".into(),
            ));
        }
        let fid = if key.len() >= 2 {
            Some(u16::from_be_bytes([key[0], key[1]]))
        } else {
            None
        };
        let field_changed = self.cur_count > 0 && fid != self.cur_field_id;
        let size_exceeded = self.cur_count > 0
            && (self.cur_raw.len() >= DICT_V2_BLOCK_TARGET_BYTES
                || self.cur_count >= u32::from(u16::MAX));
        if field_changed || size_exceeded {
            self.flush_block()?;
        }
        let ord = self.next_ordinal;
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| VixError::Writer("dict_v2 term_count > u32::MAX".into()))?;

        if self.cur_count == 0 {
            self.cur_first_ordinal = ord;
            self.cur_first_key.clear();
            self.cur_first_key.extend_from_slice(key);
            self.cur_field_id = fid;
            self.cur_raw.clear();
            self.cur_restarts.clear();
            // Reserve 4-byte block header: [u16 entry_count][u16 restart_interval]
            self.cur_raw.extend_from_slice(&[0u8; 4]);
        }

        let is_restart = (self.cur_count as usize).is_multiple_of(DICT_V2_BLOCK_RESTART_INTERVAL);
        let shared = if is_restart {
            let off = u32::try_from(self.cur_raw.len())
                .map_err(|_| VixError::Writer("dict_v2 single block exceeds 4 GiB".into()))?;
            self.cur_restarts.push(off);
            0usize
        } else {
            shared_prefix_len(&self.cur_prev, key)
        };
        let suffix = &key[shared..];
        write_varint(&mut self.cur_raw, shared);
        write_varint(&mut self.cur_raw, suffix.len());
        self.cur_raw.extend_from_slice(suffix);

        self.cur_prev.clear();
        self.cur_prev.extend_from_slice(key);
        if self.first_key.is_empty() {
            self.first_key.extend_from_slice(key);
        }
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.cur_count += 1;
        Ok(ord)
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.cur_count == 0 {
            return Ok(());
        }
        let block_idx = u32::try_from(self.meta.len())
            .map_err(|_| VixError::Writer("dict_v2 block count exceeds u32::MAX".into()))?;
        self.cur_raw[0..2].copy_from_slice(&(self.cur_count as u16).to_le_bytes());
        self.cur_raw[2..4]
            .copy_from_slice(&(DICT_V2_BLOCK_RESTART_INTERVAL as u16).to_le_bytes());
        for &off in &self.cur_restarts {
            self.cur_raw.extend_from_slice(&off.to_le_bytes());
        }
        self.cur_raw
            .extend_from_slice(&(self.cur_restarts.len() as u32).to_le_bytes());

        let raw_len = u32::try_from(self.cur_raw.len())
            .map_err(|_| VixError::Writer("dict_v2 block raw_len exceeds u32::MAX".into()))?;
        let blocks_offset = self.blocks_blob.len() as u64;
        let compressed = self
            .compressor
            .compress(&self.cur_raw)
            .map_err(|e| VixError::Writer(format!("dict_v2 block zstd: {e}")))?;
        let (flags, comp_len) = if compressed.len() * 100 < self.cur_raw.len() * 92 {
            self.blocks_blob.extend_from_slice(&compressed);
            (
                BLOCK_FLAG_ZSTD,
                u32::try_from(compressed.len())
                    .map_err(|_| VixError::Writer("dict_v2 comp_len exceeds u32::MAX".into()))?,
            )
        } else {
            self.blocks_blob.extend_from_slice(&self.cur_raw);
            (0u8, raw_len)
        };

        self.meta.push(DictV2BlockMeta {
            blocks_offset,
            first_ordinal: self.cur_first_ordinal,
            comp_len,
            raw_len,
            flags,
        });
        self.first_keys.push(self.cur_first_key.clone());

        if let Some(fid) = self.cur_field_id {
            match self.field_spans.last_mut() {
                Some(last) if last.field_id == fid => last.block_end = block_idx + 1,
                _ => self.field_spans.push(DictV2FieldSpan {
                    field_id: fid,
                    first_block: block_idx,
                    block_end: block_idx + 1,
                }),
            }
        }

        self.cur_count = 0;
        self.cur_prev.clear();
        Ok(())
    }

    /// Close into a stitchable [`DictV2Part`] for parallel k-way merge or single-part finish.
    pub fn into_part(mut self) -> Result<DictV2Part> {
        self.flush_block()?;
        Ok(DictV2Part {
            blocks_blob: self.blocks_blob,
            meta: self.meta,
            first_keys: self.first_keys,
            field_spans: self.field_spans,
            term_count: self.next_ordinal,
            first_key: self.first_key,
            last_key: self.last_key,
        })
    }

    /// Finalize into `(dict_blocks_v2_bytes, dict_v3_zstd_bytes, term_count)`.
    pub fn finish(self) -> Result<(Vec<u8>, Vec<u8>, u32)> {
        let part = self.into_part()?;
        stitch_dict_v2_parts(vec![part])
    }
}

/// Stitch one or more strictly ascending [`DictV2Part`]s into `(dict_blocks_v2, dict_v3_zstd, term_count)`.
pub fn stitch_dict_v2_parts(parts: Vec<DictV2Part>) -> Result<(Vec<u8>, Vec<u8>, u32)> {
    let total_blocks_bytes: usize = parts.iter().map(|p| p.blocks_blob.len()).sum();
    let total_meta: usize = parts.iter().map(|p| p.meta.len()).sum();
    let mut blocks_blob = Vec::with_capacity(total_blocks_bytes);
    let mut meta = Vec::with_capacity(total_meta);
    let mut first_keys: Vec<Vec<u8>> = Vec::with_capacity(total_meta);
    let mut field_spans: Vec<DictV2FieldSpan> = Vec::new();
    let mut total_terms = 0u32;
    let mut prev_last: Option<Vec<u8>> = None;

    for part in parts {
        if part.term_count == 0 {
            continue;
        }
        if let Some(prev) = &prev_last
            && part.first_key.as_slice() <= prev.as_slice()
        {
            return Err(VixError::Writer(
                "dict_v2 merge parts out of key order".into(),
            ));
        }
        prev_last = Some(part.last_key);

        let block_base = u32::try_from(meta.len())
            .map_err(|_| VixError::Writer("dict_v2 stitched block count overflow".into()))?;
        let byte_base = blocks_blob.len() as u64;
        let ord_base = total_terms;
        total_terms = total_terms
            .checked_add(part.term_count)
            .ok_or_else(|| VixError::Writer("dict_v2 stitched term_count > u32::MAX".into()))?;

        blocks_blob.extend_from_slice(&part.blocks_blob);
        for mut m in part.meta {
            m.blocks_offset = m
                .blocks_offset
                .checked_add(byte_base)
                .ok_or_else(|| VixError::Writer("dict_v2 blocks_offset overflow".into()))?;
            m.first_ordinal = m
                .first_ordinal
                .checked_add(ord_base)
                .ok_or_else(|| VixError::Writer("dict_v2 first_ordinal overflow".into()))?;
            meta.push(m);
        }
        first_keys.extend(part.first_keys);
        for sp in part.field_spans {
            let rebased = DictV2FieldSpan {
                field_id: sp.field_id,
                first_block: sp.first_block + block_base,
                block_end: sp.block_end + block_base,
            };
            match field_spans.last_mut() {
                Some(last) if last.field_id == rebased.field_id => {
                    last.block_end = rebased.block_end;
                }
                _ => field_spans.push(rebased),
            }
        }
    }

    if total_terms == 0 {
        return Ok((Vec::new(), Vec::new(), 0));
    }

    let mut idx_raw = Vec::with_capacity(64 + meta.len() * 32);
    idx_raw.extend_from_slice(DICT_V3_MAGIC);
    idx_raw.extend_from_slice(&(meta.len() as u32).to_le_bytes());
    idx_raw.extend_from_slice(&(field_spans.len() as u32).to_le_bytes());
    for m in &meta {
        idx_raw.extend_from_slice(&m.blocks_offset.to_le_bytes());
        idx_raw.extend_from_slice(&m.first_ordinal.to_le_bytes());
        idx_raw.extend_from_slice(&m.comp_len.to_le_bytes());
        idx_raw.extend_from_slice(&m.raw_len.to_le_bytes());
        idx_raw.push(m.flags);
    }
    for sp in &field_spans {
        idx_raw.extend_from_slice(&sp.field_id.to_le_bytes());
        idx_raw.extend_from_slice(&sp.first_block.to_le_bytes());
        idx_raw.extend_from_slice(&sp.block_end.to_le_bytes());
    }

    let region_start = idx_raw.len();
    let mut restarts: Vec<u32> = Vec::with_capacity(first_keys.len() / 16 + 1);
    let mut prev: &[u8] = &[];
    for (i, fk) in first_keys.iter().enumerate() {
        let shared = if i.is_multiple_of(DICT_V3_INDEX_RESTART_INTERVAL) {
            let off = u32::try_from(idx_raw.len() - region_start)
                .map_err(|_| VixError::Writer("dict_v3 first_keys region > 4 GiB".into()))?;
            restarts.push(off);
            0usize
        } else {
            shared_prefix_len(prev, fk)
        };
        write_varint(&mut idx_raw, shared);
        write_varint(&mut idx_raw, fk.len() - shared);
        idx_raw.extend_from_slice(&fk[shared..]);
        prev = fk;
    }
    let region_len = u32::try_from(idx_raw.len() - region_start)
        .map_err(|_| VixError::Writer("dict_v3 region_len > u32::MAX".into()))?;
    for &r in &restarts {
        idx_raw.extend_from_slice(&r.to_le_bytes());
    }
    idx_raw.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    idx_raw.extend_from_slice(&region_len.to_le_bytes());

    let idx_zstd = zstd::bulk::compress(&idx_raw, VXI_V2_ZSTD_LEVEL)
        .map_err(|e| VixError::Writer(format!("dict_v3 zstd: {e}")))?;
    Ok((blocks_blob, idx_zstd, total_terms))
}

/// Parsed resident predecessor index (`o2-vix-dict-v3`).
#[derive(Debug, Clone)]
pub struct DictV2Index {
    pub blocks: Vec<DictV2BlockMeta>,
    pub field_spans: Vec<DictV2FieldSpan>,
    /// Uncompressed first-key region bytes + restart offsets for O(log B) predecessor lookup.
    first_keys_region: Vec<u8>,
    restarts: Vec<u32>,
}

impl DictV2Index {
    pub fn empty() -> Self {
        Self {
            blocks: Vec::new(),
            field_spans: Vec::new(),
            first_keys_region: Vec::new(),
            restarts: Vec::new(),
        }
    }

    pub fn memory_size(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<DictV2BlockMeta>()
            + self.field_spans.capacity() * std::mem::size_of::<DictV2FieldSpan>()
            + self.first_keys_region.capacity()
            + self.restarts.capacity() * std::mem::size_of::<u32>()
    }

    pub fn parse_zstd(compressed: &[u8]) -> Result<Self> {
        let decoded_len = zstd::zstd_safe::get_frame_content_size(compressed)
            .map_err(|e| VixError::Malformed(format!("dict_v3 zstd header: {e}")))?
            .ok_or_else(|| VixError::Malformed("dict_v3 zstd lacks content size".into()))?;
        let decoded_len = usize::try_from(decoded_len)
            .ok()
            .filter(|&n| n <= MAX_DICT_V3_RAW_BYTES)
            .ok_or_else(|| {
                VixError::Malformed(format!("dict_v3 decoded_len {decoded_len} exceeds cap"))
            })?;
        let _raw_mem = crate::source::current_reader_memory_if_present()
            .map(|mem| mem.reserve(decoded_len))
            .transpose()?;
        let raw = zstd::bulk::decompress(compressed, decoded_len)
            .map_err(|e| VixError::Malformed(format!("dict_v3 zstd decode: {e}")))?;
        Self::parse_raw(&raw)
    }

    pub fn parse_raw(raw: &[u8]) -> Result<Self> {
        if raw.len() < 12 || &raw[0..4] != DICT_V3_MAGIC {
            return Err(VixError::Malformed("invalid dict_v3 magic".into()));
        }
        let block_count = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
        let span_count = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
        let mut pos = 12usize;
        let meta_bytes = block_count
            .checked_mul(21)
            .ok_or_else(|| VixError::Malformed("dict_v3 block_count overflow".into()))?;
        let meta_end = pos
            .checked_add(meta_bytes)
            .ok_or_else(|| VixError::Malformed("dict_v3 meta_end overflow".into()))?;
        if raw.len() < meta_end {
            return Err(VixError::Malformed("dict_v3 meta truncated".into()));
        }
        let mut blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            let blocks_offset = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            let first_ordinal = u32::from_le_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
            let comp_len = u32::from_le_bytes(raw[pos + 12..pos + 16].try_into().unwrap());
            let raw_len = u32::from_le_bytes(raw[pos + 16..pos + 20].try_into().unwrap());
            let flags = raw[pos + 20];
            pos += 21;
            blocks.push(DictV2BlockMeta {
                blocks_offset,
                first_ordinal,
                comp_len,
                raw_len,
                flags,
            });
        }
        let spans_bytes = span_count
            .checked_mul(10)
            .ok_or_else(|| VixError::Malformed("dict_v3 span_count overflow".into()))?;
        let spans_end = pos
            .checked_add(spans_bytes)
            .and_then(|e| e.checked_add(8))
            .ok_or_else(|| VixError::Malformed("dict_v3 spans_end overflow".into()))?;
        if raw.len() < spans_end {
            return Err(VixError::Malformed("dict_v3 spans truncated".into()));
        }
        let mut field_spans = Vec::with_capacity(span_count);
        for _ in 0..span_count {
            let field_id = u16::from_le_bytes(raw[pos..pos + 2].try_into().unwrap());
            let first_block = u32::from_le_bytes(raw[pos + 2..pos + 6].try_into().unwrap());
            let block_end = u32::from_le_bytes(raw[pos + 6..pos + 10].try_into().unwrap());
            pos += 10;
            if first_block > block_end || (block_end as usize) > block_count {
                return Err(VixError::Malformed("dict_v3 field span OOB".into()));
            }
            field_spans.push(DictV2FieldSpan {
                field_id,
                first_block,
                block_end,
            });
        }
        let region_len = u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()) as usize;
        let restart_count =
            u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap()) as usize;
        let region_end = pos
            .checked_add(region_len)
            .ok_or_else(|| VixError::Malformed("dict_v3 region_end overflow".into()))?;
        let restarts_bytes = restart_count
            .checked_mul(4)
            .ok_or_else(|| VixError::Malformed("dict_v3 restart_count overflow".into()))?;
        let restarts_end = region_end
            .checked_add(restarts_bytes)
            .and_then(|e| e.checked_add(8))
            .ok_or_else(|| VixError::Malformed("dict_v3 restarts_end overflow".into()))?;
        if restarts_end != raw.len() {
            return Err(VixError::Malformed("dict_v3 layout length mismatch".into()));
        }
        let first_keys_region = raw[pos..region_end].to_vec();
        let mut restarts = Vec::with_capacity(restart_count);
        for i in 0..restart_count {
            let off = region_end + i * 4;
            let r = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap());
            if (r as usize) >= first_keys_region.len() && !first_keys_region.is_empty() {
                return Err(VixError::Malformed("dict_v3 restart offset OOB".into()));
            }
            restarts.push(r);
        }
        Ok(Self {
            blocks,
            field_spans,
            first_keys_region,
            restarts,
        })
    }

    pub fn field_block_range(&self, field_id: u16) -> Option<Range<usize>> {
        let idx = self
            .field_spans
            .binary_search_by_key(&field_id, |s| s.field_id)
            .ok()?;
        let sp = self.field_spans[idx];
        Some(sp.first_block as usize..sp.block_end as usize)
    }

    /// Total compressed `dict_blocks_v2` bytes owned by `field_id` (0 if absent).
    pub fn field_compressed_bytes(&self, field_id: u16) -> u64 {
        let Some(range) = self.field_block_range(field_id) else {
            return 0;
        };
        self.blocks[range]
            .iter()
            .map(|m| u64::from(m.comp_len))
            .sum()
    }

    /// Number of terms in block `b`, given the file's total `term_count`.
    pub fn block_key_count(&self, b: usize, term_count: u64) -> u64 {
        let start = u64::from(self.blocks[b].first_ordinal);
        let end = self
            .blocks
            .get(b + 1)
            .map_or(term_count, |next| u64::from(next.first_ordinal));
        end.saturating_sub(start)
    }

    fn restart_key(&self, restart_idx: usize) -> Result<&[u8]> {
        let mut pos = *self
            .restarts
            .get(restart_idx)
            .ok_or_else(|| VixError::Malformed("dict_v3 restart idx OOB".into()))?
            as usize;
        let shared = read_varint(&self.first_keys_region, &mut pos)?;
        if shared != 0 {
            return Err(VixError::Malformed(
                "dict_v3 restart entry has non-zero shared prefix".into(),
            ));
        }
        let len = read_varint(&self.first_keys_region, &mut pos)?;
        let end = pos
            .checked_add(len)
            .ok_or_else(|| VixError::Malformed("dict_v3 restart key len overflow".into()))?;
        self.first_keys_region
            .get(pos..end)
            .ok_or_else(|| VixError::Malformed("dict_v3 restart key truncated".into()))
    }

    /// Decode the first key of block `b`.
    pub fn block_first_key(&self, b: usize) -> Result<Vec<u8>> {
        if b >= self.blocks.len() {
            return Err(VixError::Malformed("dict_v3 block index OOB".into()));
        }
        let r_idx = b / DICT_V3_INDEX_RESTART_INTERVAL;
        let block_lo = r_idx * DICT_V3_INDEX_RESTART_INTERVAL;
        let mut pos = *self
            .restarts
            .get(r_idx)
            .ok_or_else(|| VixError::Malformed("dict_v3 restart idx OOB".into()))?
            as usize;
        let mut cur = Vec::with_capacity(64);
        for idx in block_lo..=b {
            let shared = read_varint(&self.first_keys_region, &mut pos)?;
            let suffix_len = read_varint(&self.first_keys_region, &mut pos)?;
            if shared > cur.len() {
                return Err(VixError::Malformed(
                    "dict_v3 shared prefix exceeds previous key".into(),
                ));
            }
            cur.truncate(shared);
            let end = pos
                .checked_add(suffix_len)
                .ok_or_else(|| VixError::Malformed("dict_v3 suffix len overflow".into()))?;
            let suf = self
                .first_keys_region
                .get(pos..end)
                .ok_or_else(|| VixError::Malformed("dict_v3 key truncated".into()))?;
            cur.extend_from_slice(suf);
            pos = end;
            if idx == b {
                return Ok(cur);
            }
        }
        Ok(cur)
    }

    /// Return whether block `b`'s first key is `<= bound` (`inclusive`) or `< bound` (`!inclusive`).
    pub fn block_starts_before(&self, b: usize, bound: &[u8], inclusive: bool) -> Result<bool> {
        let fk = self.block_first_key(b)?;
        Ok(if inclusive {
            fk.as_slice() <= bound
        } else {
            fk.as_slice() < bound
        })
    }

    /// Stream `(block_idx, first_key)` across all blocks (used by compaction `partition_bounds`).
    pub fn walk_first_keys(&self, mut on_key: impl FnMut(usize, &[u8]) -> bool) -> Result<()> {
        let mut pos = 0usize;
        let mut cur = Vec::with_capacity(64);
        for b in 0..self.blocks.len() {
            let shared = read_varint(&self.first_keys_region, &mut pos)?;
            let suffix_len = read_varint(&self.first_keys_region, &mut pos)?;
            if shared > cur.len() {
                return Err(VixError::Malformed(
                    "dict_v3 walk shared prefix exceeds previous key".into(),
                ));
            }
            cur.truncate(shared);
            let end = pos
                .checked_add(suffix_len)
                .ok_or_else(|| VixError::Malformed("dict_v3 walk suffix overflow".into()))?;
            let suf = self
                .first_keys_region
                .get(pos..end)
                .ok_or_else(|| VixError::Malformed("dict_v3 walk key truncated".into()))?;
            cur.extend_from_slice(suf);
            pos = end;
            if !on_key(b, &cur) {
                break;
            }
        }
        Ok(())
    }

    /// Find the block index `b` whose `first_key <= target < next_first_key` (or `None` if
    /// `target < first_key[0]`). Runs in O(log(B/16) + 16).
    pub fn find_block(&self, target: &[u8]) -> Result<Option<usize>> {
        if self.blocks.is_empty() || self.restarts.is_empty() {
            return Ok(None);
        }
        let mut lo = 0usize;
        let mut hi = self.restarts.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let k = self.restart_key(mid)?;
            if k <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            return Ok(None);
        }
        let r_idx = lo - 1;
        let block_lo = r_idx * DICT_V3_INDEX_RESTART_INTERVAL;
        let block_hi = (block_lo + DICT_V3_INDEX_RESTART_INTERVAL).min(self.blocks.len());
        let mut pos = self.restarts[r_idx] as usize;
        let mut cur = Vec::with_capacity(64);
        let mut best = block_lo;
        for b in block_lo..block_hi {
            let shared = read_varint(&self.first_keys_region, &mut pos)?;
            let suffix_len = read_varint(&self.first_keys_region, &mut pos)?;
            if shared > cur.len() {
                return Err(VixError::Malformed(
                    "dict_v3 find_block shared prefix exceeds previous key".into(),
                ));
            }
            cur.truncate(shared);
            let end = pos
                .checked_add(suffix_len)
                .ok_or_else(|| VixError::Malformed("dict_v3 suffix len overflow".into()))?;
            let suf = self
                .first_keys_region
                .get(pos..end)
                .ok_or_else(|| VixError::Malformed("dict_v3 key truncated".into()))?;
            cur.extend_from_slice(suf);
            pos = end;
            if cur.as_slice() <= target {
                best = b;
            } else {
                break;
            }
        }
        Ok(Some(best))
    }
}

/// Decompress one `dict_blocks_v2` block into `scratch`.
pub fn decompress_dict_block<'a>(
    compressed: &'a [u8],
    meta: &DictV2BlockMeta,
    dec: &mut Decompressor<'_>,
    scratch: &'a mut Vec<u8>,
) -> Result<&'a [u8]> {
    if meta.flags & BLOCK_FLAG_ZSTD == 0 {
        return Ok(compressed);
    }
    let cap = meta.raw_len as usize;
    if cap > 16 * 1024 * 1024 {
        return Err(VixError::Malformed(format!(
            "dict_v2 block raw_len {cap} exceeds 16 MiB cap"
        )));
    }
    scratch.clear();
    if scratch.capacity() < cap {
        scratch.reserve(cap);
    }
    dec.decompress_to_buffer(compressed, scratch)
        .map_err(|e| VixError::Malformed(format!("dict_v2 block zstd: {e}")))?;
    Ok(scratch.as_slice())
}

/// Binary-search in-block restarts then scan <= 16 entries to find `target` inside a
/// decompressed `dict_blocks_v2` block. Returns the local entry index (`0..entry_count`).
pub fn lookup_in_dict_block(raw: &[u8], target: &[u8]) -> Result<Option<u32>> {
    if raw.len() < 8 {
        return Err(VixError::Malformed("dict_v2 block too small".into()));
    }
    let entry_count = u16::from_le_bytes([raw[0], raw[1]]) as usize;
    let restart_interval = u16::from_le_bytes([raw[2], raw[3]]) as usize;
    if entry_count == 0 || restart_interval == 0 {
        return Ok(None);
    }
    let restart_count = u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()) as usize;
    let restarts_bytes = restart_count
        .checked_mul(4)
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| VixError::Malformed("dict_v2 restart count overflow".into()))?;
    let restarts_start = raw
        .len()
        .checked_sub(restarts_bytes)
        .ok_or_else(|| VixError::Malformed("dict_v2 restart table OOB".into()))?;
    if restarts_start < 4 {
        return Err(VixError::Malformed("dict_v2 restart table overlaps header".into()));
    }
    let restart_off = |idx: usize| -> Result<usize> {
        let p = restarts_start + idx * 4;
        let off = u32::from_le_bytes(raw[p..p + 4].try_into().unwrap()) as usize;
        if off < 4 || off >= restarts_start {
            return Err(VixError::Malformed("dict_v2 restart offset OOB".into()));
        }
        Ok(off)
    };
    let restart_key = |idx: usize| -> Result<&[u8]> {
        let mut p = restart_off(idx)?;
        let shared = read_varint(raw, &mut p)?;
        if shared != 0 {
            return Err(VixError::Malformed(
                "dict_v2 restart entry has non-zero shared prefix".into(),
            ));
        }
        let len = read_varint(raw, &mut p)?;
        let end = p
            .checked_add(len)
            .ok_or_else(|| VixError::Malformed("dict_v2 restart len overflow".into()))?;
        if end > restarts_start {
            return Err(VixError::Malformed("dict_v2 restart entry truncated".into()));
        }
        Ok(&raw[p..end])
    };

    let mut lo = 0usize;
    let mut hi = restart_count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let k = restart_key(mid)?;
        match k.cmp(target) {
            std::cmp::Ordering::Equal => return Ok(Some((mid * restart_interval) as u32)),
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
        }
    }
    if lo == 0 {
        return Ok(None);
    }
    let r = lo - 1;
    let entry_lo = r * restart_interval;
    let entry_hi = (entry_lo + restart_interval).min(entry_count);
    let mut pos = restart_off(r)?;
    let mut key_buf = Vec::with_capacity(64);
    for idx in entry_lo..entry_hi {
        let shared = read_varint(raw, &mut pos)?;
        let suffix_len = read_varint(raw, &mut pos)?;
        if shared > key_buf.len() {
            return Err(VixError::Malformed(
                "dict_v2 shared prefix exceeds previous key".into(),
            ));
        }
        key_buf.truncate(shared);
        let end = pos
            .checked_add(suffix_len)
            .ok_or_else(|| VixError::Malformed("dict_v2 entry len overflow".into()))?;
        if end > restarts_start {
            return Err(VixError::Malformed("dict_v2 entry truncated".into()));
        }
        key_buf.extend_from_slice(&raw[pos..end]);
        pos = end;
        match key_buf.as_slice().cmp(target) {
            std::cmp::Ordering::Equal => return Ok(Some(idx as u32)),
            std::cmp::Ordering::Greater => return Ok(None),
            std::cmp::Ordering::Less => {}
        }
    }
    Ok(None)
}

/// Scan every entry in one decompressed `dict_blocks_v2` block, invoking `on_entry(local_idx, key)`.
/// Stops early if `on_entry` returns `false`.
pub fn scan_dict_block_while(
    raw: &[u8],
    mut on_entry: impl FnMut(u32, &[u8]) -> bool,
) -> Result<()> {
    if raw.len() < 8 {
        return Err(VixError::Malformed("dict_v2 block too small".into()));
    }
    let entry_count = u16::from_le_bytes([raw[0], raw[1]]) as usize;
    let restart_count = u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()) as usize;
    let restarts_bytes = restart_count
        .checked_mul(4)
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| VixError::Malformed("dict_v2 restart count overflow".into()))?;
    let data_end = raw
        .len()
        .checked_sub(restarts_bytes)
        .ok_or_else(|| VixError::Malformed("dict_v2 restart table OOB".into()))?;
    let mut pos = 4usize;
    let mut key_buf = Vec::with_capacity(128);
    for idx in 0..entry_count {
        let shared = read_varint(raw, &mut pos)?;
        let suffix_len = read_varint(raw, &mut pos)?;
        if shared > key_buf.len() {
            return Err(VixError::Malformed(
                "dict_v2 scan shared prefix exceeds previous key".into(),
            ));
        }
        key_buf.truncate(shared);
        let end = pos
            .checked_add(suffix_len)
            .ok_or_else(|| VixError::Malformed("dict_v2 scan len overflow".into()))?;
        if end > data_end {
            return Err(VixError::Malformed("dict_v2 scan entry truncated".into()));
        }
        key_buf.extend_from_slice(&raw[pos..end]);
        pos = end;
        if !on_entry(idx as u32, &key_buf) {
            break;
        }
    }
    Ok(())
}

/// Scan every entry in one decompressed `dict_blocks_v2` block, invoking `on_entry(local_idx, key)`.
pub fn scan_dict_block(raw: &[u8], mut on_entry: impl FnMut(u32, &[u8])) -> Result<()> {
    scan_dict_block_while(raw, |idx, key| {
        on_entry(idx, key);
        true
    })
}
