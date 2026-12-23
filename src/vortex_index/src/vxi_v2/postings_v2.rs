// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Adaptive postings codecs (`o2-vix-plist-v2`) with 4,096-doc skip tables,
//! high-frequency complement encoding, O(1)-probe 64k chunked bitsets, and
//! 1-byte `DenseAll`.
//!
//! Every external posting blob starts with a 1-byte `codec_tag`:
//! - `0` (`BitPack4xSkip`): `[u8 0][u32 doc_count][u32 skip_count][skip_entries: (u32 last_doc_id,
//!   u32 byte_offset) * skip_count]` followed by `BitPacker4x` 128-doc delta blocks and LEB128 VInt
//!   tail deltas. Skip entry `k` marks the end of block `(k + 1) * 32 - 1` (doc index `(k + 1) *
//!   4096 - 1`): `last_doc_id` is that doc id, and `byte_offset` is the byte offset of block `(k +
//!   1) * 32` relative to `blocks_start`. Jumping to skip span `k > 0` sets `(pos = blocks_start +
//!   skip[k-1].byte_offset, prev = skip[k-1].last_doc_id, idx = k * 4096)` and decodes at most 32
//!   blocks (4,096 docs) to locate any target.
//! - `1` (`ComplementBitPack4xSkip`): Used when `doc_count > row_count / 2` and complement is
//!   smaller than `ChunkedBitset`. Layout is identical to `0` (`doc_count` stores the COMPLEMENT
//!   count `row_count - matched`), storing the absent doc ids `(0..row_count) \ doc_ids`.
//! - `2` (`ChunkedBitset`): `[u8 2][u32 row_count][u32 num_chunks][chunk_tags: u8 * num_chunks][raw
//!   8KiB bitset payloads]` where each 65,536-row chunk has tag `0 = empty`, `1 = all-ones`, `2 =
//!   raw bitset` (size `ceil(chunk_rows / 8)` bytes, up to 8,192 bytes). Provides O(1) single-bit
//!   probe with zero decompression and SIMD-friendly 64-bit word intersection.
//! - `3` (`DenseAll`): `[u8 3]` — every doc in `0..row_count` matches (1 byte).

use std::ops::Range;

use arrow::buffer::BooleanBuffer;
use bitpacking::{BitPacker, BitPacker4x};

use super::{PLIST_V2_SKIP_BLOCKS, PLIST_V2_SKIP_DOCS};
use crate::error::{Result, VixError};

pub const POSTING_CODEC_BITPACK_SKIP: u8 = 0;
pub const POSTING_CODEC_COMPLEMENT_BITPACK_SKIP: u8 = 1;
pub const POSTING_CODEC_CHUNKED_BITSET: u8 = 2;
pub const POSTING_CODEC_DENSE_ALL: u8 = 3;

const BLOCK_LEN: usize = BitPacker4x::BLOCK_LEN;
pub const BITSET_CHUNK_ROWS: usize = 65_536;
const BITSET_CHUNK_WORDS: usize = BITSET_CHUNK_ROWS / 64;

/// One 4,096-doc skip boundary inside a `BitPack4xSkip` / `ComplementBitPack4xSkip` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkipEntry {
    pub last_doc_id: u32,
    pub byte_offset: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BitsetChunkTag {
    Empty = 0,
    All = 1,
    Raw = 2,
}

impl BitsetChunkTag {
    #[inline]
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Empty),
            1 => Ok(Self::All),
            2 => Ok(Self::Raw),
            other => Err(VixError::Malformed(format!(
                "invalid plist_v2 bitset chunk tag {other}"
            ))),
        }
    }
}

/// Parsed lightweight header of a `plist_v2` posting (allows ranged skip-span fetching).
#[derive(Debug, Clone)]
pub enum PostingV2Header {
    DenseAll,
    BitPackSkip {
        complement: bool,
        list_count: u32,
        blocks_start: usize,
        skips: Vec<SkipEntry>,
    },
    ChunkedBitset {
        row_count: u32,
        chunk_tags: Vec<BitsetChunkTag>,
        /// Byte offset relative to posting start for each `Raw` chunk (0 for `Empty`/`All`).
        chunk_offsets: Vec<usize>,
        /// Exact total byte length of the full posting payload implied by the header.
        total_bytes: usize,
    },
}

#[inline]
fn write_vint(out: &mut Vec<u8>, mut v: u32) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

#[inline]
fn read_vint(data: &[u8], pos: &mut usize) -> Result<u32> {
    let mut out = 0u32;
    let mut shift = 0u32;
    loop {
        let b = *data
            .get(*pos)
            .ok_or_else(|| VixError::Malformed("plist_v2 vint truncated".into()))?;
        *pos += 1;
        out |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(out);
        }
        shift += 7;
        if shift > 31 {
            return Err(VixError::Malformed("plist_v2 vint overflow".into()));
        }
    }
}

#[inline]
fn span_slice<'a>(
    data: &'a [u8],
    blocks_start: usize,
    skips: &[SkipEntry],
    span: usize,
) -> Result<&'a [u8]> {
    let lo = if span == 0 {
        blocks_start
    } else {
        let entry = skips
            .get(span - 1)
            .ok_or_else(|| VixError::Malformed("plist_v2 skip index OOB".into()))?;
        blocks_start
            .checked_add(entry.byte_offset as usize)
            .ok_or_else(|| VixError::Malformed("plist_v2 span start overflow".into()))?
    };
    let hi = if span < skips.len() {
        blocks_start
            .checked_add(skips[span].byte_offset as usize)
            .ok_or_else(|| VixError::Malformed("plist_v2 span end overflow".into()))?
    } else {
        data.len()
    };
    if lo > hi || hi > data.len() {
        return Err(VixError::Malformed(format!(
            "plist_v2 span {span} range {lo}..{hi} out of bounds (len={})",
            data.len()
        )));
    }
    Ok(&data[lo..hi])
}

/// Encode inline small postings (3..=16 strictly ascending `u32` doc_ids) using compact LEB128
/// deltas.
pub fn encode_inline_deltas(doc_ids: &[u32], out: &mut Vec<u8>) {
    let mut prev = 0u32;
    for &id in doc_ids {
        write_vint(out, id.wrapping_sub(prev));
        prev = id;
    }
}

/// Decode `count` inline LEB128 delta-encoded doc_ids.
pub fn decode_inline_deltas(data: &[u8], count: usize) -> Result<Vec<u32>> {
    let mut out = Vec::with_capacity(count);
    let mut pos = 0usize;
    let mut prev = 0u32;
    for _ in 0..count {
        let delta = read_vint(data, &mut pos)?;
        prev = prev
            .checked_add(delta)
            .ok_or_else(|| VixError::Malformed("inline delta overflow".into()))?;
        out.push(prev);
    }
    Ok(out)
}

fn encode_bitpack_skip_raw(doc_ids: &[u32], codec_tag: u8) -> Result<Vec<u8>> {
    let packer = BitPacker4x::new();
    let full_blocks = doc_ids.len() / BLOCK_LEN;
    let mut blocks_buf = Vec::with_capacity(doc_ids.len() * 2 + 16);
    let mut skips: Vec<SkipEntry> = Vec::with_capacity(full_blocks / PLIST_V2_SKIP_BLOCKS);
    let mut deltas = [0u32; BLOCK_LEN];
    let mut prev = 0u32;

    for (blk_idx, chunk) in doc_ids[..full_blocks * BLOCK_LEN]
        .chunks_exact(BLOCK_LEN)
        .enumerate()
    {
        for (d, &id) in deltas.iter_mut().zip(chunk) {
            *d = id
                .checked_sub(prev)
                .ok_or_else(|| VixError::Malformed("plist_v2 doc_ids not ascending".into()))?;
            prev = id;
        }
        let num_bits = packer.num_bits(&deltas);
        blocks_buf.push(num_bits);
        if num_bits > 0 {
            let packed_len = num_bits as usize * BLOCK_LEN / 8;
            let start = blocks_buf.len();
            blocks_buf.resize(start + packed_len, 0);
            packer.compress(&deltas, &mut blocks_buf[start..], num_bits);
        }
        if (blk_idx + 1).is_multiple_of(PLIST_V2_SKIP_BLOCKS)
            && (blk_idx + 1) * BLOCK_LEN < doc_ids.len()
        {
            let byte_offset = u32::try_from(blocks_buf.len())
                .map_err(|_| VixError::Writer("plist_v2 single posting > 4 GiB".into()))?;
            skips.push(SkipEntry {
                last_doc_id: prev,
                byte_offset,
            });
        }
    }
    for &id in &doc_ids[full_blocks * BLOCK_LEN..] {
        let delta = id
            .checked_sub(prev)
            .ok_or_else(|| VixError::Malformed("plist_v2 tail doc_ids not ascending".into()))?;
        prev = id;
        write_vint(&mut blocks_buf, delta);
    }

    let mut out = Vec::with_capacity(9 + skips.len() * 8 + blocks_buf.len());
    out.push(codec_tag);
    out.extend_from_slice(&(doc_ids.len() as u32).to_le_bytes());
    out.extend_from_slice(&(skips.len() as u32).to_le_bytes());
    for s in &skips {
        out.extend_from_slice(&s.last_doc_id.to_le_bytes());
        out.extend_from_slice(&s.byte_offset.to_le_bytes());
    }
    out.extend_from_slice(&blocks_buf);
    Ok(out)
}

fn encode_chunked_bitset(doc_ids: &[u32], row_count: u32) -> Vec<u8> {
    let total = row_count as usize;
    let num_chunks = total.div_ceil(BITSET_CHUNK_ROWS);
    let mut tags = vec![0u8; num_chunks];
    let mut payloads: Vec<Vec<u8>> = Vec::new();

    let mut i = 0usize;
    for (c, tag_slot) in tags.iter_mut().enumerate() {
        let chunk_lo = (c * BITSET_CHUNK_ROWS) as u32;
        let chunk_rows = BITSET_CHUNK_ROWS.min(total - c * BITSET_CHUNK_ROWS);
        let chunk_hi = chunk_lo + chunk_rows as u32;
        let start_i = i;
        while i < doc_ids.len() && doc_ids[i] < chunk_hi {
            i += 1;
        }
        let cnt = i - start_i;
        if cnt == 0 {
            *tag_slot = 0;
        } else if cnt == chunk_rows {
            *tag_slot = 1;
        } else {
            *tag_slot = 2;
            let mut bits = vec![0u8; chunk_rows.div_ceil(8)];
            for &id in &doc_ids[start_i..i] {
                let local = (id - chunk_lo) as usize;
                bits[local >> 3] |= 1u8 << (local & 7);
            }
            payloads.push(bits);
        }
    }

    let payload_bytes: usize = payloads.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(9 + num_chunks + payload_bytes);
    out.push(POSTING_CODEC_CHUNKED_BITSET);
    out.extend_from_slice(&row_count.to_le_bytes());
    out.extend_from_slice(&(num_chunks as u32).to_le_bytes());
    out.extend_from_slice(&tags);
    for p in payloads {
        out.extend_from_slice(&p);
    }
    out
}

/// Adaptively encode a strictly ascending, duplicate-free posting list into the smallest & fastest
/// `o2-vix-plist-v2` representation for the file's `row_count`.
pub fn encode_posting_v2(doc_ids: &[u32], row_count: u32) -> Result<Vec<u8>> {
    let n = doc_ids.len();
    if let Some(&first) = doc_ids.first() {
        if first >= row_count {
            return Err(VixError::Writer(format!(
                "plist_v2 doc_id {first} >= row_count {row_count}"
            )));
        }
        let mut prev = first;
        for &id in &doc_ids[1..] {
            if id <= prev || id >= row_count {
                return Err(VixError::Writer(format!(
                    "plist_v2 doc_ids not strictly ascending in 0..{row_count}: prev={prev}, id={id}"
                )));
            }
            prev = id;
        }
    }
    if row_count > 0 && n == row_count as usize {
        return Ok(vec![POSTING_CODEC_DENSE_ALL]);
    }
    let total = row_count as usize;
    let use_complement = total > 0 && n * 2 > total;

    let mut best = if use_complement {
        let mut comp = Vec::with_capacity(total - n);
        let mut idx = 0usize;
        for id in 0..row_count {
            if idx < n && doc_ids[idx] == id {
                idx += 1;
            } else {
                comp.push(id);
            }
        }
        encode_bitpack_skip_raw(&comp, POSTING_CODEC_COMPLEMENT_BITPACK_SKIP)?
    } else {
        encode_bitpack_skip_raw(doc_ids, POSTING_CODEC_BITPACK_SKIP)?
    };

    if total >= 1024 && n * 10 >= total && (total - n) * 10 >= total {
        let bitset = encode_chunked_bitset(doc_ids, row_count);
        if bitset.len() * 100 <= best.len() * 110 {
            best = bitset;
        }
    }
    Ok(best)
}

/// Inspect the exact byte length of the header of a `plist_v2` payload from its first >= 9 bytes
/// (or >= 1 byte for `DenseAll`). Returns `Ok(header_len)`.
pub fn posting_v2_header_len(prefix: &[u8]) -> Result<usize> {
    let tag = *prefix
        .first()
        .ok_or_else(|| VixError::Malformed("empty plist_v2 blob".into()))?;
    match tag {
        POSTING_CODEC_DENSE_ALL => Ok(1),
        POSTING_CODEC_BITPACK_SKIP | POSTING_CODEC_COMPLEMENT_BITPACK_SKIP => {
            if prefix.len() < 9 {
                return Err(VixError::Malformed(
                    "plist_v2 bitpack header truncated".into(),
                ));
            }
            let skip_count = u32::from_le_bytes(prefix[5..9].try_into().unwrap()) as usize;
            skip_count
                .checked_mul(8)
                .and_then(|n| n.checked_add(9))
                .ok_or_else(|| VixError::Malformed("plist_v2 skip_count overflow".into()))
        }
        POSTING_CODEC_CHUNKED_BITSET => {
            if prefix.len() < 9 {
                return Err(VixError::Malformed(
                    "plist_v2 bitset header truncated".into(),
                ));
            }
            let num_chunks = u32::from_le_bytes(prefix[5..9].try_into().unwrap()) as usize;
            num_chunks
                .checked_add(9)
                .ok_or_else(|| VixError::Malformed("plist_v2 num_chunks overflow".into()))
        }
        other => Err(VixError::Malformed(format!(
            "unknown plist_v2 codec {other}"
        ))),
    }
}

/// Parse only the lightweight header (skip table or chunk tag directory) of a `plist_v2` payload.
pub fn parse_posting_v2_header(data: &[u8]) -> Result<PostingV2Header> {
    let tag = *data
        .first()
        .ok_or_else(|| VixError::Malformed("empty plist_v2 blob".into()))?;
    match tag {
        POSTING_CODEC_DENSE_ALL => Ok(PostingV2Header::DenseAll),
        POSTING_CODEC_BITPACK_SKIP | POSTING_CODEC_COMPLEMENT_BITPACK_SKIP => {
            if data.len() < 9 {
                return Err(VixError::Malformed(
                    "plist_v2 bitpack header truncated".into(),
                ));
            }
            let list_count = u32::from_le_bytes(data[1..5].try_into().unwrap());
            let skip_count = u32::from_le_bytes(data[5..9].try_into().unwrap()) as usize;
            let blocks_start = skip_count
                .checked_mul(8)
                .and_then(|n| n.checked_add(9))
                .ok_or_else(|| VixError::Malformed("plist_v2 skip_count overflow".into()))?;
            if data.len() < blocks_start {
                return Err(VixError::Malformed("plist_v2 skip table truncated".into()));
            }
            let mut skips = Vec::with_capacity(skip_count);
            for i in 0..skip_count {
                let off = 9 + i * 8;
                skips.push(SkipEntry {
                    last_doc_id: u32::from_le_bytes(data[off..off + 4].try_into().unwrap()),
                    byte_offset: u32::from_le_bytes(data[off + 4..off + 8].try_into().unwrap()),
                });
            }
            Ok(PostingV2Header::BitPackSkip {
                complement: tag == POSTING_CODEC_COMPLEMENT_BITPACK_SKIP,
                list_count,
                blocks_start,
                skips,
            })
        }
        POSTING_CODEC_CHUNKED_BITSET => {
            if data.len() < 9 {
                return Err(VixError::Malformed(
                    "plist_v2 bitset header truncated".into(),
                ));
            }
            let row_count = u32::from_le_bytes(data[1..5].try_into().unwrap());
            let num_chunks = u32::from_le_bytes(data[5..9].try_into().unwrap()) as usize;
            let expected_chunks = (row_count as usize).div_ceil(BITSET_CHUNK_ROWS);
            if num_chunks != expected_chunks {
                return Err(VixError::Malformed(format!(
                    "plist_v2 bitset num_chunks {num_chunks} != expected {expected_chunks}"
                )));
            }
            let tags_end = 9usize
                .checked_add(num_chunks)
                .ok_or_else(|| VixError::Malformed("plist_v2 bitset tags overflow".into()))?;
            if data.len() < tags_end {
                return Err(VixError::Malformed("plist_v2 bitset tags truncated".into()));
            }
            let mut chunk_tags = Vec::with_capacity(num_chunks);
            let mut chunk_offsets = vec![0usize; num_chunks];
            let mut pos = tags_end;
            let total = row_count as usize;
            for (c, &raw_tag) in data[9..tags_end].iter().enumerate() {
                let tag = BitsetChunkTag::from_u8(raw_tag)?;
                chunk_tags.push(tag);
                match tag {
                    BitsetChunkTag::Empty | BitsetChunkTag::All => {}
                    BitsetChunkTag::Raw => {
                        chunk_offsets[c] = pos;
                        let chunk_rows =
                            BITSET_CHUNK_ROWS.min(total.saturating_sub(c * BITSET_CHUNK_ROWS));
                        pos = pos.checked_add(chunk_rows.div_ceil(8)).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset size overflow".into())
                        })?;
                    }
                }
            }
            Ok(PostingV2Header::ChunkedBitset {
                row_count,
                chunk_tags,
                chunk_offsets,
                total_bytes: pos,
            })
        }
        other => Err(VixError::Malformed(format!(
            "unknown plist_v2 codec {other}"
        ))),
    }
}

/// Compute the minimal byte ranges inside a `BitPack4xSkip` / `ComplementBitPack4xSkip`
/// posting needed to probe a sorted slice of `targets` — enabling ranged S3/NVMe skip-span
/// reads without downloading an entire multi-MB posting list.
pub fn skip_span_ranges_for_targets(
    header: &PostingV2Header,
    total_len: usize,
    targets: &[u32],
) -> Option<Vec<(usize, Range<usize>)>> {
    let PostingV2Header::BitPackSkip {
        blocks_start,
        skips,
        ..
    } = header
    else {
        return None;
    };
    if targets.is_empty() {
        return Some(Vec::new());
    }
    let mut needed_spans: Vec<usize> = Vec::new();
    for &t in targets {
        let span = skips.partition_point(|s| s.last_doc_id < t);
        if needed_spans.last().copied() != Some(span) {
            needed_spans.push(span);
        }
    }
    let mut out = Vec::with_capacity(needed_spans.len());
    for span in needed_spans {
        let rel_lo = if span == 0 {
            0usize
        } else {
            skips[span - 1].byte_offset as usize
        };
        let rel_hi = if span < skips.len() {
            skips[span].byte_offset as usize
        } else {
            total_len.saturating_sub(*blocks_start)
        };
        let abs_lo = blocks_start.saturating_add(rel_lo).min(total_len);
        let abs_hi = blocks_start.saturating_add(rel_hi).min(total_len);
        if abs_lo > abs_hi {
            return None;
        }
        out.push((span, abs_lo..abs_hi));
    }
    Some(out)
}

/// Decode a single skip span `span_idx` (up to 4,096 docs) of a `BitPack4xSkip` stream.
pub fn decode_skip_span(
    span_bytes: &[u8],
    span_idx: usize,
    list_count: u32,
    skips: &[SkipEntry],
    out: &mut Vec<u32>,
) -> Result<()> {
    out.clear();
    let doc_start = span_idx.saturating_mul(PLIST_V2_SKIP_DOCS);
    let total = list_count as usize;
    if doc_start >= total {
        return Ok(());
    }
    let doc_end = (doc_start + PLIST_V2_SKIP_DOCS).min(total);
    let count = doc_end - doc_start;
    let full_blocks = count / BLOCK_LEN;
    let tail = count % BLOCK_LEN;
    let mut prev = if span_idx == 0 {
        0u32
    } else {
        skips
            .get(span_idx - 1)
            .ok_or_else(|| VixError::Malformed("plist_v2 skip index OOB".into()))?
            .last_doc_id
    };
    let packer = BitPacker4x::new();
    let mut deltas = [0u32; BLOCK_LEN];
    let mut pos = 0usize;
    out.reserve(count);

    for _ in 0..full_blocks {
        let num_bits = *span_bytes
            .get(pos)
            .ok_or_else(|| VixError::Malformed("plist_v2 span block header truncated".into()))?;
        if num_bits > 32 {
            return Err(VixError::Malformed(format!(
                "plist_v2 invalid bit width {num_bits} (> 32)"
            )));
        }
        pos += 1;
        if num_bits == 0 {
            for _ in 0..BLOCK_LEN {
                out.push(prev);
            }
        } else {
            let packed_len = num_bits as usize * BLOCK_LEN / 8;
            let end = pos + packed_len;
            let slice = span_bytes
                .get(pos..end)
                .ok_or_else(|| VixError::Malformed("plist_v2 span block data truncated".into()))?;
            packer.decompress(slice, &mut deltas, num_bits);
            pos = end;
            for &d in &deltas {
                prev = prev
                    .checked_add(d)
                    .ok_or_else(|| VixError::Malformed("plist_v2 delta overflow".into()))?;
                out.push(prev);
            }
        }
    }
    for _ in 0..tail {
        let d = read_vint(span_bytes, &mut pos)?;
        prev = prev
            .checked_add(d)
            .ok_or_else(|| VixError::Malformed("plist_v2 tail delta overflow".into()))?;
        out.push(prev);
    }
    Ok(())
}

/// Decode all matching `doc_id`s from a full `o2-vix-plist-v2` payload.
pub fn decode_posting_v2_all(data: &[u8], row_count: u32) -> Result<Vec<u32>> {
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => Ok((0..row_count).collect()),
        PostingV2Header::BitPackSkip {
            complement,
            list_count,
            blocks_start,
            skips,
        } => {
            if list_count > row_count {
                return Err(VixError::Malformed(format!(
                    "plist_v2 list_count {list_count} exceeds row_count {row_count}"
                )));
            }
            let mut raw_ids = Vec::with_capacity(list_count as usize);
            let mut span_buf = Vec::with_capacity(PLIST_V2_SKIP_DOCS);
            let num_spans = skips.len() + 1;
            for span in 0..num_spans {
                let slice = span_slice(data, blocks_start, &skips, span)?;
                decode_skip_span(slice, span, list_count, &skips, &mut span_buf)?;
                raw_ids.extend_from_slice(&span_buf);
            }
            if !complement {
                return Ok(raw_ids);
            }
            let mut out = Vec::with_capacity((row_count as usize).saturating_sub(raw_ids.len()));
            let mut ci = 0usize;
            for id in 0..row_count {
                if ci < raw_ids.len() && raw_ids[ci] == id {
                    ci += 1;
                } else {
                    out.push(id);
                }
            }
            Ok(out)
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let effective_rows = hdr_rows.min(row_count) as usize;
            let mut out = Vec::new();
            for (c, &tag) in chunk_tags.iter().enumerate() {
                let chunk_lo_usize = c * BITSET_CHUNK_ROWS;
                if chunk_lo_usize >= effective_rows {
                    break;
                }
                let chunk_lo = chunk_lo_usize as u32;
                let chunk_rows = BITSET_CHUNK_ROWS.min(effective_rows - chunk_lo_usize);
                let chunk_hi = chunk_lo + chunk_rows as u32;
                match tag {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => out.extend(chunk_lo..chunk_hi),
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        for (bi, &byte) in bits.iter().enumerate() {
                            let mut b = byte;
                            let base = chunk_lo + (bi as u32) * 8;
                            while b != 0 {
                                let tz = b.trailing_zeros();
                                let doc = base + tz;
                                if doc < chunk_hi {
                                    out.push(doc);
                                }
                                b &= b - 1;
                            }
                        }
                    }
                }
            }
            Ok(out)
        }
    }
}

/// If `data` is a `ComplementBitPack4xSkip` payload, return its stored absent-ID count in O(1)
/// without allocating the skip table, allowing callers to reserve exact memory before decoding.
pub fn posting_v2_complement_len(data: &[u8]) -> Option<u32> {
    if data.len() >= 5 && data[0] == POSTING_CODEC_COMPLEMENT_BITPACK_SKIP {
        Some(u32::from_le_bytes(data[1..5].try_into().unwrap()))
    } else {
        None
    }
}

#[inline]
fn mask_tail_word(bits: &mut [u64], row_count: usize) {
    let used_words = row_count.div_ceil(64);
    if used_words < bits.len() {
        bits[used_words..].fill(0);
    }
    let rem = row_count & 63;
    if rem != 0 && used_words > 0 && used_words <= bits.len() {
        bits[used_words - 1] &= (1u64 << rem) - 1;
    }
}

#[inline]
fn set_bit_range(bits: &mut [u64], lo: usize, hi: usize) {
    if lo >= hi {
        return;
    }
    let w_lo = lo >> 6;
    let w_hi = (hi - 1) >> 6;
    let lo_mask = u64::MAX << (lo & 63);
    let hi_bits = ((hi - 1) & 63) + 1;
    let hi_mask = if hi_bits == 64 {
        u64::MAX
    } else {
        (1u64 << hi_bits) - 1
    };
    if w_lo == w_hi {
        bits[w_lo] |= lo_mask & hi_mask;
    } else {
        bits[w_lo] |= lo_mask;
        if w_lo + 1 < w_hi {
            bits[w_lo + 1..w_hi].fill(u64::MAX);
        }
        bits[w_hi] |= hi_mask;
    }
}

#[inline]
fn clear_bit_range(bits: &mut [u64], lo: usize, hi: usize) {
    if lo >= hi {
        return;
    }
    let w_lo = lo >> 6;
    let w_hi = (hi - 1) >> 6;
    let lo_mask = u64::MAX << (lo & 63);
    let hi_bits = ((hi - 1) & 63) + 1;
    let hi_mask = if hi_bits == 64 {
        u64::MAX
    } else {
        (1u64 << hi_bits) - 1
    };
    if w_lo == w_hi {
        bits[w_lo] &= !(lo_mask & hi_mask);
    } else {
        bits[w_lo] &= !lo_mask;
        if w_lo + 1 < w_hi {
            bits[w_lo + 1..w_hi].fill(0);
        }
        bits[w_hi] &= !hi_mask;
    }
}

#[inline]
fn or_masked_range(dst: &mut [u64], src: &[u64], lo: usize, hi: usize) {
    if lo >= hi {
        return;
    }
    let w_lo = lo >> 6;
    let w_hi = (hi - 1) >> 6;
    let lo_mask = u64::MAX << (lo & 63);
    let hi_bits = ((hi - 1) & 63) + 1;
    let hi_mask = if hi_bits == 64 {
        u64::MAX
    } else {
        (1u64 << hi_bits) - 1
    };
    if w_lo == w_hi {
        dst[w_lo] |= src[w_lo] & (lo_mask & hi_mask);
    } else {
        dst[w_lo] |= src[w_lo] & lo_mask;
        for w in (w_lo + 1)..w_hi {
            dst[w] |= src[w];
        }
        dst[w_hi] |= src[w_hi] & hi_mask;
    }
}

#[inline]
fn read_chunk_u64_le(bytes: &[u8], word_idx: usize) -> u64 {
    let off = word_idx * 8;
    if off + 8 <= bytes.len() {
        u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
    } else {
        let mut buf = [0u8; 8];
        let rem = bytes.len().saturating_sub(off);
        buf[..rem].copy_from_slice(&bytes[off..off + rem]);
        u64::from_le_bytes(buf)
    }
}

fn for_each_bitpack_span(
    data: &[u8],
    row_count: u32,
    list_count: u32,
    blocks_start: usize,
    skips: &[SkipEntry],
    mut on_span: impl FnMut(&[u32]) -> Result<()>,
) -> Result<()> {
    if list_count > row_count {
        return Err(VixError::Malformed(format!(
            "plist_v2 list_count {list_count} exceeds row_count {row_count}"
        )));
    }
    let mut span_buf = Vec::with_capacity(PLIST_V2_SKIP_DOCS.min(list_count as usize));
    let num_spans = skips.len() + 1;
    for span in 0..num_spans {
        crate::source::check_read_cancelled()?;
        let slice = span_slice(data, blocks_start, skips, span)?;
        decode_skip_span(slice, span, list_count, skips, &mut span_buf)?;
        for &d in &span_buf {
            if d >= row_count {
                return Err(VixError::Malformed("plist_v2 doc id OOB".into()));
            }
        }
        on_span(&span_buf)?;
    }
    Ok(())
}

/// If `data` is a `ComplementBitPack4xSkip` payload with `list_count <= max_absent`,
/// decode ONLY its sorted absent `doc_id`s without expanding `0..row_count`.
pub fn decode_posting_v2_complement(
    data: &[u8],
    row_count: u32,
    max_absent: usize,
) -> Result<Option<Vec<u32>>> {
    let header = parse_posting_v2_header(data)?;
    let PostingV2Header::BitPackSkip {
        complement: true,
        list_count,
        blocks_start,
        skips,
    } = header
    else {
        return Ok(None);
    };
    if list_count > row_count {
        return Err(VixError::Malformed(format!(
            "plist_v2 list_count {list_count} exceeds row_count {row_count}"
        )));
    }
    if (list_count as usize) > max_absent {
        return Ok(None);
    }
    let mut absent = Vec::with_capacity(list_count as usize);
    for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
        absent.extend_from_slice(span);
        Ok(())
    })?;
    Ok(Some(absent))
}

/// Stream a `plist_v2` posting directly into a `row_count`-bit `dst_bits` slice (`dst |= posting`)
/// using at most one 4,096-doc scratch span (16 KiB) — zero full `Vec<u32>` materialization.
pub fn union_posting_v2_into_bitset(
    data: &[u8],
    row_count: u32,
    dst_bits: &mut [u64],
) -> Result<()> {
    let n_rows = row_count as usize;
    if dst_bits.len() < n_rows.div_ceil(64) {
        return Err(VixError::Malformed(
            "plist_v2 target bitset too small".into(),
        ));
    }
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => {
            let used_words = n_rows.div_ceil(64);
            dst_bits[..used_words].fill(u64::MAX);
            mask_tail_word(dst_bits, n_rows);
            Ok(())
        }
        PostingV2Header::BitPackSkip {
            complement: false,
            list_count,
            blocks_start,
            skips,
        } => for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
            for &d in span {
                let i = d as usize;
                dst_bits[i >> 6] |= 1u64 << (i & 63);
            }
            Ok(())
        }),
        PostingV2Header::BitPackSkip {
            complement: true,
            list_count,
            blocks_start,
            skips,
        } => {
            let mut prev = 0usize;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx >= prev {
                        set_bit_range(dst_bits, prev, idx);
                        prev = idx + 1;
                    }
                }
                Ok(())
            })?;
            set_bit_range(dst_bits, prev, n_rows);
            Ok(())
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let effective_rows = hdr_rows.min(row_count) as usize;
            for (c, &tag) in chunk_tags.iter().enumerate() {
                if c.is_multiple_of(16) {
                    crate::source::check_read_cancelled()?;
                }
                let chunk_lo = c * BITSET_CHUNK_ROWS;
                if chunk_lo >= effective_rows {
                    break;
                }
                let chunk_rows = BITSET_CHUNK_ROWS.min(effective_rows - chunk_lo);
                let chunk_hi = chunk_lo + chunk_rows;
                match tag {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => set_bit_range(dst_bits, chunk_lo, chunk_hi),
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        let word_base = c * BITSET_CHUNK_WORDS;
                        let nwords = chunk_rows.div_ceil(64);
                        let rem = chunk_rows & 63;
                        for w in 0..nwords {
                            let mut word = read_chunk_u64_le(bits, w);
                            if rem != 0 && w + 1 == nwords {
                                word &= (1u64 << rem) - 1;
                            }
                            dst_bits[word_base + w] |= word;
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

/// Stream-intersect a `plist_v2` posting IN-PLACE into `cand_bits` (`cand_bits &= posting`),
/// returning the updated set-bit count. Zero `Vec<u32>` expansion and zero secondary bitmap.
pub fn intersect_posting_v2_into_bitset(
    data: &[u8],
    row_count: u32,
    cand_bits: &mut [u64],
) -> Result<usize> {
    let n_rows = row_count as usize;
    let used_words = n_rows.div_ceil(64);
    if cand_bits.len() < used_words {
        return Err(VixError::Malformed(
            "plist_v2 candidate bitset too small".into(),
        ));
    }
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => {}
        PostingV2Header::BitPackSkip {
            complement: true,
            list_count,
            blocks_start,
            skips,
        } => {
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let i = d as usize;
                    cand_bits[i >> 6] &= !(1u64 << (i & 63));
                }
                Ok(())
            })?;
        }
        PostingV2Header::BitPackSkip {
            complement: false,
            list_count,
            blocks_start,
            skips,
        } => {
            let mut prev = 0usize;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx >= prev {
                        clear_bit_range(cand_bits, prev, idx);
                        prev = idx + 1;
                    }
                }
                Ok(())
            })?;
            clear_bit_range(cand_bits, prev, n_rows);
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let effective_rows = hdr_rows.min(row_count) as usize;
            for (c, &tag) in chunk_tags.iter().enumerate() {
                if c.is_multiple_of(16) {
                    crate::source::check_read_cancelled()?;
                }
                let chunk_lo = c * BITSET_CHUNK_ROWS;
                if chunk_lo >= effective_rows {
                    break;
                }
                let chunk_rows = BITSET_CHUNK_ROWS.min(effective_rows - chunk_lo);
                let chunk_hi = chunk_lo + chunk_rows;
                match tag {
                    BitsetChunkTag::Empty => clear_bit_range(cand_bits, chunk_lo, chunk_hi),
                    BitsetChunkTag::All => {}
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        let word_base = c * BITSET_CHUNK_WORDS;
                        let nwords = chunk_rows.div_ceil(64);
                        let rem = chunk_rows & 63;
                        for w in 0..nwords {
                            let mut word = read_chunk_u64_le(bits, w);
                            if rem != 0 && w + 1 == nwords {
                                word &= (1u64 << rem) - 1;
                            }
                            cand_bits[word_base + w] &= word;
                        }
                    }
                }
            }
            if effective_rows < n_rows {
                clear_bit_range(cand_bits, effective_rows, n_rows);
            }
        }
    }
    mask_tail_word(cand_bits, n_rows);
    Ok(cand_bits[..used_words]
        .iter()
        .map(|w| w.count_ones() as usize)
        .sum())
}

/// Stream-subtract a `plist_v2` posting IN-PLACE from `cand_bits` (`cand_bits &= !posting`),
/// returning the updated set-bit count. Zero `Vec<u32>` expansion and zero secondary bitmap;
/// `ComplementBitPack4xSkip` streams directly as `cand_bits &= absent` without expanding the
/// high-frequency posting.
pub fn subtract_posting_v2_from_bitset(
    data: &[u8],
    row_count: u32,
    cand_bits: &mut [u64],
) -> Result<usize> {
    let n_rows = row_count as usize;
    let used_words = n_rows.div_ceil(64);
    if cand_bits.len() < used_words {
        return Err(VixError::Malformed(
            "plist_v2 candidate bitset too small".into(),
        ));
    }
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => {
            cand_bits[..used_words].fill(0);
            return Ok(0);
        }
        PostingV2Header::BitPackSkip {
            complement: false,
            list_count,
            blocks_start,
            skips,
        } => {
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let i = d as usize;
                    cand_bits[i >> 6] &= !(1u64 << (i & 63));
                }
                Ok(())
            })?;
        }
        PostingV2Header::BitPackSkip {
            complement: true,
            list_count,
            blocks_start,
            skips,
        } => {
            let mut prev = 0usize;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx >= prev {
                        clear_bit_range(cand_bits, prev, idx);
                        prev = idx + 1;
                    }
                }
                Ok(())
            })?;
            clear_bit_range(cand_bits, prev, n_rows);
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let effective_rows = hdr_rows.min(row_count) as usize;
            for (c, &tag) in chunk_tags.iter().enumerate() {
                if c.is_multiple_of(16) {
                    crate::source::check_read_cancelled()?;
                }
                let chunk_lo = c * BITSET_CHUNK_ROWS;
                if chunk_lo >= effective_rows {
                    break;
                }
                let chunk_rows = BITSET_CHUNK_ROWS.min(effective_rows - chunk_lo);
                let chunk_hi = chunk_lo + chunk_rows;
                match tag {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => clear_bit_range(cand_bits, chunk_lo, chunk_hi),
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        let word_base = c * BITSET_CHUNK_WORDS;
                        let nwords = chunk_rows.div_ceil(64);
                        let rem = chunk_rows & 63;
                        for w in 0..nwords {
                            let mut word = read_chunk_u64_le(bits, w);
                            if rem != 0 && w + 1 == nwords {
                                word &= (1u64 << rem) - 1;
                            }
                            cand_bits[word_base + w] &= !word;
                        }
                    }
                }
            }
        }
    }
    mask_tail_word(cand_bits, n_rows);
    Ok(cand_bits[..used_words]
        .iter()
        .map(|w| w.count_ones() as usize)
        .sum())
}

/// Stream `next_bits |= cand_bits & posting` for one ordinal of a multi-ordinal leaf,
/// using at most one 4,096-doc scratch span (16 KiB).
pub fn intersect_posting_v2_or_into_bitset(
    data: &[u8],
    row_count: u32,
    cand_bits: &[u64],
    next_bits: &mut [u64],
) -> Result<()> {
    let n_rows = row_count as usize;
    let used_words = n_rows.div_ceil(64);
    if cand_bits.len() < used_words || next_bits.len() < used_words {
        return Err(VixError::Malformed("plist_v2 bitset too small".into()));
    }
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => {
            for (dst, &src) in next_bits[..used_words]
                .iter_mut()
                .zip(cand_bits[..used_words].iter())
            {
                *dst |= src;
            }
            Ok(())
        }
        PostingV2Header::BitPackSkip {
            complement: false,
            list_count,
            blocks_start,
            skips,
        } => for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
            for &d in span {
                let i = d as usize;
                let mask = 1u64 << (i & 63);
                if (cand_bits[i >> 6] & mask) != 0 {
                    next_bits[i >> 6] |= mask;
                }
            }
            Ok(())
        }),
        PostingV2Header::BitPackSkip {
            complement: true,
            list_count,
            blocks_start,
            skips,
        } => {
            let mut prev = 0usize;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx >= prev {
                        or_masked_range(next_bits, cand_bits, prev, idx);
                        prev = idx + 1;
                    }
                }
                Ok(())
            })?;
            or_masked_range(next_bits, cand_bits, prev, n_rows);
            Ok(())
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let effective_rows = hdr_rows.min(row_count) as usize;
            for (c, &tag) in chunk_tags.iter().enumerate() {
                if c.is_multiple_of(16) {
                    crate::source::check_read_cancelled()?;
                }
                let chunk_lo = c * BITSET_CHUNK_ROWS;
                if chunk_lo >= effective_rows {
                    break;
                }
                let chunk_rows = BITSET_CHUNK_ROWS.min(effective_rows - chunk_lo);
                let chunk_hi = chunk_lo + chunk_rows;
                match tag {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => {
                        or_masked_range(next_bits, cand_bits, chunk_lo, chunk_hi)
                    }
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        let word_base = c * BITSET_CHUNK_WORDS;
                        let nwords = chunk_rows.div_ceil(64);
                        let rem = chunk_rows & 63;
                        for w in 0..nwords {
                            let mut word = read_chunk_u64_le(bits, w);
                            if rem != 0 && w + 1 == nwords {
                                word &= (1u64 << rem) - 1;
                            }
                            next_bits[word_base + w] |= cand_bits[word_base + w] & word;
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

/// Count how many doc_ids in `data` are set in `filter` without materializing `Vec<u32>`.
pub fn count_posting_v2_filtered(
    data: &[u8],
    row_count: u32,
    filter: &BooleanBuffer,
) -> Result<u64> {
    let effective_len = (row_count as usize).min(filter.len());
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => {
            if effective_len == filter.len() {
                Ok(filter.count_set_bits() as u64)
            } else {
                Ok(filter.slice(0, effective_len).count_set_bits() as u64)
            }
        }
        PostingV2Header::BitPackSkip {
            complement: false,
            list_count,
            blocks_start,
            skips,
        } => {
            let mut hits = 0u64;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx < effective_len && filter.value(idx) {
                        hits += 1;
                    }
                }
                Ok(())
            })?;
            Ok(hits)
        }
        PostingV2Header::BitPackSkip {
            complement: true,
            list_count,
            blocks_start,
            skips,
        } => {
            let total_filter = if effective_len == filter.len() {
                filter.count_set_bits() as u64
            } else {
                filter.slice(0, effective_len).count_set_bits() as u64
            };
            let mut absent_hits = 0u64;
            for_each_bitpack_span(data, row_count, list_count, blocks_start, &skips, |span| {
                for &d in span {
                    let idx = d as usize;
                    if idx < effective_len && filter.value(idx) {
                        absent_hits += 1;
                    }
                }
                Ok(())
            })?;
            Ok(total_filter.saturating_sub(absent_hits))
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let lim = effective_len.min(hdr_rows as usize);
            let mut hits = 0u64;
            for (c, &tag) in chunk_tags.iter().enumerate() {
                if c.is_multiple_of(16) {
                    crate::source::check_read_cancelled()?;
                }
                let chunk_lo = c * BITSET_CHUNK_ROWS;
                if chunk_lo >= lim {
                    break;
                }
                let chunk_rows = BITSET_CHUNK_ROWS.min(lim - chunk_lo);
                match tag {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => {
                        hits += filter.slice(chunk_lo, chunk_rows).count_set_bits() as u64
                    }
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let chunk_full_rows =
                            BITSET_CHUNK_ROWS.min((hdr_rows as usize).saturating_sub(chunk_lo));
                        let nbytes = chunk_full_rows.div_ceil(8);
                        let bits = data.get(off..off + nbytes).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset chunk OOB".into())
                        })?;
                        let slice = filter.slice(chunk_lo, chunk_rows);
                        let chunks = slice.bit_chunks();
                        let mut w = 0usize;
                        for fword in chunks.iter() {
                            hits += u64::from((fword & read_chunk_u64_le(bits, w)).count_ones());
                            w += 1;
                        }
                        let rem_len = chunks.remainder_len();
                        if rem_len > 0 {
                            let mask = (1u64 << rem_len) - 1;
                            let word = read_chunk_u64_le(bits, w);
                            hits +=
                                u64::from(((chunks.remainder_bits() & word) & mask).count_ones());
                        }
                    }
                }
            }
            Ok(hits)
        }
    }
}

/// Fast intersection of sorted `candidates` against a full `plist_v2` payload using:
/// - `DenseAll`: O(1) clone
/// - `ChunkedBitset`: O(|candidates|) direct 1-instruction bit probe (ZERO full decode)
/// - `BitPack4xSkip` / `ComplementBitPack4xSkip`: skip-table galloping decoding ONLY the 4,096-doc
///   skip spans actually touched by `candidates`.
pub fn intersect_posting_v2_with_sorted(
    candidates: &[u32],
    data: &[u8],
    row_count: u32,
) -> Result<Vec<u32>> {
    probe_posting_v2_with_sorted(candidates, data, row_count, true)
}

/// Fast subtraction (`candidates \ posting`) of sorted `candidates` against a full `plist_v2`
/// payload using the same zero-full-decode bit-probe and skip-table galloping as
/// [`intersect_posting_v2_with_sorted`].
pub fn subtract_posting_v2_from_sorted(
    candidates: &[u32],
    data: &[u8],
    row_count: u32,
) -> Result<Vec<u32>> {
    probe_posting_v2_with_sorted(candidates, data, row_count, false)
}

fn probe_posting_v2_with_sorted(
    candidates: &[u32],
    data: &[u8],
    _row_count: u32,
    keep_matching: bool,
) -> Result<Vec<u32>> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => Ok(if keep_matching {
            candidates.to_vec()
        } else {
            Vec::new()
        }),
        PostingV2Header::ChunkedBitset {
            chunk_tags,
            chunk_offsets,
            total_bytes,
            ..
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let mut out = Vec::with_capacity(candidates.len().min(4096));
            for &id in candidates {
                let c = (id as usize) / BITSET_CHUNK_ROWS;
                let tag = chunk_tags.get(c).copied().unwrap_or(BitsetChunkTag::Empty);
                let matched = match tag {
                    BitsetChunkTag::Empty => false,
                    BitsetChunkTag::All => true,
                    BitsetChunkTag::Raw => {
                        let local = (id as usize) % BITSET_CHUNK_ROWS;
                        let byte = *data.get(chunk_offsets[c] + (local >> 3)).ok_or_else(|| {
                            VixError::Malformed("plist_v2 bitset byte OOB".into())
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
            blocks_start,
            skips,
        } => {
            let mut out = Vec::with_capacity(candidates.len().min(4096));
            let mut span_buf = Vec::with_capacity(PLIST_V2_SKIP_DOCS);
            let mut cur_span: Option<usize> = None;

            for (ci, &target) in candidates.iter().enumerate() {
                if ci.is_multiple_of(4096) {
                    crate::source::check_read_cancelled()?;
                }
                let span = skips.partition_point(|s| s.last_doc_id < target);
                if cur_span != Some(span) {
                    let slice = span_slice(data, blocks_start, &skips, span)?;
                    decode_skip_span(slice, span, list_count, &skips, &mut span_buf)?;
                    cur_span = Some(span);
                }
                let present = span_buf.binary_search(&target).is_ok();
                if (present ^ complement) == keep_matching {
                    out.push(target);
                }
            }
            Ok(out)
        }
    }
}

#[inline]
fn count_bitset_prefix(bits: &[u8], limit_bits: usize) -> u64 {
    let full_bytes = limit_bits >> 3;
    let rem_bits = limit_bits & 7;
    let mut sum = 0u64;
    let mut i = 0usize;
    let limit = full_bytes.min(bits.len());
    while i + 8 <= limit {
        let w = u64::from_le_bytes(bits[i..i + 8].try_into().unwrap());
        sum += u64::from(w.count_ones());
        i += 8;
    }
    while i < limit {
        sum += u64::from(bits[i].count_ones());
        i += 1;
    }
    if rem_bits > 0 && full_bytes < bits.len() {
        let mask = (1u8 << rem_bits) - 1;
        sum += u64::from((bits[full_bytes] & mask).count_ones());
    }
    sum
}

/// Compute `rank_at(target)` (number of matching doc_ids strictly `< target`) on an in-memory
/// `plist_v2` payload — matches `postings::rank_at` semantics for `PlistCursor::ranks`!
pub fn rank_at_posting_v2(data: &[u8], row_count: u32, target: u32) -> Result<u64> {
    if target == 0 || row_count == 0 {
        return Ok(0);
    }
    let clamped = target.min(row_count);
    let header = parse_posting_v2_header(data)?;
    match header {
        PostingV2Header::DenseAll => Ok(u64::from(clamped)),
        PostingV2Header::BitPackSkip {
            complement,
            list_count,
            blocks_start,
            skips,
        } => {
            let span = skips.partition_point(|s| s.last_doc_id < clamped);
            let before_span = (span * PLIST_V2_SKIP_DOCS).min(list_count as usize);
            let mut span_buf = Vec::with_capacity(PLIST_V2_SKIP_DOCS);
            let slice = span_slice(data, blocks_start, &skips, span)?;
            decode_skip_span(slice, span, list_count, &skips, &mut span_buf)?;
            let in_span = span_buf.partition_point(|&id| id < clamped);
            let raw_rank = (before_span + in_span) as u64;
            if complement {
                Ok(u64::from(clamped).saturating_sub(raw_rank))
            } else {
                Ok(raw_rank)
            }
        }
        PostingV2Header::ChunkedBitset {
            row_count: hdr_rows,
            chunk_tags,
            chunk_offsets,
            total_bytes,
        } => {
            if data.len() < total_bytes {
                return Err(VixError::Malformed(
                    "plist_v2 bitset payload truncated".into(),
                ));
            }
            let lim = clamped.min(hdr_rows) as usize;
            let full_chunks = lim / BITSET_CHUNK_ROWS;
            let tail_bits = lim % BITSET_CHUNK_ROWS;
            let mut sum = 0u64;
            for c in 0..full_chunks.min(chunk_tags.len()) {
                let chunk_rows = BITSET_CHUNK_ROWS.min(hdr_rows as usize - c * BITSET_CHUNK_ROWS);
                match chunk_tags[c] {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => sum += chunk_rows as u64,
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        sum += count_bitset_prefix(&data[off..off + nbytes], chunk_rows);
                    }
                }
            }
            if tail_bits > 0 && full_chunks < chunk_tags.len() {
                let c = full_chunks;
                let chunk_rows = BITSET_CHUNK_ROWS.min(hdr_rows as usize - c * BITSET_CHUNK_ROWS);
                match chunk_tags[c] {
                    BitsetChunkTag::Empty => {}
                    BitsetChunkTag::All => sum += tail_bits.min(chunk_rows) as u64,
                    BitsetChunkTag::Raw => {
                        let off = chunk_offsets[c];
                        let nbytes = chunk_rows.div_ceil(8);
                        sum += count_bitset_prefix(
                            &data[off..off + nbytes],
                            tail_bits.min(chunk_rows),
                        );
                    }
                }
            }
            Ok(sum)
        }
    }
}

/// Emit every matching `doc_id` in `[start, end)` ascending from an in-memory `plist_v2` payload —
/// matches `postings::for_each_in_range` semantics for `PlistCursor::for_each_in_range`!
pub fn for_each_in_range_posting_v2(
    data: &[u8],
    row_count: u32,
    start: u32,
    end: u32,
    mut on_doc: impl FnMut(u32) -> Result<()>,
) -> Result<()> {
    let hi = end.min(row_count);
    if start >= hi {
        return Ok(());
    }
    let mut cursor = PostingV2Cursor::from_plist(data, row_count)?;
    let mut target = start;
    while target < hi {
        let Some(doc) = cursor.advance(target)? else {
            break;
        };
        if doc >= hi {
            break;
        }
        on_doc(doc)?;
        target = match doc.checked_add(1) {
            Some(next) => next,
            None => break,
        };
    }
    Ok(())
}

/// Streaming galloping cursor over any `plist_v2` encoding — supports `advance(target)`
/// skipping 4,096-doc spans in O(log S) without decoding skipped blocks, and `LIMIT N`
/// early termination for `ORDER BY _timestamp DESC LIMIT N`.
pub struct PostingV2Cursor<'a> {
    data: &'a [u8],
    row_count: u32,
    state: CursorState,
}

enum CursorState {
    Dense {
        cur: u32,
    },
    Slice {
        docs: Vec<u32>,
        pos: usize,
    },
    BitPack {
        complement: bool,
        list_count: u32,
        blocks_start: usize,
        skips: Vec<SkipEntry>,
        span_idx: Option<usize>,
        span_buf: Vec<u32>,
        span_pos: usize,
        comp_next: u32,
    },
    Bitset {
        chunk_tags: Vec<BitsetChunkTag>,
        chunk_offsets: Vec<usize>,
        next_doc: u32,
    },
}

impl<'a> PostingV2Cursor<'a> {
    pub fn from_sorted_vec(docs: Vec<u32>, row_count: u32) -> Self {
        Self {
            data: &[],
            row_count,
            state: CursorState::Slice { docs, pos: 0 },
        }
    }

    pub fn dense_all(row_count: u32) -> Self {
        Self {
            data: &[],
            row_count,
            state: CursorState::Dense { cur: 0 },
        }
    }

    pub fn from_plist(data: &'a [u8], row_count: u32) -> Result<Self> {
        let header = parse_posting_v2_header(data)?;
        let state = match header {
            PostingV2Header::DenseAll => CursorState::Dense { cur: 0 },
            PostingV2Header::BitPackSkip {
                complement,
                list_count,
                blocks_start,
                skips,
            } => CursorState::BitPack {
                complement,
                list_count,
                blocks_start,
                skips,
                span_idx: None,
                span_buf: Vec::new(),
                span_pos: 0,
                comp_next: 0,
            },
            PostingV2Header::ChunkedBitset {
                chunk_tags,
                chunk_offsets,
                total_bytes,
                ..
            } => {
                if data.len() < total_bytes {
                    return Err(VixError::Malformed(
                        "plist_v2 bitset payload truncated".into(),
                    ));
                }
                CursorState::Bitset {
                    chunk_tags,
                    chunk_offsets,
                    next_doc: 0,
                }
            }
        };
        Ok(Self {
            data,
            row_count,
            state,
        })
    }

    /// Return the first matching `doc_id >= target` (advancing cursor past it), or `None` at EOF.
    pub fn advance(&mut self, target: u32) -> Result<Option<u32>> {
        if target >= self.row_count {
            return Ok(None);
        }
        match &mut self.state {
            CursorState::Dense { cur } => {
                let v = (*cur).max(target);
                if v >= self.row_count {
                    *cur = self.row_count;
                    Ok(None)
                } else {
                    *cur = v + 1;
                    Ok(Some(v))
                }
            }
            CursorState::Slice { docs, pos } => {
                if *pos >= docs.len() {
                    return Ok(None);
                }
                if docs[*pos] < target {
                    *pos += docs[*pos..].partition_point(|&x| x < target);
                }
                if *pos < docs.len() {
                    let v = docs[*pos];
                    if v >= self.row_count {
                        *pos = docs.len();
                        return Ok(None);
                    }
                    *pos += 1;
                    Ok(Some(v))
                } else {
                    Ok(None)
                }
            }
            CursorState::Bitset {
                chunk_tags,
                chunk_offsets,
                next_doc,
            } => {
                let mut d = (*next_doc).max(target);
                let mut chunks_scanned = 0usize;
                while d < self.row_count {
                    if (chunks_scanned & 0x3f) == 0 {
                        crate::check_read_cancelled()?;
                    }
                    chunks_scanned += 1;
                    let c = (d as usize) / BITSET_CHUNK_ROWS;
                    let Some(&tag) = chunk_tags.get(c) else {
                        break;
                    };
                    let chunk_hi = (((c + 1) * BITSET_CHUNK_ROWS) as u32).min(self.row_count);
                    match tag {
                        BitsetChunkTag::Empty => d = chunk_hi,
                        BitsetChunkTag::All => {
                            *next_doc = d + 1;
                            return Ok(Some(d));
                        }
                        BitsetChunkTag::Raw => {
                            let off = chunk_offsets[c];
                            let local = (d as usize) % BITSET_CHUNK_ROWS;
                            let byte_idx = local >> 3;
                            let bit_off = local & 7;
                            let chunk_rows = chunk_hi as usize - c * BITSET_CHUNK_ROWS;
                            let nbytes = chunk_rows.div_ceil(8);
                            let bits = self.data.get(off..off + nbytes).ok_or_else(|| {
                                VixError::Malformed("plist_v2 bitset chunk OOB".into())
                            })?;
                            let first_byte = bits[byte_idx] >> bit_off;
                            if first_byte != 0 {
                                let hit = d + first_byte.trailing_zeros();
                                if hit < chunk_hi {
                                    *next_doc = hit + 1;
                                    return Ok(Some(hit));
                                }
                            }
                            let mut bi = byte_idx + 1;
                            while bi + 8 <= nbytes {
                                let w = u64::from_le_bytes(bits[bi..bi + 8].try_into().unwrap());
                                if w != 0 {
                                    let hit = (c * BITSET_CHUNK_ROWS + bi * 8) as u32
                                        + w.trailing_zeros();
                                    if hit < chunk_hi {
                                        *next_doc = hit + 1;
                                        return Ok(Some(hit));
                                    }
                                    break;
                                }
                                bi += 8;
                            }
                            while bi < nbytes {
                                if bits[bi] != 0 {
                                    let hit = (c * BITSET_CHUNK_ROWS + bi * 8) as u32
                                        + bits[bi].trailing_zeros();
                                    if hit < chunk_hi {
                                        *next_doc = hit + 1;
                                        return Ok(Some(hit));
                                    }
                                }
                                bi += 1;
                            }
                            d = chunk_hi;
                        }
                    }
                }
                *next_doc = self.row_count;
                Ok(None)
            }
            CursorState::BitPack {
                complement: false,
                list_count,
                blocks_start,
                skips,
                span_idx,
                span_buf,
                span_pos,
                ..
            } => {
                let total_spans = skips.len() + 1;
                let wanted_span = skips.partition_point(|s| s.last_doc_id < target);
                let mut cur_span = match *span_idx {
                    Some(s) if s >= wanted_span => s,
                    _ => {
                        if wanted_span >= total_spans {
                            return Ok(None);
                        }
                        let slice = span_slice(self.data, *blocks_start, skips, wanted_span)?;
                        decode_skip_span(slice, wanted_span, *list_count, skips, span_buf)?;
                        *span_idx = Some(wanted_span);
                        *span_pos = 0;
                        wanted_span
                    }
                };
                let mut spans_decoded = 0usize;
                loop {
                    if *span_pos < span_buf.len() {
                        if span_buf[*span_pos] < target {
                            let rel = span_buf[*span_pos..].partition_point(|&x| x < target);
                            *span_pos += rel;
                        }
                        if *span_pos < span_buf.len() {
                            let v = span_buf[*span_pos];
                            *span_pos += 1;
                            return Ok(Some(v));
                        }
                    }
                    if (spans_decoded & 0x0f) == 0 {
                        crate::check_read_cancelled()?;
                    }
                    spans_decoded += 1;
                    cur_span += 1;
                    if cur_span >= total_spans {
                        return Ok(None);
                    }
                    let slice = span_slice(self.data, *blocks_start, skips, cur_span)?;
                    decode_skip_span(slice, cur_span, *list_count, skips, span_buf)?;
                    *span_idx = Some(cur_span);
                    *span_pos = 0;
                }
            }
            CursorState::BitPack {
                complement: true,
                list_count,
                blocks_start,
                skips,
                span_idx,
                span_buf,
                span_pos,
                comp_next,
            } => {
                let mut cand = (*comp_next).max(target);
                let mut steps = 0usize;
                while cand < self.row_count {
                    if (steps & 0xff) == 0 {
                        crate::check_read_cancelled()?;
                    }
                    steps += 1;
                    let wanted_span = skips.partition_point(|s| s.last_doc_id < cand);
                    if *span_idx != Some(wanted_span) {
                        let slice = span_slice(self.data, *blocks_start, skips, wanted_span)?;
                        decode_skip_span(slice, wanted_span, *list_count, skips, span_buf)?;
                        *span_idx = Some(wanted_span);
                        *span_pos = 0;
                    }
                    if *span_pos < span_buf.len() && span_buf[*span_pos] < cand {
                        let rel = span_buf[*span_pos..].partition_point(|&x| x < cand);
                        *span_pos += rel;
                    }
                    if *span_pos < span_buf.len() && span_buf[*span_pos] == cand {
                        *span_pos += 1;
                        cand += 1;
                    } else {
                        *comp_next = cand + 1;
                        return Ok(Some(cand));
                    }
                }
                *comp_next = self.row_count;
                Ok(None)
            }
        }
    }
}

/// Take up to `limit` ascending doc IDs from `cursor` within `[start, end_excl)`.
pub fn take_posting_v2_limit(
    cursor: &mut PostingV2Cursor<'_>,
    start: u32,
    end_excl: u32,
    limit: usize,
) -> Result<Vec<u32>> {
    let hi = end_excl.min(cursor.row_count);
    if limit == 0 || start >= hi {
        return Ok(Vec::new());
    }
    if let CursorState::Dense { cur } = &mut cursor.state {
        let lo = (*cur).max(start);
        if lo >= hi {
            *cur = hi;
            return Ok(Vec::new());
        }
        let take = u32::try_from(limit).unwrap_or(u32::MAX).min(hi - lo);
        let mut out = Vec::with_capacity((take as usize).min(65_536));
        let end = lo + take;
        let mut pos = lo;
        while pos < end {
            crate::check_read_cancelled()?;
            let chunk_end = pos.saturating_add(4096).min(end);
            out.extend(pos..chunk_end);
            pos = chunk_end;
        }
        *cur = end;
        return Ok(out);
    }
    let mut out = Vec::with_capacity(limit.min((hi - start) as usize).min(65_536));
    let mut target = start;
    let mut iters = 0usize;
    while out.len() < limit {
        if (iters & 0xff) == 0 {
            crate::check_read_cancelled()?;
        }
        iters += 1;
        let Some(v) = cursor.advance(target)? else {
            break;
        };
        if v >= hi {
            break;
        }
        out.push(v);
        let Some(next) = v.checked_add(1) else {
            break;
        };
        if next >= hi {
            break;
        }
        target = next;
    }
    Ok(out)
}

/// Streaming N-way galloping intersection of `cursors` within `[start, end_excl)`,
/// stopping immediately once `limit` matching doc IDs have been emitted.
pub fn intersect_many_postings_v2(
    cursors: &mut [PostingV2Cursor<'_>],
    start: u32,
    end_excl: u32,
    limit: Option<usize>,
) -> Result<Vec<u32>> {
    intersect_many_postings_v2_ranges(cursors, &[start..end_excl], limit)
}

/// Streaming N-way galloping intersection across sorted, disjoint `[start, end)`
/// `ranges`, preserving each cursor's current doc ID across range boundaries so
/// a doc read past `ranges[r].end` is never dropped when entering `ranges[r + 1]`.
pub fn intersect_many_postings_v2_ranges(
    cursors: &mut [PostingV2Cursor<'_>],
    ranges: &[std::ops::Range<u32>],
    limit_per_range: Option<usize>,
) -> Result<Vec<u32>> {
    if cursors.is_empty() || ranges.is_empty() || limit_per_range == Some(0) {
        return Ok(Vec::new());
    }
    if cursors.len() == 1 && ranges.len() == 1 {
        let r = &ranges[0];
        return take_posting_v2_limit(
            &mut cursors[0],
            r.start,
            r.end,
            limit_per_range.unwrap_or(usize::MAX),
        );
    }

    let mut out = Vec::with_capacity(
        ranges
            .len()
            .saturating_mul(limit_per_range.unwrap_or(256).min(1024))
            .min(65_536),
    );
    let mut cur: Vec<Option<u32>> = vec![None; cursors.len()];

    for (ri, r) in ranges.iter().enumerate() {
        if (ri & 0x3f) == 0 {
            crate::check_read_cancelled()?;
        }
        if r.start >= r.end {
            continue;
        }
        let end_excl = r.end;
        let mut target = r.start;
        let mut range_emitted = 0usize;

        // Prime or advance each cursor to at least `target`, keeping any
        // already-loaded `cur[i] >= target` from a previous range.
        let mut range_exhausted = false;
        for (i, c) in cursors.iter_mut().enumerate() {
            let v = match cur[i] {
                Some(existing) if existing >= target => existing,
                _ => match c.advance(target)? {
                    Some(next) => {
                        cur[i] = Some(next);
                        next
                    }
                    None => return Ok(out),
                },
            };
            if v > target {
                target = v;
            }
            if target >= end_excl {
                range_exhausted = true;
                break;
            }
        }
        if range_exhausted {
            continue;
        }

        let mut iters = 0usize;
        loop {
            if (iters & 0xff) == 0 {
                crate::check_read_cancelled()?;
            }
            iters += 1;
            let mut all_equal = true;
            let mut past_range = false;
            for (i, c) in cursors.iter_mut().enumerate() {
                let v = cur[i].unwrap();
                if v < target {
                    let Some(next) = c.advance(target)? else {
                        return Ok(out);
                    };
                    cur[i] = Some(next);
                    if next >= end_excl {
                        past_range = true;
                        break;
                    }
                    if next > target {
                        target = next;
                        all_equal = false;
                    }
                } else if v >= end_excl {
                    past_range = true;
                    break;
                } else if v > target {
                    target = v;
                    all_equal = false;
                }
            }
            if past_range {
                break;
            }
            if all_equal {
                out.push(target);
                range_emitted += 1;
                if limit_per_range.is_some_and(|lim| range_emitted >= lim) {
                    break;
                }
                let Some(next) = target.checked_add(1) else {
                    return Ok(out);
                };
                if next >= end_excl {
                    break;
                }
                target = next;
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
pub fn intersect_two_postings_v2(
    a: &mut PostingV2Cursor<'_>,
    b: &mut PostingV2Cursor<'_>,
    limit: Option<usize>,
) -> Result<Vec<u32>> {
    let cap = limit.unwrap_or(1024).min(65_536);
    let mut out = Vec::with_capacity(cap);
    if limit == Some(0) {
        return Ok(out);
    }
    let Some(mut va) = a.advance(0)? else {
        return Ok(out);
    };
    let Some(mut vb) = b.advance(va)? else {
        return Ok(out);
    };
    loop {
        match va.cmp(&vb) {
            std::cmp::Ordering::Equal => {
                out.push(va);
                if let Some(lim) = limit
                    && out.len() >= lim
                {
                    break;
                }
                let next_target = match va.checked_add(1) {
                    Some(t) => t,
                    None => break,
                };
                match a.advance(next_target)? {
                    Some(v) => va = v,
                    None => break,
                }
                match b.advance(va)? {
                    Some(v) => vb = v,
                    None => break,
                }
            }
            std::cmp::Ordering::Less => match a.advance(vb)? {
                Some(v) => va = v,
                None => break,
            },
            std::cmp::Ordering::Greater => match b.advance(va)? {
                Some(v) => vb = v,
                None => break,
            },
        }
    }
    Ok(out)
}
