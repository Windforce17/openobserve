// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Zero-Vortex flat binary term metadata & inline small postings (`o2-vix-terms-v2`).
//!
//! Replaces the Vortex-container `o2-vix-terms-v1` (28-46% of sidecar bytes in v1) with
//! two independent, 4,096-ordinal block-addressed regions:
//!
//! 1. **`doc_count` blocks**: `BitPacker4x` packed `u32` arrays (~1-4 KiB per 4,096 terms). Lets
//!    queries probe `doc_count` in O(1) without touching any posting slot or `plist`, powering
//!    0-plist cost estimation & bail-out.
//! 2. **`posting_slot` blocks**: fixed 8-byte tagged `u64` slots + block-local `inline_pool`
//!    (per-block `zstd-1` compressed if it shrinks by >= 10%):
//!    - `tag 00` (`doc_count == 1`): `bits 31..0` = `doc_id: u32` (zero extra bytes, zero plist
//!      RTT)
//!    - `tag 01` (`doc_count == 2`, `doc0 < 2^31`, `delta < 2^31`): `bits 61..31 = doc0`, `bits
//!      30..0 = delta`
//!    - `tag 10` (`doc_count == row_count`): `DenseAll` (zero bytes)
//!    - `tag 11, bit 61 = 0` (`0` or `3..=16` docs inline): `bits 60..29 = inline_off (u32)`, `bits
//!      28..0 = inline_len (u32)`
//!    - `tag 11, bit 61 = 1` (`> 16` docs external `plist_v2`): `bits 60..21 = plist_offset (u40)`,
//!      `bits 20..0 = plist_len (u21, or `0x1F_FFFF` sentinel -> 4B length stored at start of
//!      external record)`
//!
//! Directory header (`o2-vix-terms-dir-v2`) sits adjacent to the Puffin footer so a single
//! 128 KiB fat-tail read opens the sidecar in 1 RTT.

use bitpacking::{BitPacker, BitPacker4x};
use zstd::bulk::{Compressor, Decompressor};

use super::{
    TERMS_V2_BLOCK_ORDINALS, TERMS_V2_INLINE_MAX_DOCS, VXI_V2_ZSTD_LEVEL,
    postings_v2::{decode_inline_deltas, encode_inline_deltas},
};
use crate::error::{Result, VixError};

const TERMS_V2_MAGIC: &[u8; 4] = b"O2T2";
const SLOT_BLOCK_FLAG_ZSTD: u8 = 1 << 0;
const PLIST_LEN_SENTINEL: u64 = 0x1F_FFFF;
const MAX_SLOT_BLOCK_RAW_BYTES: usize = 64 * 1024 * 1024;

/// Decoded meaning of one 8-byte tagged slot in `o2-vix-terms-v2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostingSlot {
    Single(u32),
    Pair(u32, u32),
    DenseAll,
    Inline {
        offset: u32,
        len: u32,
    },
    ExternalPlist {
        offset: u64,
        /// `Some(len)` for postings < 2 MiB; `None` if >= 2 MiB (4B len prefix at `offset`).
        len: Option<u32>,
    },
}

impl PostingSlot {
    #[inline]
    pub fn encode(&self) -> Result<u64> {
        match *self {
            Self::Single(doc) => Ok(u64::from(doc)),
            Self::Pair(doc0, doc1) => {
                let delta = doc1
                    .checked_sub(doc0)
                    .ok_or_else(|| VixError::Writer("pair slot doc_ids not ascending".into()))?;
                if doc0 >= (1 << 31) || delta >= (1 << 31) {
                    return Err(VixError::Writer("pair slot exceeds 31-bit bound".into()));
                }
                Ok((1u64 << 62) | (u64::from(doc0) << 31) | u64::from(delta))
            }
            Self::DenseAll => Ok(2u64 << 62),
            Self::Inline { offset, len } => {
                if len >= (1 << 29) {
                    return Err(VixError::Writer("inline posting len overflow".into()));
                }
                Ok((3u64 << 62) | (u64::from(offset) << 29) | u64::from(len))
            }
            Self::ExternalPlist { offset, len } => {
                if offset >= (1u64 << 40) {
                    return Err(VixError::Writer("plist_v2 offset exceeds 1 TiB".into()));
                }
                let enc_len = match len {
                    Some(l) if u64::from(l) < PLIST_LEN_SENTINEL => u64::from(l),
                    _ => PLIST_LEN_SENTINEL,
                };
                Ok((3u64 << 62) | (1u64 << 61) | (offset << 21) | enc_len)
            }
        }
    }

    #[inline]
    pub fn decode(raw: u64) -> Self {
        match raw >> 62 {
            0 => Self::Single(raw as u32),
            1 => {
                let doc0 = ((raw >> 31) & 0x7FFF_FFFF) as u32;
                let delta = (raw & 0x7FFF_FFFF) as u32;
                Self::Pair(doc0, doc0.wrapping_add(delta))
            }
            2 => Self::DenseAll,
            _ => {
                if (raw >> 61) & 1 == 0 {
                    let offset = ((raw >> 29) & 0xFFFF_FFFF) as u32;
                    let len = (raw & 0x1FFF_FFFF) as u32;
                    Self::Inline { offset, len }
                } else {
                    let offset = (raw >> 21) & 0xFF_FFFF_FFFF;
                    let len_raw = raw & PLIST_LEN_SENTINEL;
                    let len = (len_raw != PLIST_LEN_SENTINEL).then_some(len_raw as u32);
                    Self::ExternalPlist { offset, len }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocCountBlockMeta {
    pub offset: u64,
    pub len: u32,
    pub count: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotBlockMeta {
    pub offset: u64,
    pub comp_len: u32,
    pub raw_len: u32,
    pub count: u16,
    pub flags: u8,
}

/// Lightweight parsed directory of `o2-vix-terms-v2` (~5 KiB per 1M terms).
#[derive(Debug, Clone)]
pub struct TermsV2Dir {
    pub term_count: u32,
    pub block_ordinals: u32,
    pub doc_count_blocks: Vec<DocCountBlockMeta>,
    pub slot_blocks: Vec<SlotBlockMeta>,
}

impl TermsV2Dir {
    pub fn memory_size(&self) -> usize {
        self.doc_count_blocks.capacity() * std::mem::size_of::<DocCountBlockMeta>()
            + self.slot_blocks.capacity() * std::mem::size_of::<SlotBlockMeta>()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(16 + self.doc_count_blocks.len() * 14 + self.slot_blocks.len() * 19);
        out.extend_from_slice(TERMS_V2_MAGIC);
        out.extend_from_slice(&self.term_count.to_le_bytes());
        out.extend_from_slice(&self.block_ordinals.to_le_bytes());
        out.extend_from_slice(&(self.doc_count_blocks.len() as u32).to_le_bytes());
        for b in &self.doc_count_blocks {
            out.extend_from_slice(&b.offset.to_le_bytes());
            out.extend_from_slice(&b.len.to_le_bytes());
            out.extend_from_slice(&b.count.to_le_bytes());
        }
        for b in &self.slot_blocks {
            out.extend_from_slice(&b.offset.to_le_bytes());
            out.extend_from_slice(&b.comp_len.to_le_bytes());
            out.extend_from_slice(&b.raw_len.to_le_bytes());
            out.extend_from_slice(&b.count.to_le_bytes());
            out.push(b.flags);
        }
        out
    }

    pub fn parse(raw: &[u8]) -> Result<Self> {
        if raw.len() < 16 || &raw[0..4] != TERMS_V2_MAGIC {
            return Err(VixError::Malformed("invalid terms_v2 dir magic".into()));
        }
        let term_count = u32::from_le_bytes(raw[4..8].try_into().unwrap());
        let block_ordinals = u32::from_le_bytes(raw[8..12].try_into().unwrap());
        let block_count = u32::from_le_bytes(raw[12..16].try_into().unwrap()) as usize;
        if block_ordinals == 0 {
            return Err(VixError::Malformed("terms_v2 block_ordinals == 0".into()));
        }
        let expected_len = block_count
            .checked_mul(14 + 19)
            .and_then(|n| n.checked_add(16))
            .ok_or_else(|| VixError::Malformed("terms_v2 dir block_count overflow".into()))?;
        if raw.len() < expected_len {
            return Err(VixError::Malformed("terms_v2 dir truncated".into()));
        }
        let mut pos = 16usize;
        let mut doc_count_blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            let offset = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            let len = u32::from_le_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
            let count = u16::from_le_bytes(raw[pos + 12..pos + 14].try_into().unwrap());
            pos += 14;
            doc_count_blocks.push(DocCountBlockMeta { offset, len, count });
        }
        let mut slot_blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            let offset = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            let comp_len = u32::from_le_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
            let raw_len = u32::from_le_bytes(raw[pos + 12..pos + 16].try_into().unwrap());
            let count = u16::from_le_bytes(raw[pos + 16..pos + 18].try_into().unwrap());
            let flags = raw[pos + 18];
            pos += 19;
            slot_blocks.push(SlotBlockMeta {
                offset,
                comp_len,
                raw_len,
                count,
                flags,
            });
        }
        Ok(Self {
            term_count,
            block_ordinals,
            doc_count_blocks,
            slot_blocks,
        })
    }
}

fn encode_doc_count_block(counts: &[u32]) -> Vec<u8> {
    let packer = BitPacker4x::new();
    let full = counts.len() / BitPacker4x::BLOCK_LEN;
    let mut out = Vec::with_capacity(counts.len() * 2 + 16);
    for chunk in counts[..full * BitPacker4x::BLOCK_LEN].chunks_exact(BitPacker4x::BLOCK_LEN) {
        let bits = packer.num_bits(chunk);
        out.push(bits);
        if bits > 0 {
            let packed_len = bits as usize * BitPacker4x::BLOCK_LEN / 8;
            let start = out.len();
            out.resize(start + packed_len, 0);
            packer.compress(chunk, &mut out[start..], bits);
        }
    }
    for &c in &counts[full * BitPacker4x::BLOCK_LEN..] {
        out.extend_from_slice(&c.to_le_bytes());
    }
    out
}

pub fn decode_doc_count_block(data: &[u8], count: usize) -> Result<Vec<u32>> {
    let packer = BitPacker4x::new();
    let full = count / BitPacker4x::BLOCK_LEN;
    let tail = count % BitPacker4x::BLOCK_LEN;
    let mut out = vec![0u32; count];
    let mut pos = 0usize;
    for blk in 0..full {
        let bits = *data
            .get(pos)
            .ok_or_else(|| VixError::Malformed("doc_count block header truncated".into()))?;
        if bits > 32 {
            return Err(VixError::Malformed(format!(
                "doc_count invalid bit width {bits} (> 32)"
            )));
        }
        pos += 1;
        let dst = &mut out[blk * BitPacker4x::BLOCK_LEN..(blk + 1) * BitPacker4x::BLOCK_LEN];
        if bits > 0 {
            let packed_len = bits as usize * BitPacker4x::BLOCK_LEN / 8;
            let end = pos + packed_len;
            let slice = data
                .get(pos..end)
                .ok_or_else(|| VixError::Malformed("doc_count block data truncated".into()))?;
            packer.decompress(slice, dst, bits);
            pos = end;
        }
    }
    let tail_base = full * BitPacker4x::BLOCK_LEN;
    for i in 0..tail {
        let slice = data
            .get(pos..pos + 4)
            .ok_or_else(|| VixError::Malformed("doc_count tail truncated".into()))?;
        out[tail_base + i] = u32::from_le_bytes(slice.try_into().unwrap());
        pos += 4;
    }
    Ok(out)
}

/// Decoded 4,096-ordinal `posting_slot` block.
pub struct DecodedSlotBlock {
    pub slots: Vec<u64>,
    pub inline_pool: Vec<u8>,
}

impl DecodedSlotBlock {
    pub fn memory_size(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<u64>() + self.inline_pool.capacity()
    }

    pub fn decode(bytes: &[u8], meta: &SlotBlockMeta, dec: &mut Decompressor<'_>) -> Result<Self> {
        let raw_cap = meta.raw_len as usize;
        if raw_cap > MAX_SLOT_BLOCK_RAW_BYTES {
            return Err(VixError::Malformed(format!(
                "terms_v2 slot block raw_len {raw_cap} exceeds cap"
            )));
        }
        let owned;
        let raw: &[u8] = if meta.flags & SLOT_BLOCK_FLAG_ZSTD != 0 {
            owned = dec
                .decompress(bytes, raw_cap)
                .map_err(|e| VixError::Malformed(format!("terms_v2 slot block zstd: {e}")))?;
            &owned
        } else {
            bytes
        };
        let n = meta.count as usize;
        let slots_bytes = n * 8;
        if raw.len() < slots_bytes {
            return Err(VixError::Malformed("terms_v2 slot block truncated".into()));
        }
        let mut slots = Vec::with_capacity(n);
        for chunk in raw[..slots_bytes].chunks_exact(8) {
            slots.push(u64::from_le_bytes(chunk.try_into().unwrap()));
        }
        let inline_pool = raw[slots_bytes..].to_vec();
        Ok(Self { slots, inline_pool })
    }

    pub fn slot(&self, in_block: usize) -> Result<PostingSlot> {
        let raw = *self
            .slots
            .get(in_block)
            .ok_or_else(|| VixError::Malformed("terms_v2 slot index OOB".into()))?;
        Ok(PostingSlot::decode(raw))
    }

    pub fn decode_inline(&self, offset: u32, len: u32, doc_count: usize) -> Result<Vec<u32>> {
        let s = offset as usize;
        let e = s
            .checked_add(len as usize)
            .ok_or_else(|| VixError::Malformed("terms_v2 inline slice overflow".into()))?;
        let slice = self
            .inline_pool
            .get(s..e)
            .ok_or_else(|| VixError::Malformed("terms_v2 inline pool OOB".into()))?;
        decode_inline_deltas(slice, doc_count)
    }
}

/// Per-range terms & postings output produced by parallel workers before stitching.
pub struct TermsV2Part {
    pub doc_counts: Vec<u32>,
    pub slots: Vec<PostingSlot>,
    pub inline_pool: Vec<u8>,
    pub plist_blob: Vec<u8>,
}

/// Lightweight per-range builder (used for parallel k-way merge or parallel rebuild ranges)
/// that encodes all postings into `plist_blob` + `inline_pool` in parallel on worker threads,
/// then lets [`stitch_terms_v2_parts`] rebase `plist` offsets and pack exact 4,096-ordinal blocks.
pub struct TermsV2PartBuilder {
    row_count: u32,
    doc_counts: Vec<u32>,
    slots: Vec<PostingSlot>,
    inline_pool: Vec<u8>,
    plist_blob: Vec<u8>,
}

impl TermsV2PartBuilder {
    pub fn new(row_count: u32) -> Self {
        Self {
            row_count,
            doc_counts: Vec::new(),
            slots: Vec::new(),
            inline_pool: Vec::new(),
            plist_blob: Vec::new(),
        }
    }

    pub fn push_dense_all(&mut self) -> Result<()> {
        self.doc_counts.push(self.row_count);
        self.slots.push(PostingSlot::DenseAll);
        Ok(())
    }

    pub fn push_term_postings(&mut self, doc_ids: &[u32]) -> Result<()> {
        let n = doc_ids.len();
        if self.row_count > 0 && n > self.row_count as usize {
            return Err(VixError::Writer(format!(
                "terms_v2 doc_count {n} exceeds row_count {}",
                self.row_count
            )));
        }
        let slot = if self.row_count > 0 && n == self.row_count as usize {
            PostingSlot::DenseAll
        } else if n == 1 {
            if doc_ids[0] >= self.row_count {
                return Err(VixError::Writer(format!(
                    "terms_v2 doc_id {} >= row_count {}",
                    doc_ids[0], self.row_count
                )));
            }
            PostingSlot::Single(doc_ids[0])
        } else if n == 2 {
            if doc_ids[1] <= doc_ids[0] || doc_ids[1] >= self.row_count {
                return Err(VixError::Writer(format!(
                    "terms_v2 pair doc_ids invalid: {:?} (row_count={})",
                    doc_ids, self.row_count
                )));
            }
            if doc_ids[0] < (1 << 31) && (doc_ids[1] - doc_ids[0]) < (1 << 31) {
                PostingSlot::Pair(doc_ids[0], doc_ids[1])
            } else {
                let off = u32::try_from(self.inline_pool.len())
                    .map_err(|_| VixError::Writer("terms_v2 inline_pool > 4 GiB".into()))?;
                encode_inline_deltas(doc_ids, &mut self.inline_pool);
                let len = (self.inline_pool.len() as u32) - off;
                PostingSlot::Inline { offset: off, len }
            }
        } else if n <= TERMS_V2_INLINE_MAX_DOCS {
            if let Some(&first) = doc_ids.first() {
                if first >= self.row_count {
                    return Err(VixError::Writer(format!(
                        "terms_v2 inline doc_id {first} >= row_count {}",
                        self.row_count
                    )));
                }
                let mut prev = first;
                for &id in &doc_ids[1..] {
                    if id <= prev || id >= self.row_count {
                        return Err(VixError::Writer(format!(
                            "terms_v2 inline doc_ids not strictly ascending in 0..{}",
                            self.row_count
                        )));
                    }
                    prev = id;
                }
            }
            let off = u32::try_from(self.inline_pool.len())
                .map_err(|_| VixError::Writer("terms_v2 inline_pool > 4 GiB".into()))?;
            encode_inline_deltas(doc_ids, &mut self.inline_pool);
            let len = (self.inline_pool.len() as u32) - off;
            PostingSlot::Inline { offset: off, len }
        } else {
            let encoded = super::postings_v2::encode_posting_v2(doc_ids, self.row_count)?;
            let offset = self.plist_blob.len() as u64;
            if (encoded.len() as u64) < PLIST_LEN_SENTINEL {
                self.plist_blob.extend_from_slice(&encoded);
                PostingSlot::ExternalPlist {
                    offset,
                    len: Some(encoded.len() as u32),
                }
            } else {
                let enc_len = u32::try_from(encoded.len())
                    .map_err(|_| VixError::Writer("terms_v2 single plist > 4 GiB".into()))?;
                self.plist_blob.extend_from_slice(&enc_len.to_le_bytes());
                self.plist_blob.extend_from_slice(&encoded);
                PostingSlot::ExternalPlist { offset, len: None }
            }
        };

        self.doc_counts.push(n as u32);
        self.slots.push(slot);
        Ok(())
    }

    pub fn into_part(self) -> TermsV2Part {
        TermsV2Part {
            doc_counts: self.doc_counts,
            slots: self.slots,
            inline_pool: self.inline_pool,
            plist_blob: self.plist_blob,
        }
    }
}

/// Stitch one or more [`TermsV2Part`]s into `(terms_v2_bytes, terms_dir_v2_zstd_bytes,
/// plist_v2_bytes)`.
pub fn stitch_terms_v2_parts(parts: Vec<TermsV2Part>) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    struct PendingBlock {
        counts: Vec<u32>,
        slots: Vec<u64>,
        inline: Vec<u8>,
    }
    struct EncodedBlock {
        dc_bytes: Vec<u8>,
        slot_bytes: Vec<u8>,
        raw_len: u32,
        count: u16,
        flags: u8,
    }

    let encode_block =
        |block: &PendingBlock, compressor: &mut Compressor<'static>| -> Result<EncodedBlock> {
            let count = block.counts.len() as u16;
            let dc_bytes = encode_doc_count_block(&block.counts);
            let mut raw = Vec::with_capacity(block.slots.len() * 8 + block.inline.len());
            for &s in &block.slots {
                raw.extend_from_slice(&s.to_le_bytes());
            }
            raw.extend_from_slice(&block.inline);
            let raw_len = u32::try_from(raw.len())
                .map_err(|_| VixError::Writer("terms_v2 slot block > 4 GiB".into()))?;
            let comp = compressor
                .compress(&raw)
                .map_err(|e| VixError::Writer(format!("terms_v2 slot zstd: {e}")))?;
            let (flags, slot_bytes) = if comp.len() * 100 < raw.len() * 90 {
                (SLOT_BLOCK_FLAG_ZSTD, comp)
            } else {
                (0u8, raw)
            };
            let _ = u32::try_from(slot_bytes.len())
                .map_err(|_| VixError::Writer("terms_v2 encoded slot block > 4 GiB".into()))?;
            Ok(EncodedBlock {
                dc_bytes,
                slot_bytes,
                raw_len,
                count,
                flags,
            })
        };

    let total_plist: usize = parts.iter().map(|p| p.plist_blob.len()).sum();
    let mut plist_blob = Vec::with_capacity(total_plist);
    let total_terms_hint: usize = parts.iter().map(|p| p.doc_counts.len()).sum();
    let mut pending_blocks: Vec<PendingBlock> =
        Vec::with_capacity(total_terms_hint.div_ceil(TERMS_V2_BLOCK_ORDINALS));
    let mut cur_counts: Vec<u32> = Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS);
    let mut cur_slots: Vec<u64> = Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS);
    let mut cur_inline: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut term_count = 0u32;

    for part in parts {
        let plist_base = plist_blob.len() as u64;
        plist_blob.extend_from_slice(&part.plist_blob);
        for (&dc, &slot) in part.doc_counts.iter().zip(part.slots.iter()) {
            let rebased = match slot {
                PostingSlot::Inline { offset, len } => {
                    let s = offset as usize;
                    let e = s + len as usize;
                    let new_off = u32::try_from(cur_inline.len())
                        .map_err(|_| VixError::Writer("terms_v2 block inline > 4 GiB".into()))?;
                    cur_inline.extend_from_slice(&part.inline_pool[s..e]);
                    PostingSlot::Inline {
                        offset: new_off,
                        len,
                    }
                }
                PostingSlot::ExternalPlist { offset, len } => PostingSlot::ExternalPlist {
                    offset: offset
                        .checked_add(plist_base)
                        .ok_or_else(|| VixError::Writer("plist_v2 offset overflow".into()))?,
                    len,
                },
                other => other,
            };
            cur_counts.push(dc);
            cur_slots.push(rebased.encode()?);
            term_count = term_count
                .checked_add(1)
                .ok_or_else(|| VixError::Writer("terms_v2 term_count > u32::MAX".into()))?;
            if cur_counts.len() >= TERMS_V2_BLOCK_ORDINALS {
                pending_blocks.push(PendingBlock {
                    counts: std::mem::replace(
                        &mut cur_counts,
                        Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS),
                    ),
                    slots: std::mem::replace(
                        &mut cur_slots,
                        Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS),
                    ),
                    inline: std::mem::replace(&mut cur_inline, Vec::with_capacity(16 * 1024)),
                });
            }
        }
    }
    if !cur_counts.is_empty() {
        pending_blocks.push(PendingBlock {
            counts: cur_counts,
            slots: cur_slots,
            inline: cur_inline,
        });
    }

    if term_count == 0 {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }

    let max_threads = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .min(8);
    let workers = if pending_blocks.len() >= 2 && max_threads > 1 {
        max_threads.min(pending_blocks.len())
    } else {
        1
    };

    let encoded_blocks: Vec<EncodedBlock> = if workers <= 1 {
        let mut compressor = Compressor::new(VXI_V2_ZSTD_LEVEL)
            .map_err(|e| VixError::Writer(format!("terms_v2 stitch zstd init: {e}")))?;
        let mut out = Vec::with_capacity(pending_blocks.len());
        for b in &pending_blocks {
            out.push(encode_block(b, &mut compressor)?);
        }
        out
    } else {
        let chunk_size = pending_blocks.len().div_ceil(workers);
        let mut chunks_iter = pending_blocks.chunks(chunk_size);
        let first_chunk = chunks_iter.next().unwrap_or(&[]);
        std::thread::scope(|scope| -> Result<Vec<EncodedBlock>> {
            let mut handles = Vec::with_capacity(workers - 1);
            for chunk in chunks_iter {
                handles.push(scope.spawn(move || -> Result<Vec<EncodedBlock>> {
                    let mut compressor = Compressor::new(VXI_V2_ZSTD_LEVEL)
                        .map_err(|e| VixError::Writer(format!("terms_v2 stitch zstd init: {e}")))?;
                    let mut out = Vec::with_capacity(chunk.len());
                    for b in chunk {
                        out.push(encode_block(b, &mut compressor)?);
                    }
                    Ok(out)
                }));
            }
            let mut all = Vec::with_capacity(pending_blocks.len());
            let mut compressor = Compressor::new(VXI_V2_ZSTD_LEVEL)
                .map_err(|e| VixError::Writer(format!("terms_v2 stitch zstd init: {e}")))?;
            for b in first_chunk {
                all.push(encode_block(b, &mut compressor)?);
            }
            for h in handles {
                let part = h
                    .join()
                    .map_err(|_| VixError::Writer("terms_v2 stitch worker panicked".into()))??;
                all.extend(part);
            }
            Ok(all)
        })?
    };

    let total_terms_bytes: usize = encoded_blocks
        .iter()
        .map(|b| b.dc_bytes.len() + b.slot_bytes.len())
        .sum();
    let mut terms_blob = Vec::with_capacity(total_terms_bytes);
    let mut doc_count_blocks = Vec::with_capacity(encoded_blocks.len());
    let mut slot_blocks = Vec::with_capacity(encoded_blocks.len());
    for eb in encoded_blocks {
        let dc_off = terms_blob.len() as u64;
        terms_blob.extend_from_slice(&eb.dc_bytes);
        doc_count_blocks.push(DocCountBlockMeta {
            offset: dc_off,
            len: eb.dc_bytes.len() as u32,
            count: eb.count,
        });
        let sl_off = terms_blob.len() as u64;
        let comp_len = eb.slot_bytes.len() as u32;
        terms_blob.extend_from_slice(&eb.slot_bytes);
        slot_blocks.push(SlotBlockMeta {
            offset: sl_off,
            comp_len,
            raw_len: eb.raw_len,
            count: eb.count,
            flags: eb.flags,
        });
    }

    let dir = TermsV2Dir {
        term_count,
        block_ordinals: TERMS_V2_BLOCK_ORDINALS as u32,
        doc_count_blocks,
        slot_blocks,
    };
    let dir_raw = dir.encode();
    let dir_zstd = zstd::bulk::compress(&dir_raw, VXI_V2_ZSTD_LEVEL)
        .map_err(|e| VixError::Writer(format!("terms_v2 dir zstd: {e}")))?;
    let mut dir_blob = Vec::with_capacity(4 + dir_zstd.len());
    dir_blob.extend_from_slice(&(dir_raw.len() as u32).to_le_bytes());
    dir_blob.extend_from_slice(&dir_zstd);
    Ok((terms_blob, dir_blob, plist_blob))
}

/// Streaming writer assembling `o2-vix-terms-v2` + `o2-vix-terms-dir-v2` + `o2-vix-plist-v2`.
pub struct TermsV2Builder {
    row_count: u32,
    terms_blob: Vec<u8>,
    plist_blob: Vec<u8>,
    doc_count_blocks: Vec<DocCountBlockMeta>,
    slot_blocks: Vec<SlotBlockMeta>,

    cur_counts: Vec<u32>,
    cur_slots: Vec<u64>,
    cur_inline_pool: Vec<u8>,
    term_count: u32,
    compressor: Compressor<'static>,
}

impl TermsV2Builder {
    pub fn new(row_count: u32) -> Result<Self> {
        let compressor = Compressor::new(VXI_V2_ZSTD_LEVEL)
            .map_err(|e| VixError::Writer(format!("terms_v2 zstd init: {e}")))?;
        Ok(Self {
            row_count,
            terms_blob: Vec::new(),
            plist_blob: Vec::new(),
            doc_count_blocks: Vec::new(),
            slot_blocks: Vec::new(),
            cur_counts: Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS),
            cur_slots: Vec::with_capacity(TERMS_V2_BLOCK_ORDINALS),
            cur_inline_pool: Vec::with_capacity(16 * 1024),
            term_count: 0,
            compressor,
        })
    }

    pub fn push_dense_all(&mut self) -> Result<()> {
        self.cur_counts.push(self.row_count);
        self.cur_slots.push(PostingSlot::DenseAll.encode()?);
        self.term_count = self
            .term_count
            .checked_add(1)
            .ok_or_else(|| VixError::Writer("terms_v2 term_count > u32::MAX".into()))?;
        if self.cur_counts.len() >= TERMS_V2_BLOCK_ORDINALS {
            self.flush_block()?;
        }
        Ok(())
    }

    pub fn push_term_postings(&mut self, doc_ids: &[u32]) -> Result<()> {
        let n = doc_ids.len();
        if self.row_count > 0 && n > self.row_count as usize {
            return Err(VixError::Writer(format!(
                "terms_v2 doc_count {n} exceeds row_count {}",
                self.row_count
            )));
        }
        let slot = if self.row_count > 0 && n == self.row_count as usize {
            PostingSlot::DenseAll
        } else if n == 1 {
            if doc_ids[0] >= self.row_count {
                return Err(VixError::Writer(format!(
                    "terms_v2 doc_id {} >= row_count {}",
                    doc_ids[0], self.row_count
                )));
            }
            PostingSlot::Single(doc_ids[0])
        } else if n == 2 {
            if doc_ids[1] <= doc_ids[0] || doc_ids[1] >= self.row_count {
                return Err(VixError::Writer(format!(
                    "terms_v2 pair doc_ids invalid: {:?} (row_count={})",
                    doc_ids, self.row_count
                )));
            }
            if doc_ids[0] < (1 << 31) && (doc_ids[1] - doc_ids[0]) < (1 << 31) {
                PostingSlot::Pair(doc_ids[0], doc_ids[1])
            } else {
                let off = u32::try_from(self.cur_inline_pool.len())
                    .map_err(|_| VixError::Writer("terms_v2 inline_pool > 4 GiB".into()))?;
                encode_inline_deltas(doc_ids, &mut self.cur_inline_pool);
                let len = self.cur_inline_pool.len() as u32 - off;
                PostingSlot::Inline { offset: off, len }
            }
        } else if n <= TERMS_V2_INLINE_MAX_DOCS {
            if let Some(&first) = doc_ids.first() {
                if first >= self.row_count {
                    return Err(VixError::Writer(format!(
                        "terms_v2 inline doc_id {first} >= row_count {}",
                        self.row_count
                    )));
                }
                let mut prev = first;
                for &id in &doc_ids[1..] {
                    if id <= prev || id >= self.row_count {
                        return Err(VixError::Writer(format!(
                            "terms_v2 inline doc_ids not strictly ascending in 0..{}",
                            self.row_count
                        )));
                    }
                    prev = id;
                }
            }
            let off = u32::try_from(self.cur_inline_pool.len())
                .map_err(|_| VixError::Writer("terms_v2 inline_pool > 4 GiB".into()))?;
            encode_inline_deltas(doc_ids, &mut self.cur_inline_pool);
            let len = self.cur_inline_pool.len() as u32 - off;
            PostingSlot::Inline { offset: off, len }
        } else {
            let encoded = super::postings_v2::encode_posting_v2(doc_ids, self.row_count)?;
            let offset = self.plist_blob.len() as u64;
            if (encoded.len() as u64) < PLIST_LEN_SENTINEL {
                self.plist_blob.extend_from_slice(&encoded);
                PostingSlot::ExternalPlist {
                    offset,
                    len: Some(encoded.len() as u32),
                }
            } else {
                let enc_len = u32::try_from(encoded.len())
                    .map_err(|_| VixError::Writer("terms_v2 single plist > 4 GiB".into()))?;
                self.plist_blob.extend_from_slice(&enc_len.to_le_bytes());
                self.plist_blob.extend_from_slice(&encoded);
                PostingSlot::ExternalPlist { offset, len: None }
            }
        };

        self.cur_counts.push(n as u32);
        self.cur_slots.push(slot.encode()?);
        self.term_count = self
            .term_count
            .checked_add(1)
            .ok_or_else(|| VixError::Writer("terms_v2 term_count > u32::MAX".into()))?;
        if self.cur_counts.len() >= TERMS_V2_BLOCK_ORDINALS {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.cur_counts.is_empty() {
            return Ok(());
        }
        let count = self.cur_counts.len() as u16;
        let dc_bytes = encode_doc_count_block(&self.cur_counts);
        let dc_off = self.terms_blob.len() as u64;
        self.terms_blob.extend_from_slice(&dc_bytes);
        self.doc_count_blocks.push(DocCountBlockMeta {
            offset: dc_off,
            len: dc_bytes.len() as u32,
            count,
        });

        let mut raw = Vec::with_capacity(self.cur_slots.len() * 8 + self.cur_inline_pool.len());
        for &s in &self.cur_slots {
            raw.extend_from_slice(&s.to_le_bytes());
        }
        raw.extend_from_slice(&self.cur_inline_pool);
        let raw_len = u32::try_from(raw.len())
            .map_err(|_| VixError::Writer("terms_v2 slot block > 4 GiB".into()))?;
        let sl_off = self.terms_blob.len() as u64;
        let comp = self
            .compressor
            .compress(&raw)
            .map_err(|e| VixError::Writer(format!("terms_v2 slot zstd: {e}")))?;
        let (flags, comp_len) = if comp.len() * 100 < raw.len() * 90 {
            self.terms_blob.extend_from_slice(&comp);
            (SLOT_BLOCK_FLAG_ZSTD, comp.len() as u32)
        } else {
            self.terms_blob.extend_from_slice(&raw);
            (0u8, raw_len)
        };
        self.slot_blocks.push(SlotBlockMeta {
            offset: sl_off,
            comp_len,
            raw_len,
            count,
            flags,
        });

        self.cur_counts.clear();
        self.cur_slots.clear();
        self.cur_inline_pool.clear();
        Ok(())
    }

    /// Finalize into `(terms_v2_payload_bytes, terms_dir_v2_zstd_bytes, plist_v2_bytes)`.
    pub fn finish(mut self) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
        self.flush_block()?;
        if self.term_count == 0 {
            return Ok((Vec::new(), Vec::new(), Vec::new()));
        }
        let dir = TermsV2Dir {
            term_count: self.term_count,
            block_ordinals: TERMS_V2_BLOCK_ORDINALS as u32,
            doc_count_blocks: self.doc_count_blocks,
            slot_blocks: self.slot_blocks,
        };
        let dir_raw = dir.encode();
        let dir_zstd = zstd::bulk::compress(&dir_raw, VXI_V2_ZSTD_LEVEL)
            .map_err(|e| VixError::Writer(format!("terms_v2 dir zstd: {e}")))?;
        let mut dir_blob = Vec::with_capacity(4 + dir_zstd.len());
        dir_blob.extend_from_slice(&(dir_raw.len() as u32).to_le_bytes());
        dir_blob.extend_from_slice(&dir_zstd);
        Ok((self.terms_blob, dir_blob, self.plist_blob))
    }
}
