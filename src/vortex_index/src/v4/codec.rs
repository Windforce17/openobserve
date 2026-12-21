// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Bandwidth-first v4 page & micro-block codecs.
//!
//! Codec selection rules (zero Pco, zero multi-MB Zstd-3):
//! - Numerics: `AllNull` -> `Constant` -> `DeltaBitPackI64` (monotonic / near-monotonic
//!   `i64`, e.g. `_timestamp`, ~33 GB/s @ 4.9x) -> `FoRBitPackI64`/`U64` (bounded integer
//!   span <= u32::MAX, e.g. `status`, `port`, `size`) -> `Zstd1Plain` or `Plain`.
//! - Low/medium-cardinality UTF-8 (`distinct <= 4096` per 8,192-row page): `DictUtf8`
//!   (plain or zstd-1 dictionary + `BitPacker4x` codes) enabling zero-expansion
//!   dictionary-domain filtering and direct integer-indexed `GROUP BY`.
//! - High-cardinality UTF-8: `Zstd1Utf8` (packed `u32` offsets + contiguous UTF-8 byte
//!   buffer + validity bitmap, compressed at `zstd-1`) enabling whole-page SIMD `memmem`
//!   substring pre-filtering before Arrow construction.
//! - Sparse columns (< 5% non-null in a page): `Sparse` wrapper storing `u16` present
//!   positions + inner encoded non-null values.
//! - `_source` / `_original` (`source_v4`): 64-row micro-blocks with per-stripe 64 KiB
//!   trained zstd dictionary at level 1 (`SOURCE_CODEC_ZSTD_DICT = 2`).

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, Int32Array,
        Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, UInt32Array,
        UInt64Array, make_view, new_null_array,
    },
    buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::DataType,
};
use bitpacking::{BitPacker, BitPacker4x};
use memchr::memmem;
use rapidhash::fast::GlobalState;
use std::collections::HashMap;
use zstd::bulk::{Compressor, Decompressor};

use super::{
    DICT_PAGE_MAX_DISTINCT, SPARSE_DENSITY_DEN, SPARSE_DENSITY_NUM,
    meta::{ColDType, StatScalar, truncate_max_str, truncate_min_str},
};
use crate::error::{Result, VixError};

pub const SOURCE_CODEC_RAW: u8 = 0;
pub const SOURCE_CODEC_ZSTD1: u8 = 1;
pub const SOURCE_CODEC_ZSTD1_DICT: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageCodec {
    AllNull = 0,
    Constant = 1,
    Plain = 2,
    DeltaBitPackI64 = 3,
    FoRBitPackI64 = 4,
    FoRBitPackU64 = 5,
    Zstd1Plain = 6,
    DictUtf8 = 7,
    Zstd1Utf8 = 8,
    Sparse = 9,
}

impl PageCodec {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::AllNull),
            1 => Ok(Self::Constant),
            2 => Ok(Self::Plain),
            3 => Ok(Self::DeltaBitPackI64),
            4 => Ok(Self::FoRBitPackI64),
            5 => Ok(Self::FoRBitPackU64),
            6 => Ok(Self::Zstd1Plain),
            7 => Ok(Self::DictUtf8),
            8 => Ok(Self::Zstd1Utf8),
            9 => Ok(Self::Sparse),
            _ => Err(VixError::Malformed(format!("unknown v4 PageCodec {v}"))),
        }
    }
}

/// Output of encoding one 8,192-row page of one column.
pub struct EncodedPage {
    pub bytes: Vec<u8>,
    pub raw_len: u32,
    pub codec: PageCodec,
    pub non_null_count: u16,
    pub min: Option<StatScalar>,
    pub max: Option<StatScalar>,
}

impl EncodedPage {
    #[inline]
    pub(super) fn all_null() -> Self {
        Self {
            bytes: Vec::new(),
            raw_len: 0,
            codec: PageCodec::AllNull,
            non_null_count: 0,
            min: None,
            max: None,
        }
    }

    /// Approximate retained heap + struct bytes for stripe memory budgeting.
    #[inline]
    pub(super) fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.bytes.capacity()
            + self.min.as_ref().map_or(0, StatScalar::heap_bytes)
            + self.max.as_ref().map_or(0, StatScalar::heap_bytes)
    }
}

/// Zero-expansion decoded view of a `DictUtf8` page for direct dict-domain filtering & agg.
pub struct DictPageView {
    pub dict_offsets: Vec<u32>,
    pub dict_data: Vec<u8>,
    /// One `u32` code per row (`u32::MAX` indicates NULL).
    pub codes: Vec<u32>,
    pub row_count: usize,
}

impl DictPageView {
    #[inline]
    pub fn dict_len(&self) -> usize {
        self.dict_offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn dict_value(&self, idx: usize) -> &str {
        let s = self.dict_offsets[idx] as usize;
        let e = self.dict_offsets[idx + 1] as usize;
        // Validated on decode.
        unsafe { std::str::from_utf8_unchecked(&self.dict_data[s..e]) }
    }

    /// Evaluate a predicate once per unique dictionary entry, returning matching local row indices.
    pub fn matching_rows(&self, mut pred: impl FnMut(&str) -> bool) -> Vec<u32> {
        let n_dict = self.dict_len();
        let mut dict_hit = vec![false; n_dict];
        let mut any = false;
        for (i, slot) in dict_hit.iter_mut().enumerate() {
            if pred(self.dict_value(i)) {
                *slot = true;
                any = true;
            }
        }
        if !any {
            return Vec::new();
        }
        let mut rows = Vec::new();
        for (row, &code) in self.codes.iter().enumerate() {
            if code != u32::MAX && dict_hit[code as usize] {
                rows.push(row as u32);
            }
        }
        rows
    }

    /// Direct dict-domain count for equality `value == target` (zero string expansion).
    pub fn count_eq(&self, target: &str) -> u64 {
        let mut target_code = None;
        for i in 0..self.dict_len() {
            if self.dict_value(i) == target {
                target_code = Some(i as u32);
                break;
            }
        }
        let Some(code) = target_code else {
            return 0;
        };
        self.codes.iter().filter(|&&c| c == code).count() as u64
    }

    /// Direct dict-domain `GROUP BY` counts over all non-null rows (or filtered local rows).
    pub fn group_counts(&self, local_rows: Option<&[u32]>) -> Vec<(String, u64)> {
        let n_dict = self.dict_len();
        let mut counts = vec![0u64; n_dict];
        match local_rows {
            None => {
                for &code in &self.codes {
                    if code != u32::MAX {
                        counts[code as usize] += 1;
                    }
                }
            }
            Some(rows) => {
                for &r in rows {
                    let code = self.codes[r as usize];
                    if code != u32::MAX {
                        counts[code as usize] += 1;
                    }
                }
            }
        }
        counts
            .into_iter()
            .enumerate()
            .filter(|(_, c)| *c > 0)
            .map(|(i, c)| (self.dict_value(i).to_string(), c))
            .collect()
    }

    /// Zero-copy conversion of this decoded `DictUtf8` page into an Arrow `StringViewArray`
    /// (`DataType::Utf8View`). All entries > 12 bytes share ONE single dictionary `Buffer`
    /// (zero string-byte duplication across rows!); strings <= 12 bytes are inlined directly
    /// inside the 16-byte views.
    pub fn into_string_view_array(self) -> Result<StringViewArray> {
        let n_dict = self.dict_len();
        let dict_buf = Buffer::from_vec(self.dict_data);
        let dict_slice = dict_buf.as_slice();
        let mut dict_views: Vec<u128> = Vec::with_capacity(n_dict);
        let mut any_external = false;
        for i in 0..n_dict {
            let s = self.dict_offsets[i] as usize;
            let e = self.dict_offsets[i + 1] as usize;
            let entry = dict_slice
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("v4 dict view slice OOB".into()))?;
            if entry.len() > 12 {
                any_external = true;
            }
            dict_views.push(make_view(entry, 0, s as u32));
        }

        let mut views: Vec<u128> = Vec::with_capacity(self.row_count);
        let mut null_builder: Option<arrow::array::BooleanBufferBuilder> = None;
        for (row_idx, &c) in self.codes.iter().enumerate() {
            if c == u32::MAX {
                let nb = null_builder.get_or_insert_with(|| {
                    let mut b = arrow::array::BooleanBufferBuilder::new(self.row_count);
                    b.append_n(row_idx, true);
                    b
                });
                nb.append(false);
                views.push(0u128);
            } else {
                if let Some(nb) = null_builder.as_mut() {
                    nb.append(true);
                }
                views.push(dict_views[c as usize]);
            }
        }
        let nulls = null_builder.map(|mut b| NullBuffer::new(b.finish()));
        let buffers = if any_external {
            vec![dict_buf]
        } else {
            Vec::new()
        };
        // SAFETY: `self.dict_data` was validated as UTF-8 in `decode_dict_utf8_view`,
        // every code was bounds-checked against `n_dict`, and every view was constructed
        // with `arrow::array::make_view` over valid sub-slices of `dict_buf`.
        Ok(unsafe {
            StringViewArray::new_unchecked(ScalarBuffer::from(views), buffers.into(), nulls)
        })
    }

    /// Convert this decoded `DictUtf8` page directly into an Arrow `StringArray`
    /// (`DataType::Utf8`), avoiding an intermediate `StringViewArray` + `CastExpr` copy
    /// when DataFusion's `projected_schema` expects `Utf8`.
    pub fn into_string_array(&self) -> Result<StringArray> {
        let mut total_bytes = 0usize;
        for &c in &self.codes {
            if c != u32::MAX {
                let ci = c as usize;
                total_bytes += (self.dict_offsets[ci + 1] - self.dict_offsets[ci]) as usize;
            }
        }
        if total_bytes > i32::MAX as usize {
            return Err(VixError::Malformed(
                "v4 dict utf8 materialized bytes exceed i32::MAX".into(),
            ));
        }
        let mut offsets: Vec<i32> = Vec::with_capacity(self.row_count + 1);
        offsets.push(0);
        let mut data: Vec<u8> = Vec::with_capacity(total_bytes);
        let mut null_builder: Option<arrow::array::BooleanBufferBuilder> = None;
        for (row_idx, &c) in self.codes.iter().enumerate() {
            if c == u32::MAX {
                let nb = null_builder.get_or_insert_with(|| {
                    let mut b = arrow::array::BooleanBufferBuilder::new(self.row_count);
                    b.append_n(row_idx, true);
                    b
                });
                nb.append(false);
                offsets.push(data.len() as i32);
            } else {
                if let Some(nb) = null_builder.as_mut() {
                    nb.append(true);
                }
                let ci = c as usize;
                let s = self.dict_offsets[ci] as usize;
                let e = self.dict_offsets[ci + 1] as usize;
                data.extend_from_slice(&self.dict_data[s..e]);
                offsets.push(data.len() as i32);
            }
        }
        let nulls = null_builder.map(|mut b| NullBuffer::new(b.finish()));
        // SAFETY: `self.dict_data` is validated UTF-8 and every code was bounds-checked.
        Ok(unsafe {
            StringArray::new_unchecked(
                OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
                Buffer::from_vec(data),
                nulls,
            )
        })
    }

    /// Materialize ONLY `indices` from this `DictUtf8` page directly into a `StringArray`,
    /// skipping full 8,192-row expansion + `arrow::compute::take` for sparse selections.
    pub fn take_string_array(&self, indices: &[u32]) -> Result<StringArray> {
        let mut total_bytes = 0usize;
        for &r in indices {
            let ri = r as usize;
            if ri >= self.row_count {
                return Err(VixError::Malformed("v4 dict take index OOB".into()));
            }
            let c = self.codes[ri];
            if c != u32::MAX {
                let ci = c as usize;
                total_bytes += (self.dict_offsets[ci + 1] - self.dict_offsets[ci]) as usize;
            }
        }
        if total_bytes > i32::MAX as usize {
            return Err(VixError::Malformed(
                "v4 dict take utf8 bytes exceed i32::MAX".into(),
            ));
        }
        let mut offsets: Vec<i32> = Vec::with_capacity(indices.len() + 1);
        offsets.push(0);
        let mut data: Vec<u8> = Vec::with_capacity(total_bytes);
        let mut null_builder: Option<arrow::array::BooleanBufferBuilder> = None;
        for (out_idx, &r) in indices.iter().enumerate() {
            let c = self.codes[r as usize];
            if c == u32::MAX {
                let nb = null_builder.get_or_insert_with(|| {
                    let mut b = arrow::array::BooleanBufferBuilder::new(indices.len());
                    b.append_n(out_idx, true);
                    b
                });
                nb.append(false);
                offsets.push(data.len() as i32);
            } else {
                if let Some(nb) = null_builder.as_mut() {
                    nb.append(true);
                }
                let ci = c as usize;
                let s = self.dict_offsets[ci] as usize;
                let e = self.dict_offsets[ci + 1] as usize;
                data.extend_from_slice(&self.dict_data[s..e]);
                offsets.push(data.len() as i32);
            }
        }
        let nulls = null_builder.map(|mut b| NullBuffer::new(b.finish()));
        Ok(unsafe {
            StringArray::new_unchecked(
                OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
                Buffer::from_vec(data),
                nulls,
            )
        })
    }

    /// Materialize ONLY `indices` from this `DictUtf8` page directly into a `StringViewArray`.
    pub fn take_string_view_array(self, indices: &[u32]) -> Result<StringViewArray> {
        let mut builder = arrow::array::StringViewBuilder::with_capacity(indices.len());
        for &r in indices {
            let ri = r as usize;
            if ri >= self.row_count {
                return Err(VixError::Malformed("v4 dict view take index OOB".into()));
            }
            let c = self.codes[ri];
            if c == u32::MAX {
                builder.append_null();
            } else {
                builder.append_value(self.dict_value(c as usize));
            }
        }
        Ok(builder.finish())
    }
}

/// Result of whole-page SIMD string matching without building Arrow arrays.
pub enum StringPageMatch {
    /// Zero rows in this 8,192-row page matched (skipped in microseconds!).
    None,
    /// Local row offsets `0..row_count` that matched.
    Rows(Vec<u32>),
}

// ─── BitPacker4x helpers ────────────────────────────────────────────────────

const BP_BLOCK: usize = BitPacker4x::BLOCK_LEN; // 128

fn bitpack_u32_slice(values: &[u32], out: &mut Vec<u8>) {
    let packer = BitPacker4x::new();
    let full = values.len() / BP_BLOCK;
    for chunk in values[..full * BP_BLOCK].chunks_exact(BP_BLOCK) {
        let bw = packer.num_bits(chunk);
        out.push(bw);
        if bw > 0 {
            let len = bw as usize * BP_BLOCK / 8;
            let start = out.len();
            out.resize(start + len, 0);
            packer.compress(chunk, &mut out[start..], bw);
        }
    }
    let rem = &values[full * BP_BLOCK..];
    if !rem.is_empty() {
        let mut padded = [0u32; BP_BLOCK];
        padded[..rem.len()].copy_from_slice(rem);
        let bw = packer.num_bits(&padded);
        out.push(bw);
        if bw > 0 {
            let len = bw as usize * BP_BLOCK / 8;
            let start = out.len();
            out.resize(start + len, 0);
            packer.compress(&padded, &mut out[start..], bw);
        }
    }
}

fn bitunpack_u32_slice(buf: &[u8], count: usize, pos: &mut usize) -> Result<Vec<u32>> {
    let packer = BitPacker4x::new();
    let mut out = vec![0u32; count];
    let full = count / BP_BLOCK;
    for b in 0..full {
        let bw = *buf
            .get(*pos)
            .ok_or_else(|| VixError::Malformed("v4 bitpack truncated bw".into()))?;
        *pos += 1;
        if bw > 32 {
            return Err(VixError::Malformed(format!("v4 bitpack bw {bw} > 32")));
        }
        let dst = &mut out[b * BP_BLOCK..(b + 1) * BP_BLOCK];
        if bw == 0 {
            dst.fill(0);
        } else {
            let len = bw as usize * BP_BLOCK / 8;
            let src = buf
                .get(*pos..*pos + len)
                .ok_or_else(|| VixError::Malformed("v4 bitpack truncated data".into()))?;
            packer.decompress(src, dst, bw);
            *pos += len;
        }
    }
    let rem = count % BP_BLOCK;
    if rem > 0 {
        let bw = *buf
            .get(*pos)
            .ok_or_else(|| VixError::Malformed("v4 bitpack tail bw truncated".into()))?;
        *pos += 1;
        if bw > 32 {
            return Err(VixError::Malformed(format!("v4 bitpack tail bw {bw} > 32")));
        }
        let mut tmp = [0u32; BP_BLOCK];
        if bw > 0 {
            let len = bw as usize * BP_BLOCK / 8;
            let src = buf
                .get(*pos..*pos + len)
                .ok_or_else(|| VixError::Malformed("v4 bitpack tail data truncated".into()))?;
            packer.decompress(src, &mut tmp, bw);
            *pos += len;
        }
        out[full * BP_BLOCK..].copy_from_slice(&tmp[..rem]);
    }
    Ok(out)
}

fn encode_validity(array: &dyn Array, out: &mut Vec<u8>) -> bool {
    if array.null_count() == 0 {
        out.push(0); // all valid
        return false;
    }
    out.push(1); // raw bitset follows
    let n = array.len();
    let nbytes = n.div_ceil(8);
    let start = out.len();
    out.resize(start + nbytes, 0);
    if let Some(nulls) = array.nulls() {
        for i in 0..n {
            if nulls.is_valid(i) {
                out[start + (i >> 3)] |= 1u8 << (i & 7);
            }
        }
    }
    true
}

fn decode_validity(buf: &[u8], len: usize, pos: &mut usize) -> Result<Option<NullBuffer>> {
    let flag = *buf
        .get(*pos)
        .ok_or_else(|| VixError::Malformed("v4 validity flag truncated".into()))?;
    *pos += 1;
    match flag {
        0 => Ok(None),
        1 => {
            let nbytes = len.div_ceil(8);
            let raw = buf
                .get(*pos..*pos + nbytes)
                .ok_or_else(|| VixError::Malformed("v4 validity bitmap truncated".into()))?;
            *pos += nbytes;
            let arrow_buf = Buffer::from_slice_ref(raw);
            Ok(Some(NullBuffer::new(arrow::buffer::BooleanBuffer::new(
                arrow_buf, 0, len,
            ))))
        }
        _ => Err(VixError::Malformed(format!(
            "v4 invalid validity flag {flag}"
        ))),
    }
}

// ─── Column Page Encoder ────────────────────────────────────────────────────

/// Per-worker reusable zstd context and output scratch buffer for page encoding.
/// Compressing into `zstd_buf` and copying exact-sized bytes prevents `EncodedPage.bytes`
/// from retaining `compress_bound(raw_len)` excess capacity across an entire stripe and
/// avoids allocating a throwaway Vec when `finish_plain_or_zstd1` falls back to `Plain`.
#[derive(Default)]
pub(super) struct PageEncodeScratch {
    compressor: Option<Compressor<'static>>,
    zstd_buf: Vec<u8>,
}

const MAX_RETAINED_ZSTD_SCRATCH_BYTES: usize = 4 * 1024 * 1024;

fn compress_zstd_into_scratch<'a>(
    data: &[u8],
    zstd_level: i32,
    scratch: &'a mut PageEncodeScratch,
) -> Result<&'a [u8]> {
    let comp = match scratch.compressor.as_mut() {
        Some(c) => c,
        None => scratch.compressor.insert(
            Compressor::new(zstd_level)
                .map_err(|e| VixError::Writer(format!("v4 zstd init: {e}")))?,
        ),
    };
    let bound = zstd::zstd_safe::compress_bound(data.len());
    scratch.zstd_buf.clear();
    if scratch.zstd_buf.capacity() < bound {
        // `len == 0` after `clear()`, so `reserve(bound)` guarantees `capacity >= bound`.
        scratch.zstd_buf.reserve(bound);
    }
    comp.compress_to_buffer(data, &mut scratch.zstd_buf)
        .map_err(|e| VixError::Writer(format!("v4 zstd1: {e}")))?;
    Ok(scratch.zstd_buf.as_slice())
}

fn finish_zstd_scratch(scratch: &mut PageEncodeScratch) {
    if scratch.zstd_buf.capacity() > MAX_RETAINED_ZSTD_SCRATCH_BYTES {
        scratch.zstd_buf = Vec::new();
    }
}

fn compress_zstd(data: &[u8], zstd_level: i32, scratch: &mut PageEncodeScratch) -> Result<Vec<u8>> {
    let out = compress_zstd_into_scratch(data, zstd_level, scratch)?.to_vec();
    finish_zstd_scratch(scratch);
    Ok(out)
}

pub fn encode_column_page(
    array: &ArrayRef,
    dtype: ColDType,
    zstd_level: i32,
) -> Result<EncodedPage> {
    let mut scratch = PageEncodeScratch::default();
    encode_column_page_with_scratch(array, dtype, zstd_level, &mut scratch)
}

pub(super) fn encode_column_page_with_scratch(
    array: &ArrayRef,
    dtype: ColDType,
    zstd_level: i32,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let null_count = array.null_count();
    let non_null = n.saturating_sub(null_count);
    let non_null_u16 = u16::try_from(non_null)
        .map_err(|_| VixError::Malformed(format!("v4 page rows {n} exceeds u16::MAX")))?;

    if non_null == 0 {
        return Ok(EncodedPage::all_null());
    }

    // Sparse wrapper when < 5% of rows are non-null and n >= 256.
    if n >= 256 && non_null * SPARSE_DENSITY_DEN < n * SPARSE_DENSITY_NUM {
        return encode_sparse_page(array, dtype, zstd_level, non_null_u16, scratch);
    }

    match dtype {
        ColDType::Int64 | ColDType::Int32 => {
            encode_i64_page(array, dtype, zstd_level, non_null_u16, scratch)
        }
        ColDType::UInt64 | ColDType::UInt32 => {
            encode_u64_page(array, dtype, zstd_level, non_null_u16, scratch)
        }
        ColDType::Float64 | ColDType::Float32 => {
            encode_f64_page(array, dtype, zstd_level, non_null_u16, scratch)
        }
        ColDType::Boolean => encode_bool_page(array, non_null_u16),
        ColDType::Utf8 => encode_utf8_page(array, zstd_level, non_null_u16, scratch),
        ColDType::Binary => encode_binary_page(array, zstd_level, non_null_u16, scratch),
    }
}

fn encode_sparse_page(
    array: &ArrayRef,
    dtype: ColDType,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let mut indices = Vec::with_capacity(non_null_u16 as usize);
    for i in 0..n {
        if !array.is_null(i) {
            indices.push(i as u32);
        }
    }
    let idx_arr = UInt32Array::from(indices.clone());
    let compact = arrow::compute::take(array.as_ref(), &idx_arr, None)
        .map_err(|e| VixError::Writer(format!("v4 sparse take: {e}")))?;
    // Encode the dense non-null values using the normal page encoder (never recurses
    // because null_count == 0).
    let inner = encode_column_page_with_scratch(&compact, dtype, zstd_level, scratch)?;
    let mut out = Vec::with_capacity(8 + indices.len() * 2 + inner.bytes.len());
    out.extend_from_slice(&(indices.len() as u32).to_le_bytes());
    out.push(inner.codec as u8);
    out.extend_from_slice(&inner.raw_len.to_le_bytes());
    for idx in &indices {
        out.extend_from_slice(&(*idx as u16).to_le_bytes());
    }
    out.extend_from_slice(&inner.bytes);
    Ok(EncodedPage {
        raw_len: inner.raw_len.saturating_add((indices.len() * 2) as u32),
        bytes: out,
        codec: PageCodec::Sparse,
        non_null_count: non_null_u16,
        min: inner.min,
        max: inner.max,
    })
}

fn extract_i64_values(array: &ArrayRef) -> Result<Vec<i64>> {
    let n = array.len();
    let mut vals = vec![0i64; n];
    if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    } else if let Some(a) = array.as_any().downcast_ref::<Int32Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = i64::from(a.value(i));
            }
        }
    } else {
        let casted = arrow::compute::cast(array.as_ref(), &DataType::Int64)
            .map_err(|e| VixError::Writer(format!("v4 cast i64: {e}")))?;
        let a = casted
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| VixError::Writer("v4 cast i64 failed".into()))?;
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    }
    Ok(vals)
}

fn encode_i64_page(
    array: &ArrayRef,
    dtype: ColDType,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let vals = extract_i64_values(array)?;
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    for (i, &v) in vals.iter().enumerate() {
        if !array.is_null(i) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
        }
    }
    let raw_len = (n * 8) as u32;

    // 1. Constant (all non-null values identical)
    if min_v == max_v {
        let mut out = Vec::with_capacity(16 + n.div_ceil(8));
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&min_v.to_le_bytes());
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::Constant,
            non_null_count: non_null_u16,
            min: Some(StatScalar::I64(min_v)),
            max: Some(StatScalar::I64(max_v)),
        });
    }

    // 2. Monotonic Delta+BitPack (ascending or descending, no nulls) — 33 GB/s on timestamps!
    if array.null_count() == 0 && n >= 2 {
        let mut asc = true;
        let mut desc = true;
        for w in vals.windows(2) {
            let d = w[1].wrapping_sub(w[0]);
            if w[1] < w[0] || (d as u64) > u64::from(u32::MAX) {
                asc = false;
            }
            let rd = w[0].wrapping_sub(w[1]);
            if w[0] < w[1] || (rd as u64) > u64::from(u32::MAX) {
                desc = false;
            }
            if !asc && !desc {
                break;
            }
        }
        if asc || desc {
            let mut deltas = Vec::with_capacity(n);
            deltas.push(0u32);
            let mut prev = vals[0];
            for &v in &vals[1..] {
                let d = if asc { v - prev } else { prev - v } as u32;
                deltas.push(d);
                prev = v;
            }
            let mut out = Vec::with_capacity(16 + n * 2);
            out.push(if asc { 0 } else { 1 });
            out.extend_from_slice(&vals[0].to_le_bytes());
            bitpack_u32_slice(&deltas, &mut out);
            return Ok(EncodedPage {
                bytes: out,
                raw_len,
                codec: PageCodec::DeltaBitPackI64,
                non_null_count: non_null_u16,
                min: Some(StatScalar::I64(min_v)),
                max: Some(StatScalar::I64(max_v)),
            });
        }
    }

    // 3. FoR + BitPack when span fits in u32 (status codes, ports, sizes, latencies)
    let span = (max_v as i128) - (min_v as i128);
    if span >= 0 && span <= i128::from(u32::MAX) {
        let mut offsets = Vec::with_capacity(n);
        for (i, &v) in vals.iter().enumerate() {
            offsets.push(if array.is_null(i) {
                0u32
            } else {
                (v - min_v) as u32
            });
        }
        let mut out = Vec::with_capacity(16 + n.div_ceil(8) + n * 2);
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&min_v.to_le_bytes());
        bitpack_u32_slice(&offsets, &mut out);
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::FoRBitPackI64,
            non_null_count: non_null_u16,
            min: Some(StatScalar::I64(min_v)),
            max: Some(StatScalar::I64(max_v)),
        });
    }

    // 4. Plain or Zstd-1 fallback for arbitrary 64-bit spread
    let _ = dtype;
    let mut raw_buf = Vec::with_capacity(1 + n.div_ceil(8) + n * 8);
    encode_validity(array.as_ref(), &mut raw_buf);
    for v in &vals {
        raw_buf.extend_from_slice(&v.to_le_bytes());
    }
    finish_plain_or_zstd1(
        raw_buf,
        raw_len,
        zstd_level,
        non_null_u16,
        Some(StatScalar::I64(min_v)),
        Some(StatScalar::I64(max_v)),
        scratch,
    )
}

fn encode_u64_page(
    array: &ArrayRef,
    _dtype: ColDType,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let mut vals = vec![0u64; n];
    if let Some(a) = array.as_any().downcast_ref::<UInt64Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    } else if let Some(a) = array.as_any().downcast_ref::<UInt32Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = u64::from(a.value(i));
            }
        }
    } else {
        let casted = arrow::compute::cast(array.as_ref(), &DataType::UInt64)
            .map_err(|e| VixError::Writer(format!("v4 cast u64: {e}")))?;
        let a = casted
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| VixError::Writer("v4 cast u64 failed".into()))?;
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    }
    let mut min_v = u64::MAX;
    let mut max_v = u64::MIN;
    for (i, &v) in vals.iter().enumerate() {
        if !array.is_null(i) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
        }
    }
    let raw_len = (n * 8) as u32;
    if min_v == max_v {
        let mut out = Vec::with_capacity(16 + n.div_ceil(8));
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&min_v.to_le_bytes());
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::Constant,
            non_null_count: non_null_u16,
            min: Some(StatScalar::U64(min_v)),
            max: Some(StatScalar::U64(max_v)),
        });
    }
    if max_v - min_v <= u64::from(u32::MAX) {
        let mut offsets = Vec::with_capacity(n);
        for (i, &v) in vals.iter().enumerate() {
            offsets.push(if array.is_null(i) {
                0u32
            } else {
                (v - min_v) as u32
            });
        }
        let mut out = Vec::with_capacity(16 + n.div_ceil(8) + n * 2);
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&min_v.to_le_bytes());
        bitpack_u32_slice(&offsets, &mut out);
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::FoRBitPackU64,
            non_null_count: non_null_u16,
            min: Some(StatScalar::U64(min_v)),
            max: Some(StatScalar::U64(max_v)),
        });
    }
    let mut raw_buf = Vec::with_capacity(1 + n.div_ceil(8) + n * 8);
    encode_validity(array.as_ref(), &mut raw_buf);
    for v in &vals {
        raw_buf.extend_from_slice(&v.to_le_bytes());
    }
    finish_plain_or_zstd1(
        raw_buf,
        raw_len,
        zstd_level,
        non_null_u16,
        Some(StatScalar::U64(min_v)),
        Some(StatScalar::U64(max_v)),
        scratch,
    )
}

fn encode_f64_page(
    array: &ArrayRef,
    _dtype: ColDType,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let mut vals = vec![0.0f64; n];
    if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    } else if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = f64::from(a.value(i));
            }
        }
    } else {
        let casted = arrow::compute::cast(array.as_ref(), &DataType::Float64)
            .map_err(|e| VixError::Writer(format!("v4 cast f64: {e}")))?;
        let a = casted
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| VixError::Writer("v4 cast f64 failed".into()))?;
        for (i, dst) in vals.iter_mut().enumerate() {
            if a.is_valid(i) {
                *dst = a.value(i);
            }
        }
    }
    let mut min_v: Option<f64> = None;
    let mut max_v: Option<f64> = None;
    let mut has_nan = false;
    for (i, &v) in vals.iter().enumerate() {
        if !array.is_null(i) {
            if v.is_nan() {
                has_nan = true;
            } else {
                min_v = Some(min_v.map_or(v, |m| m.min(v)));
                max_v = Some(max_v.map_or(v, |m| m.max(v)));
            }
        }
    }
    let raw_len = (n * 8) as u32;
    if !has_nan && min_v.is_some() && min_v == max_v {
        let v = min_v.unwrap();
        let mut out = Vec::with_capacity(16 + n.div_ceil(8));
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&v.to_le_bytes());
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::Constant,
            non_null_count: non_null_u16,
            min: Some(StatScalar::F64(v)),
            max: Some(StatScalar::F64(v)),
        });
    }
    let mut raw_buf = Vec::with_capacity(1 + n.div_ceil(8) + n * 8);
    encode_validity(array.as_ref(), &mut raw_buf);
    for v in &vals {
        raw_buf.extend_from_slice(&v.to_le_bytes());
    }
    finish_plain_or_zstd1(
        raw_buf,
        raw_len,
        zstd_level,
        non_null_u16,
        min_v.map(StatScalar::F64),
        max_v.map(StatScalar::F64),
        scratch,
    )
}

fn encode_bool_page(array: &ArrayRef, non_null_u16: u16) -> Result<EncodedPage> {
    let a = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| VixError::Writer("v4 expected BooleanArray".into()))?;
    let n = a.len();
    let mut any_true = false;
    let mut any_false = false;
    for i in 0..n {
        if a.is_valid(i) {
            if a.value(i) {
                any_true = true;
            } else {
                any_false = true;
            }
        }
    }
    let min_b = !any_false;
    let max_b = any_true;
    let raw_len = n.div_ceil(8) as u32;
    if min_b == max_b {
        let mut out = Vec::with_capacity(2 + n.div_ceil(8));
        encode_validity(array.as_ref(), &mut out);
        out.push(u8::from(min_b));
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::Constant,
            non_null_count: non_null_u16,
            min: Some(StatScalar::Bool(min_b)),
            max: Some(StatScalar::Bool(max_b)),
        });
    }
    let mut out = Vec::with_capacity(1 + n.div_ceil(8) * 2);
    encode_validity(array.as_ref(), &mut out);
    let start = out.len();
    out.resize(start + n.div_ceil(8), 0);
    for i in 0..n {
        if a.is_valid(i) && a.value(i) {
            out[start + (i >> 3)] |= 1u8 << (i & 7);
        }
    }
    Ok(EncodedPage {
        bytes: out,
        raw_len,
        codec: PageCodec::Plain,
        non_null_count: non_null_u16,
        min: Some(StatScalar::Bool(min_b)),
        max: Some(StatScalar::Bool(max_b)),
    })
}

fn get_str_value(array: &ArrayRef, i: usize) -> Option<&str> {
    if array.is_null(i) {
        return None;
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        Some(a.value(i))
    } else if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        Some(a.value(i))
    } else if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        Some(a.value(i))
    } else {
        None
    }
}

fn encode_utf8_page(
    array: &ArrayRef,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let mut min_s: Option<&str> = None;
    let mut max_s: Option<&str> = None;
    let mut total_str_bytes = 0usize;

    // Try dictionary encoding up to DICT_PAGE_MAX_DISTINCT unique values.
    let mut dict_map: HashMap<&str, u32, GlobalState> =
        HashMap::with_capacity_and_hasher(256, GlobalState::default());
    let mut dict_vals: Vec<&str> = Vec::with_capacity(256);
    let mut codes: Vec<u32> = Vec::with_capacity(n);
    let mut dict_ok = true;

    for i in 0..n {
        if let Some(s) = get_str_value(array, i) {
            total_str_bytes += s.len();
            min_s = Some(min_s.map_or(s, |m| if s < m { s } else { m }));
            max_s = Some(max_s.map_or(s, |m| if s > m { s } else { m }));
            if dict_ok {
                if let Some(&code) = dict_map.get(s) {
                    codes.push(code);
                } else if dict_vals.len() < DICT_PAGE_MAX_DISTINCT {
                    let code = dict_vals.len() as u32;
                    dict_map.insert(s, code);
                    dict_vals.push(s);
                    codes.push(code);
                } else {
                    dict_ok = false;
                }
            }
        } else if dict_ok {
            codes.push(0);
        }
    }

    let stat_min = min_s.map(|s| StatScalar::Str(truncate_min_str(s)));
    let stat_max = max_s.and_then(truncate_max_str).map(StatScalar::Str);
    let raw_len = u32::try_from(total_str_bytes.saturating_add((n + 1) * 4)).unwrap_or(u32::MAX);

    // 1. Constant string
    if dict_ok && dict_vals.len() == 1 {
        let s = dict_vals[0];
        let mut out = Vec::with_capacity(8 + n.div_ceil(8) + s.len());
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&(s.len() as u32).to_le_bytes());
        out.extend_from_slice(s.as_bytes());
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::Constant,
            non_null_count: non_null_u16,
            min: stat_min,
            max: stat_max,
        });
    }

    // 2. DictUtf8 when distinct <= DICT_PAGE_MAX_DISTINCT and distinct <= 65% of non-null rows
    if dict_ok && dict_vals.len() * 20 <= (non_null_u16 as usize) * 13 {
        let dict_payload_len: usize = dict_vals.iter().map(|s| s.len()).sum();
        let mut dict_raw = Vec::with_capacity((dict_vals.len() + 1) * 4 + dict_payload_len);
        let mut off = 0u32;
        dict_raw.extend_from_slice(&off.to_le_bytes());
        for s in &dict_vals {
            off = off
                .checked_add(s.len() as u32)
                .ok_or_else(|| VixError::Writer("v4 dict payload exceeds u32".into()))?;
            dict_raw.extend_from_slice(&off.to_le_bytes());
        }
        for s in &dict_vals {
            dict_raw.extend_from_slice(s.as_bytes());
        }

        // Compress dictionary payload with zstd-1 only if > 4 KiB and it shrinks >= 15%.
        let (dict_compressed, dict_bytes) = if dict_raw.len() > 4096 {
            let c_slice = compress_zstd_into_scratch(&dict_raw, zstd_level, scratch)?;
            if c_slice.len() * 100 < dict_raw.len() * 85 {
                let c = c_slice.to_vec();
                finish_zstd_scratch(scratch);
                (true, c)
            } else {
                finish_zstd_scratch(scratch);
                (false, dict_raw.clone())
            }
        } else {
            (false, dict_raw.clone())
        };

        let mut out = Vec::with_capacity(16 + n.div_ceil(8) + dict_bytes.len() + n * 2);
        encode_validity(array.as_ref(), &mut out);
        out.extend_from_slice(&(dict_vals.len() as u32).to_le_bytes());
        out.push(u8::from(dict_compressed));
        out.extend_from_slice(&(dict_raw.len() as u32).to_le_bytes());
        out.extend_from_slice(&(dict_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&dict_bytes);
        bitpack_u32_slice(&codes, &mut out);
        return Ok(EncodedPage {
            bytes: out,
            raw_len,
            codec: PageCodec::DictUtf8,
            non_null_count: non_null_u16,
            min: stat_min,
            max: stat_max,
        });
    }

    // 3. Zstd1Utf8: contiguous offsets + raw UTF-8 byte slab, zstd-1 compressed!
    // Layout before compression:
    //   [validity_flag + optional bitmap][u32 offsets[n+1]][contiguous UTF-8 data]
    let mut packed = Vec::with_capacity(1 + n.div_ceil(8) + (n + 1) * 4 + total_str_bytes);
    encode_validity(array.as_ref(), &mut packed);
    let mut off = 0u32;
    packed.extend_from_slice(&off.to_le_bytes());
    for i in 0..n {
        if let Some(s) = get_str_value(array, i) {
            off = off
                .checked_add(s.len() as u32)
                .filter(|&v| v <= i32::MAX as u32)
                .ok_or_else(|| VixError::Writer("v4 utf8 page exceeds Arrow i32::MAX bytes".into()))?;
        }
        packed.extend_from_slice(&off.to_le_bytes());
    }
    for i in 0..n {
        if let Some(s) = get_str_value(array, i) {
            packed.extend_from_slice(s.as_bytes());
        }
    }
    let packed_len = packed.len() as u32;
    let compressed = compress_zstd(&packed, zstd_level, scratch)?;
    Ok(EncodedPage {
        bytes: compressed,
        raw_len: packed_len,
        codec: PageCodec::Zstd1Utf8,
        non_null_count: non_null_u16,
        min: stat_min,
        max: stat_max,
    })
}

fn encode_binary_page(
    array: &ArrayRef,
    zstd_level: i32,
    non_null_u16: u16,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    let n = array.len();
    let get_bin = |i: usize| -> Option<&[u8]> {
        if array.is_null(i) {
            return None;
        }
        if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
            Some(a.value(i))
        } else if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
            Some(a.value(i))
        } else {
            None
        }
    };
    let mut total = 0usize;
    for i in 0..n {
        if let Some(b) = get_bin(i) {
            total += b.len();
        }
    }
    let mut packed = Vec::with_capacity(1 + n.div_ceil(8) + (n + 1) * 4 + total);
    encode_validity(array.as_ref(), &mut packed);
    let mut off = 0u32;
    packed.extend_from_slice(&off.to_le_bytes());
    for i in 0..n {
        if let Some(b) = get_bin(i) {
            off = off
                .checked_add(b.len() as u32)
                .filter(|&v| v <= i32::MAX as u32)
                .ok_or_else(|| VixError::Writer("v4 binary page exceeds Arrow i32::MAX bytes".into()))?;
        }
        packed.extend_from_slice(&off.to_le_bytes());
    }
    for i in 0..n {
        if let Some(b) = get_bin(i) {
            packed.extend_from_slice(b);
        }
    }
    let raw_len = packed.len() as u32;
    let compressed = compress_zstd(&packed, zstd_level, scratch)?;
    Ok(EncodedPage {
        bytes: compressed,
        raw_len,
        codec: PageCodec::Zstd1Plain,
        non_null_count: non_null_u16,
        min: None,
        max: None,
    })
}

fn finish_plain_or_zstd1(
    raw_buf: Vec<u8>,
    raw_len: u32,
    zstd_level: i32,
    non_null_u16: u16,
    min: Option<StatScalar>,
    max: Option<StatScalar>,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    // Only zstd-1 compress numeric plain pages if they shrink meaningfully (>= 25%),
    // otherwise keep Plain for zero-CPU direct decode!
    let comp_slice = compress_zstd_into_scratch(&raw_buf, zstd_level, scratch)?;
    if comp_slice.len() * 100 < raw_buf.len() * 75 {
        let compressed = comp_slice.to_vec();
        finish_zstd_scratch(scratch);
        Ok(EncodedPage {
            bytes: compressed,
            raw_len: raw_buf.len() as u32,
            codec: PageCodec::Zstd1Plain,
            non_null_count: non_null_u16,
            min,
            max,
        })
    } else {
        finish_zstd_scratch(scratch);
        Ok(EncodedPage {
            bytes: raw_buf,
            raw_len,
            codec: PageCodec::Plain,
            non_null_count: non_null_u16,
            min,
            max,
        })
    }
}

// ─── Column Page Decoder ────────────────────────────────────────────────────

pub fn decode_column_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    decode_column_page_with_options(
        bytes,
        raw_len,
        codec,
        dtype,
        row_count,
        true,
        None,
        decompressor,
        scratch,
    )
}

/// Decode one v4 column page with explicit UTF-8 output representation (`utf8_as_view`:
/// `true` -> `StringViewArray`, `false` -> `StringArray` for zero-cast DataFusion `Utf8` scans)
/// and optional sparse `row_indices` (`Some(sel)` returns an array of length `sel.len()`, using
/// direct fast paths for `AllNull`, `Constant`, and sparse `DictUtf8` to avoid 8,192-row
/// materialization + `arrow::compute::take`).
#[allow(clippy::too_many_arguments)]
pub fn decode_column_page_with_options(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    utf8_as_view: bool,
    row_indices: Option<&[u32]>,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    let arrow_dt = if dtype == ColDType::Utf8 && !utf8_as_view {
        DataType::Utf8
    } else {
        dtype.to_arrow()
    };
    if codec == PageCodec::AllNull {
        return Ok(new_null_array(&arrow_dt, row_indices.map_or(row_count, |s| s.len())));
    }
    if let Some(sel) = row_indices {
        // Direct sparse fast paths: build only `sel.len()` rows without expanding 8,192 rows!
        if codec == PageCodec::Constant {
            if let Some(arr) =
                try_decode_constant_selected(bytes, dtype, row_count, utf8_as_view, sel)?
            {
                return Ok(arr);
            }
        } else if dtype == ColDType::Utf8
            && codec == PageCodec::DictUtf8
            && sel.len().saturating_mul(4) <= row_count
        {
            let view = decode_dict_utf8_view(bytes, row_count, decompressor)?;
            return if utf8_as_view {
                Ok(Arc::new(view.take_string_view_array(sel)?))
            } else {
                Ok(Arc::new(view.take_string_array(sel)?))
            };
        } else if dtype == ColDType::Utf8
            && codec == PageCodec::Zstd1Utf8
            && sel.len().saturating_mul(4) <= row_count
        {
            return decode_zstd1_utf8_selected(
                bytes,
                raw_len,
                row_count,
                utf8_as_view,
                sel,
                decompressor,
                scratch,
            );
        }
        let full = decode_column_page_with_options(
            bytes,
            raw_len,
            codec,
            dtype,
            row_count,
            utf8_as_view,
            None,
            decompressor,
            scratch,
        )?;
        let idx_arr = UInt32Array::from(sel.to_vec());
        let taken = arrow::compute::take(full.as_ref(), &idx_arr, None)
            .map_err(|e| VixError::Malformed(format!("v4 take col: {e}")))?;
        if sel.len().saturating_mul(4) <= row_count
            && let Some(sv) = taken.as_any().downcast_ref::<StringViewArray>()
        {
            return Ok(Arc::new(sv.gc()));
        }
        return Ok(taken);
    }
    if codec == PageCodec::Sparse {
        return decode_sparse_page(bytes, dtype, row_count, utf8_as_view, decompressor, scratch);
    }
    match dtype {
        ColDType::Int64 | ColDType::Int32 => {
            decode_i64_page(bytes, raw_len, codec, dtype, row_count, decompressor, scratch)
        }
        ColDType::UInt64 | ColDType::UInt32 => {
            decode_u64_page(bytes, raw_len, codec, dtype, row_count, decompressor, scratch)
        }
        ColDType::Float64 | ColDType::Float32 => {
            decode_f64_page(bytes, raw_len, codec, dtype, row_count, decompressor, scratch)
        }
        ColDType::Boolean => decode_bool_page(bytes, codec, row_count),
        ColDType::Utf8 => {
            if utf8_as_view {
                decode_utf8_page(bytes, raw_len, codec, row_count, decompressor, scratch)
            } else {
                decode_utf8_page_as_utf8(bytes, raw_len, codec, row_count, decompressor, scratch)
            }
        }
        ColDType::Binary => {
            decode_binary_page(bytes, raw_len, codec, row_count, decompressor, scratch)
        }
    }
}

fn take_nulls_for_indices(
    nulls: Option<&NullBuffer>,
    row_count: usize,
    sel: &[u32],
) -> Result<Option<NullBuffer>> {
    for &r in sel {
        if (r as usize) >= row_count {
            return Err(VixError::Malformed("v4 constant take index OOB".into()));
        }
    }
    let Some(nb) = nulls else {
        return Ok(None);
    };
    let mut bb = arrow::array::BooleanBufferBuilder::new(sel.len());
    let mut any_null = false;
    for &r in sel {
        let v = nb.is_valid(r as usize);
        any_null |= !v;
        bb.append(v);
    }
    Ok(any_null.then(|| NullBuffer::new(bb.finish())))
}

fn try_decode_constant_selected(
    bytes: &[u8],
    dtype: ColDType,
    row_count: usize,
    utf8_as_view: bool,
    sel: &[u32],
) -> Result<Option<ArrayRef>> {
    let n = sel.len();
    match dtype {
        ColDType::Utf8 => {
            let (nulls, s) = decode_utf8_constant_scalar(bytes, row_count)?;
            let sel_nulls = take_nulls_for_indices(nulls.as_ref(), row_count, sel)?;
            if utf8_as_view {
                let s_bytes = s.into_bytes();
                let view = make_view(&s_bytes, 0, 0);
                let buffers = if s_bytes.len() > 12 {
                    vec![Buffer::from_vec(s_bytes)]
                } else {
                    Vec::new()
                };
                let arr = unsafe {
                    StringViewArray::new_unchecked(
                        ScalarBuffer::from(vec![view; n]),
                        buffers.into(),
                        sel_nulls,
                    )
                };
                Ok(Some(Arc::new(arr)))
            } else {
                Ok(Some(Arc::new(build_const_string_array(
                    s.as_bytes(),
                    n,
                    sel_nulls,
                )?)))
            }
        }
        ColDType::Int64 | ColDType::Int32 => {
            let mut pos = 0usize;
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = i64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const i64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            let sel_nulls = take_nulls_for_indices(nulls.as_ref(), row_count, sel)?;
            if dtype == ColDType::Int32 {
                Ok(Some(Arc::new(Int32Array::new(
                    ScalarBuffer::from(vec![v as i32; n]),
                    sel_nulls,
                ))))
            } else {
                Ok(Some(Arc::new(Int64Array::new(
                    ScalarBuffer::from(vec![v; n]),
                    sel_nulls,
                ))))
            }
        }
        ColDType::UInt64 | ColDType::UInt32 => {
            let mut pos = 0usize;
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = u64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const u64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            let sel_nulls = take_nulls_for_indices(nulls.as_ref(), row_count, sel)?;
            if dtype == ColDType::UInt32 {
                Ok(Some(Arc::new(UInt32Array::new(
                    ScalarBuffer::from(vec![v as u32; n]),
                    sel_nulls,
                ))))
            } else {
                Ok(Some(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(vec![v; n]),
                    sel_nulls,
                ))))
            }
        }
        ColDType::Float64 | ColDType::Float32 => {
            let mut pos = 0usize;
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = f64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const f64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            let sel_nulls = take_nulls_for_indices(nulls.as_ref(), row_count, sel)?;
            if dtype == ColDType::Float32 {
                Ok(Some(Arc::new(Float32Array::new(
                    ScalarBuffer::from(vec![v as f32; n]),
                    sel_nulls,
                ))))
            } else {
                Ok(Some(Arc::new(Float64Array::new(
                    ScalarBuffer::from(vec![v; n]),
                    sel_nulls,
                ))))
            }
        }
        _ => Ok(None),
    }
}

fn build_const_string_array(
    s_bytes: &[u8],
    row_count: usize,
    nulls: Option<NullBuffer>,
) -> Result<StringArray> {
    let slen = s_bytes.len();
    let total_bytes = slen.saturating_mul(row_count);
    if total_bytes > i32::MAX as usize {
        return Err(VixError::Malformed(
            "v4 const utf8 bytes exceed i32::MAX".into(),
        ));
    }
    let mut offsets: Vec<i32> = Vec::with_capacity(row_count + 1);
    offsets.push(0);
    let mut data: Vec<u8> = Vec::with_capacity(total_bytes);
    if let Some(ref nb) = nulls {
        for i in 0..row_count {
            if nb.is_valid(i) {
                data.extend_from_slice(s_bytes);
            }
            offsets.push(data.len() as i32);
        }
    } else if slen == 0 {
        offsets.resize(row_count + 1, 0);
    } else {
        let mut off = 0i32;
        let step = slen as i32;
        for _ in 0..row_count {
            data.extend_from_slice(s_bytes);
            off += step;
            offsets.push(off);
        }
    }
    // SAFETY: `s_bytes` is validated UTF-8 and offsets are monotonic within `data.len()`.
    Ok(unsafe {
        StringArray::new_unchecked(
            OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
            Buffer::from_vec(data),
            nulls,
        )
    })
}

fn decode_sparse_page(
    bytes: &[u8],
    dtype: ColDType,
    row_count: usize,
    utf8_as_view: bool,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    if bytes.len() < 9 {
        return Err(VixError::Malformed("v4 sparse header truncated".into()));
    }
    let nn = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let inner_codec = PageCodec::from_u8(bytes[4])?;
    let inner_raw_len = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
    let idx_end = 9 + nn * 2;
    if bytes.len() < idx_end {
        return Err(VixError::Malformed("v4 sparse indices truncated".into()));
    }
    let mut positions = Vec::with_capacity(nn);
    for chunk in bytes[9..idx_end].chunks_exact(2) {
        positions.push(u16::from_le_bytes([chunk[0], chunk[1]]) as usize);
    }
    let dense = decode_column_page_with_options(
        &bytes[idx_end..],
        inner_raw_len,
        inner_codec,
        dtype,
        nn,
        utf8_as_view,
        None,
        decompressor,
        scratch,
    )?;
    // Scatter dense non-null values back into full row_count array using Arrow take
    // with a null-marked index vector (zero custom type branching!).
    let mut take_idx = vec![None; row_count];
    for (dense_i, &pos) in positions.iter().enumerate() {
        if pos >= row_count {
            return Err(VixError::Malformed("v4 sparse position out of range".into()));
        }
        take_idx[pos] = Some(dense_i as u32);
    }
    let idx_arr = UInt32Array::from(take_idx);
    arrow::compute::take(dense.as_ref(), &idx_arr, None)
        .map_err(|e| VixError::Malformed(format!("v4 sparse scatter: {e}")))
}

fn decompress_zstd_into(
    bytes: &[u8],
    raw_len: u32,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<()> {
    scratch.clear();
    scratch.reserve(raw_len as usize);
    decompressor
        .decompress_to_buffer(bytes, scratch)
        .map_err(|e| VixError::Malformed(format!("v4 zstd decompress: {e}")))?;
    Ok(())
}

fn decode_i64_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    let mut pos = 0usize;
    let (nulls, vals): (Option<NullBuffer>, Vec<i64>) = match codec {
        PageCodec::Constant => {
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = i64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const i64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            (nulls, vec![v; row_count])
        }
        PageCodec::DeltaBitPackI64 => {
            let dir = *bytes
                .first()
                .ok_or_else(|| VixError::Malformed("v4 delta dir truncated".into()))?;
            let base = i64::from_le_bytes(
                bytes
                    .get(1..9)
                    .ok_or_else(|| VixError::Malformed("v4 delta base truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            pos = 9;
            let deltas = bitunpack_u32_slice(bytes, row_count, &mut pos)?;
            let mut vals = Vec::with_capacity(row_count);
            let mut cur = base;
            for (i, &d) in deltas.iter().enumerate() {
                if i > 0 {
                    cur = if dir == 0 {
                        cur.wrapping_add(i64::from(d))
                    } else {
                        cur.wrapping_sub(i64::from(d))
                    };
                }
                vals.push(cur);
            }
            (None, vals)
        }
        PageCodec::FoRBitPackI64 => {
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let base = i64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 for i64 base truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            pos += 8;
            let offsets = bitunpack_u32_slice(bytes, row_count, &mut pos)?;
            let vals = offsets.into_iter().map(|d| base.wrapping_add(i64::from(d))).collect();
            (nulls, vals)
        }
        PageCodec::Plain | PageCodec::Zstd1Plain => {
            let src: &[u8] = if codec == PageCodec::Zstd1Plain {
                decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
                scratch.as_slice()
            } else {
                bytes
            };
            let nulls = decode_validity(src, row_count, &mut pos)?;
            let data = src
                .get(pos..pos + row_count * 8)
                .ok_or_else(|| VixError::Malformed("v4 plain i64 truncated".into()))?;
            let mut vals = Vec::with_capacity(row_count);
            for c in data.chunks_exact(8) {
                vals.push(i64::from_le_bytes(c.try_into().unwrap()));
            }
            (nulls, vals)
        }
        other => {
            return Err(VixError::Malformed(format!(
                "v4 invalid codec {other:?} for i64"
            )));
        }
    };
    if dtype == ColDType::Int32 {
        let v32: Vec<i32> = vals.into_iter().map(|v| v as i32).collect();
        Ok(Arc::new(Int32Array::new(ScalarBuffer::from(v32), nulls)))
    } else {
        Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
    }
}

fn decode_u64_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    let mut pos = 0usize;
    let (nulls, vals): (Option<NullBuffer>, Vec<u64>) = match codec {
        PageCodec::Constant => {
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = u64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const u64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            (nulls, vec![v; row_count])
        }
        PageCodec::FoRBitPackU64 => {
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let base = u64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 for u64 base truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            pos += 8;
            let offsets = bitunpack_u32_slice(bytes, row_count, &mut pos)?;
            let vals = offsets.into_iter().map(|d| base.wrapping_add(u64::from(d))).collect();
            (nulls, vals)
        }
        PageCodec::Plain | PageCodec::Zstd1Plain => {
            let src: &[u8] = if codec == PageCodec::Zstd1Plain {
                decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
                scratch.as_slice()
            } else {
                bytes
            };
            let nulls = decode_validity(src, row_count, &mut pos)?;
            let data = src
                .get(pos..pos + row_count * 8)
                .ok_or_else(|| VixError::Malformed("v4 plain u64 truncated".into()))?;
            let mut vals = Vec::with_capacity(row_count);
            for c in data.chunks_exact(8) {
                vals.push(u64::from_le_bytes(c.try_into().unwrap()));
            }
            (nulls, vals)
        }
        other => {
            return Err(VixError::Malformed(format!(
                "v4 invalid codec {other:?} for u64"
            )));
        }
    };
    if dtype == ColDType::UInt32 {
        let v32: Vec<u32> = vals.into_iter().map(|v| v as u32).collect();
        Ok(Arc::new(UInt32Array::new(ScalarBuffer::from(v32), nulls)))
    } else {
        Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
    }
}

fn decode_f64_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    let mut pos = 0usize;
    let (nulls, vals): (Option<NullBuffer>, Vec<f64>) = match codec {
        PageCodec::Constant => {
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let v = f64::from_le_bytes(
                bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| VixError::Malformed("v4 const f64 truncated".into()))?
                    .try_into()
                    .unwrap(),
            );
            (nulls, vec![v; row_count])
        }
        PageCodec::Plain | PageCodec::Zstd1Plain => {
            let src: &[u8] = if codec == PageCodec::Zstd1Plain {
                decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
                scratch.as_slice()
            } else {
                bytes
            };
            let nulls = decode_validity(src, row_count, &mut pos)?;
            let data = src
                .get(pos..pos + row_count * 8)
                .ok_or_else(|| VixError::Malformed("v4 plain f64 truncated".into()))?;
            let mut vals = Vec::with_capacity(row_count);
            for c in data.chunks_exact(8) {
                vals.push(f64::from_le_bytes(c.try_into().unwrap()));
            }
            (nulls, vals)
        }
        other => {
            return Err(VixError::Malformed(format!(
                "v4 invalid codec {other:?} for f64"
            )));
        }
    };
    if dtype == ColDType::Float32 {
        let v32: Vec<f32> = vals.into_iter().map(|v| v as f32).collect();
        Ok(Arc::new(Float32Array::new(ScalarBuffer::from(v32), nulls)))
    } else {
        Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
    }
}

fn decode_bool_page(bytes: &[u8], codec: PageCodec, row_count: usize) -> Result<ArrayRef> {
    let mut pos = 0usize;
    let nulls = decode_validity(bytes, row_count, &mut pos)?;
    match codec {
        PageCodec::Constant => {
            let b = *bytes
                .get(pos)
                .ok_or_else(|| VixError::Malformed("v4 const bool truncated".into()))?
                != 0;
            let bb = if b {
                arrow::buffer::BooleanBuffer::new_set(row_count)
            } else {
                arrow::buffer::BooleanBuffer::new_unset(row_count)
            };
            Ok(Arc::new(BooleanArray::new(bb, nulls)))
        }
        PageCodec::Plain => {
            let nbytes = row_count.div_ceil(8);
            let raw = bytes
                .get(pos..pos + nbytes)
                .ok_or_else(|| VixError::Malformed("v4 plain bool truncated".into()))?;
            let bb = arrow::buffer::BooleanBuffer::new(Buffer::from_slice_ref(raw), 0, row_count);
            Ok(Arc::new(BooleanArray::new(bb, nulls)))
        }
        other => Err(VixError::Malformed(format!(
            "v4 invalid codec {other:?} for bool"
        ))),
    }
}

/// Decode a `DictUtf8` page into its compact [`DictPageView`] without expanding strings.
pub fn decode_dict_utf8_view(
    bytes: &[u8],
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
) -> Result<DictPageView> {
    let mut pos = 0usize;
    let nulls = decode_validity(bytes, row_count, &mut pos)?;
    let n_dict = u32::from_le_bytes(
        bytes
            .get(pos..pos + 4)
            .ok_or_else(|| VixError::Malformed("v4 dict count truncated".into()))?
            .try_into()
            .unwrap(),
    ) as usize;
    pos += 4;
    let dict_compressed = *bytes
        .get(pos)
        .ok_or_else(|| VixError::Malformed("v4 dict flag truncated".into()))?
        != 0;
    pos += 1;
    let dict_raw_len = u32::from_le_bytes(
        bytes
            .get(pos..pos + 4)
            .ok_or_else(|| VixError::Malformed("v4 dict raw_len truncated".into()))?
            .try_into()
            .unwrap(),
    ) as usize;
    pos += 4;
    let dict_comp_len = u32::from_le_bytes(
        bytes
            .get(pos..pos + 4)
            .ok_or_else(|| VixError::Malformed("v4 dict comp_len truncated".into()))?
            .try_into()
            .unwrap(),
    ) as usize;
    pos += 4;
    let dict_slice = bytes
        .get(pos..pos + dict_comp_len)
        .ok_or_else(|| VixError::Malformed("v4 dict payload truncated".into()))?;
    pos += dict_comp_len;

    let dict_raw = if dict_compressed {
        let mut buf = Vec::with_capacity(dict_raw_len);
        decompressor
            .decompress_to_buffer(dict_slice, &mut buf)
            .map_err(|e| VixError::Malformed(format!("v4 dict zstd: {e}")))?;
        buf
    } else {
        dict_slice.to_vec()
    };

    let off_bytes = (n_dict + 1) * 4;
    if dict_raw.len() < off_bytes {
        return Err(VixError::Malformed("v4 dict offsets truncated".into()));
    }
    let mut dict_offsets = Vec::with_capacity(n_dict + 1);
    for c in dict_raw[..off_bytes].chunks_exact(4) {
        dict_offsets.push(u32::from_le_bytes(c.try_into().unwrap()));
    }
    let dict_data = dict_raw[off_bytes..].to_vec();
    // Validate UTF-8 once over the whole contiguous dict buffer (SIMD via std::str::from_utf8).
    std::str::from_utf8(&dict_data)
        .map_err(|e| VixError::Malformed(format!("v4 dict invalid UTF-8: {e}")))?;

    let mut codes = bitunpack_u32_slice(bytes, row_count, &mut pos)?;
    if let Some(nulls) = nulls {
        for (i, code) in codes.iter_mut().enumerate() {
            if nulls.is_null(i) {
                *code = u32::MAX;
            }
        }
    }
    for &c in &codes {
        if c != u32::MAX && (c as usize) >= n_dict {
            return Err(VixError::Malformed("v4 dict code out of range".into()));
        }
    }
    Ok(DictPageView {
        dict_offsets,
        dict_data,
        codes,
        row_count,
    })
}

/// Decode a `PageCodec::Constant` UTF-8 page into its optional validity bitmap
/// plus the single constant string value, without replicating the string `row_count` times.
pub(crate) fn decode_utf8_constant_scalar(
    bytes: &[u8],
    row_count: usize,
) -> Result<(Option<NullBuffer>, String)> {
    let mut pos = 0usize;
    let nulls = decode_validity(bytes, row_count, &mut pos)?;
    let len = u32::from_le_bytes(
        bytes
            .get(pos..pos + 4)
            .ok_or_else(|| VixError::Malformed("v4 const str len truncated".into()))?
            .try_into()
            .unwrap(),
    ) as usize;
    pos += 4;
    let s = std::str::from_utf8(
        bytes
            .get(pos..pos + len)
            .ok_or_else(|| VixError::Malformed("v4 const str data truncated".into()))?,
    )
    .map_err(|e| VixError::Malformed(format!("v4 const str UTF-8: {e}")))?;
    Ok((nulls, s.to_string()))
}

/// Compact sparse selection decoder for `PageCodec::Zstd1Utf8`: decompresses into `scratch`
/// and materializes ONLY the `sel` rows into a tight buffer (never retaining the full 8,192-row
/// ~4 MiB page payload inside a 1-row `StringViewArray`!).
fn decode_zstd1_utf8_selected(
    bytes: &[u8],
    raw_len: u32,
    row_count: usize,
    utf8_as_view: bool,
    sel: &[u32],
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
    let mut pos = 0usize;
    let nulls = decode_validity(scratch, row_count, &mut pos)?;
    let off_bytes = (row_count + 1) * 4;
    let off_slice = scratch
        .get(pos..pos + off_bytes)
        .ok_or_else(|| VixError::Malformed("v4 zstd1 utf8 offsets truncated".into()))?;
    pos += off_bytes;
    let data = &scratch[pos..];
    let read_off = |i: usize| -> usize {
        let p = i * 4;
        u32::from_le_bytes(off_slice[p..p + 4].try_into().unwrap()) as usize
    };
    if utf8_as_view {
        let mut builder = arrow::array::StringViewBuilder::with_capacity(sel.len());
        for &r in sel {
            let ri = r as usize;
            if ri >= row_count {
                return Err(VixError::Malformed("v4 zstd1 utf8 take index OOB".into()));
            }
            if nulls.as_ref().is_some_and(|n| n.is_null(ri)) {
                builder.append_null();
                continue;
            }
            let s = read_off(ri);
            let e = read_off(ri + 1);
            let slice = data
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("v4 zstd1 utf8 offset OOB".into()))?;
            let text = std::str::from_utf8(slice)
                .map_err(|err| VixError::Malformed(format!("v4 zstd1 utf8 invalid: {err}")))?;
            builder.append_value(text);
        }
        Ok(Arc::new(builder.finish()))
    } else {
        let mut builder = arrow::array::StringBuilder::with_capacity(sel.len(), sel.len() * 64);
        for &r in sel {
            let ri = r as usize;
            if ri >= row_count {
                return Err(VixError::Malformed("v4 zstd1 utf8 take index OOB".into()));
            }
            if nulls.as_ref().is_some_and(|n| n.is_null(ri)) {
                builder.append_null();
                continue;
            }
            let s = read_off(ri);
            let e = read_off(ri + 1);
            let slice = data
                .get(s..e)
                .ok_or_else(|| VixError::Malformed("v4 zstd1 utf8 offset OOB".into()))?;
            let text = std::str::from_utf8(slice)
                .map_err(|err| VixError::Malformed(format!("v4 zstd1 utf8 invalid: {err}")))?;
            builder.append_value(text);
        }
        Ok(Arc::new(builder.finish()))
    }
}

fn decode_utf8_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    match codec {
        PageCodec::Constant => {
            let (nulls, s) = decode_utf8_constant_scalar(bytes, row_count)?;
            let s_bytes = s.into_bytes();
            let view = make_view(&s_bytes, 0, 0);
            let buffers = if s_bytes.len() > 12 {
                vec![Buffer::from_vec(s_bytes)]
            } else {
                Vec::new()
            };
            let views = vec![view; row_count];
            let arr = unsafe {
                StringViewArray::new_unchecked(ScalarBuffer::from(views), buffers.into(), nulls)
            };
            Ok(Arc::new(arr))
        }
        PageCodec::DictUtf8 => {
            let view = decode_dict_utf8_view(bytes, row_count, decompressor)?;
            Ok(Arc::new(view.into_string_view_array()?))
        }
        PageCodec::Zstd1Utf8 => {
            decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
            let mut pos = 0usize;
            let nulls = decode_validity(scratch, row_count, &mut pos)?;
            let off_bytes = (row_count + 1) * 4;
            let off_slice = scratch
                .get(pos..pos + off_bytes)
                .ok_or_else(|| VixError::Malformed("v4 zstd1 utf8 offsets truncated".into()))?;
            let mut offsets = Vec::with_capacity(row_count + 1);
            for c in off_slice.chunks_exact(4) {
                let v = u32::from_le_bytes(c.try_into().unwrap());
                offsets.push(v);
            }
            pos += off_bytes;
            let data = &scratch[pos..];
            std::str::from_utf8(data)
                .map_err(|e| VixError::Malformed(format!("v4 zstd1 utf8 invalid: {e}")))?;
            let mut views: Vec<u128> = Vec::with_capacity(row_count);
            let mut any_external = false;
            for i in 0..row_count {
                let s = offsets[i] as usize;
                let e = offsets[i + 1] as usize;
                if s > e || e > data.len() {
                    return Err(VixError::Malformed(
                        "v4 zstd1 utf8 offset range out of bounds".into(),
                    ));
                }
                let slice = &data[s..e];
                if slice.len() > 12 {
                    any_external = true;
                }
                views.push(make_view(slice, 0, s as u32));
            }
            let buffers = if any_external {
                vec![Buffer::from_slice_ref(data)]
            } else {
                Vec::new()
            };
            let arr = unsafe {
                StringViewArray::new_unchecked(ScalarBuffer::from(views), buffers.into(), nulls)
            };
            Ok(Arc::new(arr))
        }
        other => Err(VixError::Malformed(format!(
            "v4 invalid codec {other:?} for Utf8"
        ))),
    }
}

fn decode_utf8_page_as_utf8(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    match codec {
        PageCodec::Constant => {
            let (nulls, s) = decode_utf8_constant_scalar(bytes, row_count)?;
            Ok(Arc::new(build_const_string_array(
                s.as_bytes(),
                row_count,
                nulls,
            )?))
        }
        PageCodec::DictUtf8 => {
            let view = decode_dict_utf8_view(bytes, row_count, decompressor)?;
            Ok(Arc::new(view.into_string_array()?))
        }
        PageCodec::Zstd1Utf8 => {
            decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
            let mut pos = 0usize;
            let nulls = decode_validity(scratch, row_count, &mut pos)?;
            let off_bytes = (row_count + 1) * 4;
            let off_slice = scratch
                .get(pos..pos + off_bytes)
                .ok_or_else(|| VixError::Malformed("v4 zstd1 utf8 offsets truncated".into()))?;
            let mut offsets: Vec<i32> = Vec::with_capacity(row_count + 1);
            let mut prev = 0i32;
            for c in off_slice.chunks_exact(4) {
                let v = i32::try_from(u32::from_le_bytes(c.try_into().unwrap())).map_err(|_| {
                    VixError::Malformed("v4 zstd1 utf8 offset exceeds i32::MAX".into())
                })?;
                if v < prev {
                    return Err(VixError::Malformed(
                        "v4 zstd1 utf8 offsets not monotonic".into(),
                    ));
                }
                prev = v;
                offsets.push(v);
            }
            pos += off_bytes;
            let data = &scratch[pos..];
            if prev as usize > data.len() {
                return Err(VixError::Malformed(
                    "v4 zstd1 utf8 final offset exceeds payload".into(),
                ));
            }
            std::str::from_utf8(data)
                .map_err(|e| VixError::Malformed(format!("v4 zstd1 utf8 invalid: {e}")))?;
            let arr = unsafe {
                StringArray::new_unchecked(
                    OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
                    Buffer::from_slice_ref(data),
                    nulls,
                )
            };
            Ok(Arc::new(arr))
        }
        other => Err(VixError::Malformed(format!(
            "v4 invalid codec {other:?} for Utf8"
        ))),
    }
}

fn decode_binary_page(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<ArrayRef> {
    if codec != PageCodec::Zstd1Plain {
        return Err(VixError::Malformed(format!(
            "v4 invalid codec {codec:?} for Binary"
        )));
    }
    decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
    let mut pos = 0usize;
    let nulls = decode_validity(scratch, row_count, &mut pos)?;
    let off_bytes = (row_count + 1) * 4;
    let off_slice = scratch
        .get(pos..pos + off_bytes)
        .ok_or_else(|| VixError::Malformed("v4 binary offsets truncated".into()))?;
    let mut offsets = Vec::with_capacity(row_count + 1);
    for c in off_slice.chunks_exact(4) {
        let v = u32::from_le_bytes(c.try_into().unwrap());
        let v_i32 = i32::try_from(v).map_err(|_| {
            VixError::Malformed("v4 binary offset exceeds i32::MAX".into())
        })?;
        offsets.push(v_i32);
    }
    pos += off_bytes;
    let data = &scratch[pos..];
    if offsets.last().copied().unwrap_or(0) as usize > data.len() {
        return Err(VixError::Malformed(
            "v4 binary final offset exceeds payload".into(),
        ));
    }
    let arr = unsafe {
        BinaryArray::new_unchecked(
            OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
            Buffer::from_slice_ref(data),
            nulls,
        )
    };
    Ok(Arc::new(arr))
}

// ─── Whole-Page SIMD Substring Pre-Filter (Zero Arrow Construction!) ────────

/// Evaluate `str_match` / `LIKE '%needle%'` (case-sensitive or ASCII case-insensitive)
/// directly on an encoded UTF-8 column page BEFORE constructing any Arrow array!
///
/// - For `DictUtf8`: tests each distinct dictionary value once (~5–500 entries).
/// - For `Zstd1Utf8`: decompresses into `scratch` and runs ONE SIMD `memchr::memmem`
///   scan across the entire contiguous byte slab. When absent (99% of pages for rare
///   needles), skips the entire 8,192-row page in microseconds! When present, binary-
///   searches the `u32` offset table to locate only the exact matching rows.
pub fn match_utf8_page_simd(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    needle: &[u8],
    case_insensitive: bool,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<StringPageMatch> {
    match_utf8_page_simd_masked(
        bytes,
        raw_len,
        codec,
        row_count,
        needle,
        case_insensitive,
        None,
        decompressor,
        scratch,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn match_utf8_page_simd_masked(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    needle: &[u8],
    case_insensitive: bool,
    active_mask: Option<&[bool]>,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<StringPageMatch> {
    let needle_unicode_lower: Option<String> = if case_insensitive {
        std::str::from_utf8(needle).ok().map(str::to_lowercase)
    } else {
        None
    };
    match codec {
        PageCodec::AllNull => Ok(StringPageMatch::None),
        PageCodec::Constant => {
            let mut pos = 0usize;
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let len = u32::from_le_bytes(
                bytes
                    .get(pos..pos + 4)
                    .ok_or_else(|| VixError::Malformed("v4 const str len truncated".into()))?
                    .try_into()
                    .unwrap(),
            ) as usize;
            pos += 4;
            let val = bytes
                .get(pos..pos + len)
                .ok_or_else(|| VixError::Malformed("v4 const str data truncated".into()))?;
            let matched = if needle.is_empty() {
                true
            } else {
                contains_bytes(val, needle, case_insensitive, needle_unicode_lower.as_deref())
            };
            if !matched {
                return Ok(StringPageMatch::None);
            }
            let rows: Vec<u32> = match nulls {
                None => match active_mask {
                    None => (0..row_count as u32).collect(),
                    Some(m) => (0..row_count)
                        .filter(|&i| m[i])
                        .map(|i| i as u32)
                        .collect(),
                },
                Some(nb) => (0..row_count)
                    .filter(|&i| active_mask.is_none_or(|m| m[i]) && nb.is_valid(i))
                    .map(|i| i as u32)
                    .collect(),
            };
            Ok(if rows.is_empty() {
                StringPageMatch::None
            } else {
                StringPageMatch::Rows(rows)
            })
        }
        PageCodec::DictUtf8 => {
            let view = decode_dict_utf8_view(bytes, row_count, decompressor)?;
            let mut rows = if needle.is_empty() {
                view.matching_rows(|_| true)
            } else {
                view.matching_rows(|s| {
                    contains_bytes(
                        s.as_bytes(),
                        needle,
                        case_insensitive,
                        needle_unicode_lower.as_deref(),
                    )
                })
            };
            if let Some(m) = active_mask {
                rows.retain(|&r| m[r as usize]);
            }
            Ok(if rows.is_empty() {
                StringPageMatch::None
            } else {
                StringPageMatch::Rows(rows)
            })
        }
        PageCodec::Zstd1Utf8 => {
            decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
            let mut pos = 0usize;
            let nulls = decode_validity(scratch, row_count, &mut pos)?;
            if needle.is_empty() {
                let rows: Vec<u32> = match nulls {
                    None => match active_mask {
                        None => (0..row_count as u32).collect(),
                        Some(m) => (0..row_count)
                            .filter(|&i| m[i])
                            .map(|i| i as u32)
                            .collect(),
                    },
                    Some(nb) => (0..row_count)
                        .filter(|&i| active_mask.is_none_or(|m| m[i]) && nb.is_valid(i))
                        .map(|i| i as u32)
                        .collect(),
                };
                return Ok(if rows.is_empty() {
                    StringPageMatch::None
                } else {
                    StringPageMatch::Rows(rows)
                });
            }
            let off_bytes = (row_count + 1) * 4;
            if scratch.len() < pos + off_bytes {
                return Err(VixError::Malformed("v4 zstd1 utf8 offsets truncated".into()));
            }
            let off_start = pos;
            let data_start = pos + off_bytes;
            let data = &scratch[data_start..];
            let off_slice = &scratch[off_start..data_start];
            let get_off = |r: usize| -> usize {
                u32::from_le_bytes(off_slice[r * 4..(r + 1) * 4].try_into().unwrap()) as usize
            };

            if !case_insensitive {
                let finder = memmem::Finder::new(needle);
                // When caller already narrowed this page to a sparse subset (<= 1/8 of rows),
                // probe only active cells instead of scanning the full page buffer.
                if let Some(m) = active_mask {
                    let active_cnt = m.iter().filter(|&&b| b).count();
                    if active_cnt == 0 {
                        return Ok(StringPageMatch::None);
                    }
                    if active_cnt * 8 <= row_count {
                        let mut rows = Vec::new();
                        for (r, &active) in m.iter().enumerate() {
                            if !active || nulls.as_ref().is_some_and(|nb| nb.is_null(r)) {
                                continue;
                            }
                            let s = get_off(r);
                            let e = get_off(r + 1);
                            if finder.find(&data[s..e]).is_some() {
                                rows.push(r as u32);
                            }
                        }
                        return Ok(if rows.is_empty() {
                            StringPageMatch::None
                        } else {
                            StringPageMatch::Rows(rows)
                        });
                    }
                }
                // Fast whole-page SIMD pre-filter!
                let Some(mut hit_pos) = finder.find(data) else {
                    return Ok(StringPageMatch::None);
                };
                let mut rows = Vec::new();
                let mut cur_row = 0usize;
                loop {
                    // Binary search for the row whose [row_start, row_end) contains hit_pos.
                    let mut lo = cur_row;
                    let mut hi = row_count;
                    while lo < hi {
                        let mid = lo + (hi - lo) / 2;
                        if get_off(mid + 1) <= hit_pos {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    if lo >= row_count {
                        break;
                    }
                    let row_start = get_off(lo);
                    let row_end = get_off(lo + 1);
                    // Verify match does not straddle row boundary!
                    if hit_pos >= row_start && hit_pos + needle.len() <= row_end {
                        if active_mask.is_none_or(|m| m[lo])
                            && nulls.as_ref().is_none_or(|nb| nb.is_valid(lo))
                        {
                            rows.push(lo as u32);
                        }
                        cur_row = lo + 1;
                        if row_end >= data.len() {
                            break;
                        }
                        match finder.find(&data[row_end..]) {
                            Some(rel) => hit_pos = row_end + rel,
                            None => break,
                        }
                    } else {
                        // Straddled boundary: advance past hit_pos + 1.
                        let next_start = hit_pos + 1;
                        if next_start >= data.len() {
                            break;
                        }
                        match finder.find(&data[next_start..]) {
                            Some(rel) => hit_pos = next_start + rel,
                            None => break,
                        }
                    }
                }
                Ok(if rows.is_empty() {
                    StringPageMatch::None
                } else {
                    StringPageMatch::Rows(rows)
                })
            } else {
                // Case-insensitive: fast ASCII scan when both needle and row bytes are ASCII;
                // exact Unicode `to_lowercase()` fallback when non-ASCII bytes are present.
                let needle_is_ascii = needle.is_ascii();
                let needle_lower: Vec<u8> = needle.iter().map(u8::to_ascii_lowercase).collect();
                let mut rows = Vec::new();
                for r in 0..row_count {
                    if active_mask.is_some_and(|m| !m[r])
                        || nulls.as_ref().is_some_and(|nb| nb.is_null(r))
                    {
                        continue;
                    }
                    let s = get_off(r);
                    let e = get_off(r + 1);
                    let cell = &data[s..e];
                    let hit = if needle_is_ascii && cell.is_ascii() {
                        contains_ascii_ci(cell, &needle_lower)
                    } else if let (Ok(cell_str), Some(nl_str)) =
                        (std::str::from_utf8(cell), needle_unicode_lower.as_deref())
                    {
                        cell_str.to_lowercase().contains(nl_str)
                    } else {
                        contains_ascii_ci(cell, &needle_lower)
                    };
                    if hit {
                        rows.push(r as u32);
                    }
                }
                Ok(if rows.is_empty() {
                    StringPageMatch::None
                } else {
                    StringPageMatch::Rows(rows)
                })
            }
        }
        PageCodec::Sparse => {
            if bytes.len() < 9 {
                return Err(VixError::Malformed("v4 sparse header truncated".into()));
            }
            let nn = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
            let inner_codec = PageCodec::from_u8(bytes[4])?;
            let inner_raw_len = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
            let idx_end = 9 + nn * 2;
            if bytes.len() < idx_end {
                return Err(VixError::Malformed("v4 sparse indices truncated".into()));
            }
            let inner_mask: Option<Vec<bool>> = active_mask.map(|m| {
                (0..nn)
                    .map(|d| {
                        let off = 9 + d * 2;
                        let orig = u16::from_le_bytes([bytes[off], bytes[off + 1]]) as usize;
                        orig < m.len() && m[orig]
                    })
                    .collect()
            });
            if inner_mask.as_ref().is_some_and(|im| !im.iter().any(|&b| b)) {
                return Ok(StringPageMatch::None);
            }
            let inner = match_utf8_page_simd_masked(
                &bytes[idx_end..],
                inner_raw_len,
                inner_codec,
                nn,
                needle,
                case_insensitive,
                inner_mask.as_deref(),
                decompressor,
                scratch,
            )?;
            match inner {
                StringPageMatch::None => Ok(StringPageMatch::None),
                StringPageMatch::Rows(dense_rows) => {
                    let mapped = dense_rows
                        .into_iter()
                        .map(|d| {
                            let off = 9 + (d as usize) * 2;
                            u32::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]))
                        })
                        .collect();
                    Ok(StringPageMatch::Rows(mapped))
                }
            }
        }
        other => Err(VixError::Malformed(format!(
            "v4 unsupported codec {other:?} for utf8 SIMD match"
        ))),
    }
}

/// Evaluate a pre-compiled `regex::Regex` (`re_match` when `!negated`, `re_not_match` when
/// `negated`) directly on an encoded UTF-8 `cols_v4` page without building Arrow arrays.
/// NULL cells always fail to match (matching OpenObserve's null-rejecting `re_match`/`re_not_match`
/// UDF semantics).
#[allow(clippy::too_many_arguments)]
pub fn match_utf8_page_regex(
    bytes: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    regex: &regex::Regex,
    negated: bool,
    active_mask: Option<&[bool]>,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<StringPageMatch> {
    match codec {
        PageCodec::AllNull => Ok(StringPageMatch::None),
        PageCodec::Constant => {
            let mut pos = 0usize;
            let nulls = decode_validity(bytes, row_count, &mut pos)?;
            let len = u32::from_le_bytes(
                bytes
                    .get(pos..pos + 4)
                    .ok_or_else(|| VixError::Malformed("v4 const str len truncated".into()))?
                    .try_into()
                    .unwrap(),
            ) as usize;
            pos += 4;
            let val = bytes
                .get(pos..pos + len)
                .ok_or_else(|| VixError::Malformed("v4 const str data truncated".into()))?;
            let val_str = std::str::from_utf8(val)
                .map_err(|e| VixError::Malformed(format!("v4 const utf8 invalid: {e}")))?;
            if regex.is_match(val_str) == negated {
                return Ok(StringPageMatch::None);
            }
            let rows: Vec<u32> = match nulls {
                None => match active_mask {
                    None => (0..row_count as u32).collect(),
                    Some(m) => (0..row_count)
                        .filter(|&i| m[i])
                        .map(|i| i as u32)
                        .collect(),
                },
                Some(nb) => (0..row_count)
                    .filter(|&i| active_mask.is_none_or(|m| m[i]) && nb.is_valid(i))
                    .map(|i| i as u32)
                    .collect(),
            };
            Ok(if rows.is_empty() {
                StringPageMatch::None
            } else {
                StringPageMatch::Rows(rows)
            })
        }
        PageCodec::DictUtf8 => {
            let view = decode_dict_utf8_view(bytes, row_count, decompressor)?;
            let mut rows = view.matching_rows(|s| regex.is_match(s) != negated);
            if let Some(m) = active_mask {
                rows.retain(|&r| m[r as usize]);
            }
            Ok(if rows.is_empty() {
                StringPageMatch::None
            } else {
                StringPageMatch::Rows(rows)
            })
        }
        PageCodec::Zstd1Utf8 => {
            if active_mask.is_some_and(|m| !m.iter().any(|&b| b)) {
                return Ok(StringPageMatch::None);
            }
            decompress_zstd_into(bytes, raw_len, decompressor, scratch)?;
            let mut pos = 0usize;
            let nulls = decode_validity(scratch, row_count, &mut pos)?;
            let off_bytes = (row_count + 1) * 4;
            if scratch.len() < pos + off_bytes {
                return Err(VixError::Malformed("v4 zstd1 utf8 offsets truncated".into()));
            }
            let off_start = pos;
            let data_start = pos + off_bytes;
            let data = &scratch[data_start..];
            let off_slice = &scratch[off_start..data_start];
            let mut rows = Vec::new();
            for r in 0..row_count {
                if active_mask.is_some_and(|m| !m[r])
                    || nulls.as_ref().is_some_and(|nb| nb.is_null(r))
                {
                    continue;
                }
                let s = u32::from_le_bytes(off_slice[r * 4..(r + 1) * 4].try_into().unwrap())
                    as usize;
                let e = u32::from_le_bytes(
                    off_slice[(r + 1) * 4..(r + 2) * 4].try_into().unwrap(),
                ) as usize;
                if let Ok(cell_str) = std::str::from_utf8(&data[s..e])
                    && regex.is_match(cell_str) != negated
                {
                    rows.push(r as u32);
                }
            }
            Ok(if rows.is_empty() {
                StringPageMatch::None
            } else {
                StringPageMatch::Rows(rows)
            })
        }
        PageCodec::Sparse => {
            if bytes.len() < 9 {
                return Err(VixError::Malformed("v4 sparse header truncated".into()));
            }
            let nn = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
            let inner_codec = PageCodec::from_u8(bytes[4])?;
            let inner_raw_len = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
            let idx_end = 9 + nn * 2;
            if bytes.len() < idx_end {
                return Err(VixError::Malformed("v4 sparse indices truncated".into()));
            }
            let inner_mask: Option<Vec<bool>> = active_mask.map(|m| {
                (0..nn)
                    .map(|d| {
                        let off = 9 + d * 2;
                        let orig = u16::from_le_bytes([bytes[off], bytes[off + 1]]) as usize;
                        orig < m.len() && m[orig]
                    })
                    .collect()
            });
            if inner_mask.as_ref().is_some_and(|im| !im.iter().any(|&b| b)) {
                return Ok(StringPageMatch::None);
            }
            let inner = match_utf8_page_regex(
                &bytes[idx_end..],
                inner_raw_len,
                inner_codec,
                nn,
                regex,
                negated,
                inner_mask.as_deref(),
                decompressor,
                scratch,
            )?;
            match inner {
                StringPageMatch::None => Ok(StringPageMatch::None),
                StringPageMatch::Rows(dense_rows) => {
                    let mapped = dense_rows
                        .into_iter()
                        .map(|d| {
                            let off = 9 + (d as usize) * 2;
                            u32::from(u16::from_le_bytes([bytes[off], bytes[off + 1]]))
                        })
                        .collect();
                    Ok(StringPageMatch::Rows(mapped))
                }
            }
        }
        other => Err(VixError::Malformed(format!(
            "v4 unsupported codec {other:?} for utf8 regex match"
        ))),
    }
}

#[inline]
fn contains_bytes(
    haystack: &[u8],
    needle: &[u8],
    case_insensitive: bool,
    needle_unicode_lower: Option<&str>,
) -> bool {
    if !case_insensitive {
        memmem::find(haystack, needle).is_some()
    } else if needle.is_ascii() && haystack.is_ascii() {
        let nl: Vec<u8> = needle.iter().map(u8::to_ascii_lowercase).collect();
        contains_ascii_ci(haystack, &nl)
    } else if let (Ok(h_str), Some(nl_str)) = (std::str::from_utf8(haystack), needle_unicode_lower) {
        h_str.to_lowercase().contains(nl_str)
    } else {
        let nl: Vec<u8> = needle.iter().map(u8::to_ascii_lowercase).collect();
        contains_ascii_ci(haystack, &nl)
    }
}

#[inline]
fn contains_ascii_ci(haystack: &[u8], needle_lower: &[u8]) -> bool {
    if needle_lower.is_empty() {
        return true;
    }
    if haystack.len() < needle_lower.len() {
        return false;
    }
    let first_lo = needle_lower[0];
    let first_hi = first_lo.to_ascii_uppercase();
    let max_start = haystack.len() - needle_lower.len();
    let mut i = 0;
    while i <= max_start {
        let b = haystack[i];
        if (b == first_lo || b == first_hi)
            && haystack[i..i + needle_lower.len()]
                .iter()
                .zip(needle_lower)
                .all(|(&h, &n)| h.to_ascii_lowercase() == n)
        {
            return true;
        }
        i += 1;
    }
    false
}

// ─── `source_v4` 64-Row Micro-Block Codec (zstd-1 + per-stripe 64 KiB dict) ──

/// Pack up to `source_block_rows` (64) rows into one self-contained raw micro-block:
/// `[u32 count][u32 offsets[count + 1]][contiguous UTF-8 row payloads]`.
pub fn pack_source_micro_block(rows: &[&[u8]]) -> Vec<u8> {
    let n = rows.len();
    let payload: usize = rows.iter().map(|r| r.len()).sum();
    let mut out = Vec::with_capacity(4 + (n + 1) * 4 + payload);
    out.extend_from_slice(&(n as u32).to_le_bytes());
    let mut off = 0u32;
    out.extend_from_slice(&off.to_le_bytes());
    for r in rows {
        off += r.len() as u32;
        out.extend_from_slice(&off.to_le_bytes());
    }
    for r in rows {
        out.extend_from_slice(r);
    }
    out
}

/// Compress a packed micro-block using `zstd-1` (with optional stripe dictionary).
pub fn compress_source_micro_block(
    packed: &[u8],
    level: i32,
    compressor: Option<&mut Compressor<'_>>,
    has_dict: bool,
) -> Result<(Vec<u8>, u8)> {
    if let Some(comp) = compressor {
        let out = comp
            .compress(packed)
            .map_err(|e| VixError::Writer(format!("v4 source micro-block compress: {e}")))?;
        let codec = if has_dict {
            SOURCE_CODEC_ZSTD1_DICT
        } else {
            SOURCE_CODEC_ZSTD1
        };
        Ok((out, codec))
    } else {
        let out = zstd::bulk::compress(packed, level)
            .map_err(|e| VixError::Writer(format!("v4 source micro-block compress: {e}")))?;
        Ok((out, SOURCE_CODEC_ZSTD1))
    }
}

/// Decompress one `source_v4` micro-block and extract the requested intra-block row indices.
pub fn decode_source_micro_block_rows(
    comp_bytes: &[u8],
    raw_len: u32,
    codec: u8,
    in_block_rows: &[usize],
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Vec<String>> {
    let buf: &[u8] = match codec {
        SOURCE_CODEC_RAW => comp_bytes,
        SOURCE_CODEC_ZSTD1 | SOURCE_CODEC_ZSTD1_DICT => {
            decompress_zstd_into(comp_bytes, raw_len, decompressor, scratch)?;
            scratch.as_slice()
        }
        other => {
            return Err(VixError::Malformed(format!(
                "unknown v4 source micro-block codec {other}"
            )));
        }
    };
    if buf.len() < 4 {
        return Err(VixError::Malformed("v4 source micro-block truncated".into()));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let dir_end = 4 + (count + 1) * 4;
    if buf.len() < dir_end {
        return Err(VixError::Malformed(
            "v4 source micro-block offsets truncated".into(),
        ));
    }
    let payload = &buf[dir_end..];
    let mut out = Vec::with_capacity(in_block_rows.len());
    for &r in in_block_rows {
        if r >= count {
            return Err(VixError::Malformed(format!(
                "v4 source micro-block row {r} >= {count}"
            )));
        }
        let s = u32::from_le_bytes(buf[4 + r * 4..4 + (r + 1) * 4].try_into().unwrap()) as usize;
        let e = u32::from_le_bytes(buf[4 + (r + 1) * 4..4 + (r + 2) * 4].try_into().unwrap())
            as usize;
        let slice = payload
            .get(s..e)
            .ok_or_else(|| VixError::Malformed("v4 source row range out of bounds".into()))?;
        let text = std::str::from_utf8(slice)
            .map_err(|err| VixError::Malformed(format!("v4 source row invalid UTF-8: {err}")))?;
        out.push(text.to_string());
    }
    Ok(out)
}

/// Decompress all rows of one `source_v4` micro-block directly into an Arrow builder's vectors.
pub fn append_source_micro_block_all(
    comp_bytes: &[u8],
    raw_len: u32,
    codec: u8,
    decompressor: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
    out_offsets: &mut Vec<i32>,
    out_data: &mut Vec<u8>,
) -> Result<usize> {
    let buf: &[u8] = match codec {
        SOURCE_CODEC_RAW => comp_bytes,
        SOURCE_CODEC_ZSTD1 | SOURCE_CODEC_ZSTD1_DICT => {
            decompress_zstd_into(comp_bytes, raw_len, decompressor, scratch)?;
            scratch.as_slice()
        }
        other => {
            return Err(VixError::Malformed(format!(
                "unknown v4 source micro-block codec {other}"
            )));
        }
    };
    if buf.len() < 4 {
        return Err(VixError::Malformed("v4 source micro-block truncated".into()));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let dir_end = 4 + (count + 1) * 4;
    if buf.len() < dir_end {
        return Err(VixError::Malformed(
            "v4 source micro-block offsets truncated".into(),
        ));
    }
    let payload = &buf[dir_end..];
    std::str::from_utf8(payload)
        .map_err(|err| VixError::Malformed(format!("v4 source micro-block UTF-8: {err}")))?;
    let base_off = *out_offsets.last().unwrap_or(&0);
    for r in 0..count {
        let e = u32::from_le_bytes(buf[4 + (r + 1) * 4..4 + (r + 2) * 4].try_into().unwrap())
            as i32;
        out_offsets.push(base_off + e);
    }
    out_data.extend_from_slice(payload);
    Ok(count)
}
