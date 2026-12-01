// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Bound the storage retained by recompressed string and binary windows.

use vortex::{
    array::{
        ArrayRef, ExecutionCtx, IntoArray,
        arrays::{
            Bool, Masked, MaskedArray, VarBin, VarBinView, VarBinViewArray,
            masked::{MaskedArrayExt, MaskedArraySlotsExt},
            varbinview::BinaryView,
        },
        validity::Validity,
    },
    buffer::{Buffer, ByteBuffer},
    compressor::BtrBlocksCompressor,
    encodings::{
        sparse::{Sparse, SparseExt},
        zstd::{Zstd, ZstdSlots},
    },
    error::{VortexResult, vortex_err},
};

// Below 1024 rows a raw bitmap is at most 128 bytes; avoid a second encoding.
const BITMAP_MIN_ROWS: usize = 1024;
// Require enough savings to pay for the extra run-end array metadata.
const BITMAP_MIN_SAVINGS: u64 = 128;
// Do not run a second compression trial on tiny residual string values.
const ZSTD_MIN_BYTES: u64 = 4096;
// Match vortex-btrblocks' string/binary ZstdScheme used by docs_strategy.
const ZSTD_LEVEL: i32 = 3;
const ZSTD_FRAME_ROWS: usize = 8192;
// The encoder collects ALL valid values before framing. Bound both its initial
// physical reservation and repeated logical values, not just rows per frame.
const ZSTD_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// Extra admission for two payload copies, range/mapping/view/bitmap scratch,
/// and the bounded zstd collector, indices, output and codec workspace.
pub(crate) fn scratch_bytes(dtype: &vortex::dtype::DType, rows: u64, resident: u64) -> u64 {
    if !dtype.is_utf8() && !dtype.is_binary() {
        return 0;
    }
    resident
        .saturating_mul(2)
        .saturating_add(rows.saturating_mul(80))
        .saturating_add(6 * ZSTD_MAX_BYTES)
}

fn zstd_is_bounded(values: &VarBinViewArray, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    let rows = values.len() as u64;
    if values.nbytes().saturating_add(rows.saturating_mul(4)) > ZSTD_MAX_BYTES {
        return Ok(false);
    }
    let mask = values.validity()?.execute_mask(values.len(), ctx)?;
    let mut logical = 0u64;
    for (row, view) in values.views().iter().enumerate() {
        if mask.value(row) {
            logical = logical.saturating_add(u64::from(view.len()) + 4);
            if logical > ZSTD_MAX_BYTES {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn view_end(offset: u32, size: u32) -> VortexResult<usize> {
    (offset as usize)
        .checked_add(size as usize)
        .ok_or_else(|| vortex_err!("view range exceeds address space"))
}

fn compacted_offset(start: usize, destination: usize, offset: usize) -> VortexResult<u32> {
    offset
        .checked_sub(start)
        .and_then(|relative| destination.checked_add(relative))
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| vortex_err!("compacted view offset exceeds u32"))
}

/// Keep only the union of bytes referenced by valid rows. Duplicate or
/// overlapping views must not hide holes. Fully referenced buffers stay shared.
pub(crate) fn compact_views(
    values: &VarBinViewArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<VarBinViewArray> {
    if values.data_buffers().is_empty() {
        return Ok(values.clone());
    }
    let validity = values.validity()?;
    let mask = validity.execute_mask(values.len(), ctx)?;
    let mut ranges = vec![Vec::<(usize, usize)>::new(); values.data_buffers().len()];
    for (row, view) in values.views().iter().enumerate() {
        if mask.value(row) && !view.is_inlined() {
            let view = view.as_view();
            // Offset and size are separately u32; their sum need not fit u32.
            let start = view.offset as usize;
            let end = view_end(view.offset, view.size)?;
            ranges[view.buffer_index as usize].push((start, end));
        }
    }
    let mut mappings = Vec::with_capacity(ranges.len());
    for mut ranges in ranges {
        ranges.sort_unstable();
        let mut merged = Vec::<(usize, usize, usize)>::new();
        for (start, end) in ranges {
            if let Some(last) = merged.last_mut()
                && start <= last.1
            {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end, 0));
            }
        }
        mappings.push(merged);
    }
    if mappings.iter().enumerate().all(|(index, ranges)| {
        ranges
            .iter()
            .map(|(start, end, _)| end - start)
            .sum::<usize>()
            == values.buffer(index).len()
    }) {
        return Ok(values.clone());
    }
    let mut buffers = Vec::new();
    let mut buffer_indices = Vec::with_capacity(mappings.len());
    for (index, ranges) in mappings.iter_mut().enumerate() {
        buffer_indices.push(u32::try_from(buffers.len()).map_err(|e| vortex_err!("{e}"))?);
        if ranges.is_empty() {
            continue;
        }
        let retained = ranges.iter().map(|(start, end, _)| end - start).sum();
        if retained == values.buffer(index).len() {
            buffers.push(values.buffer(index).clone());
            continue;
        }
        let mut payload = Vec::with_capacity(retained);
        for (start, end, offset) in ranges {
            *offset = payload.len();
            payload.extend_from_slice(&values.buffer(index)[*start..*end]);
        }
        buffers.push(ByteBuffer::from(payload));
    }
    let views = values
        .views()
        .iter()
        .enumerate()
        .map(|(row, view)| {
            if !mask.value(row) {
                return Ok(BinaryView::empty_view());
            }
            if view.is_inlined() {
                return Ok(*view);
            }
            let view = view.as_view();
            let index = view.buffer_index as usize;
            let ranges = &mappings[index];
            let offset = view.offset as usize;
            let range = ranges[ranges.partition_point(|(start, ..)| *start <= offset) - 1];
            // Compaction only removes bytes before this view, so the new offset
            // cannot exceed its original u32 offset. Keep the conversion checked.
            let offset = compacted_offset(range.0, range.2, offset)?;
            Ok(BinaryView::new_ref(
                view.size,
                view.prefix,
                buffer_indices[index],
                offset,
            ))
        })
        .collect::<VortexResult<Buffer<_>>>()?;
    VarBinViewArray::try_new(views, buffers.into(), values.dtype().clone(), validity, ctx)
}

fn is_raw_bytes(array: &ArrayRef) -> bool {
    array.is::<VarBinView>() || array.is::<VarBin>()
}

pub(crate) fn compact_strings(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    if is_raw_bytes(array) {
        return compact_views(&array.clone().execute::<VarBinViewArray>(ctx)?, ctx)
            .map(IntoArray::into_array);
    }
    Ok(array.clone())
}

fn compress_bitmap(
    array: &ArrayRef,
    compressor: &BtrBlocksCompressor,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    use vortex::array::arrays::{BoolArray, PrimitiveArray, bool::BoolArrayExt, runend::RunEnd};
    let Some(raw) = array.as_typed::<Bool>() else {
        return Ok(array.clone());
    };
    if array.len() < BITMAP_MIN_ROWS || array.dtype().is_nullable() {
        return Ok(array.clone());
    }
    let bits = raw.to_bit_buffer();
    let mut ends = Vec::new();
    let mut values = Vec::new();
    let mut last = bits.value(0);
    for (row, bit) in bits.iter().enumerate().skip(1) {
        if bit != last {
            ends.push(row as u64);
            values.push(last);
            last = bit;
        }
    }
    ends.push(array.len() as u64);
    values.push(last);
    let ends = compressor.compress(&PrimitiveArray::from_iter(ends).into_array(), ctx)?;
    let candidate =
        RunEnd::try_new(ends, BoolArray::from_iter(values).into_array(), ctx)?.into_array();
    if candidate.nbytes() + BITMAP_MIN_SAVINGS < array.nbytes() {
        Ok(candidate)
    } else {
        Ok(array.clone())
    }
}

fn finish_validity(
    validity: Validity,
    compressor: &BtrBlocksCompressor,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Validity> {
    match validity {
        Validity::Array(bits) => Ok(Validity::Array(compress_bitmap(&bits, compressor, ctx)?)),
        other => Ok(other),
    }
}

/// Finish only weak physical representations produced by recompression. Never
/// expand Dict/FSST (or arbitrary encoded parents) to try a smaller zstd root.
/// Safe constructors rebuild parents without retaining cached statistics.
pub(crate) fn finish_strings(
    candidate: ArrayRef,
    compressor: &BtrBlocksCompressor,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if !candidate.dtype().is_utf8() && !candidate.dtype().is_binary() {
        return Ok(candidate);
    }
    if let Some(zstd) = candidate.as_typed::<Zstd>() {
        // Use the unsliced physical validity, not validity()'s logical slice.
        let Some(bits) = &candidate.slots()[ZstdSlots::VALIDITY] else {
            return Ok(candidate);
        };
        let compressed = compress_bitmap(bits, compressor, ctx)?;
        if ArrayRef::ptr_eq(bits, &compressed) {
            return Ok(candidate);
        }
        return Zstd::try_new(
            candidate.dtype().clone(),
            zstd.data().clone(),
            Validity::Array(compressed),
        )
        .map(IntoArray::into_array);
    }
    if let Some(masked) = candidate.as_typed::<Masked>() {
        let validity = finish_validity(masked.masked_validity(), compressor, ctx)?;
        return MaskedArray::try_new(masked.child().clone(), validity, ctx)
            .map(IntoArray::into_array);
    }
    if let Some(sparse) = candidate.as_typed::<Sparse>() {
        let patches = sparse.patches();
        if !is_raw_bytes(patches.values()) {
            return Ok(candidate);
        }
        let patches = patches.map_values(|values| finish_strings(values, compressor, ctx))?;
        return Sparse::try_new_from_patches(patches, sparse.fill_scalar().clone())
            .map(IntoArray::into_array);
    }
    if !is_raw_bytes(&candidate) {
        return Ok(candidate);
    }
    let values = compact_views(&candidate.execute::<VarBinViewArray>(ctx)?, ctx)?;
    let validity = finish_validity(values.validity()?, compressor, ctx)?;
    let candidate = VarBinViewArray::try_new(
        Buffer::from_byte_buffer(values.views_handle().as_host().clone()),
        (0..values.data_buffers().len())
            .map(|i| values.buffer(i).clone())
            .collect(),
        values.dtype().clone(),
        validity,
        ctx,
    )?;
    if candidate.nbytes() < ZSTD_MIN_BYTES || !zstd_is_bounded(&candidate, ctx)? {
        return Ok(candidate.into_array());
    }
    let compressed =
        Zstd::from_var_bin_view_without_dict(&candidate, ZSTD_LEVEL, ZSTD_FRAME_ROWS, ctx)?
            .into_array();
    if compressed.nbytes() < candidate.nbytes() {
        Ok(compressed)
    } else {
        Ok(candidate.into_array())
    }
}

#[cfg(test)]
#[path = "docs_compression_tests.rs"]
mod tests;
