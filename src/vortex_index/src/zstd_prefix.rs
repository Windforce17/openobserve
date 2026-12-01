// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Decode only the leading part of a Zstd string frame that a scan needs.
//!
//! A string chunk is a few Zstd frames (usually one) of length-prefixed values
//! in row order.
//! The native decoder expands the whole frame and then slices or filters it,
//! so one selected row of a chunk costs the same as all of them. A zstd frame
//! decodes front to back, which makes every prefix available without the
//! rest: this module stops the stream once the last requested value is
//! complete and copies out the requested values only.
//!
//! The stream writes into one buffer of the frame's decompressed size and is
//! fed one compressed block at a time, so reaching a value costs the share of
//! a whole decode that lies before it, at any depth of the frame. A request
//! takes this path when it leaves at least one block undecoded and returns a
//! small enough part of the frame to be copied out of it ([`worth_a_prefix`]).

use std::{cell::RefCell, sync::Arc};

use vortex::{
    array::{
        ArrayRef, ExecutionCtx, IntoArray,
        arrays::{
            Filter, Struct, StructArray, VarBinViewArray,
            struct_::{StructArrayExt, StructArraySlotsExt},
            varbinview::BinaryView,
        },
        validity::Validity,
        vtable::child_to_validity,
    },
    buffer::{BufferMut, ByteBuffer},
    dtype::DType,
    encodings::zstd::{Zstd, ZstdSlots},
    error::{VortexResult, vortex_bail, vortex_err},
    mask::{AllOr, Mask},
};
use zstd::zstd_safe::{
    BLOCKSIZE_MAX, DCtx, DParameter, InBuffer, OutBuffer, ResetDirective,
    find_frame_compressed_size, get_error_name, get_frame_content_size,
};

/// Width of the little-endian length that precedes every value in a frame.
const LENGTH_PREFIX: usize = size_of::<u32>();
/// Expected bytes behind the last requested value below which the native
/// decoder is kept: one zstd block (128 KiB). A decode ends with a block, so
/// with less than a block behind the value nothing is left out. Stopping
/// costs nothing by itself (a prefix that reaches the end of a frame measured
/// 96-102% of the native decode), so this is not a break-even but the point
/// from which there is something to gain.
const MIN_SKIPPED_BYTES: u64 = BLOCKSIZE_MAX as u64;
/// Largest share of a frame's values (1 / this) that a prefix is asked for.
/// The export copies the requested values out of a natively decoded frame
/// only while they fill less than half of it (`view_detach`); from there on
/// a copy made here would be memory the native path does not use, and
/// [`copy_values`] hands the frame back after it was decoded. On sample
/// log chunks that happened rarely up to 3/8 of the rows and frequently
/// at half (98-140% of the native decode).
const MAX_SELECTED_SHARE: usize = 3;
/// Compressed bytes offered to the decoder first: the largest frame header
/// and one block header. From then on the decoder names the size of the next
/// block, and is given exactly that.
const FIRST_INPUT_BYTES: usize = 18 + 3;

static ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Turn prefix decoding on or off (`ZO_VIX_SOURCE_PREFIX_DECODE`). Called once
/// at process init from the engine config; off restores the native decoder.
pub fn set_source_prefix_decode(enabled: bool) {
    ENABLED.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

thread_local! {
    /// One decode at a time takes the context out and puts it back, so
    /// decodes on any number of threads never share one.
    static CONTEXT: RefCell<Option<DCtx<'static>>> = const { RefCell::new(None) };
}

/// Replace the top-level string columns of a scanned struct chunk that ask for
/// a leading part of their Zstd frame with the decoded values. Every other
/// column, and every chunk this does not apply to, is returned unchanged.
pub(crate) fn decode_requested_prefixes(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if !ENABLED.load(std::sync::atomic::Ordering::Relaxed) || array.dtype().is_nullable() {
        return Ok(array);
    }
    let Some(chunk) = array.as_typed::<Struct>() else {
        return Ok(array);
    };
    let mut fields: Option<Vec<ArrayRef>> = None;
    for (index, field) in chunk.fields().iter().enumerate() {
        if let Some(decoded) = decode_field(field, ctx)? {
            fields.get_or_insert_with(|| chunk.fields().to_vec())[index] = decoded;
        }
    }
    let Some(fields) = fields else {
        return Ok(array);
    };
    let names = chunk.names().clone();
    let len = array.len();
    Ok(StructArray::try_new(names, fields, len, Validity::NonNullable)?.into_array())
}

/// `Some(values)` when `field` is a sliced or filtered Zstd string array whose
/// requested rows are better served by a prefix of its first frame.
fn decode_field(field: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
    if !matches!(field.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        return Ok(None);
    }
    let (encoded, selection) = match field.as_typed::<Filter>() {
        Some(filtered) => match field.slots().first() {
            Some(Some(child)) => (child, Some(filtered.data().filter_mask())),
            _ => return Ok(None),
        },
        None => (field, None),
    };
    let Some(frame_array) = encoded.as_typed::<Zstd>() else {
        return Ok(None);
    };
    let validity = child_to_validity(
        frame_array.slots()[ZstdSlots::VALIDITY].as_ref(),
        encoded.dtype().nullability(),
    );
    // Without nulls a row index is a value index. Nullable data and trained
    // dictionaries keep the native decoder.
    if !matches!(validity, Validity::NonNullable | Validity::AllValid) {
        return Ok(None);
    }
    let parts = frame_array.data().clone().into_parts(validity);
    let (Some(frame), Some(frame_meta)) = (parts.frames.first(), parts.metadata.frames().first())
    else {
        return Ok(None);
    };
    if parts.dictionary.is_some() {
        return Ok(None);
    }
    let (last, selected) = match selection {
        None => (
            parts.slice_stop.checked_sub(1),
            parts.slice_stop.saturating_sub(parts.slice_start),
        ),
        Some(mask) => (
            mask.last().map(|index| parts.slice_start + index),
            mask.true_count(),
        ),
    };
    let Some(last) = last.filter(|_| selected > 0) else {
        return Ok(None);
    };
    if last >= parts.n_rows {
        vortex_bail!(
            "Zstd string selection reaches row {last} of a {} row frame",
            parts.n_rows
        );
    }
    // Vortex does not expose how many values a frame holds. Its writer fills
    // every frame but the last with the same number, so the first of several
    // holds at least an even share; a request past that share is taken to
    // continue in a later frame, which only the native decoder can locate.
    let frame_values = parts.n_rows.div_ceil(parts.frames.len());
    let needed = last + 1;
    let uncompressed = frame_meta.get_uncompressed_size()?;
    if needed > frame_values || !worth_a_prefix(uncompressed, frame_values, needed, selected) {
        return Ok(None);
    }
    crate::check_read_cancelled().map_err(|error| vortex_err!("{error}"))?;
    let rows = requested_rows(parts.slice_start, parts.slice_stop, selection);
    let Some((decoded, spans)) = decode_leading_values(frame.as_slice(), uncompressed, &rows)?
    else {
        return Ok(None);
    };
    let values = copy_values(field.dtype(), uncompressed, &decoded, &spans, ctx);
    drop(decoded);
    let Some(values) = values else {
        return Ok(None);
    };
    if values.len() != field.len() {
        vortex_bail!(
            "Zstd prefix decode produced {} rows for a {} row selection",
            values.len(),
            field.len()
        );
    }
    Ok(Some(values))
}

/// Whether returning `selected` values that end at value `needed` of a frame
/// of `values` values and `uncompressed` bytes is cheaper from a prefix than
/// from the whole frame. Values are assumed evenly sized only for this
/// decision; correctness does not depend on it.
fn worth_a_prefix(uncompressed: usize, values: usize, needed: usize, selected: usize) -> bool {
    let left = values.saturating_sub(needed);
    let skipped = uncompressed as u128 * left as u128 / values.max(1) as u128;
    // A value returned from a prefix is copied and checked here, which costs
    // a tenth of decoding as many bytes (0.03 against 0.25 ms per MiB), so a
    // prefix that leaves out no less than it returns always gains. With more
    // to return it measured 76-95% of the native decode down to an eighth of
    // the frame left out and 94-103% at a thirty-second: those requests keep
    // the native decoder.
    skipped >= MIN_SKIPPED_BYTES as u128
        && selected <= left
        && selected.saturating_mul(MAX_SELECTED_SHARE) <= values
}

/// Requested rows in unsliced row coordinates, ascending.
fn requested_rows(start: usize, stop: usize, selection: Option<&Mask>) -> Vec<usize> {
    match selection.map(Mask::indices) {
        None | Some(AllOr::All) => (start..stop).collect(),
        Some(AllOr::None) => Vec::new(),
        Some(AllOr::Some(indices)) => indices.iter().map(|index| start + index).collect(),
    }
}

/// Decoded bytes of a frame prefix and the `(offset, length)` in them of each
/// wanted value.
type LeadingValues = (Vec<u8>, Vec<(usize, usize)>);

/// A decode context that writes into the caller's buffer only.
fn take_context() -> VortexResult<DCtx<'static>> {
    if let Some(context) = CONTEXT.with(|slot| slot.borrow_mut().take()) {
        return Ok(context);
    }
    let mut context =
        DCtx::try_create().ok_or_else(|| vortex_err!("cannot allocate a zstd context"))?;
    // Without this the stream decodes into a window of its own and copies
    // every block out, and keeps that window for the life of the thread.
    context
        .set_parameter(DParameter::StableOutBuffer(true))
        .map_err(|code| vortex_err!("zstd stable output buffer: {}", get_error_name(code)))?;
    Ok(context)
}

/// Decode `frame` until its values `wanted` (ascending value indices) are
/// complete, and stop there.
///
/// `None` hands the request to the native decoder, which then reports
/// whatever is wrong with the frame: a frame that does not declare
/// `uncompressed` bytes, that is truncated or followed by other bytes, that
/// zstd rejects, or that ends before the last wanted value.
fn decode_leading_values(
    frame: &[u8],
    uncompressed: usize,
    wanted: &[usize],
) -> VortexResult<Option<LeadingValues>> {
    // What the native decoder requires of a frame and a prefix would not see.
    if !matches!(get_frame_content_size(frame), Ok(Some(size)) if size == uncompressed as u64)
        || !matches!(find_frame_compressed_size(frame), Ok(size) if size == frame.len())
    {
        return Ok(None);
    }
    let mut context = take_context()?;
    let mut decoded: Vec<u8> = Vec::new();
    decoded.try_reserve_exact(uncompressed).map_err(|cause| {
        vortex_err!("cannot reserve {uncompressed} bytes for a zstd string frame: {cause}")
    })?;
    // A context that fails below is not put back, so the next decode starts clean.
    let Ok(_) = context.reset(ResetDirective::SessionOnly) else {
        return Ok(None);
    };

    let mut spans = Vec::with_capacity(wanted.len());
    // Compressed bytes consumed, and how many more the decoder asked for.
    let mut consumed = 0usize;
    let mut step = FIRST_INPUT_BYTES;
    // The value whose length prefix starts at `next`.
    let mut value = 0usize;
    let mut next = 0usize;
    let mut finished = false;
    while spans.len() < wanted.len() {
        let end = consumed.saturating_add(step).min(frame.len());
        if finished || end == consumed {
            // The frame holds fewer values than were asked of it.
            CONTEXT.with(|slot| *slot.borrow_mut() = Some(context));
            return Ok(None);
        }
        let before = decoded.len();
        let mut input = InBuffer {
            src: &frame[..end],
            pos: consumed,
        };
        let mut output = OutBuffer::around_pos(&mut decoded, before);
        match context.decompress_stream(&mut output, &mut input) {
            Ok(hint) => {
                finished = hint == 0;
                step = hint;
            }
            Err(code) => {
                log::warn!(
                    "zstd prefix decode: {} after {before} of {uncompressed} bytes, leaving the \
                     frame to the whole-frame decoder",
                    get_error_name(code)
                );
                return Ok(None);
            }
        }
        if input.pos == consumed && decoded.len() == before && !finished {
            log::warn!(
                "zstd prefix decode: no progress after {before} of {uncompressed} bytes, \
                 leaving the frame to the whole-frame decoder"
            );
            return Ok(None);
        }
        consumed = input.pos;
        while spans.len() < wanted.len() {
            let Some(prefix) = decoded.get(next..next + LENGTH_PREFIX) else {
                break;
            };
            let len = u32::from_le_bytes(prefix.try_into().expect("four bytes")) as usize;
            let start = next + LENGTH_PREFIX;
            if decoded.len() - start < len {
                break;
            }
            if value == wanted[spans.len()] {
                spans.push((start, len));
            }
            value += 1;
            next = start + len;
        }
    }
    CONTEXT.with(|slot| *slot.borrow_mut() = Some(context));
    Ok(Some((decoded, spans)))
}

/// The values at `spans` of `decoded`, the prefix of a frame of `uncompressed`
/// bytes, as an array that owns exactly them.
///
/// `None` hands the request to the native decoder: when the values fill half
/// of the frame or more, which the export keeps as decoded instead of copying
/// (`view_detach`), so that a copy here would be memory the native path does
/// not use; and when the values do not form an array of `dtype`, which the
/// native decoder does not check.
fn copy_values(
    dtype: &DType,
    uncompressed: usize,
    decoded: &[u8],
    spans: &[(usize, usize)],
    ctx: &mut ExecutionCtx,
) -> Option<ArrayRef> {
    // Values of up to 12 bytes live in their view.
    let out_of_line = |len: usize| len > BinaryView::MAX_INLINED_SIZE;
    let total: usize = spans
        .iter()
        .filter(|&&(_, len)| out_of_line(len))
        .map(|&(_, len)| len)
        .sum();
    if total.saturating_mul(2) >= uncompressed || u32::try_from(total).is_err() {
        return None;
    }
    let mut bytes = BufferMut::<u8>::with_capacity(total);
    let mut views = BufferMut::<BinaryView>::with_capacity(spans.len());
    for &(start, len) in spans {
        let value = &decoded[start..start + len];
        // `total` fits u32, so every running offset does.
        let offset = bytes.len() as u32;
        if out_of_line(len) {
            bytes.extend_from_slice(value);
        }
        views.push(BinaryView::make_view(value, 0, offset));
    }
    let buffers: Arc<[ByteBuffer]> = Arc::from([bytes.freeze()]);
    let validity = if dtype.is_nullable() {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    match VarBinViewArray::try_new(views.freeze(), buffers, dtype.clone(), validity, ctx) {
        Ok(values) => Some(values.into_array()),
        Err(error) => {
            log::warn!("zstd prefix decode: {error}, leaving the frame to the whole-frame decoder");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex::{
        VortexSessionDefault,
        array::{
            Canonical, VortexSessionExecute,
            arrays::{FilterArray, VarBinView},
        },
        dtype::Nullability,
        encodings::zstd::ZstdData,
        session::VortexSession,
    };

    use super::*;

    const ROWS: usize = 8192;
    /// Most zstd can put into one block, and so the most a decode can
    /// produce past the value it stops at.
    const BLOCK: usize = 128 * 1024;

    fn value(row: usize) -> String {
        // lengths vary; some values are empty, some short enough to inline in a view
        if row % 41 == 3 {
            return String::new();
        }
        format!("{row:05}:{}", "source-value-".repeat(row % 37))
    }

    /// Offset in the decoded frame at which the value of `row` ends.
    fn end_of(row: usize) -> usize {
        (0..=row).map(|row| LENGTH_PREFIX + value(row).len()).sum()
    }

    fn frame(dtype: DType, rows_per_frame: usize, dictionary: bool) -> (VortexSession, ArrayRef) {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let nullable = dtype.is_nullable();
        let values = VarBinViewArray::from_iter(
            (0..ROWS).map(|row| (!nullable || row % 5 != 0).then(|| value(row))),
            dtype,
        );
        let encoded = if dictionary {
            Zstd::from_var_bin_view(&values, 3, rows_per_frame, &mut ctx)
        } else {
            Zstd::from_var_bin_view_without_dict(&values, 3, rows_per_frame, &mut ctx)
        }
        .unwrap()
        .into_array();
        (session, encoded)
    }

    fn plain() -> (VortexSession, ArrayRef) {
        frame(DType::Utf8(Nullability::NonNullable), ROWS, false)
    }

    /// The first frame of `encoded` and its decompressed size.
    fn first_frame(encoded: &ArrayRef) -> (Vec<u8>, usize) {
        let parts = encoded
            .as_typed::<Zstd>()
            .unwrap()
            .data()
            .clone()
            .into_parts(Validity::NonNullable);
        let uncompressed = parts.metadata.frames()[0].get_uncompressed_size().unwrap();
        (parts.frames[0].as_slice().to_vec(), uncompressed)
    }

    /// `encoded` with its only frame replaced by `frame`, when Vortex accepts
    /// such an array at all.
    fn with_frame(encoded: &ArrayRef, frame: &[u8]) -> VortexResult<ArrayRef> {
        let parts = encoded
            .as_typed::<Zstd>()
            .unwrap()
            .data()
            .clone()
            .into_parts(Validity::NonNullable);
        let data = ZstdData::new(
            None,
            vec![ByteBuffer::copy_from(frame)],
            parts.metadata,
            parts.n_rows,
        );
        Ok(Zstd::try_new(encoded.dtype().clone(), data, Validity::NonNullable)?.into_array())
    }

    fn filtered(child: ArrayRef, picks: Vec<usize>) -> ArrayRef {
        let mask = Mask::from_indices(child.len(), picks);
        FilterArray::new(child, mask).into_array()
    }

    /// What the native decoder returns for `array`.
    fn native(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Vec<u8>>> {
        let canonical = array.execute::<Canonical>(ctx)?.into_array();
        (0..canonical.len())
            .map(|row| {
                let scalar = canonical.execute_scalar(row, ctx)?;
                Ok(match scalar.dtype() {
                    DType::Utf8(_) => scalar.as_utf8().value().unwrap().as_bytes().to_vec(),
                    _ => scalar.as_binary().value().unwrap().to_vec(),
                })
            })
            .collect()
    }

    fn strings(array: ArrayRef, ctx: &mut ExecutionCtx) -> Vec<Vec<u8>> {
        native(array, ctx).unwrap()
    }

    /// Whether this module serves `field`. When it does, its values and type
    /// must be the native decoder's.
    fn served(field: &ArrayRef, ctx: &mut ExecutionCtx) -> bool {
        let Some(decoded) = decode_field(field, ctx).unwrap() else {
            return false;
        };
        assert_eq!(decoded.dtype(), field.dtype());
        assert!(decoded.as_typed::<VarBinView>().is_some());
        assert_eq!(strings(decoded, ctx), strings(field.clone(), ctx));
        true
    }

    #[test]
    fn slices_and_filters_at_any_depth_match_the_native_decoder() {
        for dtype in [
            DType::Utf8(Nullability::NonNullable),
            DType::Binary(Nullability::NonNullable),
            // nullable, without a null
            DType::Utf8(Nullability::Nullable),
        ] {
            let session = VortexSession::default();
            let mut ctx = session.create_execution_ctx();
            let values =
                VarBinViewArray::from_iter((0..ROWS).map(|row| Some(value(row))), dtype.clone());
            let encoded = Zstd::from_var_bin_view_without_dict(&values, 3, ROWS, &mut ctx)
                .unwrap()
                .into_array();
            // one run: the first value, an empty value, runs at every depth
            for range in [
                0..1,
                3..4,
                0..100,
                37..38,
                500..900,
                0..ROWS / 5,
                ROWS / 2..ROWS / 2 + 10,
                ROWS / 2 - 1500..ROWS / 2,
                3 * ROWS / 4..3 * ROWS / 4 + 1,
                7 * ROWS / 8 - 3..7 * ROWS / 8,
            ] {
                let field = encoded.slice(range.clone()).unwrap();
                assert!(served(&field, &mut ctx), "{dtype} {range:?}");
            }
            // gaps: over the whole frame, over a slice of it, one deep value
            for (range, picks) in [
                (0..ROWS, vec![0, 3, 64, 700]),
                (0..ROWS, vec![2, 3, 4, 44, 3000, 5000, 7000]),
                (100..6000, vec![0, 1, 899, 5899]),
                (0..ROWS, vec![7000]),
                (4000..ROWS, vec![0, 2, 3000]),
            ] {
                let field = filtered(encoded.slice(range.clone()).unwrap(), picks.clone());
                assert!(served(&field, &mut ctx), "{dtype} {range:?} {picks:?}");
            }
        }
        // and they are the values that were written
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        let picks = vec![0, 3, 44, 4096, 7000];
        let decoded = decode_field(&filtered(encoded, picks.clone()), &mut ctx)
            .unwrap()
            .unwrap();
        let written: Vec<Vec<u8>> = picks.iter().map(|&row| value(row).into_bytes()).collect();
        assert_eq!(strings(decoded, &mut ctx), written);
    }

    #[test]
    fn a_decode_ends_within_one_block_of_its_last_value() {
        let (_session, encoded) = plain();
        let (frame, uncompressed) = first_frame(&encoded);
        assert_eq!(uncompressed, end_of(ROWS - 1));
        for row in [0, 1, ROWS / 8, ROWS / 4, ROWS / 2, 3 * ROWS / 4, ROWS - 2] {
            let (decoded, spans) = decode_leading_values(&frame, uncompressed, &[row])
                .unwrap()
                .unwrap();
            assert_eq!(spans.len(), 1);
            assert_eq!(
                &decoded[spans[0].0..spans[0].0 + spans[0].1],
                value(row).as_bytes()
            );
            assert!(
                (end_of(row)..=(end_of(row) + BLOCK).min(uncompressed)).contains(&decoded.len()),
                "row {row} ends at {} and decoded {} of {uncompressed} bytes",
                end_of(row),
                decoded.len()
            );
            // never more than the frame, whatever was decoded of it
            assert_eq!(decoded.capacity(), uncompressed);
        }
        // the last value of the frame, with others before it
        let wanted = [0, 3, ROWS - 1];
        let (decoded, spans) = decode_leading_values(&frame, uncompressed, &wanted)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.len(), uncompressed);
        for (&row, &(start, len)) in wanted.iter().zip(&spans) {
            assert_eq!(&decoded[start..start + len], value(row).as_bytes());
        }
        // one value more than the frame holds is not an error: the request
        // is then left to the native decoder
        assert!(
            decode_leading_values(&frame, uncompressed, &[ROWS])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn requests_the_native_decoder_serves_as_well_are_left_alone() {
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        // the whole frame, its last value, a run that ends in its tail
        assert!(!served(&encoded, &mut ctx));
        for range in [ROWS - 1..ROWS, ROWS - 10..ROWS, 0..ROWS - 100] {
            let field = encoded.slice(range.clone()).unwrap();
            assert!(!served(&field, &mut ctx), "{range:?}");
        }
        // a filter reaching the last row, an empty filter
        for picks in [vec![0, ROWS - 1], vec![]] {
            let field = filtered(encoded.clone(), picks.clone());
            assert!(!served(&field, &mut ctx), "{picks:?}");
        }
        // dense: more values to copy than values left out
        let field = encoded.slice(0..ROWS / 2 + 1).unwrap();
        assert!(!served(&field, &mut ctx));
        let field = filtered(encoded.clone(), (0..3 * ROWS / 4).step_by(2).collect());
        assert!(!served(&field, &mut ctx));
        // the same rows, fewer of them
        let field = filtered(encoded.clone(), (0..3 * ROWS / 4).step_by(8).collect());
        assert!(served(&field, &mut ctx));
        // dense: more than a third of the frame, with most of it left out
        assert!(!served(&encoded.slice(0..ROWS / 3 + 2).unwrap(), &mut ctx));
        let field = filtered(encoded.clone(), (1..ROWS / 2).collect());
        assert!(!served(&field, &mut ctx));
        // up to a third is served
        assert!(served(&encoded.slice(0..ROWS / 3).unwrap(), &mut ctx));
        // a frame of less than one zstd block: nothing could be left out
        let small = VarBinViewArray::from_iter(
            (0..400).map(|row| Some(value(row))),
            DType::Utf8(Nullability::NonNullable),
        );
        let small = Zstd::from_var_bin_view_without_dict(&small, 3, ROWS, &mut ctx)
            .unwrap()
            .into_array();
        assert!(first_frame(&small).1 < BLOCK);
        assert!(!served(&small.slice(0..1).unwrap(), &mut ctx));
        // and of a little more than two: its first half is worth it, a
        // value with less than a block behind it is not
        let two = VarBinViewArray::from_iter(
            (0..1200).map(|row| Some(value(row))),
            DType::Utf8(Nullability::NonNullable),
        );
        let two = Zstd::from_var_bin_view_without_dict(&two, 3, ROWS, &mut ctx)
            .unwrap()
            .into_array();
        assert!((2 * BLOCK..3 * BLOCK).contains(&first_frame(&two).1));
        assert!(served(&two.slice(0..1).unwrap(), &mut ctx));
        assert!(served(&two.slice(599..600).unwrap(), &mut ctx));
        assert!(!served(&two.slice(899..900).unwrap(), &mut ctx));
        // a column with nulls
        let (session, encoded) = frame(DType::Utf8(Nullability::Nullable), ROWS, false);
        let mut ctx = session.create_execution_ctx();
        for range in [0..10, 1..2] {
            let field = encoded.slice(range.clone()).unwrap();
            assert!(!served(&field, &mut ctx), "{range:?}");
        }
        assert!(!served(&filtered(encoded, vec![1, 7]), &mut ctx));
    }

    #[test]
    fn values_larger_than_the_estimate_do_not_cost_more_memory_than_the_frame() {
        // three large values among small ones: by rows the request is a
        // small part of the frame, by bytes it is most of it
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = VarBinViewArray::from_iter(
            (0..ROWS).map(|row| match row {
                10..13 => Some(format!("{row}:").repeat(120_000)),
                _ => Some(format!("{row:05}:{}", "v".repeat(row % 90))),
            }),
            DType::Utf8(Nullability::NonNullable),
        );
        let encoded = Zstd::from_var_bin_view_without_dict(&values, 3, ROWS, &mut ctx)
            .unwrap()
            .into_array();
        let (_, uncompressed) = first_frame(&encoded);
        let large: usize = (10..13).map(|row| format!("{row}:").len() * 120_000).sum();
        assert!(large * 2 >= uncompressed);
        assert!(!served(&encoded.slice(10..13).unwrap(), &mut ctx));
        // two of them are less than half of it
        assert!(served(&encoded.slice(10..12).unwrap(), &mut ctx));
    }

    #[test]
    fn decoded_values_own_exactly_their_bytes() {
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        let (_, uncompressed) = first_frame(&encoded);
        // an empty value, a value inlined in its view, long values
        let picks = vec![3, 37, 40, 5000];
        assert!(value(37).len() <= BinaryView::MAX_INLINED_SIZE);
        let out_of_line: usize = [40, 5000].iter().map(|&row| value(row).len()).sum();
        let decoded = decode_field(&filtered(encoded, picks.clone()), &mut ctx)
            .unwrap()
            .unwrap();
        let views = decoded.as_typed::<VarBinView>().unwrap();
        let held: usize = views.data_buffers().iter().map(|buffer| buffer.len()).sum();
        assert_eq!(held, out_of_line);
        assert_eq!(
            decoded.nbytes() as usize,
            out_of_line + picks.len() * size_of::<BinaryView>()
        );
        assert!(decoded.nbytes() as usize * 100 < uncompressed);
    }

    #[test]
    fn the_context_of_a_thread_keeps_no_part_of_a_frame() {
        let (_session, encoded) = plain();
        let (frame, uncompressed) = first_frame(&encoded);
        std::thread::spawn(move || {
            for row in [ROWS - 1, 0, ROWS / 2] {
                decode_leading_values(&frame, uncompressed, &[row])
                    .unwrap()
                    .unwrap();
            }
            let kept = CONTEXT
                .with(|slot| slot.borrow().as_ref().map(DCtx::sizeof))
                .expect("the context is kept for the next decode");
            // one compressed block and the tables, not the window the frame
            // was written with
            assert!(
                kept < 3 * BLOCK && kept < uncompressed / 4,
                "context holds {kept} bytes after a {uncompressed} byte frame"
            );
        })
        .join()
        .unwrap();
    }

    #[test]
    fn decodes_on_several_threads_do_not_share_state() {
        let (session, encoded) = plain();
        std::thread::scope(|scope| {
            for thread in 0..8usize {
                let (session, encoded) = (&session, &encoded);
                scope.spawn(move || {
                    let mut ctx = session.create_execution_ctx();
                    for round in 0..20usize {
                        let first = (thread * 911 + round * 367) % (ROWS / 2);
                        let picks = vec![first, first + 5, first + 6, first + ROWS / 4];
                        let decoded =
                            decode_field(&filtered(encoded.clone(), picks.clone()), &mut ctx)
                                .unwrap()
                                .unwrap_or_else(|| panic!("{picks:?} must decode a prefix"));
                        let written: Vec<Vec<u8>> =
                            picks.iter().map(|&row| value(row).into_bytes()).collect();
                        assert_eq!(strings(decoded, &mut ctx), written, "{picks:?}");
                    }
                });
            }
        });
    }

    #[test]
    fn trained_dictionaries_keep_the_native_decoder() {
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let values = VarBinViewArray::from_iter(
            (0..ROWS).map(|row| {
                Some(format!(
                    "{row:05} service-{} {}",
                    row % 13,
                    format!("event-{} ", row % 101).repeat(60 + row % 17)
                ))
            }),
            DType::Utf8(Nullability::NonNullable),
        );
        let encoded = Zstd::from_var_bin_view(&values, 3, ROWS / 8, &mut ctx)
            .unwrap()
            .into_array();
        let parts = encoded
            .as_typed::<Zstd>()
            .unwrap()
            .data()
            .clone()
            .into_parts(Validity::NonNullable);
        assert!(
            parts.dictionary.is_some(),
            "fixture must train a dictionary"
        );
        let field = encoded.slice(0..10).unwrap();
        assert!(!served(&field, &mut ctx));
        // the same request without the dictionary is one this module serves
        let plain = Zstd::from_var_bin_view_without_dict(&values, 3, ROWS / 8, &mut ctx)
            .unwrap()
            .into_array();
        let field = plain.slice(0..10).unwrap();
        assert!(served(&field, &mut ctx));
    }

    #[test]
    fn several_frames_decode_only_requests_inside_the_first() {
        let (session, encoded) = frame(DType::Utf8(Nullability::NonNullable), ROWS / 2, false);
        let mut ctx = session.create_execution_ctx();
        let parts = encoded
            .as_typed::<Zstd>()
            .unwrap()
            .data()
            .clone()
            .into_parts(Validity::NonNullable);
        assert_eq!(parts.frames.len(), 2);
        // anywhere in the first frame but its tail
        for range in [
            0..100,
            300..400,
            ROWS / 4..ROWS / 4 + 2,
            ROWS / 3..ROWS / 3 + 1,
        ] {
            let field = encoded.slice(range.clone()).unwrap();
            assert!(served(&field, &mut ctx), "{range:?}");
        }
        assert!(served(
            &filtered(encoded.clone(), vec![1, ROWS / 3]),
            &mut ctx
        ));
        // its last value, inside the second frame, spanning both, in both
        for range in [
            ROWS / 2 - 1..ROWS / 2,
            ROWS / 2..ROWS / 2 + 1,
            ROWS / 2 + 5..ROWS / 2 + 50,
            ROWS / 2 - 5..ROWS / 2 + 5,
        ] {
            let field = encoded.slice(range.clone()).unwrap();
            assert!(!served(&field, &mut ctx), "{range:?}");
        }
        assert!(!served(
            &filtered(encoded.clone(), vec![1, ROWS / 2 + 7]),
            &mut ctx
        ));
        // a request the first frame cannot serve is handed back, not failed
        let frame0 = parts.frames[0].as_slice();
        let size0 = parts.metadata.frames()[0].get_uncompressed_size().unwrap();
        assert!(
            decode_leading_values(frame0, size0, &[0, ROWS / 2])
                .unwrap()
                .is_none()
        );

        // frames of unequal size: the first holds 6,000 values, an even
        // share is 4,096, and only requests within the share are taken
        let (session, encoded) = frame(DType::Utf8(Nullability::NonNullable), 6000, false);
        let mut ctx = session.create_execution_ctx();
        assert!(served(&encoded.slice(2000..2001).unwrap(), &mut ctx));
        assert!(!served(&encoded.slice(4096..4097).unwrap(), &mut ctx));
        assert!(!served(&encoded.slice(6000..6001).unwrap(), &mut ctx));
    }

    #[test]
    fn struct_chunks_keep_other_columns_and_respect_the_switch() {
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        let source = encoded.slice(ROWS / 2..ROWS / 2 + 50).unwrap();
        let other = VarBinViewArray::from_iter(
            (0..50).map(|row| Some(format!("k{row}"))),
            DType::Utf8(Nullability::NonNullable),
        )
        .into_array();
        let chunk = StructArray::try_new(
            ["_source", "other"].into(),
            vec![source.clone(), other.clone()],
            50,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();

        set_source_prefix_decode(false);
        let untouched = decode_requested_prefixes(chunk.clone(), &mut ctx).unwrap();
        set_source_prefix_decode(true);
        assert!(
            untouched.as_typed::<Struct>().unwrap().fields()[0]
                .as_typed::<Zstd>()
                .is_some()
        );

        let rewritten = decode_requested_prefixes(chunk, &mut ctx).unwrap();
        let fields = rewritten.as_typed::<Struct>().unwrap().fields().to_vec();
        assert!(
            fields[0].as_typed::<Zstd>().is_none(),
            "_source must be decoded"
        );
        assert_eq!(
            strings(fields[0].clone(), &mut ctx),
            strings(source, &mut ctx)
        );
        assert_eq!(
            strings(fields[1].clone(), &mut ctx),
            strings(other, &mut ctx)
        );
    }

    #[test]
    fn broken_frames_are_left_to_the_native_decoder() {
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        let (frame, uncompressed) = first_frame(&encoded);
        let mut padded = frame.clone();
        padded.extend_from_slice(&[0u8; 16]);
        let mut twice = frame.clone();
        twice.extend_from_slice(&frame);
        for (name, broken) in [
            ("cut short", &frame[..frame.len() - 5]),
            ("cut in half", &frame[..frame.len() / 2]),
            ("followed by bytes", padded.as_slice()),
            ("followed by a frame", twice.as_slice()),
        ] {
            // the stream is not even started
            assert!(
                decode_leading_values(broken, uncompressed, &[0])
                    .unwrap()
                    .is_none(),
                "{name}"
            );
            // and the request fails as it does without this module
            let array = with_frame(&encoded, broken).unwrap();
            for range in [0..1, ROWS / 2..ROWS / 2 + 1] {
                let field = array.slice(range).unwrap();
                assert!(decode_field(&field, &mut ctx).unwrap().is_none(), "{name}");
                assert!(native(field, &mut ctx).is_err(), "{name}");
            }
        }
        assert!(
            decode_leading_values(b"not a zstd frame", uncompressed, &[0])
                .unwrap()
                .is_none()
        );
        // a frame of another size than its metadata says
        assert!(
            decode_leading_values(&frame, uncompressed + 1, &[0])
                .unwrap()
                .is_none()
        );
        // none of this is left behind in the thread's context
        let (decoded, spans) = decode_leading_values(&frame, uncompressed, &[9])
            .unwrap()
            .unwrap();
        assert_eq!(
            &decoded[spans[0].0..spans[0].0 + spans[0].1],
            value(9).as_bytes()
        );
    }

    #[test]
    fn damaged_frames_never_decode_to_other_values() {
        let (session, encoded) = plain();
        let mut ctx = session.create_execution_ctx();
        let (frame, _) = first_frame(&encoded);
        // each request over the intact frame and, below, over a damaged one
        type Request = Box<dyn Fn(&ArrayRef) -> ArrayRef>;
        let requests: [Request; 3] = [
            Box::new(|array| array.slice(0..20).unwrap()),
            Box::new(|array| array.slice(ROWS / 2..ROWS / 2 + 3).unwrap()),
            Box::new(|array| filtered(array.clone(), vec![5, 3000, 7000])),
        ];
        let written: Vec<Vec<Vec<u8>>> = requests
            .iter()
            .map(|request| strings(request(&encoded), &mut ctx))
            .collect();
        // (served and equal to native, served where native fails, left to native)
        let mut outcomes = (0usize, 0usize, 0usize);
        for position in (0..frame.len()).step_by((frame.len() / 61).max(1)) {
            let mut damaged = frame.clone();
            damaged[position] ^= 0x55;
            // a header that states another size is not an array at all
            let Ok(array) = with_frame(&encoded, &damaged) else {
                continue;
            };
            for (request, written) in requests.iter().zip(&written) {
                let field = request(&array);
                let decoded = decode_field(&field, &mut ctx)
                    .unwrap_or_else(|error| panic!("byte {position}: {error}"));
                match (decoded, native(field, &mut ctx)) {
                    (Some(decoded), Ok(whole)) => {
                        assert_eq!(strings(decoded, &mut ctx), whole, "byte {position}");
                        outcomes.0 += 1;
                    }
                    // the damage lies behind the last requested value: the
                    // values in front of it are the ones that were written
                    (Some(decoded), Err(_)) => {
                        assert_eq!(&strings(decoded, &mut ctx), written, "byte {position}");
                        outcomes.1 += 1;
                    }
                    (None, _) => outcomes.2 += 1,
                }
            }
        }
        eprintln!("damaged frames: {outcomes:?}");
        assert!(outcomes.1 > 0 && outcomes.2 > 0, "{outcomes:?}");
    }

    #[test]
    fn a_frame_that_does_not_state_its_size_is_not_decoded_here() {
        let (_session, encoded) = plain();
        let (frame, uncompressed) = first_frame(&encoded);
        let bytes = zstd::bulk::decompress(&frame, uncompressed).unwrap();
        // a stream of unknown length writes no content size
        let unsized_frame = zstd::stream::encode_all(bytes.as_slice(), 3).unwrap();
        assert!(matches!(get_frame_content_size(&unsized_frame), Ok(None)));
        assert!(
            decode_leading_values(&unsized_frame, uncompressed, &[0])
                .unwrap()
                .is_none()
        );
        // Vortex refuses to build an array over such a frame, so the native
        // decoder never sees one either
        assert!(with_frame(&encoded, &unsized_frame).is_err());
    }
}
