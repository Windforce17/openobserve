// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

use vortex::{
    VortexSessionDefault,
    array::{VortexSessionExecute, arrays::PrimitiveArray, validity::Validity},
    compressor::BtrBlocksCompressorBuilder,
    dtype::{DType, Nullability},
    session::VortexSession,
};

use super::*;

fn assert_equal(left: &ArrayRef, right: &ArrayRef, ctx: &mut ExecutionCtx) {
    assert_eq!(left.dtype(), right.dtype());
    assert_eq!(left.len(), right.len());
    for row in 0..left.len() {
        assert_eq!(
            left.execute_scalar(row, ctx).unwrap(),
            right.execute_scalar(row, ctx).unwrap(),
            "row {row}"
        );
    }
}

#[test]
fn exact_compaction_removes_holes_even_with_repeated_views_below_heuristic() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let payload = ByteBuffer::from(b"first-long-value!UNREFERENCED-BYTESlast-long-value!".to_vec());
    let first = BinaryView::make_view(&payload[..17], 0, 0);
    let last_offset = payload.len() - 16;
    let last = BinaryView::make_view(&payload[last_offset..], 0, last_offset as u32);
    let views = (0..8192)
        .map(|row| if row % 2 == 0 { first } else { last })
        .collect();
    let array = VarBinViewArray::try_new(
        views,
        vec![payload.clone()].into(),
        DType::Utf8(Nullability::NonNullable),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap();
    // Both the 128 B/row gate and even threshold=1 are blind to duplicate views.
    assert_eq!(
        array.compact_buffers(&mut ctx).unwrap().buffer(0).len(),
        payload.len()
    );
    assert_eq!(
        array
            .compact_with_threshold(1.0, &mut ctx)
            .unwrap()
            .buffer(0)
            .len(),
        payload.len()
    );
    let compact = compact_views(&array, &mut ctx).unwrap();
    assert_eq!(compact.buffer(0).len(), 33);
    assert_equal(&array.into_array(), &compact.into_array(), &mut ctx);
}

#[test]
fn exact_compaction_preserves_overlap_nulls_and_inline_values() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let payload = ByteBuffer::from(b"0123456789abcdefghijklmnopqrstuvwxyzUNUSED".to_vec());
    let views = [
        BinaryView::make_view(&payload[2..22], 0, 2),
        BinaryView::make_view(&payload[10..30], 0, 10),
        BinaryView::make_view(&payload[30..], 0, 30),
        BinaryView::new_inlined(b"ok"),
    ]
    .into_iter()
    .collect();
    let validity = Validity::from_iter([true, true, false, true]);
    let array = VarBinViewArray::try_new(
        views,
        vec![payload].into(),
        DType::Utf8(Nullability::Nullable),
        validity,
        &mut ctx,
    )
    .unwrap();
    let compact = compact_views(&array, &mut ctx).unwrap();
    assert_eq!(
        compact.buffer(0).len(),
        28,
        "copy the union, not overlapping bytes twice"
    );
    assert!(compact.views()[2].is_empty());
    assert_equal(&array.into_array(), &compact.into_array(), &mut ctx);
}

#[test]
fn sparse_string_finishing_preserves_rows_and_bounds_encoded_size() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let strings = (0..16384)
        .map(|i| {
            (i % 64 == 0).then(|| {
                format!(
                    "https://service.example.com/path/{}/repeated-prefix",
                    i % 512
                )
            })
        })
        .collect::<Vec<_>>();
    let array =
        VarBinViewArray::from_iter_nullable_str(strings.iter().map(|s| s.as_deref())).into_array();
    let candidate = compressor.compress(&array, &mut ctx).unwrap();
    let out = finish_strings(candidate, &compressor, &mut ctx).unwrap();
    assert!(
        out.nbytes() < 4096,
        "sparse values or bitmap stayed raw: {}",
        out.nbytes()
    );
    assert!(crate::container::is_ctx_serializable(&out));
    assert_equal(&array, &out, &mut ctx);
}

#[test]
fn masked_constant_bitmap_is_compressed_and_roundtrips() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let array = VarBinViewArray::from_iter_nullable_str(
        (0..65536).map(|i| (i % 8192 < 4).then_some("constant")),
    )
    .into_array();
    let candidate = compressor.compress(&array, &mut ctx).unwrap();
    assert!(candidate.nbytes() >= 8192);
    let out = finish_strings(candidate, &compressor, &mut ctx).unwrap();
    assert!(out.nbytes() < 1024);
    assert!(crate::container::is_ctx_serializable(&out));
    assert_equal(&array, &out, &mut ctx);
}

#[test]
fn non_string_leaves_are_not_changed() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let array = PrimitiveArray::from_iter(0..8192i64).into_array();
    let out = finish_strings(array.clone(), &compressor, &mut ctx).unwrap();
    assert!(ArrayRef::ptr_eq(&array, &out));
}

#[test]
fn compact_buffers_and_views_are_shared_when_fully_referenced() {
    let mut ctx = VortexSession::default().create_execution_ctx();
    let array = VarBinViewArray::from_iter_str(["a sufficiently long value", "another long value"]);
    let out = compact_views(&array, &mut ctx).unwrap();
    assert!(ArrayRef::ptr_eq(array.as_ref(), out.as_ref()));
    assert_eq!(array.views().as_ptr(), out.views().as_ptr());
    assert_eq!(array.buffer(0).as_ptr(), out.buffer(0).as_ptr());
}

#[test]
fn encoded_passthrough_is_pointer_equal_and_dict_is_not_replaced() {
    use vortex::array::arrays::DictArray;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let dict = DictArray::try_new(
        PrimitiveArray::from_iter((0..8192).map(|i| (i % 2) as u32)).into_array(),
        VarBinViewArray::from_iter_str(["one repeated long value", "another repeated long value"])
            .into_array(),
    )
    .unwrap()
    .into_array();
    let finished = finish_strings(dict.clone(), &compressor, &mut ctx).unwrap();
    assert!(ArrayRef::ptr_eq(&dict, &finished));
    let counter = std::sync::atomic::AtomicU64::new(0);
    let passed =
        crate::container::compress_or_pass_docs(&dict, &compressor, &mut ctx, &session, &counter)
            .unwrap();
    assert!(ArrayRef::ptr_eq(&dict, &passed));
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[test]
fn binary_and_varbin_inputs_preserve_nulls_and_bytes() {
    use vortex::array::arrays::VarBinArray;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    for dtype in [
        DType::Binary(Nullability::Nullable),
        DType::Utf8(Nullability::Nullable),
    ] {
        let original = VarBinArray::from_iter(
            [
                Some(b"long value with spaces".as_slice()),
                None,
                Some(b"another long value".as_slice()),
            ],
            dtype,
        );
        let input = original.into_array();
        let compact = compact_strings(&input, &mut ctx).unwrap();
        assert!(compact.is::<VarBinView>());
        assert_equal(&input, &compact, &mut ctx);
        let out = finish_strings(compact, &compressor, &mut ctx).unwrap();
        assert_equal(&input, &out, &mut ctx);
    }
}

#[test]
fn zstd_trial_bounds_repeated_logical_values_not_only_physical_buffers() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let payload = ByteBuffer::from(vec![b'x'; 4096]);
    let view = BinaryView::make_view(&payload, 0, 0);
    let input = VarBinViewArray::try_new(
        (0..4096).map(|_| view).collect(),
        vec![payload].into(),
        DType::Utf8(Nullability::NonNullable),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap();
    assert!(input.nbytes() < ZSTD_MAX_BYTES);
    assert!(!zstd_is_bounded(&input, &mut ctx).unwrap());
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let out = finish_strings(input.clone().into_array(), &compressor, &mut ctx).unwrap();
    assert!(out.is::<VarBinView>());
    assert_equal(&input.into_array(), &out, &mut ctx);
}

#[test]
fn zstd_sliced_validity_rebuild_preserves_offsets() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let compressor = BtrBlocksCompressorBuilder::from_session(&session)
        .with_compact()
        .build();
    let array = VarBinViewArray::from_iter_nullable_str(
        (0..32768).map(|i| (i % 8192 < 4).then_some("a long repeated value")),
    );
    let compressed =
        Zstd::from_var_bin_view_without_dict(&array, ZSTD_LEVEL, ZSTD_FRAME_ROWS, &mut ctx)
            .unwrap()
            .into_array();
    let sliced = compressed.slice(1..30000).unwrap();
    let out = finish_strings(sliced.clone(), &compressor, &mut ctx).unwrap();
    assert_equal(&sliced, &out, &mut ctx);
}

#[test]
fn view_ranges_cross_u32_without_wrapping_and_offsets_are_checked() {
    let max = u32::MAX as usize;
    if usize::BITS > 32 {
        assert_eq!(view_end(u32::MAX, 16).unwrap(), max + 16);
        assert_eq!(compacted_offset(max - 16, 0, max).unwrap(), 16);
        assert!(compacted_offset(0, 1, max).is_err());
    } else {
        assert!(view_end(u32::MAX, 16).is_err());
    }
    assert_eq!(compacted_offset(0, 0, max).unwrap(), u32::MAX);
    assert!(compacted_offset(2, 0, 1).is_err());
    assert!(compacted_offset(0, usize::MAX, 1).is_err());
}
