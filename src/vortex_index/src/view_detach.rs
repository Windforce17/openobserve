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

//! Export a scanned chunk to Arrow without keeping a decoded chunk alive for
//! the few values a batch references.
//!
//! A string chunk decodes into one buffer (about 10 MB for `_source`). After
//! a row selection the exported view column references a few values of it,
//! and the buffer lives as long as the batch does: a `TopK` above the scan
//! keeps the batch of every row in its heap until the search ends. The
//! exporter's own compaction copies scattered values but keeps a contiguous
//! run as a slice of the decoded buffer, and a slice holds the whole buffer
//! while Arrow reports only the slice. A single row is such a run, so one
//! selected row per chunk kept every decoded chunk of a file.
//!
//! Here the buffers are exported as decoded, and a view column whose values
//! fill less than half of its buffers is replaced by a copy of those values.
//!
//! The other buffers of a selected batch are slices too: one row of a short
//! string column holds the 16-byte views of its whole chunk. Arrow cannot see
//! the allocation behind a slice, so a batch of at most
//! [`SMALL_BATCH_ROWS`] rows is copied into buffers of its own, which costs
//! no more than the batch is large.

use arrow::{
    array::{
        Array, ArrayData, ArrayRef as ArrowArrayRef, GenericByteViewArray, MutableArrayData,
        RecordBatch, RecordBatchOptions, StructArray, make_array,
    },
    datatypes::{BinaryViewType, ByteViewType, DataType, Field, StringViewType},
};
use vortex::{
    array::{ArrayRef, ExecutionCtx},
    arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers},
    session::VortexSession,
};

use crate::error::{Result, VixError};

/// A view column keeps its data buffers when the values it references fill at
/// least 1 / this of them; below that the values are copied out.
const MIN_REFERENCED_SHARE: usize = 2;
/// Largest batch that is copied into buffers of its own. A row selection
/// emits a few rows per chunk; a scan emits a chunk (thousands of rows).
const SMALL_BATCH_ROWS: usize = 1024;

/// Export the struct `array` of a scan as a record batch of `data_type`.
pub(crate) fn export_record_batch(
    session: &VortexSession,
    array: ArrayRef,
    data_type: &DataType,
    ctx: &mut ExecutionCtx,
) -> Result<RecordBatch> {
    let target = Field::new("", data_type.clone(), array.dtype().is_nullable());
    let options = ArrowExportOptions::default().with(CompactBuffers(false));
    let exported = session
        .arrow()
        .exporter(&options)
        .execute_arrow(array, Some(&target), ctx)?;
    let structure = exported
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            VixError::Malformed("vortex scan did not produce a struct array".to_string())
        })?;
    detach_batch(RecordBatch::from(structure))
}

/// Bound what `batch` keeps alive by what it references:
/// - a string or binary view array, at any nesting depth, whose values fill less than 1 /
///   [`MIN_REFERENCED_SHARE`] of its data buffers is replaced by a copy that owns exactly those
///   values;
/// - in a batch of at most [`SMALL_BATCH_ROWS`] rows every other flat column is copied as well.
///
/// A batch that needs neither is returned as it is.
pub(crate) fn detach_batch(batch: RecordBatch) -> Result<RecordBatch> {
    let small = (1..=SMALL_BATCH_ROWS).contains(&batch.num_rows());
    let mut columns: Option<Vec<ArrowArrayRef>> = None;
    for (index, column) in batch.columns().iter().enumerate() {
        let data_type = column.data_type();
        if !small
            && !matches!(data_type, DataType::Utf8View | DataType::BinaryView)
            && !data_type.is_nested()
        {
            continue;
        }
        if let Some(detached) = detach(&column.to_data(), small)? {
            columns.get_or_insert_with(|| batch.columns().to_vec())[index] = make_array(detached);
        }
    }
    let Some(columns) = columns else {
        return Ok(batch);
    };
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// `Some(data)` when `data` or an array below it was replaced. `small` asks
/// for a copy of a flat array even when it is not a sparse view array.
fn detach(data: &ArrayData, small: bool) -> Result<Option<ArrayData>> {
    let data_type = data.data_type();
    let mut detached = match data_type {
        DataType::Utf8View => compact::<StringViewType>(data),
        DataType::BinaryView => compact::<BinaryViewType>(data),
        _ => None,
    };
    let flat = data_type.is_primitive()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::Utf8View
                | DataType::BinaryView
        );
    if flat {
        if small {
            // Also after a compaction: it keeps the views of an array that
            // has no out-of-line value, and those are a slice of the chunk's.
            let owned = {
                let source = detached.as_ref().unwrap_or(data);
                let mut copy = MutableArrayData::new(vec![source], false, source.len());
                copy.try_extend(0, 0, source.len())?;
                copy.freeze()
            };
            detached = Some(owned);
        }
        return Ok(detached);
    }
    let mut children: Option<Vec<ArrayData>> = None;
    for (index, child) in data.child_data().iter().enumerate() {
        if let Some(detached) = detach(child, false)? {
            children.get_or_insert_with(|| data.child_data().to_vec())[index] = detached;
        }
    }
    match children {
        None => Ok(None),
        Some(children) => Ok(Some(
            data.clone().into_builder().child_data(children).build()?,
        )),
    }
}

/// A copy of the view array `data` that owns only its values, when they fill
/// less than 1 / [`MIN_REFERENCED_SHARE`] of its data buffers.
fn compact<T: ByteViewType + ?Sized>(data: &ArrayData) -> Option<ArrayData> {
    let array = GenericByteViewArray::<T>::from(data.clone());
    let backing: usize = array.data_buffers().iter().map(|buffer| buffer.len()).sum();
    let referenced = array.total_buffer_bytes_used();
    (referenced.saturating_mul(MIN_REFERENCED_SHARE) < backing).then(|| array.gc().into_data())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use arrow::{
        array::{Int64Array, StringViewArray},
        buffer::{Buffer, ScalarBuffer},
        datatypes::{Fields, Schema},
    };

    use super::*;

    const VALUE_LEN: usize = 100;

    /// The allocation behind a data buffer; records when it is freed.
    struct Backing {
        bytes: Vec<u8>,
        freed: Arc<AtomicBool>,
    }

    impl Drop for Backing {
        fn drop(&mut self) {
            self.freed.store(true, Ordering::SeqCst);
        }
    }

    fn value(row: usize) -> String {
        format!("{row:04}-").repeat(VALUE_LEN / 5)
    }

    /// A string view array of `selected` rows out of `rows` values stored in
    /// one buffer, as a row selection leaves it, and the flag set when that
    /// buffer is freed.
    fn selected_views(rows: usize, selected: &[usize]) -> (StringViewArray, Arc<AtomicBool>) {
        let mut bytes = Vec::with_capacity(rows * VALUE_LEN);
        for row in 0..rows {
            bytes.extend_from_slice(value(row).as_bytes());
        }
        let views: Vec<u128> = selected
            .iter()
            .map(|&row| {
                // An out-of-line view: length, the value's first four bytes,
                // buffer index 0 and the offset, each a little-endian u32.
                let offset = row * VALUE_LEN;
                let prefix: [u8; 4] = bytes[offset..offset + 4].try_into().expect("prefix");
                VALUE_LEN as u128
                    | (u32::from_le_bytes(prefix) as u128) << 32
                    | (offset as u128) << 96
            })
            .collect();
        let freed = Arc::new(AtomicBool::new(false));
        let backing = Arc::new(Backing {
            bytes,
            freed: Arc::clone(&freed),
        });
        let pointer = std::ptr::NonNull::new(backing.bytes.as_ptr() as *mut u8).expect("pointer");
        // SAFETY: `backing` owns the immutable bytes at `pointer` for the buffer's lifetime.
        let buffer =
            unsafe { Buffer::from_custom_allocation(pointer, backing.bytes.len(), backing) };
        let array = StringViewArray::try_new(ScalarBuffer::from(views), vec![buffer], None)
            .expect("view array");
        (array, freed)
    }

    fn batch_of(source: StringViewArray) -> RecordBatch {
        let rows = source.len() as i64;
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("_source", DataType::Utf8View, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(source),
            ],
        )
        .expect("batch")
    }

    fn strings(batch: &RecordBatch) -> Vec<String> {
        let column = batch.column_by_name("_source").expect("_source");
        let column = column
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("string view");
        column
            .iter()
            .map(|v| v.expect("value").to_string())
            .collect()
    }

    #[test]
    fn a_few_rows_of_a_chunk_do_not_keep_its_decoded_buffer() {
        let (source, freed) = selected_views(4096, &[7, 2900]);
        let output = detach_batch(batch_of(source)).expect("detach");
        assert!(
            freed.load(Ordering::SeqCst),
            "the batch still holds the decoded buffer"
        );
        assert_eq!(strings(&output), vec![value(7), value(2900)]);
        let column = output.column_by_name("_source").expect("_source");
        let column = column
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("string view");
        let held: usize = column.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(held, 2 * VALUE_LEN);
    }

    #[test]
    fn one_row_of_a_chunk_does_not_keep_its_decoded_buffer() {
        let (source, freed) = selected_views(4096, &[2048]);
        let output = detach_batch(batch_of(source)).expect("detach");
        assert!(freed.load(Ordering::SeqCst));
        assert_eq!(strings(&output), vec![value(2048)]);
    }

    /// A buffer of `values` whose allocation records when it is freed.
    fn tracked_buffer<T: arrow::datatypes::ArrowNativeType + std::panic::RefUnwindSafe>(
        values: Vec<T>,
    ) -> (Buffer, Arc<AtomicBool>) {
        struct Tracked<T> {
            values: Vec<T>,
            freed: Arc<AtomicBool>,
        }
        impl<T> Drop for Tracked<T> {
            fn drop(&mut self) {
                self.freed.store(true, Ordering::SeqCst);
            }
        }
        let freed = Arc::new(AtomicBool::new(false));
        let len = std::mem::size_of_val(values.as_slice());
        let tracked = Arc::new(Tracked {
            values,
            freed: Arc::clone(&freed),
        });
        let pointer = std::ptr::NonNull::new(tracked.values.as_ptr() as *mut u8).expect("pointer");
        // SAFETY: `tracked` owns the immutable values at `pointer` for the buffer's lifetime.
        let buffer = unsafe { Buffer::from_custom_allocation(pointer, len, tracked) };
        (buffer, freed)
    }

    #[test]
    fn a_selected_row_does_not_keep_the_other_buffers_of_its_chunk() {
        // one row out of a decoded chunk of 8192: the timestamp values and
        // the views of a short (inline) string column are slices of the chunk
        let (timestamps, timestamps_freed) = tracked_buffer((0..8192i64).collect());
        let users: Vec<u128> = (0..8192u128).map(|row| 4 | (row % 10 + 48) << 32).collect();
        let (views, views_freed) = tracked_buffer(users);
        let timestamp = Int64Array::new(ScalarBuffer::new(timestamps, 5000, 1), None);
        // the decoded chunk's data buffer travels along although no view uses it
        let (unused, unused_freed) = tracked_buffer(vec![0u8; 65536]);
        let user = StringViewArray::try_new(ScalarBuffer::new(views, 5000, 1), vec![unused], None)
            .expect("inline views");
        let expected_user = user.value(0).to_string();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("user_id", DataType::Utf8View, false),
            ])),
            vec![Arc::new(timestamp), Arc::new(user)],
        )
        .expect("batch");
        let output = detach_batch(batch).expect("detach");
        assert!(timestamps_freed.load(Ordering::SeqCst));
        assert!(views_freed.load(Ordering::SeqCst));
        assert!(unused_freed.load(Ordering::SeqCst));
        let timestamp = output
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(timestamp.values().as_ref(), &[5000]);
        let user = output
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("string view");
        assert_eq!(user.value(0), expected_user);
    }

    #[test]
    fn a_column_that_uses_half_of_its_buffer_is_not_copied() {
        let selected: Vec<usize> = (0..2048).collect();
        let (source, freed) = selected_views(4096, &selected);
        let before = source.data_buffers()[0].as_ptr();
        let output = detach_batch(batch_of(source)).expect("detach");
        assert!(!freed.load(Ordering::SeqCst));
        let column = output.column_by_name("_source").expect("_source");
        let column = column
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("string view");
        assert_eq!(column.data_buffers()[0].as_ptr(), before);
        assert_eq!(strings(&output).len(), 2048);
        drop(output);
        assert!(freed.load(Ordering::SeqCst));
    }

    #[test]
    fn a_nested_view_array_is_detached() {
        let (source, freed) = selected_views(4096, &[11, 12, 13]);
        let fields = Fields::from(vec![Field::new("body", DataType::Utf8View, false)]);
        let nested =
            StructArray::try_new(fields.clone(), vec![Arc::new(source)], None).expect("struct");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "request",
                DataType::Struct(fields),
                false,
            )])),
            vec![Arc::new(nested)],
        )
        .expect("batch");
        let output = detach_batch(batch).expect("detach");
        assert!(freed.load(Ordering::SeqCst));
        let request = output
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct");
        let body = request
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("string view");
        let values: Vec<String> = body.iter().map(|v| v.expect("value").to_string()).collect();
        assert_eq!(values, vec![value(11), value(12), value(13)]);
    }

    #[test]
    fn a_scanned_chunk_passes_through() {
        let rows = 4 * SMALL_BATCH_ROWS;
        let short = StringViewArray::from_iter_values((0..rows).map(|row| format!("u-{row}")));
        let batch = batch_of(short);
        let timestamps = batch.column(0).to_data().buffers()[0].as_ptr();
        let views = batch.column(1).to_data().buffers()[0].as_ptr();
        let output = detach_batch(batch).expect("detach");
        assert_eq!(output.column(0).to_data().buffers()[0].as_ptr(), timestamps);
        assert_eq!(output.column(1).to_data().buffers()[0].as_ptr(), views);
        assert_eq!(strings(&output)[rows - 1], format!("u-{}", rows - 1));
    }

    #[test]
    fn an_empty_batch_passes_through() {
        let batch = batch_of(StringViewArray::from_iter_values(Vec::<String>::new()));
        let output = detach_batch(batch).expect("detach");
        assert_eq!(output.num_rows(), 0);
        assert_eq!(output.num_columns(), 2);
    }
}
