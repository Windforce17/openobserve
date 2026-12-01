// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::VixDocs;

#[test]
fn sliced_sparse_passthrough_merge_bounds_validity_and_reads_back() {
    sparse_merge_roundtrip(false);
}

#[test]
fn reencoded_sparse_merge_bounds_size_and_reads_back() {
    sparse_merge_roundtrip(true);
}

fn sparse_merge_roundtrip(decode: bool) {
    const ROWS: usize = 32768;
    const COLS: usize = 16;
    let mut fields = vec![Field::new("_timestamp", DataType::Int64, false)];
    fields.extend((0..COLS).map(|i| Field::new(format!("url_{i}"), DataType::Utf8, true)));
    let schema = Schema::new(fields);
    let mut inputs = Vec::new();
    let mut expected = Vec::new();
    for file in 0..2 {
        let ts: Vec<_> = (0..ROWS)
            .map(|i| 10_000_000 - (file * ROWS + i) as i64)
            .collect();
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ts.clone()))];
        for col in 0..COLS {
            let values: Vec<Option<String>> = (0..ROWS)
                .map(|i| {
                    ((i + col) % 8192 < 4).then(|| {
                        format!(
                            "https://service.example.com/long-prefix/{}/{}",
                            col,
                            "same-value-".repeat(8)
                        )
                    })
                })
                .collect();
            columns.push(Arc::new(StringArray::from(values)));
        }
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), columns).unwrap();
        let sources: Vec<_> = (0..ROWS)
            .map(|i| {
                format!(
                    "{{\"row\":{i},\"file\":{file},\"padding\":\"{}\"}}",
                    "source".repeat(40)
                )
            })
            .collect();
        let source = StringArray::from(sources);
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                index_enabled: false,
                docs_chunk_bytes: 64 * 1024,
                docs_chunk_max_rows: 512,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &source, None)
            .unwrap();
        let (data, _) = writer.finish().unwrap();
        inputs.push(data);
        expected.push((batch, source));
    }
    let input_bytes: usize = inputs.iter().map(Vec::len).sum();
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            index_enabled: false,
            docs_passthrough: !decode,
            concat_row_order: true,
            ..Default::default()
        },
        false,
    );
    let mut sliced = 0;
    for (file, data) in inputs.into_iter().enumerate() {
        let docs = VixDocs::open(Bytes::from(data)).unwrap();
        if decode {
            docs.scan_docs(None, None, None, &mut |batch| {
                let source = arrow::compute::cast(
                    batch.column_by_name(crate::SOURCE_COL_NAME).unwrap(),
                    &DataType::Utf8,
                )
                .unwrap();
                let columns = schema
                    .fields()
                    .iter()
                    .map(|field| {
                        arrow::compute::cast(
                            batch.column_by_name(field.name()).unwrap(),
                            field.data_type(),
                        )
                        .unwrap()
                    })
                    .collect();
                let projected = RecordBatch::try_new(Arc::new(schema.clone()), columns).unwrap();
                writer.push_batch_with_source(
                    &projected,
                    source.as_any().downcast_ref::<StringArray>().unwrap(),
                    None,
                )
            })
            .unwrap();
            continue;
        }
        let zones: Vec<crate::ZoneEntry> = docs
            .zone_chunks()
            .unwrap()
            .iter()
            .map(|z| (z.row_count, z.ts_min, z.ts_max))
            .collect();
        let stats = docs.spliceable_stats().unwrap().unwrap();
        let ts = expected[file]
            .0
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        writer
            .begin_docs_encoded_run(
                ROWS as u64,
                ts.value(ROWS - 1),
                ts.value(0),
                &zones,
                &stats,
                None,
            )
            .unwrap();
        sliced += docs
            .scan_docs_encoded_chunks(&mut |chunk| writer.push_docs_encoded_chunk(chunk))
            .unwrap();
        writer.finish_docs_encoded_run().unwrap();
    }
    assert!(
        decode || sliced > 0,
        "fixture must exercise sliced input leaves"
    );
    let (output, _) = writer.finish().unwrap();
    eprintln!(
        "inflation fixture: inputs={input_bytes} output={} sliced={sliced}",
        output.len()
    );
    // Coalescing removes the small input leaves' metadata. Keeping one raw
    // validity bit per row would spend another 128 KiB on these sparse columns
    // and fail this bound, even though metadata savings hide net file growth.
    assert!(
        output.len() * 10 <= input_bytes * if decode { 10 } else { 7 },
        "sparse merge retained raw validity: {} / {input_bytes}",
        output.len()
    );
    let docs = VixDocs::open(Bytes::from(output)).unwrap();
    let mut position = 0;
    docs.scan_docs(None, None, None, &mut |batch| {
        let columns: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| {
                arrow::compute::cast(
                    batch.column_by_name(field.name()).unwrap(),
                    field.data_type(),
                )
                .unwrap()
            })
            .collect();
        let source = arrow::compute::cast(
            batch.column_by_name(crate::SOURCE_COL_NAME).unwrap(),
            &DataType::Utf8,
        )
        .unwrap();
        let mut row = 0;
        while row < batch.num_rows() {
            let file = position / ROWS;
            let input_row = position % ROWS;
            let len = (ROWS - input_row).min(batch.num_rows() - row);
            for (field, got) in schema.fields().iter().zip(&columns) {
                let want = expected[file].0.column_by_name(field.name()).unwrap();
                assert_eq!(
                    got.slice(row, len).to_data(),
                    want.slice(input_row, len).to_data(),
                    "{} row {position}",
                    field.name()
                );
            }
            assert_eq!(
                source.slice(row, len).to_data(),
                expected[file].1.slice(input_row, len).to_data()
            );
            position += len;
            row += len;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(position, 2 * ROWS);
}
