// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! `VixWriterOptions::docs_aligned_chunks`: a first write with the layout
//! strategy merges use, whose chunk boundaries all lie on one row grid.

use super::*;
use crate::{VixDocs, VixQuery, VixReader};

const ROWS: usize = 20_000;
/// Rows of each pushed batch: not a multiple of the chunk grid.
const PUSH_ROWS: usize = 3_000;
/// The writer's rows-per-chunk under [`options`].
const GRID: usize = 1024;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("msg", DataType::Utf8, true),
        Field::new("level", DataType::Utf8, true),
        Field::new("rare", DataType::Utf8, true),
        Field::new("never", DataType::Utf8, true),
        Field::new("n", DataType::Int64, true),
    ])
}

/// `ROWS` rows from `first_row` on, `_timestamp` descending: a dense wide
/// text column, a dense low-cardinality one, a column set on 1 row in 2500,
/// a column that is never set, and a number.
fn fixture(first_row: usize) -> (RecordBatch, StringArray) {
    let rows = first_row..first_row + ROWS;
    let ts: Vec<i64> = rows.clone().map(|i| 50_000_000 - i as i64).collect();
    let msg: Vec<Option<String>> = rows
        .clone()
        .map(|i| Some(format!("request {i} {}", "payload-".repeat(36))))
        .collect();
    let level: Vec<Option<&str>> = rows
        .clone()
        .map(|i| Some(if i % 7 == 0 { "error" } else { "info" }))
        .collect();
    let rare: Vec<Option<String>> = rows
        .clone()
        .map(|i| (i % 2500 == 17).then(|| format!("rare-{i}")))
        .collect();
    let never: Vec<Option<&str>> = vec![None; ROWS];
    let n: Vec<Option<i64>> = rows
        .clone()
        .map(|i| (i % 3 != 0).then_some(i as i64))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(schema()),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(msg)),
            Arc::new(StringArray::from(level)),
            Arc::new(StringArray::from(rare)),
            Arc::new(StringArray::from(never)),
            Arc::new(Int64Array::from(n)),
        ],
    )
    .unwrap();
    let source = StringArray::from(
        rows.map(|i| format!("{{\"row\":{i},\"pad\":\"{}\"}}", "s".repeat(120)))
            .collect::<Vec<_>>(),
    );
    (batch, source)
}

fn options(index_enabled: bool, docs_passthrough: bool, aligned: bool) -> VixWriterOptions {
    VixWriterOptions {
        index_enabled,
        docs_passthrough,
        docs_aligned_chunks: aligned,
        // a byte budget far above any row here: the row cap sets the grid
        docs_chunk_bytes: 64 << 20,
        docs_chunk_max_rows: GRID,
        ..Default::default()
    }
}

fn write(
    opts: VixWriterOptions,
    batch: &RecordBatch,
    source: &StringArray,
) -> (Vec<u8>, Option<Vec<u8>>) {
    let mut writer = VixWriter::new(&schema(), opts, false);
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = PUSH_ROWS.min(batch.num_rows() - offset);
        writer
            .push_batch_with_source(&batch.slice(offset, len), &source.slice(offset, len), None)
            .unwrap();
        offset += len;
    }
    writer.finish().unwrap()
}

/// Row offsets at which a scan of `columns` (all when `None`) cuts its
/// output, the end of the file excluded.
fn scan_cuts(data: &[u8], columns: Option<&[&str]>) -> Vec<usize> {
    let docs = VixDocs::open(Bytes::from(data.to_vec())).unwrap();
    let projection: Option<Vec<String>> =
        columns.map(|names| names.iter().map(|name| name.to_string()).collect());
    let mut cuts = Vec::new();
    let mut rows = 0usize;
    docs.scan_docs(projection.as_deref(), None, None, &mut |batch| {
        rows += batch.num_rows();
        cuts.push(rows);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        cuts.pop(),
        Some(docs.row_count() as usize),
        "scan row count"
    );
    cuts
}

/// Every row of the file as `(columns of the schema, _source)`.
fn read_back(data: &[u8]) -> (RecordBatch, StringArray) {
    let docs = VixDocs::open(Bytes::from(data.to_vec())).unwrap();
    let schema = Arc::new(schema());
    let mut batches = Vec::new();
    let mut sources = Vec::new();
    docs.scan_docs(None, None, None, &mut |batch| {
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
        batches.push(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap());
        let source = arrow::compute::cast(
            batch.column_by_name(crate::SOURCE_COL_NAME).unwrap(),
            &DataType::Utf8,
        )
        .unwrap();
        sources.push(
            source
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone(),
        );
        Ok(())
    })
    .unwrap();
    let source_refs: Vec<&dyn arrow::array::Array> = sources
        .iter()
        .map(|source| source as &dyn arrow::array::Array)
        .collect();
    let source = arrow::compute::concat(&source_refs).unwrap();
    (
        arrow::compute::concat_batches(&schema, &batches).unwrap(),
        source
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone(),
    )
}

#[test]
fn aligned_chunks_put_every_column_boundary_on_one_row_grid() {
    let (batch, source) = fixture(0);
    let (plain, _) = write(options(false, false, false), &batch, &source);
    let (merge_layout, _) = write(options(false, true, false), &batch, &source);
    let (aligned, _) = write(options(false, true, true), &batch, &source);

    for (name, data) in [
        ("default", &plain),
        ("passthrough", &merge_layout),
        ("aligned", &aligned),
    ] {
        let (got, got_source) = read_back(data);
        assert_eq!(got, batch, "{name}: stored rows");
        assert_eq!(got_source, source, "{name}: stored _source");
    }

    let off_grid = |cuts: &[usize]| cuts.iter().filter(|cut| *cut % GRID != 0).count();
    let all_columns = scan_cuts(&aligned, None);
    assert_eq!(
        off_grid(&all_columns),
        0,
        "an all-column scan of the aligned file is cut off the {GRID}-row grid: {all_columns:?}"
    );
    assert!(
        all_columns.len() < ROWS.div_ceil(GRID),
        "at most one cut per grid line: {all_columns:?}"
    );
    // the layout a merge writes slices every pushed batch on its own
    let unaligned = scan_cuts(&merge_layout, None);
    assert!(
        off_grid(&unaligned) > 0,
        "{PUSH_ROWS}-row pushes without alignment must leave cuts off the grid: {unaligned:?}"
    );

    for column in [
        "_timestamp",
        "msg",
        "level",
        "rare",
        "never",
        "n",
        crate::SOURCE_COL_NAME,
    ] {
        let cuts = scan_cuts(&aligned, Some(&[column]));
        assert_eq!(
            off_grid(&cuts),
            0,
            "column {column} has chunks off the grid: {cuts:?}"
        );
    }
    // 300-byte values: a run reaches the minimum size within a few cells
    assert!(
        !scan_cuts(&aligned, Some(&["msg"])).is_empty(),
        "the wide column must be written as several chunks"
    );
    // near-empty columns are one run over the whole file
    for column in ["rare", "never"] {
        assert_eq!(
            scan_cuts(&aligned, Some(&[column])),
            Vec::<usize>::new(),
            "column {column} must stay one run"
        );
    }
}

#[test]
fn aligned_chunks_keep_the_term_index_answers() {
    let (batch, source) = fixture(0);
    let errors = (0..ROWS).filter(|i| i % 7 == 0).count() as u64;
    for (name, opts) in [
        ("default", options(true, false, false)),
        ("aligned", options(true, true, true)),
    ] {
        let (data, index) = write(opts, &batch, &source);
        let reader = VixReader::open_with_index(Bytes::from(data), index.map(Bytes::from)).unwrap();
        let query = VixQuery::Exact {
            field: "level".to_string(),
            token: b"error".to_vec(),
        };
        assert_eq!(reader.count(&query).unwrap(), errors, "{name}: level=error");
        let rare = VixQuery::Exact {
            field: "rare".to_string(),
            token: b"rare-2517".to_vec(),
        };
        assert_eq!(reader.count(&rare).unwrap(), 1, "{name}: one rare value");
    }
}

#[test]
fn aligned_chunks_refuse_encoded_runs_and_need_passthrough() {
    let (batch, source) = fixture(0);
    let mut writer = VixWriter::new(&schema(), options(false, true, true), false);
    let error = writer
        .begin_docs_encoded_run(1, 1, 1, &[], &crate::SpliceableStats::default(), None)
        .unwrap_err();
    assert!(
        error.to_string().contains("docs_aligned_chunks"),
        "unexpected error: {error:#}"
    );

    let mut writer = VixWriter::new(&schema(), options(false, false, true), false);
    let error = writer
        .push_batch_with_source(&batch, &source, None)
        .and_then(|()| writer.finish().map(|_| ()))
        .unwrap_err();
    assert!(
        error.to_string().contains("requires docs_passthrough"),
        "unexpected error: {error:#}"
    );
}

/// A compaction merge copies the encoded chunks of its inputs. Aligned
/// files must go through it like any other input.
#[test]
fn a_passthrough_merge_copies_aligned_files() {
    let inputs = [fixture(0), fixture(ROWS)];
    let mut merged = VixWriter::new(
        &schema(),
        VixWriterOptions {
            index_enabled: false,
            docs_passthrough: true,
            concat_row_order: true,
            ..Default::default()
        },
        false,
    );
    let mut copied = 0;
    for (batch, source) in &inputs {
        let (data, _) = write(options(false, true, true), batch, source);
        let docs = VixDocs::open(Bytes::from(data)).unwrap();
        let zones: Vec<crate::ZoneEntry> = docs
            .zone_chunks()
            .unwrap()
            .iter()
            .map(|zone| (zone.row_count, zone.ts_min, zone.ts_max))
            .collect();
        let stats = docs
            .spliceable_stats()
            .unwrap()
            .expect("an aligned file carries the stats blob a merge splices");
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        merged
            .begin_docs_encoded_run(
                ROWS as u64,
                ts.value(ROWS - 1),
                ts.value(0),
                &zones,
                &stats,
                None,
            )
            .unwrap();
        copied += docs
            .scan_docs_encoded_chunks(&mut |chunk| merged.push_docs_encoded_chunk(chunk))
            .unwrap();
        merged.finish_docs_encoded_run().unwrap();
    }
    assert!(copied > 0, "the merge must have copied encoded chunks");
    let (output, _) = merged.finish().unwrap();

    let (got, got_source) = read_back(&output);
    let schema = Arc::new(schema());
    let want = arrow::compute::concat_batches(&schema, [&inputs[0].0, &inputs[1].0]).unwrap();
    let want_source = arrow::compute::concat(&[
        &inputs[0].1 as &dyn arrow::array::Array,
        &inputs[1].1 as &dyn arrow::array::Array,
    ])
    .unwrap();
    assert_eq!(got, want, "merged rows");
    assert_eq!(
        &got_source,
        want_source.as_any().downcast_ref::<StringArray>().unwrap(),
        "merged _source"
    );
}
