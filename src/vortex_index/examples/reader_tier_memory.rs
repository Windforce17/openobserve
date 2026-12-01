// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! `VixReader::memory_size()` of one ranged reader over a synthetic wide
//! file, in the full and in the demoted tier.
//!
//! `cargo run -p vortex_index --example reader_tier_memory -- [fields] [rows] [queried]
//! [value_bytes]`
//!
//! The file has `fields` term-indexed string columns (default 2,000) over
//! `rows` rows (default 256) and a zstd-compressed sidecar tail. The reader
//! is opened over range sources with a 768 KiB eager tail, and its
//! accounted size is printed after the open, after an exact lookup on
//! `queried` fields (default 16) plus one docs schema access (the full
//! tier), and after `demote()` (the demoted tier). `ZO_VIX_LAZY_DICT=0`
//! keeps the decoded dictionary index in the reader instead of its
//! compressed frame.
//!
//! The dictionary index of this file has one key per field, of at least
//! `value_bytes` bytes (default 0: about 20). Real wide files hold more keys
//! per field and other values, so their absolute sizes differ.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use vortex_index::{BytesRangeSource, VixQuery, VixReader, VixWriter, VixWriterOptions};

/// Eager sidecar tail window used by the example (768 KiB).
const EAGER_TAIL_BYTES: u64 = 786_432;

fn count_argument(position: usize, default: usize) -> anyhow::Result<usize> {
    match std::env::args().nth(position) {
        Some(value) => value
            .parse()
            .map_err(|e| anyhow::anyhow!("argument {position} ({value:?}) is not a count: {e}")),
        None => Ok(default),
    }
}

fn main() -> anyhow::Result<()> {
    let fields = count_argument(1, 2_000)?;
    let rows = count_argument(2, 256)?;
    let queried = count_argument(3, 16)?.min(fields);
    let value_bytes = count_argument(4, 0)?;
    anyhow::ensure!(fields > 0 && rows > 1, "need at least 1 field and 2 rows");
    let name = |field: usize| format!("attr_{field:04}");
    let value = |field: usize, row: usize| {
        let value = format!("attr_{field:04}_value_{:03}", row % (2 + field % 7));
        format!("{value:_<value_bytes$}")
    };

    let mut schema = vec![Field::new("_timestamp", DataType::Int64, false)];
    schema.extend((0..fields).map(|field| Field::new(name(field), DataType::Utf8, false)));
    let schema = Arc::new(Schema::new(schema));
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(1..=rows as i64))];
    columns.extend((0..fields).map(|field| {
        Arc::new(StringArray::from_iter_values(
            (0..rows).map(|row| value(field, row)),
        )) as ArrayRef
    }));
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            sidecar_tail_zstd: true,
            ..Default::default()
        },
        false,
    );
    writer.push_batch_with_source(
        &RecordBatch::try_new(Arc::clone(&schema), columns)?,
        &StringArray::from(vec!["{}"; rows]),
        None,
    )?;
    let (data, index) = writer.finish()?;
    let index =
        Bytes::from(index.ok_or_else(|| anyhow::anyhow!("the writer produced no index sidecar"))?);
    let dict = vortex_index::test_support::blob_byte_range(&index, "dict")?;
    let decoded = zstd::zstd_safe::get_frame_content_size(&index[dict.clone()])
        .map_err(|e| anyhow::anyhow!("the dict blob is not a zstd frame: {e}"))?
        .ok_or_else(|| anyhow::anyhow!("the dict zstd frame records no content size"))?;
    println!(
        "fields={fields} rows={rows} queried={queried} value_bytes={value_bytes} \
         ZO_VIX_LAZY_DICT={:?}",
        std::env::var("ZO_VIX_LAZY_DICT").ok()
    );
    println!(
        "dict_index stored_bytes={} decoded_bytes={decoded}",
        dict.len()
    );

    vortex_index::set_tail_fetch_size(EAGER_TAIL_BYTES);
    let mut reader = VixReader::open_ranged_with_index(
        BytesRangeSource::new("data", data.into()),
        Some(BytesRangeSource::new("index", index)),
    )?;
    println!("opened  memory_size={}", reader.memory_size());
    for field in (0..queried).map(|step| step * fields / queried) {
        let count = reader.count(&VixQuery::Exact {
            field: name(field),
            token: value(field, 1).into_bytes(),
        })?;
        anyhow::ensure!(count > 0, "{} matched no row", name(field));
    }
    let docs_columns = reader.docs_schema()?.fields().len();
    println!(
        "full    memory_size={} docs_columns={docs_columns}",
        reader.memory_size()
    );
    let released = reader.demote();
    println!(
        "demoted memory_size={} released={released}",
        reader.memory_size()
    );
    Ok(())
}
