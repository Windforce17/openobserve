//! Cost of the two docs layout strategies for an L0 build, on the rows of a real L0 file.
//!
//! `write INPUT.vix default|clustered|aligned OUT.vix [MAX_ROWS]`
//!     Read INPUT's rows back into one Arrow batch (the union-padded, sorted batch an L0 build
//!     hands to the writer), write them through an index-less writer the way the L0 builder
//!     does (8192-row slices), and report wall time, process CPU time, the resident-memory peak
//!     above the input batch, and the output size. `default` is the strategy L0 builds use,
//!     `clustered` the one merges use (`docs_passthrough`), `aligned` the same with all
//!     columns closing their chunks on one row grid (`docs_aligned_chunks`).
//! `read FILE.vix REPEATS`
//!     Time the read shapes a query makes on a file: full scan, a projected scan, a
//!     `_timestamp` range scan and a point read.
//! `groups FILE.vix REPEATS`
//!     Time the scan of each group of columns (all-null, sparse, dense, `_source`) on its own.
//! `layout FILE.vix`
//!     The layout kind at the top of each column of the docs blob.
//! `compare A.vix B.vix`
//!     Fail unless both files hold the same rows.
//!
//! One line of JSON per run on stdout.

use std::{fs, sync::Arc, time::Instant};

use anyhow::{Context, bail, ensure};
use arrow::{
    array::{Array, AsArray, Int64Array, StringArray},
    compute::{cast, concat_batches},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use vortex_index::{
    ORIGINAL_DATA_COL_NAME, SOURCE_COL_NAME, TIMESTAMP_COL_NAME, VixDocs, VixOutput, VixWriter,
    VixWriterOptions,
};

/// Rows per slice the L0 builder pushes (`core_writer::write_core_file_from_sorted_batch`).
const SLICE_ROWS: usize = 8192;

#[repr(C)]
struct Timespec {
    seconds: i64,
    nanos: i64,
}

unsafe extern "C" {
    fn clock_gettime(clock: i32, time: *mut Timespec) -> i32;
}

/// CPU time of the whole process (includes the encoder and Vortex worker threads).
fn cpu_ms() -> anyhow::Result<u64> {
    const CLOCK_PROCESS_CPUTIME_ID: i32 = 2;
    let mut value = Timespec {
        seconds: 0,
        nanos: 0,
    };
    // SAFETY: clock_gettime receives a valid writable timespec for this call.
    ensure!(
        unsafe { clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &mut value) } == 0,
        "process CPU clock failed"
    );
    Ok(u64::try_from(value.seconds)? * 1000 + u64::try_from(value.nanos)? / 1_000_000)
}

/// A `/proc/self/status` value in KiB (`VmRSS`, `VmHWM`).
fn status_kib(key: &str) -> anyhow::Result<u64> {
    let status = fs::read_to_string("/proc/self/status").context("read /proc/self/status")?;
    let line = status
        .lines()
        .find(|line| line.starts_with(key))
        .with_context(|| format!("{key} missing from /proc/self/status"))?;
    line.split_whitespace()
        .nth(1)
        .with_context(|| format!("{key} has no value"))?
        .parse()
        .with_context(|| format!("parse {key}"))
}

/// Restart the resident-memory high-water mark at the current resident size.
fn reset_peak_rss() -> anyhow::Result<()> {
    fs::write("/proc/self/clear_refs", "5").context("reset VmHWM through /proc/self/clear_refs")
}

fn read_all(path: &str, max_rows: usize) -> anyhow::Result<RecordBatch> {
    let docs = VixDocs::open(Bytes::from(
        fs::read(path).with_context(|| path.to_string())?,
    ))?;
    let mut batches = Vec::new();
    let mut rows = 0usize;
    docs.scan_docs(None, None, None, &mut |batch| {
        if rows < max_rows {
            let keep = batch.num_rows().min(max_rows - rows);
            rows += keep;
            batches.push(batch.slice(0, keep));
        }
        Ok(())
    })?;
    ensure!(!batches.is_empty(), "{path} holds no rows");
    let schema = batches[0].schema();
    Ok(concat_batches(&schema, batches.iter())?)
}

/// The batch with its view columns as offset-based strings and binaries: the types the L0
/// builder decodes from segment frames and hands to the writer.
fn with_builder_types(batch: RecordBatch) -> anyhow::Result<RecordBatch> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let target = match field.data_type() {
            DataType::Utf8View => DataType::Utf8,
            DataType::BinaryView => DataType::Binary,
            other => other.clone(),
        };
        columns.push(cast(column, &target).with_context(|| format!("cast {:?}", field.name()))?);
        fields.push(field.as_ref().clone().with_data_type(target));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn string_column(batch: &RecordBatch, name: &str) -> anyhow::Result<Option<StringArray>> {
    let Some(column) = batch.column_by_name(name) else {
        return Ok(None);
    };
    let utf8 = cast(column, &DataType::Utf8).with_context(|| format!("cast {name} to Utf8"))?;
    Ok(Some(utf8.as_string::<i32>().clone()))
}

fn write(input: &str, mode: &str, out: &str, max_rows: usize) -> anyhow::Result<()> {
    let (docs_passthrough, docs_aligned_chunks) = match mode {
        "default" => (false, false),
        "clustered" => (true, false),
        "aligned" => (true, true),
        other => bail!("unknown mode {other:?}: expected default, clustered or aligned"),
    };
    let batch = with_builder_types(read_all(input, max_rows)?)?;
    let source = string_column(&batch, SOURCE_COL_NAME)?
        .with_context(|| format!("{input} has no {SOURCE_COL_NAME} column"))?;
    let original = string_column(&batch, ORIGINAL_DATA_COL_NAME)?;
    let writer_indices: Vec<usize> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            field.name() != SOURCE_COL_NAME && field.name() != ORIGINAL_DATA_COL_NAME
        })
        .map(|(index, _)| index)
        .collect();
    let projected = batch.project(&writer_indices)?;
    drop(batch);
    let writer_schema: Schema = projected.schema().as_ref().clone();
    let input_arrow_bytes = projected.get_array_memory_size() + source.get_array_memory_size();
    let rows = projected.num_rows();

    reset_peak_rss()?;
    let rss_before_kib = status_kib("VmRSS:")?;
    let (wall, cpu_before) = (Instant::now(), cpu_ms()?);
    let opts = VixWriterOptions {
        index_enabled: false,
        docs_passthrough,
        docs_aligned_chunks,
        ..VixWriterOptions::default()
    };
    let mut writer = VixWriter::new(&writer_schema, opts, original.is_some());
    let mut offset = 0usize;
    while offset < rows {
        let len = SLICE_ROWS.min(rows - offset);
        let original_part = original.as_ref().map(|array| array.slice(offset, len));
        writer.push_batch_with_source(
            &projected.slice(offset, len),
            &source.slice(offset, len),
            original_part.as_ref(),
        )?;
        offset += len;
    }
    let (output, index, stats) = writer.finish_output()?;
    let (wall_ms, cpu_used_ms) = (wall.elapsed().as_millis(), cpu_ms()? - cpu_before);
    let peak_kib = status_kib("VmHWM:")?;
    ensure!(
        index.is_none(),
        "an index-less build returned an index sidecar"
    );
    ensure!(
        stats.row_count == rows as u64,
        "writer stored {} of {rows} rows",
        stats.row_count
    );
    let out_bytes = output.len();
    match output {
        VixOutput::Bytes(bytes) => fs::write(out, bytes).with_context(|| out.to_string())?,
        VixOutput::Spooled { file, .. } => {
            fs::copy(file.path(), out).with_context(|| out.to_string())?;
        }
    }
    println!(
        "{}",
        serde_json::json!({
            "op": "write", "input": input, "mode": mode, "rows": rows,
            "columns": writer_schema.fields().len(),
            "input_arrow_mb": input_arrow_bytes as f64 / 1048576.0,
            "wall_ms": wall_ms, "cpu_ms": cpu_used_ms,
            "rss_before_mb": rss_before_kib as f64 / 1024.0,
            "peak_above_input_mb": peak_kib.saturating_sub(rss_before_kib) as f64 / 1024.0,
            "out_bytes": out_bytes,
        })
    );
    Ok(())
}

/// Best wall time of `repeats` runs, in milliseconds, with the rows the last run produced.
fn best_of(
    repeats: usize,
    mut run: impl FnMut() -> anyhow::Result<usize>,
) -> anyhow::Result<(f64, usize)> {
    let mut best = f64::MAX;
    let mut rows = 0usize;
    for _ in 0..repeats {
        let started = Instant::now();
        rows = run()?;
        best = best.min(started.elapsed().as_secs_f64() * 1000.0);
    }
    Ok((best, rows))
}

fn read(path: &str, repeats: usize) -> anyhow::Result<()> {
    let data = Bytes::from(fs::read(path).with_context(|| path.to_string())?);
    let open = |data: &Bytes| VixDocs::open(data.clone());
    let docs = open(&data)?;
    let total_rows = usize::try_from(docs.row_count())?;
    let schema = Arc::clone(docs.schema());
    let scan =
        |projection: Option<&[String]>, rows: Option<Vec<u64>>, range: Option<(i64, i64)>| {
            // a fresh handle per run: no decoded state survives between runs
            let docs = open(&data)?;
            let mut produced = 0usize;
            docs.scan_docs(projection, rows, range, &mut |batch| {
                produced += batch.num_rows();
                Ok(())
            })?;
            Ok::<usize, anyhow::Error>(produced)
        };

    // the timestamp range of the middle tenth of the rows (rows are stored `_timestamp` DESC)
    let ts_name = vec![TIMESTAMP_COL_NAME.to_string()];
    let mut timestamps: Vec<i64> = Vec::with_capacity(total_rows);
    docs.scan_docs(Some(&ts_name), None, None, &mut |batch| {
        let column = batch
            .column_by_name(TIMESTAMP_COL_NAME)
            .context("projected scan returned no _timestamp")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("_timestamp is not Int64")?;
        timestamps.extend_from_slice(column.values());
        Ok(())
    })?;
    ensure!(timestamps.len() == total_rows, "timestamp scan row count");
    let (hi, lo) = (
        timestamps[total_rows * 45 / 100],
        timestamps[(total_rows * 55 / 100).min(total_rows - 1)],
    );
    let range = (lo.min(hi), lo.max(hi) + 1);
    let in_range = timestamps
        .iter()
        .filter(|ts| **ts >= range.0 && **ts < range.1)
        .count();

    // `_timestamp` plus the first three string fields: a narrow SELECT on a wide stream
    let mut narrow = ts_name.clone();
    narrow.extend(
        schema
            .fields()
            .iter()
            .filter(|field| {
                matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View)
                    && field.name() != SOURCE_COL_NAME
                    && field.name() != ORIGINAL_DATA_COL_NAME
            })
            .take(3)
            .map(|field| field.name().clone()),
    );
    let source_only = vec![SOURCE_COL_NAME.to_string()];
    let points: Vec<u64> = (0..200u64).map(|i| i * total_rows as u64 / 200).collect();

    let (open_ms, _) = best_of(repeats, || open(&data).map(|_| 0))?;
    let (full_ms, full_rows) = best_of(repeats, || scan(None, None, None))?;
    let (ts_ms, _) = best_of(repeats, || scan(Some(&ts_name), None, None))?;
    let (narrow_ms, _) = best_of(repeats, || scan(Some(&narrow), None, None))?;
    let (range_ms, range_rows) = best_of(repeats, || scan(Some(&narrow), None, Some(range)))?;
    let (point_ms, point_rows) = best_of(repeats, || {
        scan(Some(&source_only), Some(points.clone()), None)
    })?;
    ensure!(
        full_rows == total_rows,
        "full scan returned {full_rows} of {total_rows} rows"
    );
    ensure!(
        range_rows >= in_range,
        "range scan returned {range_rows} rows, {in_range} are in range"
    );
    ensure!(
        point_rows == points.len(),
        "point read returned {point_rows} rows"
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "read", "file": path, "rows": total_rows, "columns": schema.fields().len(),
            "file_bytes": data.len(), "open_ms": open_ms, "full_scan_ms": full_ms,
            "ts_scan_ms": ts_ms, "narrow_scan_ms": narrow_ms, "range_scan_ms": range_ms,
            "range_rows_returned": range_rows, "range_rows_matching": in_range,
            "point_source_200_ms": point_ms,
        })
    );
    Ok(())
}

/// Where a full scan spends its time: the scan of each group of columns on its own, with the
/// number of batches it produced. Groups by how full a column is: `empty` (all null), `sparse`
/// (non-null on fewer than 1 row in 1000), `dense` (the rest), and `_source`.
fn groups(path: &str, repeats: usize) -> anyhow::Result<()> {
    let data = Bytes::from(fs::read(path).with_context(|| path.to_string())?);
    let docs = VixDocs::open(data.clone())?;
    let total_rows = usize::try_from(docs.row_count())?;
    let schema = Arc::clone(docs.schema());
    let mut non_null = vec![0usize; schema.fields().len()];
    docs.scan_docs(None, None, None, &mut |batch| {
        for (count, column) in non_null.iter_mut().zip(batch.columns()) {
            *count += column.len() - column.null_count();
        }
        Ok(())
    })?;
    let (mut empty, mut sparse, mut dense) = (Vec::new(), Vec::new(), Vec::new());
    for (field, count) in schema.fields().iter().zip(&non_null) {
        if field.name() == SOURCE_COL_NAME {
            continue;
        }
        if *count == 0 {
            empty.push(field.name().clone());
        } else if *count * 1000 < total_rows {
            sparse.push(field.name().clone());
        } else {
            dense.push(field.name().clone());
        }
    }
    let all: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut report = serde_json::json!({
        "op": "groups", "file": path, "rows": total_rows, "columns": all.len(),
    });
    // every dense column scanned alone: the decode cost without any other column's chunk
    // boundaries cutting the output
    let (mut alone_ms, mut alone_batches, mut alone_max_batches) = (0f64, 0usize, 0usize);
    for column in &dense {
        let projection = std::slice::from_ref(column);
        let mut batches = 0usize;
        let (ms, _) = best_of(repeats, || {
            let docs = VixDocs::open(data.clone())?;
            let (mut produced, mut count) = (0usize, 0usize);
            docs.scan_docs(Some(projection), None, None, &mut |batch| {
                produced += batch.num_rows();
                count += 1;
                Ok(())
            })?;
            batches = count;
            Ok(produced)
        })?;
        alone_ms += ms;
        alone_batches += batches;
        alone_max_batches = alone_max_batches.max(batches);
    }
    report["dense_each_alone"] = serde_json::json!({
        "sum_ms": (alone_ms * 10.0).round() / 10.0, "sum_batches": alone_batches,
        "max_batches_one_column": alone_max_batches,
    });
    for (name, columns) in [
        ("all", all),
        ("empty", empty),
        ("sparse", sparse),
        ("dense", dense),
        ("source", vec![SOURCE_COL_NAME.to_string()]),
    ] {
        if columns.is_empty() {
            continue;
        }
        let mut batches = 0usize;
        let (ms, rows) = best_of(repeats, || {
            let docs = VixDocs::open(data.clone())?;
            let (mut produced, mut count) = (0usize, 0usize);
            docs.scan_docs(Some(&columns), None, None, &mut |batch| {
                produced += batch.num_rows();
                count += 1;
                Ok(())
            })?;
            batches = count;
            Ok(produced)
        })?;
        ensure!(
            rows == total_rows,
            "{name} scan returned {rows} of {total_rows} rows"
        );
        report[name] = serde_json::json!({
            "columns": columns.len(), "ms": (ms * 10.0).round() / 10.0, "batches": batches,
        });
    }
    println!("{report}");
    Ok(())
}

/// How the docs blob of a file is laid out: the layout kind at the top of each column, and the
/// number of chunks per column. The default strategy tops every column with its zoned-statistics
/// layout; the strategy merges and aligned L0 builds use writes plain chunked or flat columns.
fn layout(path: &str) -> anyhow::Result<()> {
    use vortex::{
        VortexSessionDefault,
        file::OpenOptionsSessionExt,
        io::{
            runtime::{BlockingRuntime, single::SingleThreadRuntime},
            session::RuntimeSessionExt,
        },
        session::VortexSession,
    };
    let data = fs::read(path).with_context(|| path.to_string())?;
    let range = vortex_index::test_support::blob_byte_range(&data, "docs")?;
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let file = session
        .open_options()
        .open_buffer(Bytes::from(data[range].to_vec()))
        .map_err(|e| anyhow::anyhow!("open the docs blob of {path}: {e}"))?;
    let root = file.footer().layout().clone();
    let mut kinds: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let (mut columns, mut chunks, mut single) = (0usize, 0usize, 0usize);
    for child in root
        .children()
        .map_err(|e| anyhow::anyhow!("columns of the docs blob: {e}"))?
    {
        columns += 1;
        *kinds.entry(child.encoding_id().to_string()).or_default() += 1;
        let parts = child.nchildren().max(1);
        chunks += parts;
        single += usize::from(parts == 1);
    }
    println!(
        "{}",
        serde_json::json!({
            "op": "layout", "file": path, "rows": root.row_count(), "columns": columns,
            "column_layout_kinds": kinds, "top_level_children": chunks,
            "columns_with_one_child": single,
        })
    );
    Ok(())
}

fn compare(left: &str, right: &str) -> anyhow::Result<()> {
    let (a, b) = (read_all(left, usize::MAX)?, read_all(right, usize::MAX)?);
    ensure!(
        a.num_rows() == b.num_rows(),
        "row counts differ: {} vs {}",
        a.num_rows(),
        b.num_rows()
    );
    ensure!(
        a.schema().fields().len() == b.schema().fields().len(),
        "column counts differ: {} vs {}",
        a.schema().fields().len(),
        b.schema().fields().len()
    );
    let mut differing = Vec::new();
    for (field, column) in a.schema().fields().iter().zip(a.columns()) {
        let other = b
            .column_by_name(field.name())
            .with_context(|| format!("{right} lacks column {:?}", field.name()))?;
        let other = cast(other, column.data_type())
            .with_context(|| format!("cast {:?} for comparison", field.name()))?;
        if column.to_data() != other.to_data() {
            differing.push(field.name().clone());
        }
    }
    ensure!(
        differing.is_empty(),
        "{} of {} columns differ, first: {:?}",
        differing.len(),
        a.num_columns(),
        &differing[..differing.len().min(5)]
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "compare", "left": left, "right": right, "rows": a.num_rows(),
            "columns": a.num_columns(), "equal": true,
        })
    );
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("write") if args.len() == 5 || args.len() == 6 => {
            let max_rows = match args.get(5) {
                Some(value) => value.parse().context("MAX_ROWS")?,
                None => usize::MAX,
            };
            write(&args[2], &args[3], &args[4], max_rows)
        }
        Some("read") if args.len() == 4 => read(&args[2], args[3].parse().context("REPEATS")?),
        Some("groups") if args.len() == 4 => groups(&args[2], args[3].parse().context("REPEATS")?),
        Some("layout") if args.len() == 3 => layout(&args[2]),
        Some("compare") if args.len() == 4 => compare(&args[2], &args[3]),
        _ => bail!(
            "usage: l0_write_profile write INPUT.vix default|clustered|aligned OUT.vix [MAX_ROWS] | \
             read FILE.vix REPEATS | groups FILE.vix REPEATS | layout FILE.vix | compare A.vix B.vix"
        ),
    }
}
