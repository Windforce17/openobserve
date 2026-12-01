// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Local measurement of the predicate-first (late `_source`) scan pass.
//!
//! ```text
//! late_source_bench gen <dir> [files=4] [rows=250000]
//! late_source_bench run <dir> <query> [partitions=4] [rows-file]
//! ```
//!
//! `gen` writes `<dir>/part-NN.vix`: core files with a wide `_source`
//! (about 2 KiB of JSON per row) and six narrow native columns. The data is
//! a pure function of the file and row numbers.
//!
//! `run` executes one named query once, through the same planning steps as a
//! search (`VixCoreFormat` listing table, `inject_vix_scan_pruning`), and
//! prints one JSON line. The pass is switched by the engine setting, read
//! once per process: `ZO_SEARCH_LATE_SOURCE_MATERIALIZE=true|false`. Run
//! every configuration in its own process so the peaks are its own.
//!
//! Reported per run:
//!
//! - `wall_ms`: planning and execution of the query;
//! - `rss_peak_kb`: `VmHWM` after the query (the kernel's peak is reset just before it), next to
//!   `rss_before_kb`;
//! - `heap_peak_bytes`: most live heap bytes during the query, counted by the allocator wrapper
//!   (requested sizes, mimalloc underneath);
//! - `pool_peak_bytes`: most bytes reserved in the DataFusion pool;
//! - `store_bytes`, `store_gets`: bytes and requests served by the object store (a local directory
//!   here, so wall time understates remote IO);
//! - `rows`, `digest`: the result and an md5 over its sorted row digests; `rows-file` receives one
//!   digest per row for a byte comparison;
//! - `scan_rows`, `scan_source_bytes`: rows and `_source` value bytes the scan materializes, from a
//!   second, unmeasured run of the scan alone;
//! - `metrics`: the scan's `vix_late_source_*` counters.
//!
//! `BENCH_POOL_BYTES` bounds the pool (default: unbounded).
//! `BENCH_GET_DELAY_MS` holds every object store request back by that many
//! milliseconds (default 0), to see what the number of range requests costs
//! when each one is a round trip.

use std::{
    alloc::{GlobalAlloc, Layout},
    ops::Range,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use arrow::{
    array::{Array, AsArray, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use async_trait::async_trait;
use datafusion::{
    datasource::{
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
        object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
        source::DataSourceExec,
    },
    execution::{
        memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool},
        runtime_env::RuntimeEnvBuilder,
        session_state::SessionStateBuilder,
    },
    physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect},
    prelude::{SessionConfig, SessionContext},
};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, local::LocalFileSystem,
};
use search::datafusion::{
    peak_memory_pool::PeakMemoryPool,
    udf::str_match_udf::{STR_MATCH_IGNORE_CASE_UDF, STR_MATCH_UDF},
    vix_format::{VixCoreFormat, inject_vix_scan_pruning},
};
use vortex_index::{SOURCE_COL_NAME, TIMESTAMP_COL_NAME, VixWriter, VixWriterOptions};

// ---------------------------------------------------------------------------
// allocator: mimalloc with live and peak byte counts
// ---------------------------------------------------------------------------

static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static PEAK_BYTES: AtomicI64 = AtomicI64::new(0);

fn count(delta: i64) {
    let live = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
    if delta > 0 {
        PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
    }
}

struct CountingMi;

unsafe impl GlobalAlloc for CountingMi {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { mimalloc::MiMalloc.alloc(layout) };
        if !pointer.is_null() {
            count(layout.size() as i64);
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { mimalloc::MiMalloc.alloc_zeroed(layout) };
        if !pointer.is_null() {
            count(layout.size() as i64);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { mimalloc::MiMalloc.dealloc(pointer, layout) };
        count(-(layout.size() as i64));
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { mimalloc::MiMalloc.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            count(new_size as i64 - layout.size() as i64);
        }
        moved
    }
}

#[global_allocator]
static GLOBAL: CountingMi = CountingMi;

fn status_kb(key: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find(|line| line.starts_with(key))
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// object store: a local directory, counting what it serves
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct CountingStore {
    inner: LocalFileSystem,
    bytes: Arc<AtomicUsize>,
    gets: AtomicUsize,
    delay: std::time::Duration,
}

/// Completes after `delay` on any executor: the reader does not always run
/// its fetches on a runtime with a timer.
async fn hold_back(delay: std::time::Duration) {
    if delay.is_zero() {
        return;
    }
    let (done, wait) = futures::channel::oneshot::channel::<()>();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        let _ = done.send(());
    });
    let _ = wait.await;
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(path, options).await?;
        if head {
            return Ok(result);
        }
        self.gets.fetch_add(1, Ordering::Relaxed);
        hold_back(self.delay).await;
        // Local files come back as a file handle: turn it into the byte
        // stream a remote store returns, counting what is actually read.
        let meta = result.meta.clone();
        let range: Range<u64> = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let bytes = Arc::clone(&self.bytes);
        let stream = result
            .into_stream()
            .inspect_ok(move |chunk| {
                bytes.fetch_add(chunk.len(), Ordering::Relaxed);
            })
            .boxed();
        Ok(GetResult {
            payload: object_store::GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions,
        })
    }
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

// ---------------------------------------------------------------------------
// corpus
// ---------------------------------------------------------------------------

/// xorshift64: deterministic and dependency-free.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

const NATIVE_STRINGS: [&str; 5] = ["host", "level", "msg", "service", "trace_id"];

/// Columns stored natively next to `_source`.
fn stored_schema() -> SchemaRef {
    let mut fields = vec![Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false)];
    fields.extend(
        NATIVE_STRINGS
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true)),
    );
    fields.push(Field::new("status", DataType::Int64, true));
    Arc::new(Schema::new(fields))
}

/// The registry schema a search plans against: strings are views, as with
/// the default `ZO_UTF8_VIEW_ENABLED=true`.
fn logical_schema() -> SchemaRef {
    let mut fields = vec![Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false)];
    fields.extend(
        NATIVE_STRINGS
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8View, true)),
    );
    fields.push(Field::new("status", DataType::Int64, true));
    fields.push(Field::new(SOURCE_COL_NAME, DataType::Utf8View, true));
    Arc::new(Schema::new(fields))
}

fn vocabulary() -> Vec<String> {
    let mut rng = Rng(0x5DEE_CE66_D1CE_4E5B);
    (0..4096)
        .map(|_| {
            (0..3 + rng.below(7))
                .map(|_| (b'a' + rng.below(26) as u8) as char)
                .collect()
        })
        .collect()
}

fn words(rng: &mut Rng, vocabulary: &[String], bytes: usize, out: &mut String) {
    let end = out.len() + bytes;
    while out.len() < end {
        if !out.ends_with('"') {
            out.push(' ');
        }
        out.push_str(&vocabulary[rng.below(vocabulary.len() as u64) as usize]);
    }
}

fn generate(dir: &Path, files: usize, rows: usize) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    let schema = stored_schema();
    let vocabulary = vocabulary();
    for file in 0..files {
        let started = Instant::now();
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                columns_complete: true,
                ..Default::default()
            },
            false,
        );
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ ((file as u64 + 1) << 32));
        // Newest file first, newest row first: `_timestamp` descends.
        let newest = 1_700_000_000_000_000i64 + ((files - file) * rows) as i64 * 1000;
        let mut source_bytes = 0usize;
        for base in (0..rows).step_by(8192) {
            let count = (rows - base).min(8192);
            let mut timestamps = Vec::with_capacity(count);
            let mut statuses = Vec::with_capacity(count);
            let mut strings: [Vec<String>; 5] = Default::default();
            let mut sources = Vec::with_capacity(count);
            for row in base..base + count {
                let timestamp = newest - row as i64 * 1000;
                let level = match rng.below(100) {
                    0..85 => "info",
                    85..90 => "debug",
                    90..96 => "warn",
                    _ => "error",
                };
                // Three services own 0.02 percent of the rows each.
                let service = match rng.below(100_000) {
                    draw @ 0..60 => format!("svc-{:04}", 193 + 2 * (draw / 20) + 2 * (draw / 40)),
                    draw => format!("svc-{:04}", draw % 190),
                };
                let host = format!("host-{:04}", rng.below(1000));
                let status = [200, 200, 200, 204, 301, 404, 500][rng.below(7) as usize];
                let mut msg = String::new();
                let length = 40 + rng.below(80) as usize;
                // One row in 4000 carries the phrase, one more in 4000 in
                // title case, one in 200,000 a rare phrase.
                let phrase = match rng.below(200_000) {
                    0..50 => Some(" timeout while flushing segment"),
                    50..100 => Some(" Timeout While Flushing segment"),
                    100 => Some(" disk quota exceeded on volume"),
                    _ => None,
                };
                match phrase {
                    Some(phrase) => {
                        words(&mut rng, &vocabulary, length / 2, &mut msg);
                        msg.push_str(phrase);
                        words(&mut rng, &vocabulary, length / 2, &mut msg);
                    }
                    None => words(&mut rng, &vocabulary, length, &mut msg),
                }
                let msg = msg.trim_start().to_string();
                let trace_id = format!("{:016x}{:016x}", rng.next(), rng.next());
                let mut source = format!(
                    "{{\"_timestamp\":{timestamp},\"host\":\"{host}\",\"level\":\"{level}\",\
                     \"msg\":\"{msg}\",\"service\":\"{service}\",\"status\":{status},\
                     \"trace_id\":\"{trace_id}\",\"payload\":\""
                );
                let payload = 1500 + rng.below(600) as usize;
                words(&mut rng, &vocabulary, payload, &mut source);
                source.push_str("\"}");
                source_bytes += source.len();
                timestamps.push(timestamp);
                statuses.push(status);
                for (column, value) in
                    strings
                        .iter_mut()
                        .zip([host, level.to_string(), msg, service, trace_id])
                {
                    column.push(value);
                }
                sources.push(source);
            }
            let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(Int64Array::from(timestamps))];
            columns.extend(
                strings
                    .iter()
                    .map(|values| Arc::new(StringArray::from_iter_values(values)) as _),
            );
            columns.push(Arc::new(Int64Array::from(statuses)));
            let batch = RecordBatch::try_new(schema.clone(), columns)?;
            writer.push_batch_with_source(
                &batch,
                &StringArray::from_iter_values(&sources),
                None,
            )?;
        }
        let (data, _) = writer.finish()?;
        let path = dir.join(format!("part-{file:02}.vix"));
        std::fs::write(&path, &data)?;
        println!(
            "{}",
            serde_json::json!({
                "file": path.display().to_string(),
                "rows": rows,
                "file_bytes": data.len(),
                "source_bytes": source_bytes,
                "seconds": started.elapsed().as_secs_f64(),
            })
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// queries
// ---------------------------------------------------------------------------

fn query(name: &str) -> anyhow::Result<&'static str> {
    Ok(match name {
        // 0.06 percent of the rows; five values keep a real IN list.
        "in" => {
            "SELECT * FROM t WHERE service IN \
             ('svc-0193', 'svc-0195', 'svc-0197', 'svc-9998', 'svc-9999')"
        }
        // 0.025 percent of the rows.
        "like" => "SELECT * FROM t WHERE msg LIKE '%timeout while flushing%'",
        // About one row in 200,000.
        "rare" => "SELECT * FROM t WHERE msg LIKE '%disk quota exceeded%'",
        "none" => "SELECT * FROM t WHERE msg LIKE '%no such phrase anywhere%'",
        // 1.5 percent of the rows, in every stored chunk: the densest
        // selection the pass still accepts.
        "dense" => {
            "SELECT * FROM t WHERE host IN ('host-0001', 'host-0002', 'host-0003', \
             'host-0004', 'host-0005', 'host-0006', 'host-0007', 'host-0008', 'host-0009', \
             'host-0010', 'host-0011', 'host-0012', 'host-0013', 'host-0014', 'host-0015')"
        }
        // 2.5 percent of the rows, and the wide `msg` among the predicate
        // columns: the pass reads four fifths of both columns before it
        // gives up, the most a fallback costs here.
        "broad_wide" => {
            "SELECT * FROM t WHERE msg LIKE '%timeout while flushing%' OR host IN (\
             'host-0001', 'host-0002', 'host-0003', 'host-0004', 'host-0005', 'host-0006', \
             'host-0007', 'host-0008', 'host-0009', 'host-0010', 'host-0011', 'host-0012', \
             'host-0013', 'host-0014', 'host-0015', 'host-0016', 'host-0017', 'host-0018', \
             'host-0019', 'host-0020', 'host-0021', 'host-0022', 'host-0023', 'host-0024', \
             'host-0025')"
        }
        // 10 percent of the rows: above the 2 percent give-up threshold.
        "broad" => "SELECT * FROM t WHERE level IN ('warn', 'error', 'fatal', 'panic', 'critical')",
        "topn" => {
            "SELECT * FROM t WHERE service IN \
             ('svc-0193', 'svc-0195', 'svc-0197', 'svc-9998', 'svc-9999') \
             ORDER BY _timestamp DESC LIMIT 100"
        }
        "str_match" => "SELECT * FROM t WHERE str_match(msg, 'timeout while flushing')",
        // 0.05 percent of the rows: both spellings.
        "str_match_ignore_case" => {
            "SELECT * FROM t WHERE str_match_ignore_case(msg, 'TIMEOUT while FLUSHING')"
        }
        "str_match_or" => {
            "SELECT * FROM t WHERE str_match(msg, 'timeout while flushing') \
             OR str_match(host, 'host-0999')"
        }
        _ => anyhow::bail!("unknown query {name:?}"),
    })
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.downcast_ref::<DataSourceExec>().is_some() {
        return Some(Arc::clone(plan));
    }
    plan.children().into_iter().find_map(find_scan)
}

fn late_metrics(plan: &Arc<dyn ExecutionPlan>) -> serde_json::Map<String, serde_json::Value> {
    let mut found = std::collections::BTreeMap::<String, usize>::new();
    let mut nodes = vec![Arc::clone(plan)];
    while let Some(node) = nodes.pop() {
        for metric in node.metrics().iter().flat_map(|metrics| metrics.iter()) {
            let name = metric.value().name();
            if name.starts_with("vix_late_source_") {
                *found.entry(name.to_string()).or_default() += metric.value().as_usize();
            }
        }
        nodes.extend(node.children().into_iter().cloned());
    }
    found
        .into_iter()
        .map(|(name, value)| (name, value.into()))
        .collect()
}

/// One md5 per row over the displayed values of every column.
fn row_digests(batches: &[RecordBatch]) -> anyhow::Result<Vec<String>> {
    let mut digests = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut context = md5::Context::new();
            for column in batch.columns() {
                context.consume(arrow::util::display::array_value_to_string(column, row)?);
                context.consume([0x1f]);
            }
            digests.push(format!("{:x}", context.finalize()));
        }
    }
    Ok(digests)
}

fn string_bytes(array: &dyn Array) -> usize {
    match array.data_type() {
        DataType::Utf8View => array.as_string_view().iter().flatten().map(str::len).sum(),
        DataType::Utf8 => array
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::len)
            .sum(),
        DataType::LargeUtf8 => array
            .as_string::<i64>()
            .iter()
            .flatten()
            .map(str::len)
            .sum(),
        other => panic!("{SOURCE_COL_NAME} is {other}"),
    }
}

async fn run(
    dir: &Path,
    name: &str,
    partitions: usize,
    rows_file: Option<&Path>,
) -> anyhow::Result<()> {
    let sql = query(name)?;
    let delay_ms = std::env::var("BENCH_GET_DELAY_MS")
        .ok()
        .map(|delay| delay.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    let store = Arc::new(CountingStore {
        inner: LocalFileSystem::new_with_prefix(dir)?,
        bytes: Arc::new(AtomicUsize::new(0)),
        gets: AtomicUsize::new(0),
        delay: std::time::Duration::from_millis(delay_ms),
    });
    let registry = DefaultObjectStoreRegistry::new();
    registry.register_store(&url::Url::parse("bench:///")?, store.clone());
    let limit = std::env::var("BENCH_POOL_BYTES")
        .ok()
        .map(|bytes| bytes.parse::<usize>())
        .transpose()?;
    let inner: Arc<dyn MemoryPool> = match limit {
        Some(bytes) => Arc::new(GreedyMemoryPool::new(bytes)),
        None => Arc::new(UnboundedMemoryPool::default()),
    };
    let pool = PeakMemoryPool::new(inner, "late_source_bench".to_string());
    let pool_peak = Arc::clone(&pool.peak_memory);
    let runtime = RuntimeEnvBuilder::new()
        .with_object_store_registry(Arc::new(registry))
        .with_memory_pool(Arc::new(pool))
        .build()?;
    let state = SessionStateBuilder::new()
        .with_config(
            SessionConfig::new()
                .with_target_partitions(partitions)
                .with_collect_statistics(false),
        )
        .with_runtime_env(Arc::new(runtime))
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_udf(STR_MATCH_UDF.clone());
    ctx.register_udf(STR_MATCH_IGNORE_CASE_UDF.clone());
    let table = ListingTableConfig::new(ListingTableUrl::parse("bench:///")?)
        .with_listing_options(ListingOptions::new(Arc::new(VixCoreFormat::new(None))))
        .with_schema(logical_schema());
    ctx.register_table("t", Arc::new(ListingTable::try_new(table)?))?;
    let flag = config::get_config().common.search_late_source_materialize;

    // Reset the kernel's peak RSS (best effort) and the heap peak.
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    let rss_before_kb = status_kb("VmRSS:");
    let heap_before = LIVE_BYTES.load(Ordering::Relaxed);
    PEAK_BYTES.store(heap_before, Ordering::Relaxed);
    let started = Instant::now();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan = inject_vix_scan_pruning(plan)?;
    let outcome = collect(Arc::clone(&plan), ctx.task_ctx()).await;
    let wall = started.elapsed();
    let heap_peak = PEAK_BYTES.load(Ordering::Relaxed);
    let rss_peak_kb = status_kb("VmHWM:");
    let pool_peak_bytes = pool_peak.load(Ordering::Relaxed);
    let store_bytes = store.bytes.load(Ordering::Relaxed);
    let store_gets = store.gets.load(Ordering::Relaxed);
    let metrics = late_metrics(&plan);

    let mut report = serde_json::json!({
        "query": name,
        "flag": flag,
        "partitions": partitions,
        "pool_limit": limit,
        "wall_ms": wall.as_secs_f64() * 1000.0,
        "rss_before_kb": rss_before_kb,
        "rss_peak_kb": rss_peak_kb,
        "heap_before_bytes": heap_before,
        "heap_peak_bytes": heap_peak,
        "pool_peak_bytes": pool_peak_bytes,
        "store_bytes": store_bytes,
        "store_gets": store_gets,
        "get_delay_ms": delay_ms,
        "metrics": metrics,
    });
    let batches = match outcome {
        Ok(batches) => batches,
        Err(error) => {
            report["error"] = error.to_string().into();
            println!("{report}");
            return Ok(());
        }
    };
    let mut digests = row_digests(&batches)?;
    drop(batches);
    // Partitions finish in any order: compare the rows as a multiset,
    // except under an ORDER BY.
    if !sql.contains("ORDER BY") {
        digests.sort_unstable();
    }
    let mut context = md5::Context::new();
    for digest in &digests {
        context.consume(digest);
    }
    report["rows"] = digests.len().into();
    report["digest"] = format!("{:x}", context.finalize()).into();
    if let Some(path) = rows_file {
        std::fs::write(path, digests.join("\n") + "\n")?;
    }

    // What the scan itself materializes: run it alone, unmeasured.
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan = inject_vix_scan_pruning(plan)?;
    let scan = find_scan(&plan).ok_or_else(|| anyhow::anyhow!("the plan has no scan"))?;
    let source = scan.schema().index_of(SOURCE_COL_NAME)?;
    let (mut scan_rows, mut scan_source_bytes) = (0usize, 0usize);
    for partition in 0..scan.output_partitioning().partition_count() {
        let mut stream = scan.execute(partition, ctx.task_ctx())?;
        while let Some(batch) = stream.try_next().await? {
            scan_rows += batch.num_rows();
            scan_source_bytes += string_bytes(batch.column(source).as_ref());
        }
    }
    report["scan_rows"] = scan_rows.into();
    report["scan_source_bytes"] = scan_source_bytes.into();
    println!("{report}");
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let number = |index: usize, default: usize| -> anyhow::Result<usize> {
        Ok(match arguments.get(index) {
            Some(value) => value.parse()?,
            None => default,
        })
    };
    match arguments.first().map(String::as_str) {
        Some("gen") if arguments.len() >= 2 => {
            generate(Path::new(&arguments[1]), number(2, 4)?, number(3, 250_000)?)
        }
        Some("run") if arguments.len() >= 3 => {
            let partitions = number(3, 4)?;
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(run(
                    Path::new(&arguments[1]),
                    &arguments[2],
                    partitions,
                    arguments.get(4).map(Path::new),
                ))
        }
        _ => anyhow::bail!(
            "usage: late_source_bench gen <dir> [files] [rows] | run <dir> <query> [partitions] [rows-file]"
        ),
    }
}
