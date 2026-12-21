// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Streaming stripe-clustered writer & zero-decode passthrough merger for `.vix` Format Version 4.

use std::{
    collections::BTreeMap,
    io::{Seek, SeekFrom, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{Array, Int64Array, StringArray, StringViewArray, new_null_array},
    compute::concat,
    datatypes::{DataType, SchemaRef},
    record_batch::RecordBatch,
};
use parking_lot::{Condvar, Mutex};
use puffin::{MAGIC, MAGIC_SIZE, writer::PuffinBytesWriter};
use zstd::bulk::Compressor;

use super::{
    BLOB_TAG_COLS_V4, BLOB_TAG_META_V4, BLOB_TAG_ORIGINAL_DIR_V4, BLOB_TAG_ORIGINAL_V4,
    BLOB_TAG_PAGE_TABLES_V4, BLOB_TAG_SOURCE_DIR_V4, BLOB_TAG_SOURCE_V4, BLOB_TYPE_COLS_V4,
    BLOB_TYPE_META_V4, BLOB_TYPE_ORIGINAL_DIR_V4, BLOB_TYPE_ORIGINAL_V4, BLOB_TYPE_PAGE_TABLES_V4,
    BLOB_TYPE_SOURCE_DIR_V4, BLOB_TYPE_SOURCE_V4, DEFAULT_PAGE_ROWS, DEFAULT_SOURCE_BLOCK_ROWS,
    DEFAULT_SOURCE_DICT_BYTES, DEFAULT_STRIPE_MAX_ENCODED_BYTES, DEFAULT_STRIPE_PAGES,
    DEFAULT_ZSTD_LEVEL, MAX_ADAPTIVE_SOURCE_BLOCK_ROWS, TARGET_SOURCE_BLOCK_RAW_BYTES,
    VIX_DATA_FORMAT_V4,
    codec::{
        EncodedPage, PageCodec, PageEncodeScratch, SOURCE_CODEC_RAW, compress_source_micro_block,
        encode_column_page_with_scratch, pack_source_micro_block,
    },
    meta::{
        ColDType, ColDirEntry, META_VERSION_V1, META_VERSION_V2, MetaV4, PageMeta,
        PageTablesStore, SourceBlockMeta, SourceBlocksStore, StatScalar, StripeMeta, ZonePage,
        encode_page_table, encode_sparse_page_table_v2, encode_stripe_source_dir_v2,
        intern_col_name,
    },
};
use crate::{
    container::{
        PROP_COLUMNS, PROP_COLUMNS_COMPLETE, PROP_ROW_COUNT, PROP_ROW_GROUP_SIZE, PROP_ROW_ORDER,
        PROP_ROW_REGIONS, PROP_VERSION, PROP_ZONE_MAP, ROW_ORDER_CONCAT, ROW_ORDER_TS_DESC,
        VixOutput, ZoneEntry,
    },
    error::{Result, VixError},
    source::VixRangeSource,
    writer::{ORIGINAL_DATA_COL_NAME, SOURCE_COL_NAME, TIMESTAMP_COL_NAME},
};

/// Tuning knobs for `.vix` Format Version 4 writer.
#[derive(Debug, Clone)]
pub struct VixV4WriteOptions {
    pub page_rows: usize,
    pub source_block_rows: usize,
    pub stripe_pages: usize,
    /// Uncompressed `_source` bytes cap per stripe to bound writer peak memory.
    pub stripe_max_raw_bytes: usize,
    /// Encoded column-page bytes cap per stripe to bound writer peak memory on
    /// dense/incompressible wide schemas (`0` = disabled; default 256 MiB).
    /// Checked on page boundaries immediately after each full page is encoded.
    pub stripe_max_encoded_bytes: usize,
    /// Zstd compression level (`1` by default — empirically verified to saturate
    /// 1+ GB/s EBS & S3 across cores while preserving ~12x ratio).
    pub zstd_level: i32,
    /// Trained per-stripe Zstd dictionary size in bytes (`65536` default; `0` disables dict).
    pub source_dict_bytes: usize,
    /// If true, store `source_v4` micro-blocks uncompressed (zero CPU point read, higher IO).
    pub source_raw: bool,
    /// Worker threads for parallel page & micro-block encoding (`0` = auto).
    pub encode_threads: usize,
    /// Optional directory to spool multi-GB outputs to disk instead of RAM.
    pub spool_dir: Option<PathBuf>,
    /// Physical row order property (`ts_desc` or `concat`).
    pub row_order_concat: bool,
    /// Optional proven piecewise `_timestamp DESC` run lengths for `concat` files
    /// (stamped as `row_regions` when `row_order_concat == true` and sum matches `total_rows`).
    pub row_regions: Option<Vec<u64>>,
    /// Whether the data file asserts the all-present-columns invariant (`columns_complete`).
    pub columns_complete: bool,
    /// Metadata layout version (`1` = legacy inline v1, `2` = compact v2 with reversed
    /// per-stripe `source_dir_v4`, sparse per-column `page_tables_v4`, and zstd-1 `meta_v4`).
    pub meta_version: u16,
    /// Automatically widen micro-block row count up to 256 rows (target ~48 KiB raw) for
    /// very narrow streams such as VPC flow logs while keeping wide logs at `source_block_rows`.
    pub adaptive_source_block_rows: bool,
}

impl Default for VixV4WriteOptions {
    fn default() -> Self {
        Self {
            page_rows: DEFAULT_PAGE_ROWS,
            source_block_rows: DEFAULT_SOURCE_BLOCK_ROWS,
            stripe_pages: DEFAULT_STRIPE_PAGES,
            stripe_max_raw_bytes: 256 * 1024 * 1024,
            stripe_max_encoded_bytes: DEFAULT_STRIPE_MAX_ENCODED_BYTES,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            source_dict_bytes: DEFAULT_SOURCE_DICT_BYTES,
            source_raw: false,
            encode_threads: 0,
            spool_dir: None,
            row_order_concat: false,
            row_regions: None,
            columns_complete: true,
            meta_version: META_VERSION_V2,
            adaptive_source_block_rows: true,
        }
    }
}

/// Result returned when finalizing a `.vix` v4 data file.
pub struct VixV4Finished {
    pub output: VixOutput,
    pub footer_payload: Vec<u8>,
    pub row_count: u64,
    pub cols_bytes: u64,
    pub source_bytes: u64,
    pub original_bytes: u64,
    pub meta_bytes: u64,
    pub stripe_count: usize,
}

enum BlobSink {
    Mem(Vec<u8>),
    File(tempfile::NamedTempFile, u64),
}

impl BlobSink {
    fn new(spool_dir: Option<&PathBuf>) -> Result<Self> {
        if let Some(dir) = spool_dir {
            std::fs::create_dir_all(dir)
                .map_err(|e| VixError::Writer(format!("v4 create spool dir: {e}")))?;
            let f = tempfile::NamedTempFile::new_in(dir)
                .map_err(|e| VixError::Writer(format!("v4 create spool file: {e}")))?;
            Ok(Self::File(f, 0))
        } else {
            Ok(Self::Mem(Vec::new()))
        }
    }

    fn len(&self) -> u64 {
        match self {
            Self::Mem(v) => v.len() as u64,
            Self::File(_, n) => *n,
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Mem(v) => {
                v.extend_from_slice(bytes);
                Ok(())
            }
            Self::File(f, n) => {
                f.as_file_mut()
                    .write_all(bytes)
                    .map_err(|e| VixError::Writer(format!("v4 spool write: {e}")))?;
                *n += bytes.len() as u64;
                Ok(())
            }
        }
    }
}

/// Column definition tracked across the file (sorted by name at construction).
struct ColumnTracker {
    name: String,
    dtype: ColDType,
    non_null_count: u64,
    min: Option<StatScalar>,
    max: Option<StatScalar>,
    pages: Vec<PageMeta>,
}

/// Minimum non-null columns in a single page before waking the parallel page-encode
/// worker pool (avoids wakeup overhead on narrow or mostly-empty pages).
const PARALLEL_PAGE_MIN_ACTIVE_COLS: usize = 4;

fn encode_one_column_for_page(
    batches: &[RecordBatch],
    input_idx: usize,
    dtype: ColDType,
    zstd_level: i32,
    scratch: &mut PageEncodeScratch,
) -> Result<EncodedPage> {
    if batches.len() == 1 {
        return encode_column_page_with_scratch(
            batches[0].column(input_idx),
            dtype,
            zstd_level,
            scratch,
        );
    }
    let col_arrays: Vec<&dyn Array> = batches
        .iter()
        .map(|b| b.column(input_idx).as_ref())
        .collect();
    let full_col = concat(&col_arrays)
        .map_err(|e| VixError::Writer(format!("v4 concat page col: {e}")))?;
    encode_column_page_with_scratch(&full_col, dtype, zstd_level, scratch)
}

type PageWorkerOutput = Result<Vec<(usize, EncodedPage)>>;

struct PageWork {
    batches: Vec<RecordBatch>,
    col_specs: Arc<[(usize, ColDType)]>,
    active_cols: Vec<usize>,
    zstd_level: i32,
    stride: usize,
    next_idx: AtomicUsize,
    failed: AtomicBool,
    outputs: Vec<Mutex<Option<PageWorkerOutput>>>,
    remaining: AtomicUsize,
    done_lock: Mutex<()>,
    done_cv: Condvar,
}

fn run_page_worker_share(
    work: &PageWork,
    worker_id: usize,
    scratch: &mut PageEncodeScratch,
) {
    let outcome = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<(usize, EncodedPage)>> {
        let total = work.active_cols.len();
        let mut local = Vec::new();
        loop {
            if work.failed.load(Ordering::Relaxed) {
                break;
            }
            let start = work.next_idx.fetch_add(work.stride, Ordering::Relaxed);
            if start >= total {
                break;
            }
            let end = (start + work.stride).min(total);
            for &col_idx in &work.active_cols[start..end] {
                if work.failed.load(Ordering::Relaxed) {
                    break;
                }
                let (input_idx, dtype) = work.col_specs[col_idx];
                match encode_one_column_for_page(
                    &work.batches,
                    input_idx,
                    dtype,
                    work.zstd_level,
                    scratch,
                ) {
                    Ok(ep) => local.push((col_idx, ep)),
                    Err(err) => {
                        work.failed.store(true, Ordering::Relaxed);
                        return Err(err);
                    }
                }
            }
        }
        Ok(local)
    }));
    let res = match outcome {
        Ok(r) => r,
        Err(_) => {
            work.failed.store(true, Ordering::Relaxed);
            Err(VixError::Writer("v4 column encode thread panicked".into()))
        }
    };
    *work.outputs[worker_id].lock() = Some(res);
    if work.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
        let _g = work.done_lock.lock();
        work.done_cv.notify_one();
    }
}

struct PoolState {
    generation: u64,
    current: Option<Arc<PageWork>>,
    shutdown: bool,
}

struct PoolShared {
    state: Mutex<PoolState>,
    work_cv: Condvar,
}

/// Reusable per-writer worker pool for parallel page-by-page column encoding.
///
/// Spawns `threads - 1` background threads once per writer (calling thread runs
/// worker 0) so streaming page-by-page encoding avoids 64x per-stripe OS thread
/// spawn/join overhead and reuses one `zstd::bulk::Compressor` per worker.
struct PageEncodePool {
    shared: Arc<PoolShared>,
    workers: Vec<std::thread::JoinHandle<()>>,
    zstd_level: i32,
    caller_scratch: PageEncodeScratch,
}

impl PageEncodePool {
    fn new(threads: usize, zstd_level: i32) -> Self {
        let shared = Arc::new(PoolShared {
            state: Mutex::new(PoolState {
                generation: 0,
                current: None,
                shutdown: false,
            }),
            work_cv: Condvar::new(),
        });
        let bg_count = threads.saturating_sub(1);
        let mut workers = Vec::with_capacity(bg_count);
        for wid in 1..=bg_count {
            let shared_ref = Arc::clone(&shared);
            let spawned = std::thread::Builder::new()
                .name(format!("v4-page-enc-{wid}"))
                .spawn(move || {
                    let mut seen_gen = 0u64;
                    let mut scratch = PageEncodeScratch::default();
                    loop {
                        let work = {
                            let mut st = shared_ref.state.lock();
                            while !st.shutdown && (st.generation == seen_gen || st.current.is_none())
                            {
                                shared_ref.work_cv.wait(&mut st);
                            }
                            if st.shutdown {
                                return;
                            }
                            seen_gen = st.generation;
                            Arc::clone(st.current.as_ref().expect("current checked above"))
                        };
                        run_page_worker_share(&work, wid, &mut scratch);
                        drop(work);
                    }
                });
            match spawned {
                Ok(handle) => workers.push(handle),
                Err(_) => break, // gracefully degrade to fewer workers under OS thread pressure
            }
        }
        Self {
            shared,
            workers,
            zstd_level,
            caller_scratch: PageEncodeScratch::default(),
        }
    }

    fn encode_active(
        &mut self,
        batches: Vec<RecordBatch>,
        col_specs: &Arc<[(usize, ColDType)]>,
        active_cols: Vec<usize>,
    ) -> Result<Vec<(usize, EncodedPage)>> {
        let participants = 1 + self.workers.len();
        if participants <= 1 {
            let mut out = Vec::with_capacity(active_cols.len());
            for col_idx in active_cols {
                let (input_idx, dtype) = col_specs[col_idx];
                out.push((
                    col_idx,
                    encode_one_column_for_page(
                        &batches,
                        input_idx,
                        dtype,
                        self.zstd_level,
                        &mut self.caller_scratch,
                    )?,
                ));
            }
            return Ok(out);
        }

        let stride = (active_cols.len() / (participants * 8)).clamp(1, 8);
        let outputs = (0..participants).map(|_| Mutex::new(None)).collect();
        let work = Arc::new(PageWork {
            batches,
            col_specs: Arc::clone(col_specs),
            active_cols,
            zstd_level: self.zstd_level,
            stride,
            next_idx: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            outputs,
            remaining: AtomicUsize::new(participants),
            done_lock: Mutex::new(()),
            done_cv: Condvar::new(),
        });
        {
            let mut st = self.shared.state.lock();
            st.generation = st.generation.wrapping_add(1);
            st.current = Some(Arc::clone(&work));
            self.shared.work_cv.notify_all();
        }
        run_page_worker_share(&work, 0, &mut self.caller_scratch);
        {
            let mut g = work.done_lock.lock();
            while work.remaining.load(Ordering::Acquire) != 0 {
                work.done_cv.wait(&mut g);
            }
        }
        // Detach `work` immediately so idle workers never retain `RecordBatch` buffers.
        {
            let mut st = self.shared.state.lock();
            st.current = None;
        }
        let mut merged = Vec::with_capacity(work.active_cols.len());
        for slot in &work.outputs {
            let part = slot
                .lock()
                .take()
                .ok_or_else(|| VixError::Writer("v4 page encode worker missing output".into()))??;
            merged.extend(part);
        }
        Ok(merged)
    }
}

impl Drop for PageEncodePool {
    fn drop(&mut self) {
        {
            let mut st = self.shared.state.lock();
            st.shutdown = true;
            st.current = None;
            self.shared.work_cv.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

/// Contiguous staged UTF-8 strings for one stripe (`_source` / `_original`),
/// replacing `Vec<String>` to avoid hundreds of thousands of per-row heap
/// allocations during L0 builds and compaction merges.
#[derive(Default)]
struct StagedStrings {
    data: Vec<u8>,
    /// Row start/end byte offsets into `data`; length is `rows + 1` when non-empty.
    offsets: Vec<usize>,
}

impl StagedStrings {
    fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn total_bytes(&self) -> usize {
        self.data.len()
    }

    fn push_str(&mut self, s: &str) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.data.extend_from_slice(s.as_bytes());
        self.offsets.push(self.data.len());
    }

    fn push_string_array_range(&mut self, arr: &StringArray, start: usize, len: usize) -> usize {
        if len == 0 {
            return 0;
        }
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        let before = self.data.len();
        self.offsets.reserve(len);
        let arrow_offsets = arr.value_offsets();
        let byte_start = arrow_offsets[start] as usize;
        let byte_end = arrow_offsets[start + len] as usize;
        if arr.null_count() == 0 {
            self.data
                .extend_from_slice(&arr.value_data()[byte_start..byte_end]);
            for i in 1..=len {
                let rel = (arrow_offsets[start + i] as usize) - byte_start;
                self.offsets.push(before + rel);
            }
        } else {
            self.data.reserve(byte_end.saturating_sub(byte_start));
            for i in start..(start + len) {
                if !arr.is_null(i) {
                    self.data.extend_from_slice(arr.value(i).as_bytes());
                }
                self.offsets.push(self.data.len());
            }
        }
        self.data.len() - before
    }

    fn push_empty_rows(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        let cur = self.data.len();
        self.offsets.resize(self.offsets.len() + count, cur);
    }

    #[inline]
    fn get(&self, idx: usize) -> &[u8] {
        let lo = self.offsets[idx];
        let hi = self.offsets[idx + 1];
        &self.data[lo..hi]
    }
}

/// Streaming writer producing a `.vix` Format Version 4 Puffin container.
pub struct VixV4Writer {
    opts: VixV4WriteOptions,
    has_original: bool,
    columns: Vec<ColumnTracker>,
    /// Precomputed `(input_idx, dtype)` aligned 1:1 with `columns`.
    col_specs: Arc<[(usize, ColDType)]>,
    ts_col_idx: Option<usize>,
    /// Unencoded rows buffered for the single in-progress page only (strictly `< page_rows`
    /// at rest, and empty when incoming batches align with `page_rows`).
    pending_page_batches: Vec<RecordBatch>,
    pending_page_rows: usize,
    /// Already-encoded column pages for the current stripe, indexed by `col_idx` so
    /// `flush_stripe` emits `cols_v4` strictly column-major without holding raw Arrow batches.
    stripe_encoded_cols: Vec<Vec<EncodedPage>>,
    stripe_zones: Vec<ZonePage>,
    stripe_rows: usize,
    stripe_encoded_bytes: usize,
    /// Staged `_source` / `_original` for per-stripe dictionary training & micro-block encoding.
    staged_sources: StagedStrings,
    staged_originals: StagedStrings,
    staged_source_bytes: usize,
    /// Lazily initialized reusable worker pool for parallel page encoding.
    encode_pool: Option<PageEncodePool>,
    /// Reusable zstd context & scratch for inline (single-threaded / narrow-page) encoding.
    inline_scratch: PageEncodeScratch,
    /// Running file totals across flushed stripes.
    total_rows: u64,
    stripes: Vec<StripeMeta>,
    zones: Vec<ZonePage>,
    source_blocks: Vec<SourceBlockMeta>,
    original_blocks: Vec<SourceBlockMeta>,
    cols_sink: BlobSink,
    source_sink: BlobSink,
    original_sink: BlobSink,
}

impl VixV4Writer {
    /// Create a new v4 writer for a fixed per-file union `schema` (excluding `_source`/`_original`).
    pub fn new(schema: &SchemaRef, opts: VixV4WriteOptions, has_original: bool) -> Result<Self> {
        if opts.page_rows == 0 || opts.page_rows > usize::from(u16::MAX) {
            return Err(VixError::Writer(format!(
                "v4 page_rows {} out of supported range 1..={}",
                opts.page_rows,
                u16::MAX
            )));
        }
        if opts.source_block_rows == 0 || opts.source_block_rows > usize::from(u16::MAX) {
            return Err(VixError::Writer(format!(
                "v4 source_block_rows {} out of supported range 1..={}",
                opts.source_block_rows,
                u16::MAX
            )));
        }
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (idx, field) in schema.fields().iter().enumerate() {
            let name = field.name();
            if name == SOURCE_COL_NAME || name == ORIGINAL_DATA_COL_NAME {
                continue;
            }
            let dtype = ColDType::from_arrow(field.data_type()).unwrap_or(ColDType::Utf8);
            columns.push((
                ColumnTracker {
                    name: name.clone(),
                    dtype,
                    non_null_count: 0,
                    min: None,
                    max: None,
                    pages: Vec::new(),
                },
                idx,
            ));
        }
        // Keep column directory strictly sorted by name for O(log C) binary search on open!
        columns.sort_by(|a, b| a.0.name.cmp(&b.0.name));

        let mut trackers = Vec::with_capacity(columns.len());
        let mut specs = Vec::with_capacity(columns.len());
        let mut ts_col_idx = None;
        for (tracker, input_idx) in columns {
            if tracker.name == TIMESTAMP_COL_NAME {
                ts_col_idx = Some(input_idx);
            }
            specs.push((input_idx, tracker.dtype));
            trackers.push(tracker);
        }
        let stripe_encoded_cols = (0..trackers.len()).map(|_| Vec::new()).collect();

        let spool = opts.spool_dir.as_ref();
        Ok(Self {
            cols_sink: BlobSink::new(spool)?,
            source_sink: BlobSink::new(spool)?,
            original_sink: BlobSink::new(spool)?,
            opts,
            has_original,
            columns: trackers,
            col_specs: Arc::from(specs),
            ts_col_idx,
            pending_page_batches: Vec::new(),
            pending_page_rows: 0,
            stripe_encoded_cols,
            stripe_zones: Vec::new(),
            stripe_rows: 0,
            stripe_encoded_bytes: 0,
            staged_sources: StagedStrings::default(),
            staged_originals: StagedStrings::default(),
            staged_source_bytes: 0,
            encode_pool: None,
            inline_scratch: PageEncodeScratch::default(),
            total_rows: 0,
            stripes: Vec::new(),
            zones: Vec::new(),
            source_blocks: Vec::new(),
            original_blocks: Vec::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn staged_unencoded_rows(&self) -> usize {
        self.pending_page_rows
    }

    #[cfg(test)]
    pub(crate) fn stripe_encoded_bytes(&self) -> usize {
        self.stripe_encoded_bytes
    }

    fn resolved_threads(&self) -> usize {
        if self.opts.encode_threads > 0 {
            self.opts.encode_threads
        } else {
            std::thread::available_parallelism()
                .map_or(4, usize::from)
                .min(16)
        }
    }

    #[inline]
    fn should_flush_stripe(&self, stripe_row_cap: usize) -> bool {
        let row_cap_hit = stripe_row_cap > 0 && self.stripe_rows >= stripe_row_cap;
        let raw_cap_hit = self.opts.stripe_max_raw_bytes > 0
            && self.staged_source_bytes >= self.opts.stripe_max_raw_bytes;
        let encoded_cap_hit = self.opts.stripe_max_encoded_bytes > 0
            && self.stripe_encoded_bytes >= self.opts.stripe_max_encoded_bytes;
        row_cap_hit || raw_cap_hit || encoded_cap_hit
    }

    /// Buffer a batch slice (`1..=page_rows - pending_page_rows`) for the current page,
    /// encoding immediately as soon as a full `page_rows` page is formed.
    fn stage_page_batch(&mut self, sub_batch: RecordBatch) -> Result<()> {
        let step = sub_batch.num_rows();
        if step == 0 {
            return Ok(());
        }
        let page_rows = self.opts.page_rows;
        if self.pending_page_rows == 0 && step == page_rows {
            // Zero-copy aligned fast path: encode and drop immediately without buffering.
            return self.encode_page_batches(vec![sub_batch], page_rows);
        }
        self.pending_page_batches.push(sub_batch);
        self.pending_page_rows += step;
        if self.pending_page_rows >= page_rows {
            self.encode_pending_page()?;
        }
        Ok(())
    }

    fn encode_pending_page(&mut self) -> Result<()> {
        if self.pending_page_rows == 0 {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.pending_page_batches);
        let rows = self.pending_page_rows;
        self.pending_page_rows = 0;
        self.encode_page_batches(batches, rows)
    }

    fn compute_page_zone(&self, batches: &[RecordBatch], page_len: usize) -> ZonePage {
        let (ts_min, ts_max) = if let Some(ts_idx) = self.ts_col_idx {
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for b in batches {
                if let Some(a) = b.column(ts_idx).as_any().downcast_ref::<Int64Array>() {
                    for i in 0..a.len() {
                        if a.is_valid(i) {
                            let v = a.value(i);
                            lo = lo.min(v);
                            hi = hi.max(v);
                        }
                    }
                }
            }
            if lo <= hi { (lo, hi) } else { (0, 0) }
        } else {
            (0, 0)
        };
        ZonePage {
            row_count: page_len as u32,
            ts_min,
            ts_max,
        }
    }

    fn encode_page_batches(&mut self, batches: Vec<RecordBatch>, page_len: usize) -> Result<()> {
        let zone = self.compute_page_zone(&batches, page_len);
        let n_cols = self.col_specs.len();
        let mut active_cols = Vec::new();
        for (col_idx, &(input_idx, _)) in self.col_specs.iter().enumerate() {
            let all_null = batches.iter().all(|b| {
                let col = b.column(input_idx);
                col.null_count() == col.len()
            });
            if !all_null {
                active_cols.push(col_idx);
            }
        }

        let active_results: Vec<(usize, EncodedPage)> = if active_cols.is_empty() {
            Vec::new()
        } else {
            let threads = self.resolved_threads().min(self.col_specs.len());
            if threads <= 1 || active_cols.len() < PARALLEL_PAGE_MIN_ACTIVE_COLS {
                let zstd_level = self.opts.zstd_level;
                let mut out = Vec::with_capacity(active_cols.len());
                for col_idx in active_cols {
                    let (input_idx, dtype) = self.col_specs[col_idx];
                    out.push((
                        col_idx,
                        encode_one_column_for_page(
                            &batches,
                            input_idx,
                            dtype,
                            zstd_level,
                            &mut self.inline_scratch,
                        )?,
                    ));
                }
                out
            } else {
                let zstd_level = self.opts.zstd_level;
                let pool = self
                    .encode_pool
                    .get_or_insert_with(|| PageEncodePool::new(threads, zstd_level));
                pool.encode_active(batches, &self.col_specs, active_cols)?
            }
        };

        // Commit atomically after all active columns succeed so an encoding error
        // never leaves mismatched page counts across columns.
        let mut page_slots: Vec<Option<EncodedPage>> = Vec::with_capacity(n_cols);
        page_slots.resize_with(n_cols, || None);
        for (col_idx, ep) in active_results {
            page_slots[col_idx] = Some(ep);
        }
        for (col_idx, slot) in page_slots.into_iter().enumerate() {
            let ep = slot.unwrap_or_else(EncodedPage::all_null);
            self.stripe_encoded_bytes = self
                .stripe_encoded_bytes
                .saturating_add(ep.estimated_bytes());
            self.stripe_encoded_cols[col_idx].push(ep);
        }
        self.stripe_zones.push(zone);
        Ok(())
    }

    /// Push one Arrow batch together with its row-aligned `_source` JSON strings
    /// (and optional `_original` strings when `has_original` is true).
    pub fn push_batch(
        &mut self,
        batch: RecordBatch,
        sources: Vec<String>,
        originals: Option<Vec<String>>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if sources.len() != n {
            return Err(VixError::Writer(format!(
                "v4 push_batch sources len {} != batch rows {n}",
                sources.len()
            )));
        }
        let orig_vec: Option<Vec<String>> = if self.has_original {
            match originals {
                Some(orig) if orig.len() == n => Some(orig),
                Some(orig) => {
                    return Err(VixError::Writer(format!(
                        "v4 push_batch originals len {} != batch rows {n}",
                        orig.len()
                    )));
                }
                None => Some(vec![String::new(); n]),
            }
        } else {
            None
        };
        let page_rows = self.opts.page_rows;
        let stripe_row_cap = page_rows.saturating_mul(self.opts.stripe_pages);
        let mut batch_opt = Some(batch);
        let mut offset = 0usize;
        while offset < n {
            let remaining = n - offset;
            let room_in_page = page_rows.saturating_sub(self.pending_page_rows).max(1);
            let step = if stripe_row_cap > 0 {
                let room_in_stripe = stripe_row_cap.saturating_sub(self.stripe_rows).max(1);
                remaining.min(room_in_stripe).min(room_in_page)
            } else {
                remaining.min(room_in_page)
            };
            let sub_batch = if offset == 0 && step == n {
                batch_opt.take().expect("batch present on full-take")
            } else {
                batch_opt
                    .as_ref()
                    .expect("batch present while slicing")
                    .slice(offset, step)
            };
            self.stage_page_batch(sub_batch)?;
            let mut sub_bytes = 0usize;
            for s in &sources[offset..offset + step] {
                sub_bytes += s.len();
                self.staged_sources.push_str(s);
            }
            if let Some(ref orig) = orig_vec {
                for o in &orig[offset..offset + step] {
                    sub_bytes += o.len();
                    self.staged_originals.push_str(o);
                }
            }
            self.stripe_rows += step;
            self.staged_source_bytes += sub_bytes;
            offset += step;
            if offset == n {
                batch_opt = None;
            }
            if self.should_flush_stripe(stripe_row_cap) {
                self.flush_stripe()?;
            }
        }
        Ok(())
    }

    /// Zero-per-row-allocation fast path accepting Arrow `StringArray` directly
    /// for `_source` (and optional `_original`), avoiding intermediate
    /// `Vec<String>` allocations on L0 builds and compaction merges.
    pub fn push_batch_with_source_array(
        &mut self,
        batch: RecordBatch,
        sources: &StringArray,
        originals: Option<&StringArray>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if sources.len() != n {
            return Err(VixError::Writer(format!(
                "v4 push_batch_with_source_array sources len {} != batch rows {n}",
                sources.len()
            )));
        }
        if let Some(orig) = originals
            && orig.len() != n
        {
            return Err(VixError::Writer(format!(
                "v4 push_batch_with_source_array originals len {} != batch rows {n}",
                orig.len()
            )));
        }
        let page_rows = self.opts.page_rows;
        let stripe_row_cap = page_rows.saturating_mul(self.opts.stripe_pages);
        let mut batch_opt = Some(batch);
        let mut offset = 0usize;
        while offset < n {
            let remaining = n - offset;
            let room_in_page = page_rows.saturating_sub(self.pending_page_rows).max(1);
            let step = if stripe_row_cap > 0 {
                let room_in_stripe = stripe_row_cap.saturating_sub(self.stripe_rows).max(1);
                remaining.min(room_in_stripe).min(room_in_page)
            } else {
                remaining.min(room_in_page)
            };
            let sub_batch = if offset == 0 && step == n {
                batch_opt.take().expect("batch present on full-take")
            } else {
                batch_opt
                    .as_ref()
                    .expect("batch present while slicing")
                    .slice(offset, step)
            };
            self.stage_page_batch(sub_batch)?;
            let mut sub_bytes = self
                .staged_sources
                .push_string_array_range(sources, offset, step);
            if self.has_original {
                match originals {
                    Some(orig) => {
                        sub_bytes += self
                            .staged_originals
                            .push_string_array_range(orig, offset, step);
                    }
                    None => self.staged_originals.push_empty_rows(step),
                }
            }
            self.stripe_rows += step;
            self.staged_source_bytes += sub_bytes;
            offset += step;
            if offset == n {
                batch_opt = None;
            }
            if self.should_flush_stripe(stripe_row_cap) {
                self.flush_stripe()?;
            }
        }
        Ok(())
    }

    fn flush_stripe(&mut self) -> Result<()> {
        if self.stripe_rows == 0 {
            return Ok(());
        }
        if self.pending_page_rows > 0 {
            self.encode_pending_page()?;
        }
        let stripe_id = u16::try_from(self.stripes.len())
            .map_err(|_| VixError::Writer("v4 stripe count exceeds u16::MAX".into()))?;
        let stripe_row_start = self.total_rows;
        let stripe_row_count = self.stripe_rows as u64;
        let stripe_page_start = self.zones.len() as u32;
        let n_pages = self.stripe_zones.len();
        let threads = self.resolved_threads();

        let sources = std::mem::take(&mut self.staged_sources);
        let originals = std::mem::take(&mut self.staged_originals);
        self.stripe_rows = 0;
        self.staged_source_bytes = 0;
        self.stripe_encoded_bytes = 0;
        self.zones.append(&mut self.stripe_zones);

        // 1. Write already-encoded column pages column-major into `cols_sink`, draining
        // each column immediately so compressed page buffers free before `encode_source_stream`.
        let cols_byte_start = self.cols_sink.len();
        for (col_idx, pages) in self.stripe_encoded_cols.iter_mut().enumerate() {
            let tracker = &mut self.columns[col_idx];
            for ep in pages.drain(..) {
                let byte_offset = self.cols_sink.len();
                let comp_len = ep.bytes.len() as u32;
                if !ep.bytes.is_empty() {
                    self.cols_sink.write_all(&ep.bytes)?;
                }
                tracker.non_null_count += u64::from(ep.non_null_count);
                tracker.min = StatScalar::merge_min(tracker.min.take(), ep.min.clone());
                tracker.max = StatScalar::merge_max(tracker.max.take(), ep.max.clone());
                tracker.pages.push(PageMeta {
                    byte_offset,
                    comp_len,
                    raw_len: ep.raw_len,
                    codec: ep.codec as u8,
                    non_null_count: ep.non_null_count,
                    min: ep.min,
                    max: ep.max,
                });
            }
        }
        let cols_byte_len = self.cols_sink.len() - cols_byte_start;

        // 2. Encode `source_v4` (adaptive 64–256-row micro-blocks with per-stripe 64 KiB zstd dict).
        let source_block_start = self.source_blocks.len() as u32;
        let (source_byte_start, source_byte_len, source_dict_offset, source_dict_len) =
            encode_source_stream(
                &sources,
                &mut self.source_sink,
                &mut self.source_blocks,
                stripe_id,
                &self.opts,
                threads,
            )?;
        let source_block_count = (self.source_blocks.len() as u32) - source_block_start;

        // 3. Optional `_original` stream.
        let original_block_start = self.original_blocks.len() as u32;
        let (_, _, original_dict_offset, original_dict_len) = if self.has_original {
            encode_source_stream(
                &originals,
                &mut self.original_sink,
                &mut self.original_blocks,
                stripe_id,
                &self.opts,
                threads,
            )?
        } else {
            (0, 0, 0, 0)
        };
        let original_block_count = (self.original_blocks.len() as u32) - original_block_start;

        self.stripes.push(StripeMeta {
            row_start: stripe_row_start,
            row_count: stripe_row_count,
            page_start: stripe_page_start,
            page_count: n_pages as u32,
            cols_byte_start,
            cols_byte_len,
            source_byte_start,
            source_byte_len,
            source_dict_offset,
            source_dict_len,
            original_dict_offset,
            original_dict_len,
            source_dir_offset: 0,
            source_dir_comp_len: 0,
            source_dir_raw_len: 0,
            source_block_start,
            source_block_count,
            original_dir_offset: 0,
            original_dir_comp_len: 0,
            original_dir_raw_len: 0,
            original_block_start,
            original_block_count,
        });
        self.total_rows += stripe_row_count;
        Ok(())
    }

    /// Finalize and assemble the `.vix` Format Version 4 Puffin container.
    pub fn finish(mut self) -> Result<VixV4Finished> {
        self.flush_stripe()?;
        // Shut down background encode workers and free zstd contexts before Puffin assembly.
        self.encode_pool = None;
        self.inline_scratch = PageEncodeScratch::default();

        let use_v2 = self.opts.meta_version >= META_VERSION_V2;
        let mut cols_prop_entries = Vec::with_capacity(self.columns.len());
        let mut col_dir = Vec::with_capacity(self.columns.len());

        let (meta_bytes, zones_out, stripe_count, page_tables_v4, source_dir_v4, original_dir_v4) =
            if use_v2 {
                let mut pt_blob = Vec::new();
                let mut inline_ts_pages: Option<&[PageMeta]> = None;
                for c in &self.columns {
                    let offset = pt_blob.len() as u64;
                    let (encoded, raw_len, flags) =
                        encode_sparse_page_table_v2(&c.pages, self.opts.zstd_level);
                    let comp_len = u32::try_from(encoded.len())
                        .map_err(|_| VixError::Writer("v4 v2 page table exceeds u32".into()))?;
                    pt_blob.extend_from_slice(&encoded);
                    if c.name == TIMESTAMP_COL_NAME {
                        inline_ts_pages = Some(&c.pages);
                    }
                    col_dir.push(ColDirEntry {
                        name: intern_col_name(&c.name),
                        dtype: c.dtype,
                        non_null_count: c.non_null_count,
                        stats: ColDirEntry::box_stats(c.min.clone(), c.max.clone()),
                        page_table_offset: offset,
                        page_table_len: comp_len,
                        page_table_raw_len: raw_len,
                        page_table_flags: flags,
                    });
                    cols_prop_entries.push((c.name.clone(), c.non_null_count));
                }

                // Write `source_dir_v4` in REVERSE stripe order (`N-1 ..= 0`) so Stripe 0
                // (newest rows for `SELECT * ORDER BY _timestamp DESC LIMIT N`) sits literally
                // adjacent to `meta_v4` inside the initial 768 KiB fat-tail read!
                let mut sdir_blob = Vec::new();
                for s in self.stripes.iter_mut().rev() {
                    let start = s.source_block_start as usize;
                    let end = start + s.source_block_count as usize;
                    let (chunk, raw_len) = encode_stripe_source_dir_v2(
                        &self.source_blocks[start..end],
                        s.source_byte_start,
                        self.opts.zstd_level,
                    );
                    s.source_dir_offset = sdir_blob.len() as u64;
                    s.source_dir_comp_len = chunk.len() as u32;
                    s.source_dir_raw_len = raw_len;
                    sdir_blob.extend_from_slice(&chunk);
                }

                let odir_blob = if self.has_original {
                    let mut ob = Vec::new();
                    for s in self.stripes.iter_mut().rev() {
                        let start = s.original_block_start as usize;
                        let end = start + s.original_block_count as usize;
                        // `original_dir_v4` stores absolute offsets in `original_v4` (base = 0),
                        // matching `VixDocsV4::stripe_original_blocks` which decodes with base 0.
                        let (chunk, raw_len) = encode_stripe_source_dir_v2(
                            &self.original_blocks[start..end],
                            0,
                            self.opts.zstd_level,
                        );
                        s.original_dir_offset = ob.len() as u64;
                        s.original_dir_comp_len = chunk.len() as u32;
                        s.original_dir_raw_len = raw_len;
                        ob.extend_from_slice(&chunk);
                    }
                    Some(ob)
                } else {
                    None
                };

                let meta = MetaV4 {
                    meta_version: META_VERSION_V2,
                    row_count: self.total_rows,
                    page_rows: self.opts.page_rows as u32,
                    source_block_rows: self.opts.source_block_rows as u32,
                    zstd_level: self.opts.zstd_level,
                    columns_complete: self.opts.columns_complete,
                    has_original: self.has_original,
                    stripes: self.stripes,
                    zones: self.zones,
                    source_blocks: SourceBlocksStore::V2External,
                    original_blocks: SourceBlocksStore::Eager(Vec::new()),
                    columns: col_dir,
                    page_tables: PageTablesStore::V2External { inline_ts: None },
                };
                let meta_bytes = meta.encode_v2(inline_ts_pages)?;
                (
                    meta_bytes,
                    meta.zones,
                    meta.stripes.len(),
                    Some(pt_blob),
                    Some(sdir_blob),
                    odir_blob,
                )
            } else {
                let mut page_tables_blob = Vec::new();
                for c in &self.columns {
                    let offset = page_tables_blob.len() as u64;
                    encode_page_table(&c.pages, &mut page_tables_blob);
                    let len = (page_tables_blob.len() as u64 - offset) as u32;
                    col_dir.push(ColDirEntry {
                        name: intern_col_name(&c.name),
                        dtype: c.dtype,
                        non_null_count: c.non_null_count,
                        stats: ColDirEntry::box_stats(c.min.clone(), c.max.clone()),
                        page_table_offset: offset,
                        page_table_len: len,
                        page_table_raw_len: 0,
                        page_table_flags: 0,
                    });
                    cols_prop_entries.push((c.name.clone(), c.non_null_count));
                }
                let meta = MetaV4 {
                    meta_version: META_VERSION_V1,
                    row_count: self.total_rows,
                    page_rows: self.opts.page_rows as u32,
                    source_block_rows: self.opts.source_block_rows as u32,
                    zstd_level: self.opts.zstd_level,
                    columns_complete: self.opts.columns_complete,
                    has_original: self.has_original,
                    stripes: self.stripes,
                    zones: self.zones,
                    source_blocks: SourceBlocksStore::Eager(self.source_blocks),
                    original_blocks: SourceBlocksStore::Eager(self.original_blocks),
                    columns: col_dir,
                    page_tables: PageTablesStore::V1Raw(bytes::Bytes::from(page_tables_blob)),
                };
                let meta_bytes = meta.encode();
                (meta_bytes, meta.zones, meta.stripes.len(), None, None, None)
            };

        let zone_entries: Vec<ZoneEntry> = zones_out
            .iter()
            .map(|z| (u64::from(z.row_count), z.ts_min, z.ts_max))
            .collect();
        let zone_json = serde_json::to_string(&zone_entries)
            .map_err(|e| VixError::Writer(format!("v4 serialize zone_map: {e}")))?;
        let cols_json = serde_json::to_string(&cols_prop_entries)
            .map_err(|e| VixError::Writer(format!("v4 serialize columns: {e}")))?;

        let mut properties = vec![
            (PROP_VERSION.to_string(), VIX_DATA_FORMAT_V4.to_string()),
            (PROP_ROW_COUNT.to_string(), self.total_rows.to_string()),
            (
                PROP_ROW_GROUP_SIZE.to_string(),
                self.opts.page_rows.to_string(),
            ),
            (
                PROP_ROW_ORDER.to_string(),
                if self.opts.row_order_concat {
                    ROW_ORDER_CONCAT.to_string()
                } else {
                    ROW_ORDER_TS_DESC.to_string()
                },
            ),
            (PROP_ZONE_MAP.to_string(), zone_json),
            (PROP_COLUMNS.to_string(), cols_json),
            (
                PROP_COLUMNS_COMPLETE.to_string(),
                if self.opts.columns_complete {
                    "true"
                } else {
                    "false"
                }
                .to_string(),
            ),
        ];
        if self.opts.row_order_concat
            && let Some(regions) = self.opts.row_regions.as_ref()
            && !regions.is_empty()
            && regions.iter().sum::<u64>() == self.total_rows
        {
            let regions_json = serde_json::to_string(regions)
                .map_err(|e| VixError::Writer(format!("v4 serialize row_regions: {e}")))?;
            properties.push((PROP_ROW_REGIONS.to_string(), regions_json));
        }

        let cols_len = self.cols_sink.len();
        let source_len = self.source_sink.len();
        let original_len = self.original_sink.len();
        let meta_len = meta_bytes.len() as u64;

        let (output, footer_payload) = assemble_v4_puffin(
            self.opts.spool_dir.as_ref(),
            self.cols_sink,
            self.source_sink,
            self.has_original.then_some(self.original_sink),
            page_tables_v4,
            original_dir_v4,
            source_dir_v4,
            meta_bytes,
            properties,
        )?;

        Ok(VixV4Finished {
            output,
            footer_payload,
            row_count: self.total_rows,
            cols_bytes: cols_len,
            source_bytes: source_len,
            original_bytes: original_len,
            meta_bytes: meta_len,
            stripe_count,
        })
    }
}

fn encode_source_stream(
    rows: &StagedStrings,
    sink: &mut BlobSink,
    blocks_meta: &mut Vec<SourceBlockMeta>,
    stripe_id: u16,
    opts: &VixV4WriteOptions,
    threads: usize,
) -> Result<(u64, u64, u64, u32)> {
    let total_raw_bytes = rows.total_bytes();
    let block_rows = if opts.adaptive_source_block_rows && !rows.is_empty() {
        let avg_row = (total_raw_bytes / rows.len()).max(1);
        (TARGET_SOURCE_BLOCK_RAW_BYTES / avg_row)
            .clamp(opts.source_block_rows.max(1), MAX_ADAPTIVE_SOURCE_BLOCK_ROWS)
    } else {
        opts.source_block_rows.max(1)
    };
    let dict_bytes: Option<Vec<u8>> = if !opts.source_raw
        && opts.source_dict_bytes > 0
        && rows.len() >= 2_048
        && total_raw_bytes >= opts.source_dict_bytes.saturating_mul(8)
    {
        let step = (rows.len() / 400).max(1);
        let samples: Vec<&[u8]> = (0..rows.len())
            .step_by(step)
            .take(400)
            .map(|i| rows.get(i))
            .collect();
        let sample_bytes: usize = samples.iter().map(|s| s.len()).sum();
        if sample_bytes >= 32 * 1024 {
            zstd::dict::from_samples(&samples, opts.source_dict_bytes).ok()
        } else {
            None
        }
    } else {
        None
    };

    // Write stripe dict at start of stripe's source region.
    let (dict_offset, dict_len) = if let Some(ref d) = dict_bytes {
        let off = sink.len();
        sink.write_all(d)?;
        (off, d.len() as u32)
    } else {
        (0, 0)
    };

    let source_byte_start = sink.len();
    let n_blocks = rows.len().div_ceil(block_rows);
    let blocks_per_t = n_blocks.div_ceil(threads).max(1);
    let mut encoded_blocks: Vec<(Vec<u8>, u32, u16, u8)> = Vec::with_capacity(n_blocks);

    std::thread::scope(|s| -> Result<()> {
        let mut handles = Vec::new();
        for t in 0..threads {
            let b_start = t * blocks_per_t;
            if b_start >= n_blocks {
                break;
            }
            let b_end = (b_start + blocks_per_t).min(n_blocks);
            let dict_ref = dict_bytes.as_deref();
            let level = opts.zstd_level;
            let raw_mode = opts.source_raw;
            handles.push(s.spawn(move || -> Result<Vec<(Vec<u8>, u32, u16, u8)>> {
                let mut comp = if raw_mode {
                    None
                } else if let Some(d) = dict_ref {
                    Some(
                        Compressor::with_dictionary(level, d)
                            .map_err(|e| VixError::Writer(format!("v4 source dict comp: {e}")))?,
                    )
                } else {
                    Some(
                        Compressor::new(level)
                            .map_err(|e| VixError::Writer(format!("v4 source comp: {e}")))?,
                    )
                };
                let mut out = Vec::with_capacity(b_end - b_start);
                for b in b_start..b_end {
                    let r_start = b * block_rows;
                    let r_end = (r_start + block_rows).min(rows.len());
                    let r_cnt = (r_end - r_start) as u16;
                    let slice: Vec<&[u8]> = (r_start..r_end)
                        .map(|i| rows.get(i))
                        .collect();
                    let packed = pack_source_micro_block(&slice);
                    let raw_len = packed.len() as u32;
                    if raw_mode {
                        out.push((packed, raw_len, r_cnt, SOURCE_CODEC_RAW));
                    } else {
                        let (bytes, codec) = compress_source_micro_block(
                            &packed,
                            level,
                            comp.as_mut(),
                            dict_ref.is_some(),
                        )?;
                        out.push((bytes, raw_len, r_cnt, codec));
                    }
                }
                Ok(out)
            }));
        }
        for h in handles {
            let part = h
                .join()
                .map_err(|_| VixError::Writer("v4 source encode thread panicked".into()))??;
            encoded_blocks.extend(part);
        }
        Ok(())
    })?;

    for (bytes, raw_len, row_count, codec) in encoded_blocks {
        let byte_offset = sink.len();
        let comp_len = bytes.len() as u32;
        sink.write_all(&bytes)?;
        blocks_meta.push(SourceBlockMeta {
            byte_offset,
            comp_len,
            raw_len,
            stripe_id,
            row_count,
            codec,
        });
    }
    let source_byte_len = sink.len() - source_byte_start;
    Ok((source_byte_start, source_byte_len, dict_offset, dict_len))
}

fn assemble_v4_puffin(
    spool_dir: Option<&PathBuf>,
    cols: BlobSink,
    source: BlobSink,
    original: Option<BlobSink>,
    page_tables_v4: Option<Vec<u8>>,
    original_dir_v4: Option<Vec<u8>>,
    source_dir_v4: Option<Vec<u8>>,
    meta_bytes: Vec<u8>,
    properties: Vec<(String, String)>,
) -> Result<(VixOutput, Vec<u8>)> {
    fn write_all_blobs<W: Write>(
        w: W,
        cols: BlobSink,
        source: BlobSink,
        original: Option<BlobSink>,
        page_tables_v4: Option<Vec<u8>>,
        original_dir_v4: Option<Vec<u8>>,
        source_dir_v4: Option<Vec<u8>>,
        meta_bytes: Vec<u8>,
        properties: Vec<(String, String)>,
    ) -> Result<(u64, Vec<u8>)> {
        let mut pw = PuffinBytesWriter::new(w);
        for (k, v) in properties {
            pw.set_property(k, v);
        }
        add_sink_blob(&mut pw, cols, BLOB_TYPE_COLS_V4, BLOB_TAG_COLS_V4)?;
        add_sink_blob(&mut pw, source, BLOB_TYPE_SOURCE_V4, BLOB_TAG_SOURCE_V4)?;
        if let Some(orig) = original {
            add_sink_blob(&mut pw, orig, BLOB_TYPE_ORIGINAL_V4, BLOB_TAG_ORIGINAL_V4)?;
        }
        // `META_VERSION_V2` physical tail ordering:
        //   [page_tables_v4] [original_dir_v4?] [source_dir_v4 (reversed stripes)] [meta_v4] [Footer]
        // Placing `source_dir_v4` immediately before `meta_v4` keeps `SELECT *` strictly 0 extra
        // RTTs (lands in the initial 768 KiB tail read) even on 25,000-column wide schemas!
        if let Some(pt) = page_tables_v4 {
            pw.add_blob(
                &pt,
                BLOB_TYPE_PAGE_TABLES_V4,
                BLOB_TAG_PAGE_TABLES_V4.to_string(),
            )
            .map_err(|e| VixError::Writer(format!("v4 puffin page_tables_v4: {e:#}")))?;
        }
        if let Some(od) = original_dir_v4 {
            pw.add_blob(
                &od,
                BLOB_TYPE_ORIGINAL_DIR_V4,
                BLOB_TAG_ORIGINAL_DIR_V4.to_string(),
            )
            .map_err(|e| VixError::Writer(format!("v4 puffin original_dir_v4: {e:#}")))?;
        }
        if let Some(sd) = source_dir_v4 {
            pw.add_blob(
                &sd,
                BLOB_TYPE_SOURCE_DIR_V4,
                BLOB_TAG_SOURCE_DIR_V4.to_string(),
            )
            .map_err(|e| VixError::Writer(format!("v4 puffin source_dir_v4: {e:#}")))?;
        }
        // `meta_v4` is ALWAYS last — adjacent to the Puffin footer for 1-RTT fat-tail open!
        pw.add_blob(&meta_bytes, BLOB_TYPE_META_V4, BLOB_TAG_META_V4.to_string())
            .map_err(|e| VixError::Writer(format!("v4 puffin meta_v4: {e:#}")))?;
        pw.finish_with_payload()
            .map_err(|e| VixError::Writer(format!("v4 puffin finish: {e:#}")))
    }

    if let Some(dir) = spool_dir {
        std::fs::create_dir_all(dir)
            .map_err(|e| VixError::Writer(format!("v4 spool dir: {e}")))?;
        let mut out_file = tempfile::NamedTempFile::new_in(dir)
            .map_err(|e| VixError::Writer(format!("v4 output spool: {e}")))?;
        let mut buf_w = std::io::BufWriter::with_capacity(1024 * 1024, out_file.as_file_mut());
        let (len, payload) = write_all_blobs(
            &mut buf_w,
            cols,
            source,
            original,
            page_tables_v4,
            original_dir_v4,
            source_dir_v4,
            meta_bytes,
            properties,
        )?;
        buf_w
            .flush()
            .map_err(|e| VixError::Writer(format!("v4 flush output spool: {e}")))?;
        drop(buf_w);
        Ok((VixOutput::Spooled { file: out_file, len }, payload))
    } else {
        let extra_len = page_tables_v4.as_ref().map_or(0, Vec::len)
            + original_dir_v4.as_ref().map_or(0, Vec::len)
            + source_dir_v4.as_ref().map_or(0, Vec::len);
        let mut buf = Vec::with_capacity(
            (cols.len() + source.len() + meta_bytes.len() as u64 + extra_len as u64 + 4096)
                as usize,
        );
        let (_, payload) = write_all_blobs(
            &mut buf,
            cols,
            source,
            original,
            page_tables_v4,
            original_dir_v4,
            source_dir_v4,
            meta_bytes,
            properties,
        )?;
        Ok((VixOutput::Bytes(buf), payload))
    }
}

fn add_sink_blob<W: Write>(
    pw: &mut PuffinBytesWriter<W>,
    sink: BlobSink,
    blob_type: &str,
    blob_tag: &str,
) -> Result<()> {
    match sink {
        BlobSink::Mem(bytes) => pw
            .add_blob(&bytes, blob_type, blob_tag.to_string())
            .map_err(|e| VixError::Writer(format!("v4 puffin add {blob_tag}: {e:#}"))),
        BlobSink::File(mut f, len) => {
            f.as_file_mut()
                .seek(SeekFrom::Start(0))
                .map_err(|e| VixError::Writer(format!("v4 seek {blob_tag}: {e}")))?;
            pw.add_blob_from(
                std::io::BufReader::with_capacity(1024 * 1024, f.into_file()),
                len,
                blob_type,
                blob_tag.to_string(),
            )
            .map_err(|e| VixError::Writer(format!("v4 stream {blob_tag}: {e:#}")))
        }
    }
}

// ─── Zero-Decode Passthrough Compaction Merger ──────────────────────────────

/// Concatenate multiple `.vix` Format Version 4 data files into ONE merged v4
/// file with **zero decompression and zero recompression**:
/// - `cols_v4` bytes are copied verbatim per input; columns missing in an input
///   receive zero-byte `PageCodec::AllNull` entries in `meta_v4` (dynamic wide
///   schema union!).
/// - `source_v4` bytes (including each stripe's 64 KiB trained Zstd dictionary
///   and 64-row micro-blocks) are copied verbatim with shifted offsets & stripe IDs!
///
/// Requires all inputs to share `page_rows`, `source_block_rows`, and compatible
/// column types for shared column names (if a column widened type, caller should
/// decode-reencode that column).
pub fn merge_v4_passthrough(
    inputs: &[super::reader::VixDocsV4],
    spool_dir: Option<PathBuf>,
) -> Result<VixV4Finished> {
    let meta_version = inputs
        .iter()
        .map(|i| i.meta().meta_version)
        .max()
        .unwrap_or(META_VERSION_V2);
    merge_v4_passthrough_with_meta_version(inputs, spool_dir, meta_version)
}

/// Concatenate multiple `.vix` Format Version 4 data files (any mix of `META_VERSION_V1`
/// and `META_VERSION_V2` inputs) into ONE merged v4 file emitting `target_meta_version`.
///
/// - `cols_v4` and `source_v4` are copied verbatim with zero decompression / recompression.
/// - When both an input stripe and `target_meta_version` are v2, even the stripe's compressed
///   `source_dir_v4` chunk is copied verbatim with zero decompression / recompression!
pub fn merge_v4_passthrough_with_meta_version(
    inputs: &[super::reader::VixDocsV4],
    spool_dir: Option<PathBuf>,
    target_meta_version: u16,
) -> Result<VixV4Finished> {
    if inputs.is_empty() {
        return Err(VixError::Writer("v4 passthrough merge: empty inputs".into()));
    }
    let page_rows = inputs[0].meta().page_rows;
    let source_block_rows = inputs[0].meta().source_block_rows;
    let zstd_level = inputs[0].meta().zstd_level;
    let has_original = inputs.iter().any(|i| i.meta().has_original);
    let use_v2 = target_meta_version >= META_VERSION_V2;

    // 1. Build union column map (name -> ColDType), checking type compatibility.
    let mut union_cols: BTreeMap<String, ColDType> = BTreeMap::new();
    for inp in inputs {
        if inp.meta().page_rows != page_rows {
            return Err(VixError::Writer(
                "v4 passthrough merge: mismatched page_rows".into(),
            ));
        }
        for c in &inp.meta().columns {
            if let Some(&existing) = union_cols.get(c.name.as_ref()) {
                if existing != c.dtype {
                    return Err(VixError::Writer(format!(
                        "v4 passthrough merge: column {:?} dtype flip {existing:?} vs {:?}",
                        c.name, c.dtype
                    )));
                }
            } else {
                union_cols.insert(c.name.to_string(), c.dtype);
            }
        }
    }

    let mut cols_sink = BlobSink::new(spool_dir.as_ref())?;
    let mut source_sink = BlobSink::new(spool_dir.as_ref())?;
    let mut original_sink = BlobSink::new(spool_dir.as_ref())?;

    let mut out_stripes = Vec::new();
    let mut out_zones = Vec::new();
    let mut out_source_blocks = Vec::new();
    let mut out_original_blocks = Vec::new();
    let mut out_stripe_source_dir_chunks: Vec<(Vec<u8>, u32)> = Vec::new();
    let mut out_stripe_orig_dir_chunks: Vec<(Vec<u8>, u32)> = Vec::new();
    // Collect proven piecewise `_timestamp DESC` region lengths across inputs (if EVERY
    // non-empty input has a proven decomposition, the merged concat file preserves it!).
    let mut out_row_regions: Option<Vec<u64>> = Some(Vec::new());
    let mut total_rows = 0u64;
    let mut running_source_blocks = 0u32;
    let mut running_orig_blocks = 0u32;

    // Per-union-column accumulated pages & stats.
    struct MergedCol {
        dtype: ColDType,
        non_null_count: u64,
        min: Option<StatScalar>,
        max: Option<StatScalar>,
        pages: Vec<PageMeta>,
    }
    let mut merged_cols: BTreeMap<String, MergedCol> = union_cols
        .into_iter()
        .map(|(name, dtype)| {
            (
                name,
                MergedCol {
                    dtype,
                    non_null_count: 0,
                    min: None,
                    max: None,
                    pages: Vec::new(),
                },
            )
        })
        .collect();

    for inp in inputs {
        let meta = inp.meta();
        if meta.row_count > 0 {
            if let Some(regions) = out_row_regions.as_mut() {
                if inp.row_order().is_ts_desc() {
                    regions.push(meta.row_count);
                } else if let Some(inp_regions) = inp.row_regions() {
                    regions.extend_from_slice(inp_regions);
                } else {
                    out_row_regions = None;
                }
            }
        }
        let cols_base = cols_sink.len();
        let source_base = source_sink.len();
        let orig_base = original_sink.len();
        let stripe_id_base = u16::try_from(out_stripes.len())
            .map_err(|_| VixError::Writer("v4 merge stripe count exceeds u16::MAX".into()))?;
        let page_base = out_zones.len() as u32;

        // Verbatim byte copy of raw blobs (zero decode / zero recompress!).
        let raw_cols = inp.raw_cols_bytes()?;
        cols_sink.write_all(&raw_cols)?;
        let raw_source = inp.raw_source_bytes()?;
        source_sink.write_all(&raw_source)?;
        if has_original {
            if meta.has_original {
                let raw_orig = inp.raw_original_bytes()?;
                original_sink.write_all(&raw_orig)?;
            }
        }

        // Shift stripe metadata.
        for (s_idx, s) in meta.stripes.iter().enumerate() {
            let (sb_start, sb_cnt) = if use_v2 {
                if meta.is_v2() && s.source_dir_comp_len > 0 {
                    // Zero-decode passthrough of the compressed stripe directory chunk!
                    let raw_chunk = inp.raw_source_dir_chunk(s_idx)?;
                    out_stripe_source_dir_chunks.push((raw_chunk.to_vec(), s.source_dir_raw_len));
                    let start = running_source_blocks;
                    running_source_blocks += s.source_block_count;
                    (start, s.source_block_count)
                } else {
                    let stripe_blocks = inp.stripe_source_blocks(s_idx)?;
                    let (chunk, raw_len) =
                        encode_stripe_source_dir_v2(&stripe_blocks, s.source_byte_start, zstd_level);
                    let cnt = stripe_blocks.len() as u32;
                    out_stripe_source_dir_chunks.push((chunk, raw_len));
                    let start = running_source_blocks;
                    running_source_blocks += cnt;
                    (start, cnt)
                }
            } else {
                (0, 0)
            };

            let (ob_start, ob_cnt) = if use_v2 && has_original {
                let orig_blocks: Vec<SourceBlockMeta> = if meta.has_original {
                    inp.stripe_original_blocks(s_idx)?
                        .into_iter()
                        .map(|mut ob| {
                            ob.byte_offset += orig_base;
                            ob.stripe_id = ob.stripe_id.saturating_add(stripe_id_base);
                            ob
                        })
                        .collect()
                } else {
                    let stripe_blocks = inp.stripe_source_blocks(s_idx)?;
                    stripe_blocks
                        .into_iter()
                        .map(|sb| SourceBlockMeta {
                            byte_offset: 0,
                            comp_len: 0,
                            raw_len: 0,
                            stripe_id: sb.stripe_id + stripe_id_base,
                            row_count: sb.row_count,
                            codec: SOURCE_CODEC_RAW,
                        })
                        .collect()
                };
                let (chunk, raw_len) = encode_stripe_source_dir_v2(&orig_blocks, 0, zstd_level);
                let cnt = orig_blocks.len() as u32;
                out_stripe_orig_dir_chunks.push((chunk, raw_len));
                let start = running_orig_blocks;
                running_orig_blocks += cnt;
                (start, cnt)
            } else {
                (0, 0)
            };

            out_stripes.push(StripeMeta {
                row_start: s.row_start + total_rows,
                row_count: s.row_count,
                page_start: s.page_start + page_base,
                page_count: s.page_count,
                cols_byte_start: s.cols_byte_start + cols_base,
                cols_byte_len: s.cols_byte_len,
                source_byte_start: s.source_byte_start + source_base,
                source_byte_len: s.source_byte_len,
                source_dict_offset: if s.source_dict_len > 0 {
                    s.source_dict_offset + source_base
                } else {
                    0
                },
                source_dict_len: s.source_dict_len,
                original_dict_offset: if s.original_dict_len > 0 {
                    s.original_dict_offset + orig_base
                } else {
                    0
                },
                original_dict_len: s.original_dict_len,
                source_dir_offset: 0,
                source_dir_comp_len: 0,
                source_dir_raw_len: 0,
                source_block_start: sb_start,
                source_block_count: sb_cnt,
                original_dir_offset: 0,
                original_dir_comp_len: 0,
                original_dir_raw_len: 0,
                original_block_start: ob_start,
                original_block_count: ob_cnt,
            });
        }

        out_zones.extend_from_slice(&meta.zones);

        if !use_v2 {
            for sb in inp.all_source_blocks()? {
                out_source_blocks.push(SourceBlockMeta {
                    byte_offset: sb.byte_offset + source_base,
                    comp_len: sb.comp_len,
                    raw_len: sb.raw_len,
                    stripe_id: sb.stripe_id + stripe_id_base,
                    row_count: sb.row_count,
                    codec: sb.codec,
                });
            }
            if has_original {
                if meta.has_original {
                    for ob in inp.all_original_blocks()? {
                        out_original_blocks.push(SourceBlockMeta {
                            byte_offset: ob.byte_offset + orig_base,
                            comp_len: ob.comp_len,
                            raw_len: ob.raw_len,
                            stripe_id: ob.stripe_id + stripe_id_base,
                            row_count: ob.row_count,
                            codec: ob.codec,
                        });
                    }
                } else {
                    for sb in inp.all_source_blocks()? {
                        out_original_blocks.push(SourceBlockMeta {
                            byte_offset: 0,
                            comp_len: 0,
                            raw_len: 0,
                            stripe_id: sb.stripe_id + stripe_id_base,
                            row_count: sb.row_count,
                            codec: SOURCE_CODEC_RAW,
                        });
                    }
                }
            }
        }

        // Append column page tables (shifting byte offsets) or zero-byte AllNull pages for absent cols.
        let inp_pages = meta.zones.len();
        for (name, mc) in &mut merged_cols {
            if let Some((col_idx, col_entry)) = meta.find_column(name) {
                let pt = inp.decode_column_page_table(col_idx)?;
                mc.non_null_count += col_entry.non_null_count;
                mc.min = StatScalar::merge_min(mc.min.take(), col_entry.min().cloned());
                mc.max = StatScalar::merge_max(mc.max.take(), col_entry.max().cloned());
                for pm_ref in pt.iter() {
                    let mut pm = pm_ref.clone();
                    if pm.comp_len > 0 {
                        pm.byte_offset += cols_base;
                    }
                    mc.pages.push(pm);
                }
            } else {
                for _ in 0..inp_pages {
                    mc.pages.push(PageMeta {
                        byte_offset: 0,
                        comp_len: 0,
                        raw_len: 0,
                        codec: PageCodec::AllNull as u8,
                        non_null_count: 0,
                        min: None,
                        max: None,
                    });
                }
            }
        }

        total_rows += meta.row_count;
    }

    let columns_complete = inputs.iter().all(|i| i.meta().columns_complete);
    let single_ts_desc = inputs.len() == 1 && inputs[0].row_order().is_ts_desc();
    let mut col_dir = Vec::with_capacity(merged_cols.len());
    let mut cols_prop_entries = Vec::with_capacity(merged_cols.len());
    let (meta_bytes, zones_out, stripe_count, page_tables_v4, source_dir_v4, original_dir_v4) =
        if use_v2 {
            let mut pt_blob = Vec::new();
            let mut inline_ts_pages: Option<Vec<PageMeta>> = None;
            for (name, mc) in merged_cols {
                let offset = pt_blob.len() as u64;
                let (encoded, raw_len, flags) = encode_sparse_page_table_v2(&mc.pages, zstd_level);
                let comp_len = u32::try_from(encoded.len())
                    .map_err(|_| VixError::Writer("v4 merge v2 page table exceeds u32".into()))?;
                pt_blob.extend_from_slice(&encoded);
                if name == TIMESTAMP_COL_NAME {
                    inline_ts_pages = Some(mc.pages);
                }
                col_dir.push(ColDirEntry {
                    name: intern_col_name(&name),
                    dtype: mc.dtype,
                    non_null_count: mc.non_null_count,
                    stats: ColDirEntry::box_stats(mc.min, mc.max),
                    page_table_offset: offset,
                    page_table_len: comp_len,
                    page_table_raw_len: raw_len,
                    page_table_flags: flags,
                });
                cols_prop_entries.push((name, mc.non_null_count));
            }

            // Emit stripe `source_dir_v4` chunks in REVERSE stripe order (`N-1 ..= 0`).
            let mut sdir_blob = Vec::new();
            for (s, (chunk, raw_len)) in out_stripes
                .iter_mut()
                .zip(out_stripe_source_dir_chunks.into_iter())
                .rev()
            {
                s.source_dir_offset = sdir_blob.len() as u64;
                s.source_dir_comp_len = chunk.len() as u32;
                s.source_dir_raw_len = raw_len;
                sdir_blob.extend_from_slice(&chunk);
            }

            let odir_blob = if has_original {
                let mut ob = Vec::new();
                for (s, (chunk, raw_len)) in out_stripes
                    .iter_mut()
                    .zip(out_stripe_orig_dir_chunks.into_iter())
                    .rev()
                {
                    s.original_dir_offset = ob.len() as u64;
                    s.original_dir_comp_len = chunk.len() as u32;
                    s.original_dir_raw_len = raw_len;
                    ob.extend_from_slice(&chunk);
                }
                Some(ob)
            } else {
                None
            };

            let meta = MetaV4 {
                meta_version: META_VERSION_V2,
                row_count: total_rows,
                page_rows,
                source_block_rows,
                zstd_level,
                columns_complete,
                has_original,
                stripes: out_stripes,
                zones: out_zones,
                source_blocks: SourceBlocksStore::V2External,
                original_blocks: SourceBlocksStore::Eager(Vec::new()),
                columns: col_dir,
                page_tables: PageTablesStore::V2External { inline_ts: None },
            };
            let meta_bytes = meta.encode_v2(inline_ts_pages.as_deref())?;
            (
                meta_bytes,
                meta.zones,
                meta.stripes.len(),
                Some(pt_blob),
                Some(sdir_blob),
                odir_blob,
            )
        } else {
            let mut page_tables_blob = Vec::new();
            for (name, mc) in merged_cols {
                let offset = page_tables_blob.len() as u64;
                encode_page_table(&mc.pages, &mut page_tables_blob);
                let len = (page_tables_blob.len() as u64 - offset) as u32;
                col_dir.push(ColDirEntry {
                    name: intern_col_name(&name),
                    dtype: mc.dtype,
                    non_null_count: mc.non_null_count,
                    stats: ColDirEntry::box_stats(mc.min, mc.max),
                    page_table_offset: offset,
                    page_table_len: len,
                    page_table_raw_len: 0,
                    page_table_flags: 0,
                });
                cols_prop_entries.push((name, mc.non_null_count));
            }
            let meta = MetaV4 {
                meta_version: META_VERSION_V1,
                row_count: total_rows,
                page_rows,
                source_block_rows,
                zstd_level,
                columns_complete,
                has_original,
                stripes: out_stripes,
                zones: out_zones,
                source_blocks: SourceBlocksStore::Eager(out_source_blocks),
                original_blocks: SourceBlocksStore::Eager(out_original_blocks),
                columns: col_dir,
                page_tables: PageTablesStore::V1Raw(bytes::Bytes::from(page_tables_blob)),
            };
            let meta_bytes = meta.encode();
            (meta_bytes, meta.zones, meta.stripes.len(), None, None, None)
        };

    let zone_entries: Vec<ZoneEntry> = zones_out
        .iter()
        .map(|z| (u64::from(z.row_count), z.ts_min, z.ts_max))
        .collect();
    let zone_json = serde_json::to_string(&zone_entries)
        .map_err(|e| VixError::Writer(format!("v4 merge zone_map: {e}")))?;
    let cols_json = serde_json::to_string(&cols_prop_entries)
        .map_err(|e| VixError::Writer(format!("v4 merge columns: {e}")))?;

    let mut properties = vec![
        (PROP_VERSION.to_string(), VIX_DATA_FORMAT_V4.to_string()),
        (PROP_ROW_COUNT.to_string(), total_rows.to_string()),
        (PROP_ROW_GROUP_SIZE.to_string(), page_rows.to_string()),
        (
            PROP_ROW_ORDER.to_string(),
            if single_ts_desc {
                ROW_ORDER_TS_DESC
            } else {
                ROW_ORDER_CONCAT
            }
            .to_string(),
        ),
        (PROP_ZONE_MAP.to_string(), zone_json),
        (PROP_COLUMNS.to_string(), cols_json),
        (
            PROP_COLUMNS_COMPLETE.to_string(),
            if columns_complete { "true" } else { "false" }.to_string(),
        ),
    ];
    if !single_ts_desc
        && let Some(regions) = out_row_regions
        && !regions.is_empty()
    {
        let regions_json = serde_json::to_string(&regions)
            .map_err(|e| VixError::Writer(format!("v4 merge row_regions: {e}")))?;
        properties.push((PROP_ROW_REGIONS.to_string(), regions_json));
    }

    let cols_len = cols_sink.len();
    let source_len = source_sink.len();
    let original_len = original_sink.len();
    let meta_len = meta_bytes.len() as u64;

    let (output, footer_payload) = assemble_v4_puffin(
        spool_dir.as_ref(),
        cols_sink,
        source_sink,
        has_original.then_some(original_sink),
        page_tables_v4,
        original_dir_v4,
        source_dir_v4,
        meta_bytes,
        properties,
    )?;

    Ok(VixV4Finished {
        output,
        footer_payload,
        row_count: total_rows,
        cols_bytes: cols_len,
        source_bytes: source_len,
        original_bytes: original_len,
        meta_bytes: meta_len,
        stripe_count,
    })
}

/// Helper to make `VixV4Writer` usable directly with `VixRangeSource` inputs or
/// simple tests without leaking `MAGIC` imports.
#[allow(dead_code)]
fn _keep_imports(_: Arc<dyn VixRangeSource>) {
    let _ = (MAGIC, MAGIC_SIZE, DataType::Null, new_null_array, StringArray::from(Vec::<&str>::new()), StringViewArray::from(Vec::<&str>::new()));
}
