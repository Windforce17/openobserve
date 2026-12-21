// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! High-bandwidth parallel reader & scanner for `.vix` Format Version 4.
//!
//! Key performance properties:
//! - **1-RTT Fat-Tail Open**: fetches Puffin footer + `meta_v4` together in ONE
//!   tail range read (`DEFAULT_V4_TAIL_BYTES = 2 MiB`); parses `PageTable`s lazily
//!   only for queried columns (`O(projected cols)`, never `O(schema width)`).
//! - **Page-Level Pruning (8,192-row grid)**: every analytical column carries
//!   per-8,192-row-page `non_null_count`, `min`, `max`; timestamp & column bounds
//!   prune irrelevant pages before ANY data IO.
//! - **Whole-Page SIMD Substring Pre-Filter**: evaluates `str_match` / `LIKE`
//!   directly on `Zstd1Utf8` / `DictUtf8` pages using `memchr::memmem` BEFORE
//!   constructing Arrow arrays or touching other columns.
//! - **Universal Late Materialization**: evaluates predicates on predicate columns
//!   first, then fetches only surviving rows' non-predicate columns & 64-row
//!   `source_v4` micro-blocks in ONE parallel `fetch_many` wave!
//! - **Native Stripe / Page-Range Partitioning**: splits a single file across all
//!   local CPU cores AND across distributed queriers via `(file_id, stripe_id)`.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Range,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{
        Array, ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
        RecordBatchOptions, StringArray, StringBuilder, StringViewArray, StringViewBuilder,
        UInt32Array, UInt64Array, make_view, new_empty_array, new_null_array,
    },
    buffer::{Buffer, OffsetBuffer, ScalarBuffer},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex, RwLock};
use puffin::{
    FOOTER_PAYLOAD_SIZE_SIZE, FOOTER_SIZE, MAGIC, MAGIC_SIZE,
    reader::parse_puffin_footer_from_bytes,
};
use zstd::bulk::Decompressor;

use super::{
    BLOB_TAG_COLS_V4, BLOB_TAG_META_V4, BLOB_TAG_ORIGINAL_DIR_V4, BLOB_TAG_ORIGINAL_V4,
    BLOB_TAG_PAGE_TABLES_V4, BLOB_TAG_SOURCE_DIR_V4, BLOB_TAG_SOURCE_V4, BLOB_TYPE_COLS_V4,
    BLOB_TYPE_META_V4, BLOB_TYPE_ORIGINAL_DIR_V4, BLOB_TYPE_ORIGINAL_V4, BLOB_TYPE_PAGE_TABLES_V4,
    BLOB_TYPE_SOURCE_DIR_V4, BLOB_TYPE_SOURCE_V4, DEFAULT_SOURCE_SPARSE_GAP_BYTES,
    DEFAULT_V4_TAIL_BYTES, VIX_DATA_FORMAT_V4,
    codec::{
        PageCodec, SOURCE_CODEC_ZSTD1_DICT, StringPageMatch, append_source_micro_block_all,
        decode_column_page, decode_column_page_with_options, decode_dict_utf8_view,
        decode_source_micro_block_rows, decode_utf8_constant_scalar, match_utf8_page_regex,
        match_utf8_page_simd_masked,
    },
    meta::{
        ColDType, MetaV4, PageMeta, SourceBlockMeta, StatScalar, StripeMeta,
        decode_sparse_page_table_v2, decode_stripe_source_dir_v2,
    },
};
use crate::{
    container::{PROP_ROW_ORDER, PROP_ROW_REGIONS, PROP_VERSION, RowOrder},
    docs::{BoundValue, ColumnBound, NumScalar, cmp_i128_vs_f64, cmp_num_vs_bound},
    error::{Result, VixError},
    source::{
        VixRangeSource, block_fetch, block_fetch_many_sparse, check_read_cancelled,
        current_read_operation, with_read_operation,
    },
    writer::{ID_COL_NAME, ORIGINAL_DATA_COL_NAME, SOURCE_COL_NAME, TIMESTAMP_COL_NAME},
};

/// Process-wide count of concurrently active `VixDocsV4` scan operations so auto
/// `decode_threads` converges to `1` during multi-file DataFusion scans (preventing
/// 16×16=256 OS thread oversubscription) while using full multi-core parallelism on
/// single/few-file scans.
pub(super) static ACTIVE_V4_SCANS: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn active_v4_scans_for_test() -> usize {
    ACTIVE_V4_SCANS.load(Ordering::Acquire)
}

pub(super) struct ActiveScanGuard;

impl ActiveScanGuard {
    #[inline]
    pub(super) fn enter() -> Self {
        ACTIVE_V4_SCANS.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for ActiveScanGuard {
    #[inline]
    fn drop(&mut self) {
        ACTIVE_V4_SCANS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Persistent bounded background thread pool for cross-wave S3/block-cache IO prefetching
/// (zero `pthread_create` overhead per wave; propagates `current_read_operation()`).
struct V4PrefetchPool {
    queue: Arc<(Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>, Condvar)>,
    has_workers: bool,
}

impl V4PrefetchPool {
    fn global() -> &'static Self {
        static POOL: OnceLock<V4PrefetchPool> = OnceLock::new();
        POOL.get_or_init(|| {
            let n_workers = std::thread::available_parallelism()
                .map_or(4, usize::from)
                .clamp(4, 32);
            let queue: Arc<(Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>, Condvar)> =
                Arc::new((Mutex::new(VecDeque::new()), Condvar::new()));
            let mut spawned = 0usize;
            for idx in 0..n_workers {
                let q = Arc::clone(&queue);
                if std::thread::Builder::new()
                    .name(format!("v4-prefetch-{idx}"))
                    .spawn(move || loop {
                        let job = {
                            let mut guard = q.0.lock();
                            while guard.is_empty() {
                                q.1.wait(&mut guard);
                            }
                            guard.pop_front()
                        };
                        if let Some(f) = job {
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
                        }
                    })
                    .is_ok()
                {
                    spawned += 1;
                }
            }
            Self {
                queue,
                has_workers: spawned > 0,
            }
        })
    }

    fn submit<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> PrefetchHandle<T> {
        if !self.has_workers {
            return PrefetchHandle::Ready(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                work,
            )));
        }
        let op = current_read_operation();
        let state: Arc<(Mutex<Option<std::thread::Result<T>>>, Condvar)> =
            Arc::new((Mutex::new(None), Condvar::new()));
        let st_clone = Arc::clone(&state);
        let job: Box<dyn FnOnce() + Send + 'static> = Box::new(move || {
            // Always capture panics BEFORE writing to `state` so waiters can NEVER deadlock.
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match op {
                Some(op) => with_read_operation(op, work),
                None => work(),
            }));
            let mut guard = st_clone.0.lock();
            *guard = Some(res);
            st_clone.1.notify_one();
        });
        {
            let mut guard = self.queue.0.lock();
            guard.push_back(job);
            self.queue.1.notify_one();
        }
        PrefetchHandle::Pending(state)
    }
}

enum PrefetchHandle<T> {
    Ready(std::thread::Result<T>),
    Pending(Arc<(Mutex<Option<std::thread::Result<T>>>, Condvar)>),
}

impl<T> PrefetchHandle<T> {
    fn wait(self) -> T {
        let res = match self {
            Self::Ready(r) => r,
            Self::Pending(state) => {
                let mut guard = state.0.lock();
                while guard.is_none() {
                    state.1.wait(&mut guard);
                }
                guard.take().unwrap()
            }
        };
        match res {
            Ok(v) => v,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }
}

/// String filter matcher pushed down into `VixDocsV4` page-level pre-filtering
/// (evaluated directly on encoded `cols_v4` pages before touching `_source`).
#[derive(Debug, Clone)]
pub enum VixV4StrMatch {
    Substring {
        needle: String,
        case_insensitive: bool,
    },
    Regex {
        pattern: String,
        regex: Arc<regex::Regex>,
        negated: bool,
    },
}

/// String predicate pushed down into `VixDocsV4` whole-page SIMD / regex pre-filter.
#[derive(Debug, Clone)]
pub struct VixV4StrPredicate {
    pub column: String,
    pub matcher: VixV4StrMatch,
}

impl VixV4StrPredicate {
    pub fn substring(
        column: impl Into<String>,
        needle: impl Into<String>,
        case_insensitive: bool,
    ) -> Self {
        Self {
            column: column.into(),
            matcher: VixV4StrMatch::Substring {
                needle: needle.into(),
                case_insensitive,
            },
        }
    }

    pub fn regex(
        column: impl Into<String>,
        pattern: impl Into<String>,
        regex: Arc<regex::Regex>,
        negated: bool,
    ) -> Self {
        Self {
            column: column.into(),
            matcher: VixV4StrMatch::Regex {
                pattern: pattern.into(),
                regex,
                negated,
            },
        }
    }

    pub fn is_same_predicate(&self, other: &Self) -> bool {
        if self.column != other.column {
            return false;
        }
        match (&self.matcher, &other.matcher) {
            (
                VixV4StrMatch::Substring {
                    needle: a,
                    case_insensitive: ci_a,
                },
                VixV4StrMatch::Substring {
                    needle: b,
                    case_insensitive: ci_b,
                },
            ) => a == b && ci_a == ci_b,
            (
                VixV4StrMatch::Regex {
                    pattern: a,
                    negated: na,
                    ..
                },
                VixV4StrMatch::Regex {
                    pattern: b,
                    negated: nb,
                    ..
                },
            ) => a == b && na == nb,
            _ => false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn match_page(
        &self,
        bytes: &[u8],
        raw_len: u32,
        codec: PageCodec,
        row_count: usize,
        active_mask: Option<&[bool]>,
        decompressor: &mut Decompressor<'_>,
        scratch: &mut Vec<u8>,
    ) -> Result<StringPageMatch> {
        match &self.matcher {
            VixV4StrMatch::Substring {
                needle,
                case_insensitive,
            } => match_utf8_page_simd_masked(
                bytes,
                raw_len,
                codec,
                row_count,
                needle.as_bytes(),
                *case_insensitive,
                active_mask,
                decompressor,
                scratch,
            ),
            VixV4StrMatch::Regex { regex, negated, .. } => match_utf8_page_regex(
                bytes,
                raw_len,
                codec,
                row_count,
                regex,
                *negated,
                active_mask,
                decompressor,
                scratch,
            ),
        }
    }
}

/// Execution knobs for one `VixDocsV4` scan.
#[derive(Debug, Clone)]
pub struct VixV4ScanOptions {
    /// Parallel worker threads for page/micro-block decompression & SIMD filtering (`0` = auto).
    pub decode_threads: usize,
    /// Coalescing gap for sparse range fetches (default 64 KiB: column pages within a stripe
    /// are already stored contiguously with 0 gap, so a tight gap avoids gluing unrelated
    /// skipped columns into 1.5x–4x IO amplification on wide schemas).
    pub coalesce_gap_bytes: u64,
    /// Optional row limit for early termination (streaming page-by-page stop!).
    pub limit: Option<usize>,
    /// Optional cap on pages decoded per wave (`0` = auto; set `1` for bounded-memory k-way cursors).
    pub max_wave_pages: usize,
    /// Optional starting wave size (`> 0`) for exponential ramp `start -> 2x -> ... -> max_wave_pages`.
    /// Gives 1-page TTFR for early-stop `ORDER BY _timestamp DESC LIMIT N` scans on Concat files
    /// while ramping to full multi-page coalesced waves when deep scanning behind an upper filter.
    pub progressive_wave_start: usize,
    /// IO batch size in pages per coalesced wave (`0` = auto adaptive whole-stripe / multi-stripe
    /// sizing up to ~6–8 MiB projected bytes per wave, completely decoupled from `decode_threads`).
    pub io_wave_pages: usize,
    /// Emit UTF-8 columns (`Utf8`, `_source`, `_original`) as `DataType::Utf8View` (`true`,
    /// default) or directly as `DataType::Utf8` (`false`, eliminating DataFusion `CastExpr`
    /// copies when `projected_schema` expects `Utf8`).
    pub utf8_as_view: bool,
}

impl Default for VixV4ScanOptions {
    fn default() -> Self {
        Self {
            decode_threads: 0,
            coalesce_gap_bytes: 64 * 1024,
            limit: None,
            max_wave_pages: 0,
            progressive_wave_start: 0,
            io_wave_pages: 0,
            utf8_as_view: true,
        }
    }
}

impl VixV4ScanOptions {
    /// Scan options initialized with the process-wide configured coalescing gap
    /// (`ZO_V4_COALESCE_GAP_BYTES`), while keeping [`Default::default`] stable at 64 KiB.
    pub fn configured() -> Self {
        Self {
            coalesce_gap_bytes: super::v4_coalesce_gap_bytes(),
            ..Self::default()
        }
    }
}

/// Caller-supplied page-level row filter evaluated inside each scan wave BEFORE
/// fetching non-filter projected columns and `_source` micro-blocks.
///
/// The reader fetches and decodes only `columns` (reusing any array that is also
/// projected into the output batch), builds a narrow `RecordBatch` containing the
/// page's currently surviving rows in the exact order of `columns`, and keeps only
/// the row positions (`0..batch.num_rows()`) returned by `eval`.
/// Outcome of evaluating a [`VixV4PageFilter`] on one page batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VixV4PageFilterDecision {
    /// Keep only these `0..batch.num_rows()` positions on this page.
    Keep(Vec<u32>),
    /// Disable the page filter for this page and all remaining pages/waves in the scan
    /// (fail open: keep all currently surviving rows for an authoritative downstream filter).
    Disable,
}

pub struct VixV4PageFilter<'a> {
    pub columns: Vec<String>,
    pub eval: &'a mut dyn FnMut(&RecordBatch) -> Result<VixV4PageFilterDecision>,
}

/// Compressed `_source` micro-blocks fetched in ONE coalesced IO batch for a wave,
/// decoded lazily per page (or in small bounded parallel chunks) so uncompressed
/// `_source` arrays (~14.5 MiB/page) never pile up across all pages of a wave.
enum WaveSourceBytes {
    /// Full-page `_source` micro-blocks fetched for `!has_sel`.
    Full {
        fetched: Vec<Bytes>,
        range_blocks: Vec<SourceBlockMeta>,
        /// `(expected_rows, range_span_in_fetched, in_first_block_row_offset)` per wave page.
        page_blk_spans: Vec<(usize, Range<usize>, usize)>,
    },
    /// Deduplicated sparse micro-blocks fetched in ONE coalesced batch for `has_sel`
    /// when a wave has `> 8,192` selected rows across multiple pages.
    SelectedStreaming {
        blocks: Vec<(SourceBlockMeta, Bytes)>,
        /// Per wave page `wi`: `(block_slot, in_block_row_offset)` in page row order.
        page_reqs: Vec<Vec<(usize, usize)>>,
    },
    /// Pre-decoded arrays for small `has_sel` waves (`<= 8,192` total rows).
    Eager(Vec<ArrayRef>),
}

#[derive(Clone)]
pub(super) enum V4Storage {
    Mem(Bytes),
    Ranged {
        source: Arc<dyn VixRangeSource>,
        tail_start: u64,
        tail_bytes: Bytes,
    },
}

impl V4Storage {
    fn is_ranged(&self) -> bool {
        matches!(self, Self::Ranged { .. })
    }

    pub(super) fn fetch_range(&self, range: Range<u64>) -> Result<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        match self {
            Self::Mem(data) => {
                let s = range.start as usize;
                let e = range.end as usize;
                if e > data.len() {
                    return Err(VixError::Malformed(format!(
                        "v4 mem range {range:?} exceeds {}",
                        data.len()
                    )));
                }
                Ok(data.slice(s..e))
            }
            Self::Ranged {
                source,
                tail_start,
                tail_bytes,
            } => {
                let tail_end = *tail_start + tail_bytes.len() as u64;
                if range.start >= *tail_start && range.end <= tail_end {
                    let s = (range.start - *tail_start) as usize;
                    let e = (range.end - *tail_start) as usize;
                    return Ok(tail_bytes.slice(s..e));
                }
                block_fetch(source.as_ref(), range)
            }
        }
    }

    pub(super) fn fetch_many(&self, ranges: Vec<Range<u64>>, max_gap: u64) -> Result<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::Mem(data) => {
                let mut out = Vec::with_capacity(ranges.len());
                for r in ranges {
                    if r.is_empty() {
                        out.push(Bytes::new());
                        continue;
                    }
                    let s = r.start as usize;
                    let e = r.end as usize;
                    if e > data.len() {
                        return Err(VixError::Malformed(format!(
                            "v4 mem range {r:?} exceeds {}",
                            data.len()
                        )));
                    }
                    out.push(data.slice(s..e));
                }
                Ok(out)
            }
            Self::Ranged {
                source,
                tail_start,
                tail_bytes,
            } => {
                let tail_end = *tail_start + tail_bytes.len() as u64;
                let mut missing = Vec::new();
                let mut missing_slots = Vec::new();
                let mut out = vec![Bytes::new(); ranges.len()];
                for (i, r) in ranges.iter().enumerate() {
                    if r.is_empty() {
                        continue;
                    }
                    if r.start >= *tail_start && r.end <= tail_end {
                        let s = (r.start - *tail_start) as usize;
                        let e = (r.end - *tail_start) as usize;
                        out[i] = tail_bytes.slice(s..e);
                    } else {
                        missing.push(r.clone());
                        missing_slots.push(i);
                    }
                }
                if !missing.is_empty() {
                    let fetched = block_fetch_many_sparse(source.as_ref(), missing, max_gap)?;
                    for (slot, bytes) in missing_slots.into_iter().zip(fetched) {
                        out[slot] = bytes;
                    }
                }
                Ok(out)
            }
        }
    }
}

/// High-bandwidth reader over one `.vix` Format Version 4 data object.
/// Per-stripe decoded `source_dir_v4` micro-block table + local row prefix sums.
#[derive(Debug)]
struct DecodedStripeSourceDir {
    blocks: Vec<SourceBlockMeta>,
    /// Length `blocks.len() + 1`, starting at `stripe.row_start`.
    row_starts: Vec<u64>,
}

impl DecodedStripeSourceDir {
    fn retained_bytes(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<SourceBlockMeta>()
            + self.row_starts.capacity() * std::mem::size_of::<u64>()
    }
}

/// Cacheable, source-agnostic metadata & lazily-decoded tables for one `.vix` Format Version 4
/// data object. Holds ZERO `VixRangeSource` / `ReadOperation` references and NEVER retains the
/// raw 768 KiB `tail_bytes` buffer — safe to cache across queries in a bounded LRU!
pub struct VixDocsV4Shared {
    pub(super) meta: MetaV4,
    /// Lazily constructed Arrow schema (`meta.arrow_schema()`) so wide files accessed only
    /// through `VixReader` columnar paths do not duplicate all column names in RAM.
    schema: OnceLock<SchemaRef>,
    row_order: RowOrder,
    row_regions: Option<Vec<u64>>,
    pub(super) cols_blob_range: Range<u64>,
    source_blob_range: Range<u64>,
    original_blob_range: Option<Range<u64>>,
    page_tables_blob_range: Option<Range<u64>>,
    source_dir_blob_range: Option<Range<u64>>,
    original_dir_blob_range: Option<Range<u64>>,
    /// Detached copy of Stripe 0's compact compressed `source_dir_v4` bytes (typically 2-25 KiB)
    /// captured from the open tail fetch so releasing the 768 KiB `tail_bytes` buffer still
    /// preserves 0-extra-RTT `SELECT *` even after `V4_DOCS_CACHE` / `VixReader` reuse!
    stripe0_source_dir_comp: Option<Bytes>,
    /// Prefix sums of `meta.zones[p].row_count` (`len = zones.len() + 1`).
    pub(super) page_row_starts: Vec<u64>,
    /// Lazily computed `source_block_row_starts` for `META_VERSION_V1` (only populated if `_source`
    /// is actually accessed — 0 bytes on analytical/aggregate queries!).
    v1_source_block_row_starts: OnceLock<Vec<u64>>,
    /// Per-stripe lazily decoded `source_dir_v4` chunks for `META_VERSION_V2`.
    v2_stripe_source_dirs: Vec<OnceLock<Arc<DecodedStripeSourceDir>>>,
    /// Lazily decoded per-column page tables (only populated for queried columns).
    page_tables_cache: RwLock<HashMap<usize, Arc<Vec<PageMeta>>>>,
    /// Serializes cold page-table fetches/decompression per file so concurrent intra-file
    /// slices never issue K duplicate `page_tables_v4` (v2) GETs or K duplicate `V1Zstd`
    /// decompressions (v1). Warm hits stay lock-free on `page_tables_cache.read()`.
    page_tables_fetch_lock: Mutex<()>,
    /// Per-stripe lazily loaded 64 KiB Zstd dictionaries for `source_v4`.
    source_dicts: Vec<OnceLock<Arc<Vec<u8>>>>,
}

impl VixDocsV4Shared {
    /// Number of logical pages in this Format Version 4 file.
    #[inline]
    pub fn page_count(&self) -> usize {
        self.meta.zones.len()
    }

    /// Approximate heap bytes retained by this cached metadata handle (for LRU budgeting).
    pub fn retained_bytes(&self) -> usize {
        let schema_bytes: usize = self.schema.get().map_or(0, |s| {
            std::mem::size_of::<Schema>()
                + s.fields()
                    .iter()
                    .map(|f| std::mem::size_of::<Field>() + f.name().capacity() + 16)
                    .sum::<usize>()
        });
        let pt_bytes: usize = {
            let guard = self.page_tables_cache.read();
            crate::reader::hash_table_bytes::<(usize, Arc<Vec<PageMeta>>)>(guard.capacity())
                + guard
                    .values()
                    .map(|v| {
                        v.capacity() * std::mem::size_of::<PageMeta>()
                            + v.iter().map(PageMeta::heap_bytes).sum::<usize>()
                            + crate::reader::RETAINED_BYTES_OVERHEAD
                    })
                    .sum::<usize>()
        };
        let v1_rs_bytes = self
            .v1_source_block_row_starts
            .get()
            .map_or(0, |v| v.capacity() * std::mem::size_of::<u64>());
        let v2_sd_bytes: usize = self
            .v2_stripe_source_dirs
            .iter()
            .filter_map(|c| c.get())
            .map(|d| d.retained_bytes())
            .sum();
        let dict_bytes: usize = self
            .source_dicts
            .iter()
            .filter_map(|c| c.get())
            .map(|d| d.capacity())
            .sum();
        let s0_comp_bytes = self.stripe0_source_dir_comp.as_ref().map_or(0, Bytes::len);
        self.meta.retained_bytes()
            + schema_bytes
            + s0_comp_bytes
            + self.page_row_starts.capacity() * std::mem::size_of::<u64>()
            + pt_bytes
            + v1_rs_bytes
            + v2_sd_bytes
            + dict_bytes
    }

    /// Whether the full Arrow `Schema` has been eagerly materialized and pinned on this handle.
    pub fn is_schema_materialized(&self) -> bool {
        self.schema.get().is_some()
    }
}

impl std::fmt::Debug for VixDocsV4Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VixDocsV4Shared")
            .field("meta_version", &self.meta.meta_version)
            .field("row_count", &self.meta.row_count)
            .field("stripes", &self.meta.stripes.len())
            .field("pages", &self.meta.zones.len())
            .field("columns", &self.meta.columns.len())
            .finish()
    }
}

/// High-bandwidth reader over one `.vix` Format Version 4 data object.
#[derive(Clone)]
pub struct VixDocsV4 {
    pub(super) storage: V4Storage,
    pub(super) shared: Arc<VixDocsV4Shared>,
}

impl std::fmt::Debug for VixDocsV4 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VixDocsV4")
            .field("meta_version", &self.shared.meta.meta_version)
            .field("row_count", &self.shared.meta.row_count)
            .field("stripes", &self.shared.meta.stripes.len())
            .field("pages", &self.shared.meta.zones.len())
            .field("columns", &self.shared.meta.columns.len())
            .finish()
    }
}

impl VixDocsV4 {
    /// Return the cacheable, source-agnostic metadata handle for reuse across queries.
    pub fn shared(&self) -> Arc<VixDocsV4Shared> {
        Arc::clone(&self.shared)
    }

    /// Construct a fresh `VixDocsV4` bound to `source` reusing an already-opened
    /// [`VixDocsV4Shared`] handle (zero metadata IO, zero decompression, full per-query
    /// `ReadOperation` accounting & cancellation!).
    pub fn from_shared(shared: Arc<VixDocsV4Shared>, source: Arc<dyn VixRangeSource>) -> Self {
        Self {
            storage: V4Storage::Ranged {
                source,
                tail_start: 0,
                tail_bytes: Bytes::new(),
            },
            shared,
        }
    }

    pub fn retained_bytes(&self) -> usize {
        self.shared.retained_bytes()
    }

    /// Open a `.vix` v4 data object from complete in-memory bytes.
    pub fn open(data: Bytes) -> Result<Self> {
        let puffin = parse_puffin_footer_from_bytes(&data)
            .map_err(|e| VixError::Malformed(format!("v4 puffin footer: {e:#}")))?;
        Self::from_puffin(puffin, data.len() as u64, V4Storage::Mem(data))
    }

    /// Open a `.vix` v4 data object over a ranged source in **1 RTT** (fat tail fetch).
    pub fn open_ranged(source: Arc<dyn VixRangeSource>) -> Result<Self> {
        Self::open_ranged_with_tail(source, DEFAULT_V4_TAIL_BYTES)
    }

    pub fn open_ranged_with_tail(source: Arc<dyn VixRangeSource>, tail_cap: u64) -> Result<Self> {
        let total = source.len();
        if total < MAGIC_SIZE + FOOTER_SIZE {
            return Err(VixError::Malformed("v4 file too small".into()));
        }
        let tail_len = total.min(tail_cap.max(64 * 1024));
        let mut tail_start = total - tail_len;
        let mut tail = block_fetch(source.as_ref(), tail_start..total)?;

        let footer_tail = &tail[tail.len() - FOOTER_SIZE as usize..];
        if footer_tail[(FOOTER_SIZE - MAGIC_SIZE) as usize..] != MAGIC {
            return Err(VixError::Malformed("v4 puffin magic mismatch".into()));
        }
        let payload_size = u64::from(u32::from_le_bytes(
            footer_tail[..FOOTER_PAYLOAD_SIZE_SIZE as usize]
                .try_into()
                .unwrap(),
        ));
        let footer_region = MAGIC_SIZE + payload_size + FOOTER_SIZE;
        if footer_region > total {
            return Err(VixError::Malformed(
                "v4 puffin footer exceeds file size".into(),
            ));
        }
        if footer_region > tail.len() as u64 {
            let new_start = total - footer_region;
            let prefix = block_fetch(source.as_ref(), new_start..tail_start)?;
            let mut merged = Vec::with_capacity(footer_region as usize);
            merged.extend_from_slice(&prefix);
            merged.extend_from_slice(&tail);
            tail = Bytes::from(merged);
            tail_start = new_start;
        }
        let puffin = parse_puffin_footer_from_bytes(&tail)
            .map_err(|e| VixError::Malformed(format!("v4 puffin footer: {e:#}")))?;
        Self::from_puffin(
            puffin,
            total,
            V4Storage::Ranged {
                source,
                tail_start,
                tail_bytes: tail,
            },
        )
    }

    /// Construct a `VixDocsV4` from an already-fetched tail buffer and parsed Puffin
    /// footer (used by `VixDocs::open_ranged` so v4 opens stay strictly 1 RTT).
    pub(crate) fn from_ranged_tail(
        puffin: puffin::PuffinMeta,
        total_len: u64,
        source: Arc<dyn VixRangeSource>,
        tail_start: u64,
        tail_bytes: Bytes,
    ) -> Result<Self> {
        Self::from_puffin(
            puffin,
            total_len,
            V4Storage::Ranged {
                source,
                tail_start,
                tail_bytes,
            },
        )
    }

    fn from_puffin(
        puffin: puffin::PuffinMeta,
        total_len: u64,
        storage: V4Storage,
    ) -> Result<Self> {
        let ver = puffin.properties.get(PROP_VERSION).map(String::as_str);
        if ver != Some(VIX_DATA_FORMAT_V4) {
            return Err(VixError::Malformed(format!(
                "expected v4 data format, got {ver:?}"
            )));
        }
        let row_order = RowOrder::from_property(
            puffin.properties.get(PROP_ROW_ORDER).map(String::as_str),
        );
        let row_regions_prop = puffin.properties.get(PROP_ROW_REGIONS).cloned();

        let mut cols_range = None;
        let mut source_range = None;
        let mut orig_range = None;
        let mut page_tables_range = None;
        let mut source_dir_range = None;
        let mut orig_dir_range = None;
        let mut meta_range = None;

        for blob in &puffin.blobs {
            let range = blob.get_offset(None);
            if range.start > range.end || range.end > total_len {
                return Err(VixError::Malformed(format!(
                    "v4 blob range {range:?} out of bounds ({total_len})"
                )));
            }
            let tag = blob.properties.get("blob_tag").map(String::as_str);
            match (tag, blob.blob_type.as_str()) {
                (Some(BLOB_TAG_COLS_V4), BLOB_TYPE_COLS_V4) => cols_range = Some(range),
                (Some(BLOB_TAG_SOURCE_V4), BLOB_TYPE_SOURCE_V4) => source_range = Some(range),
                (Some(BLOB_TAG_ORIGINAL_V4), BLOB_TYPE_ORIGINAL_V4) => orig_range = Some(range),
                (Some(BLOB_TAG_PAGE_TABLES_V4), BLOB_TYPE_PAGE_TABLES_V4) => {
                    page_tables_range = Some(range)
                }
                (Some(BLOB_TAG_SOURCE_DIR_V4), BLOB_TYPE_SOURCE_DIR_V4) => {
                    source_dir_range = Some(range)
                }
                (Some(BLOB_TAG_ORIGINAL_DIR_V4), BLOB_TYPE_ORIGINAL_DIR_V4) => {
                    orig_dir_range = Some(range)
                }
                (Some(BLOB_TAG_META_V4), BLOB_TYPE_META_V4) => meta_range = Some(range),
                _ => {}
            }
        }
        let cols_blob_range =
            cols_range.ok_or_else(|| VixError::Malformed("v4 missing cols_v4 blob".into()))?;
        let source_blob_range =
            source_range.ok_or_else(|| VixError::Malformed("v4 missing source_v4 blob".into()))?;
        let meta_range =
            meta_range.ok_or_else(|| VixError::Malformed("v4 missing meta_v4 blob".into()))?;

        // Usually already covered inside `tail_bytes` -> 0 extra RTT!
        let mut meta_bytes = storage.fetch_range(meta_range)?;
        // Detach small `meta_bytes` slices from an oversized 768 KiB `tail_bytes` allocation so
        // caching `VixDocsV4Shared` on v1 files never pins the whole 768 KiB tail buffer in RAM.
        if let V4Storage::Ranged { ref tail_bytes, .. } = storage
            && tail_bytes.len() > meta_bytes.len().saturating_mul(2)
        {
            meta_bytes = Bytes::copy_from_slice(&meta_bytes);
        }
        let meta = MetaV4::decode_bytes(meta_bytes)?;
        let row_regions = if row_order.is_ts_desc() {
            None
        } else {
            crate::container::parse_row_regions(row_regions_prop.as_deref(), meta.row_count)
        };
        // Capture a detached copy of Stripe 0's compressed `source_dir_v4` (if already resident in
        // `tail_bytes` and <= 64 KiB) so cached `VixDocsV4Shared` handles keep 0-extra-RTT
        // `SELECT *` without pinning the 768 KiB `tail_bytes` buffer.
        let stripe0_source_dir_comp = if meta.is_v2()
            && let Some(ref sdir_blob) = source_dir_range
            && let Some(s0) = meta.stripes.first()
            && s0.source_dir_comp_len > 0
            && s0.source_dir_comp_len <= 64 * 1024
            && let V4Storage::Ranged {
                tail_start,
                ref tail_bytes,
                ..
            } = storage
        {
            let abs_s = sdir_blob.start + s0.source_dir_offset;
            let abs_e = abs_s + u64::from(s0.source_dir_comp_len);
            let tail_end = tail_start + tail_bytes.len() as u64;
            if abs_s >= tail_start && abs_e <= tail_end {
                let rs = (abs_s - tail_start) as usize;
                let re = (abs_e - tail_start) as usize;
                Some(Bytes::copy_from_slice(&tail_bytes[rs..re]))
            } else {
                None
            }
        } else {
            None
        };
        let n_stripes = meta.stripes.len();
        let mut page_row_starts = Vec::with_capacity(meta.zones.len() + 1);
        let mut acc = 0u64;
        page_row_starts.push(0);
        for z in &meta.zones {
            acc += u64::from(z.row_count);
            page_row_starts.push(acc);
        }

        let shared = Arc::new(VixDocsV4Shared {
            meta,
            schema: OnceLock::new(),
            row_order,
            row_regions,
            cols_blob_range,
            source_blob_range,
            original_blob_range: orig_range,
            page_tables_blob_range: page_tables_range,
            source_dir_blob_range: source_dir_range,
            original_dir_blob_range: orig_dir_range,
            stripe0_source_dir_comp,
            page_row_starts,
            v1_source_block_row_starts: OnceLock::new(),
            v2_stripe_source_dirs: (0..n_stripes).map(|_| OnceLock::new()).collect(),
            page_tables_cache: RwLock::new(HashMap::new()),
            page_tables_fetch_lock: Mutex::new(()),
            source_dicts: (0..n_stripes).map(|_| OnceLock::new()).collect(),
        });
        Ok(Self { storage, shared })
    }

    #[inline]
    pub(super) fn locate_page(&self, doc_id: u64) -> (usize, u32) {
        let p = self
            .shared
            .page_row_starts
            .partition_point(|&start| start <= doc_id)
            .saturating_sub(1);
        (p, (doc_id - self.shared.page_row_starts[p]) as u32)
    }

    #[inline]
    fn locate_stripe(&self, doc_id: u64) -> usize {
        self.shared
            .meta
            .stripes
            .partition_point(|s| s.row_start <= doc_id)
            .saturating_sub(1)
    }

    fn v1_source_block_row_starts(&self) -> &[u64] {
        self.shared.v1_source_block_row_starts.get_or_init(|| {
            let n = self.shared.meta.source_blocks.len();
            let mut starts = Vec::with_capacity(n + 1);
            let mut acc = 0u64;
            starts.push(0);
            for i in 0..n {
                if let Some(sb) = self.shared.meta.source_blocks.get(i) {
                    acc += u64::from(sb.row_count);
                }
                starts.push(acc);
            }
            starts
        })
    }

    /// Batch-load and cache `DecodedStripeSourceDir` for all requested stripes in ONE `fetch_many`.
    /// For `SELECT *`, `source_dir_v4` is adjacent to `meta_v4` inside `tail_bytes` -> 0 extra RTT!
    fn load_v2_stripe_source_dirs(&self, stripe_ids: &[usize]) -> Result<()> {
        let Some(ref sdir_blob) = self.shared.source_dir_blob_range else {
            return Err(VixError::Malformed(
                "v4 meta v2 missing source_dir_v4 blob".into(),
            ));
        };
        let mut missing = Vec::new();
        let mut ranges = Vec::new();
        for &sid in stripe_ids {
            if self.shared.v2_stripe_source_dirs[sid].get().is_some() {
                continue;
            }
            // Fast path: Stripe 0's detached compressed `source_dir_v4` captured from open tail!
            if sid == 0
                && let Some(ref raw) = self.shared.stripe0_source_dir_comp
            {
                let s = &self.shared.meta.stripes[0];
                let blocks = decode_stripe_source_dir_v2(
                    raw,
                    s.source_dir_raw_len,
                    0,
                    s.source_byte_start,
                )?;
                let mut row_starts = Vec::with_capacity(blocks.len() + 1);
                let mut acc = s.row_start;
                row_starts.push(acc);
                for b in &blocks {
                    acc += u64::from(b.row_count);
                    row_starts.push(acc);
                }
                let _ = self.shared.v2_stripe_source_dirs[0]
                    .set(Arc::new(DecodedStripeSourceDir { blocks, row_starts }));
                continue;
            }
            let s = self
                .shared
                .meta
                .stripes
                .get(sid)
                .ok_or_else(|| VixError::Malformed(format!("v4 stripe {sid} out of range")))?;
            let abs_s = sdir_blob.start + s.source_dir_offset;
            let abs_e = abs_s + u64::from(s.source_dir_comp_len);
            missing.push(sid);
            ranges.push(abs_s..abs_e);
        }
        if missing.is_empty() {
            return Ok(());
        }
        let fetched = self.storage.fetch_many(ranges, 64 * 1024)?;
        for (sid, raw) in missing.into_iter().zip(fetched) {
            let s = &self.shared.meta.stripes[sid];
            let blocks = decode_stripe_source_dir_v2(
                &raw,
                s.source_dir_raw_len,
                sid as u16,
                s.source_byte_start,
            )?;
            let mut row_starts = Vec::with_capacity(blocks.len() + 1);
            let mut acc = s.row_start;
            row_starts.push(acc);
            for b in &blocks {
                acc += u64::from(b.row_count);
                row_starts.push(acc);
            }
            let _ = self.shared.v2_stripe_source_dirs[sid]
                .set(Arc::new(DecodedStripeSourceDir { blocks, row_starts }));
        }
        Ok(())
    }

    /// Locate the micro-block covering `doc_id` in either v1 (lazy zero-copy) or v2 (per-stripe).
    /// Caller must have ensured `load_v2_stripe_source_dirs` for v2 stripes first.
    fn locate_source_block_loaded(&self, doc_id: u64) -> Result<(usize, SourceBlockMeta, usize)> {
        if self.shared.meta.is_v2() {
            let sid = self.locate_stripe(doc_id);
            let sdir = self.shared.v2_stripe_source_dirs[sid].get().ok_or_else(|| {
                VixError::Malformed(format!("v4 v2 stripe {sid} source_dir not loaded"))
            })?;
            let local_b = sdir
                .row_starts
                .partition_point(|&start| start <= doc_id)
                .saturating_sub(1);
            let sb = *sdir.blocks.get(local_b).ok_or_else(|| {
                VixError::Malformed(format!("v4 v2 source block {local_b} OOB in stripe {sid}"))
            })?;
            let global_b = self.shared.meta.stripes[sid].source_block_start as usize + local_b;
            let in_blk = (doc_id - sdir.row_starts[local_b]) as usize;
            Ok((global_b, sb, in_blk))
        } else {
            let starts = self.v1_source_block_row_starts();
            let b = starts
                .partition_point(|&start| start <= doc_id)
                .saturating_sub(1);
            let sb = self.shared.meta.source_blocks.get(b).ok_or_else(|| {
                VixError::Malformed(format!("v4 v1 source block {b} out of bounds"))
            })?;
            Ok((b, sb, (doc_id - starts[b]) as usize))
        }
    }

    pub fn meta(&self) -> &MetaV4 {
        &self.shared.meta
    }

    pub fn schema(&self) -> &SchemaRef {
        self.shared
            .schema
            .get_or_init(|| self.shared.meta.arrow_schema())
    }

    /// O(log N) single-column Arrow `Field` lookup directly from `ColDirectory` without
    /// constructing or pinning the full Arrow `Schema` (critical for 25k-column wide streams).
    pub fn field_by_name(&self, name: &str) -> Option<Field> {
        if name == SOURCE_COL_NAME {
            return Some(Field::new(SOURCE_COL_NAME, DataType::Utf8View, false));
        }
        if name == crate::ORIGINAL_DATA_COL_NAME {
            return self
                .shared
                .meta
                .has_original
                .then(|| Field::new(crate::ORIGINAL_DATA_COL_NAME, DataType::Utf8View, true));
        }
        let (_, entry) = self.shared.meta.find_column(name)?;
        let nullable = entry.name.as_ref() != TIMESTAMP_COL_NAME;
        Some(Field::new(entry.name.as_ref(), entry.dtype.to_arrow(), nullable))
    }

    pub fn row_count(&self) -> u64 {
        self.shared.meta.row_count
    }

    pub fn row_order(&self) -> RowOrder {
        self.shared.row_order
    }

    pub fn row_regions(&self) -> Option<&[u64]> {
        self.shared.row_regions.as_deref()
    }

    pub fn ts_desc_row_ranges(&self) -> Option<Vec<Range<u64>>> {
        if self.shared.row_order.is_ts_desc() {
            return Some(if self.shared.meta.row_count == 0 {
                Vec::new()
            } else {
                vec![0..self.shared.meta.row_count]
            });
        }
        self.shared
            .row_regions
            .as_deref()
            .map(crate::container::region_row_ranges)
    }

    /// File-level numeric `(min, max)` directly from `ColDirectory` (zero data IO!).
    pub fn column_stats(&self, column: &str) -> Option<(NumScalar, NumScalar)> {
        let (_, entry) = self.shared.meta.find_column(column)?;
        let min = entry.min()?.as_num_scalar()?;
        let max = entry.max()?.as_num_scalar()?;
        Some((min, max))
    }

    /// Page-pruned row ranges using 8,192-row zone map + per-page `PageMeta` min/max/non_null.
    /// Returns `Ok(None)` when no page was pruned (caller may do a plain scan).
    pub fn pruned_scan_ranges(
        &self,
        ts_range: Option<(i64, i64)>,
        bounds: &[ColumnBound],
    ) -> Result<Option<Vec<Range<u64>>>> {
        if ts_range.is_none() && bounds.is_empty() {
            return Ok(None);
        }
        if self.shared.meta.zones.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let mut needed_cols = Vec::with_capacity(bounds.len());
        for b in bounds {
            match self.shared.meta.find_column(&b.column) {
                Some((idx, _)) => needed_cols.push(idx),
                None if self.shared.meta.columns_complete
                    && !super::is_reserved_non_col(&b.column) =>
                {
                    return Ok(Some(Vec::new()));
                }
                None => {}
            }
        }
        self.preload_page_tables(&needed_cols)?;
        let mut bound_tables = Vec::with_capacity(bounds.len());
        for b in bounds {
            match self.shared.meta.find_column(&b.column) {
                Some((idx, _)) => bound_tables.push((b, Some(self.get_page_table(idx)?))),
                None => bound_tables.push((b, None)),
            }
        }
        let mut ranges: Vec<Range<u64>> = Vec::new();
        let mut pruned_any = false;
        for (p, z) in self.shared.meta.zones.iter().enumerate() {
            let mut survives = z.row_count > 0;
            if survives
                && let Some((lo, hi)) = ts_range
                && (z.ts_max < lo || z.ts_min >= hi)
            {
                survives = false;
            }
            if survives {
                for (b, pt_opt) in &bound_tables {
                    if let Some(pt) = pt_opt {
                        let pm = &pt[p];
                        if StatScalar::can_prune(
                            u64::from(pm.non_null_count),
                            pm.min.as_ref(),
                            pm.max.as_ref(),
                            b,
                        ) {
                            survives = false;
                            break;
                        }
                    }
                }
            }
            if !survives {
                pruned_any = true;
                continue;
            }
            let start = self.shared.page_row_starts[p];
            let end = start + u64::from(z.row_count);
            match ranges.last_mut() {
                Some(last) if last.end == start => last.end = end,
                _ => ranges.push(start..end),
            }
        }
        if !pruned_any {
            return Ok(None);
        }
        Ok(Some(ranges))
    }

    pub fn stripe_count(&self) -> usize {
        self.shared.meta.stripes.len()
    }

    pub fn stripes(&self) -> &[StripeMeta] {
        &self.shared.meta.stripes
    }

    pub fn page_count(&self) -> usize {
        self.shared.meta.zones.len()
    }

    pub(crate) fn raw_cols_bytes(&self) -> Result<Bytes> {
        self.storage.fetch_range(self.shared.cols_blob_range.clone())
    }

    pub(crate) fn raw_source_bytes(&self) -> Result<Bytes> {
        self.storage
            .fetch_range(self.shared.source_blob_range.clone())
    }

    pub(crate) fn raw_original_bytes(&self) -> Result<Bytes> {
        match &self.shared.original_blob_range {
            Some(r) => self.storage.fetch_range(r.clone()),
            None => Ok(Bytes::new()),
        }
    }

    pub(crate) fn raw_source_dir_chunk(&self, stripe_idx: usize) -> Result<Bytes> {
        let sdir_blob = self
            .shared
            .source_dir_blob_range
            .as_ref()
            .ok_or_else(|| VixError::Malformed("v4 missing source_dir_v4 blob".into()))?;
        let s = self
            .shared
            .meta
            .stripes
            .get(stripe_idx)
            .ok_or_else(|| VixError::Malformed(format!("v4 stripe {stripe_idx} OOB")))?;
        let abs_s = sdir_blob.start + s.source_dir_offset;
        self.storage
            .fetch_range(abs_s..abs_s + u64::from(s.source_dir_comp_len))
    }

    pub(crate) fn stripe_source_blocks(&self, stripe_idx: usize) -> Result<Vec<SourceBlockMeta>> {
        if self.shared.meta.is_v2() {
            self.load_v2_stripe_source_dirs(&[stripe_idx])?;
            Ok(self.shared.v2_stripe_source_dirs[stripe_idx]
                .get()
                .unwrap()
                .blocks
                .clone())
        } else {
            let mut out = Vec::new();
            for i in 0..self.shared.meta.source_blocks.len() {
                if let Some(b) = self.shared.meta.source_blocks.get(i)
                    && usize::from(b.stripe_id) == stripe_idx
                {
                    out.push(b);
                }
            }
            Ok(out)
        }
    }

    pub(crate) fn stripe_original_blocks(&self, stripe_idx: usize) -> Result<Vec<SourceBlockMeta>> {
        if self.shared.meta.is_v2() {
            let odir_blob = self
                .shared
                .original_dir_blob_range
                .as_ref()
                .ok_or_else(|| VixError::Malformed("v4 missing original_dir_v4 blob".into()))?;
            let s = self
                .shared
                .meta
                .stripes
                .get(stripe_idx)
                .ok_or_else(|| VixError::Malformed(format!("v4 stripe {stripe_idx} OOB")))?;
            let abs_s = odir_blob.start + s.original_dir_offset;
            let raw = self
                .storage
                .fetch_range(abs_s..abs_s + u64::from(s.original_dir_comp_len))?;
            decode_stripe_source_dir_v2(&raw, s.original_dir_raw_len, stripe_idx as u16, 0)
        } else {
            let mut out = Vec::new();
            for i in 0..self.shared.meta.original_blocks.len() {
                if let Some(b) = self.shared.meta.original_blocks.get(i)
                    && usize::from(b.stripe_id) == stripe_idx
                {
                    out.push(b);
                }
            }
            Ok(out)
        }
    }

    pub(crate) fn all_source_blocks(&self) -> Result<Vec<SourceBlockMeta>> {
        if self.shared.meta.is_v2() {
            let all_sids: Vec<usize> = (0..self.shared.meta.stripes.len()).collect();
            self.load_v2_stripe_source_dirs(&all_sids)?;
            let mut out = Vec::new();
            for sid in all_sids {
                out.extend_from_slice(
                    &self.shared.v2_stripe_source_dirs[sid].get().unwrap().blocks,
                );
            }
            Ok(out)
        } else {
            Ok(self.shared.meta.source_blocks.to_vec())
        }
    }

    pub(crate) fn all_original_blocks(&self) -> Result<Vec<SourceBlockMeta>> {
        if !self.shared.meta.has_original {
            return Ok(Vec::new());
        }
        if self.shared.meta.is_v2() {
            let mut out = Vec::new();
            for sid in 0..self.shared.meta.stripes.len() {
                out.extend(self.stripe_original_blocks(sid)?);
            }
            Ok(out)
        } else {
            Ok(self.shared.meta.original_blocks.to_vec())
        }
    }

    pub(crate) fn decode_column_page_table(&self, col_idx: usize) -> Result<Arc<Vec<PageMeta>>> {
        self.get_page_table(col_idx)
    }

    /// File-level pruning check using `ColDirectory` min/max & non_null_count (zero data IO!).
    pub fn can_prune_file(
        &self,
        timestamp_filter: Option<(i64, i64)>,
        bounds: &[ColumnBound],
        null_rejected: &[String],
    ) -> bool {
        if self.shared.meta.row_count == 0 {
            return true;
        }
        if let Some((start_ts, end_ts)) = timestamp_filter {
            let any_zone = self
                .shared
                .meta
                .zones
                .iter()
                .any(|z| z.ts_max >= start_ts && z.ts_min < end_ts);
            if !any_zone {
                return true;
            }
        }
        for col_name in null_rejected {
            if matches!(
                col_name.as_str(),
                SOURCE_COL_NAME | ORIGINAL_DATA_COL_NAME | ID_COL_NAME
            ) {
                continue;
            }
            match self.shared.meta.find_column(col_name) {
                None if self.shared.meta.columns_complete => return true,
                Some((_, entry)) if entry.non_null_count == 0 => return true,
                _ => {}
            }
        }
        for bound in bounds {
            if super::is_reserved_non_col(&bound.column) {
                continue;
            }
            match self.shared.meta.find_column(&bound.column) {
                None if self.shared.meta.columns_complete => return true,
                Some((_, entry)) => {
                    if StatScalar::can_prune(
                        entry.non_null_count,
                        entry.min(),
                        entry.max(),
                        bound,
                    ) {
                        return true;
                    }
                }
                None => {}
            }
        }
        false
    }

    /// Preload and cache per-column page tables for the given logical column names (ignoring
    /// absent/reserved columns). Called by the primary cold-open handle while `tail_bytes` is
    /// still resident so both `META_VERSION_V1` (`V1Zstd`) and `META_VERSION_V2` (`page_tables_v4`)
    /// warm `VixDocsV4Shared::page_tables_cache` once for all concurrent intra-file slices.
    pub fn preload_columns_by_name(&self, names: &[&str]) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let mut indices = Vec::with_capacity(names.len());
        for &name in names {
            if let Some((idx, _)) = self.shared.meta.find_column(name)
                && !indices.contains(&idx)
            {
                indices.push(idx);
            }
        }
        self.preload_page_tables(&indices)
    }

    /// Batch-fetch and cache page tables for multiple columns across both `META_VERSION_V1` and
    /// `META_VERSION_V2`, coalesced per file via `page_tables_fetch_lock` so concurrent slices
    /// never issue duplicate `page_tables_v4` GETs (v2) or duplicate `V1Zstd` decompressions (v1).
    pub(super) fn preload_page_tables(&self, col_indices: &[usize]) -> Result<()> {
        if col_indices.is_empty() {
            return Ok(());
        }
        let collect_missing = |cache: &HashMap<usize, Arc<Vec<PageMeta>>>| -> Vec<usize> {
            let mut out = Vec::new();
            for &idx in col_indices {
                if cache.contains_key(&idx) {
                    continue;
                }
                let col = &self.shared.meta.columns[idx];
                if self.shared.meta.is_v2()
                    && col.name.as_ref() == TIMESTAMP_COL_NAME
                    && self.shared.meta.inline_ts_page_table().is_some()
                {
                    continue;
                }
                if !out.contains(&idx) {
                    out.push(idx);
                }
            }
            out
        };

        // Lock-free fast path when all requested column page tables are already cached.
        {
            let cache = self.shared.page_tables_cache.read();
            if collect_missing(&cache).is_empty() {
                return Ok(());
            }
        }

        let _fetch_guard = self.shared.page_tables_fetch_lock.lock();
        let missing = {
            let cache = self.shared.page_tables_cache.read();
            collect_missing(&cache)
        };
        if missing.is_empty() {
            return Ok(());
        }
        let mut decoded = Vec::with_capacity(missing.len());
        if self.shared.meta.is_v2() {
            let pt_blob = self
                .shared
                .page_tables_blob_range
                .as_ref()
                .ok_or_else(|| {
                    VixError::Malformed("v4 meta v2 missing page_tables_v4 blob".into())
                })?;
            let mut ranges = Vec::with_capacity(missing.len());
            for &idx in &missing {
                let col = &self.shared.meta.columns[idx];
                let s = pt_blob.start + col.page_table_offset;
                ranges.push(s..s + u64::from(col.page_table_len));
            }
            let fetched = self
                .storage
                .fetch_many(ranges, super::v4_coalesce_gap_bytes())?;
            for (idx, raw) in missing.into_iter().zip(fetched) {
                let col = &self.shared.meta.columns[idx];
                let pt =
                    decode_sparse_page_table_v2(&raw, col.page_table_raw_len, col.page_table_flags)?;
                decoded.push((idx, Arc::new(pt)));
            }
        } else {
            for idx in missing {
                let col = &self.shared.meta.columns[idx];
                let pt = self.shared.meta.decode_page_table(col)?;
                decoded.push((idx, Arc::new(pt)));
            }
        }
        let mut cache = self.shared.page_tables_cache.write();
        for (idx, pt) in decoded {
            cache.insert(idx, pt);
        }
        Ok(())
    }

    /// Lazily load and cache one column's per-page table (coalesced under `page_tables_fetch_lock`).
    pub(super) fn get_page_table(&self, col_idx: usize) -> Result<Arc<Vec<PageMeta>>> {
        if let Some(pt) = self.shared.page_tables_cache.read().get(&col_idx) {
            return Ok(Arc::clone(pt));
        }
        let _fetch_guard = self.shared.page_tables_fetch_lock.lock();
        if let Some(pt) = self.shared.page_tables_cache.read().get(&col_idx) {
            return Ok(Arc::clone(pt));
        }
        let col = &self.shared.meta.columns[col_idx];
        if self.shared.meta.is_v2() {
            if col.name.as_ref() == TIMESTAMP_COL_NAME
                && let Some(ts_pt) = self.shared.meta.inline_ts_page_table()
            {
                self.shared
                    .page_tables_cache
                    .write()
                    .insert(col_idx, Arc::clone(&ts_pt));
                return Ok(ts_pt);
            }
            let pt_blob = self.shared.page_tables_blob_range.as_ref().ok_or_else(|| {
                VixError::Malformed("v4 meta v2 missing page_tables_v4 blob".into())
            })?;
            let s = pt_blob.start + col.page_table_offset;
            let raw = self.storage.fetch_range(s..s + u64::from(col.page_table_len))?;
            let pt = Arc::new(decode_sparse_page_table_v2(
                &raw,
                col.page_table_raw_len,
                col.page_table_flags,
            )?);
            self.shared
                .page_tables_cache
                .write()
                .insert(col_idx, Arc::clone(&pt));
            return Ok(pt);
        }
        let pt = Arc::new(self.shared.meta.decode_page_table(col)?);
        self.shared
            .page_tables_cache
            .write()
            .insert(col_idx, Arc::clone(&pt));
        Ok(pt)
    }

    /// Lazily load and cache one stripe's 64 KiB Zstd dictionary for `source_v4`.
    fn get_source_dict(&self, stripe_id: usize) -> Result<Option<&[u8]>> {
        let stripe = self
            .shared
            .meta
            .stripes
            .get(stripe_id)
            .ok_or_else(|| VixError::Malformed(format!("v4 stripe {stripe_id} out of range")))?;
        if stripe.source_dict_len == 0 {
            return Ok(None);
        }
        if let Some(d) = self.shared.source_dicts[stripe_id].get() {
            return Ok(Some(d.as_slice()));
        }
        let abs_start = self.shared.source_blob_range.start + stripe.source_dict_offset;
        let abs_end = abs_start + u64::from(stripe.source_dict_len);
        let bytes = self.storage.fetch_range(abs_start..abs_end)?;
        let _ = self.shared.source_dicts[stripe_id].set(Arc::new(bytes.to_vec()));
        Ok(self.shared.source_dicts[stripe_id]
            .get()
            .map(|d| d.as_slice()))
    }

    /// Collect byte ranges of any not-yet-cached stripe dictionaries so callers can
    /// piggyback them onto the SAME `fetch_many` wave as micro-block payloads (1 RTT total!).
    fn missing_source_dict_ranges(&self, stripe_ids: &[u16]) -> (Vec<usize>, Vec<Range<u64>>) {
        let mut indices = Vec::new();
        let mut ranges = Vec::new();
        for &sid in stripe_ids {
            let idx = sid as usize;
            if let Some(stripe) = self.shared.meta.stripes.get(idx)
                && stripe.source_dict_len > 0
                && self.shared.source_dicts[idx].get().is_none()
            {
                let s = self.shared.source_blob_range.start + stripe.source_dict_offset;
                ranges.push(s..s + u64::from(stripe.source_dict_len));
                indices.push(idx);
            }
        }
        (indices, ranges)
    }

    /// Ultra-fast batched point read of `_source` for arbitrary `doc_ids` (preserves input order!).
    ///
    /// Fetches all touched 64-row micro-blocks in ONE parallel `fetch_many` wave,
    /// then decompresses all touched micro-blocks in parallel across CPU cores!
    pub fn read_source_rows(&self, doc_ids: &[u64], opts: &VixV4ScanOptions) -> Result<Vec<String>> {
        if doc_ids.is_empty() {
            return Ok(Vec::new());
        }
        let _guard = ActiveScanGuard::enter();
        if self.shared.meta.is_v2() {
            let mut touched_stripes = Vec::new();
            for &doc_id in doc_ids {
                if doc_id >= self.shared.meta.row_count {
                    return Err(VixError::Malformed(format!(
                        "v4 doc_id {doc_id} >= row_count {}",
                        self.shared.meta.row_count
                    )));
                }
                touched_stripes.push(self.locate_stripe(doc_id));
            }
            touched_stripes.sort_unstable();
            touched_stripes.dedup();
            self.load_v2_stripe_source_dirs(&touched_stripes)?;
        }
        // Group requested doc_ids by micro-block index while preserving output slot index.
        let mut by_block: BTreeMap<usize, (SourceBlockMeta, Vec<(usize, usize)>)> = BTreeMap::new();
        let mut needed_stripes: Vec<u16> = Vec::new();
        for (out_slot, &doc_id) in doc_ids.iter().enumerate() {
            if doc_id >= self.shared.meta.row_count {
                return Err(VixError::Malformed(format!(
                    "v4 doc_id {doc_id} >= row_count {}",
                    self.shared.meta.row_count
                )));
            }
            let (blk_idx, sb, in_blk) = self.locate_source_block_loaded(doc_id)?;
            by_block
                .entry(blk_idx)
                .or_insert_with(|| (sb, Vec::new()))
                .1
                .push((out_slot, in_blk));
        }

        let mut blk_indices = Vec::with_capacity(by_block.len());
        let mut ranges = Vec::with_capacity(by_block.len());
        for (&blk_idx, &(sb, _)) in &by_block {
            if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                needed_stripes.push(sb.stripe_id);
            }
            let s = self.shared.source_blob_range.start + sb.byte_offset;
            ranges.push(s..s + u64::from(sb.comp_len));
            blk_indices.push((blk_idx, sb));
        }
        needed_stripes.sort_unstable();
        needed_stripes.dedup();
        let (dict_indices, dict_ranges) = self.missing_source_dict_ranges(&needed_stripes);
        let n_dicts = dict_ranges.len();
        let mut combined_ranges = Vec::with_capacity(n_dicts + ranges.len());
        combined_ranges.extend(dict_ranges);
        combined_ranges.extend(ranges);

        // ONE single parallel IO wave for BOTH missing stripe dicts AND all touched 64-row
        // micro-blocks, with a tight 64 KiB coalescing gap so sparse point reads never
        // collapse into full-blob reads!
        let sparse_gap = opts.coalesce_gap_bytes.min(DEFAULT_SOURCE_SPARSE_GAP_BYTES);
        let mut fetched_all = self.storage.fetch_many(combined_ranges, sparse_gap)?;
        let fetched = fetched_all.split_off(n_dicts);
        for (idx, bytes) in dict_indices.into_iter().zip(fetched_all) {
            let _ = self.shared.source_dicts[idx].set(Arc::new(bytes.to_vec()));
        }

        let threads = resolve_threads(opts.decode_threads).min(blk_indices.len().max(1));
        let work_items: Vec<_> = blk_indices
            .into_iter()
            .zip(fetched)
            .map(|((blk_idx, sb), bytes)| {
                let (_, reqs) = by_block.remove(&blk_idx).unwrap();
                (sb, bytes, reqs)
            })
            .collect();

        let mut results = vec![String::new(); doc_ids.len()];
        if threads <= 1 || work_items.len() < 4 {
            let mut plain_dec = Decompressor::new()
                .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
            let mut dict_decs: HashMap<u16, Decompressor<'_>> = HashMap::new();
            let mut scratch = Vec::with_capacity(256 * 1024);
            for (sb, bytes, reqs) in work_items {
                let in_rows: Vec<usize> = reqs.iter().map(|(_, r)| *r).collect();
                let dec = if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                    if !dict_decs.contains_key(&sb.stripe_id) {
                        let d = self.get_source_dict(sb.stripe_id as usize)?.ok_or_else(|| {
                            VixError::Malformed("v4 missing stripe source dict".into())
                        })?;
                        dict_decs.insert(
                            sb.stripe_id,
                            Decompressor::with_dictionary(d)
                                .map_err(|e| VixError::Malformed(format!("v4 dict dec: {e}")))?,
                        );
                    }
                    dict_decs.get_mut(&sb.stripe_id).unwrap()
                } else {
                    &mut plain_dec
                };
                let vals = decode_source_micro_block_rows(
                    &bytes,
                    sb.raw_len,
                    sb.codec,
                    &in_rows,
                    dec,
                    &mut scratch,
                )?;
                for ((out_slot, _), val) in reqs.into_iter().zip(vals) {
                    results[out_slot] = val;
                }
            }
        } else {
            let per_t = work_items.len().div_ceil(threads);
            let mut partials: Vec<Vec<(usize, String)>> = Vec::with_capacity(threads);
            std::thread::scope(|s| -> Result<()> {
                let mut handles = Vec::new();
                for slice in work_items.chunks(per_t) {
                    handles.push(s.spawn(move || -> Result<Vec<(usize, String)>> {
                        let mut plain_dec = Decompressor::new()
                            .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
                        let mut dict_decs: HashMap<u16, Decompressor<'_>> = HashMap::new();
                        let mut scratch = Vec::with_capacity(256 * 1024);
                        let mut local = Vec::new();
                        for (sb, bytes, reqs) in slice {
                            let in_rows: Vec<usize> = reqs.iter().map(|(_, r)| *r).collect();
                            let dec = if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                                if !dict_decs.contains_key(&sb.stripe_id) {
                                    let d = self
                                        .get_source_dict(sb.stripe_id as usize)?
                                        .ok_or_else(|| {
                                            VixError::Malformed(
                                                "v4 missing stripe source dict".into(),
                                            )
                                        })?;
                                    dict_decs.insert(
                                        sb.stripe_id,
                                        Decompressor::with_dictionary(d).map_err(|e| {
                                            VixError::Malformed(format!("v4 dict dec: {e}"))
                                        })?,
                                    );
                                }
                                dict_decs.get_mut(&sb.stripe_id).unwrap()
                            } else {
                                &mut plain_dec
                            };
                            let vals = decode_source_micro_block_rows(
                                bytes,
                                sb.raw_len,
                                sb.codec,
                                &in_rows,
                                dec,
                                &mut scratch,
                            )?;
                            for ((out_slot, _), val) in reqs.iter().zip(vals) {
                                local.push((*out_slot, val));
                            }
                        }
                        Ok(local)
                    }));
                }
                for h in handles {
                    partials.push(
                        h.join()
                            .map_err(|_| VixError::Malformed("v4 source decode panic".into()))??,
                    );
                }
                Ok(())
            })?;
            for part in partials {
                for (slot, val) in part {
                    results[slot] = val;
                }
            }
        }
        Ok(results)
    }

    /// Parallel whole-page SIMD substring search (`str_match` / `LIKE '%needle%'`)
    /// directly on `cols_v4` WITHOUT building Arrow arrays!
    ///
    /// Supports page-range restriction (for Stripe-level parallelism) and early `limit` stop!
    pub fn eval_str_predicate_rows(
        &self,
        pred: &VixV4StrPredicate,
        page_range: Range<usize>,
        timestamp_filter: Option<(i64, i64)>,
        opts: &VixV4ScanOptions,
    ) -> Result<Vec<u64>> {
        let _guard = ActiveScanGuard::enter();
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(&pred.column) else {
            return Ok(Vec::new());
        };
        if col_entry.dtype != ColDType::Utf8 || col_entry.non_null_count == 0 {
            return Ok(Vec::new());
        }
        let page_table = self.get_page_table(col_idx)?;
        let p_end = page_range.end.min(self.shared.meta.zones.len());
        let p_start = page_range.start.min(p_end);

        // Filter candidate pages via timestamp zone map & non_null_count (zero IO!).
        let mut active_pages = Vec::new();
        for p in p_start..p_end {
            let z = self.shared.meta.zones[p];
            if let Some((ts_lo, ts_hi)) = timestamp_filter
                && (z.ts_max < ts_lo || z.ts_min >= ts_hi)
            {
                continue;
            }
            let pm = &page_table[p];
            if pm.non_null_count == 0 || pm.codec == PageCodec::AllNull as u8 {
                continue;
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(Vec::new());
        }

        let threads = resolve_threads(opts.decode_threads);
        let wave_size = if opts.limit.is_some() {
            threads.max(4)
        } else {
            active_pages.len()
        };

        let mut matched_doc_ids = Vec::new();
        let mut inline_dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
        let mut inline_scratch = Vec::with_capacity(512 * 1024);
        for wave in active_pages.chunks(wave_size) {
            check_read_cancelled()?;
            let ranges: Vec<Range<u64>> = wave
                .iter()
                .map(|&p| {
                    let pm = &page_table[p];
                    let s = self.shared.cols_blob_range.start + pm.byte_offset;
                    s..s + u64::from(pm.comp_len)
                })
                .collect();
            let fetched = self.storage.fetch_many(ranges, opts.coalesce_gap_bytes)?;

            if threads <= 1 || wave.len() < 4 {
                for (&p, bytes) in wave.iter().zip(fetched.iter()) {
                    let pm = &page_table[p];
                    let codec = PageCodec::from_u8(pm.codec)?;
                    let row_count = self.shared.meta.zones[p].row_count as usize;
                    if let StringPageMatch::Rows(rows) = pred.match_page(
                        bytes,
                        pm.raw_len,
                        codec,
                        row_count,
                        None,
                        &mut inline_dec,
                        &mut inline_scratch,
                    )? {
                        let base = self.shared.page_row_starts[p];
                        for r in rows {
                            matched_doc_ids.push(base + u64::from(r));
                        }
                    }
                }
            } else {
                let per_t = wave.len().div_ceil(threads).max(1);
                let mut wave_hits: Vec<Vec<u64>> = Vec::with_capacity(threads);
                std::thread::scope(|s| -> Result<()> {
                    let mut handles = Vec::new();
                    for t in 0..threads {
                        let lo = t * per_t;
                        if lo >= wave.len() {
                            break;
                        }
                        let hi = (lo + per_t).min(wave.len());
                        let wave_slice = &wave[lo..hi];
                        let bytes_slice = &fetched[lo..hi];
                        let pt_ref = &page_table;
                        let zones_ref = &self.shared.meta.zones;
                        let starts_ref = &self.shared.page_row_starts;
                        handles.push(s.spawn(move || -> Result<Vec<u64>> {
                            let mut dec = Decompressor::new()
                                .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
                            let mut scratch = Vec::with_capacity(512 * 1024);
                            let mut local = Vec::new();
                            for (&p, bytes) in wave_slice.iter().zip(bytes_slice.iter()) {
                                let pm = &pt_ref[p];
                                let codec = PageCodec::from_u8(pm.codec)?;
                                let row_count = zones_ref[p].row_count as usize;
                                if let StringPageMatch::Rows(rows) = pred.match_page(
                                    bytes,
                                    pm.raw_len,
                                    codec,
                                    row_count,
                                    None,
                                    &mut dec,
                                    &mut scratch,
                                )? {
                                    let base = starts_ref[p];
                                    for r in rows {
                                        local.push(base + u64::from(r));
                                    }
                                }
                            }
                            Ok(local)
                        }));
                    }
                    for h in handles {
                        wave_hits.push(
                            h.join()
                                .map_err(|_| VixError::Malformed("v4 simd match panic".into()))??,
                        );
                    }
                    Ok(())
                })?;

                for part in wave_hits {
                    matched_doc_ids.extend(part);
                }
            }
            // Exact row-level timestamp filtering on boundary pages that straddle `timestamp_filter`
            // so `opts.limit` never counts out-of-range rows and truncates early!
            if let Some((ts_lo, ts_hi)) = timestamp_filter
                && !matched_doc_ids.is_empty()
                && let Some((ts_col_idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME)
            {
                let straddling_pages: Vec<usize> = wave
                    .iter()
                    .copied()
                    .filter(|&p| {
                        let z = self.shared.meta.zones[p];
                        z.ts_min < ts_lo || z.ts_max >= ts_hi
                    })
                    .collect();
                if !straddling_pages.is_empty() {
                    let ts_pt = self.get_page_table(ts_col_idx)?;
                    let mut pages_with_hits: Vec<usize> = Vec::new();
                    let mut page_hit_set: HashMap<usize, Vec<usize>> = HashMap::new();
                    for (pos, &doc_id) in matched_doc_ids.iter().enumerate() {
                        let (p, _) = self.locate_page(doc_id);
                        if straddling_pages.contains(&p) {
                            page_hit_set.entry(p).or_default().push(pos);
                        }
                    }
                    for &p in &straddling_pages {
                        if page_hit_set.contains_key(&p) {
                            pages_with_hits.push(p);
                        }
                    }
                    if !pages_with_hits.is_empty() {
                        let ts_ranges: Vec<Range<u64>> = pages_with_hits
                            .iter()
                            .map(|&p| {
                                let pm = &ts_pt[p];
                                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                s..s + u64::from(pm.comp_len)
                            })
                            .collect();
                        let ts_fetched =
                            self.storage.fetch_many(ts_ranges, opts.coalesce_gap_bytes)?;
                        let mut keep = vec![true; matched_doc_ids.len()];
                        for (&p, raw) in pages_with_hits.iter().zip(&ts_fetched) {
                            let pm = &ts_pt[p];
                            let codec = PageCodec::from_u8(pm.codec)?;
                            let arr = decode_column_page(
                                raw,
                                pm.raw_len,
                                codec,
                                ColDType::Int64,
                                self.shared.meta.zones[p].row_count as usize,
                                &mut inline_dec,
                                &mut inline_scratch,
                            )?;
                            let ts_arr = arr
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .ok_or_else(|| {
                                    VixError::Malformed("v4 _timestamp is not Int64".into())
                                })?;
                            for &pos in &page_hit_set[&p] {
                                let (_, local_r) = self.locate_page(matched_doc_ids[pos]);
                                let v = ts_arr.value(local_r as usize);
                                if v < ts_lo || v >= ts_hi {
                                    keep[pos] = false;
                                }
                            }
                        }
                        let mut write_i = 0;
                        for read_i in 0..matched_doc_ids.len() {
                            if keep[read_i] {
                                matched_doc_ids[write_i] = matched_doc_ids[read_i];
                                write_i += 1;
                            }
                        }
                        matched_doc_ids.truncate(write_i);
                    }
                }
            }
            if let Some(lim) = opts.limit
                && matched_doc_ids.len() >= lim
            {
                matched_doc_ids.truncate(lim);
                break;
            }
        }
        Ok(matched_doc_ids)
    }

    /// Direct dictionary-domain `GROUP BY col` count across a page range (zero string expansion
    /// for `DictUtf8` pages; automatic fallback to decoded strings for high-card `Zstd1Utf8` pages).
    pub fn group_count_utf8(
        &self,
        column: &str,
        row_filter: Option<&[u64]>,
        page_range: Range<usize>,
        opts: &VixV4ScanOptions,
    ) -> Result<HashMap<String, u64>> {
        let _guard = ActiveScanGuard::enter();
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(column) else {
            return Ok(HashMap::new());
        };
        if col_entry.dtype != ColDType::Utf8 || col_entry.non_null_count == 0 {
            return Ok(HashMap::new());
        }
        let page_table = self.get_page_table(col_idx)?;
        let p_end = page_range.end.min(self.shared.meta.zones.len());
        let p_start = page_range.start.min(p_end);

        // Optional per-page local row lists when a filter is supplied.
        let mut by_page: HashMap<usize, Vec<u32>> = HashMap::new();
        let active_pages: Vec<usize> = if let Some(rows) = row_filter {
            for &doc_id in rows {
                let (p, local_r) = self.locate_page(doc_id);
                if p >= p_start && p < p_end {
                    by_page.entry(p).or_default().push(local_r);
                }
            }
            let mut ps: Vec<usize> = by_page
                .keys()
                .copied()
                .filter(|&p| page_table[p].non_null_count > 0)
                .collect();
            ps.sort_unstable();
            ps
        } else {
            (p_start..p_end)
                .filter(|&p| page_table[p].non_null_count > 0)
                .collect()
        };
        if active_pages.is_empty() {
            return Ok(HashMap::new());
        }

        let ranges: Vec<Range<u64>> = active_pages
            .iter()
            .map(|&p| {
                let pm = &page_table[p];
                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                s..s + u64::from(pm.comp_len)
            })
            .collect();
        let fetched = self.storage.fetch_many(ranges, opts.coalesce_gap_bytes)?;

        let threads = resolve_threads(opts.decode_threads).min(active_pages.len().max(1));
        if threads <= 1 || active_pages.len() < 4 {
            let mut dec = Decompressor::new()
                .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
            let mut scratch = Vec::with_capacity(256 * 1024);
            let mut counts: HashMap<String, u64> = HashMap::new();
            for (&p, bytes) in active_pages.iter().zip(fetched.iter()) {
                let pm = &page_table[p];
                let codec = PageCodec::from_u8(pm.codec)?;
                let row_count = self.shared.meta.zones[p].row_count as usize;
                let local_rows = row_filter.and_then(|_| by_page.get(&p).map(Vec::as_slice));
                if codec == PageCodec::DictUtf8 {
                    let view = decode_dict_utf8_view(bytes, row_count, &mut dec)?;
                    for (k, c) in view.group_counts(local_rows) {
                        *counts.entry(k).or_insert(0) += c;
                    }
                } else {
                    let arr = decode_column_page(
                        bytes,
                        pm.raw_len,
                        codec,
                        ColDType::Utf8,
                        row_count,
                        &mut dec,
                        &mut scratch,
                    )?;
                    let sa = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                    match local_rows {
                        None => {
                            for i in 0..sa.len() {
                                if sa.is_valid(i) {
                                    *counts.entry(sa.value(i).to_string()).or_insert(0) += 1;
                                }
                            }
                        }
                        Some(rows) => {
                            for &r in rows {
                                let i = r as usize;
                                if sa.is_valid(i) {
                                    *counts.entry(sa.value(i).to_string()).or_insert(0) += 1;
                                }
                            }
                        }
                    }
                }
            }
            return Ok(counts);
        }
        let per_t = active_pages.len().div_ceil(threads);
        let mut partial_maps: Vec<HashMap<String, u64>> = Vec::with_capacity(threads);

        std::thread::scope(|s| -> Result<()> {
            let mut handles = Vec::new();
            for t in 0..threads {
                let lo = t * per_t;
                if lo >= active_pages.len() {
                    break;
                }
                let hi = (lo + per_t).min(active_pages.len());
                let p_slice = &active_pages[lo..hi];
                let b_slice = &fetched[lo..hi];
                let pt_ref = &page_table;
                let zones_ref = &self.shared.meta.zones;
                let by_page_ref = &by_page;
                let has_filter = row_filter.is_some();
                handles.push(s.spawn(move || -> Result<HashMap<String, u64>> {
                    let mut dec = Decompressor::new()
                        .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
                    let mut scratch = Vec::with_capacity(256 * 1024);
                    let mut counts: HashMap<String, u64> = HashMap::new();
                    for (&p, bytes) in p_slice.iter().zip(b_slice.iter()) {
                        let pm = &pt_ref[p];
                        let codec = PageCodec::from_u8(pm.codec)?;
                        let row_count = zones_ref[p].row_count as usize;
                        let local_rows = if has_filter {
                            by_page_ref.get(&p).map(Vec::as_slice)
                        } else {
                            None
                        };
                        if codec == PageCodec::DictUtf8 {
                            let view = decode_dict_utf8_view(bytes, row_count, &mut dec)?;
                            for (k, c) in view.group_counts(local_rows) {
                                *counts.entry(k).or_insert(0) += c;
                            }
                        } else {
                            let arr = decode_column_page(
                                bytes,
                                pm.raw_len,
                                codec,
                                ColDType::Utf8,
                                row_count,
                                &mut dec,
                                &mut scratch,
                            )?;
                            let sa = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                            match local_rows {
                                None => {
                                    for i in 0..sa.len() {
                                        if sa.is_valid(i) {
                                            *counts.entry(sa.value(i).to_string()).or_insert(0) += 1;
                                        }
                                    }
                                }
                                Some(rows) => {
                                    for &r in rows {
                                        let i = r as usize;
                                        if sa.is_valid(i) {
                                            *counts.entry(sa.value(i).to_string()).or_insert(0) += 1;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(counts)
                }));
            }
            for h in handles {
                partial_maps.push(
                    h.join()
                        .map_err(|_| VixError::Malformed("v4 group_count panic".into()))??,
                );
            }
            Ok(())
        })?;

        let mut merged = HashMap::new();
        for m in partial_maps {
            for (k, v) in m {
                *merged.entry(k).or_insert(0) += v;
            }
        }
        Ok(merged)
    }

    /// Scan a page range (enables Stripe / Intra-File parallel DataFusion partitioning!)
    /// with 8,192-row page-level pruning, optional row-selection, optional whole-page SIMD
    /// string pre-filters, universal late `_source` materialization, and multi-core decode!
    #[allow(clippy::too_many_arguments)]
    pub fn scan_page_range(
        &self,
        page_range: Range<usize>,
        projection: &[&str],
        row_selection: Option<&[u64]>,
        timestamp_filter: Option<(i64, i64)>,
        column_bounds: &[ColumnBound],
        str_predicates: &[VixV4StrPredicate],
        opts: &VixV4ScanOptions,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.scan_page_range_inner(
            page_range,
            projection,
            row_selection,
            None,
            timestamp_filter,
            column_bounds,
            str_predicates,
            None,
            opts,
            None,
            on_batch,
        )
    }

    /// Same as [`Self::scan_page_range`], with an optional caller-supplied
    /// [`VixV4PageFilter`] evaluated on each wave's surviving pages BEFORE fetching
    /// `_source` micro-blocks and non-filter projected columns.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_page_range_with_filter(
        &self,
        page_range: Range<usize>,
        projection: &[&str],
        row_selection: Option<&[u64]>,
        timestamp_filter: Option<(i64, i64)>,
        column_bounds: &[ColumnBound],
        str_predicates: &[VixV4StrPredicate],
        page_filter: Option<&mut VixV4PageFilter<'_>>,
        opts: &VixV4ScanOptions,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.scan_page_range_inner(
            page_range,
            projection,
            row_selection,
            None,
            timestamp_filter,
            column_bounds,
            str_predicates,
            page_filter,
            opts,
            None,
            on_batch,
        )
    }

    /// Stream `page_range` wave-by-wave while invoking `on_before_wave` BEFORE
    /// fetching or decoding each wave (so callers such as k-way merge cursors
    /// can park on a decode gate while holding zero decoded page buffers, yet
    /// resolve column schemas/page tables and decode every v4 page only once).
    pub fn scan_page_range_gated(
        &self,
        page_range: Range<usize>,
        projection: &[&str],
        opts: &VixV4ScanOptions,
        on_before_wave: &mut dyn FnMut() -> Result<()>,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.scan_page_range_inner(
            page_range,
            projection,
            None,
            None,
            None,
            &[],
            &[],
            None,
            opts,
            Some(on_before_wave),
            on_batch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_page_range_inner(
        &self,
        page_range: Range<usize>,
        projection: &[&str],
        row_selection: Option<&[u64]>,
        page_row_clips: Option<&HashMap<usize, Range<u32>>>,
        timestamp_filter: Option<(i64, i64)>,
        column_bounds: &[ColumnBound],
        str_predicates: &[VixV4StrPredicate],
        mut page_filter: Option<&mut VixV4PageFilter<'_>>,
        opts: &VixV4ScanOptions,
        mut on_before_wave: Option<&mut dyn FnMut() -> Result<()>>,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        if self.shared.meta.row_count == 0 || projection.is_empty() {
            return Ok(());
        }
        let p_end = page_range.end.min(self.shared.meta.zones.len());
        let p_start = page_range.start.min(p_end);
        if p_start >= p_end {
            return Ok(());
        }
        let _scan_guard = ActiveScanGuard::enter();

        // 1. Resolve projected schema and column indices.
        let mut proj_fields = Vec::with_capacity(projection.len());
        let mut proj_col_indices: Vec<Option<usize>> = Vec::with_capacity(projection.len());
        let mut wants_source = false;
        let mut wants_original = false;
        let mut preload_cols: Vec<usize> = Vec::with_capacity(
            projection.len() + column_bounds.len() + str_predicates.len() + 1,
        );
        let utf8_dt = if opts.utf8_as_view {
            DataType::Utf8View
        } else {
            DataType::Utf8
        };
        for &name in projection {
            if name == SOURCE_COL_NAME {
                wants_source = true;
                proj_fields.push(Field::new(SOURCE_COL_NAME, utf8_dt.clone(), false));
                proj_col_indices.push(None);
            } else if name == ORIGINAL_DATA_COL_NAME {
                wants_original = true;
                proj_fields.push(Field::new(ORIGINAL_DATA_COL_NAME, utf8_dt.clone(), true));
                proj_col_indices.push(None);
            } else if let Some((idx, entry)) = self.shared.meta.find_column(name) {
                let nullable = name != TIMESTAMP_COL_NAME;
                let arrow_dt = if entry.dtype == ColDType::Utf8 && !opts.utf8_as_view {
                    DataType::Utf8
                } else {
                    entry.dtype.to_arrow()
                };
                proj_fields.push(Field::new(name, arrow_dt, nullable));
                proj_col_indices.push(Some(idx));
                preload_cols.push(idx);
            } else {
                // Absent column in dynamic schema -> typed NULL fallback.
                proj_fields.push(Field::new(name, utf8_dt.clone(), true));
                proj_col_indices.push(None);
            }
        }
        let out_schema: SchemaRef = Arc::new(Schema::new(proj_fields));

        // Collect filter column indices and batch-fetch ALL missing v2 page tables in ONE RTT!
        for sp in str_predicates {
            match self.shared.meta.find_column(&sp.column) {
                Some((idx, entry)) => {
                    if entry.non_null_count == 0 {
                        return Ok(());
                    }
                    if entry.dtype == ColDType::Utf8 {
                        preload_cols.push(idx);
                    }
                }
                None if self.shared.meta.columns_complete
                    && !super::is_reserved_non_col(&sp.column) =>
                {
                    return Ok(());
                }
                None => {}
            }
        }
        for b in column_bounds {
            match self.shared.meta.find_column(&b.column) {
                Some((idx, _)) => preload_cols.push(idx),
                None if self.shared.meta.columns_complete
                    && !super::is_reserved_non_col(&b.column) =>
                {
                    return Ok(());
                }
                None => {}
            }
        }
        if timestamp_filter.is_some()
            && let Some((ts_idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME)
        {
            preload_cols.push(ts_idx);
        }
        if let Some(pf) = page_filter.as_deref() {
            for col_name in &pf.columns {
                if let Some((idx, _)) = self.shared.meta.find_column(col_name) {
                    preload_cols.push(idx);
                }
            }
        }
        self.preload_page_tables(&preload_cols)?;

        // 2. Resolve `str_predicates` column metadata & page tables.
        let mut str_filter_cols: Vec<(usize, &VixV4StrPredicate, Arc<Vec<PageMeta>>)> =
            Vec::with_capacity(str_predicates.len());
        for sp in str_predicates {
            if let Some((idx, entry)) = self.shared.meta.find_column(&sp.column)
                && entry.dtype == ColDType::Utf8
            {
                str_filter_cols.push((idx, sp, self.get_page_table(idx)?));
            }
        }

        // Resolve optional `page_filter` column page tables and Arrow schema once.
        type PageFilterCol = Option<(usize, ColDType, Arc<Vec<PageMeta>>)>;
        let mut page_filter_cols: Vec<PageFilterCol> = Vec::new();
        let mut page_filter_schema: Option<SchemaRef> = None;
        if let Some(pf) = page_filter.as_deref() {
            let mut pf_fields = Vec::with_capacity(pf.columns.len());
            page_filter_cols.reserve(pf.columns.len());
            for col_name in &pf.columns {
                if let Some((idx, entry)) = self.shared.meta.find_column(col_name) {
                    let nullable = col_name != TIMESTAMP_COL_NAME;
                    let arrow_dt = if entry.dtype == ColDType::Utf8 && !opts.utf8_as_view {
                        DataType::Utf8
                    } else {
                        entry.dtype.to_arrow()
                    };
                    pf_fields.push(Field::new(col_name, arrow_dt, nullable));
                    page_filter_cols.push(Some((idx, entry.dtype, self.get_page_table(idx)?)));
                } else {
                    pf_fields.push(Field::new(col_name, utf8_dt.clone(), true));
                    page_filter_cols.push(None);
                }
            }
            page_filter_schema = Some(Arc::new(Schema::new(pf_fields)));
        }

        // Validate bounds and canonicalize (sort + dedup) caller selection so
        // `locate_page` never loses rows or indexes OOB.
        let effective_selection_owned: Option<Vec<u64>> = if let Some(sel) = row_selection {
            for &doc_id in sel {
                if doc_id >= self.shared.meta.row_count {
                    return Err(VixError::Malformed(format!(
                        "v4 doc_id {doc_id} >= row_count {}",
                        self.shared.meta.row_count
                    )));
                }
            }
            let mut v = sel.to_vec();
            if v.windows(2).any(|w| w[0] >= w[1]) {
                v.sort_unstable();
                v.dedup();
            }
            Some(v)
        } else {
            None
        };
        if effective_selection_owned.as_ref().is_some_and(Vec::is_empty) {
            return Ok(());
        }

        // 3. Load page tables for bound columns (for 8,192-row page-level pruning!).
        let mut bound_tables: Vec<(&ColumnBound, Option<Arc<Vec<PageMeta>>>)> =
            Vec::with_capacity(column_bounds.len());
        for b in column_bounds {
            let pt = match self.shared.meta.find_column(&b.column) {
                Some((idx, _)) => Some(self.get_page_table(idx)?),
                None if self.shared.meta.columns_complete
                    && !super::is_reserved_non_col(&b.column) =>
                {
                    return Ok(());
                }
                None => None,
            };
            bound_tables.push((b, pt));
        }

        // Group row selections by page.
        let mut sel_by_page: HashMap<usize, Vec<u32>> = HashMap::new();
        let candidate_pages: Vec<usize> = if let Some(ref sel) = effective_selection_owned {
            for &doc_id in sel {
                let (p, local_r) = self.locate_page(doc_id);
                if p >= p_start && p < p_end {
                    sel_by_page
                        .entry(p)
                        .or_default()
                        .push(local_r);
                }
            }
            let mut ps: Vec<usize> = sel_by_page.keys().copied().collect();
            ps.sort_unstable();
            ps
        } else {
            (p_start..p_end).collect()
        };

        // Prune pages using 8,192-row zone map + per-page column min/max/non_null!
        let mut active_pages = Vec::with_capacity(candidate_pages.len());
        'page: for p in candidate_pages {
            let z = self.shared.meta.zones[p];
            if z.row_count == 0 {
                continue;
            }
            if let Some((ts_lo, ts_hi)) = timestamp_filter
                && (z.ts_max < ts_lo || z.ts_min >= ts_hi)
            {
                continue;
            }
            for (b, pt_opt) in &bound_tables {
                if let Some(pt) = pt_opt {
                    let pm = &pt[p];
                    if StatScalar::can_prune(
                        u64::from(pm.non_null_count),
                        pm.min.as_ref(),
                        pm.max.as_ref(),
                        b,
                    ) {
                        continue 'page;
                    }
                }
            }
            for (_, _, pt) in &str_filter_cols {
                let pm = &pt[p];
                if pm.non_null_count == 0 || pm.codec == PageCodec::AllNull as u8 {
                    continue 'page;
                }
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(());
        }

        // 4. Load page tables for projected analytical columns only (O(projected cols)!).
        let mut proj_page_tables: Vec<Option<(ColDType, Arc<Vec<PageMeta>>)>> =
            Vec::with_capacity(projection.len());
        for col_idx_opt in &proj_col_indices {
            if let Some(idx) = col_idx_opt {
                proj_page_tables.push(Some((
                    self.shared.meta.columns[*idx].dtype,
                    self.get_page_table(*idx)?,
                )));
            } else {
                proj_page_tables.push(None);
            }
        }

        // 5. Stream in parallel multi-page waves (double-buffered IO + parallel CPU decode!).
        // Prepare filter column page tables for exact row-level filtering of straddling
        // `timestamp_filter` pages and non-fully-contained `column_bounds` pages — this
        // guarantees exact `ts_range`/`bounds`/`limit` semantics AND enables late `_source`
        // materialization for numeric/equality filters too!
        let ts_filter_info: Option<(usize, Arc<Vec<PageMeta>>)> = if timestamp_filter.is_some() {
            match self.shared.meta.find_column(TIMESTAMP_COL_NAME) {
                Some((idx, _)) => Some((idx, self.get_page_table(idx)?)),
                None => None,
            }
        } else {
            None
        };
        let bound_filter_cols: Vec<(usize, &ColumnBound, ColDType, Arc<Vec<PageMeta>>)> =
            column_bounds
                .iter()
                .filter_map(|b| {
                    let (idx, entry) = self.shared.meta.find_column(&b.column)?;
                    let pt = self.get_page_table(idx).ok()?;
                    Some((idx, b, entry.dtype, pt))
                })
                .collect();

        // When `opts.limit` is set and there are NO row-level filters (no selection,
        // no str predicates, no column bounds, and every prefix page is fully inside
        // `timestamp_filter`), clip `active_pages` and the final page's row range to
        // `limit` BEFORE fetching `_source` micro-blocks! Otherwise `SELECT * LIMIT 50`
        // would fetch all micro-blocks of Page 0..N only to discard rows 50..8192.
        let mut owned_limit_clips: Option<HashMap<usize, Range<u32>>> = None;
        if let Some(limit) = opts.limit
            && effective_selection_owned.is_none()
            && str_filter_cols.is_empty()
            && bound_filter_cols.is_empty()
            && page_filter.is_none()
        {
            if limit == 0 {
                return Ok(());
            }
            let mut acc = 0usize;
            let mut can_clip = true;
            let mut prefix_len = 0usize;
            for &p in &active_pages {
                let z = self.shared.meta.zones[p];
                if timestamp_filter.is_some_and(|(lo, hi)| z.ts_min < lo || z.ts_max >= hi) {
                    can_clip = false;
                    break;
                }
                let rc = z.row_count;
                let (cs, ce) = match page_row_clips.and_then(|m| m.get(&p)) {
                    Some(c) => (c.start.min(rc), c.end.min(rc)),
                    None => (0, rc),
                };
                let avail = ce.saturating_sub(cs) as usize;
                prefix_len += 1;
                acc += avail;
                if acc >= limit {
                    break;
                }
            }
            if can_clip && prefix_len > 0 {
                active_pages.truncate(prefix_len);
                let mut clips = page_row_clips.cloned().unwrap_or_default();
                let mut rem = limit;
                for &p in &active_pages {
                    let rc = self.shared.meta.zones[p].row_count;
                    let (cs, ce) = match clips.get(&p) {
                        Some(c) => (c.start.min(rc), c.end.min(rc)),
                        None => (0, rc),
                    };
                    let avail = ce.saturating_sub(cs) as usize;
                    if avail > rem {
                        clips.insert(p, cs..(cs + rem as u32));
                        rem = 0;
                    } else {
                        rem -= avail;
                    }
                }
                owned_limit_clips = Some(clips);
            }
        }
        let effective_clips: Option<&HashMap<usize, Range<u32>>> =
            owned_limit_clips.as_ref().or(page_row_clips);

        let threads = resolve_threads(opts.decode_threads);
        let high_fanout = ACTIVE_V4_SCANS.load(Ordering::Relaxed) > 8;
        let has_page_filter = page_filter.is_some();
        let avg_src_per_page: u64 = {
            let total_pages = self.shared.meta.zones.len().max(1) as u64;
            let src_blob_len = self
                .shared
                .source_blob_range
                .end
                .saturating_sub(self.shared.source_blob_range.start);
            src_blob_len / total_pages
        };
        // Decouple IO batch size from `decode_threads` and size waves adaptively to projected
        // column bytes (targeting ~6–8 MiB per wave, aligned to 64-page stripes):
        // - Small/narrow files (<= 8 MiB projected bytes, e.g. apisix 0.93 MB) read in 1 single wave!
        // - Large multi-stripe files (e.g. vpc 20.7 MB across 22 stripes) read 256 pages (4 stripes,
        //   ~3.8 MiB/wave) -> 6 waves instead of 43 waves!
        let io_wave = if opts.io_wave_pages > 0 {
            opts.io_wave_pages
        } else if !wants_source && opts.limit.is_none() {
            // Size every analytical wave (both plain scans and string-filtered scans like
            // `match_all` / `re_match`) by actual compressed bytes per page rather than a
            // fixed page count. When many partitions run concurrently (`ACTIVE_V4_SCANS > 8`),
            // cap waves to ~3 MiB so 64 partitions never slam 1.6 GB into the 256 MiB ByteGate
            // (fixing FIFO convoy admission waits on wide `body` scans such as P4a).
            let mut counted_cols: Vec<usize> = Vec::new();
            let mut total_wave_bytes = 0u64;
            for &p in &active_pages {
                counted_cols.clear();
                for &(cidx, _, ref pt) in &str_filter_cols {
                    if !counted_cols.contains(&cidx) {
                        counted_cols.push(cidx);
                        total_wave_bytes += u64::from(pt[p].comp_len);
                    }
                }
                for pf_opt in &page_filter_cols {
                    if let Some((cidx, _, pt)) = pf_opt
                        && !counted_cols.contains(cidx)
                    {
                        counted_cols.push(*cidx);
                        total_wave_bytes += u64::from(pt[p].comp_len);
                    }
                }
                if str_filter_cols.is_empty() && !has_page_filter {
                    for (pi, pt_opt) in proj_page_tables.iter().enumerate() {
                        if let (Some(cidx), Some((_, pt))) = (proj_col_indices[pi], pt_opt)
                            && !counted_cols.contains(&cidx)
                        {
                            counted_cols.push(cidx);
                            total_wave_bytes += u64::from(pt[p].comp_len);
                        }
                    }
                }
            }
            let single_wave_max_bytes: u64 = if high_fanout {
                4 * 1024 * 1024
            } else {
                8 * 1024 * 1024
            };
            let target_wave_bytes: u64 = if high_fanout {
                3 * 1024 * 1024
            } else {
                6 * 1024 * 1024
            };
            if total_wave_bytes <= single_wave_max_bytes {
                active_pages.len().max(1)
            } else {
                let avg_per_page = (total_wave_bytes / (active_pages.len().max(1) as u64)).max(1);
                let target_pages = (target_wave_bytes / avg_per_page) as usize;
                if target_pages >= 64 {
                    ((target_pages / 64) * 64).clamp(64, 256)
                } else {
                    target_pages.clamp(4, 64)
                }
            }
        } else if wants_source && (has_page_filter || !str_filter_cols.is_empty()) {
            // Predicate-first `_source` scan: only filter columns are read before pruning, so size
            // waves by actual filter-column compressed bytes (3 MiB high-fanout / 6 MiB solo).
            let mut counted_cols: Vec<usize> = Vec::new();
            let mut total_filter_bytes = 0u64;
            for &p in &active_pages {
                counted_cols.clear();
                for &(cidx, _, ref pt) in &str_filter_cols {
                    if !counted_cols.contains(&cidx) {
                        counted_cols.push(cidx);
                        total_filter_bytes += u64::from(pt[p].comp_len);
                    }
                }
                for pf_opt in &page_filter_cols {
                    if let Some((cidx, _, pt)) = pf_opt
                        && !counted_cols.contains(cidx)
                    {
                        counted_cols.push(*cidx);
                        total_filter_bytes += u64::from(pt[p].comp_len);
                    }
                }
                for &(cidx, _, _, ref pt) in &bound_filter_cols {
                    if !counted_cols.contains(&cidx) {
                        counted_cols.push(cidx);
                        total_filter_bytes += u64::from(pt[p].comp_len);
                    }
                }
            }
            let max_pages = if high_fanout { 32 } else { 64 };
            let min_pages = if high_fanout { 2 } else { 4 };
            let target_bytes: u64 = if high_fanout {
                3 * 1024 * 1024
            } else {
                6 * 1024 * 1024
            };
            let avg_per_page = (total_filter_bytes / (active_pages.len().max(1) as u64)).max(1);
            ((target_bytes / avg_per_page) as usize).clamp(min_pages, max_pages)
        } else if wants_source {
            // Unfiltered/full-page `_source` scan: keep coalesced multi-page compressed IO
            // (~4 MiB high-fanout / ~12 MiB solo) to preserve S3/EBS throughput while bounding
            // per-partition `pread_vec` buffers; decoded `_source` is streamed per page below.
            let mut counted_cols: Vec<usize> = Vec::new();
            let mut total_col_bytes = 0u64;
            for &p in &active_pages {
                counted_cols.clear();
                for (pi, pt_opt) in proj_page_tables.iter().enumerate() {
                    if let (Some(cidx), Some((_, pt))) = (proj_col_indices[pi], pt_opt)
                        && !counted_cols.contains(&cidx)
                    {
                        counted_cols.push(cidx);
                        total_col_bytes += u64::from(pt[p].comp_len);
                    }
                }
            }
            let avg_col_per_page = total_col_bytes / (active_pages.len().max(1) as u64);
            let avg_per_page = avg_src_per_page.saturating_add(avg_col_per_page).max(1);
            if high_fanout {
                ((4u64 * 1024 * 1024) / avg_per_page).clamp(2, 8) as usize
            } else {
                ((12u64 * 1024 * 1024) / avg_per_page).clamp(4, 16) as usize
            }
        } else {
            32
        };
        let max_wave = if opts.max_wave_pages > 0 {
            opts.max_wave_pages
        } else if wants_source || opts.limit.is_none() {
            // Preserve byte-capped `io_wave` instead of letting `threads * 2` expand heavy waves.
            io_wave.max(1)
        } else {
            io_wave.max(threads * 2)
        };
        let progressive_limit_waves = opts.limit.is_some() && opts.max_wave_pages == 0;
        let progressive_str_waves =
            (!str_filter_cols.is_empty() || has_page_filter) && opts.max_wave_pages == 0;
        let progressive_explicit = opts.progressive_wave_start > 0;
        let mut cur_wave_pages = if progressive_explicit {
            opts.progressive_wave_start.min(max_wave).max(1)
        } else if opts.max_wave_pages > 0 {
            opts.max_wave_pages
        } else if progressive_limit_waves {
            // Ramp 1 -> 2 -> 4 -> 8 -> ... when LIMIT is active so selective/common LIMIT 50
            // scans stop on Page 0 instead of pulling 16-32 pages of `_source` up front.
            if wants_source { 1 } else { 2.min(max_wave) }
        } else if progressive_str_waves {
            // Ramp 4 -> 8 -> 16 -> 2*threads so LIMIT-above-filter queries stop on Wave 1
            // while full-scan histograms/counts reach full parallel bandwidth by Wave 4!
            if !wants_source
                && effective_selection_owned
                    .as_ref()
                    .is_some_and(|sel| sel.len() <= 65_536)
            {
                16.min(max_wave)
            } else if !wants_source {
                8.min(max_wave)
            } else {
                4.min(max_wave)
            }
        } else if effective_selection_owned
            .as_ref()
            .is_some_and(|sel| {
                sel.len() <= 65_536 && (!wants_source || (!high_fanout && sel.len() <= 4_096))
            })
        {
            // Sparse point read across many pages/stripes: issue ONE single parallel IO wave
            // (1 S3 RTT instead of splitting 100 point reads across multiple 16-page waves!).
            active_pages.len().max(1)
        } else {
            max_wave
        };

        let collect_wave_all_col_ranges =
            |pages: &[usize]| -> (Vec<(usize, usize)>, Vec<Range<u64>>) {
                let mut keys = Vec::new();
                let mut ranges = Vec::new();
                let mut seen: HashMap<(usize, usize), usize> = HashMap::new();
                let cols_base = self.shared.cols_blob_range.start;
                for &p in pages {
                    if let Some((ts_cidx, ref ts_pt)) = ts_filter_info {
                        let z = self.shared.meta.zones[p];
                        if timestamp_filter.is_some_and(|(lo, hi)| z.ts_min < lo || z.ts_max >= hi)
                            && !seen.contains_key(&(p, ts_cidx))
                        {
                            let pm = &ts_pt[p];
                            if pm.comp_len > 0 {
                                let s = cols_base + pm.byte_offset;
                                seen.insert((p, ts_cidx), ranges.len());
                                keys.push((p, ts_cidx));
                                ranges.push(s..s + u64::from(pm.comp_len));
                            }
                        }
                    }
                    for &(cidx, b, _, ref pt) in &bound_filter_cols {
                        let pm = &pt[p];
                        if pm.comp_len > 0
                            && !page_fully_satisfies_bound(
                                pm,
                                self.shared.meta.zones[p].row_count as usize,
                                b,
                            )
                            && !seen.contains_key(&(p, cidx))
                        {
                            let s = cols_base + pm.byte_offset;
                            seen.insert((p, cidx), ranges.len());
                            keys.push((p, cidx));
                            ranges.push(s..s + u64::from(pm.comp_len));
                        }
                    }
                    // Only prefetch non-filter projected columns when there are no selective
                    // row-level column bounds (otherwise filter-eliminated pages would fetch
                    // projected columns unnecessarily).
                    if bound_filter_cols.is_empty() {
                        for (pi, pt_opt) in proj_page_tables.iter().enumerate() {
                            if let (Some(cidx), Some((_, pt))) = (proj_col_indices[pi], pt_opt)
                                && !seen.contains_key(&(p, cidx))
                            {
                                let pm = &pt[p];
                                if pm.comp_len > 0 {
                                    let s = cols_base + pm.byte_offset;
                                    seen.insert((p, cidx), ranges.len());
                                    keys.push((p, cidx));
                                    ranges.push(s..s + u64::from(pm.comp_len));
                                }
                            }
                        }
                    }
                }
                (keys, ranges)
            };

        let enable_prefetch = self.storage.is_ranged()
            && !wants_source
            && opts.limit.is_none()
            && !progressive_str_waves
            && str_filter_cols.is_empty()
            && !has_page_filter
            && on_before_wave.is_none()
            // Under high multi-file DataFusion concurrency (> 8 active file scans), each partition
            // already drives concurrent async S3/block-cache IO directly on its own scan thread;
            // funneling 50 partitions through the shared prefetch FIFO queue adds head-of-line delay.
            && ACTIVE_V4_SCANS.load(Ordering::Relaxed) <= 8;
        // Intentionally non-blocking on drop: if the scan aborts early or is cancelled,
        // do not stall teardown waiting on an abandoned background S3 prefetch.
        let mut pending_prefetch: Option<(
            Vec<(usize, usize)>,
            PrefetchHandle<Result<Vec<Bytes>>>,
        )> = None;

        // Persistent inline decompressor & scratch reused across ALL waves when `threads <= 1`.
        let mut inline_dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
        let mut inline_scratch = Vec::with_capacity(512 * 1024);
        let mut source_plain_dec: Option<Decompressor<'_>> = None;
        let mut source_dict_decs: HashMap<u16, Decompressor<'_>> = HashMap::new();
        let mut source_scratch: Vec<u8> = Vec::new();
        let proj_col_set: Vec<usize> = proj_col_indices.iter().flatten().copied().collect();

        let mut emitted_rows = 0usize;
        let mut wave_pos = 0usize;
        while wave_pos < active_pages.len() {
            if let Some(before) = on_before_wave.as_mut() {
                before()?;
            }
            let wave_end = (wave_pos + cur_wave_pages).min(active_pages.len());
            let wave = &active_pages[wave_pos..wave_end];
            wave_pos = wave_end;
            if progressive_explicit || progressive_str_waves || progressive_limit_waves {
                cur_wave_pages = (cur_wave_pages * 2).min(max_wave);
            }
            check_read_cancelled()?;

            let mut prefetched_col_bytes: HashMap<(usize, usize), Bytes> = HashMap::new();
            if let Some((keys, handle)) = pending_prefetch.take() {
                let fetched = handle.wait()?;
                for (key, bytes) in keys.into_iter().zip(fetched) {
                    prefetched_col_bytes.insert(key, bytes);
                }
            }
            let next_wave_prefetch = if enable_prefetch && wave_pos < active_pages.len() {
                let next_end = (wave_pos + cur_wave_pages).min(active_pages.len());
                let (nkeys, nranges) =
                    collect_wave_all_col_ranges(&active_pages[wave_pos..next_end]);
                if !nranges.is_empty() {
                    Some((nkeys, nranges))
                } else {
                    None
                }
            } else {
                None
            };

            // 5a. Row-level pre-filter on pages in this wave that straddle `timestamp_filter`
            //     or are not fully contained inside `column_bounds`, plus whole-page SIMD
            //     `memmem` pre-filtering for pushed `str_predicates`. Runs in parallel across
            //     worker threads, reuses prefetched bytes & decoded arrays for any filter column
            //     also in `projection` (zero double IO / zero double decode!), and resolves exact
            //     surviving row IDs BEFORE touching `source_v4`!
            let mut wave_sel_map: HashMap<usize, Vec<u32>> = HashMap::new();
            let mut wave_has_filter_sel = effective_selection_owned.is_some();
            let mut wave_filtered_pages: Vec<usize> = Vec::with_capacity(wave.len());
            let mut filter_needed: Vec<(usize, bool, Vec<usize>, bool)> = Vec::new();
            let mut predecoded_arrays: HashMap<(usize, usize), ArrayRef> = HashMap::new();
            let has_str_filters = !str_filter_cols.is_empty();
            for &p in wave {
                let z = self.shared.meta.zones[p];
                let row_count = z.row_count as usize;
                let needs_ts = timestamp_filter
                    .is_some_and(|(lo, hi)| z.ts_min < lo || z.ts_max >= hi)
                    && ts_filter_info.is_some();
                let mut needed_b = Vec::new();
                for (bi, &(_, b, _, ref pt)) in bound_filter_cols.iter().enumerate() {
                    let pm = &pt[p];
                    if !page_fully_satisfies_bound(pm, row_count, b) {
                        needed_b.push(bi);
                    }
                }
                if needs_ts || !needed_b.is_empty() || has_str_filters {
                    filter_needed.push((p, needs_ts, needed_b, has_str_filters));
                }
            }

            if !filter_needed.is_empty() {
                wave_has_filter_sel = true;
                let mut f_ranges = Vec::new();
                // Deduplicate `(page_idx, meta_col_idx)` across multiple bounds on the same column!
                let mut f_keys: Vec<(usize, usize)> = Vec::new();
                let mut f_seen: HashMap<(usize, usize), usize> = HashMap::new();
                for &(p, needs_ts, ref needed_b, needs_str) in &filter_needed {
                    if needs_ts
                        && let Some((ts_cidx, ref ts_pt)) = ts_filter_info
                    {
                        if !prefetched_col_bytes.contains_key(&(p, ts_cidx))
                            && !f_seen.contains_key(&(p, ts_cidx))
                        {
                            let pm = &ts_pt[p];
                            if pm.comp_len > 0 {
                                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                f_seen.insert((p, ts_cidx), f_ranges.len());
                                f_keys.push((p, ts_cidx));
                                f_ranges.push(s..s + u64::from(pm.comp_len));
                            }
                        }
                    }
                    for &bi in needed_b {
                        let cidx = bound_filter_cols[bi].0;
                        if !prefetched_col_bytes.contains_key(&(p, cidx))
                            && !f_seen.contains_key(&(p, cidx))
                        {
                            let pm = &bound_filter_cols[bi].3[p];
                            if pm.comp_len > 0 {
                                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                f_seen.insert((p, cidx), f_ranges.len());
                                f_keys.push((p, cidx));
                                f_ranges.push(s..s + u64::from(pm.comp_len));
                            }
                        }
                    }
                    if needs_str {
                        for &(cidx, _, ref pt) in &str_filter_cols {
                            if !prefetched_col_bytes.contains_key(&(p, cidx))
                                && !f_seen.contains_key(&(p, cidx))
                            {
                                let pm = &pt[p];
                                if pm.comp_len > 0 {
                                    let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                    f_seen.insert((p, cidx), f_ranges.len());
                                    f_keys.push((p, cidx));
                                    f_ranges.push(s..s + u64::from(pm.comp_len));
                                }
                            }
                        }
                    }
                }
                if !f_ranges.is_empty() {
                    let f_fetched = self.storage.fetch_many(f_ranges, opts.coalesce_gap_bytes)?;
                    for (key, bytes) in f_keys.into_iter().zip(f_fetched) {
                        prefetched_col_bytes.insert(key, bytes);
                    }
                }

                // Evaluate per-page predicates in parallel across worker threads and retain
                // decoded arrays for any column also present in `proj_col_indices`!
                let eval_filter_page = |p: usize,
                                        needs_ts: bool,
                                        needed_b: &[usize],
                                        needs_str: bool,
                                        dec: &mut Decompressor<'_>,
                                        scratch: &mut Vec<u8>|
                 -> Result<(Vec<u32>, Vec<((usize, usize), ArrayRef)>)> {
                    let row_count = self.shared.meta.zones[p].row_count as usize;
                    let clip = page_row_clips.and_then(|m| m.get(&p)).cloned();
                    let mut mask: Vec<bool> = match sel_by_page.get(&p) {
                        Some(prior) => {
                            let mut m = vec![false; row_count];
                            for &r in prior {
                                if clip.as_ref().is_none_or(|c| r >= c.start && r < c.end) {
                                    m[r as usize] = true;
                                }
                            }
                            m
                        }
                        None => match clip {
                            Some(c) => {
                                let mut m = vec![false; row_count];
                                let lo_i = (c.start as usize).min(row_count);
                                let hi_i = (c.end as usize).min(row_count);
                                m[lo_i..hi_i].fill(true);
                                m
                            }
                            None => vec![true; row_count],
                        },
                    };
                    let mut page_decoded: Vec<(usize, ArrayRef)> = Vec::new();
                    if needs_ts
                        && let (Some((ts_lo, ts_hi)), Some((ts_cidx, ts_pt))) =
                            (timestamp_filter, ts_filter_info.as_ref())
                    {
                        let pm = &ts_pt[p];
                        let codec = PageCodec::from_u8(pm.codec)?;
                        let raw = prefetched_col_bytes
                            .get(&(p, *ts_cidx))
                            .map(Bytes::as_ref)
                            .unwrap_or(&[]);
                        let arr = decode_column_page(
                            raw,
                            pm.raw_len,
                            codec,
                            ColDType::Int64,
                            row_count,
                            dec,
                            scratch,
                        )?;
                        let ts_arr = arr
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| {
                                VixError::Malformed("v4 _timestamp is not Int64".into())
                            })?;
                        for (i, keep) in mask.iter_mut().enumerate() {
                            if *keep {
                                let v = ts_arr.value(i);
                                if v < ts_lo || v >= ts_hi {
                                    *keep = false;
                                }
                            }
                        }
                        if proj_col_set.contains(ts_cidx) {
                            page_decoded.push((*ts_cidx, arr));
                        }
                    }
                    for &bi in needed_b {
                        if !mask.iter().any(|&k| k) {
                            break;
                        }
                        let (cidx, bound, dtype, ref pt) = bound_filter_cols[bi];
                        let pm = &pt[p];
                        let codec = PageCodec::from_u8(pm.codec)?;
                        let raw = prefetched_col_bytes
                            .get(&(p, cidx))
                            .map(Bytes::as_ref)
                            .unwrap_or(&[]);
                        let want_array = proj_col_set.contains(&cidx)
                            && !page_decoded.iter().any(|(ci, _)| *ci == cidx);
                        let decoded_opt = apply_column_bound_mask(
                            raw,
                            pm.raw_len,
                            codec,
                            dtype,
                            row_count,
                            bound,
                            want_array,
                            opts.utf8_as_view,
                            &mut mask,
                            dec,
                            scratch,
                        )?;
                        if let Some(arr) = decoded_opt
                            && want_array
                        {
                            page_decoded.push((cidx, arr));
                        }
                    }
                    if needs_str {
                        for &(cidx, pred, ref pt) in &str_filter_cols {
                            if !mask.iter().any(|&k| k) {
                                break;
                            }
                            let pm = &pt[p];
                            let codec = PageCodec::from_u8(pm.codec)?;
                            let raw = prefetched_col_bytes
                                .get(&(p, cidx))
                                .map(Bytes::as_ref)
                                .unwrap_or(&[]);
                            match pred.match_page(
                                raw,
                                pm.raw_len,
                                codec,
                                row_count,
                                Some(&mask),
                                dec,
                                scratch,
                            )? {
                                StringPageMatch::None => {
                                    mask.fill(false);
                                    break;
                                }
                                StringPageMatch::Rows(rows) => {
                                    let mut hit = vec![false; row_count];
                                    for r in rows {
                                        hit[r as usize] = true;
                                    }
                                    for (m, h) in mask.iter_mut().zip(hit) {
                                        *m &= h;
                                    }
                                }
                            }
                        }
                    }
                    let kept: Vec<u32> = mask
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &k)| k.then_some(i as u32))
                        .collect();
                    let mut local_decoded = Vec::new();
                    if !kept.is_empty() {
                        for (ci, arr) in page_decoded {
                            local_decoded.push(((p, ci), arr));
                        }
                    }
                    Ok((kept, local_decoded))
                };

                let fn_len = filter_needed.len();
                let mut filtered_lookup: HashMap<usize, Vec<u32>> =
                    HashMap::with_capacity(fn_len);
                if threads <= 1 || fn_len < 4 {
                    for &(p, needs_ts, ref needed_b, needs_str) in &filter_needed {
                        let (kept, ld) = eval_filter_page(
                            p,
                            needs_ts,
                            needed_b,
                            needs_str,
                            &mut inline_dec,
                            &mut inline_scratch,
                        )?;
                        filtered_lookup.insert(p, kept);
                        for (k, arr) in ld {
                            predecoded_arrays.insert(k, arr);
                        }
                    }
                } else {
                    let f_threads = threads.min(fn_len.max(1));
                    let f_per_t = fn_len.div_ceil(f_threads);
                    std::thread::scope(|s| -> Result<()> {
                        let mut handles = Vec::new();
                        let eval_ref = &eval_filter_page;
                        for t in 0..f_threads {
                            let lo = t * f_per_t;
                            if lo >= fn_len {
                                break;
                            }
                            let hi = (lo + f_per_t).min(fn_len);
                            let slice = &filter_needed[lo..hi];
                            handles.push(s.spawn(move || -> Result<(Vec<(usize, Vec<u32>)>, Vec<((usize, usize), ArrayRef)>)> {
                                let mut dec = Decompressor::new().map_err(|e| {
                                    VixError::Malformed(format!("v4 filter zstd dec: {e}"))
                                })?;
                                let mut scratch = Vec::with_capacity(256 * 1024);
                                let mut local_kept = Vec::with_capacity(hi - lo);
                                let mut local_decoded = Vec::new();
                                for &(p, needs_ts, ref needed_b, needs_str) in slice {
                                    let (kept, ld) = eval_ref(
                                        p,
                                        needs_ts,
                                        needed_b,
                                        needs_str,
                                        &mut dec,
                                        &mut scratch,
                                    )?;
                                    local_kept.push((p, kept));
                                    local_decoded.extend(ld);
                                }
                                Ok((local_kept, local_decoded))
                            }));
                        }
                        for h in handles {
                            let (lk, ld) = h
                                .join()
                                .map_err(|_| VixError::Malformed("v4 filter eval panic".into()))??;
                            for (p, kept) in lk {
                                filtered_lookup.insert(p, kept);
                            }
                            for (k, arr) in ld {
                                predecoded_arrays.insert(k, arr);
                            }
                        }
                        Ok(())
                    })?;
                }
                for &p in wave {
                    if let Some(kept) = filtered_lookup.remove(&p) {
                        if !kept.is_empty() {
                            wave_sel_map.insert(p, kept);
                            wave_filtered_pages.push(p);
                        }
                    } else if let Some(prior) = sel_by_page.get(&p) {
                        if !prior.is_empty() {
                            wave_sel_map.insert(p, prior.clone());
                            wave_filtered_pages.push(p);
                        }
                    } else if let Some(clip) = effective_clips.and_then(|m| m.get(&p)) {
                        if clip.start < clip.end {
                            wave_sel_map.insert(p, (clip.start..clip.end).collect());
                            wave_filtered_pages.push(p);
                        }
                    } else {
                        let rc = self.shared.meta.zones[p].row_count;
                        wave_sel_map.insert(p, (0..rc).collect());
                        wave_filtered_pages.push(p);
                    }
                }
                if wave_filtered_pages.is_empty() {
                    if let Some((nkeys, nranges)) = next_wave_prefetch {
                        let st = self.storage.clone();
                        let gap = opts.coalesce_gap_bytes;
                        let h = V4PrefetchPool::global()
                            .submit(move || st.fetch_many(nranges, gap));
                        pending_prefetch = Some((nkeys, h));
                    }
                    continue;
                }
            } else {
                wave_filtered_pages.extend_from_slice(wave);
            }
            let mut wave_sel_in_map = !filter_needed.is_empty();

            // 5a-ii. Optional caller-supplied page filter (e.g. `LateSourcePredicate`):
            //        evaluated on surviving pages BEFORE non-filter projected columns and `_source`.
            let mut disable_page_filter = false;
            if let Some(pf) = page_filter.as_mut()
                && !wave_filtered_pages.is_empty()
            {
                let pf_schema = page_filter_schema.as_ref().unwrap();
                let mut pf_ranges = Vec::new();
                let mut pf_keys: Vec<(usize, usize)> = Vec::new();
                let mut pf_seen: HashMap<(usize, usize), usize> = HashMap::new();
                for &p in &wave_filtered_pages {
                    for pf_opt in &page_filter_cols {
                        if let Some((cidx, _, pt)) = pf_opt
                            && !predecoded_arrays.contains_key(&(p, *cidx))
                            && !prefetched_col_bytes.contains_key(&(p, *cidx))
                            && !pf_seen.contains_key(&(p, *cidx))
                        {
                            let pm = &pt[p];
                            if pm.comp_len > 0 {
                                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                pf_seen.insert((p, *cidx), pf_ranges.len());
                                pf_keys.push((p, *cidx));
                                pf_ranges.push(s..s + u64::from(pm.comp_len));
                            }
                        }
                    }
                }
                if !pf_ranges.is_empty() {
                    let pf_cap: u64 = if high_fanout {
                        3 * 1024 * 1024
                    } else {
                        6 * 1024 * 1024
                    };
                    let total_pf_bytes: u64 = pf_ranges.iter().map(|r| r.end - r.start).sum();
                    if total_pf_bytes <= pf_cap || pf_ranges.len() <= 1 {
                        let fetched = self.storage.fetch_many(pf_ranges, opts.coalesce_gap_bytes)?;
                        for (key, bytes) in pf_keys.into_iter().zip(fetched) {
                            prefetched_col_bytes.insert(key, bytes);
                        }
                    } else {
                        let mut start = 0usize;
                        while start < pf_ranges.len() {
                            let mut acc = 0u64;
                            let mut end = start;
                            while end < pf_ranges.len() {
                                let len = pf_ranges[end].end - pf_ranges[end].start;
                                if end > start && acc + len > pf_cap {
                                    break;
                                }
                                acc += len;
                                end += 1;
                            }
                            let fetched = self
                                .storage
                                .fetch_many(pf_ranges[start..end].to_vec(), opts.coalesce_gap_bytes)?;
                            for (key, bytes) in pf_keys[start..end].iter().copied().zip(fetched) {
                                prefetched_col_bytes.insert(key, bytes);
                            }
                            start = end;
                        }
                    }
                }

                let mut pf_sel_map: HashMap<usize, Vec<u32>> =
                    HashMap::with_capacity(wave_filtered_pages.len());
                let mut pf_surviving_pages: Vec<usize> =
                    Vec::with_capacity(wave_filtered_pages.len());
                for (wfi, &p) in wave_filtered_pages.iter().enumerate() {
                    check_read_cancelled()?;
                    let row_count = self.shared.meta.zones[p].row_count as usize;
                    enum PfRows<'a> {
                        Full(usize),
                        Clip(u32, u32),
                        Sel(&'a [u32]),
                    }
                    let pf_rows = if wave_has_filter_sel {
                        let prior = if wave_sel_in_map {
                            wave_sel_map.get(&p).map(Vec::as_slice)
                        } else {
                            sel_by_page.get(&p).map(Vec::as_slice)
                        }
                        .unwrap_or(&[]);
                        PfRows::Sel(prior)
                    } else if let Some(clip) = effective_clips.and_then(|m| m.get(&p)) {
                        let cs = clip.start.min(row_count as u32);
                        let ce = clip.end.min(row_count as u32);
                        if cs == 0 && ce as usize == row_count {
                            PfRows::Full(row_count)
                        } else {
                            PfRows::Clip(cs, ce)
                        }
                    } else {
                        PfRows::Full(row_count)
                    };
                    let batch_rows = match pf_rows {
                        PfRows::Full(n) => n,
                        PfRows::Clip(s, e) => e.saturating_sub(s) as usize,
                        PfRows::Sel(s) => s.len(),
                    };
                    if batch_rows == 0 {
                        predecoded_arrays.retain(|&(pg, _), _| pg != p);
                        continue;
                    }
                    let mut pf_cols_out: Vec<ArrayRef> = Vec::with_capacity(page_filter_cols.len());
                    let mut page_nulls: HashMap<DataType, ArrayRef> = HashMap::new();
                    let mut shared_null = |dt: &DataType| -> ArrayRef {
                        if let Some(arr) = page_nulls.get(dt) {
                            Arc::clone(arr)
                        } else {
                            let arr = new_null_array(dt, batch_rows);
                            page_nulls.insert(dt.clone(), Arc::clone(&arr));
                            arr
                        }
                    };
                    for (fi, pf_opt) in page_filter_cols.iter().enumerate() {
                        let field_dt = pf_schema.field(fi).data_type();
                        let Some((cidx, dtype, pt)) = pf_opt else {
                            pf_cols_out.push(shared_null(field_dt));
                            continue;
                        };
                        let pm = &pt[p];
                        let codec = PageCodec::from_u8(pm.codec)?;
                        let arr = if let Some(cached) = predecoded_arrays.get(&(p, *cidx)) {
                            match pf_rows {
                                PfRows::Full(_) => Arc::clone(cached),
                                PfRows::Clip(s, e) => {
                                    cached.slice(s as usize, (e - s) as usize)
                                }
                                PfRows::Sel(sel) => {
                                    let idx = UInt32Array::from(sel.to_vec());
                                    arrow::compute::take(cached.as_ref(), &idx, None).map_err(|e| {
                                        VixError::Malformed(format!("v4 pf take cached: {e}"))
                                    })?
                                }
                            }
                        } else if codec == PageCodec::AllNull {
                            shared_null(field_dt)
                        } else {
                            let raw = prefetched_col_bytes
                                .get(&(p, *cidx))
                                .map(Bytes::as_ref)
                                .unwrap_or(&[]);
                            // Do NOT cache full-page decoded arrays in `predecoded_arrays` here:
                            // a wide `match_all` across 7 string columns over a 32-page wave
                            // would otherwise pin 32 x ~10 MiB = ~320 MiB/partition until the
                            // wave finishes; compressed bytes remain in `prefetched_col_bytes`
                            // for any surviving projected column.
                            match pf_rows {
                                PfRows::Full(_) => decode_column_page_with_options(
                                    raw,
                                    pm.raw_len,
                                    codec,
                                    *dtype,
                                    row_count,
                                    opts.utf8_as_view,
                                    None,
                                    &mut inline_dec,
                                    &mut inline_scratch,
                                )?,
                                PfRows::Clip(s, e) => {
                                    let sel: Vec<u32> = (s..e).collect();
                                    decode_column_page_with_options(
                                        raw,
                                        pm.raw_len,
                                        codec,
                                        *dtype,
                                        row_count,
                                        opts.utf8_as_view,
                                        Some(&sel),
                                        &mut inline_dec,
                                        &mut inline_scratch,
                                    )?
                                }
                                PfRows::Sel(sel) => decode_column_page_with_options(
                                    raw,
                                    pm.raw_len,
                                    codec,
                                    *dtype,
                                    row_count,
                                    opts.utf8_as_view,
                                    Some(sel),
                                    &mut inline_dec,
                                    &mut inline_scratch,
                                )?,
                            }
                        };
                        pf_cols_out.push(arr);
                    }
                    let narrow_batch = if pf_cols_out.is_empty() {
                        RecordBatch::try_new_with_options(
                            Arc::clone(pf_schema),
                            pf_cols_out,
                            &RecordBatchOptions::new().with_row_count(Some(batch_rows)),
                        )
                    } else {
                        RecordBatch::try_new(Arc::clone(pf_schema), pf_cols_out)
                    }
                    .map_err(|e| VixError::Malformed(format!("v4 pf batch: {e}")))?;
                    let decision = (pf.eval)(&narrow_batch)?;
                    drop(narrow_batch);
                    // Release compressed bytes of filter-only (non-projected) columns immediately.
                    for pf_opt in &page_filter_cols {
                        if let Some((cidx, _, _)) = pf_opt
                            && !proj_col_set.contains(cidx)
                        {
                            prefetched_col_bytes.remove(&(p, *cidx));
                        }
                    }
                    let kept_pos = match decision {
                        VixV4PageFilterDecision::Keep(v) => v,
                        VixV4PageFilterDecision::Disable => {
                            // Fail open for this page and all remaining pages in this wave, then
                            // disable `page_filter` so subsequent waves skip filter-only IO/decode.
                            for &rem_p in &wave_filtered_pages[wfi..] {
                                let rem_rc = self.shared.meta.zones[rem_p].row_count as usize;
                                let rem_rows: Vec<u32> = if wave_has_filter_sel {
                                    if wave_sel_in_map {
                                        wave_sel_map.get(&rem_p).cloned().unwrap_or_default()
                                    } else {
                                        sel_by_page.get(&rem_p).cloned().unwrap_or_default()
                                    }
                                } else if let Some(clip) = effective_clips.and_then(|m| m.get(&rem_p))
                                {
                                    let cs = clip.start.min(rem_rc as u32);
                                    let ce = clip.end.min(rem_rc as u32);
                                    (cs..ce).collect()
                                } else {
                                    (0..rem_rc as u32).collect()
                                };
                                if !rem_rows.is_empty() {
                                    pf_sel_map.insert(rem_p, rem_rows);
                                    pf_surviving_pages.push(rem_p);
                                }
                            }
                            disable_page_filter = true;
                            break;
                        }
                    };
                    if kept_pos.is_empty() {
                        predecoded_arrays.retain(|&(pg, _), _| pg != p);
                        prefetched_col_bytes.retain(|&(pg, _), _| pg != p);
                        continue;
                    }
                    if high_fanout && kept_pos.len().saturating_mul(4) <= row_count {
                        predecoded_arrays.retain(|&(pg, _), _| pg != p);
                    }
                    let mut mapped = Vec::with_capacity(kept_pos.len());
                    for pos in kept_pos {
                        let pos_u = pos as usize;
                        if pos_u >= batch_rows {
                            return Err(VixError::Malformed(format!(
                                "v4 page_filter returned row {pos_u} >= batch_rows {batch_rows}"
                            )));
                        }
                        let local_r = match pf_rows {
                            PfRows::Full(_) => pos,
                            PfRows::Clip(s, _) => s + pos,
                            PfRows::Sel(sel) => sel[pos_u],
                        };
                        mapped.push(local_r);
                    }
                    if mapped.windows(2).any(|w| w[0] >= w[1]) {
                        mapped.sort_unstable();
                        mapped.dedup();
                    }
                    pf_sel_map.insert(p, mapped);
                    pf_surviving_pages.push(p);
                }
                wave_has_filter_sel = true;
                wave_sel_in_map = true;
                wave_sel_map = pf_sel_map;
                wave_filtered_pages = pf_surviving_pages;
                if wave_filtered_pages.is_empty() {
                    if let Some((nkeys, nranges)) = next_wave_prefetch {
                        let st = self.storage.clone();
                        let gap = opts.coalesce_gap_bytes;
                        let h = V4PrefetchPool::global()
                            .submit(move || st.fetch_many(nranges, gap));
                        pending_prefetch = Some((nkeys, h));
                    }
                    continue;
                }
            }
            if disable_page_filter {
                page_filter = None;
            }

            let active_wave = wave_filtered_pages.as_slice();
            // When `opts.limit` is active and row-level selection exists in this wave, trim
            // surviving row IDs to `limit - emitted_rows` BEFORE `fetch_wave_sources` so a
            // filtered `LIMIT 50` never fetches `_source` micro-blocks for rows 50..8192!
            let mut trimmed_sel_owned: Option<HashMap<usize, Vec<u32>>> = None;
            let mut trimmed_wave_owned: Option<Vec<usize>> = None;
            if let Some(limit) = opts.limit
                && wave_has_filter_sel
            {
                let mut rem = limit.saturating_sub(emitted_rows);
                let src_map = if wave_sel_in_map {
                    &wave_sel_map
                } else {
                    &sel_by_page
                };
                let mut t_map = HashMap::with_capacity(active_wave.len());
                let mut t_wave = Vec::with_capacity(active_wave.len());
                for &p in active_wave {
                    if rem == 0 {
                        break;
                    }
                    if let Some(rows) = src_map.get(&p) {
                        let take = rows.len().min(rem);
                        if take > 0 {
                            t_map.insert(p, rows[..take].to_vec());
                            t_wave.push(p);
                            rem -= take;
                        }
                    }
                }
                trimmed_sel_owned = Some(t_map);
                trimmed_wave_owned = Some(t_wave);
            }
            let active_wave = trimmed_wave_owned.as_deref().unwrap_or(active_wave);
            let active_sel_ref: &HashMap<usize, Vec<u32>> = if let Some(ref tm) = trimmed_sel_owned {
                tm
            } else if wave_sel_in_map {
                &wave_sel_map
            } else {
                &sel_by_page
            };

            // Launch NEXT wave's IO asynchronously right BEFORE CPU-decoding this wave!
            if let Some((nkeys, nranges)) = next_wave_prefetch {
                let st = self.storage.clone();
                let gap = opts.coalesce_gap_bytes;
                let h = V4PrefetchPool::global().submit(move || st.fetch_many(nranges, gap));
                pending_prefetch = Some((nkeys, h));
            }

            let _ = wants_original;
            // Bound `_source` compressed IO buffers even when a 32-page predicate-first wave has
            // broad selectivity (50-100% surviving rows): sparse waves (`<= 1,024 / 2,048` rows)
            // stay in 1 single sub-wave for 1-RTT point reads, while broad/unfiltered `_source`
            // waves split into <= 4 MiB (max 8 pages) high-fanout / <= 12 MiB (max 16 pages) solo
            // sub-waves so compressed `pread_vec` buffers are dropped between sub-waves.
            let eager_sel_limit: usize = if high_fanout { 1_024 } else { 2_048 };
            let sub_wave_spans: Vec<Range<usize>> = if !wants_source || active_wave.len() <= 2 {
                vec![0..active_wave.len()]
            } else {
                let total_sel_rows = if wave_has_filter_sel {
                    active_wave
                        .iter()
                        .map(|p| active_sel_ref.get(p).map_or(0, Vec::len))
                        .sum::<usize>()
                } else {
                    usize::MAX
                };
                if wave_has_filter_sel && total_sel_rows <= eager_sel_limit {
                    vec![0..active_wave.len()]
                } else {
                    let src_cap: u64 = if high_fanout {
                        4 * 1024 * 1024
                    } else {
                        12 * 1024 * 1024
                    };
                    let max_sub_pages = if high_fanout { 8 } else { 16 };
                    let mut spans = Vec::new();
                    let mut s_start = 0usize;
                    while s_start < active_wave.len() {
                        let mut acc = 0u64;
                        let mut s_end = s_start;
                        while s_end < active_wave.len() && (s_end - s_start) < max_sub_pages {
                            let p = active_wave[s_end];
                            let rc = (self.shared.meta.zones[p].row_count as u64).max(1);
                            let est = if wave_has_filter_sel {
                                let sr = active_sel_ref.get(&p).map_or(0, Vec::len) as u64;
                                avg_src_per_page
                                    .saturating_mul(sr)
                                    .div_ceil(rc)
                                    .max(16 * 1024)
                            } else {
                                avg_src_per_page.max(16 * 1024)
                            };
                            if s_end > s_start && acc.saturating_add(est) > src_cap {
                                break;
                            }
                            acc = acc.saturating_add(est);
                            s_end += 1;
                        }
                        spans.push(s_start..s_end);
                        s_start = s_end;
                    }
                    spans
                }
            };

            for sub_span in sub_wave_spans {
                let sub_wave = &active_wave[sub_span];
                // Collect ALL needed analytical column page byte ranges for this sub-wave -> ONE IO batch!
                // Skip any `(page, col_idx)` already fetched/decoded during step 5a (zero double IO!).
                let mut ranges = Vec::new();
                let mut range_map: Vec<(usize, usize, usize)> = Vec::new(); // (wave_idx, proj_idx, range_idx)
                let mut page_bytes: Vec<Vec<Option<Bytes>>> =
                    vec![vec![None; projection.len()]; sub_wave.len()];
                for (wi, &p) in sub_wave.iter().enumerate() {
                    for (pi, pt_opt) in proj_page_tables.iter().enumerate() {
                        if let (Some(cidx), Some((_, pt))) = (proj_col_indices[pi], pt_opt) {
                            if predecoded_arrays.contains_key(&(p, cidx)) {
                                continue;
                            }
                            if let Some(cached_raw) = prefetched_col_bytes.get(&(p, cidx)) {
                                page_bytes[wi][pi] = Some(cached_raw.clone());
                                continue;
                            }
                            let pm = &pt[p];
                            if pm.comp_len > 0 {
                                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                                let ridx = ranges.len();
                                ranges.push(s..s + u64::from(pm.comp_len));
                                range_map.push((wi, pi, ridx));
                            }
                        }
                    }
                }
                if !ranges.is_empty() {
                    // Cap Step 5b non-filter projected column fetches to ~3 MiB (high fanout) /
                    // ~6 MiB (solo) per `fetch_many` call so a narrow `str_filter_cols` (e.g. `level`)
                    // paired with a wide projected column (`body`) cannot fire a 12-25 MiB wave into
                    // the 256 MiB ByteGate when many pages survive filtering.
                    let step5b_cap: u64 = if ACTIVE_V4_SCANS.load(Ordering::Relaxed) > 8 {
                        3 * 1024 * 1024
                    } else {
                        6 * 1024 * 1024
                    };
                    let total_r_bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
                    if total_r_bytes <= step5b_cap || ranges.len() <= 1 {
                        let fetched_cols = self.storage.fetch_many(ranges, opts.coalesce_gap_bytes)?;
                        for (wi, pi, ridx) in range_map {
                            page_bytes[wi][pi] = Some(fetched_cols[ridx].clone());
                        }
                    } else {
                        let mut start = 0usize;
                        while start < ranges.len() {
                            let mut acc = 0u64;
                            let mut end = start;
                            while end < ranges.len() {
                                let len = ranges[end].end - ranges[end].start;
                                if end > start && acc + len > step5b_cap {
                                    break;
                                }
                                acc += len;
                                end += 1;
                            }
                            let sub_ranges = ranges[start..end].to_vec();
                            let fetched = self.storage.fetch_many(sub_ranges, opts.coalesce_gap_bytes)?;
                            for (wi, pi, ridx) in &range_map[start..end] {
                                page_bytes[*wi][*pi] = Some(fetched[*ridx - start].clone());
                            }
                            start = end;
                        }
                    }
                }

                // If `_source` is projected, fetch ONLY the micro-blocks covering this sub-wave's surviving rows!
                // Compressed `_source` blocks are fetched in ONE coalesced IO batch per sub-wave, then
                // decoded lazily per page (or in small bounded chunks) so uncompressed `_source`
                // arrays (~14.5 MiB/page) never pile up across the whole wave.
                let wave_source_bytes: Option<WaveSourceBytes> = if wants_source {
                    Some(self.fetch_wave_source_bytes(
                        sub_wave,
                        active_sel_ref,
                        effective_clips,
                        wave_has_filter_sel,
                        eager_sel_limit,
                        opts,
                    )?)
                } else {
                    None
                };

                // Parallel decode of all pages in this sub-wave across worker threads!
                let wave_len = sub_wave.len();
                let decode_one_page = |wi: usize,
                                       p: usize,
                                       source_arr: Option<ArrayRef>,
                                       dec: &mut Decompressor<'_>,
                                       scratch: &mut Vec<u8>|
                 -> Result<RecordBatch> {
                let row_count = self.shared.meta.zones[p].row_count as usize;
                let local_sel = wave_has_filter_sel
                    .then(|| active_sel_ref.get(&p).map(Vec::as_slice))
                    .flatten();
                enum RowExtract<'a> {
                    Full(usize),
                    Slice(usize, usize),
                    Take(&'a [u32]),
                }
                let extract = if let Some(s) = local_sel {
                    if s.is_empty() {
                        RowExtract::Slice(0, 0)
                    } else {
                        let first = s[0] as usize;
                        let last = *s.last().unwrap() as usize;
                        // Only use zero-copy full-page `Slice` when the contiguous selection
                        // covers >25% of the page; sparse contiguous matches (e.g. a single
                        // hit `s.len() == 1` on an 8,192-row `body` page) must use `Take(s)`
                        // so we decode and retain only the matched rows instead of pinning a
                        // 4 MiB string buffer per batch.
                        if last - first + 1 == s.len() && s.len().saturating_mul(4) > row_count {
                            if first == 0 && s.len() == row_count {
                                RowExtract::Full(row_count)
                            } else {
                                RowExtract::Slice(first, s.len())
                            }
                        } else {
                            RowExtract::Take(s)
                        }
                    }
                } else if let Some(clip) = effective_clips.and_then(|m| m.get(&p)) {
                    let c_start = (clip.start as usize).min(row_count);
                    let c_end = (clip.end as usize).min(row_count);
                    if c_start == 0 && c_end == row_count {
                        RowExtract::Full(row_count)
                    } else {
                        RowExtract::Slice(c_start, c_end.saturating_sub(c_start))
                    }
                } else {
                    RowExtract::Full(row_count)
                };
                let out_len = match &extract {
                    RowExtract::Full(n) => *n,
                    RowExtract::Slice(_, len) => *len,
                    RowExtract::Take(idx) => idx.len(),
                };

                // Share one Arrow null array per DataType across all AllNull/absent columns
                // in this page. Wide logs routinely have >2,500 AllNull columns per page, so
                // sharing cuts per-page Arrow null allocation by >1,000x.
                let mut page_nulls: HashMap<DataType, ArrayRef> = HashMap::new();
                let mut shared_null = |dt: &DataType| -> ArrayRef {
                    if let Some(arr) = page_nulls.get(dt) {
                        Arc::clone(arr)
                    } else {
                        let arr = new_null_array(dt, out_len);
                        page_nulls.insert(dt.clone(), Arc::clone(&arr));
                        arr
                    }
                };
                let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.len());
                for (pi, &col_name) in projection.iter().enumerate() {
                    if col_name == SOURCE_COL_NAME {
                        cols.push(Arc::clone(source_arr.as_ref().expect("source_arr missing")));
                    } else if let Some((dtype, pt)) = &proj_page_tables[pi] {
                        let col_arr = if let Some(cidx) = proj_col_indices[pi]
                            && let Some(cached) = predecoded_arrays.get(&(p, cidx))
                        {
                            match &extract {
                                RowExtract::Full(_) => Arc::clone(cached),
                                RowExtract::Slice(off, len) => {
                                    if *len > 0
                                        && len.saturating_mul(4) <= cached.len()
                                        && matches!(
                                            cached.data_type(),
                                            DataType::Utf8
                                                | DataType::LargeUtf8
                                                | DataType::Utf8View
                                                | DataType::Binary
                                                | DataType::LargeBinary
                                                | DataType::BinaryView
                                        )
                                    {
                                        let idx = UInt32Array::from(
                                            (*off as u32..(*off + *len) as u32).collect::<Vec<_>>(),
                                        );
                                        let taken = arrow::compute::take(cached.as_ref(), &idx, None).map_err(
                                            |e| VixError::Malformed(format!("v4 compact slice: {e}")),
                                        )?;
                                        if let Some(sv) = taken.as_any().downcast_ref::<StringViewArray>() {
                                            Arc::new(sv.gc())
                                        } else {
                                            taken
                                        }
                                    } else {
                                        cached.slice(*off, *len)
                                    }
                                }
                                RowExtract::Take(sel) => {
                                    let idx = UInt32Array::from(sel.to_vec());
                                    let taken = arrow::compute::take(cached.as_ref(), &idx, None).map_err(
                                        |e| VixError::Malformed(format!("v4 take cached col: {e}")),
                                    )?;
                                    if sel.len().saturating_mul(4) <= cached.len()
                                        && let Some(sv) = taken.as_any().downcast_ref::<StringViewArray>()
                                    {
                                        Arc::new(sv.gc())
                                    } else {
                                        taken
                                    }
                                }
                            }
                        } else {
                            let pm = &pt[p];
                            let codec = PageCodec::from_u8(pm.codec)?;
                            if codec == PageCodec::AllNull {
                                shared_null(out_schema.field(pi).data_type())
                            } else {
                                let raw = page_bytes[wi][pi].as_deref().unwrap_or(&[]);
                                match &extract {
                                    RowExtract::Full(_) => decode_column_page_with_options(
                                        raw,
                                        pm.raw_len,
                                        codec,
                                        *dtype,
                                        row_count,
                                        opts.utf8_as_view,
                                        None,
                                        dec,
                                        scratch,
                                    )?,
                                    RowExtract::Slice(off, len) => {
                                        if *len > 0 && len.saturating_mul(4) <= row_count {
                                            let sel: Vec<u32> =
                                                (*off as u32..(*off + *len) as u32).collect();
                                            decode_column_page_with_options(
                                                raw,
                                                pm.raw_len,
                                                codec,
                                                *dtype,
                                                row_count,
                                                opts.utf8_as_view,
                                                Some(&sel),
                                                dec,
                                                scratch,
                                            )?
                                        } else {
                                            let full = decode_column_page_with_options(
                                                raw,
                                                pm.raw_len,
                                                codec,
                                                *dtype,
                                                row_count,
                                                opts.utf8_as_view,
                                                None,
                                                dec,
                                                scratch,
                                            )?;
                                            full.slice(*off, *len)
                                        }
                                    }
                                    RowExtract::Take(sel) => decode_column_page_with_options(
                                        raw,
                                        pm.raw_len,
                                        codec,
                                        *dtype,
                                        row_count,
                                        opts.utf8_as_view,
                                        Some(sel),
                                        dec,
                                        scratch,
                                    )?,
                                }
                            }
                        };
                        cols.push(col_arr);
                    } else {
                        cols.push(shared_null(out_schema.field(pi).data_type()));
                    }
                }
                RecordBatch::try_new(Arc::clone(&out_schema), cols)
                    .map_err(|e| VixError::Malformed(format!("v4 build batch: {e}")))
            };

                let mut batches_out: Vec<Option<RecordBatch>> = vec![None; wave_len];
                if threads <= 1 || wave_len < 4 || (wants_source && high_fanout) {
                    // Stream pages directly one-by-one so decoded `_source` (~14.5 MiB/page) is
                    // immediately handed downstream and dropped before decoding the next page!
                    if wants_source && source_plain_dec.is_none() {
                        source_plain_dec = Some(
                            Decompressor::new()
                                .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?,
                        );
                        source_scratch = Vec::with_capacity(256 * 1024);
                    }
                    for (wi, &p) in sub_wave.iter().enumerate() {
                        check_read_cancelled()?;
                        let src_arr = if let Some(ref wsb) = wave_source_bytes {
                            Some(self.decode_wave_source_page(
                                wsb,
                                wi,
                                opts.utf8_as_view,
                                source_plain_dec.as_mut().unwrap(),
                                &mut source_dict_decs,
                                &mut source_scratch,
                            )?)
                        } else {
                            None
                        };
                        let batch =
                            decode_one_page(wi, p, src_arr, &mut inline_dec, &mut inline_scratch)?;
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        if let Some(lim) = opts.limit {
                            let remain = lim.saturating_sub(emitted_rows);
                            if remain == 0 {
                                return Ok(());
                            }
                            if batch.num_rows() > remain {
                                on_batch(batch.slice(0, remain))?;
                                return Ok(());
                            }
                        }
                        emitted_rows += batch.num_rows();
                        on_batch(batch)?;
                    }
                    continue;
                } else if wants_source {
                    // Low-concurrency multi-core `_source` scan: decode in small bounded parallel
                    // chunks (<= 4 pages live at once, <= ~58 MiB peak instead of 32 pages = 464 MiB)
                    // from the single coalesced `wave_source_bytes` IO fetch!
                    let decode_chunk = threads.clamp(1, 4);
                    let wsb_ref = wave_source_bytes.as_ref().unwrap();
                    let dec_ref = &decode_one_page;
                    let mut chunk_start = 0usize;
                    while chunk_start < wave_len {
                        check_read_cancelled()?;
                        let chunk_end = (chunk_start + decode_chunk).min(wave_len);
                        let chunk_len = chunk_end - chunk_start;
                        if chunk_len == 1 {
                            if source_plain_dec.is_none() {
                                source_plain_dec = Some(Decompressor::new().map_err(|e| {
                                    VixError::Malformed(format!("v4 zstd dec: {e}"))
                                })?);
                                source_scratch = Vec::with_capacity(256 * 1024);
                            }
                            let wi = chunk_start;
                            let p = sub_wave[wi];
                            let src_arr = self.decode_wave_source_page(
                                wsb_ref,
                                wi,
                                opts.utf8_as_view,
                                source_plain_dec.as_mut().unwrap(),
                                &mut source_dict_decs,
                                &mut source_scratch,
                            )?;
                            let batch = dec_ref(
                                wi,
                                p,
                                Some(src_arr),
                                &mut inline_dec,
                                &mut inline_scratch,
                            )?;
                            if batch.num_rows() > 0 {
                                if let Some(lim) = opts.limit {
                                    let remain = lim.saturating_sub(emitted_rows);
                                    if remain == 0 {
                                        return Ok(());
                                    }
                                    if batch.num_rows() > remain {
                                        on_batch(batch.slice(0, remain))?;
                                        return Ok(());
                                    }
                                }
                                emitted_rows += batch.num_rows();
                                on_batch(batch)?;
                            }
                            chunk_start = chunk_end;
                            continue;
                        }
                        let mut chunk_batches: Vec<Option<RecordBatch>> = vec![None; chunk_len];
                        std::thread::scope(|s| -> Result<()> {
                            let mut handles = Vec::with_capacity(chunk_len);
                            for rel in 0..chunk_len {
                                let wi = chunk_start + rel;
                                let p = sub_wave[wi];
                                let utf8_as_view = opts.utf8_as_view;
                                handles.push(s.spawn(move || -> Result<(usize, RecordBatch)> {
                                    let mut dec = Decompressor::new().map_err(|e| {
                                        VixError::Malformed(format!("v4 zstd dec: {e}"))
                                    })?;
                                    let mut scratch = Vec::with_capacity(512 * 1024);
                                    let mut src_plain = Decompressor::new().map_err(|e| {
                                        VixError::Malformed(format!("v4 zstd dec: {e}"))
                                    })?;
                                    let mut src_dicts: HashMap<u16, Decompressor<'_>> =
                                        HashMap::new();
                                    let mut src_scratch = Vec::with_capacity(256 * 1024);
                                    let src_arr = self.decode_wave_source_page(
                                        wsb_ref,
                                        wi,
                                        utf8_as_view,
                                        &mut src_plain,
                                        &mut src_dicts,
                                        &mut src_scratch,
                                    )?;
                                    let batch =
                                        dec_ref(wi, p, Some(src_arr), &mut dec, &mut scratch)?;
                                    Ok((rel, batch))
                                }));
                            }
                            for h in handles {
                                let (rel, batch) = h
                                    .join()
                                    .map_err(|_| VixError::Malformed("v4 page decode panic".into()))??;
                                chunk_batches[rel] = Some(batch);
                            }
                            Ok(())
                        })?;
                        for batch in chunk_batches.into_iter().flatten() {
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            if let Some(lim) = opts.limit {
                                let remain = lim.saturating_sub(emitted_rows);
                                if remain == 0 {
                                    return Ok(());
                                }
                                if batch.num_rows() > remain {
                                    on_batch(batch.slice(0, remain))?;
                                    return Ok(());
                                }
                            }
                            emitted_rows += batch.num_rows();
                            on_batch(batch)?;
                        }
                        chunk_start = chunk_end;
                    }
                    continue;
                } else {
                    let decode_t = threads.min(wave_len.max(1));
                    let per_t = wave_len.div_ceil(decode_t);
                    let dec_ref = &decode_one_page;
                    std::thread::scope(|s| -> Result<()> {
                        let mut handles = Vec::new();
                        for t in 0..decode_t {
                            let lo = t * per_t;
                            if lo >= wave_len {
                                break;
                            }
                            let hi = (lo + per_t).min(wave_len);
                            let wave_ref = &sub_wave[lo..hi];
                            handles.push(s.spawn(move || -> Result<Vec<(usize, RecordBatch)>> {
                                let mut dec = Decompressor::new()
                                    .map_err(|e| VixError::Malformed(format!("v4 zstd dec: {e}")))?;
                                let mut scratch = Vec::with_capacity(512 * 1024);
                                let mut local = Vec::with_capacity(hi - lo);
                                for (rel, &p) in wave_ref.iter().enumerate() {
                                    let wi = lo + rel;
                                    local.push((wi, dec_ref(wi, p, None, &mut dec, &mut scratch)?));
                                }
                                Ok(local)
                            }));
                        }
                        for h in handles {
                            let part = h
                                .join()
                                .map_err(|_| VixError::Malformed("v4 page decode panic".into()))??;
                            for (wi, batch) in part {
                                batches_out[wi] = Some(batch);
                            }
                        }
                        Ok(())
                    })?;
                }

                // Emit batches in strict page order (and honor optional LIMIT).
                for batch in batches_out.into_iter().flatten() {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    if let Some(lim) = opts.limit {
                        let remain = lim.saturating_sub(emitted_rows);
                        if remain == 0 {
                            return Ok(());
                        }
                        if batch.num_rows() > remain {
                            on_batch(batch.slice(0, remain))?;
                            return Ok(());
                        }
                    }
                    emitted_rows += batch.num_rows();
                    on_batch(batch)?;
                }
            }
        }
        Ok(())
    }

    fn fetch_wave_source_bytes(
        &self,
        wave: &[usize],
        sel_by_page: &HashMap<usize, Vec<u32>>,
        page_row_clips: Option<&HashMap<usize, Range<u32>>>,
        has_sel: bool,
        eager_sel_limit: usize,
        opts: &VixV4ScanOptions,
    ) -> Result<WaveSourceBytes> {
        if has_sel {
            // Point-read ONLY surviving rows via 64-row micro-blocks in ONE batch!
            let mut total_sel_rows = 0usize;
            for &p in wave {
                total_sel_rows += sel_by_page.get(&p).map_or(0, Vec::len);
            }
            if total_sel_rows <= eager_sel_limit {
                let mut all_docs = Vec::with_capacity(total_sel_rows);
                let mut page_counts = Vec::with_capacity(wave.len());
                for &p in wave {
                    let base = self.shared.page_row_starts[p];
                    let local = sel_by_page.get(&p).map(Vec::as_slice).unwrap_or(&[]);
                    page_counts.push(local.len());
                    for &r in local {
                        all_docs.push(base + u64::from(r));
                    }
                }
                let all_strs = self.read_source_rows(&all_docs, opts)?;
                let mut cursor = 0usize;
                let mut out = Vec::with_capacity(wave.len());
                for cnt in page_counts {
                    let slice = &all_strs[cursor..cursor + cnt];
                    cursor += cnt;
                    if opts.utf8_as_view {
                        out.push(Arc::new(StringViewArray::from_iter_values(
                            slice.iter().map(String::as_str),
                        )) as ArrayRef);
                    } else {
                        out.push(Arc::new(StringArray::from_iter_values(
                            slice.iter().map(String::as_str),
                        )) as ArrayRef);
                    }
                }
                return Ok(WaveSourceBytes::Eager(out));
            }

            // Broad selection (> `eager_sel_limit` rows across multiple pages): fetch all deduplicated
            // micro-blocks in ONE coalesced IO batch, then decode `_source` lazily per page!
            if self.shared.meta.is_v2() {
                let mut touched_stripes = Vec::new();
                for &p in wave {
                    let base = self.shared.page_row_starts[p];
                    if let Some(local) = sel_by_page.get(&p) {
                        for &r in local {
                            let doc_id = base + u64::from(r);
                            if doc_id >= self.shared.meta.row_count {
                                return Err(VixError::Malformed(format!(
                                    "v4 doc_id {doc_id} >= row_count {}",
                                    self.shared.meta.row_count
                                )));
                            }
                            touched_stripes.push(self.locate_stripe(doc_id));
                        }
                    }
                }
                touched_stripes.sort_unstable();
                touched_stripes.dedup();
                self.load_v2_stripe_source_dirs(&touched_stripes)?;
            }
            let mut block_to_slot: BTreeMap<usize, usize> = BTreeMap::new();
            let mut block_metas: Vec<SourceBlockMeta> = Vec::new();
            let mut ranges: Vec<Range<u64>> = Vec::new();
            let mut needed_stripes: Vec<u16> = Vec::new();
            let mut page_reqs: Vec<Vec<(usize, usize)>> = Vec::with_capacity(wave.len());
            for &p in wave {
                let base = self.shared.page_row_starts[p];
                let local = sel_by_page.get(&p).map(Vec::as_slice).unwrap_or(&[]);
                let mut reqs = Vec::with_capacity(local.len());
                for &r in local {
                    let doc_id = base + u64::from(r);
                    if doc_id >= self.shared.meta.row_count {
                        return Err(VixError::Malformed(format!(
                            "v4 doc_id {doc_id} >= row_count {}",
                            self.shared.meta.row_count
                        )));
                    }
                    let (blk_idx, sb, in_blk) = self.locate_source_block_loaded(doc_id)?;
                    let slot = match block_to_slot.get(&blk_idx) {
                        Some(&s) => s,
                        None => {
                            let s = block_metas.len();
                            block_to_slot.insert(blk_idx, s);
                            if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                                needed_stripes.push(sb.stripe_id);
                            }
                            let off = self.shared.source_blob_range.start + sb.byte_offset;
                            ranges.push(off..off + u64::from(sb.comp_len));
                            block_metas.push(sb);
                            s
                        }
                    };
                    reqs.push((slot, in_blk));
                }
                page_reqs.push(reqs);
            }
            needed_stripes.sort_unstable();
            needed_stripes.dedup();
            let (dict_indices, dict_ranges) = self.missing_source_dict_ranges(&needed_stripes);
            let n_dicts = dict_ranges.len();
            let mut combined_ranges = Vec::with_capacity(n_dicts + ranges.len());
            combined_ranges.extend(dict_ranges);
            combined_ranges.extend(ranges);
            let sparse_gap = opts.coalesce_gap_bytes.min(DEFAULT_SOURCE_SPARSE_GAP_BYTES);
            let mut fetched_all = self.storage.fetch_many(combined_ranges, sparse_gap)?;
            let fetched = fetched_all.split_off(n_dicts);
            for (idx, bytes) in dict_indices.into_iter().zip(fetched_all) {
                let _ = self.shared.source_dicts[idx].set(Arc::new(bytes.to_vec()));
            }
            let blocks = block_metas.into_iter().zip(fetched).collect();
            return Ok(WaveSourceBytes::SelectedStreaming { blocks, page_reqs });
        }

        // Full-page `_source` scan for this wave: batch-fetch all micro-blocks spanning `wave`!
        if self.shared.meta.is_v2() {
            let mut touched_stripes = Vec::new();
            for &p in wave {
                let rc = self.shared.meta.zones[p].row_count;
                if rc == 0 {
                    continue;
                }
                let page_base = self.shared.page_row_starts[p];
                let (local_s, local_e) = match page_row_clips.and_then(|m| m.get(&p)) {
                    Some(clip) => (clip.start.min(rc), clip.end.min(rc)),
                    None => (0, rc),
                };
                if local_s < local_e {
                    let s0 = self.locate_stripe(page_base + u64::from(local_s));
                    let s1 = self.locate_stripe(page_base + u64::from(local_e - 1));
                    for sid in s0..=s1 {
                        touched_stripes.push(sid);
                    }
                }
            }
            touched_stripes.sort_unstable();
            touched_stripes.dedup();
            self.load_v2_stripe_source_dirs(&touched_stripes)?;
        }

        let mut page_blk_spans = Vec::with_capacity(wave.len());
        let mut ranges = Vec::new();
        let mut range_blocks: Vec<SourceBlockMeta> = Vec::new();
        let mut needed_stripes = Vec::new();
        for &p in wave {
            let page_base = self.shared.page_row_starts[p];
            let rc = self.shared.meta.zones[p].row_count;
            let (local_s, local_e) = match page_row_clips.and_then(|m| m.get(&p)) {
                Some(clip) => (clip.start.min(rc), clip.end.min(rc)),
                None => (0, rc),
            };
            let expected_rows = (local_e.saturating_sub(local_s)) as usize;
            let row_start = page_base + u64::from(local_s);
            let row_end = page_base + u64::from(local_e);
            if expected_rows == 0 {
                page_blk_spans.push((0usize, ranges.len()..ranges.len(), 0usize));
                continue;
            }
            let r_start = ranges.len();
            let in_blk_start = if self.shared.meta.is_v2() {
                let s_first = self.locate_stripe(row_start);
                let s_last = self.locate_stripe(row_end - 1);
                let mut first_in_blk = 0usize;
                for sid in s_first..=s_last {
                    let sdir = self.shared.v2_stripe_source_dirs[sid].get().unwrap();
                    let lb_start = if sid == s_first {
                        let lb = sdir
                            .row_starts
                            .partition_point(|&start| start <= row_start)
                            .saturating_sub(1);
                        first_in_blk = (row_start - sdir.row_starts[lb]) as usize;
                        lb
                    } else {
                        0
                    };
                    let lb_end = if sid == s_last {
                        sdir.row_starts
                            .partition_point(|&start| start < row_end)
                            .min(sdir.blocks.len())
                    } else {
                        sdir.blocks.len()
                    };
                    for &sb in &sdir.blocks[lb_start..lb_end] {
                        if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                            needed_stripes.push(sb.stripe_id);
                        }
                        let s = self.shared.source_blob_range.start + sb.byte_offset;
                        ranges.push(s..s + u64::from(sb.comp_len));
                        range_blocks.push(sb);
                    }
                }
                first_in_blk
            } else {
                let starts = self.v1_source_block_row_starts();
                let b_start = starts
                    .partition_point(|&start| start <= row_start)
                    .saturating_sub(1);
                let first_in_blk = (row_start - starts[b_start]) as usize;
                let b_end = starts.partition_point(|&start| start < row_end);
                for b in b_start..b_end {
                    let sb = self.shared.meta.source_blocks.get(b).ok_or_else(|| {
                        VixError::Malformed(format!("v4 v1 source block {b} OOB"))
                    })?;
                    if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                        needed_stripes.push(sb.stripe_id);
                    }
                    let s = self.shared.source_blob_range.start + sb.byte_offset;
                    ranges.push(s..s + u64::from(sb.comp_len));
                    range_blocks.push(sb);
                }
                first_in_blk
            };
            page_blk_spans.push((expected_rows, r_start..ranges.len(), in_blk_start));
        }
        needed_stripes.sort_unstable();
        needed_stripes.dedup();
        let (dict_indices, dict_ranges) = self.missing_source_dict_ranges(&needed_stripes);
        let n_dicts = dict_ranges.len();
        let mut combined_ranges = Vec::with_capacity(n_dicts + ranges.len());
        combined_ranges.extend(dict_ranges);
        combined_ranges.extend(ranges);
        let mut fetched_all = self
            .storage
            .fetch_many(combined_ranges, opts.coalesce_gap_bytes)?;
        let fetched = fetched_all.split_off(n_dicts);
        for (idx, bytes) in dict_indices.into_iter().zip(fetched_all) {
            let _ = self.shared.source_dicts[idx].set(Arc::new(bytes.to_vec()));
        }
        Ok(WaveSourceBytes::Full {
            fetched,
            range_blocks,
            page_blk_spans,
        })
    }

    fn decode_wave_source_page<'a>(
        &'a self,
        wsb: &WaveSourceBytes,
        wi: usize,
        utf8_as_view: bool,
        plain_dec: &mut Decompressor<'_>,
        dict_decs: &mut HashMap<u16, Decompressor<'a>>,
        scratch: &mut Vec<u8>,
    ) -> Result<ArrayRef> {
        match wsb {
            WaveSourceBytes::Eager(arrs) => Ok(Arc::clone(&arrs[wi])),
            WaveSourceBytes::SelectedStreaming { blocks, page_reqs } => {
                let reqs = &page_reqs[wi];
                if reqs.is_empty() {
                    return Ok(new_empty_array(if utf8_as_view {
                        &DataType::Utf8View
                    } else {
                        &DataType::Utf8
                    }));
                }
                // Stream decoded rows micro-block by micro-block (64 rows at a time) directly
                // into an Arrow builder so we never hold a full-page `Vec<String>` alongside
                // the final `StringArray`/`StringViewArray` (cuts transient peak in half).
                let mut str_builder = (!utf8_as_view)
                    .then(|| StringBuilder::with_capacity(reqs.len(), reqs.len().saturating_mul(256)));
                let mut view_builder =
                    utf8_as_view.then(|| StringViewBuilder::with_capacity(reqs.len()));
                let mut pos = 0usize;
                while pos < reqs.len() {
                    let slot = reqs[pos].0;
                    let mut end = pos + 1;
                    while end < reqs.len() && reqs[end].0 == slot {
                        end += 1;
                    }
                    let in_rows: Vec<usize> = reqs[pos..end].iter().map(|&(_, r)| r).collect();
                    let (sb, bytes) = &blocks[slot];
                    let decoded = if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                        let dec = match dict_decs.entry(sb.stripe_id) {
                            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let d = self
                                    .get_source_dict(sb.stripe_id as usize)?
                                    .ok_or_else(|| {
                                        VixError::Malformed("v4 missing stripe source dict".into())
                                    })?;
                                e.insert(
                                    Decompressor::with_dictionary(d).map_err(|err| {
                                        VixError::Malformed(format!("v4 dict dec: {err}"))
                                    })?,
                                )
                            }
                        };
                        decode_source_micro_block_rows(
                            bytes, sb.raw_len, sb.codec, &in_rows, dec, scratch,
                        )?
                    } else {
                        decode_source_micro_block_rows(
                            bytes, sb.raw_len, sb.codec, &in_rows, plain_dec, scratch,
                        )?
                    };
                    if let Some(b) = str_builder.as_mut() {
                        for s in &decoded {
                            b.append_value(s);
                        }
                    } else if let Some(b) = view_builder.as_mut() {
                        for s in &decoded {
                            b.append_value(s);
                        }
                    }
                    pos = end;
                }
                if let Some(mut b) = view_builder {
                    Ok(Arc::new(b.finish()) as ArrayRef)
                } else {
                    Ok(Arc::new(str_builder.unwrap().finish()) as ArrayRef)
                }
            }
            WaveSourceBytes::Full {
                fetched,
                range_blocks,
                page_blk_spans,
            } => {
                let (expected_rows, ref r_span, in_blk_start) = page_blk_spans[wi];
                if expected_rows == 0 {
                    return Ok(new_empty_array(if utf8_as_view {
                        &DataType::Utf8View
                    } else {
                        &DataType::Utf8
                    }));
                }
                let mut all_offsets = Vec::with_capacity(expected_rows + 128);
                all_offsets.push(0i32);
                let mut all_data = Vec::with_capacity(expected_rows * 256);
                for r_idx in r_span.clone() {
                    let sb = range_blocks[r_idx];
                    if sb.codec == SOURCE_CODEC_ZSTD1_DICT {
                        let dec = match dict_decs.entry(sb.stripe_id) {
                            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let d = self
                                    .get_source_dict(sb.stripe_id as usize)?
                                    .ok_or_else(|| {
                                        VixError::Malformed("v4 missing stripe source dict".into())
                                    })?;
                                e.insert(
                                    Decompressor::with_dictionary(d).map_err(|err| {
                                        VixError::Malformed(format!("v4 dict dec: {err}"))
                                    })?,
                                )
                            }
                        };
                        append_source_micro_block_all(
                            &fetched[r_idx],
                            sb.raw_len,
                            sb.codec,
                            dec,
                            scratch,
                            &mut all_offsets,
                            &mut all_data,
                        )?;
                    } else {
                        append_source_micro_block_all(
                            &fetched[r_idx],
                            sb.raw_len,
                            sb.codec,
                            plain_dec,
                            scratch,
                            &mut all_offsets,
                            &mut all_data,
                        )?;
                    }
                }
                if in_blk_start + expected_rows + 1 > all_offsets.len() {
                    return Err(VixError::Malformed(format!(
                        "v4 source micro-blocks decoded {} rows, expected at least {}",
                        all_offsets.len().saturating_sub(1),
                        in_blk_start + expected_rows
                    )));
                }
                if !utf8_as_view {
                    if in_blk_start == 0 && all_offsets.len() == expected_rows + 1 {
                        let arr = unsafe {
                            StringArray::new_unchecked(
                                OffsetBuffer::new_unchecked(ScalarBuffer::from(all_offsets)),
                                Buffer::from_vec(all_data),
                                None,
                            )
                        };
                        return Ok(Arc::new(arr) as ArrayRef);
                    }
                    let base_off = all_offsets[in_blk_start];
                    let end_off = all_offsets[in_blk_start + expected_rows];
                    let mut sliced_offsets = Vec::with_capacity(expected_rows + 1);
                    for &o in &all_offsets[in_blk_start..=in_blk_start + expected_rows] {
                        sliced_offsets.push(o - base_off);
                    }
                    let sliced_data = all_data[base_off as usize..end_off as usize].to_vec();
                    let arr = unsafe {
                        StringArray::new_unchecked(
                            OffsetBuffer::new_unchecked(ScalarBuffer::from(sliced_offsets)),
                            Buffer::from_vec(sliced_data),
                            None,
                        )
                    };
                    return Ok(Arc::new(arr) as ArrayRef);
                }
                let data_buf = Buffer::from_vec(all_data);
                let data_slice = data_buf.as_slice();
                let mut views = Vec::with_capacity(expected_rows);
                let mut any_external = false;
                for row_i in in_blk_start..in_blk_start + expected_rows {
                    let s = all_offsets[row_i] as usize;
                    let e = all_offsets[row_i + 1] as usize;
                    let slice = &data_slice[s..e];
                    if slice.len() > 12 {
                        any_external = true;
                    }
                    views.push(make_view(slice, 0, s as u32));
                }
                let buffers = if any_external {
                    vec![data_buf]
                } else {
                    Vec::new()
                };
                let arr = unsafe {
                    StringViewArray::new_unchecked(ScalarBuffer::from(views), buffers.into(), None)
                };
                Ok(Arc::new(arr) as ArrayRef)
            }
        }
    }

    /// Zero-allocation contiguous row-range scan: full interior pages decode directly
    /// and partial start/end boundary pages use zero-copy `Array::slice` (zero `Vec<u64>`
    /// allocation and zero `arrow::compute::take`!).
    pub fn scan_row_range(
        &self,
        projection: &[&str],
        range: Range<u64>,
        opts: &VixV4ScanOptions,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.scan_row_range_filtered(projection, range, None, &[], opts, on_batch)
    }

    /// Zero-allocation contiguous row-range scan with optional `timestamp_filter` and
    /// `column_bounds` row-level filtering + late `_source` materialization.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_row_range_filtered(
        &self,
        projection: &[&str],
        range: Range<u64>,
        timestamp_filter: Option<(i64, i64)>,
        column_bounds: &[ColumnBound],
        opts: &VixV4ScanOptions,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        self.scan_row_range_filtered_with_str_preds(
            projection,
            range,
            timestamp_filter,
            column_bounds,
            &[],
            opts,
            on_batch,
        )
    }

    /// Scan an arbitrary row range `[range.start..range.end)` with timestamp,
    /// column-bound, AND whole-page SIMD `str_predicates` pre-filtering.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_row_range_filtered_with_str_preds(
        &self,
        projection: &[&str],
        range: Range<u64>,
        timestamp_filter: Option<(i64, i64)>,
        column_bounds: &[ColumnBound],
        str_predicates: &[VixV4StrPredicate],
        opts: &VixV4ScanOptions,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let end = range.end.min(self.shared.meta.row_count);
        if range.start >= end || projection.is_empty() || self.shared.meta.zones.is_empty() {
            return Ok(());
        }
        let (p_first, off_first) = self.locate_page(range.start);
        let (p_last, off_last_incl) = self.locate_page(end - 1);
        let mut clips: HashMap<usize, Range<u32>> = HashMap::new();
        if p_first == p_last {
            let rc = self.shared.meta.zones[p_first].row_count;
            if off_first > 0 || off_last_incl + 1 < rc {
                clips.insert(p_first, off_first..off_last_incl + 1);
            }
        } else {
            let rc_first = self.shared.meta.zones[p_first].row_count;
            if off_first > 0 {
                clips.insert(p_first, off_first..rc_first);
            }
            let rc_last = self.shared.meta.zones[p_last].row_count;
            if off_last_incl + 1 < rc_last {
                clips.insert(p_last, 0..off_last_incl + 1);
            }
        }
        self.scan_page_range_inner(
            p_first..p_last + 1,
            projection,
            None,
            (!clips.is_empty()).then_some(&clips),
            timestamp_filter,
            column_bounds,
            str_predicates,
            None,
            opts,
            None,
            on_batch,
        )
    }

    /// Exact per-file top-N candidates `(timestamp, doc_id)` for `column = needle`,
    /// ordered by `_timestamp` (`!ascend` = DESC / newest first, `ascend` = ASC / oldest first).
    /// Uses direct `DictUtf8` code matching without expanding strings and never touches `_source`!
    pub fn eq_string_top_n(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        limit: usize,
        ascend: bool,
    ) -> Result<Option<Vec<(i64, u32)>>> {
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(column) else {
            return Ok(None);
        };
        if col_entry.dtype != ColDType::Utf8 {
            return Ok(None);
        }
        if limit == 0 || self.shared.meta.row_count == 0 || col_entry.non_null_count == 0 {
            return Ok(Some(Vec::new()));
        }
        let bound = ColumnBound {
            column: column.to_string(),
            min: Some((BoundValue::Str(needle.to_string()), true)),
            max: Some((BoundValue::Str(needle.to_string()), true)),
        };
        if self.can_prune_file(ts_range, &[bound.clone()], &[]) {
            return Ok(Some(Vec::new()));
        }
        let Some((ts_idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME) else {
            return Ok(None);
        };
        self.preload_page_tables(&[col_idx, ts_idx])?;
        let col_pt = self.get_page_table(col_idx)?;
        let ts_pt = self.get_page_table(ts_idx)?;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 eq_top_n zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);

        let mut eval_page = |p: usize,
                             row_lo: u32,
                             row_hi: u32,
                             reverse_in_page: bool,
                             out: &mut Vec<(i64, u32)>,
                             stop_at: Option<usize>|
         -> Result<()> {
            let z = self.shared.meta.zones[p];
            if let Some((lo, hi)) = ts_range
                && (z.ts_max < lo || z.ts_min >= hi)
            {
                return Ok(());
            }
            let pm = &col_pt[p];
            if StatScalar::can_prune(
                u64::from(pm.non_null_count),
                pm.min.as_ref(),
                pm.max.as_ref(),
                &bound,
            ) {
                return Ok(());
            }
            let rc = z.row_count as usize;
            let codec = PageCodec::from_u8(pm.codec)?;
            let col_raw = if pm.comp_len > 0 {
                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                self.storage.fetch_range(s..s + u64::from(pm.comp_len))?
            } else {
                Bytes::new()
            };
            let mut matched_local: Vec<u32> = Vec::new();
            if codec == PageCodec::DictUtf8 {
                let view = decode_dict_utf8_view(&col_raw, rc, &mut dec)?;
                for r in view.matching_rows(|s| s == needle) {
                    if r >= row_lo && r < row_hi {
                        matched_local.push(r);
                    }
                }
            } else {
                let arr = decode_column_page(
                    &col_raw,
                    pm.raw_len,
                    codec,
                    ColDType::Utf8,
                    rc,
                    &mut dec,
                    &mut scratch,
                )?;
                let sa = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in row_lo..row_hi {
                    let i = r as usize;
                    if sa.is_valid(i) && sa.value(i) == needle {
                        matched_local.push(r);
                    }
                }
            }
            if matched_local.is_empty() {
                return Ok(());
            }
            if reverse_in_page {
                matched_local.reverse();
            }
            let tpm = &ts_pt[p];
            let ts_codec = PageCodec::from_u8(tpm.codec)?;
            let ts_raw = if tpm.comp_len > 0 {
                let s = self.shared.cols_blob_range.start + tpm.byte_offset;
                self.storage.fetch_range(s..s + u64::from(tpm.comp_len))?
            } else {
                Bytes::new()
            };
            let ts_arr_ref = decode_column_page(
                &ts_raw,
                tpm.raw_len,
                ts_codec,
                ColDType::Int64,
                rc,
                &mut dec,
                &mut scratch,
            )?;
            let ts_arr = ts_arr_ref
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
            let base = self.shared.page_row_starts[p];
            for r in matched_local {
                let ts = ts_arr.value(r as usize);
                if let Some((lo, hi)) = ts_range
                    && (ts < lo || ts >= hi)
                {
                    continue;
                }
                out.push((ts, (base + u64::from(r)) as u32));
                if let Some(cap) = stop_at
                    && out.len() >= cap
                {
                    break;
                }
            }
            Ok(())
        };

        let mut all_candidates: Vec<(i64, u32)> = Vec::new();
        if let Some(regions) = self.ts_desc_row_ranges() {
            for reg in regions {
                if reg.start >= reg.end {
                    continue;
                }
                let (p_first, off_first) = self.locate_page(reg.start);
                let (p_last, off_last_incl) = self.locate_page(reg.end - 1);
                let mut reg_hits: Vec<(i64, u32)> = Vec::new();
                if !ascend {
                    for p in p_first..=p_last {
                        let r_lo = if p == p_first { off_first } else { 0 };
                        let r_hi = if p == p_last {
                            off_last_incl + 1
                        } else {
                            self.shared.meta.zones[p].row_count
                        };
                        eval_page(p, r_lo, r_hi, false, &mut reg_hits, Some(limit))?;
                        if reg_hits.len() >= limit {
                            break;
                        }
                    }
                } else {
                    for p in (p_first..=p_last).rev() {
                        let r_lo = if p == p_first { off_first } else { 0 };
                        let r_hi = if p == p_last {
                            off_last_incl + 1
                        } else {
                            self.shared.meta.zones[p].row_count
                        };
                        eval_page(p, r_lo, r_hi, true, &mut reg_hits, Some(limit))?;
                        if reg_hits.len() >= limit {
                            break;
                        }
                    }
                }
                all_candidates.extend(reg_hits);
            }
        } else {
            for p in 0..self.shared.meta.zones.len() {
                let rc = self.shared.meta.zones[p].row_count;
                eval_page(p, 0, rc, false, &mut all_candidates, None)?;
            }
        }
        if ascend {
            all_candidates.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        } else {
            all_candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        }
        all_candidates.truncate(limit);
        Ok(Some(all_candidates))
    }

    /// Exact fixed-width `_timestamp` histogram for `column = needle`.
    #[allow(clippy::too_many_arguments)]
    pub fn eq_string_histogram(
        &self,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        min_value: i64,
        bucket_width: u64,
        num_buckets: usize,
        ts_offset: i64,
    ) -> Result<Option<Vec<u64>>> {
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(column) else {
            return Ok(None);
        };
        if col_entry.dtype != ColDType::Utf8 {
            return Ok(None);
        }
        let mut counts = vec![0u64; num_buckets];
        if num_buckets == 0 || self.shared.meta.row_count == 0 || col_entry.non_null_count == 0 {
            return Ok(Some(counts));
        }
        let width = i64::try_from(bucket_width.max(1)).map_err(|_| {
            VixError::Malformed(format!("histogram bucket width overflows i64: {bucket_width}"))
        })?;
        let origin = min_value
            .checked_sub(ts_offset)
            .ok_or_else(|| VixError::Malformed("histogram bucket origin overflows i64".into()))?;
        let bound = ColumnBound {
            column: column.to_string(),
            min: Some((BoundValue::Str(needle.to_string()), true)),
            max: Some((BoundValue::Str(needle.to_string()), true)),
        };
        if self.can_prune_file(ts_range, &[bound.clone()], &[]) {
            return Ok(Some(counts));
        }
        let Some((ts_idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME) else {
            return Ok(None);
        };
        self.preload_page_tables(&[col_idx, ts_idx])?;
        let col_pt = self.get_page_table(col_idx)?;
        let ts_pt = self.get_page_table(ts_idx)?;
        let active_pages: Vec<usize> = (0..self.shared.meta.zones.len())
            .filter(|&p| {
                let z = self.shared.meta.zones[p];
                if z.row_count == 0 {
                    return false;
                }
                if let Some((lo, hi)) = ts_range
                    && (z.ts_max < lo || z.ts_min >= hi)
                {
                    return false;
                }
                let pm = &col_pt[p];
                !StatScalar::can_prune(
                    u64::from(pm.non_null_count),
                    pm.min.as_ref(),
                    pm.max.as_ref(),
                    &bound,
                )
            })
            .collect();
        if active_pages.is_empty() {
            return Ok(Some(counts));
        }
        let mut ranges = Vec::with_capacity(active_pages.len() * 2);
        let mut col_slots = Vec::with_capacity(active_pages.len());
        let mut ts_slots = Vec::with_capacity(active_pages.len());
        for &p in &active_pages {
            let cpm = &col_pt[p];
            if cpm.comp_len > 0 {
                let s = self.shared.cols_blob_range.start + cpm.byte_offset;
                col_slots.push(Some(ranges.len()));
                ranges.push(s..s + u64::from(cpm.comp_len));
            } else {
                col_slots.push(None);
            }
            let tpm = &ts_pt[p];
            if tpm.comp_len > 0 {
                let s = self.shared.cols_blob_range.start + tpm.byte_offset;
                ts_slots.push(Some(ranges.len()));
                ranges.push(s..s + u64::from(tpm.comp_len));
            } else {
                ts_slots.push(None);
            }
        }
        let fetched = self.storage.fetch_many(ranges, 2 * 1024 * 1024)?;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 hist zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);
        for (idx, &p) in active_pages.iter().enumerate() {
            let rc = self.shared.meta.zones[p].row_count as usize;
            let cpm = &col_pt[p];
            let codec = PageCodec::from_u8(cpm.codec)?;
            let col_raw = col_slots[idx].map_or(&[][..], |s| &fetched[s]);
            let matched: Vec<u32> = if codec == PageCodec::DictUtf8 {
                let view = decode_dict_utf8_view(col_raw, rc, &mut dec)?;
                view.matching_rows(|s| s == needle)
            } else {
                let arr = decode_column_page(
                    col_raw,
                    cpm.raw_len,
                    codec,
                    ColDType::Utf8,
                    rc,
                    &mut dec,
                    &mut scratch,
                )?;
                let sa = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                (0..rc)
                    .filter(|&i| sa.is_valid(i) && sa.value(i) == needle)
                    .map(|i| i as u32)
                    .collect()
            };
            if matched.is_empty() {
                continue;
            }
            let tpm = &ts_pt[p];
            let ts_raw = ts_slots[idx].map_or(&[][..], |s| &fetched[s]);
            let ts_arr_ref = decode_column_page(
                ts_raw,
                tpm.raw_len,
                PageCodec::from_u8(tpm.codec)?,
                ColDType::Int64,
                rc,
                &mut dec,
                &mut scratch,
            )?;
            let ts_arr = ts_arr_ref.as_any().downcast_ref::<Int64Array>().unwrap();
            for r in matched {
                let ts = ts_arr.value(r as usize);
                if let Some((lo, hi)) = ts_range
                    && (ts < lo || ts >= hi)
                {
                    continue;
                }
                if let Some(offset) = ts.checked_sub(origin)
                    && offset >= 0
                {
                    let bucket = (offset / width) as usize;
                    if bucket < counts.len() {
                        counts[bucket] += 1;
                    }
                }
            }
        }
        Ok(Some(counts))
    }

    /// Read one entire column into a single contiguous Arrow array (used by `VixReader`).
    pub fn read_column_all(&self, column: &str) -> Result<ArrayRef> {
        if column != SOURCE_COL_NAME && self.shared.meta.find_column(column).is_none() {
            return Err(VixError::ColumnNotFound(column.to_string()));
        }
        if self.shared.meta.row_count == 0 {
            let dt = if column == SOURCE_COL_NAME {
                DataType::Utf8View
            } else {
                self.shared
                    .meta
                    .find_column(column)
                    .unwrap()
                    .1
                    .dtype
                    .to_arrow()
            };
            return Ok(new_empty_array(&dt));
        }
        let mut arrays: Vec<ArrayRef> = Vec::new();
        self.scan_page_range(
            0..self.page_count(),
            &[column],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions::configured(),
            &mut |b| {
                arrays.push(Arc::clone(b.column(0)));
                Ok(())
            },
        )?;
        if arrays.len() == 1 {
            return Ok(arrays.into_iter().next().unwrap());
        }
        let refs: Vec<&dyn Array> = arrays.iter().map(Arc::as_ref).collect();
        arrow::compute::concat(&refs)
            .map_err(|e| VixError::Malformed(format!("v4 concat column {column}: {e}")))
    }

    /// Read one column at the given sorted, unique `row_ids` (used by `VixReader`).
    pub fn read_column_rows(&self, column: &str, row_ids: &[u64]) -> Result<ArrayRef> {
        if column != SOURCE_COL_NAME && self.shared.meta.find_column(column).is_none() {
            return Err(VixError::ColumnNotFound(column.to_string()));
        }
        if row_ids.is_empty() {
            let dt = if column == SOURCE_COL_NAME {
                DataType::Utf8View
            } else {
                self.shared
                    .meta
                    .find_column(column)
                    .unwrap()
                    .1
                    .dtype
                    .to_arrow()
            };
            return Ok(new_empty_array(&dt));
        }
        if column == SOURCE_COL_NAME {
            let strs = self.read_source_rows(row_ids, &VixV4ScanOptions::configured())?;
            return Ok(Arc::new(StringViewArray::from_iter_values(
                strs.iter().map(String::as_str),
            )) as ArrayRef);
        }
        let mut arrays: Vec<ArrayRef> = Vec::new();
        self.scan_page_range(
            0..self.page_count(),
            &[column],
            Some(row_ids),
            None,
            &[],
            &[],
            &VixV4ScanOptions::configured(),
            &mut |b| {
                arrays.push(Arc::clone(b.column(0)));
                Ok(())
            },
        )?;
        if arrays.len() == 1 {
            return Ok(arrays.into_iter().next().unwrap());
        }
        let refs: Vec<&dyn Array> = arrays.iter().map(Arc::as_ref).collect();
        arrow::compute::concat(&refs)
            .map_err(|e| VixError::Malformed(format!("v4 concat column rows {column}: {e}")))
    }

    /// Read one column in dictionary form chunk-by-chunk (`(codes: UInt32Array, values: ArrayRef)`),
    /// exposing native `DictUtf8`, `Constant`, and `AllNull` pages with zero string expansion,
    /// and compact per-page deduplication for `Zstd1Utf8`/`Sparse` pages.
    pub fn read_column_dict_chunks(&self, column: &str) -> Result<Vec<(UInt32Array, ArrayRef)>> {
        if column == SOURCE_COL_NAME {
            let arr = self.read_column_all(column)?;
            let codes = UInt32Array::from_iter_values(0..arr.len() as u32);
            return Ok(vec![(codes, arr)]);
        }
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(column) else {
            return Err(VixError::ColumnNotFound(column.to_string()));
        };
        if self.shared.meta.row_count == 0 {
            return Ok(Vec::new());
        }
        let pt = self.get_page_table(col_idx)?;
        let ranges: Vec<Range<u64>> = (0..self.shared.meta.zones.len())
            .map(|p| {
                let pm = &pt[p];
                if pm.comp_len > 0 {
                    let s = self.shared.cols_blob_range.start + pm.byte_offset;
                    s..s + u64::from(pm.comp_len)
                } else {
                    0..0
                }
            })
            .collect();
        let fetched = self.storage.fetch_many(ranges, 2 * 1024 * 1024)?;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 dict_chunks zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);
        let mut out = Vec::with_capacity(self.shared.meta.zones.len());
        for (p, raw) in fetched.iter().enumerate() {
            let rc = self.shared.meta.zones[p].row_count as usize;
            if rc == 0 {
                continue;
            }
            let pm = &pt[p];
            let codec = PageCodec::from_u8(pm.codec)?;
            let (codes64, values) = decode_page_dict_chunk(
                raw,
                pm.raw_len,
                codec,
                col_entry.dtype,
                rc,
                0..rc,
                &mut dec,
                &mut scratch,
            )?;
            let codes32 = UInt32Array::from_iter(
                (0..codes64.len()).map(|i| codes64.is_valid(i).then(|| codes64.value(i) as u32)),
            );
            out.push((codes32, values));
        }
        Ok(out)
    }

    /// Stream compact dictionary chunks over `[range.start..range.end)` for `VixReader`
    /// aggregate fast paths (`SimpleTopN` / `MultiHistogram`).
    ///
    /// Fetches ONLY pages overlapping `range` in one batched `fetch_many`, decodes pages in
    /// parallel across worker threads, and emits native `DictUtf8` / 1-entry `Constant` /
    /// 0-entry `AllNull` / per-page deduplicated `Zstd1Utf8` dictionaries with ZERO fake
    /// 8,192-code expansion!
    pub fn visit_dict_chunks_in_range(
        &self,
        column: &str,
        range: Range<u64>,
        include_timestamps: bool,
        on_chunk: &mut dyn FnMut(crate::DocsDictBatch) -> anyhow::Result<()>,
    ) -> Result<()> {
        check_read_cancelled()?;
        let end = range.end.min(self.shared.meta.row_count);
        if range.start >= end || self.shared.meta.zones.is_empty() {
            return Ok(());
        }
        if column == SOURCE_COL_NAME {
            let mut cur_offset = range.start;
            let proj: Vec<&str> = if include_timestamps {
                vec![SOURCE_COL_NAME, TIMESTAMP_COL_NAME]
            } else {
                vec![SOURCE_COL_NAME]
            };
            return self.scan_row_range(
                &proj,
                range.start..end,
                &VixV4ScanOptions::configured(),
                &mut |batch| {
                    check_read_cancelled()?;
                    let n = batch.num_rows();
                    let sa = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .ok_or_else(|| VixError::Malformed("v4 _source is not Utf8View".into()))?;
                    let (codes, values) = dedup_string_array_slice(sa, 0..n);
                    let timestamps = if include_timestamps {
                        Some(
                            batch
                                .column(1)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .ok_or_else(|| {
                                    VixError::Malformed("v4 _timestamp is not Int64".into())
                                })?
                                .clone(),
                        )
                    } else {
                        None
                    };
                    on_chunk(crate::DocsDictBatch {
                        row_offset: cur_offset,
                        timestamps,
                        codes,
                        values,
                    })
                    .map_err(VixError::Callback)?;
                    cur_offset += n as u64;
                    Ok(())
                },
            );
        }
        let _guard = ActiveScanGuard::enter();
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(column) else {
            return Err(VixError::ColumnNotFound(column.to_string()));
        };
        if include_timestamps && column != TIMESTAMP_COL_NAME {
            if let Some((ts_idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME) {
                self.preload_page_tables(&[col_idx, ts_idx])?;
            }
        }
        let pt = self.get_page_table(col_idx)?;
        let ts_info: Option<(usize, Arc<Vec<PageMeta>>)> =
            if include_timestamps && column != TIMESTAMP_COL_NAME {
                let (ts_idx, _) = self
                    .shared
                    .meta
                    .find_column(TIMESTAMP_COL_NAME)
                    .ok_or_else(|| VixError::ColumnNotFound(TIMESTAMP_COL_NAME.to_string()))?;
                Some((ts_idx, self.get_page_table(ts_idx)?))
            } else {
                None
            };
        let (p_first, _) = self.locate_page(range.start);
        let (p_last, _) = self.locate_page(end - 1);
        let mut page_jobs: Vec<(usize, Range<usize>, u64)> =
            Vec::with_capacity(p_last - p_first + 1);
        for p in p_first..=p_last {
            let rc = self.shared.meta.zones[p].row_count as usize;
            if rc == 0 {
                continue;
            }
            let p_start = self.shared.page_row_starts[p];
            let p_end = p_start + rc as u64;
            let lo = range.start.max(p_start);
            let hi = end.min(p_end);
            if lo >= hi {
                continue;
            }
            let clip = (lo - p_start) as usize..(hi - p_start) as usize;
            page_jobs.push((p, clip, lo));
        }
        if page_jobs.is_empty() {
            return Ok(());
        }

        // Batch-fetch column pages (and optional _timestamp pages) in waves up to 64 pages
        // (524k rows) so memory stays bounded while killing serial S3 RTTs.
        let threads = resolve_threads(0);
        let wave_pages = 64usize;
        let dtype = col_entry.dtype;
        let ts_same_col = include_timestamps && column == TIMESTAMP_COL_NAME;
        for wave in page_jobs.chunks(wave_pages) {
            check_read_cancelled()?;
            let mut ranges: Vec<Range<u64>> =
                Vec::with_capacity(wave.len() * if ts_info.is_some() { 2 } else { 1 });
            for &(p, _, _) in wave {
                let pm = &pt[p];
                if pm.comp_len > 0 {
                    let s = self.shared.cols_blob_range.start + pm.byte_offset;
                    ranges.push(s..s + u64::from(pm.comp_len));
                } else {
                    ranges.push(0..0);
                }
            }
            if let Some((_, ref ts_pt)) = ts_info {
                for &(p, _, _) in wave {
                    let pm = &ts_pt[p];
                    if pm.comp_len > 0 {
                        let s = self.shared.cols_blob_range.start + pm.byte_offset;
                        ranges.push(s..s + u64::from(pm.comp_len));
                    } else {
                        ranges.push(0..0);
                    }
                }
            }
            let fetched = self.storage.fetch_many(ranges, 2 * 1024 * 1024)?;
            let col_bytes = &fetched[..wave.len()];
            let ts_bytes = if ts_info.is_some() {
                Some(&fetched[wave.len()..])
            } else {
                None
            };

            let decode_one = |idx: usize,
                              dec: &mut Decompressor<'_>,
                              scratch: &mut Vec<u8>|
             -> Result<crate::DocsDictBatch> {
                let (p, ref clip, row_offset) = wave[idx];
                let rc = self.shared.meta.zones[p].row_count as usize;
                let pm = &pt[p];
                let codec = PageCodec::from_u8(pm.codec)?;
                let (codes, values) = decode_page_dict_chunk(
                    &col_bytes[idx],
                    pm.raw_len,
                    codec,
                    dtype,
                    rc,
                    clip.clone(),
                    dec,
                    scratch,
                )?;
                let timestamps = if let (Some((_, ts_pt)), Some(tb)) = (&ts_info, ts_bytes) {
                    let tpm = &ts_pt[p];
                    let tcodec = PageCodec::from_u8(tpm.codec)?;
                    let arr = decode_column_page(
                        &tb[idx],
                        tpm.raw_len,
                        tcodec,
                        ColDType::Int64,
                        rc,
                        dec,
                        scratch,
                    )?;
                    let sliced = if clip.start == 0 && clip.end == rc {
                        arr
                    } else {
                        arr.slice(clip.start, clip.len())
                    };
                    let ts = sliced
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
                    Some(ts.clone())
                } else if ts_same_col {
                    let arr = decode_column_page(
                        &col_bytes[idx],
                        pm.raw_len,
                        codec,
                        ColDType::Int64,
                        rc,
                        dec,
                        scratch,
                    )?;
                    let sliced = if clip.start == 0 && clip.end == rc {
                        arr
                    } else {
                        arr.slice(clip.start, clip.len())
                    };
                    let ts = sliced
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
                    Some(ts.clone())
                } else {
                    None
                };
                Ok(crate::DocsDictBatch {
                    row_offset,
                    timestamps,
                    codes,
                    values,
                })
            };

            let batches: Vec<crate::DocsDictBatch> = if wave.len() < 4 || threads <= 1 {
                let mut dec = Decompressor::new()
                    .map_err(|e| VixError::Malformed(format!("v4 dict zstd dec: {e}")))?;
                let mut scratch = Vec::with_capacity(256 * 1024);
                let mut out = Vec::with_capacity(wave.len());
                for idx in 0..wave.len() {
                    out.push(decode_one(idx, &mut dec, &mut scratch)?);
                }
                out
            } else {
                let w_threads = threads.min(wave.len());
                let per_t = wave.len().div_ceil(w_threads);
                let mut parts: Vec<Vec<crate::DocsDictBatch>> = Vec::with_capacity(w_threads);
                std::thread::scope(|s| -> Result<()> {
                    let mut handles = Vec::with_capacity(w_threads);
                    for t in 0..w_threads {
                        let lo = t * per_t;
                        if lo >= wave.len() {
                            break;
                        }
                        let hi = (lo + per_t).min(wave.len());
                        let decode_ref = &decode_one;
                        handles.push(s.spawn(move || -> Result<Vec<crate::DocsDictBatch>> {
                            let mut dec = Decompressor::new().map_err(|e| {
                                VixError::Malformed(format!("v4 dict zstd dec: {e}"))
                            })?;
                            let mut scratch = Vec::with_capacity(256 * 1024);
                            let mut local = Vec::with_capacity(hi - lo);
                            for idx in lo..hi {
                                local.push(decode_ref(idx, &mut dec, &mut scratch)?);
                            }
                            Ok(local)
                        }));
                    }
                    for h in handles {
                        parts.push(
                            h.join()
                                .map_err(|_| VixError::Malformed("v4 dict decode panic".into()))??,
                        );
                    }
                    Ok(())
                })?;
                parts.into_iter().flatten().collect()
            };
            for batch in batches {
                check_read_cancelled()?;
                on_chunk(batch).map_err(VixError::Callback)?;
            }
        }
        Ok(())
    }

    /// Hash one string column's values into a bloom-only sink directly from v4 pages:
    /// `DictUtf8` pages hash each distinct dictionary entry once (zero string expansion!).
    pub fn hash_bloom_only_column(
        &self,
        field: &str,
        observe: &mut dyn FnMut(&[u8]),
    ) -> Result<crate::BloomEncodingCensus> {
        let mut census = crate::BloomEncodingCensus::default();
        let Some((col_idx, col_entry)) = self.shared.meta.find_column(field) else {
            return Ok(census);
        };
        if col_entry.dtype != ColDType::Utf8 || col_entry.non_null_count == 0 {
            return Ok(census);
        }
        let pt = self.get_page_table(col_idx)?;
        let mut active_pages = Vec::new();
        let mut ranges = Vec::new();
        for p in 0..self.shared.meta.zones.len() {
            let pm = &pt[p];
            if pm.non_null_count == 0 || pm.codec == PageCodec::AllNull as u8 {
                continue;
            }
            active_pages.push(p);
            if pm.comp_len > 0 {
                let s = self.shared.cols_blob_range.start + pm.byte_offset;
                ranges.push(s..s + u64::from(pm.comp_len));
            } else {
                ranges.push(0..0);
            }
        }
        if active_pages.is_empty() {
            return Ok(census);
        }
        let fetched = self.storage.fetch_many(ranges, 2 * 1024 * 1024)?;
        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 bloom hash zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);
        for (&p, raw) in active_pages.iter().zip(&fetched) {
            let pm = &pt[p];
            let rc = self.shared.meta.zones[p].row_count as usize;
            let codec = PageCodec::from_u8(pm.codec)?;
            if codec == PageCodec::DictUtf8 {
                let view = decode_dict_utf8_view(raw, rc, &mut dec)?;
                for i in 0..view.dict_len() {
                    observe(view.dict_value(i).as_bytes());
                }
                census.dict_chunks += 1;
            } else {
                let arr = decode_column_page(
                    raw,
                    pm.raw_len,
                    codec,
                    ColDType::Utf8,
                    rc,
                    &mut dec,
                    &mut scratch,
                )?;
                let sa = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                for i in 0..sa.len() {
                    if sa.is_valid(i) {
                        observe(sa.value(i).as_bytes());
                    }
                }
                census.other_chunks += 1;
            }
        }
        Ok(census)
    }
}

/// Returns `true` ONLY when every single row on the page is PROVABLY non-null and
/// strictly inside `bound` (allowing zero row-level filtering work on that page).
pub(super) fn page_fully_satisfies_bound(pm: &PageMeta, row_count: usize, bound: &ColumnBound) -> bool {
    if usize::from(pm.non_null_count) < row_count {
        return false;
    }
    // Float pages may contain `NaN` values excluded from `min`/`max` stats; always run
    // row-level filtering on float bounds so `NaN` rows are never falsely accepted.
    if matches!(pm.min, Some(StatScalar::F64(_))) || matches!(pm.max, Some(StatScalar::F64(_))) {
        return false;
    }
    if let Some((bmin, inclusive)) = &bound.min {
        let Some(pmin) = pm.min.as_ref() else {
            return false;
        };
        let Some(ord) = compare_stat_for_inclusion(pmin, bmin) else {
            return false;
        };
        if ord.is_lt() || (!inclusive && ord.is_eq()) {
            return false;
        }
    }
    if let Some((bmax, inclusive)) = &bound.max {
        let Some(pmax) = pm.max.as_ref() else {
            return false;
        };
        let Some(ord) = compare_stat_for_inclusion(pmax, bmax) else {
            return false;
        };
        if ord.is_gt() || (!inclusive && ord.is_eq()) {
            return false;
        }
    }
    true
}

fn compare_stat_for_inclusion(stat: &StatScalar, bound: &BoundValue) -> Option<std::cmp::Ordering> {
    match (stat, bound) {
        (StatScalar::Str(s), BoundValue::Str(b)) => Some(s.as_str().cmp(b.as_str())),
        (StatScalar::U64(s), BoundValue::U64(b)) => Some(s.cmp(b)),
        (StatScalar::U64(s), BoundValue::I64(b)) => {
            if *b < 0 {
                Some(std::cmp::Ordering::Greater)
            } else {
                Some(s.cmp(&(*b as u64)))
            }
        }
        (StatScalar::U64(s), BoundValue::F64(b)) => cmp_i128_vs_f64(i128::from(*s), *b),
        _ => stat
            .as_num_scalar()
            .and_then(|num| cmp_num_vs_bound(num, bound)),
    }
}

#[inline]
fn ord_satisfies_bound(ord: Option<std::cmp::Ordering>, is_min: bool, inclusive: bool) -> bool {
    match ord {
        None => false,
        Some(std::cmp::Ordering::Equal) => inclusive,
        Some(std::cmp::Ordering::Greater) => is_min,
        Some(std::cmp::Ordering::Less) => !is_min,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_column_bound_mask(
    raw: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    bound: &ColumnBound,
    want_array: bool,
    utf8_as_view: bool,
    mask: &mut [bool],
    dec: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Option<ArrayRef>> {
    if codec == PageCodec::AllNull {
        mask.fill(false);
        return Ok(None);
    }
    // Fast path for `DictUtf8`: test each distinct dict value once, then bit-check codes,
    // and when the column is ALSO projected, zero-copy convert the decoded `DictPageView`
    // directly into `StringViewArray` so Step 5b never decodes the page twice!
    if dtype == ColDType::Utf8 && codec == PageCodec::DictUtf8 {
        let view = decode_dict_utf8_view(raw, row_count, dec)?;
        let mut dict_ok = vec![false; view.dict_len()];
        for (di, slot) in dict_ok.iter_mut().enumerate() {
            let s = view.dict_value(di);
            let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| match bv {
                BoundValue::Str(b) => ord_satisfies_bound(Some(s.cmp(b.as_str())), true, *inc),
                _ => true,
            });
            let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| match bv {
                BoundValue::Str(b) => ord_satisfies_bound(Some(s.cmp(b.as_str())), false, *inc),
                _ => true,
            });
            *slot = ok_min && ok_max;
        }
        let mut any_kept = false;
        for (i, keep) in mask.iter_mut().enumerate() {
            if *keep {
                let c = view.codes[i];
                if c == u32::MAX || !dict_ok[c as usize] {
                    *keep = false;
                } else {
                    any_kept = true;
                }
            }
        }
        if want_array && any_kept {
            return if utf8_as_view {
                Ok(Some(Arc::new(view.into_string_view_array()?) as ArrayRef))
            } else {
                Ok(Some(Arc::new(view.into_string_array()?) as ArrayRef))
            };
        }
        return Ok(None);
    }

    let arr = decode_column_page_with_options(
        raw,
        raw_len,
        codec,
        dtype,
        row_count,
        utf8_as_view,
        None,
        dec,
        scratch,
    )?;
    match dtype {
        ColDType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            // Hoist plain i64 bounds out of the 8,192-row hot loop for SIMD auto-vectorization!
            let fast_min: Option<Option<i64>> = match &bound.min {
                None => Some(None),
                Some((BoundValue::I64(b), true)) => Some(Some(*b)),
                Some((BoundValue::I64(b), false)) => b.checked_add(1).map(Some),
                _ => None,
            };
            let fast_max: Option<Option<i64>> = match &bound.max {
                None => Some(None),
                Some((BoundValue::I64(b), true)) => Some(Some(*b)),
                Some((BoundValue::I64(b), false)) => b.checked_sub(1).map(Some),
                _ => None,
            };
            if let (Some(lo_opt), Some(hi_opt)) = (fast_min, fast_max) {
                let lo = lo_opt.unwrap_or(i64::MIN);
                let hi = hi_opt.unwrap_or(i64::MAX);
                let vals = a.values();
                if a.null_count() == 0 {
                    for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                        *keep &= v >= lo && v <= hi;
                    }
                } else {
                    for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                        if *keep {
                            *keep = a.is_valid(i) && v >= lo && v <= hi;
                        }
                    }
                }
            } else {
                for (i, keep) in mask.iter_mut().enumerate() {
                    if !*keep {
                        continue;
                    }
                    if a.is_null(i) {
                        *keep = false;
                        continue;
                    }
                    let v = NumScalar::I64(a.value(i));
                    let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(cmp_num_vs_bound(v, bv), true, *inc)
                    });
                    let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(cmp_num_vs_bound(v, bv), false, *inc)
                    });
                    if !ok_min || !ok_max {
                        *keep = false;
                    }
                }
            }
        }
        ColDType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            for (i, keep) in mask.iter_mut().enumerate() {
                if !*keep {
                    continue;
                }
                if a.is_null(i) {
                    *keep = false;
                    continue;
                }
                let v = NumScalar::I64(i64::from(a.value(i)));
                let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(cmp_num_vs_bound(v, bv), true, *inc)
                });
                let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(cmp_num_vs_bound(v, bv), false, *inc)
                });
                if !ok_min || !ok_max {
                    *keep = false;
                }
            }
        }
        ColDType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let fast_min: Option<Option<u64>> = match &bound.min {
                None => Some(None),
                Some((BoundValue::U64(b), true)) => Some(Some(*b)),
                Some((BoundValue::U64(b), false)) => b.checked_add(1).map(Some),
                Some((BoundValue::I64(b), true)) if *b >= 0 => Some(Some(*b as u64)),
                Some((BoundValue::I64(b), false)) if *b >= 0 => {
                    (*b as u64).checked_add(1).map(Some)
                }
                _ => None,
            };
            let fast_max: Option<Option<u64>> = match &bound.max {
                None => Some(None),
                Some((BoundValue::U64(b), true)) => Some(Some(*b)),
                Some((BoundValue::U64(b), false)) => b.checked_sub(1).map(Some),
                Some((BoundValue::I64(b), true)) if *b >= 0 => Some(Some(*b as u64)),
                Some((BoundValue::I64(b), false)) if *b > 0 => Some(Some((*b - 1) as u64)),
                _ => None,
            };
            if let (Some(lo_opt), Some(hi_opt)) = (fast_min, fast_max) {
                let lo = lo_opt.unwrap_or(0);
                let hi = hi_opt.unwrap_or(u64::MAX);
                let vals = a.values();
                if a.null_count() == 0 {
                    for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                        *keep &= v >= lo && v <= hi;
                    }
                } else {
                    for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                        if *keep {
                            *keep = a.is_valid(i) && v >= lo && v <= hi;
                        }
                    }
                }
            } else {
                for (i, keep) in mask.iter_mut().enumerate() {
                    if !*keep {
                        continue;
                    }
                    if a.is_null(i) {
                        *keep = false;
                        continue;
                    }
                    let v = StatScalar::U64(a.value(i));
                    let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(compare_stat_for_inclusion(&v, bv), true, *inc)
                    });
                    let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(compare_stat_for_inclusion(&v, bv), false, *inc)
                    });
                    if !ok_min || !ok_max {
                        *keep = false;
                    }
                }
            }
        }
        ColDType::UInt32 => {
            let a = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
            for (i, keep) in mask.iter_mut().enumerate() {
                if !*keep {
                    continue;
                }
                if a.is_null(i) {
                    *keep = false;
                    continue;
                }
                let v = StatScalar::U64(u64::from(a.value(i)));
                let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(compare_stat_for_inclusion(&v, bv), true, *inc)
                });
                let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(compare_stat_for_inclusion(&v, bv), false, *inc)
                });
                if !ok_min || !ok_max {
                    *keep = false;
                }
            }
        }
        ColDType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            // Hoist plain non-NaN f64 bounds out of the hot loop (IEEE-754 comparisons
            // naturally yield false for NaN values, matching `cmp_num_vs_bound`).
            let fast_min: Option<Option<(f64, bool)>> = match &bound.min {
                None => Some(None),
                Some((BoundValue::F64(b), inc)) if !b.is_nan() => Some(Some((*b, *inc))),
                _ => None,
            };
            let fast_max: Option<Option<(f64, bool)>> = match &bound.max {
                None => Some(None),
                Some((BoundValue::F64(b), inc)) if !b.is_nan() => Some(Some((*b, *inc))),
                _ => None,
            };
            if let (Some(lo_opt), Some(hi_opt)) = (fast_min, fast_max)
                && (lo_opt.is_some() || hi_opt.is_some())
            {
                let vals = a.values();
                let has_nulls = a.null_count() > 0;
                match (lo_opt, hi_opt) {
                    (Some((lo, true)), Some((hi, true))) => {
                        if !has_nulls {
                            for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                                *keep &= v >= lo && v <= hi;
                            }
                        } else {
                            for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                                if *keep {
                                    *keep = a.is_valid(i) && v >= lo && v <= hi;
                                }
                            }
                        }
                    }
                    (Some((lo, lo_inc)), Some((hi, hi_inc))) => {
                        for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                            if *keep {
                                let ok_lo = if lo_inc { v >= lo } else { v > lo };
                                let ok_hi = if hi_inc { v <= hi } else { v < hi };
                                *keep = (!has_nulls || a.is_valid(i)) && ok_lo && ok_hi;
                            }
                        }
                    }
                    (Some((lo, lo_inc)), None) => {
                        if !has_nulls {
                            if lo_inc {
                                for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                                    *keep &= v >= lo;
                                }
                            } else {
                                for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                                    *keep &= v > lo;
                                }
                            }
                        } else {
                            for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                                if *keep {
                                    *keep = a.is_valid(i) && if lo_inc { v >= lo } else { v > lo };
                                }
                            }
                        }
                    }
                    (None, Some((hi, hi_inc))) => {
                        if !has_nulls {
                            if hi_inc {
                                for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                                    *keep &= v <= hi;
                                }
                            } else {
                                for (keep, &v) in mask.iter_mut().zip(vals.iter()) {
                                    *keep &= v < hi;
                                }
                            }
                        } else {
                            for (i, (keep, &v)) in mask.iter_mut().zip(vals.iter()).enumerate() {
                                if *keep {
                                    *keep = a.is_valid(i) && if hi_inc { v <= hi } else { v < hi };
                                }
                            }
                        }
                    }
                    (None, None) => unreachable!(),
                }
            } else {
                for (i, keep) in mask.iter_mut().enumerate() {
                    if !*keep {
                        continue;
                    }
                    if a.is_null(i) {
                        *keep = false;
                        continue;
                    }
                    let v = NumScalar::F64(a.value(i));
                    let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(cmp_num_vs_bound(v, bv), true, *inc)
                    });
                    let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                        ord_satisfies_bound(cmp_num_vs_bound(v, bv), false, *inc)
                    });
                    if !ok_min || !ok_max {
                        *keep = false;
                    }
                }
            }
        }
        ColDType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            for (i, keep) in mask.iter_mut().enumerate() {
                if !*keep {
                    continue;
                }
                if a.is_null(i) {
                    *keep = false;
                    continue;
                }
                let v = NumScalar::F64(f64::from(a.value(i)));
                let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(cmp_num_vs_bound(v, bv), true, *inc)
                });
                let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| {
                    ord_satisfies_bound(cmp_num_vs_bound(v, bv), false, *inc)
                });
                if !ok_min || !ok_max {
                    *keep = false;
                }
            }
        }
        ColDType::Utf8 => {
            if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
                for (i, keep) in mask.iter_mut().enumerate() {
                    if !*keep {
                        continue;
                    }
                    if a.is_null(i) {
                        *keep = false;
                        continue;
                    }
                    let s = a.value(i);
                    let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| match bv {
                        BoundValue::Str(b) => {
                            ord_satisfies_bound(Some(s.cmp(b.as_str())), true, *inc)
                        }
                        _ => true,
                    });
                    let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| match bv {
                        BoundValue::Str(b) => {
                            ord_satisfies_bound(Some(s.cmp(b.as_str())), false, *inc)
                        }
                        _ => true,
                    });
                    if !ok_min || !ok_max {
                        *keep = false;
                    }
                }
            } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                for (i, keep) in mask.iter_mut().enumerate() {
                    if !*keep {
                        continue;
                    }
                    if a.is_null(i) {
                        *keep = false;
                        continue;
                    }
                    let s = a.value(i);
                    let ok_min = bound.min.as_ref().is_none_or(|(bv, inc)| match bv {
                        BoundValue::Str(b) => {
                            ord_satisfies_bound(Some(s.cmp(b.as_str())), true, *inc)
                        }
                        _ => true,
                    });
                    let ok_max = bound.max.as_ref().is_none_or(|(bv, inc)| match bv {
                        BoundValue::Str(b) => {
                            ord_satisfies_bound(Some(s.cmp(b.as_str())), false, *inc)
                        }
                        _ => true,
                    });
                    if !ok_min || !ok_max {
                        *keep = false;
                    }
                }
            }
        }
        ColDType::Boolean | ColDType::Binary => {}
    }
    Ok(Some(arr))
}

fn resolve_threads(configured: usize) -> usize {
    if configured > 0 {
        configured
    } else {
        let avail = std::thread::available_parallelism()
            .map_or(4, usize::from)
            .min(16);
        // Dynamically divide CPU budget across concurrently active v4 file scans so 16-file
        // parallel DataFusion scans converge to 1 inline thread/file (zero OS thread storm)
        // while single-file scans still harness all cores!
        let active = ACTIVE_V4_SCANS.load(Ordering::Relaxed).max(1);
        (avail / active).max(1)
    }
}

/// Deduplicate a slice of a `StringViewArray` into compact dictionary `(codes, unique_values)`
/// so repeated values inside a `Zstd1Utf8` or `Sparse` page never inflate distinct code count.
fn dedup_string_array_slice(
    sa: &StringViewArray,
    clip: Range<usize>,
) -> (UInt64Array, ArrayRef) {
    let clip_len = clip.len();
    let mut table: HashMap<&str, u64> = HashMap::new();
    let mut unique: Vec<&str> = Vec::new();
    let mut codes_vec: Vec<Option<u64>> = Vec::with_capacity(clip_len);
    for i in clip {
        if sa.is_null(i) {
            codes_vec.push(None);
        } else {
            let s = sa.value(i);
            let id = match table.get(s) {
                Some(&id) => id,
                None => {
                    let id = unique.len() as u64;
                    unique.push(s);
                    table.insert(s, id);
                    id
                }
            };
            codes_vec.push(Some(id));
        }
    }
    (
        UInt64Array::from(codes_vec),
        Arc::new(StringViewArray::from_iter_values(unique)) as ArrayRef,
    )
}

/// Decode one v4 page slice `clip` directly into compact `(codes: UInt64Array, values: ArrayRef)`:
/// - `AllNull`: 0 dictionary entries, all null codes
/// - `Constant` (Utf8): 1 dictionary entry, all valid rows map to code 0 (zero string copy)
/// - `DictUtf8`: native dictionary view with zero string expansion
/// - `Zstd1Utf8` / `Sparse` (Utf8): compact per-page deduplication
#[allow(clippy::too_many_arguments)]
fn decode_page_dict_chunk(
    raw: &[u8],
    raw_len: u32,
    codec: PageCodec,
    dtype: ColDType,
    row_count: usize,
    clip: Range<usize>,
    dec: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<(UInt64Array, ArrayRef)> {
    let clip_len = clip.len();
    if codec == PageCodec::AllNull {
        return Ok((
            UInt64Array::new_null(clip_len),
            new_empty_array(&dtype.to_arrow()),
        ));
    }
    if dtype == ColDType::Utf8 {
        match codec {
            PageCodec::DictUtf8 => {
                let view = decode_dict_utf8_view(raw, row_count, dec)?;
                let values: Vec<&str> = (0..view.dict_len()).map(|i| view.dict_value(i)).collect();
                let codes = UInt64Array::from_iter(
                    view.codes[clip]
                        .iter()
                        .map(|&c| (c != u32::MAX).then_some(u64::from(c))),
                );
                return Ok((
                    codes,
                    Arc::new(StringViewArray::from_iter_values(values)) as ArrayRef,
                ));
            }
            PageCodec::Constant => {
                let (nulls, scalar) = decode_utf8_constant_scalar(raw, row_count)?;
                let codes = UInt64Array::from_iter(clip.map(|i| {
                    nulls
                        .as_ref()
                        .is_none_or(|nb| nb.is_valid(i))
                        .then_some(0u64)
                }));
                return Ok((
                    codes,
                    Arc::new(StringViewArray::from_iter_values([scalar.as_str()])) as ArrayRef,
                ));
            }
            _ => {
                let arr = decode_column_page(raw, raw_len, codec, dtype, row_count, dec, scratch)?;
                let sa = arr
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        VixError::Malformed("v4 Utf8 page is not StringViewArray".into())
                    })?;
                return Ok(dedup_string_array_slice(sa, clip));
            }
        }
    }
    let arr = decode_column_page(raw, raw_len, codec, dtype, row_count, dec, scratch)?;
    let sliced = if clip.start == 0 && clip.end == row_count {
        arr
    } else {
        arr.slice(clip.start, clip_len)
    };
    let codes = UInt64Array::from_iter(
        (0..clip_len as u64).map(|i| sliced.is_valid(i as usize).then_some(i)),
    );
    Ok((codes, sliced))
}
