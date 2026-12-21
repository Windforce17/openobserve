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

//! DataFusion scan support for core files (`.vix`).
//!
//! A core file is a puffin container whose `docs` blob stores one row per
//! record: `_timestamp`, the column-store fields, the full flattened record
//! as `_source` JSON, and optionally `_original`/`_o2_id`. The table exposed
//! to DataFusion uses the LOGICAL stream schema (all queried fields, registry
//! types); this module maps it onto the physical docs columns per file:
//!
//! - a logical column that exists in the file's docs blob is read natively (cast to the registry
//!   type when the stored type differs);
//! - an absent ordinary field in a `columns_complete` file is a typed NULL; other missing fields
//!   are extracted as `json_get_{str|int|float|bool}(_source, '<literal dotted name>')` cast to the
//!   registry type; explicitly requested `_source` is always retained;
//! - the per-file row selection produced by the inverted index ([`VixScanSelection`], attached by
//!   `generate_access_plan`) and the query `_timestamp` range push down into the vortex scan of the
//!   docs blob.
//!
//! Wiring mirrors the other formats: [`VixCoreFormat`] (a DataFusion
//! [`FileFormat`]) is constructed in `exec.rs::build_table_for_format` for
//! `config::FileFormat::Vix` file groups; [`VixCoreSource`] follows the
//! `JsonSource` pattern (simple column selection in the opener, remainder
//! expressions applied by [`ProjectionOpener`]).

use std::{
    fmt,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use arrow::{
    array::{Array, ArrayRef, Int64Array, RecordBatchOptions, StringArray, new_null_array},
    datatypes::{DataType, Field, FieldRef, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use config::meta::stream::RowIdBitmap;
use datafusion::{
    catalog::Session,
    common::{
        ColumnStatistics, DataFusionError, GetExt, Result, Statistics, config::ConfigOptions,
        stats::Precision,
    },
    datasource::{
        file_format::{
            FileFormat as DataFusionFileFormat, file_compression_type::FileCompressionType,
        },
        listing::PartitionedFile,
        physical_plan::{
            FileGroup, FileOpenFuture, FileOpener, FileScanConfig, FileScanConfigBuilder,
            FileSource,
        },
        projection::{ProjectionOpener, SplitProjection},
        source::DataSourceExec,
        table_schema::TableSchema,
    },
    execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation},
    logical_expr::ScalarUDF,
    physical_expr::{PhysicalExpr, ScalarFunctionExpr, projection::ProjectionExprs},
    physical_plan::{
        ExecutionPlan,
        expressions::{CastExpr, Column, Literal},
        metrics::{Count, CustomMetricValue, ExecutionPlanMetricsSet, MetricBuilder, MetricValue},
    },
    scalar::ScalarValue,
};
use futures::{FutureExt, StreamExt};
use object_store::{GetOptions, ObjectMeta, ObjectStore};
use tokio_stream::wrappers::ReceiverStream;
use vortex::scan::selection::Selection;
use vortex_index::{
    BoundValue, ColumnBound, SOURCE_COL_NAME, TIMESTAMP_COL_NAME, VixDocs, VixRangeSource,
};

use super::vortex_support::VORTEX_RUNTIME;
use crate::vix::source::{FetchStats, ReadOperation, StoreRangeSource, VixReadMode, vix_read_mode};

mod late_source;
use late_source::LateSourcePredicate;

#[cfg(test)]
mod residual_concat_tests;
#[cfg(test)]
mod selective_tests;

/// File extension (without the dot) of core files.
const VIX_EXT: &str = "vix";

/// Per-file row selection for a core-file scan, attached as a typed
/// [`PartitionedFile`] extension by `generate_access_plan` (the counterpart
/// of `VortexAccessPlan` / `ParquetAccessPlan` for `.vix` files). A
/// compressed bitmap over the docs-blob rows; only the set rows are decoded.
#[derive(Debug, Clone)]
pub struct VixScanSelection {
    pub row_ids: Option<Arc<RowIdBitmap>>,
    pub native_predicate: config::meta::stream::NativePredicateStrategy,
}

/// Minimum pages assigned to a single intra-file Format Version 4 slice so tiny files
/// do not fragment across partitions.
pub const MIN_PAGES_PER_V4_SLICE: usize = 4;

/// Optional per-partition Format Version 4 scan slice attached to a [`PartitionedFile`].
/// Enables intra-file page-range parallelism across DataFusion partitions, zero-RTT
/// sharing of an already-opened [`vortex_index::VixDocsV4`] handle from `vix_search`,
/// and whole-page SIMD substring pre-filtering before Arrow materialization.
#[derive(Debug, Clone, Default)]
pub struct VixV4ScanSlice {
    pub page_range: Option<std::ops::Range<usize>>,
    /// Deferred `(slice_idx, num_slices)` partitioning resolved against `v4.page_count()`
    /// when `page_range` is `None` (e.g. cold files not yet in `V4_DOCS_CACHE` at plan time).
    pub logical_slice: Option<(usize, usize)>,
    pub str_predicates: Vec<vortex_index::VixV4StrPredicate>,
    pub preopened: Option<Arc<vortex_index::VixDocsV4>>,
}

impl VixV4ScanSlice {
    /// True for the single primary slice responsible for whole-file fallback (non-v4 files,
    /// schema-evolution fallback, and stale-row cleanup) when a file is split across partitions.
    #[inline]
    pub fn is_primary_slice(&self) -> bool {
        if let Some((idx, _)) = self.logical_slice {
            idx == 0
        } else if let Some(ref r) = self.page_range {
            r.start == 0
        } else {
            true
        }
    }

    /// Resolve this slice's disjoint page range for a Format Version 4 file with `total_pages`.
    pub fn resolve_page_range(&self, total_pages: usize) -> std::ops::Range<usize> {
        if let Some(ref r) = self.page_range {
            let end = r.end.min(total_pages);
            let start = r.start.min(end);
            start..end
        } else if let Some((idx, total)) = self.logical_slice
            && total > 1
        {
            compute_v4_slice_page_range(total_pages, idx, total)
        } else {
            0..total_pages
        }
    }
}

/// Evenly partition `0..total_pages` into up to `num_slices` contiguous, disjoint page ranges
/// while keeping each active slice at least [`MIN_PAGES_PER_V4_SLICE`] pages.
pub(crate) fn compute_v4_slice_page_range(
    total_pages: usize,
    slice_idx: usize,
    num_slices: usize,
) -> std::ops::Range<usize> {
    if total_pages == 0 || num_slices == 0 {
        return 0..0;
    }
    let active = (total_pages / MIN_PAGES_PER_V4_SLICE).clamp(1, num_slices);
    if slice_idx >= active {
        return 0..0;
    }
    let base = total_pages / active;
    let rem = total_pages % active;
    let start = slice_idx * base + slice_idx.min(rem);
    let end = start + base + usize::from(slice_idx < rem);
    start..end
}

/// DataFusion [`FileFormat`] for core `.vix` files.
#[derive(Debug, Default)]
pub struct VixCoreFormat {
    /// The query time range (`[start, end)`), pushed into the vortex scan of
    /// every file (zone-map pruned). The same bounds are re-applied by the
    /// combined filter above the scan, so this is a pure early-out.
    timestamp_filter: Option<(i64, i64)>,
    /// Range conjuncts extracted from the plan's FilterExec (see
    /// [`inject_vix_scan_pruning`]) — numeric bounds push into every file's
    /// vortex scan as row filters, and every bound (strings included)
    /// prunes chunks/files through the O2 stats blob. Conservative-only:
    /// the FilterExec above re-applies the predicate on every returned row.
    column_bounds: Vec<ColumnBound>,
    /// Columns on which the plan's filter is NULL-REJECTING (a NULL cell
    /// can never satisfy the conjunct: `=`, `!=`, `<`, `>`, LIKE, IN,
    /// IS NOT NULL, str_match…). §4 field-presence pruning: a file whose
    /// footer proves such a column all-NULL (absent from a
    /// columns-complete file, or presence count 0) is skipped whole,
    /// BEFORE any docs read or json_get fallback.
    null_rejected_columns: Vec<String>,
    /// §6.2: this table DECLARES per-file `_timestamp DESC` output, so a
    /// concat file's scan must stream through the k-way region merge (its
    /// stored rows are only piecewise sorted). exec.rs sets it on the
    /// declared-sort table only — and routes there only concat files whose
    /// proven region decomposition fits the merge (probed at plan time), so
    /// an opener finding no regions is a hard error, never a silent
    /// unordered stream. `false` (the default; the undeclared/concat table
    /// and every ad-hoc listing): scans stream in stored order.
    emit_ts_desc: bool,
    scan_file_count: Option<NonZeroUsize>,
}

impl VixCoreFormat {
    pub fn new(timestamp_filter: Option<(i64, i64)>) -> Self {
        Self {
            timestamp_filter,
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            emit_ts_desc: false,
            scan_file_count: None,
        }
    }

    /// Declare that every scan of this table must emit `_timestamp` DESC
    /// (the declared-sort table): concat files k-way merge their regions.
    pub fn with_ordered_output(mut self, emit_ts_desc: bool) -> Self {
        self.emit_ts_desc = emit_ts_desc;
        self
    }

    pub fn with_scan_file_count(mut self, count: Option<NonZeroUsize>) -> Self {
        self.scan_file_count = count;
        self
    }
}

impl GetExt for VixCoreFormat {
    fn get_ext(&self) -> String {
        VIX_EXT.to_string()
    }
}

/// The ranged source over `meta`, when ranged reads are wanted, configured
/// (`ZO_VIX_READ_MODE=ranged`) and possible (known size, tokio runtime at
/// hand). `None` falls back to whole-object bytes.
pub(crate) fn docs_range_source(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    wants_ranged: bool,
) -> Option<Arc<dyn VixRangeSource>> {
    if !wants_ranged || vix_read_mode() != VixReadMode::Ranged || meta.size == 0 {
        return None;
    }
    let handle = tokio::runtime::Handle::try_current().ok()?;
    Some(Arc::new(StoreRangeSource::new(
        Arc::clone(store),
        meta.location.clone(),
        meta.size,
        handle,
    )))
}

/// Open the docs blob of one object. In ranged mode this opens it over
/// range fetches (puffin footer + docs-blob footer only — plan-time
/// schema/stats inference never downloads objects); otherwise the complete
/// bytes are fetched (served from the local file-data cache by the
/// `memory:///` / `wal:///` adapters).
async fn open_docs(store: &Arc<dyn ObjectStore>, meta: &ObjectMeta) -> Result<VixDocs> {
    let location = meta.location.clone();
    if let Some(source) = docs_range_source(store, meta, true) {
        // ranged opens block on fetches: keep them off the async runtime.
        // `{e:#}` keeps the full cause chain in the text (the not-found
        // detection below string-matches it).
        return VORTEX_RUNTIME
            .spawn_blocking(move || VixDocs::open_ranged(source))
            .await
            .map_err(|e| DataFusionError::Execution(format!("vix open task failed: {e}")))?
            .map_err(|e| {
                DataFusionError::Execution(format!(
                    "failed to open core .vix file {location}: {e:#}"
                ))
            });
    }
    let data = store
        .get_opts(&meta.location, GetOptions::default())
        .await?
        .bytes()
        .await?;
    VixDocs::open(data).map_err(|e| {
        DataFusionError::Execution(format!("failed to open core .vix file {location}: {e:#}"))
    })
}

// ─── M19: lifecycle-expired objects on the query path ────────────────────────
//
// A `.vix` object can be deleted externally (S3 lifecycle expiry) while its
// file_list row is still live. Pre-M19 that 404 failed the WHOLE query, and
// nothing removed the row — every retry/query re-listed the file forever.
// The scan now (a) degrades: the missing file contributes zero rows instead
// of erroring the query (only for the NOT-FOUND error class — outages,
// timeouts and permission errors still fail loudly), and (b) reconciles:
// the file's stale file_list row is removed in the background, so the next
// query does not list it at all. The `.vxi` sidecar needs no handling here:
// index absence already fails open to the scan, and a heal-rewritten sidecar
// can only be YOUNGER than its data object under the lifecycle.

/// The file_list key to reconcile when `location`'s object is gone, if the
/// location names a file_list-tracked storage object: the search stores
/// encode locations as `trace_id/$$/[account/::/]files/org/...`; after
/// stripping those prefixes the key must be the canonical 9-segment
/// `files/{org}/{stype}/{stream}/{Y}/{M}/{D}/{H}/{file}.vix` shape. WAL
/// paths (11+ segments) and anything else return `None` — their missing
/// files keep erroring loudly (a vanished WAL file is a bug, not a
/// lifecycle).
pub(crate) fn stale_row_cleanup_key(location: &object_store::path::Path) -> Option<String> {
    let (_account, path) = super::storage::format_location(location);
    let key = path.to_string();
    let start = if key.starts_with("files/") {
        0
    } else {
        // ad-hoc listings (tests, tools) may carry a URL-prefix before the
        // canonical key — anchor on the first segment-aligned "files/"
        key.find("/files/").map(|i| i + 1)?
    };
    let key = &key[start..];
    (key.split('/').count() == 9 && key.ends_with(".vix")).then(|| key.to_string())
}

/// Whether an already-stringified DataFusion/anyhow error means "the object
/// does not exist" — see `infra::storage::is_not_found_error` for the typed
/// variant; here errors have been formatted through the scan pipeline, so
/// the ALTERNATE-formatted text is the reliable carrier (reformatting layers
/// embed the object_store `... not found ...` display verbatim).
pub(crate) fn error_text_is_not_found(text: &str) -> bool {
    text.to_lowercase().contains("not found")
}

/// Background reconciliation of one stale row: remove it from the meta
/// file_list (+ the local cache mirror) and drop the file's memoized reader.
/// Idempotent; failures only log (the next query's 404 retries it).
async fn remove_stale_file_list_row(key: String) {
    match infra::file_list::remove(&key).await {
        Ok(()) => log::warn!(
            "vix scan: removed stale file_list row of {key} (object deleted externally, e.g. lifecycle expiry)"
        ),
        Err(e) => log::warn!("vix scan: removing stale file_list row of {key} failed: {e}"),
    }
    if let Err(e) = infra::file_list::LOCAL_CACHE.remove(&key).await {
        log::debug!("vix scan: local file_list cache remove of {key} failed: {e}");
    }
    crate::vix::reader_cache::GLOBAL_CACHE.remove(&key);
    V4_DOCS_CACHE.remove_by_key(&key);
}

/// Bounded LRU cache of source-agnostic [`vortex_index::VixDocsV4Shared`] metadata handles
/// for DataFusion direct columnar scans (`VixCoreOpener`).
///
/// Each entry holds ONLY `MetaV4` + lazily-decoded hot column page tables / stripe source dirs
/// (zero `VixRangeSource` / `ReadOperation` references and zero 768 KiB raw `tail_bytes`).
/// Budgeted to at most `min(256 MiB, ZO_VIX_READER_CACHE_MAX_SIZE / 4)` so querier RAM stays
/// strictly bounded even across thousands of cold files.
struct V4DocsHandleCache {
    inner: parking_lot::Mutex<V4DocsHandleCacheInner>,
    max_bytes: usize,
}

struct V4DocsHandleCacheInner {
    entries: std::collections::HashMap<(String, u64), (Arc<vortex_index::VixDocsV4Shared>, usize, u64)>,
    order: std::collections::VecDeque<((String, u64), u64)>,
    total_bytes: usize,
    clock: u64,
}

impl V4DocsHandleCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            inner: parking_lot::Mutex::new(V4DocsHandleCacheInner {
                entries: std::collections::HashMap::new(),
                order: std::collections::VecDeque::new(),
                total_bytes: 0,
                clock: 0,
            }),
            max_bytes,
        }
    }

    fn get(&self, key: &str, size: u64) -> Option<Arc<vortex_index::VixDocsV4Shared>> {
        if self.max_bytes == 0 {
            return None;
        }
        let mut g = self.inner.lock();
        let lookup = (key.to_string(), size);
        if g.entries.contains_key(&lookup) {
            g.clock = g.clock.wrapping_add(1);
            let next_stamp = g.clock;
            let (res, delta_bytes) = {
                let (shared, recorded_bytes, stamp) = g.entries.get_mut(&lookup).unwrap();
                *stamp = next_stamp;
                let cur_bytes = shared.retained_bytes().max(4096);
                let delta = if cur_bytes > recorded_bytes.saturating_add(32 * 1024) {
                    let d = cur_bytes - *recorded_bytes;
                    *recorded_bytes = cur_bytes;
                    d
                } else {
                    0
                };
                (Arc::clone(shared), delta)
            };
            if delta_bytes > 0 {
                g.total_bytes = g.total_bytes.saturating_add(delta_bytes);
                while g.total_bytes > self.max_bytes {
                    let Some((evict_k, evict_stamp)) = g.order.pop_front() else {
                        break;
                    };
                    if evict_k == lookup {
                        continue;
                    }
                    if g.entries.get(&evict_k).is_some_and(|e| e.2 == evict_stamp)
                        && let Some((_, eb, _)) = g.entries.remove(&evict_k)
                    {
                        g.total_bytes = g.total_bytes.saturating_sub(eb);
                    }
                }
            }
            g.order.push_back((lookup, next_stamp));
            // Compact stale queue entries occasionally so VecDeque never grows unboundedly.
            if g.order.len() > g.entries.len().saturating_mul(4).max(64) {
                let mut fresh = std::collections::VecDeque::with_capacity(g.entries.len());
                while let Some((k, s)) = g.order.pop_front() {
                    if g.entries.get(&k).is_some_and(|e| e.2 == s) {
                        fresh.push_back((k, s));
                    }
                }
                g.order = fresh;
            }
            return Some(res);
        }
        None
    }

    fn put(&self, key: String, size: u64, shared: Arc<vortex_index::VixDocsV4Shared>) {
        if self.max_bytes == 0 {
            return;
        }
        let bytes = shared.retained_bytes().max(4096);
        let mut g = self.inner.lock();
        let k = (key, size);
        if bytes > self.max_bytes / 2 {
            // If an already-cached handle grew past the single-entry cap (e.g., via lazy
            // page-table or schema materialization), remove it instead of leaving it under-counted.
            if let Some((_, old_bytes, _)) = g.entries.remove(&k) {
                g.total_bytes = g.total_bytes.saturating_sub(old_bytes);
            }
            return;
        }
        let same_ptr = g
            .entries
            .get(&k)
            .is_some_and(|(existing, _, _)| Arc::ptr_eq(existing, &shared));
        if same_ptr {
            // Refresh accounting when the same handle grew (e.g., after `preload_page_tables`).
            g.clock = g.clock.wrapping_add(1);
            let next_stamp = g.clock;
            let old_bytes = {
                let (_, recorded_bytes, stamp) = g.entries.get_mut(&k).unwrap();
                *stamp = next_stamp;
                let old = *recorded_bytes;
                *recorded_bytes = bytes;
                old
            };
            if bytes != old_bytes {
                if bytes > old_bytes {
                    g.total_bytes = g.total_bytes.saturating_add(bytes - old_bytes);
                } else {
                    g.total_bytes = g.total_bytes.saturating_sub(old_bytes - bytes);
                }
                while g.total_bytes > self.max_bytes {
                    let Some((evict_k, evict_stamp)) = g.order.pop_front() else {
                        break;
                    };
                    if evict_k == k {
                        continue;
                    }
                    if g.entries.get(&evict_k).is_some_and(|e| e.2 == evict_stamp)
                        && let Some((_, eb, _)) = g.entries.remove(&evict_k)
                    {
                        g.total_bytes = g.total_bytes.saturating_sub(eb);
                    }
                }
            }
            g.order.push_back((k, next_stamp));
            return;
        }
        if let Some((_, old_bytes, _)) = g.entries.remove(&k) {
            g.total_bytes = g.total_bytes.saturating_sub(old_bytes);
        }
        while g.total_bytes.saturating_add(bytes) > self.max_bytes {
            let Some((evict_k, evict_stamp)) = g.order.pop_front() else {
                break;
            };
            if g.entries.get(&evict_k).is_some_and(|e| e.2 == evict_stamp) {
                if let Some((_, eb, _)) = g.entries.remove(&evict_k) {
                    g.total_bytes = g.total_bytes.saturating_sub(eb);
                }
            }
        }
        g.clock = g.clock.wrapping_add(1);
        let stamp = g.clock;
        g.total_bytes = g.total_bytes.saturating_add(bytes);
        g.entries.insert(k.clone(), (shared, bytes, stamp));
        g.order.push_back((k, stamp));
    }

    fn remove_by_key(&self, key: &str) {
        let mut g = self.inner.lock();
        let to_remove: Vec<(String, u64)> = g
            .entries
            .keys()
            .filter(|(k, _)| k == key)
            .cloned()
            .collect();
        for k in to_remove {
            if let Some((_, eb, _)) = g.entries.remove(&k) {
                g.total_bytes = g.total_bytes.saturating_sub(eb);
            }
        }
    }
}

static V4_DOCS_CACHE: std::sync::LazyLock<V4DocsHandleCache> = std::sync::LazyLock::new(|| {
    // `vix_reader_cache_max_size` is already normalized to bytes in `config::init()`.
    // Cap the untracked v4 metadata cache at `min(reader_budget / 4, 512 MiB)` so it
    // stays a bounded fraction of the querier's pod memory alongside the 4 GiB reader cache
    // and DataFusion execution pool while still keeping hot wide-stream footers resident.
    let reader_budget_bytes = config::get_config().limit.vix_reader_cache_max_size;
    let cap_bytes = if reader_budget_bytes == 0 {
        0
    } else {
        (reader_budget_bytes / 4).min(512 * 1024 * 1024)
    };
    V4DocsHandleCache::new(cap_bytes)
});

/// Look up a cached Format Version 4 metadata handle shared across DataFusion
/// columnar scans (`VixCoreOpener`), indexed `VixReader` docs reads, and
/// indexless native-docs evaluations.
pub(crate) fn get_cached_v4_docs(
    key: &str,
    size: u64,
) -> Option<Arc<vortex_index::VixDocsV4Shared>> {
    V4_DOCS_CACHE.get(key, size)
}

/// Publish a Format Version 4 metadata handle into the shared bounded LRU cache.
pub(crate) fn put_cached_v4_docs(
    key: String,
    size: u64,
    shared: Arc<vortex_index::VixDocsV4Shared>,
) {
    V4_DOCS_CACHE.put(key, size, shared);
}

/// Fire [`remove_stale_file_list_row`] without blocking the scan (callable
/// from the async opener; the blocking-thread arm passes a captured handle).
pub(crate) fn spawn_stale_row_cleanup(handle: Option<&tokio::runtime::Handle>, key: String) {
    match handle {
        Some(handle) => {
            handle.spawn(remove_stale_file_list_row(key));
        }
        None => {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(remove_stale_file_list_row(key));
            } else {
                log::warn!(
                    "vix scan: no runtime at hand to reconcile stale file_list row of {key}"
                );
            }
        }
    }
}

/// An unknown-size registry entry needs a HEAD before listing. A vanished
/// persisted DATA object has the same zero-row/reconciliation semantics there
/// as at footer inference or scan time; WAL and other errors still propagate.
pub(super) fn reconcile_missing_listing_object(
    location: &object_store::path::Path,
    error: &str,
) -> bool {
    if error_text_is_not_found(error)
        && let Some(key) = stale_row_cleanup_key(location)
    {
        log::warn!("vix listing: object {location} is gone; removing its stale file_list row");
        spawn_stale_row_cleanup(None, key);
        true
    } else {
        false
    }
}

/// `_timestamp` bounds of a non-empty docs blob.
///
/// Sorted files (`row_order` ts_desc — every historical file and every
/// non-concat writer output): the rows are stored ordered `_timestamp`
/// DESC, so only the first and the last row are read (the row indices are
/// deduped internally when `num_rows == 1`); min/max of the two values is
/// taken for robustness.
///
/// #51c-c CONCAT-order files: the first/last rows are NOT the newest/oldest
/// — the exact bounds come from the file's zone table instead (parsed at
/// open, zero data reads; the spliced table covers every row). A concat
/// file without a trustworthy zone table reports `None`.
///
/// `None` either way when the bounds cannot be derived — the column then
/// keeps unknown statistics (fail-open: no pruning, no ordering assumption).
fn timestamp_bounds(docs: &VixDocs, num_rows: usize) -> Option<(i64, i64)> {
    if !docs.row_order().is_ts_desc() {
        return docs.zone_ts_bounds();
    }
    let rows = vec![0, num_rows as u64 - 1];
    let batches = docs
        .read_docs(Some(&[TIMESTAMP_COL_NAME.to_string()]), Some(rows), None)
        .ok()?;
    let mut bounds: Option<(i64, i64)> = None;
    for batch in &batches {
        let column = batch.column_by_name(TIMESTAMP_COL_NAME)?;
        let column = column.as_any().downcast_ref::<Int64Array>()?;
        for value in column.iter() {
            let value = value?;
            bounds = match bounds {
                None => Some((value, value)),
                Some((min, max)) => Some((min.min(value), max.max(value))),
            };
        }
    }
    bounds
}

/// The min/max bounds as `ScalarValue`s of the table schema's `_timestamp`
/// type. That type is `Int64` on our log streams (`exec.rs` forces the
/// `_timestamp` field to non-null `Int64`); other types are cast to
/// defensively, and `None` is returned when the cast fails so the column
/// keeps unknown statistics instead of erroring.
fn timestamp_scalars(
    min: i64,
    max: i64,
    data_type: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    let min = ScalarValue::Int64(Some(min));
    let max = ScalarValue::Int64(Some(max));
    if data_type == &DataType::Int64 {
        return Some((min, max));
    }
    match (min.cast_to(data_type), max.cast_to(data_type)) {
        (Ok(min), Ok(max)) => Some((min, max)),
        _ => None,
    }
}

#[async_trait]
impl DataFusionFileFormat for VixCoreFormat {
    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    fn get_ext(&self) -> String {
        GetExt::get_ext(self)
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        match file_compression_type.get_variant() {
            datafusion::common::parsers::CompressionTypeVariant::UNCOMPRESSED => {
                Ok(GetExt::get_ext(self))
            }
            _ => Err(DataFusionError::Internal(
                "core .vix files do not support file-level compression".to_string(),
            )),
        }
    }

    /// The physical schema of the docs blobs. Our table building always
    /// supplies the logical stream schema explicitly, so this only serves
    /// ad-hoc listings.
    async fn infer_schema(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        let mut schemas = Vec::with_capacity(objects.len());
        for object in objects {
            schemas.push(open_docs(store, object).await?.schema().as_ref().clone());
        }
        Ok(Arc::new(Schema::try_merge(schemas)?))
    }

    /// Exact row count from the container properties (one footer parse over
    /// locally cached bytes), plus exact `_timestamp` min/max column
    /// statistics: sorted core files store their rows ordered `_timestamp`
    /// DESC, so the bounds come from a point read of just the first and
    /// last row; #51c-c concat-order files (not globally sorted) derive
    /// them from their zone table instead — see [`timestamp_bounds`]. They
    /// let `split_file_groups_by_statistics` arrange non-overlapping files
    /// into file groups that uphold the `_timestamp` DESC file sort order
    /// declared in `exec.rs::build_table_for_format`, eliding the sort for
    /// `ORDER BY _timestamp DESC` queries. Statistics of every other column
    /// are unknown (and stay unknown for zero-row files).
    async fn infer_stats(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics> {
        // The request registry owns hydrated immutable snapshot facts. The
        // ListingTable's existing bounded cache stores these WHOLE-file stats,
        // exactly like footer-derived stats; selections never enter that cache.
        // Only the canonical Int64 timestamp representation is qualified here.
        // Other logical types retain the existing footer/cast path.
        if let Ok(ts_index) = table_schema.index_of(TIMESTAMP_COL_NAME)
            && table_schema.field(ts_index).data_type() == &DataType::Int64
            && let Some(meta) =
                super::storage::file_list::get_snapshot_statistics(object, &table_schema)
            && let Some((min, max)) = timestamp_scalars(meta.min_ts, meta.max_ts, &DataType::Int64)
        {
            let mut statistics = Statistics::new_unknown(&table_schema);
            statistics.num_rows = Precision::Exact(meta.records);
            statistics.total_byte_size = Precision::Exact(meta.compressed_size);
            statistics.column_statistics[ts_index] = ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Exact(min),
                max_value: Precision::Exact(max),
                ..ColumnStatistics::default()
            };
            return Ok(statistics);
        }
        let docs = match open_docs(store, object).await {
            Ok(docs) => docs,
            Err(e) => {
                // M19: a stats probe hitting an externally deleted object
                // must not fail the query at PLAN time — return unknown
                // statistics (the exec-side opener degrades the same file to
                // zero rows) and reconcile the stale row in the background.
                if error_text_is_not_found(&e.to_string())
                    && let Some(key) = stale_row_cleanup_key(&object.location)
                {
                    log::warn!(
                        "vix stats: object {} is gone (deleted externally): degrading to unknown statistics; removing its stale file_list row",
                        object.location
                    );
                    spawn_stale_row_cleanup(None, key);
                    return Ok(Statistics::new_unknown(&table_schema));
                }
                return Err(e);
            }
        };
        let num_rows = usize::try_from(docs.row_count())
            .map_err(|_| DataFusionError::Execution("row count overflow".to_string()))?;
        let mut column_statistics = vec![ColumnStatistics::default(); table_schema.fields().len()];
        // Ranged docs block on chunk fetches while reading the two boundary
        // rows: keep that off the async runtime (pure CPU for cached bytes).
        let bounds = if num_rows > 0 {
            VORTEX_RUNTIME
                .spawn_blocking(move || timestamp_bounds(&docs, num_rows))
                .await
                .map_err(|e| DataFusionError::Execution(format!("vix stats task failed: {e}")))?
        } else {
            None
        };
        if num_rows > 0
            && let Some((ts_index, ts_field)) = table_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, field)| field.name() == TIMESTAMP_COL_NAME)
            && let Some((min, max)) =
                bounds.and_then(|(min, max)| timestamp_scalars(min, max, ts_field.data_type()))
        {
            column_statistics[ts_index] = ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Exact(min),
                max_value: Precision::Exact(max),
                ..ColumnStatistics::default()
            };
        }
        Ok(Statistics {
            num_rows: Precision::Exact(num_rows),
            total_byte_size: Precision::Exact(object.size as usize),
            column_statistics,
        })
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        mut conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Cached raw rows are not exact scan cardinality: selection/time
        // predicates and missing-object reconciliation may remove rows.
        let statistics = conf.statistics().to_inexact();
        let groups = std::mem::take(&mut conf.file_groups)
            .into_iter()
            .map(|group| {
                let group_statistics = group
                    .file_statistics(None)
                    .map(|statistics| Arc::new(statistics.clone().to_inexact()));
                let group = FileGroup::new(
                    group
                        .into_inner()
                        .into_iter()
                        .map(|mut file| {
                            if let Some(statistics) = &mut file.statistics {
                                let statistics = Arc::make_mut(statistics);
                                statistics.num_rows = statistics.num_rows.to_inexact();
                                statistics.total_byte_size =
                                    statistics.total_byte_size.to_inexact();
                                for column in &mut statistics.column_statistics {
                                    *column = std::mem::take(column).to_inexact();
                                }
                            }
                            file
                        })
                        .collect(),
                );
                match group_statistics {
                    Some(statistics) => group.with_statistics(statistics),
                    None => group,
                }
            })
            .collect();
        conf = FileScanConfigBuilder::from(conf)
            .with_file_groups(groups)
            .with_statistics(statistics)
            .build();
        // Thread the session memory pool into the source so the opener can
        // reserve the object/decode bytes it is about to hold — without
        // this the scan is invisible to the pool and can OOM the process
        // under concurrency with zero pushback.
        let file_source: &dyn std::any::Any = conf.file_source.as_ref();
        if let Some(source) = file_source.downcast_ref::<VixCoreSource>() {
            let mut source = source.clone();
            source.memory_pool = Some(Arc::clone(&state.runtime_env().memory_pool));
            conf.file_source = Arc::new(source);
        }
        Ok(DataSourceExec::from_data_source(conf))
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(
            VixCoreSource::new(table_schema, self.timestamp_filter)
                .with_column_bounds(self.column_bounds.clone())
                .with_null_rejected_columns(self.null_rejected_columns.clone())
                .with_ordered_output(self.emit_ts_desc)
                .with_scan_file_count(self.scan_file_count),
        )
    }
}

/// [`FileSource`] for core files: plain column selection is handled by
/// [`VixCoreOpener`]; any remainder projection expressions are applied by the
/// wrapping [`ProjectionOpener`] (the `JsonSource` pattern).
#[derive(Clone)]
pub struct VixCoreSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
    timestamp_filter: Option<(i64, i64)>,
    /// See [`VixCoreFormat::column_bounds`] (injected post-plan by
    /// [`inject_vix_scan_pruning`]).
    column_bounds: Vec<ColumnBound>,
    /// See [`VixCoreFormat::null_rejected_columns`].
    null_rejected_columns: Vec<String>,
    /// Substring predicates (`LIKE`/`ILIKE`/`str_match`/`str_match_ignore_case`)
    /// pushed down into Format Version 4 whole-page SIMD `memmem` pre-filtering.
    str_predicates: Vec<vortex_index::VixV4StrPredicate>,
    late_source_predicate: Option<LateSourcePredicate>,
    selective_source_range_prepass: bool,
    /// See [`VixCoreFormat::emit_ts_desc`].
    emit_ts_desc: bool,
    /// Session memory pool (injected by `create_physical_plan`); the opener
    /// reserves its object/decode bytes against it.
    memory_pool: Option<Arc<dyn MemoryPool>>,
    scan_file_count: Option<NonZeroUsize>,
}

impl VixCoreSource {
    pub fn new(table_schema: TableSchema, timestamp_filter: Option<(i64, i64)>) -> Self {
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
            timestamp_filter,
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: config::get_config()
                .common
                .vix_selective_source_range_prepass,
            emit_ts_desc: false,
            memory_pool: None,
            scan_file_count: None,
        }
    }

    pub fn with_column_bounds(mut self, column_bounds: Vec<ColumnBound>) -> Self {
        self.column_bounds = column_bounds;
        self
    }

    pub fn with_null_rejected_columns(mut self, columns: Vec<String>) -> Self {
        self.null_rejected_columns = columns;
        self
    }

    pub fn with_ordered_output(mut self, emit_ts_desc: bool) -> Self {
        self.emit_ts_desc = emit_ts_desc;
        self
    }

    fn with_scan_file_count(mut self, count: Option<NonZeroUsize>) -> Self {
        self.scan_file_count = count;
        self
    }

    pub(crate) fn timestamp_filter(&self) -> Option<(i64, i64)> {
        self.timestamp_filter
    }

    pub(crate) fn column_bounds(&self) -> &[ColumnBound] {
        &self.column_bounds
    }

    pub(crate) fn null_rejected_columns(&self) -> &[String] {
        &self.null_rejected_columns
    }

    pub(crate) fn str_predicates(&self) -> &[vortex_index::VixV4StrPredicate] {
        &self.str_predicates
    }

    pub(crate) fn has_late_source_predicate(&self) -> bool {
        self.late_source_predicate.is_some()
            && self.projection.source.iter().any(|p| {
                p.alias == SOURCE_COL_NAME
                    || p.expr
                        .downcast_ref::<Column>()
                        .is_some_and(|c| c.name() == SOURCE_COL_NAME)
            })
    }

    pub(crate) fn projection_exprs(&self) -> &ProjectionExprs {
        &self.projection.source
    }

    pub(crate) fn file_schema(&self) -> &SchemaRef {
        self.table_schema.file_schema()
    }

    pub(crate) fn batch_size_or_default(&self) -> usize {
        self.batch_size.unwrap_or(8_192).max(1)
    }
}

impl fmt::Debug for VixCoreSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VixCoreSource")
            .field("timestamp_filter", &self.timestamp_filter)
            .finish()
    }
}

impl FileSource for VixCoreSource {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.projection
                .source
                .iter()
                .map(|projection| &projection.expr)
                .chain(
                    self.late_source_predicate
                        .iter()
                        .map(LateSourcePredicate::expression),
                ),
            f,
        )
    }

    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        // The logical columns this scan must produce (simple column part of
        // the projection); remainder expressions are applied on top by the
        // ProjectionOpener.
        let file_schema = self.table_schema.file_schema();
        let projected_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);
        // Unsplit cohort prevents a large query split into tiny tables from
        // borrowing a full pool per table. The candidate cohort is at most four
        // files; final nonempty groups can only lower the requested 2/4 width.
        let conversion_width = self.scan_file_count.and_then(|files| {
            if files.get() > 4 {
                return None;
            }
            let pool = vortex_index::shared_cpu_thread_count().ok()?;
            if files.get() > pool / 2 {
                return None;
            }
            let groups = base_config
                .file_groups
                .iter()
                .filter(|group| !group.is_empty())
                .count();
            let active = files.get().max(groups);
            let available = pool / active;
            NonZeroUsize::new(if available >= 4 {
                4
            } else if available >= 2 {
                2
            } else {
                0
            })
        });

        let opener = Arc::new(VixCoreOpener {
            column_bounds: self.column_bounds.clone(),
            null_rejected_columns: self.null_rejected_columns.clone(),
            str_predicates: self.str_predicates.clone(),
            late_source_predicate: self.late_source_predicate.clone(),
            selective_source_range_prepass: self.selective_source_range_prepass,
            emit_ts_desc: self.emit_ts_desc,
            batch_size: self.batch_size.unwrap_or(usize::MAX).max(1),
            object_store,
            projected_schema,
            timestamp_filter: self.timestamp_filter,
            memory_pool: self.memory_pool.clone(),
            conversion_width,
            metrics: self.metrics.clone(),
            partition,
        }) as Arc<dyn FileOpener>;

        ProjectionOpener::try_new(self.projection.clone(), opener, file_schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut conf = self.clone();
        conf.batch_size = Some(batch_size);
        Arc::new(conf)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let new_projection = self.projection.source.try_merge(projection)?;
        source.projection = SplitProjection::new(self.table_schema.file_schema(), &new_projection);
        Ok(Some(Arc::new(source)))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        VIX_EXT
    }

    /// A puffin container cannot be split by byte ranges — every partition
    /// scans whole files (parallelism comes from distributing files across
    /// groups at listing time).
    fn supports_repartitioning(&self) -> bool {
        false
    }
}

/// Opens one core file and streams record batches of the requested LOGICAL
/// columns, resolving each against the file's physical docs columns.
struct VixCoreOpener {
    /// Range conjuncts pushed into the scan + file/chunk skip checks.
    column_bounds: Vec<ColumnBound>,
    /// Columns whose conjuncts are null-rejecting (field-presence skips).
    null_rejected_columns: Vec<String>,
    /// Substring predicates pushed down into Format Version 4 SIMD `memmem` pre-filter.
    str_predicates: Vec<vortex_index::VixV4StrPredicate>,
    late_source_predicate: Option<LateSourcePredicate>,
    selective_source_range_prepass: bool,
    /// §6.2: the table declares `_timestamp DESC` — concat files must
    /// stream through the k-way region merge.
    emit_ts_desc: bool,
    /// Maximum logical output rows per emitted batch.
    batch_size: usize,
    object_store: Arc<dyn ObjectStore>,
    /// The logical columns to produce, in output order.
    projected_schema: SchemaRef,
    timestamp_filter: Option<(i64, i64)>,
    /// Session memory pool for the scan's reservation, when threaded through
    /// `VixCoreFormat::create_physical_plan`.
    memory_pool: Option<Arc<dyn MemoryPool>>,
    conversion_width: Option<NonZeroUsize>,
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
}

fn native_predicate_strategy(
    strategy: config::meta::stream::NativePredicateStrategy,
) -> vortex_index::NativePredicateStrategy {
    use config::meta::stream::NativePredicateStrategy as Engine;
    match strategy {
        Engine::BoundedPrepass => vortex_index::NativePredicateStrategy::BoundedPrepass,
        Engine::DirectResidual => vortex_index::NativePredicateStrategy::DirectResidual,
        Engine::NativeStringEq => vortex_index::NativePredicateStrategy::NativeStringEq,
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// The operation, not its receiver, owns every non-cancellable allocation.
/// Existing serial decode allowances remain allowances, not a claim about RSS.
struct CoreScanOperation {
    io: Arc<ReadOperation>,
    reservation: Arc<parking_lot::Mutex<Option<MemoryReservation>>>,
    /// Held for its Drop: releases the file workspace after the scan ends.
    _workspace: Arc<FileWorkspace>,
    reader_high_water: parking_lot::Mutex<usize>,
    options: parking_lot::Mutex<vortex_index::NativeScanOptions>,
    downstream_wait_ns: Count,
    live_owned_bytes: Arc<AtomicUsize>,
    peak_owned_bytes: AtomicUsize,
    peak_reserved_bytes: Count,
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    location: String,
}

impl CoreScanOperation {
    fn reserve(&self, bytes: usize) -> Result<Arc<CoreMemoryCharge>> {
        let reservation = self.reservation.lock();
        let memory = reservation.as_ref().ok_or_else(|| {
            DataFusionError::ResourcesExhausted("VIX conversion needs an owned memory pool".into())
        })?;
        memory.try_grow(bytes)?;
        let live = self.live_owned_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let previous_peak = self.peak_owned_bytes.fetch_max(live, Ordering::Relaxed);
        if live > previous_peak {
            self.peak_reserved_bytes.add(live - previous_peak);
        }
        Ok(Arc::new(CoreMemoryCharge {
            reservation: Arc::clone(&self.reservation),
            live: Arc::clone(&self.live_owned_bytes),
            bytes,
        }))
    }
    /// Turn a charge only this operation holds into one of exactly `bytes`,
    /// moving just the difference through the pool.
    fn settle(
        &self,
        mut charge: Arc<CoreMemoryCharge>,
        bytes: usize,
    ) -> Result<Arc<CoreMemoryCharge>> {
        let unshared =
            || DataFusionError::Internal("VIX can only settle an unshared memory charge".into());
        let held = Arc::get_mut(&mut charge).ok_or_else(unshared)?;
        if bytes > held.bytes {
            let mut extra = self.reserve(bytes - held.bytes)?;
            let extra_held = Arc::get_mut(&mut extra).ok_or_else(unshared)?;
            held.bytes += std::mem::take(&mut extra_held.bytes);
        } else {
            let release = held.bytes - bytes;
            {
                let reservation = held.reservation.lock();
                if let Some(reservation) = reservation.as_ref() {
                    reservation.shrink(release);
                }
                held.live.fetch_sub(release, Ordering::Relaxed);
            }
            held.bytes = bytes;
        }
        Ok(charge)
    }

    /// Charge decoded values while projection can hold them next to its
    /// output, then keep only the output's referenced bytes charged until
    /// every downstream slice of it is dropped.
    fn own_projected_batch(
        &self,
        plan: &LogicalProjectionPlan,
        decoded: RecordBatch,
    ) -> anyhow::Result<RecordBatch> {
        let decoded_bytes = batch_slice_memory_size(&decoded)?;
        let decoded_charge = self.reserve(decoded_bytes)?;
        // A computed column builds new values next to the decoded ones: admit
        // an output of the decoded size before building it, then settle on
        // the output's referenced bytes while the input is still charged.
        let allowance = self.reserve(if plan.copies_values { decoded_bytes } else { 0 })?;
        let projected = plan.project(&decoded)?;
        let charge = self.settle(allowance, batch_slice_memory_size(&projected)?)?;
        drop(decoded);
        drop(decoded_charge);
        Ok(own_output_batch(projected, charge)?)
    }
}

/// Reader growth rounded up to 1 MiB below 16 MiB, 4 MiB below 64 MiB and
/// 8 MiB above, bounding pool calls while over-reserving at most one step.
fn quantized_reader_reservation(bytes: usize) -> usize {
    const MIB: usize = 1024 * 1024;
    let quantum = if bytes < 16 * MIB {
        MIB
    } else if bytes < 64 * MIB {
        4 * MIB
    } else {
        8 * MIB
    };
    bytes.div_ceil(quantum).saturating_mul(quantum)
}

impl vortex_index::VixReadOperation for CoreScanOperation {
    fn is_cancelled(&self) -> bool {
        self.io.is_cancelled()
    }

    fn check_memory(&self, bytes: usize) -> vortex_index::Result<()> {
        let mut high_water = self.reader_high_water.lock();
        if bytes > *high_water {
            // Grow in coarse steps so small reader increments do not each
            // take the shared pool lock.
            let target = quantized_reader_reservation(bytes);
            if let Some(reservation) = self.reservation.lock().as_ref() {
                reservation
                    .try_grow(target - *high_water)
                    .map_err(|error| vortex_index::VixError::Callback(error.into()))?;
            }
            *high_water = target;
        }
        Ok(())
    }

    fn scan_options(&self) -> vortex_index::NativeScanOptions {
        self.options.lock().clone()
    }

    fn reserve_io(&self, bytes: usize) -> vortex_index::Result<Option<Arc<dyn Send + Sync>>> {
        if self.reservation.lock().is_none() {
            return Ok(None);
        }
        self.reserve(bytes)
            .map(|charge| Some(charge as Arc<dyn Send + Sync>))
            .map_err(|error| {
                vortex_index::VixError::Callback(
                    DataFusionError::ResourcesExhausted(format!(
                        "VIX IO payload of {} needs {bytes} bytes: {error}",
                        self.location
                    ))
                    .into(),
                )
            })
    }

    fn own_merge_batch(
        &self,
        batch: RecordBatch,
        _region: Arc<dyn Send + Sync>,
    ) -> vortex_index::Result<RecordBatch> {
        if self.reservation.lock().is_none() {
            return Ok(batch);
        }
        let bytes = batch_slice_memory_size(&batch)
            .map_err(|error| vortex_index::VixError::Callback(error.into()))?;
        let charge = self
            .reserve(bytes)
            .map_err(|error| vortex_index::VixError::Callback(error.into()))?;
        own_output_batch(batch, charge)
            .map_err(|error| vortex_index::VixError::Callback(error.into()))
    }

    fn supports_conversion(&self) -> bool {
        self.options.lock().conversion.is_some() && self.reservation.lock().is_some()
    }

    fn reserve_conversion(&self, bytes: usize) -> vortex_index::Result<Box<dyn Send + Sync>> {
        self.reserve(bytes)
            .map(|owner| Box::new(owner) as Box<dyn Send + Sync>)
            .map_err(|error| vortex_index::VixError::Callback(error.into()))
    }

    fn own_conversion_output(
        &self,
        batch: RecordBatch,
        owner: Arc<dyn Send + Sync>,
    ) -> vortex_index::Result<RecordBatch> {
        own_output_batch(batch, owner)
            .map_err(|error| vortex_index::VixError::Callback(error.into()))
    }
}

/// Account producer values once, before the merge creates output slices.
/// IO payloads have separate owners; downstream slices retain this charge.
fn batch_slice_memory_size(batch: &RecordBatch) -> Result<usize> {
    /// Bytes referenced by long (out-of-line) view values. The length is the
    /// low 32 bits of each 16-byte view; values of at most 12 bytes are inline.
    fn long_view_bytes(views: &[u128], nulls: Option<&arrow::buffer::NullBuffer>) -> usize {
        let len = |view: &u128| {
            let len = *view as u32 as usize;
            if len > 12 { len } else { 0 }
        };
        match nulls.filter(|nulls| nulls.null_count() > 0) {
            None => views.iter().map(len).sum(),
            Some(nulls) => views
                .iter()
                .zip(nulls.iter())
                .map(|(view, valid)| if valid { len(view) } else { 0 })
                .sum(),
        }
    }
    /// Arrow 58 counts view records but not the out-of-line bytes they
    /// reference, at any nesting depth. Each view array is charged the
    /// smaller of its referenced long values and its data buffers: repeated
    /// values (dictionary expansion) share one backing, and a slice of a
    /// large decoded chunk references only part of it.
    fn view_backing_bytes(data: &arrow::array::ArrayData) -> usize {
        fn charge<T: arrow::datatypes::ByteViewType + ?Sized>(
            data: &arrow::array::ArrayData,
        ) -> usize {
            let array = arrow::array::GenericByteViewArray::<T>::from(data.clone());
            let backing: usize = array.data_buffers().iter().map(|buffer| buffer.len()).sum();
            long_view_bytes(array.views(), array.nulls()).min(backing)
        }
        let own = match data.data_type() {
            DataType::Utf8View => charge::<arrow::datatypes::StringViewType>(data),
            DataType::BinaryView => charge::<arrow::datatypes::BinaryViewType>(data),
            _ => 0,
        };
        data.child_data().iter().fold(own, |bytes, child| {
            bytes.saturating_add(view_backing_bytes(child))
        })
    }
    fn array_bytes(array: &dyn Array) -> Result<usize> {
        let data = array.to_data();
        let bytes = config::utils::arrow::slice_memory_size_without_view_buffers(&data)?
            .saturating_add(view_backing_bytes(&data));
        Ok(bytes.saturating_add(std::mem::size_of::<arrow::array::ArrayData>()))
    }
    batch
        .columns()
        .iter()
        .try_fold(std::mem::size_of::<RecordBatch>(), |bytes, column| {
            Ok(bytes.saturating_add(array_bytes(column.as_ref())?))
        })
}

fn own_projection_batch(
    input: &RecordBatch,
    output: RecordBatch,
    operation: &CoreScanOperation,
) -> Result<RecordBatch> {
    fn ranges(data: &arrow::array::ArrayData, out: &mut Vec<std::ops::Range<usize>>) {
        for buffer in data
            .buffers()
            .iter()
            .chain(data.nulls().map(|n| n.buffer()))
        {
            let start = buffer.as_ptr() as usize;
            out.push(start..start + buffer.len());
        }
        for child in data.child_data() {
            ranges(child, out);
        }
    }
    fn union(mut ranges: Vec<std::ops::Range<usize>>) -> Vec<std::ops::Range<usize>> {
        ranges.sort_unstable_by_key(|range| range.start);
        let mut merged: Vec<std::ops::Range<usize>> = Vec::new();
        for range in ranges {
            if let Some(last) = merged.last_mut().filter(|last| last.end >= range.start) {
                last.end = last.end.max(range.end);
            } else {
                merged.push(range);
            }
        }
        merged
    }
    fn column_address(column: &ArrayRef) -> usize {
        Arc::as_ptr(column) as *const () as usize
    }
    // Columns passed through unchanged share the producer charge; only
    // columns the projection built need their buffers inspected.
    let mut input_columns: Vec<usize> = input.columns().iter().map(column_address).collect();
    input_columns.sort_unstable();
    let mut projected = Vec::new();
    for column in output.columns() {
        if input_columns
            .binary_search(&column_address(column))
            .is_err()
        {
            ranges(&column.to_data(), &mut projected);
        }
    }
    if projected.is_empty() {
        return Ok(output);
    }
    let mut original = Vec::new();
    for column in input.columns() {
        ranges(&column.to_data(), &mut original);
    }
    let original = union(original);
    // Both lists are sorted and disjoint: one forward sweep finds the bytes
    // of each projected range that are not inside a producer buffer.
    let mut bytes = 0usize;
    let mut first = 0usize;
    for range in union(projected) {
        while first < original.len() && original[first].end <= range.start {
            first += 1;
        }
        let mut shared = 0usize;
        for old in original[first..]
            .iter()
            .take_while(|old| old.start < range.end)
        {
            shared += range.end.min(old.end) - range.start.max(old.start);
        }
        bytes += range.len() - shared;
    }
    if bytes == 0 {
        Ok(output)
    } else {
        own_output_batch(output, operation.reserve(bytes)?)
    }
}

struct CoreMemoryCharge {
    reservation: Arc<parking_lot::Mutex<Option<MemoryReservation>>>,
    live: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for CoreMemoryCharge {
    fn drop(&mut self) {
        // Shrink and the live count change under one lock, so FileWorkspace
        // always sees `live` equal to the bytes still held by charges.
        let reservation = self.reservation.lock();
        if let Some(reservation) = reservation.as_ref() {
            reservation.shrink(self.bytes);
        }
        self.live.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The per-file workspace: the opener estimate, the reader high water and
/// the late-selection allowance. The opener stream and the scan operation
/// share it. When both are gone, the reservation keeps only the bytes that
/// output charges still hold, so a retained output row does not keep the
/// whole file budget.
struct FileWorkspace {
    reservation: Arc<parking_lot::Mutex<Option<MemoryReservation>>>,
    live: Arc<AtomicUsize>,
}

impl Drop for FileWorkspace {
    fn drop(&mut self) {
        let reservation = self.reservation.lock();
        if let Some(memory) = reservation.as_ref() {
            let keep = self.live.load(Ordering::Relaxed);
            memory.shrink(memory.size().saturating_sub(keep));
        }
    }
}

/// Preserve the complete admitted native owner, including backing hidden by
/// Arrow/Bytes slices. Never infer parent allocation size from visible capacity.
struct OwnedOutputBuffer {
    _buffer: arrow::buffer::Buffer,
    _charge: Arc<dyn Send + Sync>,
}

fn own_output_buffer(
    buffer: arrow::buffer::Buffer,
    charge: &Arc<dyn Send + Sync>,
) -> arrow::buffer::Buffer {
    let ptr = std::ptr::NonNull::new(buffer.as_ptr() as *mut u8).expect("Arrow buffer pointer");
    let len = buffer.len();
    let owner = Arc::new(std::panic::AssertUnwindSafe(OwnedOutputBuffer {
        _buffer: buffer,
        _charge: Arc::clone(charge),
    }));
    // SAFETY: owner retains the exact immutable allocation supplying ptr/len.
    unsafe { arrow::buffer::Buffer::from_custom_allocation(ptr, len, owner) }
}

fn own_output_data(
    data: arrow::array::ArrayData,
    charge: &Arc<dyn Send + Sync>,
) -> arrow::array::ArrayData {
    let buffers = data
        .buffers()
        .iter()
        .cloned()
        .map(|buffer| own_output_buffer(buffer, charge))
        .collect();
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(|child| own_output_data(child, charge))
        .collect();
    let nulls = data.nulls().map(|nulls| {
        let bits = nulls.inner();
        let buffer = arrow::buffer::BooleanBuffer::new(
            own_output_buffer(bits.inner().clone(), charge),
            bits.offset(),
            bits.len(),
        );
        // SAFETY: identical immutable bits preserve the existing null count.
        unsafe { arrow::buffer::NullBuffer::new_unchecked(buffer, nulls.null_count()) }
    });
    // SAFETY: only allocation owners changed; bytes, types, offsets, child
    // lengths and null validity remain identical to the valid input ArrayData.
    unsafe {
        data.into_builder()
            .buffers(buffers)
            .child_data(children)
            .nulls(nulls)
            .build_unchecked()
    }
}

fn own_output_batch(batch: RecordBatch, charge: Arc<dyn Send + Sync>) -> Result<RecordBatch> {
    // Full native admission transfers before envelope credits release. The
    // conservative charge survives every downstream slice/clone and bounds
    // opaque parents without attempting to reconstruct allocator capacity.
    let columns = batch
        .columns()
        .iter()
        .map(|column| arrow::array::make_array(own_output_data(column.to_data(), &charge)))
        .collect();
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// Read the operation's fixed counters when DataFusion snapshots metrics.
/// CPU leaves update only their budget: no external callback can run there.
#[derive(Debug)]
struct CoreNativeMetric {
    budget: Option<Arc<vortex_index::ScanCpuBudget>>,
    index: usize,
    accumulated: AtomicUsize,
}

impl CoreNativeMetric {
    fn register(
        budget: &Arc<vortex_index::ScanCpuBudget>,
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
        location: &str,
    ) {
        let names = [
            "vix_conversion_submitted",
            "vix_conversion_completed",
            "vix_conversion_inline_fallbacks",
            "vix_conversion_max_file_peak_jobs",
            "vix_conversion_max_file_peak_bytes",
            "vix_conversion_queue_wait_ns",
            "vix_conversion_wall_ns",
            "vix_conversion_callback_wall_ns",
        ];
        for (index, name) in names.into_iter().enumerate() {
            MetricBuilder::new(metrics)
                .with_partition(partition)
                .with_new_label("file", location.to_string())
                .build(MetricValue::Custom {
                    name: name.into(),
                    value: Arc::new(Self {
                        budget: Some(Arc::clone(budget)),
                        index,
                        accumulated: AtomicUsize::new(0),
                    }),
                });
        }
    }
}

impl fmt::Display for CoreNativeMetric {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.as_usize())
    }
}

impl CustomMetricValue for CoreNativeMetric {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self {
            budget: None,
            index: self.index,
            accumulated: AtomicUsize::new(0),
        })
    }

    fn aggregate(&self, other: Arc<dyn CustomMetricValue>) {
        let value = other.as_usize();
        if matches!(self.index, 3 | 4) {
            self.accumulated.fetch_max(value, Ordering::Relaxed);
        } else {
            let _ =
                self.accumulated
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_add(value))
                    });
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_usize(&self) -> usize {
        let value = self.budget.as_ref().map_or(0, |budget| {
            let snapshot = budget.snapshot();
            [
                snapshot.submitted as u64,
                snapshot.completed as u64,
                snapshot.inline_fallbacks as u64,
                snapshot.peak_jobs as u64,
                snapshot.peak_bytes as u64,
                snapshot.queue_wait_ns,
                snapshot.conversion_wall_ns,
                snapshot.callback_wall_ns,
            ][self.index]
                .min(usize::MAX as u64) as usize
        });
        let accumulated = self.accumulated.load(Ordering::Relaxed);
        if matches!(self.index, 3 | 4) {
            value.max(accumulated)
        } else {
            value.saturating_add(accumulated)
        }
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self.index == other.index && self.as_usize() == other.as_usize())
    }
}

/// How the opener reaches one object's docs blob.
enum DocsInput {
    /// The complete object bytes (full scans, cached mode, fallbacks).
    Bytes(bytes::Bytes),
    /// Ranged open — the scan fetches only the chunks it touches.
    Ranged(Arc<dyn VixRangeSource>),
}

impl DocsInput {
    fn open(self) -> anyhow::Result<VixDocs> {
        match self {
            DocsInput::Bytes(data) => VixDocs::open(data),
            DocsInput::Ranged(source) => VixDocs::open_ranged(source),
        }
    }
}

/// Ranged scans are mandatory for row selections, narrow projections, and
/// large objects. `_source` is the dominant row-store column: a full scan
/// that does not request it should not fetch and reserve it merely because
/// the object is below the whole-object safety threshold.
fn should_use_ranged_scan(
    projected_schema: &Schema,
    has_row_selection: bool,
    file_size: usize,
    large_file_threshold: usize,
) -> bool {
    has_row_selection
        || projected_schema.field_with_name(SOURCE_COL_NAME).is_err()
        || (large_file_threshold > 0 && file_size >= large_file_threshold)
}

/// Equality bounds activate the existing dictionary-aware BoundedPrepass.
/// IN and full-text predicates use the separately gated predicate-first pass.
fn has_string_equality(bounds: &[ColumnBound]) -> bool {
    bounds.iter().any(|bound| {
        matches!(
            (&bound.min, &bound.max),
            (Some((BoundValue::Str(min), true)), Some((BoundValue::Str(max), true)))
                if min == max
        )
    })
}

impl FileOpener for VixCoreOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        self.open_with_block_tier(file, infra::cache::file_data::block::global().is_some())
    }
}

impl VixCoreOpener {
    fn open_with_block_tier(
        &self,
        file: PartitionedFile,
        block_tier_active: bool,
    ) -> Result<FileOpenFuture> {
        let store = Arc::clone(&self.object_store);
        let projected_schema = Arc::clone(&self.projected_schema);
        let timestamp_filter = self.timestamp_filter;
        let column_bounds = self.column_bounds.clone();
        let null_rejected_columns = self.null_rejected_columns.clone();
        let source_str_predicates = self.str_predicates.clone();
        let late_source_predicate = self
            .late_source_predicate
            .clone()
            .filter(|_| projected_schema.field_with_name(SOURCE_COL_NAME).is_ok());
        let selective_source_range_prepass = self.selective_source_range_prepass;
        let emit_ts_desc = self.emit_ts_desc;
        let memory_pool = self.memory_pool.clone();
        let batch_size = self.batch_size;
        let conversion_width = self.conversion_width;
        let metrics = self.metrics.clone();
        let partition = self.partition;
        let predicate = native_predicate_strategy(
            file.extensions
                .get::<VixScanSelection>()
                .map(|selection| selection.native_predicate)
                .unwrap_or_default(),
        );
        // Row selection from the inverted index, if any.
        let selection = file
            .extensions
            .get::<VixScanSelection>()
            .and_then(|s| s.row_ids.clone());
        let v4_slice = file.extensions.get::<VixV4ScanSlice>().cloned();

        Ok(async move {
            let location = file.object_meta.location.clone();
            // Row selections and projections that do not request `_source`
            // use chunk-granular reads regardless of object size. Large
            // wide scans also go ranged to bound their pool reservation.
            let force_ranged_size = config::get_config().common.vix_full_scan_ranged_min_bytes;
            let equality_prepass = selective_source_range_prepass
                && predicate == vortex_index::NativePredicateStrategy::BoundedPrepass
                && has_string_equality(&column_bounds);
            // Note: do NOT drop `late_source_predicate` when `selection.is_some()` here;
            // v4 native scans refine even a superset `selection` wave-by-wave before reading
            // `_source`, while the legacy whole-file prepass below still requires `selection.is_none()`.
            // Match the disk downloader's perf5 boundary. Range reads still
            // probe existing whole-file memory/disk copies before the block tier.
            // Listing locations include request/account prefixes, not just the key.
            let (_, cache_key) = super::storage::format_location(&location);
            let left_to_blocks = crate::file_cache::leaves_to_block_tier(
                infra::cache::file_data::CacheType::Disk,
                cache_key.as_ref(),
                i64::try_from(file.object_meta.size).unwrap_or(i64::MAX),
                block_tier_active,
                config::get_config().limit.file_download_small_object_bytes,
            );
            let ranged_wanted = left_to_blocks || equality_prepass || late_source_predicate.is_some() || should_use_ranged_scan(
                &projected_schema,
                selection.is_some(),
                usize::try_from(file.object_meta.size).unwrap_or(usize::MAX),
                force_ranged_size,
            );
            let wants_ranged =
                docs_range_source(&store, &file.object_meta, ranged_wanted).is_some();

            // Charge what the scan actually holds: reader-retained bytes
            // (check_memory), IO payloads (reserve_io), decoded and projected
            // batches (own_projected_batch / own_merge_batch) and conversion
            // workspace. A whole-object read holds the object before the reader
            // reports it, so admit those bytes first; a ranged read starts empty.
            let estimate = if wants_ranged {
                0
            } else {
                usize::try_from(file.object_meta.size).unwrap_or(usize::MAX)
            };
            // Shared so the ordered merge path can GROW it per opened
            // region from the blocking scan thread (pool pushback instead
            // of invisible allocation); the stream holds it alive.
            let reservation: Arc<parking_lot::Mutex<Option<MemoryReservation>>> =
                Arc::new(parking_lot::Mutex::new(match &memory_pool {
                    Some(pool) => {
                        let reservation = MemoryConsumer::new(format!(
                            "VixCoreOpener[{location}]"
                        ))
                        .register(pool);
                        reservation.try_grow(estimate)?;
                        Some(reservation)
                    }
                    None => None,
                }));
            let io_stats = Arc::new(FetchStats::for_source(
                metrics.clone(), partition, location.to_string(),
            ));
            let io_operation = ReadOperation::new(Arc::clone(&io_stats), None);
            let operation_owner = io_operation.owner_guard();
            let live_owned_bytes = Arc::new(AtomicUsize::new(0));
            let workspace = Arc::new(FileWorkspace {
                reservation: Arc::clone(&reservation),
                live: Arc::clone(&live_owned_bytes),
            });
            let operation = Arc::new(CoreScanOperation {
                io: Arc::clone(&io_operation),
                reservation: Arc::clone(&reservation),
                _workspace: Arc::clone(&workspace),
                reader_high_water: parking_lot::Mutex::new(estimate),
                options: parking_lot::Mutex::new(vortex_index::NativeScanOptions {
                    predicate,
                    conversion: None,
                    selection_decode: None,
                }),
                downstream_wait_ns: MetricBuilder::new(&metrics)
                    .with_new_label("file", location.to_string())
                    .counter("vix_downstream_wait_ns", partition),
                live_owned_bytes,
                peak_owned_bytes: AtomicUsize::new(0),
                peak_reserved_bytes: MetricBuilder::new(&metrics)
                    .with_new_label("file", location.to_string())
                    .counter("vix_conversion_file_peak_reserved_bytes_sum", partition),
                metrics,
                partition,
                location: location.to_string(),
            });
            // This is an admission ceiling, not a decoded-size estimate. The
            // encoding-tree proof decides whether each chunk fits it.
            let conversion_bytes = memory_pool.as_ref().and_then(|pool| {
                match pool.memory_limit() {
                    MemoryLimit::Finite(bytes) => NonZeroUsize::new(bytes.saturating_sub(pool.reserved())),
                    _ => None,
                }
            });

            // M19: when this file's object is gone from the store (deleted
            // externally, e.g. S3 lifecycle expiry) the scan DEGRADES — the
            // file contributes zero rows instead of failing the whole query
            // — and its stale file_list row is reconciled in the background.
            // Only for the not-found error class and file_list-tracked keys.
            let cleanup_key = stale_row_cleanup_key(&location);
            let cleanup_handle = tokio::runtime::Handle::try_current().ok();

            // Ranged mode fetches projected chunks through the cache ladder.
            // Small wide scans and deployments without blocks keep the
            // existing whole-object path below the safety threshold.
            let input = match docs_range_source(&store, &file.object_meta, ranged_wanted) {
                Some(source) => DocsInput::Ranged(io_operation.run(|| {
                    source.for_current_operation().unwrap_or(source)
                })),
                None => {
                    let bytes = async {
                        store
                            .get_opts(&location, GetOptions::default())
                            .await?
                            .bytes()
                            .await
                    }
                    .await;
                    match bytes {
                        Ok(bytes) => DocsInput::Bytes(bytes),
                        Err(e @ object_store::Error::NotFound { .. })
                            if cleanup_key.is_some() =>
                        {
                            log::warn!(
                                "vix scan: object {location} is gone (deleted externally): degrading to an empty scan; removing its stale file_list row ({e})"
                            );
                            if let Some(key) = cleanup_key {
                                spawn_stale_row_cleanup(cleanup_handle.as_ref(), key);
                            }
                            return Ok(futures::stream::empty().boxed());
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
            };

            // The whole scan (footer parse + chunk decode, plus the range
            // fetches it blocks on in ranged mode) runs on the dedicated
            // vortex runtime; batches stream over a small channel so memory
            // stays bounded. A PANIC inside the decode must surface as a
            // stream error — a silently dropped sender would end the stream
            // early and truncate results.
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch>>(2);
            let panic_tx = tx.clone();
            let panic_location = location.clone();
            let v4_cache_key = cleanup_key
                .clone()
                .unwrap_or_else(|| cache_key.as_ref().to_string());
            let v4_file_size = file.object_meta.size;
            let handle = VORTEX_RUNTIME.spawn_blocking(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    io_operation.run(|| vortex_index::with_read_operation(
                        operation.clone(),
                        || {
                    let open_result = match v4_slice.as_ref().and_then(|s| s.preopened.clone()) {
                        Some(preopened) => Ok(VixDocs::from_v4(preopened)),
                        None => match input {
                            DocsInput::Ranged(source) => {
                                if let Some(shared) = V4_DOCS_CACHE.get(&v4_cache_key, v4_file_size)
                                {
                                    Ok(VixDocs::from_v4(Arc::new(
                                        vortex_index::VixDocsV4::from_shared(shared, source),
                                    )))
                                } else {
                                    let opened = VixDocs::open_ranged(source);
                                    if let Ok(ref docs) = opened
                                        && let Some(v4) = docs.as_v4()
                                    {
                                        V4_DOCS_CACHE.put(
                                            v4_cache_key.clone(),
                                            v4_file_size,
                                            v4.shared(),
                                        );
                                    }
                                    opened
                                }
                            }
                            other => other.open(),
                        },
                    };
                    open_result.and_then(|docs| {
                        // file-level skip: the predicate provably matches
                        // nothing in this file (footer metadata only — zero
                        // data reads). Empty stream, reservation released.
                        if let Some(tier) = file_provably_skippable(
                            &docs,
                            timestamp_filter,
                            &column_bounds,
                            &null_rejected_columns,
                        ) {
                            log::debug!("vix scan: skipped {location} ({tier})");
                            return Ok(());
                        }
                        // Do not duplicate the existing dictionary-aware equality pass.
                        let mut effective_str_preds: Vec<vortex_index::VixV4StrPredicate> =
                            source_str_predicates.clone();
                        if let Some(slice) = v4_slice.as_ref() {
                            effective_str_preds.extend(slice.str_predicates.iter().cloned());
                        }
                        if let Some(v4) = docs.as_v4().cloned()
                            && (!emit_ts_desc || v4.row_order().is_ts_desc())
                        {
                            if selection.as_deref().is_some_and(RowIdBitmap::is_empty) {
                                return Ok(());
                            }
                            let page_range = v4_slice
                                .as_ref()
                                .map_or(0..v4.page_count(), |s| {
                                    s.resolve_page_range(v4.page_count())
                                });
                            // Emit `DataType::Utf8` directly whenever `projected_schema` does not
                            // request `Utf8View`, avoiding `LogicalProjectionPlan`'s
                            // `CastExpr(Utf8View -> Utf8)` string copy across billions of rows.
                            let utf8_as_view = projected_schema
                                .fields()
                                .iter()
                                .any(|f| matches!(f.data_type(), DataType::Utf8View));
                            // Route through `LogicalProjectionPlan` + `CoreScanOperation` so
                            // `SELECT COUNT(*)` (empty projection), schema evolution casts,
                            // typed NULLs for absent columns, `json_get_*` fallbacks, and
                            // DataFusion `MemoryPool` accounting are 100% identical to v3!
                            let plan = LogicalProjectionPlan::new_for_v4(
                                &docs,
                                &projected_schema,
                                utf8_as_view,
                            )?;
                            let phys_refs: Vec<&str> = plan
                                .physical_projection
                                .iter()
                                .map(String::as_str)
                                .collect();
                            let sel_vec: Option<Vec<u64>> = selection
                                .as_deref()
                                .map(|bits| bits.to_roaring_treemap().iter().collect());
                            let scan_opts = vortex_index::VixV4ScanOptions {
                                decode_threads: config::get_config()
                                    .common
                                    .vix_scan_decode_threads,
                                utf8_as_view,
                                ..vortex_index::VixV4ScanOptions::configured()
                            };
                            let op_mem = Some(&operation)
                                .filter(|op| op.reservation.lock().is_some());
                            // Wave-level predicate-first filtering on v4: evaluate
                            // `late_source_predicate` on narrow filter columns per wave BEFORE
                            // decoding non-filter columns and `_source` (no whole-file prepass,
                            // no 2% broad-match cutoff, and respects `v4_slice.page_range` +
                            // downstream `LIMIT` early-stop).
                            let v4_pred_plan = match late_source_predicate.as_ref() {
                                Some(pred) => pred.prepare_v4_filter(&docs, utf8_as_view)?,
                                None => None,
                            };
                            let v4_late_active = v4_pred_plan.is_some();
                            let mut v4_late_rows: usize = 0;
                            let mut v4_late_memory_refused = false;
                            let mut send = |batch: RecordBatch| {
                                let started = Instant::now();
                                let result = tx
                                    .blocking_send(Ok(batch))
                                    .map_err(|_| anyhow::anyhow!("scan consumer dropped"));
                                operation.downstream_wait_ns.add(
                                    elapsed_ns(started).min(usize::MAX as u64) as usize,
                                );
                                result
                            };
                            // Coalesce tiny filtered page batches (e.g. 2% selectivity -> ~180 rows/page)
                            // up to `batch_size` rows on analytical scans (no `_source`) so DataFusion
                            // receives ~5K full batches instead of 226K tiny batches.
                            let coalesce_small = !plan
                                .physical_projection
                                .iter()
                                .any(|c| c == SOURCE_COL_NAME)
                                && batch_size > 0;
                            let small_threshold = batch_size / 4;
                            let mut small_buf: Vec<RecordBatch> = Vec::new();
                            let mut small_rows: usize = 0;
                            let flush_small =
                                |small_buf: &mut Vec<RecordBatch>,
                                 small_rows: &mut usize,
                                 send: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>|
                                 -> std::result::Result<(), vortex_index::VixError> {
                                    if small_buf.is_empty() {
                                        return Ok(());
                                    }
                                    let merged = if small_buf.len() == 1 {
                                        small_buf.pop().unwrap()
                                    } else {
                                        let schema = small_buf[0].schema();
                                        let b = arrow::compute::concat_batches(&schema, small_buf.iter())
                                            .map_err(|e| {
                                                vortex_index::VixError::Callback(anyhow::anyhow!(
                                                    "v4 coalesce small batches: {e}"
                                                ))
                                            })?;
                                        small_buf.clear();
                                        b
                                    };
                                    *small_rows = 0;
                                    emit_bounded_batch(merged, batch_size, send)
                                        .map_err(vortex_index::VixError::Callback)
                                };
                            {
                                let late_rows_ref = &mut v4_late_rows;
                                let late_refused_ref = &mut v4_late_memory_refused;
                                let op_ref = operation.as_ref();
                                let v4_pf_cols = v4_pred_plan
                                    .as_ref()
                                    .map(|p| p.physical_projection.clone());
                                let mut v4_pf_eval = |batch: &RecordBatch| {
                                    if *late_refused_ref {
                                        return Ok(vortex_index::VixV4PageFilterDecision::Disable);
                                    }
                                    let (Some(late_pred), Some(pred_plan)) = (
                                        late_source_predicate.as_ref(),
                                        v4_pred_plan.as_ref(),
                                    ) else {
                                        return Ok(vortex_index::VixV4PageFilterDecision::Disable);
                                    };
                                    match late_pred.eval_page_batch(
                                        pred_plan,
                                        batch,
                                        Some(op_ref),
                                    ) {
                                        Ok(Some(kept)) => {
                                            *late_rows_ref =
                                                late_rows_ref.saturating_add(kept.len());
                                            Ok(vortex_index::VixV4PageFilterDecision::Keep(kept))
                                        }
                                        Ok(None) => {
                                            *late_refused_ref = true;
                                            Ok(vortex_index::VixV4PageFilterDecision::Disable)
                                        }
                                        Err(err) => Err(vortex_index::VixError::Callback(err)),
                                    }
                                };
                                let mut v4_page_filter = v4_pf_cols.map(|columns| {
                                    vortex_index::VixV4PageFilter {
                                        columns,
                                        eval: &mut v4_pf_eval,
                                    }
                                });
                                v4.scan_page_range_with_filter(
                                    page_range,
                                    &phys_refs,
                                    sel_vec.as_deref(),
                                    timestamp_filter,
                                    &column_bounds,
                                    &effective_str_preds,
                                    v4_page_filter.as_mut(),
                                    &scan_opts,
                                    &mut |batch| {
                                        let projected = match op_mem {
                                            Some(op) => op
                                                .own_projected_batch(&plan, batch)
                                                .map_err(vortex_index::VixError::Callback)?,
                                            None => plan
                                                .project(&batch)
                                                .map_err(vortex_index::VixError::Callback)?,
                                        };
                                        if coalesce_small && projected.num_rows() < small_threshold {
                                            small_rows += projected.num_rows();
                                            small_buf.push(projected);
                                            if small_rows >= batch_size {
                                                flush_small(&mut small_buf, &mut small_rows, &mut send)?;
                                            }
                                            return Ok(());
                                        }
                                        if !small_buf.is_empty() {
                                            flush_small(&mut small_buf, &mut small_rows, &mut send)?;
                                        }
                                        emit_bounded_batch(projected, batch_size, &mut send)
                                            .map_err(vortex_index::VixError::Callback)
                                    },
                                )?;
                            }
                            if late_source_predicate.is_some() {
                                let count = |name: &'static str, value: usize| {
                                    MetricBuilder::new(&operation.metrics)
                                        .counter(name, operation.partition)
                                        .add(value);
                                };
                                if v4_late_memory_refused {
                                    count("vix_late_source_memory_refused_files", 1);
                                } else if v4_late_active {
                                    count("vix_late_source_selected_files", 1);
                                    count("vix_late_source_selected_rows", v4_late_rows);
                                } else {
                                    count("vix_late_source_streaming_files", 1);
                                }
                            }
                            flush_small(&mut small_buf, &mut small_rows, &mut send)?;
                            return Ok(());
                        }
                        let v4_handles_str_late =
                            docs.as_v4().is_some() && !effective_str_preds.is_empty();
                        let late_selection = if selection.is_some()
                            || v4_handles_str_late
                            || (predicate == vortex_index::NativePredicateStrategy::BoundedPrepass
                                && has_string_equality(&column_bounds)
                                && (!emit_ts_desc || docs.row_order().is_ts_desc()))
                        {
                            None
                        } else {
                            // The pass reserves what it holds as it goes; a
                            // refusal keeps the streaming scan below.
                            late_source_predicate
                                .as_ref()
                                .map(|predicate| predicate.select(&docs, Some(operation.as_ref())))
                                .transpose()?
                                .and_then(|decision| decision.record(&operation))
                        };
                        let selection = selection
                            .as_deref()
                            .or(late_selection.as_ref().map(|late| &late.rows));
                        if selection.is_some_and(RowIdBitmap::is_empty) {
                            return Ok(());
                        }
                        let pure_native_projection = !projected_schema.fields().is_empty()
                            && projected_schema.fields().iter().all(|field| {
                                docs.field_by_name(field.name())
                                    .is_some_and(|stored| stored.data_type() == field.data_type())
                                    && !matches!(field.name().as_str(), SOURCE_COL_NAME | config::ORIGINAL_DATA_COL_NAME)
                            });
                        let conversion_enabled = wants_ranged && selection.is_none() && pure_native_projection
                            && (!emit_ts_desc || docs.row_order().is_ts_desc())
                            && config::get_config().common.vix_scan_decode_threads <= 1
                            && conversion_width.is_some()
                            && conversion_bytes.is_some();
                        if conversion_enabled
                            && let (Some(width), Some(bytes)) = (conversion_width, conversion_bytes)
                        {
                            let budget = Arc::new(vortex_index::ScanCpuBudget::new(width, bytes));
                            CoreNativeMetric::register(&budget, &operation.metrics,
                                operation.partition, &operation.location);
                            operation.options.lock().conversion = Some(budget);
                        }
                        // When a few-file large full scan cannot use the shared conversion
                        // pool (e.g. SELECT * projecting `_source` or schema cast), auto-assign
                        // Vortex's multi-thread decode pool instead of running single-threaded.
                        const AUTO_DECODE_MIN_FILE_BYTES: u64 = 32 * 1024 * 1024;
                        let auto_decode_threads = if !conversion_enabled
                            && selection.is_none()
                            && (!emit_ts_desc || docs.row_order().is_ts_desc())
                            && config::get_config().common.vix_scan_decode_threads == 0
                            && file.object_meta.size >= AUTO_DECODE_MIN_FILE_BYTES
                        {
                            conversion_width.map_or(0, NonZeroUsize::get)
                        } else {
                            0
                        };
                        let mut send = |batch: RecordBatch| {
                            let started = Instant::now();
                            let result = tx.blocking_send(Ok(batch))
                                .map_err(|_| anyhow::anyhow!("scan consumer dropped"));
                            operation.downstream_wait_ns.add(
                                elapsed_ns(started).min(usize::MAX as u64) as usize,
                            );
                            result
                        };
                        // §6.2: under a declared-sort table a CONCAT file
                        // streams through the k-way region merge (its rows
                        // are only piecewise sorted). IO payloads and decoded
                        // batches retain independent, releasable charges.
                        if emit_ts_desc && !docs.row_order().is_ts_desc() {
                            return scan_core_docs_merged_with_str_preds(
                                docs,
                                &projected_schema,
                                selection,
                                timestamp_filter,
                                &column_bounds,
                                &effective_str_preds,
                                batch_size,
                                Some(&operation),
                                &mut || Ok(()),
                                &mut send,
                            );
                        }
                        // Selected rows cost the decode of their whole
                        // chunks: decode several at once, each admitted in
                        // this operation's reservation while in flight. The
                        // region merge above has a thread per open region.
                        if selection.is_some()
                            && operation.reservation.lock().is_some()
                            && let Some(chunks) = NonZeroUsize::new(
                                config::get_config().common.vix_selection_decode_chunks,
                            )
                            .filter(|chunks| chunks.get() > 1)
                        {
                            let budget = Arc::new(
                                vortex_index::ScanCpuBudget::for_selected_chunks(chunks),
                            );
                            CoreNativeMetric::register(&budget, &operation.metrics,
                                operation.partition, &operation.location);
                            operation.options.lock().selection_decode = Some(budget);
                        }
                        scan_core_docs_with_decode_threads(
                            docs,
                            &projected_schema,
                            selection,
                            timestamp_filter,
                            &column_bounds,
                            batch_size,
                            auto_decode_threads,
                            Some(&operation),
                            &mut send,
                        )
                    })
                        },
                    ))
                }));
                // This point is after the controller and every started CPU leaf
                // have returned, including unwind/cancellation drains. Keep the
                // exact registered location for query+file attribution: normal
                // distributed plan rendering intentionally aggregates labels.
                let selection_budget = operation.options.lock().selection_decode.clone();
                if let Some(budget) = selection_budget {
                    let snapshot = budget.snapshot();
                    config::metrics::VIX_SELECTION_DECODE_CHUNKS_TOTAL
                        .with_label_values(&["pool"])
                        .inc_by(snapshot.completed);
                    config::metrics::VIX_SELECTION_DECODE_CHUNKS_TOTAL
                        .with_label_values(&["scan_thread"])
                        .inc_by(snapshot.inline_fallbacks);
                }
                let conversion_budget = operation.options.lock().conversion.clone();
                if let Some(budget) = conversion_budget {
                    let snapshot = budget.snapshot();
                    let outcome = match &result {
                        Ok(Ok(())) => "ok",
                        Ok(Err(_)) => "error",
                        Err(_) => "panic",
                    };
                    log::info!(
                        "vix conversion scan complete: location={:?}, outcome={}, cancelled={}, submitted={}, completed={}, inline_fallbacks={}, peak_jobs={}, peak_bytes={}, queue_wait_ns={}, conversion_wall_ns={}, callback_wall_ns={}, scope=controller_complete",
                        operation.location,
                        outcome,
                        operation.io.is_cancelled(),
                        snapshot.submitted,
                        snapshot.completed,
                        snapshot.inline_fallbacks,
                        snapshot.peak_jobs,
                        snapshot.peak_bytes,
                        snapshot.queue_wait_ns,
                        snapshot.conversion_wall_ns,
                        snapshot.callback_wall_ns,
                    );
                }
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        // M19: a ranged open/fetch hitting an externally
                        // deleted object degrades this file to the rows
                        // already emitted (usually none — the open fails on
                        // the first tail fetch) instead of failing the
                        // query, and reconciles the stale row. `{e:#}`
                        // carries the chain, so the not-found class is
                        // detectable even through reformatting layers.
                        let text = format!("{e:#}");
                        if error_text_is_not_found(&text) && cleanup_key.is_some() {
                            log::warn!(
                                "vix scan: object {location} is gone (deleted externally): degrading to an empty scan; removing its stale file_list row ({text})"
                            );
                            if let Some(key) = cleanup_key {
                                spawn_stale_row_cleanup(cleanup_handle.as_ref(), key);
                            }
                            // drop tx without sending: the stream ends clean
                        } else {
                            // Receiver may already be gone (e.g. limit
                            // reached); nothing to do then.
                            let message = format!("core .vix scan of {location} failed: {text}");
                            let resource_error = e.chain().any(|cause| matches!(
                                cause.downcast_ref::<DataFusionError>(),
                                Some(DataFusionError::ResourcesExhausted(_))
                            ));
                            let error = if resource_error {
                                DataFusionError::ResourcesExhausted(message)
                            } else {
                                DataFusionError::Execution(message)
                            };
                            let _ = tx.blocking_send(Err(error));
                        }
                    }
                    Err(panic) => {
                        let msg = panic_message(&panic);
                        let _ = tx.blocking_send(Err(DataFusionError::Execution(format!(
                            "core .vix scan of {location} panicked: {msg}"
                        ))));
                        // resume the panic so the runtime's panic accounting
                        // (and abort-on-panic setups) still see it
                        std::panic::resume_unwind(panic);
                    }
                }
            });
            // Watchdog on the JoinHandle: even if the panic escaped the
            // catch (or the task was aborted), the consumer sees an error
            // instead of a clean short stream.
            tokio::spawn(async move {
                if let Err(e) = handle.await
                    && e.is_panic()
                {
                    let _ = panic_tx
                        .send(Err(DataFusionError::Execution(format!(
                            "core .vix scan of {panic_location} panicked: {e}"
                        ))))
                        .await;
                }
            });

            // Cancellation follows the receiver, while started CPU/IO work
            // retains its own strong reservation until it actually exits.
            let stream = ReceiverStream::new(rx).map(move |item| {
                let _hold = (&reservation, &operation_owner, &workspace);
                item
            });
            Ok(stream.boxed())
        }
        .boxed())
    }
}

/// Best-effort text of a panic payload.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Blocking scan of one core file held fully in memory (see
/// [`scan_core_docs`]).
#[cfg(test)]
fn scan_core_file(
    data: bytes::Bytes,
    projected_schema: &SchemaRef,
    selection: Option<&RowIdBitmap>,
    timestamp_filter: Option<(i64, i64)>,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    scan_core_docs(
        VixDocs::open(data)?,
        projected_schema,
        selection,
        timestamp_filter,
        &[],
        usize::MAX,
        None,
        on_batch,
    )
}

/// Blocking scan of one opened docs blob: read the needed physical columns
/// (row selection + `_timestamp` range pushed down) and materialize the
/// requested logical columns batch by batch.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn scan_core_docs(
    docs: VixDocs,
    projected_schema: &SchemaRef,
    selection: Option<&RowIdBitmap>,
    timestamp_filter: Option<(i64, i64)>,
    column_bounds: &[ColumnBound],
    batch_size: usize,
    operation: Option<&CoreScanOperation>,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    scan_core_docs_with_decode_threads(
        docs,
        projected_schema,
        selection,
        timestamp_filter,
        column_bounds,
        batch_size,
        0,
        operation,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
fn scan_core_docs_with_decode_threads(
    docs: VixDocs,
    projected_schema: &SchemaRef,
    selection: Option<&RowIdBitmap>,
    timestamp_filter: Option<(i64, i64)>,
    column_bounds: &[ColumnBound],
    batch_size: usize,
    auto_decode_threads: usize,
    operation: Option<&CoreScanOperation>,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let plan = LogicalProjectionPlan::new(&docs, projected_schema)?;
    let operation = operation.filter(|operation| operation.reservation.lock().is_some());
    let rows = selection.map(|bits| Selection::IncludeRoaring(bits.to_roaring_treemap()));
    if selection.is_some_and(RowIdBitmap::is_empty) {
        // The index selected nothing (defensive: such files are usually
        // dropped from the file list before the scan).
        return Ok(());
    }
    // full scans may parallelize one file's chunk decode; point reads
    // (index row selections) stay single-threaded — they touch few chunks
    // and run many files concurrently already
    let decode_threads = if rows.is_none() {
        let configured = config::get_config().common.vix_scan_decode_threads;
        if configured > 0 {
            configured
        } else {
            auto_decode_threads
        }
    } else {
        0
    };
    docs.scan_docs_selection_opts(
        Some(&plan.physical_projection),
        rows,
        timestamp_filter,
        column_bounds,
        None,
        decode_threads,
        &mut |batch| {
            let batch = match operation {
                Some(operation) => operation.own_projected_batch(&plan, batch)?,
                None => plan.project(&batch)?,
            };
            emit_bounded_batch(batch, batch_size, on_batch)
        },
    )
}

/// [`scan_core_docs`] through the §6.2 k-way region merge: the same
/// logical-projection mapping, but rows stream in GLOBAL `_timestamp` DESC
/// order (a concat file's regions merged by timestamp instead of a full
/// sort above the scan). `on_region_open` is the per-opened-region memory
/// hook. Used only under a declared-sort table; a file without a proven
/// region decomposition errs (never a silent unordered stream).
#[allow(clippy::too_many_arguments)]
fn scan_core_docs_merged<R: Send + Sync + 'static>(
    docs: VixDocs,
    projected_schema: &SchemaRef,
    selection: Option<&RowIdBitmap>,
    timestamp_filter: Option<(i64, i64)>,
    column_bounds: &[ColumnBound],
    batch_size: usize,
    operation: Option<&CoreScanOperation>,
    on_region_open: &mut dyn FnMut() -> anyhow::Result<R>,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    scan_core_docs_merged_with_str_preds(
        docs,
        projected_schema,
        selection,
        timestamp_filter,
        column_bounds,
        &[],
        batch_size,
        operation,
        on_region_open,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
fn scan_core_docs_merged_with_str_preds<R: Send + Sync + 'static>(
    docs: VixDocs,
    projected_schema: &SchemaRef,
    selection: Option<&RowIdBitmap>,
    timestamp_filter: Option<(i64, i64)>,
    column_bounds: &[ColumnBound],
    str_predicates: &[vortex_index::VixV4StrPredicate],
    batch_size: usize,
    operation: Option<&CoreScanOperation>,
    on_region_open: &mut dyn FnMut() -> anyhow::Result<R>,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let plan = LogicalProjectionPlan::new(&docs, projected_schema)?;
    let rows = selection.map(|bits| Selection::IncludeRoaring(bits.to_roaring_treemap()));
    if selection.is_some_and(RowIdBitmap::is_empty) {
        return Ok(());
    }
    docs.scan_docs_ts_desc_merged_selection_owned_with_str_preds(
        Some(&plan.physical_projection),
        rows,
        timestamp_filter,
        column_bounds,
        str_predicates,
        None,
        &mut || Ok(Arc::new(on_region_open()?) as Arc<dyn Send + Sync>),
        &mut |batch| {
            let projected = plan.project(&batch)?;
            // Only newly allocated projection buffers need another charge.
            let batch = match operation.filter(|op| op.reservation.lock().is_some()) {
                Some(operation) => own_projection_batch(&batch, projected, operation)?,
                None => projected,
            };
            emit_bounded_batch(batch, batch_size, on_batch)
        },
    )
}

/// Emit a logical batch in zero-copy slices no larger than `batch_size`.
/// Empty batches retain their schema and are forwarded once.
fn emit_bounded_batch(
    batch: RecordBatch,
    batch_size: usize,
    on_batch: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    if batch.num_rows() == 0 {
        return on_batch(batch);
    }
    let batch_size = batch_size.max(1);
    for offset in (0..batch.num_rows()).step_by(batch_size) {
        on_batch(batch.slice(offset, batch_size.min(batch.num_rows() - offset)))?;
    }
    Ok(())
}

/// The v2 per-file skip hook: `Some(tier)` when the file's FOOTER metadata
/// PROVES no row can satisfy the plan's filter — zero data reads either
/// way (ranged opens have fetched only the footer at this point). Tiers,
/// cheapest first; any uncertainty keeps the file (fail-open):
///
/// 1. `"field-presence"` (§4): a NULL-REJECTING conjunct references a column that is provably
///    all-NULL here — its presence count is 0, or it is absent from the docs schema of a
///    `columns_complete` file (the all-present invariant makes absence a proof; the `json_get`
///    fallback would only synthesize NULLs). Files without the completeness marker never prune on
///    absence — their `_source` may hide values.
/// 2. `"file-stats"`: a range conjunct is provably outside the vortex footer's file-level min/max
///    (first-encode files only; numeric, exact stats).
/// 3. `"chunk-stats-empty"`: the zone table + the O2 per-column chunk stats exclude EVERY chunk
///    (the passthrough-surviving path — such files carry no vortex stats at all). This is the
///    file-level fold of the same per-chunk logic the scan applies.
pub(crate) fn file_provably_skippable(
    docs: &VixDocs,
    ts_range: Option<(i64, i64)>,
    bounds: &[ColumnBound],
    null_rejected: &[String],
) -> Option<&'static str> {
    use std::cmp::Ordering;

    // Tier 1: field presence. The `columns` list enumerates the docs
    // columns (reserved `_source`/`_original` excluded — the schema check
    // below keeps predicates on those out of this tier).
    if !null_rejected.is_empty() && docs.has_column_presence() {
        for column in null_rejected {
            match docs.column_non_null_count(column) {
                // an explicit zero presence count: every native cell is
                // NULL, and native columns are authoritative for reads
                Some(Some(0)) => return Some("field-presence"),
                Some(_) => {}
                // absent from the columns list: only a columns-complete
                // file proves the field never occurs in `_source` either
                None => {
                    if docs.columns_complete() && docs.field_by_name(column).is_none() {
                        return Some("field-presence");
                    }
                }
            }
        }
    }

    // Tier 2: vortex footer file-level stats (numeric, first-encode files).
    for bound in bounds {
        let Ok(Some((file_min, file_max))) = docs.column_stats(&bound.column) else {
            continue;
        };
        if let Some((value, inclusive)) = &bound.min {
            // need rows with column >(=) value; impossible if file_max <(=) value
            match vortex_index::cmp_num_vs_bound(file_max, value) {
                Some(Ordering::Less) => return Some("file-stats"),
                Some(Ordering::Equal) if !inclusive => return Some("file-stats"),
                _ => {}
            }
        }
        if let Some((value, inclusive)) = &bound.max {
            match vortex_index::cmp_num_vs_bound(file_min, value) {
                Some(Ordering::Greater) => return Some("file-stats"),
                Some(Ordering::Equal) if !inclusive => return Some("file-stats"),
                _ => {}
            }
        }
    }

    // Tier 3: every chunk excluded by the zone table + O2 chunk stats.
    if docs
        .pruned_scan_ranges(ts_range, bounds)
        .is_some_and(|ranges| ranges.is_empty())
    {
        return Some("chunk-stats-empty");
    }
    None
}

/// The per-file mapping from the requested logical columns to the physical
/// docs columns: which physical columns to read, and one expression per
/// logical output column (native column reference, or typed `json_get_*`
/// extraction from `_source`, cast to the logical type).
struct LogicalProjectionPlan {
    /// Physical docs columns the scan must read (scan output order).
    physical_projection: Vec<String>,
    /// Schema of the scanned physical batch (`physical_projection` order).
    scan_schema: SchemaRef,
    /// One expression per logical output column, evaluated over `scan_schema`.
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    /// The logical output schema.
    output_schema: SchemaRef,
    /// Whether an output column is computed (cast or JSON extraction), so
    /// projecting a batch allocates new values instead of referencing them.
    copies_values: bool,
}

impl LogicalProjectionPlan {
    fn new(docs: &VixDocs, projected_schema: &SchemaRef) -> anyhow::Result<Self> {
        Self::new_inner(docs, projected_schema, false)
    }

    fn new_for_v4(
        docs: &VixDocs,
        projected_schema: &SchemaRef,
        utf8_as_view: bool,
    ) -> anyhow::Result<Self> {
        Self::new_inner(docs, projected_schema, !utf8_as_view)
    }

    fn new_inner(
        docs: &VixDocs,
        projected_schema: &SchemaRef,
        v4_utf8_direct: bool,
    ) -> anyhow::Result<Self> {
        // Missing ordinary fields need _source only without a per-file
        // completeness proof. Reserved fields keep their existing semantics.
        let proven_absent = |field: &Field| {
            docs.columns_complete()
                && !matches!(
                    field.name().as_str(),
                    TIMESTAMP_COL_NAME
                        | SOURCE_COL_NAME
                        | config::ORIGINAL_DATA_COL_NAME
                        | config::ID_COL_NAME
                )
                && docs.field_by_name(field.name()).is_none()
        };
        let mut physical_projection: Vec<String> = Vec::new();
        let mut needs_source = false;
        for field in projected_schema.fields() {
            if docs.field_by_name(field.name()).is_some() {
                if !physical_projection.iter().any(|n| n == field.name()) {
                    physical_projection.push(field.name().clone());
                }
            } else if field.name() == TIMESTAMP_COL_NAME {
                anyhow::bail!("docs blob is missing the {TIMESTAMP_COL_NAME:?} column");
            } else if !proven_absent(field) {
                needs_source = true;
            }
        }
        if needs_source && !physical_projection.iter().any(|n| n == SOURCE_COL_NAME) {
            physical_projection.push(SOURCE_COL_NAME.to_string());
        }
        if physical_projection.is_empty() {
            // Zero-column and all-NULL scans still need row counts;
            // `_timestamp` is always present and cheap.
            physical_projection.push(TIMESTAMP_COL_NAME.to_string());
        }

        let scan_fields: Vec<FieldRef> = physical_projection
            .iter()
            .map(|name| {
                docs.field_by_name(name)
                    .map(|f| {
                        if v4_utf8_direct && matches!(f.data_type(), DataType::Utf8View) {
                            Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable()))
                        } else {
                            Arc::new(f)
                        }
                    })
                    .ok_or_else(|| anyhow::anyhow!("docs blob is missing the {name:?} column"))
            })
            .collect::<anyhow::Result<_>>()?;
        let scan_schema = Arc::new(Schema::new(scan_fields));

        let config_options = Arc::new(ConfigOptions::default());
        let exprs = projected_schema
            .fields()
            .iter()
            .map(|field| {
                if proven_absent(field) {
                    Ok(
                        Arc::new(Literal::new(ScalarValue::try_from(field.data_type())?))
                            as Arc<dyn PhysicalExpr>,
                    )
                } else {
                    logical_column_expr(field, &scan_schema, &config_options)
                }
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let copies_values = exprs
            .iter()
            .any(|expr| !expr.is::<Column>() && !expr.is::<Literal>());

        Ok(Self {
            physical_projection,
            scan_schema,
            exprs,
            output_schema: Arc::clone(projected_schema),
            copies_values,
        })
    }

    /// Evaluate the logical columns over one scanned physical batch.
    fn project(&self, batch: &RecordBatch) -> anyhow::Result<RecordBatch> {
        let num_rows = batch.num_rows();
        // The scanned batch carries the physical columns in projection
        // order; re-key it against the cached scan schema (types identical).
        debug_assert_eq!(batch.num_columns(), self.scan_schema.fields().len());
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.scan_schema),
            batch.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )?;
        let mut arrays = Vec::with_capacity(self.exprs.len());
        for expr in &self.exprs {
            arrays.push(expr.evaluate(&batch)?.into_array(num_rows)?);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )?)
    }
}

/// Expression producing one logical column from the scanned physical batch.
fn logical_column_expr(
    field: &Field,
    scan_schema: &SchemaRef,
    config_options: &Arc<ConfigOptions>,
) -> anyhow::Result<Arc<dyn PhysicalExpr>> {
    // Native docs column: reference it, cast when the stored type differs.
    if let Ok(index) = scan_schema.index_of(field.name()) {
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
        return Ok(cast_to(
            column,
            scan_schema.field(index).data_type(),
            field.data_type(),
        ));
    }

    // Extracted column: json_get_{str|int|float|bool}(_source, 'name'),
    // cast to the registry type.
    let source_index = scan_schema
        .index_of(SOURCE_COL_NAME)
        .map_err(|_| anyhow::anyhow!("internal: _source not in the physical scan projection"))?;
    let (udf, native_type, safe_cast) = json_extraction_udf(field.data_type());
    let args: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(Column::new(SOURCE_COL_NAME, source_index)),
        Arc::new(Literal::new(ScalarValue::Utf8(Some(field.name().clone())))),
    ];
    let extraction: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
        udf,
        args,
        scan_schema,
        Arc::clone(config_options),
    )?);
    Ok(if safe_cast {
        cast_to_safe(extraction, &native_type, field.data_type())
    } else {
        cast_to(extraction, &native_type, field.data_type())
    })
}

/// The `json_get_*` UDF whose native return type is closest to the logical
/// type, plus that native type (for deciding whether a cast is needed) and
/// whether the cast must be SAFE (invalid values become NULL, matching the
/// json_get_* mismatch semantics, instead of erroring the scan).
fn json_extraction_udf(logical_type: &DataType) -> (Arc<ScalarUDF>, DataType, bool) {
    use datafusion_functions_json::udfs;
    match logical_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => (udfs::json_get_int_udf(), DataType::Int64, false),
        // UInt64 exceeds json_get_int's i64: values above i64::MAX would
        // extract as NULL while column-store files serve them natively.
        // Extract the raw text and safe-cast for the exact full u64 range
        // (non-numeric text becomes NULL, like a json_get_int mismatch).
        DataType::UInt64 => (udfs::json_as_text_udf(), DataType::Utf8, true),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            (udfs::json_get_float_udf(), DataType::Float64, false)
        }
        DataType::Boolean => (udfs::json_get_bool_udf(), DataType::Boolean, false),
        // Strings and everything else: extract as text and cast.
        _ => (udfs::json_get_str_udf(), DataType::Utf8, false),
    }
}

fn cast_to(expr: Arc<dyn PhysicalExpr>, from: &DataType, to: &DataType) -> Arc<dyn PhysicalExpr> {
    if from == to {
        expr
    } else {
        Arc::new(CastExpr::new(expr, to.clone(), None))
    }
}

/// Like [`cast_to`] but with a SAFE cast: values that do not fit the target
/// type become NULL instead of erroring the whole scan.
fn cast_to_safe(
    expr: Arc<dyn PhysicalExpr>,
    from: &DataType,
    to: &DataType,
) -> Arc<dyn PhysicalExpr> {
    if from == to {
        expr
    } else {
        Arc::new(CastExpr::new(
            expr,
            to.clone(),
            Some(arrow::compute::CastOptions {
                safe: true,
                format_options: Default::default(),
            }),
        ))
    }
}

/// Derive one column-store field's values from a batch of `_source` JSON
/// strings, producing EXACTLY what a query-time scan would extract for a file
/// that lacks the native docs column.
///
/// Compaction ([`crate`] is not the merge crate — this is called from
/// `openobserve-core`'s `core_writer`) uses this when it merges a file written
/// before the field joined `column_store_fields` (so it has no docs column,
/// only the value inside `_source`) with column-bearing files. The merged
/// file materializes the field as ONE native docs column, and a scan of a
/// merged file reads that column directly (the extraction branch below only
/// fires when the column is absent). The column is therefore authoritative at
/// query time, so it MUST hold, for every pre-column row, what `_source`
/// extraction would have produced pre-merge — otherwise `GROUP BY`/`TopN`/
/// aggregations over the merged file silently undercount those rows while
/// equality (postings) and `IS NOT NULL` (key terms) stay correct.
///
/// Parity with the scan is **by construction**: it builds the same
/// [`ScalarFunctionExpr`] over the same [`json_extraction_udf`] selection and
/// applies the same [`cast_to`]/[`cast_to_safe`] as [`logical_column_expr`]'s
/// extraction branch. `target_type` is the type the merged docs column is
/// stored under, which is the stream-schema type — the same type the scan
/// resolves the field to — so the UDF selection matches the scan's. `_source`
/// is a single-level JSON object keyed by the exact dotted field name
/// (nulls/absent omitted), so extraction is a top-level key lookup with no
/// nested traversal.
pub fn derive_cs_column_from_source(
    source: &StringArray,
    field: &str,
    target_type: &DataType,
) -> Result<ArrayRef> {
    let rows = source.len();
    if rows == 0 {
        return Ok(new_null_array(target_type, 0));
    }
    // A one-column batch keyed by `_source`, exactly the shape the scan's
    // extraction branch evaluates against.
    let schema = Arc::new(Schema::new(vec![Field::new(
        SOURCE_COL_NAME,
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(source.clone()) as ArrayRef],
    )?;

    let (udf, native_type, safe_cast) = json_extraction_udf(target_type);
    let args: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(Column::new(SOURCE_COL_NAME, 0)),
        Arc::new(Literal::new(ScalarValue::Utf8(Some(field.to_string())))),
    ];
    let extraction: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
        udf,
        args,
        &schema,
        Arc::new(ConfigOptions::default()),
    )?);
    let expr = if safe_cast {
        cast_to_safe(extraction, &native_type, target_type)
    } else {
        cast_to(extraction, &native_type, target_type)
    };
    expr.evaluate(&batch)?.into_array(rows)
}

#[cfg(test)]
mod tests {
    #[test]
    fn admitted_output_owner_survives_slices_and_duplicate_columns() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Charge(Arc<AtomicUsize>);
        impl Drop for Charge {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let released = Arc::new(AtomicUsize::new(0));
        let charge: Arc<dyn Send + Sync> = Arc::new(Charge(Arc::clone(&released)));
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("retained parent"),
            None,
            Some("last"),
        ]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("second", DataType::Utf8, true),
            Field::new("first", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![values.clone(), values]).unwrap();
        let owned = own_output_batch(batch, charge).unwrap();
        assert_eq!(owned.num_columns(), 2);
        assert_eq!(
            owned
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(2),
            "last"
        );
        assert_eq!(
            owned
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "retained parent"
        );
        let null_slice = owned.slice(1, 1);
        let retained_column = null_slice.column(1).clone();
        drop(owned);
        drop(null_slice);
        assert!(retained_column.is_null(0));
        assert_eq!(released.load(Ordering::SeqCst), 0);
        drop(retained_column);
        assert_eq!(released.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn callback_unwind_releases_unpublished_output_owner() {
        let owner = Arc::new(());
        let weak = Arc::downgrade(&owner);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let batch = RecordBatch::try_from_iter([(
                "value",
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            )])
            .unwrap();
            let _owned = own_output_batch(batch, owner).unwrap();
            panic!("consumer panic");
        }));
        assert!(result.is_err());
        assert!(weak.upgrade().is_none());
    }
    use arrow::array::StringArray;
    use config::utils::vix::docs_blob_from_vix_bytes;
    use datafusion::{
        datasource::{
            listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
            object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
        },
        execution::{runtime_env::RuntimeEnvBuilder, session_state::SessionStateBuilder},
        physical_plan::{collect, displayable},
        prelude::{SessionConfig, SessionContext},
    };
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use vortex_index::{VixWriter, VixWriterOptions};

    use super::*;

    #[test]
    fn narrow_full_scans_use_ranged_reads_below_size_threshold() {
        let narrow = Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("service_release.version", DataType::Utf8, true),
        ]);
        let wide = Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
        ]);
        let threshold = 256 * 1024 * 1024;

        assert!(should_use_ranged_scan(
            &narrow,
            false,
            48 * 1024 * 1024,
            threshold
        ));
        assert!(!should_use_ranged_scan(
            &wide,
            false,
            48 * 1024 * 1024,
            threshold
        ));
        assert!(should_use_ranged_scan(
            &wide,
            true,
            48 * 1024 * 1024,
            threshold
        ));
        assert!(should_use_ranged_scan(&wide, false, threshold, threshold));
    }

    /// 4 docs, schema `_timestamp` + `level` (term) + `code` (cs, i64);
    /// `http.status` exists only inside `_source`.
    pub(super) fn build_core_file() -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("code", DataType::Int64, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec![],
            row_group_size: 2,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1000, 1001, 1002, 1003])),
                Arc::new(StringArray::from(vec![
                    Some("info"),
                    Some("error"),
                    Some("error"),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(200),
                    Some(500),
                    None,
                    Some(301),
                ])),
            ],
        )
        .unwrap();
        let sources = StringArray::from(vec![
            r#"{"_timestamp":1000,"level":"info","code":200,"http.status":"200"}"#,
            r#"{"_timestamp":1001,"level":"error","code":500,"http.status":"500"}"#,
            r#"{"_timestamp":1002,"level":"error","http.status":"500"}"#,
            r#"{"_timestamp":1003,"code":301}"#,
        ]);
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    /// One core file with 10 rows ordered `_timestamp` DESC
    /// (`newest..=newest-9`), all tagged with the same `level` value.
    fn build_desc_core_file(newest: i64, level: &str) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            row_group_size: 4,
            ..Default::default()
        };
        let timestamps: Vec<i64> = (0..10).map(|i| newest - i).collect();
        let sources: Vec<String> = timestamps
            .iter()
            .map(|ts| format!(r#"{{"_timestamp":{ts},"level":"{level}"}}"#))
            .collect();
        let mut writer = VixWriter::new(&schema, opts, false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(timestamps)),
                Arc::new(StringArray::from(vec![Some(level); 10])),
            ],
        )
        .unwrap();
        let sources = StringArray::from_iter_values(sources.iter().map(String::as_str));
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    fn build_single_row_core_file(ts: i64) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Int64,
            false,
        )]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![ts]))],
        )
        .unwrap();
        let sources = StringArray::from(vec![format!(r#"{{"_timestamp":{ts}}}"#)]);
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    pub(super) fn logical_schema() -> SchemaRef {
        // registry view: includes a field that is only in _source, with a
        // non-string registry type for one of them
        Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("code", DataType::Int64, true),
            Field::new("http.status", DataType::Utf8, true),
        ]))
    }

    fn scan_all(
        data: bytes::Bytes,
        projected: SchemaRef,
        selection: Option<&RowIdBitmap>,
        ts: Option<(i64, i64)>,
    ) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        scan_core_file(data, &projected, selection, ts, &mut |batch| {
            out.push(batch);
            Ok(())
        })
        .unwrap();
        out
    }
    fn timestamp_values(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                let values = batch
                    .column_by_name(TIMESTAMP_COL_NAME)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone();
                (0..values.len())
                    .map(move |index| values.value(index))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[test]
    fn roaring_selection_sparse_and_dense_are_exact() {
        let data = build_desc_core_file(100, "x");
        let projected: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        for (ids, expected) in [
            (vec![0u32, 9], vec![100i64, 91]),
            ((0..9u32).collect(), (92..=100i64).rev().collect()),
        ] {
            let selection = RowIdBitmap::from_row_ids(10, ids);
            let batches = scan_all(data.clone(), Arc::clone(&projected), Some(&selection), None);
            assert_eq!(timestamp_values(&batches), expected);
        }
    }

    #[test]
    fn logical_batches_respect_size_order_schema_and_empty_batches() {
        let projected: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let mut ordinary = Vec::new();
        scan_core_docs(
            VixDocs::open(build_desc_core_file(100, "x")).unwrap(),
            &projected,
            None,
            None,
            &[],
            3,
            None,
            &mut |batch| {
                ordinary.push(batch);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            ordinary.iter().map(RecordBatch::num_rows).sum::<usize>(),
            10
        );
        assert!(ordinary.iter().all(|batch| batch.num_rows() <= 3));
        assert!(ordinary.iter().all(|batch| batch.schema() == projected));
        assert_eq!(
            timestamp_values(&ordinary),
            (91..=100).rev().collect::<Vec<_>>()
        );

        let mut merged = Vec::new();
        scan_core_docs_merged(
            VixDocs::open(build_concat_core_file(&[(300, 5), (320, 5)], "x")).unwrap(),
            &projected,
            None,
            None,
            &[],
            2,
            None,
            &mut || Ok(()),
            &mut |batch| {
                merged.push(batch);
                Ok(())
            },
        )
        .unwrap();
        assert!(merged.iter().all(|batch| batch.num_rows() <= 2));
        assert!(merged.iter().all(|batch| batch.schema() == projected));
        assert_eq!(
            timestamp_values(&merged),
            vec![320, 319, 318, 317, 316, 300, 299, 298, 297, 296]
        );

        let selected = RowIdBitmap::from_row_ids(10, [1u32, 6, 8]);
        let mut selected_merged = Vec::new();
        scan_core_docs_merged(
            VixDocs::open(build_concat_core_file(&[(300, 5), (320, 5)], "x")).unwrap(),
            &projected,
            Some(&selected),
            None,
            &[],
            2,
            None,
            &mut || Ok(()),
            &mut |batch| {
                selected_merged.push(batch);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(timestamp_values(&selected_merged), vec![319, 317, 299]);
        assert!(selected_merged.iter().all(|batch| batch.num_rows() <= 2));

        let many_regions: Vec<(i64, usize)> =
            (0..32).map(|region| (100 + region * 10, 1)).collect();
        let sparse = RowIdBitmap::from_row_ids(32, [0u32, 15, 31]);
        let mut sparse_merged = Vec::new();
        scan_core_docs_merged(
            VixDocs::open(build_concat_core_file(&many_regions, "x")).unwrap(),
            &projected,
            Some(&sparse),
            None,
            &[],
            2,
            None,
            &mut || Ok(()),
            &mut |batch| {
                sparse_merged.push(batch);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(timestamp_values(&sparse_merged), vec![410, 250, 100]);

        let source = RecordBatch::try_new(
            Arc::clone(&projected),
            vec![Arc::new(Int64Array::from(vec![7, 6, 5, 4, 3, 2, 1]))],
        )
        .unwrap();
        let mut slices = Vec::new();
        emit_bounded_batch(source, 3, &mut |batch| {
            slices.push(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            slices.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
        assert_eq!(timestamp_values(&slices), vec![7, 6, 5, 4, 3, 2, 1]);

        let empty = RecordBatch::new_empty(Arc::clone(&projected));
        let mut emitted = Vec::new();
        emit_bounded_batch(empty, 2, &mut |batch| {
            emitted.push(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].num_rows(), 0);
        assert_eq!(emitted[0].schema(), projected);
    }
    #[test]
    fn merged_callback_error_does_not_deadlock_region_producers() {
        let data = build_concat_core_file(&[(300, 12), (400, 12), (500, 12)], "x");
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let projected: SchemaRef = Arc::new(Schema::new(vec![Field::new(
                TIMESTAMP_COL_NAME,
                DataType::Int64,
                false,
            )]));
            let result = scan_core_docs_merged(
                VixDocs::open(data).unwrap(),
                &projected,
                None,
                None,
                &[],
                1,
                None,
                &mut || Ok(()),
                &mut |_| anyhow::bail!("intentional downstream stop"),
            )
            .map_err(|error| format!("{error:#}"));
            let _ = done_tx.send(result);
        });
        let result = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("merged scan deadlocked after downstream callback error");
        assert!(
            result
                .expect_err("callback error must propagate")
                .contains("intentional downstream stop")
        );
    }

    fn column_strings(batches: &[RecordBatch], name: &str) -> Vec<Option<String>> {
        batches
            .iter()
            .flat_map(|batch| {
                let col = batch.column_by_name(name).unwrap();
                let col = arrow::compute::cast(col, &DataType::Utf8).unwrap();
                let col = col.as_any().downcast_ref::<StringArray>().unwrap().clone();
                (0..col.len())
                    .map(|i| (!col.is_null(i)).then(|| col.value(i).to_string()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[test]
    fn scan_mixes_physical_and_extracted_columns() {
        let batches = scan_all(build_core_file(), logical_schema(), None, None);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4);
        // physical passthrough
        assert_eq!(
            column_strings(&batches, "level"),
            vec![
                Some("info".into()),
                Some("error".into()),
                Some("error".into()),
                None
            ]
        );
        // extracted from _source with correct dotted-name literal
        assert_eq!(
            column_strings(&batches, "http.status"),
            vec![
                Some("200".into()),
                Some("500".into()),
                Some("500".into()),
                None
            ]
        );
        // native i64 column with a null
        assert_eq!(
            column_strings(&batches, "code"),
            vec![
                Some("200".into()),
                Some("500".into()),
                None,
                Some("301".into())
            ]
        );
    }

    #[test]
    fn scan_applies_row_selection_and_ts_filter() {
        // rows 1 and 2 match level=error; select them via the bitmap
        let bits = RowIdBitmap::from_row_ids(4, [1u32, 2]);
        let batches = scan_all(build_core_file(), logical_schema(), Some(&bits), None);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        assert_eq!(
            column_strings(&batches, "http.status"),
            vec![Some("500".into()), Some("500".into())]
        );

        // ts range [1001, 1003) cuts the selection down further
        let batches = scan_all(
            build_core_file(),
            logical_schema(),
            Some(&bits),
            Some((1002, 1003)),
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(
            column_strings(&batches, "level"),
            vec![Some("error".into())]
        );
    }

    #[test]
    fn scan_without_columns_reports_row_counts() {
        let projected = Arc::new(Schema::empty());
        let batches = scan_all(build_core_file(), projected, None, None);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
        for batch in &batches {
            assert_eq!(batch.num_columns(), 0);
        }
    }

    #[test]
    fn scan_extracts_typed_values() {
        // registry says code is Int64 but the file predating the cs setting
        // only has it in _source -> json_get_int path
        let data = {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "_timestamp",
                DataType::Int64,
                false,
            )]));
            let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1, 2]))],
            )
            .unwrap();
            let sources = StringArray::from(vec![
                r#"{"_timestamp":1,"code":7,"ok":true,"ratio":0.5}"#,
                r#"{"_timestamp":2}"#,
            ]);
            writer
                .push_batch_with_source(&batch, &sources, None)
                .unwrap();
            bytes::Bytes::from(writer.finish().unwrap().0)
        };
        let projected = Arc::new(Schema::new(vec![
            Field::new("code", DataType::Int64, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("ratio", DataType::Float64, true),
        ]));
        let batches = scan_all(data, projected, None, None);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        let code = batches[0].column_by_name("code").unwrap();
        let code = code.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(code.value(0), 7);
        assert!(code.is_null(1));
    }

    /// Row-store-driven `SELECT *` regression (the live truncation bug): the
    /// registry knows only a SUBSET of the fields the file's records carry —
    /// the star projection reads `_timestamp` + cs columns + `_source` and
    /// the exploded hits still return EVERY field of each record, because
    /// hits are materialized from the record itself, never from the
    /// registry. Also pins the parity contract: hit fields ≡ record
    /// `_source` keys ∪ physical columns.
    #[test]
    fn star_scan_returns_full_records_from_subset_registry() {
        use crate::{
            datafusion::source_synthesis::expand_star_source_hits,
            sql::schema::generate_row_store_star_fields,
        };

        // registry SUBSET: knows `_timestamp` + `level` only — the records
        // in the file also carry `code` and `http.status`
        let mut metadata = std::collections::HashMap::new();
        metadata.insert(
            "settings".to_string(),
            r#"{"column_store_fields":["code"]}"#.to_string(),
        );
        let registry = infra::schema::SchemaCache::new(
            Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("level", DataType::Utf8, true),
            ])
            .with_metadata(metadata),
        );
        // the query references `level` (WHERE) — nothing else
        let columns = hashbrown::HashSet::from(["level".to_string()]);
        let star_fields = generate_row_store_star_fields(&registry, Some(&columns), false, false);
        let names: Vec<&str> = star_fields.iter().map(|f| f.name().as_str()).collect();
        // registry-independent shape: ts + referenced + _source ("code" is
        // configured as cs but absent from this registry version — skipped)
        assert_eq!(names, vec!["_timestamp", "level", SOURCE_COL_NAME]);

        let projected = Arc::new(Schema::new(star_fields));
        let batches = scan_all(build_core_file(), projected, None, None);
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        let mut rows = config::utils::arrow::record_batches_to_json_rows(&refs).unwrap();
        expand_star_source_hits(&mut rows, true);

        // every record comes back with ITS OWN fields — including the ones
        // the registry never heard of
        let expected = [
            serde_json::json!({"_timestamp":1000,"level":"info","code":200,"http.status":"200"}),
            serde_json::json!({"_timestamp":1001,"level":"error","code":500,"http.status":"500"}),
            serde_json::json!({"_timestamp":1002,"level":"error","http.status":"500"}),
            serde_json::json!({"_timestamp":1003,"code":301}),
        ];
        assert_eq!(rows.len(), expected.len());
        for (row, expected) in rows.iter().zip(expected.iter()) {
            assert_eq!(&serde_json::Value::Object(row.clone()), expected);
        }
    }

    /// Column-store precedence: when a docs cs column and the row's
    /// `_source` text disagree (the documented cs type-drift case), the star
    /// hit carries the PHYSICAL column value — the cs column is
    /// authoritative for reads (DESIGN §8).
    #[test]
    fn star_hits_prefer_cs_column_over_source() {
        use crate::datafusion::source_synthesis::expand_star_source_hits;

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
        ]));
        let opts = VixWriterOptions {
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 11])),
                Arc::new(Int64Array::from(vec![Some(1), None])),
            ],
        )
        .unwrap();
        // row 0: the source text drifted from the cs cell; row 1: the cs
        // cell is null while _source still has a value (absent physical
        // values never mask the record)
        let sources = StringArray::from(vec![
            r#"{"_timestamp":10,"code":999,"msg":"a"}"#,
            r#"{"_timestamp":11,"code":7,"msg":"b"}"#,
        ]);
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        let data = bytes::Bytes::from(writer.finish().unwrap().0);

        let projected = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
            Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
        ]));
        let batches = scan_all(data, projected, None, None);
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        let mut rows = config::utils::arrow::record_batches_to_json_rows(&refs).unwrap();
        expand_star_source_hits(&mut rows, true);

        assert_eq!(
            serde_json::Value::Object(rows[0].clone()),
            serde_json::json!({"_timestamp":10,"code":1,"msg":"a"})
        );
        // physical null is omitted from the row, so the record's own value
        // shows through
        assert_eq!(
            serde_json::Value::Object(rows[1].clone()),
            serde_json::json!({"_timestamp":11,"code":7,"msg":"b"})
        );
    }

    /// The config-crate byte readers must expose the same docs blob this
    /// scan reads (they cannot depend on vortex_index, so their footer walk
    /// is independent — pin the two together here).
    #[tokio::test]
    async fn config_byte_readers_see_the_docs_blob() {
        let data = build_core_file();
        let sliced = docs_blob_from_vix_bytes(&data).unwrap();
        assert!(!sliced.is_empty());
        let schema = config::utils::parquet::read_schema_from_bytes(config::FileFormat::Vix, &data)
            .await
            .unwrap();
        assert!(schema.field_with_name("_timestamp").is_ok());
        assert!(schema.field_with_name("_source").is_ok());
        assert!(schema.field_with_name("code").is_ok());
        let (_, batches) =
            config::utils::parquet::read_recordbatch_from_bytes(config::FileFormat::Vix, data)
                .await
                .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
    }

    /// `infer_stats` must report exact `_timestamp` min/max (plus null count
    /// and row count) so the listing machinery can order file groups by time.
    #[tokio::test]
    async fn infer_stats_reports_exact_timestamp_bounds() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("f1.vix");
        store.put(&path, build_core_file().into()).await.unwrap();
        let meta = store.head(&path).await.unwrap();
        let state = SessionContext::new().state();
        let format = VixCoreFormat::new(None);

        let table_schema = logical_schema();
        let stats = format
            .infer_stats(&state, &store, Arc::clone(&table_schema), &meta)
            .await
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Exact(4));
        assert_eq!(stats.total_byte_size, Precision::Exact(meta.size as usize));
        let ts_index = table_schema.index_of(TIMESTAMP_COL_NAME).unwrap();
        for (index, column) in stats.column_statistics.iter().enumerate() {
            if index == ts_index {
                assert_eq!(
                    column.min_value,
                    Precision::Exact(ScalarValue::Int64(Some(1000)))
                );
                assert_eq!(
                    column.max_value,
                    Precision::Exact(ScalarValue::Int64(Some(1003)))
                );
                assert_eq!(column.null_count, Precision::Exact(0));
            } else {
                // every other column stays unknown
                assert_eq!(column, &ColumnStatistics::default());
            }
        }

        // a single-row file (row indices [0, 0] dedupe) gets min == max
        let path = Path::from("one.vix");
        store
            .put(&path, build_single_row_core_file(42).into())
            .await
            .unwrap();
        let meta = store.head(&path).await.unwrap();
        let stats = format
            .infer_stats(&state, &store, Arc::clone(&table_schema), &meta)
            .await
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Exact(1));
        let ts_stats = &stats.column_statistics[ts_index];
        assert_eq!(
            ts_stats.min_value,
            Precision::Exact(ScalarValue::Int64(Some(42)))
        );
        assert_eq!(
            ts_stats.max_value,
            Precision::Exact(ScalarValue::Int64(Some(42)))
        );

        // a table schema without _timestamp keeps all-unknown column stats
        let no_ts_schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("level", DataType::Utf8, true)]));
        let stats = format
            .infer_stats(&state, &store, no_ts_schema, &meta)
            .await
            .unwrap();
        assert_eq!(stats.column_statistics, vec![ColumnStatistics::default()]);
    }

    /// End-to-end: with per-file `_timestamp` statistics and the declared
    /// `_timestamp` DESC file sort order (as set up by
    /// `exec.rs::build_table_for_format`), `ORDER BY _timestamp DESC LIMIT n`
    /// plans without a SortExec — the ordered file groups are merged by a
    /// SortPreservingMergeExec — and still returns the right rows.
    #[tokio::test]
    async fn order_by_timestamp_desc_elides_the_sort() -> Result<()> {
        // three files with non-overlapping descending time ranges
        let store = Arc::new(InMemory::new());
        for (name, newest, level) in [
            ("data/f1.vix", 300, "a"),
            ("data/f2.vix", 200, "b"),
            ("data/f3.vix", 100, "c"),
        ] {
            let data = build_desc_core_file(newest, level);
            store.put(&Path::from(name), data.into()).await?;
        }

        // a session with statistics-based file-group splitting, resolving
        // test:/// urls to the in-memory store (mirroring how exec.rs
        // registers memory:///)
        let registry = DefaultObjectStoreRegistry::new();
        registry.register_store(&url::Url::parse("test:///").unwrap(), store);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(registry))
            .build()?;
        let mut session_config = SessionConfig::new()
            .with_collect_statistics(true)
            .with_target_partitions(3);
        session_config
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;
        let state = SessionStateBuilder::new()
            .with_config(session_config)
            .with_runtime_env(Arc::new(runtime_env))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);

        // the vix listing exactly as exec.rs::build_table_for_format sets it
        // up: collected statistics + declared _timestamp DESC file sort order
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(None)))
            .with_file_sort_order(vec![vec![
                datafusion::prelude::col(TIMESTAMP_COL_NAME).sort(false, false),
            ]]);
        let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
            .with_listing_options(listing_options)
            .with_schema(Arc::clone(&table_schema));
        ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;

        let df = ctx
            .sql("SELECT _timestamp, level FROM t ORDER BY _timestamp DESC LIMIT 5")
            .await?;
        let plan = df.create_physical_plan().await?;
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            !rendered.contains("SortExec"),
            "the sort must be elided, got plan:\n{rendered}"
        );
        assert!(
            rendered.contains("SortPreservingMergeExec"),
            "the ordered file groups should be merged, got plan:\n{rendered}"
        );

        // and the merged output is really the 5 newest rows, newest first
        assert!(rendered.contains("fetch=5"), "{rendered}");
        let batches = collect(plan, ctx.task_ctx()).await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let ts = batch.column_by_name(TIMESTAMP_COL_NAME).unwrap();
            let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
            let level = batch.column_by_name("level").unwrap();
            let level = level.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..batch.num_rows() {
                rows.push((ts.value(i), level.value(i).to_string()));
            }
        }
        let expected: Vec<(i64, String)> = (0..5).map(|i| (300 - i, "a".to_string())).collect();
        assert_eq!(rows, expected);
        Ok(())
    }

    // ── M19: lifecycle-expired objects on the query path ─────────────────

    /// An ObjectStore whose LISTING still advertises objects the store no
    /// longer serves — the exact desync a live file_list row + an S3
    /// lifecycle expiry produces (the `memory:///` adapter lists from
    /// file_list rows and gets from storage).
    #[derive(Debug)]
    struct LifecycleExpiredStore {
        inner: InMemory,
        missing: Vec<ObjectMeta>,
    }

    impl fmt::Display for LifecycleExpiredStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "LifecycleExpiredStore")
        }
    }

    #[async_trait]
    impl ObjectStore for LifecycleExpiredStore {
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.missing.iter().any(|m| &m.location == location) {
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "lifecycle expired",
                    )),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            let prefix_str = prefix.map(|p| p.to_string()).unwrap_or_default();
            let ghosts: Vec<object_store::Result<ObjectMeta>> = self
                .missing
                .iter()
                .filter(|m| m.location.as_ref().starts_with(&prefix_str))
                .cloned()
                .map(Ok)
                .collect();
            self.inner
                .list(prefix)
                .chain(futures::stream::iter(ghosts))
                .boxed()
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn ghost_meta(key: &str, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(key),
            last_modified: chrono::Utc::now(),
            size,
            e_tag: None,
            version: None,
        }
    }

    /// M19 end-to-end: a query over one LIVE file and two EXPIRED ones —
    /// one small (whole-object `Bytes` open) and one past the 256MB ranged
    /// threshold (`open_ranged`, the blocking-thread error arm) — must
    /// SUCCEED with exactly the live file's rows (each missing file
    /// degrades to zero rows), and the expired files' stale file_list rows
    /// must be reconciled away in the background. `collect_stat(true)`
    /// routes the missing files through the `infer_stats` hook first, so
    /// the plan-time arm is exercised by the same query.
    #[tokio::test(flavor = "multi_thread")]
    async fn m19_scan_missing_objects_degrades_and_reconciles_rows() -> Result<()> {
        // sqlite file_list tables so the background reconciliation is
        // observable end-to-end
        std::fs::create_dir_all(&config::get_config().common.data_db_dir)
            .expect("create data_db_dir for tests");
        infra::file_list::create_table()
            .await
            .expect("create file_list tables");

        let run = config::utils::time::now_micros();
        let live_key = format!("files/m19org{run}/logs/s1/2021/01/02/00/live.vix");
        let gone_small_key = format!("files/m19org{run}/logs/s1/2021/01/02/00/gone_small.vix");
        let gone_ranged_key = format!("files/m19org{run}/logs/s1/2021/01/02/00/gone_ranged.vix");

        // seed live file_list rows for the EXPIRED keys (the stale rows)
        for key in [&gone_small_key, &gone_ranged_key] {
            infra::file_list::add(
                "",
                key,
                &config::meta::stream::FileMeta {
                    min_ts: 1000,
                    max_ts: 1003,
                    records: 4,
                    original_size: 100,
                    compressed_size: 4096,
                    ..Default::default()
                },
            )
            .await
            .expect("seed stale file_list row");
            assert!(infra::file_list::contains(key).await.unwrap());
        }

        let inner = InMemory::new();
        inner
            .put(&Path::from(live_key.as_str()), build_core_file().into())
            .await?;
        let store = Arc::new(LifecycleExpiredStore {
            inner,
            missing: vec![
                ghost_meta(&gone_small_key, 4096),
                // >= ZO_VIX_FULL_SCAN_RANGED_MIN_BYTES (256MB default): the
                // opener takes the ranged arm for this one
                ghost_meta(&gone_ranged_key, 512 * 1024 * 1024),
            ],
        });

        let registry = DefaultObjectStoreRegistry::new();
        registry.register_store(&url::Url::parse("test:///").unwrap(), store);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(registry))
            .build()?;
        // canonical storage keys live DEEP under the listing prefix —
        // mirror exec.rs: nested files must not be ignored
        let mut session_config = SessionConfig::new()
            .with_collect_statistics(true)
            .with_target_partitions(2);
        session_config
            .options_mut()
            .execution
            .listing_table_ignore_subdirectory = false;
        let state = SessionStateBuilder::new()
            .with_config(session_config)
            .with_runtime_env(Arc::new(runtime_env))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);

        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(None)));
        let config = ListingTableConfig::new(ListingTableUrl::parse(format!(
            "test:///files/m19org{run}/"
        ))?)
        .with_listing_options(listing_options)
        .with_schema(Arc::clone(&table_schema));
        ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;

        // the query must SUCCEED with exactly the live file's 4 rows
        let df = ctx
            .sql("SELECT _timestamp FROM t ORDER BY _timestamp")
            .await?;
        let batches = df.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let ts = batch.column_by_name(TIMESTAMP_COL_NAME).unwrap();
            let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..batch.num_rows() {
                rows.push(ts.value(i));
            }
        }
        assert_eq!(
            rows,
            vec![1000, 1001, 1002, 1003],
            "the live file's rows and ONLY those — each expired file degrades to zero rows"
        );

        // the background reconciliation removes the stale rows (spawned
        // tasks; poll briefly)
        for key in [&gone_small_key, &gone_ranged_key] {
            let mut gone = false;
            for _ in 0..100 {
                if !infra::file_list::contains(key).await.unwrap() {
                    gone = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert!(
                gone,
                "the stale file_list row of {key} must be reconciled away"
            );
        }
        Ok(())
    }

    /// M19 plan-time arm in isolation: `infer_stats` on a vanished object
    /// returns UNKNOWN statistics instead of failing the query at plan time.
    #[tokio::test(flavor = "multi_thread")]
    async fn m19_infer_stats_missing_object_degrades_to_unknown() {
        let key = "files/m19statorg/logs/s1/2021/01/02/00/gone.vix";
        let meta = ghost_meta(key, 4096);
        let store: Arc<dyn ObjectStore> = Arc::new(LifecycleExpiredStore {
            inner: InMemory::new(),
            missing: vec![meta.clone()],
        });
        let state = SessionContext::new().state();
        let format = VixCoreFormat::new(None);
        let table_schema = logical_schema();
        let stats = format
            .infer_stats(&state, &store, Arc::clone(&table_schema), &meta)
            .await
            .expect("a vanished object must not fail the stats probe");
        assert_eq!(stats.num_rows, Precision::Absent);
        assert!(
            stats
                .column_statistics
                .iter()
                .all(|c| c.min_value == Precision::Absent && c.max_value == Precision::Absent),
            "all column statistics stay unknown"
        );
    }

    /// M19: only canonical 9-segment `files/...*.vix` storage keys are
    /// eligible for stale-row cleanup (and the error swallow that comes
    /// with it) — WAL-shaped paths and other extensions keep erroring
    /// loudly.
    #[test]
    fn m19_stale_row_cleanup_key_gates_on_storage_shape() {
        // the memory:/// adapter's real location shape (trace + account)
        assert_eq!(
            stale_row_cleanup_key(&Path::from(
                "trace1/schema=abc/format=vix/$$/acct/::/files/org/logs/s1/2021/01/02/00/a.vix"
            ))
            .as_deref(),
            Some("files/org/logs/s1/2021/01/02/00/a.vix")
        );
        // no account
        assert_eq!(
            stale_row_cleanup_key(&Path::from(
                "trace1/schema=abc/format=vix/$$/files/org/logs/s1/2021/01/02/00/a.vix"
            ))
            .as_deref(),
            Some("files/org/logs/s1/2021/01/02/00/a.vix")
        );
        // bare canonical key (ad-hoc listing)
        assert_eq!(
            stale_row_cleanup_key(&Path::from("files/org/logs/s1/2021/01/02/00/a.vix")).as_deref(),
            Some("files/org/logs/s1/2021/01/02/00/a.vix")
        );
        // WAL-shaped path (thread_id + schema_key = 11 segments): ineligible
        assert_eq!(
            stale_row_cleanup_key(&Path::from(
                "files/org/logs/s1/0/2021/01/02/00/1234567890abcdef/a.vix"
            )),
            None
        );
        // non-.vix extensions: ineligible
        assert_eq!(
            stale_row_cleanup_key(&Path::from("files/org/logs/s1/2021/01/02/00/a.parquet")),
            None
        );
        // unrelated paths: ineligible
        assert_eq!(
            stale_row_cleanup_key(&Path::from("results/org/x.json")),
            None
        );
    }

    /// #51c-c: one CONCAT-order core file — DESC `runs` (each `(newest,
    /// len)`) stored back-to-back, stamped `row_order=concat` exactly like
    /// a concatenation-merge output. NOT globally sorted whenever a later
    /// run is newer than the previous run's tail.
    pub(super) fn build_concat_core_file(runs: &[(i64, usize)], level: &str) -> bytes::Bytes {
        build_concat_core_file_with_chunk_rows(runs, level, 0)
    }

    pub(super) fn build_concat_core_file_with_chunk_rows(
        runs: &[(i64, usize)],
        level: &str,
        chunk_rows: usize,
    ) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            row_group_size: 4,
            concat_row_order: true,
            docs_chunk_max_rows: chunk_rows,
            ..Default::default()
        };
        let timestamps: Vec<i64> = runs
            .iter()
            .flat_map(|&(newest, len)| (0..len as i64).map(move |i| newest - i))
            .collect();
        let sources: Vec<String> = timestamps
            .iter()
            .map(|ts| format!(r#"{{"_timestamp":{ts},"level":"{level}"}}"#))
            .collect();
        let mut writer = VixWriter::new(&schema, opts, false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(timestamps.clone())),
                Arc::new(StringArray::from(vec![Some(level); timestamps.len()])),
            ],
        )
        .unwrap();
        let sources = StringArray::from_iter_values(sources.iter().map(String::as_str));
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    /// #51c-c: `infer_stats` over a CONCAT-order file must report the TRUE
    /// `_timestamp` bounds. The sorted-file shortcut (first + last row)
    /// would report (316, 300) for this file — both wrong — because neither
    /// boundary row is a global extreme; the zone table carries the exact
    /// span (296, 320).
    #[tokio::test]
    async fn infer_stats_concat_file_reports_zone_bounds() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("c1.vix");
        // rows: [300..296] then [320..316] — first row 300, last row 316,
        // true span [296, 320]
        store
            .put(
                &path,
                build_concat_core_file(&[(300, 5), (320, 5)], "c").into(),
            )
            .await
            .unwrap();
        let meta = store.head(&path).await.unwrap();
        let state = SessionContext::new().state();
        let format = VixCoreFormat::new(None);

        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let stats = format
            .infer_stats(&state, &store, Arc::clone(&table_schema), &meta)
            .await
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Exact(10));
        let ts_stats = &stats.column_statistics[table_schema.index_of(TIMESTAMP_COL_NAME).unwrap()];
        assert_eq!(
            ts_stats.min_value,
            Precision::Exact(ScalarValue::Int64(Some(296))),
            "concat min must come from the zone table, not the last row"
        );
        assert_eq!(
            ts_stats.max_value,
            Precision::Exact(ScalarValue::Int64(Some(320))),
            "concat max must come from the zone table, not the first row"
        );
        assert_eq!(ts_stats.null_count, Precision::Exact(0));
    }

    /// #51c-c: the `[min, max)` `_timestamp` filter pushed into a
    /// CONCAT-order file's scan returns exactly the per-row truth — the
    /// pushdown re-evaluates per row (chunk pruning is stats-based and
    /// fail-open), so an unsorted file loses nothing.
    #[test]
    fn concat_file_ts_filter_scan_equivalence() {
        let data = build_concat_core_file(&[(300, 5), (320, 5)], "c");
        let projected: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let stored: Vec<i64> = vec![300, 299, 298, 297, 296, 320, 319, 318, 317, 316];
        for (min, max) in [
            (0i64, i64::MAX),
            (297, 319), // cuts both runs
            (296, 297), // one row of run 1
            (320, 321), // one row of run 2
            (301, 316), // gap between the runs: nothing
        ] {
            let mut got: Vec<i64> = Vec::new();
            for batch in scan_all(data.clone(), Arc::clone(&projected), None, Some((min, max))) {
                let ts = batch.column_by_name(TIMESTAMP_COL_NAME).unwrap();
                let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
                got.extend(ts.iter().flatten());
            }
            let expected: Vec<i64> = stored
                .iter()
                .copied()
                .filter(|&t| t >= min && t < max)
                .collect();
            assert_eq!(
                got, expected,
                "ts filter [{min}, {max}) over the concat file"
            );
        }
    }

    /// Register the two-file table (one CONCAT-order file + one sorted
    /// file) the way `exec.rs::build_table_for_format` does. `declare_sort`
    /// adds the per-file `_timestamp DESC` declaration; `ordered_source`
    /// makes the source ordered-aware (M4: concat files k-way merge their
    /// regions) — `declare_sort && ordered_source` is the M4 declared
    /// table, `declare_sort && !ordered_source` is the pinned hazard.
    async fn concat_order_by_ctx(
        declare_sort: bool,
        ordered_source: bool,
    ) -> Result<SessionContext> {
        let store = Arc::new(InMemory::new());
        // concat file: rows [300..296, 320..316] — the newest rows of the
        // TABLE live mid-file; a trusted per-file DESC order returns 300
        // before 320
        store
            .put(
                &Path::from("data/c1.vix"),
                build_concat_core_file(&[(300, 5), (320, 5)], "c").into(),
            )
            .await?;
        // plus one honestly sorted file, strictly older
        store
            .put(
                &Path::from("data/f2.vix"),
                build_desc_core_file(200, "b").into(),
            )
            .await?;

        let registry = DefaultObjectStoreRegistry::new();
        registry.register_store(&url::Url::parse("test:///").unwrap(), store);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(registry))
            .build()?;
        let mut session_config = SessionConfig::new()
            .with_collect_statistics(true)
            .with_target_partitions(2);
        session_config
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;
        let state = SessionStateBuilder::new()
            .with_config(session_config)
            .with_runtime_env(Arc::new(runtime_env))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);

        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let mut listing_options = ListingOptions::new(Arc::new(
            VixCoreFormat::new(None).with_ordered_output(ordered_source),
        ));
        if declare_sort {
            listing_options = listing_options.with_file_sort_order(vec![vec![
                datafusion::prelude::col(TIMESTAMP_COL_NAME).sort(false, false),
            ]]);
        }
        let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
            .with_listing_options(listing_options)
            .with_schema(table_schema);
        ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
        Ok(ctx)
    }

    async fn concat_order_by_top7(ctx: &SessionContext) -> Result<(String, Vec<i64>)> {
        let df = ctx
            .sql("SELECT _timestamp FROM t ORDER BY _timestamp DESC LIMIT 7")
            .await?;
        let plan = df.create_physical_plan().await?;
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        let batches = collect(plan, ctx.task_ctx()).await?;
        let mut got = Vec::new();
        for batch in &batches {
            let ts = batch.column_by_name(TIMESTAMP_COL_NAME).unwrap();
            let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
            got.extend((0..batch.num_rows()).map(|i| ts.value(i)));
        }
        Ok((rendered, got))
    }

    /// #51c-c wrong-results regression (non-negotiable): `ORDER BY
    /// _timestamp DESC LIMIT k` over a table containing a CONCAT-order file
    /// must equal the full-sort truth WHEN the per-file sort declaration is
    /// dropped — the exec.rs routing for OPAQUE concat files. The plan pays
    /// a real SortExec; that is the documented trade.
    #[tokio::test]
    async fn order_by_desc_over_concat_file_without_declaration_is_correct() -> Result<()> {
        let ctx = concat_order_by_ctx(false, false).await?;
        let (rendered, got) = concat_order_by_top7(&ctx).await?;
        assert!(
            rendered.contains("SortExec"),
            "without the declaration a real sort must run, got plan:\n{rendered}"
        );
        // global truth: the concat file's SECOND run holds the newest rows
        let expected: Vec<i64> = vec![320, 319, 318, 317, 316, 300, 299];
        assert_eq!(
            got, expected,
            "full-sort baseline must hold over the concat file;\nplan:\n{rendered}"
        );
        Ok(())
    }

    /// #51c-c hazard probe (the WHY of the two-table split): the SAME table
    /// WITH the `_timestamp DESC` per-file declaration but WITHOUT an
    /// ordered-aware source — a declared table wrongly fed a concat file
    /// whose scan streams stored order — elides the sort (no SortExec:
    /// DataFusion trusts the declared within-file order) and returns WRONG
    /// top-k rows. This is why exec.rs routes ONLY provably-mergeable files
    /// into the declared table and sets `with_ordered_output` there. If a
    /// DataFusion upgrade ever makes `got` equal the truth here, revisit.
    #[tokio::test]
    async fn order_by_desc_over_concat_file_with_declaration_is_the_hazard() -> Result<()> {
        let ctx = concat_order_by_ctx(true, false).await?;
        let (rendered, got) = concat_order_by_top7(&ctx).await?;
        assert!(
            !rendered.contains("SortExec"),
            "the declaration elides the sort — that elision is the hazard, got plan:\n{rendered}"
        );
        let truth: Vec<i64> = vec![320, 319, 318, 317, 316, 300, 299];
        assert_ne!(
            got, truth,
            "declared order over a concat file returned the right rows by luck — if this is a \
             DataFusion behavior change, revisit the #51c-c declaration drop;\nplan:\n{rendered}"
        );
        Ok(())
    }

    /// §6.2 M4: the declared table WITH the ordered-aware source — exactly
    /// what exec.rs builds for ts_desc + region-mergeable files — elides
    /// the sort AND returns the exact top-k: the concat file's scan k-way
    /// merges its regions, so its declared per-file order is genuinely
    /// upheld. The piecewise-order read this milestone exists for.
    #[tokio::test]
    async fn order_by_desc_over_concat_file_with_ordered_source_is_correct() -> Result<()> {
        let ctx = concat_order_by_ctx(true, true).await?;
        let (rendered, got) = concat_order_by_top7(&ctx).await?;
        assert!(
            !rendered.contains("SortExec"),
            "the declared+merged path must elide the sort, got plan:\n{rendered}"
        );
        let truth: Vec<i64> = vec![320, 319, 318, 317, 316, 300, 299];
        assert_eq!(
            got, truth,
            "region-merged ordered scan must equal the full-sort truth;\nplan:\n{rendered}"
        );
        Ok(())
    }
}

/// Adversarial-review proving tests (DataFusion scan integration / SQL
/// surface of the `.vix` core architecture). Each test pins down a behavior
/// discussed in the review; tests asserting a WRONG behavior carry a
/// `FINDING:` comment and assert the current (buggy) output so the suite
/// stays green while the bug is open.
#[cfg(test)]
mod review_tests {
    use arrow::array::{BooleanArray, Float64Array, StringArray};
    use datafusion::{
        datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
        execution::{
            memory_pool::GreedyMemoryPool, runtime_env::RuntimeEnvBuilder,
            session_state::SessionStateBuilder,
        },
        physical_plan::{collect as collect_plan, displayable},
        prelude::{SessionConfig, SessionContext},
    };
    use futures::TryStreamExt;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use vortex_index::{VixWriter, VixWriterOptions};

    use super::{
        tests::{build_core_file, logical_schema},
        *,
    };
    use crate::datafusion::peak_memory_pool::PeakMemoryPool;

    fn scan_all(
        data: bytes::Bytes,
        projected: SchemaRef,
        selection: Option<&RowIdBitmap>,
        ts: Option<(i64, i64)>,
    ) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        scan_core_file(data, &projected, selection, ts, &mut |batch| {
            out.push(batch);
            Ok(())
        })
        .unwrap();
        out
    }

    /// Build a core file whose `_source` carries typed edge-case values; no
    /// column-store fields, so every logical column is a `json_get_*`
    /// extraction.
    fn build_typed_source_file() -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Int64,
            false,
        )]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let sources = StringArray::from(vec![
            // row 0: negatives + type-mismatched values + a u64 > i64::MAX
            r#"{"_timestamp":1,"neg_int":-5,"neg_float":-0.5,"neg_exp":-1.5e3,"big_u64":18446744073709551615,"int_as_str":"123","float_for_int":200.5,"num_for_str":123,"bool_as_str":"true","num_for_bool":1,"pos_int":7,"pos_float":1.5}"#,
            // row 1: everything missing
            r#"{"_timestamp":2}"#,
        ]);
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    /// PARITY GATE: the compaction-time [`derive_cs_column_from_source`] and
    /// the query-time scan extraction (`logical_column_expr` -> the same
    /// `json_get_*` UDF + cast) must produce byte-identical columns for the
    /// SAME `_source`. This is the invariant the merge fix relies on — a
    /// merged file's derived docs column must equal what a scan would have
    /// extracted from `_source` pre-merge. Covers Utf8, Int64, Float64,
    /// Boolean, UInt64, negatives, string<->number coercion, type mismatches
    /// (-> NULL), and missing keys (-> NULL).
    #[test]
    fn derive_cs_column_matches_scan_extraction() {
        let data = build_typed_source_file();
        // the exact `_source` bytes the scan reads for this file
        let docs = VixDocs::open(data.clone()).unwrap();
        let source_batches = docs
            .read_docs(Some(&[SOURCE_COL_NAME.to_string()]), None, None)
            .unwrap();
        // The docs blob may decode `_source` as any string variant; the merge
        // normalizes it to Utf8 (`as_string_array`) before deriving, so match.
        let source_raw = source_batches[0].column_by_name(SOURCE_COL_NAME).unwrap();
        let source = arrow::compute::cast(source_raw, &DataType::Utf8).unwrap();
        let source = source
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();

        let cases: &[(&str, DataType)] = &[
            ("int_as_str", DataType::Int64),     // string "123" -> 123 (coercion)
            ("neg_int", DataType::Int64),        // -5 (negative-number patch)
            ("float_for_int", DataType::Int64),  // 200.5 -> NULL
            ("pos_int", DataType::Int64),        // 7
            ("neg_float", DataType::Float64),    // -0.5
            ("neg_exp", DataType::Float64),      // -1.5e3
            ("pos_float", DataType::Float64),    // 1.5
            ("big_u64", DataType::UInt64),       // > i64::MAX via as_text + safe cast
            ("bool_as_str", DataType::Boolean),  // "true" -> true
            ("num_for_bool", DataType::Boolean), // 1 -> NULL
            ("num_for_str", DataType::Utf8),     // 123 -> NULL
            ("int_as_str", DataType::Utf8),      // "123" -> "123"
            ("missing_key", DataType::Utf8),     // absent -> NULL
            ("missing_key", DataType::Int64),    // absent -> NULL (numeric)
        ];

        for (field, target) in cases {
            let projected: SchemaRef =
                Arc::new(Schema::new(vec![Field::new(*field, target.clone(), true)]));
            let scan_batches = scan_all(data.clone(), projected, None, None);
            let scanned = scan_batches[0].column_by_name(field).unwrap();

            let derived = derive_cs_column_from_source(&source, field, target).unwrap();

            assert_eq!(
                scanned.to_data(),
                derived.to_data(),
                "field {field:?} as {target:?}: derive must equal the scan extraction"
            );
        }

        // empty input -> empty typed array (no panic on the 0-row fast path)
        let empty = StringArray::from(Vec::<Option<&str>>::new());
        let derived_empty = derive_cs_column_from_source(&empty, "x", &DataType::Int64).unwrap();
        assert_eq!(derived_empty.len(), 0);
        assert_eq!(derived_empty.data_type(), &DataType::Int64);
    }

    /// The output columns must follow the REQUESTED projection order even
    /// when it differs from the docs-blob column order (guards the
    /// re-keying of the scanned batch against `scan_schema` by position).
    #[test]
    fn review_projection_order_is_request_order_not_file_order() {
        // file column order is [_timestamp, code, _source]; request reversed
        let projected: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("code", DataType::Int64, true),
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
        ]));
        let batches = scan_all(build_core_file(), projected, None, None);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4);
        assert_eq!(batches[0].column(0), batches[0].column(2));
        let code = batches[0].column_by_name("code").unwrap();
        let code = code.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(code.value(0), 200);
        assert!(code.is_null(2));
        let ts = batches[0].column_by_name("_timestamp").unwrap();
        let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            (0..ts.len()).map(|i| ts.value(i)).collect::<Vec<_>>(),
            vec![1000, 1001, 1002, 1003]
        );
    }

    /// FIXED (was a finding in the datafusion-functions-json fork,
    /// rev 0df53d7): json_get_int/json_get_float treated `Peek::Minus` as
    /// an error, so every NEGATIVE number stored only in `_source`
    /// extracted as NULL. The local fork patch lets Minus fall through to
    /// jiter's `known_int`/`known_number`, which parse the sign. Also
    /// covers the UInt64 route: values above `i64::MAX` extract exactly
    /// via `json_as_text` + safe cast (json_get_int's i64 cannot hold
    /// them), matching what column-store files serve natively.
    #[test]
    fn review_negative_numbers_from_source_extract_as_null() {
        let projected: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("neg_int", DataType::Int64, true),
            Field::new("neg_float", DataType::Float64, true),
            Field::new("neg_exp", DataType::Float64, true),
            Field::new("big_u64", DataType::UInt64, true),
            Field::new("pos_int", DataType::Int64, true),
            Field::new("pos_float", DataType::Float64, true),
        ]));
        let batches = scan_all(build_typed_source_file(), projected, None, None);
        let batch = &batches[0];

        let neg_int = batch.column_by_name("neg_int").unwrap();
        let neg_int = neg_int.as_any().downcast_ref::<Int64Array>().unwrap();
        let neg_float = batch.column_by_name("neg_float").unwrap();
        let neg_float = neg_float.as_any().downcast_ref::<Float64Array>().unwrap();
        let neg_exp = batch.column_by_name("neg_exp").unwrap();
        let neg_exp = neg_exp.as_any().downcast_ref::<Float64Array>().unwrap();
        let big_u64 = batch.column_by_name("big_u64").unwrap();
        let big_u64 = big_u64
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .unwrap();
        let pos_int = batch.column_by_name("pos_int").unwrap();
        let pos_int = pos_int.as_any().downcast_ref::<Int64Array>().unwrap();
        let pos_float = batch.column_by_name("pos_float").unwrap();
        let pos_float = pos_float.as_any().downcast_ref::<Float64Array>().unwrap();

        // positives work
        assert_eq!(pos_int.value(0), 7);
        assert_eq!(pos_float.value(0), 1.5);

        // negatives extract as values, not NULL
        assert_eq!(neg_int.value(0), -5);
        assert_eq!(neg_float.value(0), -0.5);
        assert_eq!(neg_exp.value(0), -1500.0);

        // u64 above i64::MAX round-trips exactly through as_text + safe cast
        assert_eq!(big_u64.value(0), 18446744073709551615);

        // missing keys stay NULL
        assert!(neg_int.is_null(1));
        assert!(big_u64.is_null(1));
    }

    /// Typed extraction semantics for registry-vs-`_source` type mismatches
    /// (schema type evolution). Documents where the json_get path diverges
    /// from the parquet-era arrow-cast behavior:
    /// - string "123" for an Int64 field -> 123 (fork coercion, matches cast)
    /// - float 200.5 for an Int64 field -> NULL (arrow cast gives 200)
    /// - number 123 for a Utf8 field -> NULL (arrow cast gives "123")
    /// - "true" for a Boolean field -> true
    /// - number 1 for a Boolean field -> NULL
    /// - missing key -> NULL (matches missing-column semantics)
    #[test]
    fn review_type_mismatch_extraction_semantics() {
        let projected: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("int_as_str", DataType::Int64, true),
            Field::new("float_for_int", DataType::Int64, true),
            Field::new("num_for_str", DataType::Utf8, true),
            Field::new("bool_as_str", DataType::Boolean, true),
            Field::new("num_for_bool", DataType::Boolean, true),
            Field::new("missing_key", DataType::Utf8, true),
        ]));
        let batches = scan_all(build_typed_source_file(), projected, None, None);
        let batch = &batches[0];

        let int_as_str = batch.column_by_name("int_as_str").unwrap();
        let int_as_str = int_as_str.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int_as_str.value(0), 123, "string '123' coerces to 123");

        let float_for_int = batch.column_by_name("float_for_int").unwrap();
        let float_for_int = float_for_int.as_any().downcast_ref::<Int64Array>().unwrap();
        // DIVERGENCE: parquet-era cast(200.5 f64 -> i64) = 200; here NULL
        assert!(float_for_int.is_null(0));

        let num_for_str = batch.column_by_name("num_for_str").unwrap();
        let num_for_str = num_for_str.as_any().downcast_ref::<StringArray>().unwrap();
        // DIVERGENCE: parquet-era cast(123 -> utf8) = "123"; here NULL
        assert!(num_for_str.is_null(0));

        let bool_as_str = batch.column_by_name("bool_as_str").unwrap();
        let bool_as_str = bool_as_str.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(bool_as_str.value(0));

        let num_for_bool = batch.column_by_name("num_for_bool").unwrap();
        let num_for_bool = num_for_bool
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(num_for_bool.is_null(0));

        let missing = batch.column_by_name("missing_key").unwrap();
        assert!(missing.is_null(0));
        // row 1 has nothing: all NULL, no errors mid-batch
        assert!(int_as_str.is_null(1));
    }

    /// An all-false selection yields zero rows and zero batches (defensive
    /// path: such files are normally dropped before the scan).
    #[test]
    fn review_empty_selection_returns_no_rows() {
        let bits = RowIdBitmap::from_row_ids(4, std::iter::empty());
        let batches = scan_all(build_core_file(), logical_schema(), Some(&bits), None);
        assert!(batches.is_empty());
    }

    /// The pushed-down `_timestamp` range is start-inclusive / end-exclusive
    /// (`[start, end)`), matching `apply_combined_filter` and the index's
    /// `timestamp_range` bitmap. Rows exactly at `start` stay, rows exactly
    /// at `end` drop.
    #[test]
    fn review_ts_filter_boundaries_start_inclusive_end_exclusive() {
        // file rows at ts 1000..=1003
        let batches = scan_all(
            build_core_file(),
            logical_schema(),
            None,
            Some((1001, 1003)),
        );
        let mut ts = Vec::new();
        for batch in &batches {
            let col = batch.column_by_name("_timestamp").unwrap();
            let col = col.as_any().downcast_ref::<Int64Array>().unwrap();
            ts.extend((0..col.len()).map(|i| col.value(i)));
        }
        assert_eq!(
            ts,
            vec![1001, 1002],
            "1001 (== start) in, 1003 (== end) out"
        );
    }

    /// A truncated container must fail the open loudly (footer parse), and
    /// interior corruption of the docs blob must fail the scan loudly —
    /// never silently return partial rows.
    #[test]
    fn review_corrupt_vix_fails_loudly() {
        let data = build_core_file();

        // truncation: cut the tail (footer gone)
        let truncated = data.slice(0..data.len() / 2);
        assert!(
            VixDocs::open(truncated).is_err(),
            "truncated .vix must fail to open"
        );

        // interior corruption: flip bytes inside the docs blob region (the
        // docs blob is the first blob, well before the puffin footer)
        let mut corrupt = data.to_vec();
        let start = 64.min(corrupt.len() / 4);
        for byte in corrupt.iter_mut().skip(start).take(256) {
            *byte = !*byte;
        }
        let corrupt = bytes::Bytes::from(corrupt);
        let result = (|| -> anyhow::Result<usize> {
            let mut rows = 0;
            scan_core_file(corrupt, &logical_schema(), None, None, &mut |batch| {
                rows += batch.num_rows();
                Ok(())
            })?;
            Ok(rows)
        })();
        match result {
            Err(_) => {} // loud failure — required behavior
            Ok(rows) => {
                // If decode "succeeds", it must still never drop rows
                // silently: all 4 rows or bust. (Bit flips inside padding or
                // unused space can legitimately decode.)
                assert_eq!(
                    rows, 4,
                    "corrupt docs blob returned PARTIAL rows silently - this must be an error"
                );
            }
        }
    }

    /// The same corruption surfaced through the real `VixCoreOpener` stream:
    /// the receiver must observe an `Err`, not a clean short stream.
    #[tokio::test(flavor = "multi_thread")]
    async fn review_opener_stream_surfaces_corrupt_file_error() {
        let data = build_core_file();
        let mut corrupt = data.to_vec();
        // wipe out the puffin footer magic: open() must error
        let len = corrupt.len();
        for byte in corrupt.iter_mut().skip(len - 8) {
            *byte = 0;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("stream/corrupt.vix");
        store
            .put(&path, bytes::Bytes::from(corrupt).into())
            .await
            .unwrap();
        let meta = store.head(&path).await.unwrap();

        let opener = VixCoreOpener {
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: true,
            emit_ts_desc: false,
            batch_size: usize::MAX,
            object_store: Arc::clone(&store),
            projected_schema: logical_schema(),
            timestamp_filter: None,
            memory_pool: None,
            conversion_width: None,
            metrics: ExecutionPlanMetricsSet::new(),
            partition: 0,
        };
        let mut file = PartitionedFile::new(path.to_string(), meta.size);
        file.object_meta = meta;
        let stream = opener.open(file).unwrap().await.unwrap();
        let collected: Result<Vec<RecordBatch>> = stream.try_collect().await;
        assert!(
            collected.is_err(),
            "corrupt .vix must fail the scan stream loudly, got {:?} batches",
            collected.map(|b| b.len())
        );
        let msg = collected.err().unwrap().to_string();
        assert!(
            msg.contains("corrupt.vix"),
            "error should name the file: {msg}"
        );
    }

    /// A consumer abort (callback error, e.g. the query was cancelled and
    /// the channel receiver dropped) aborts the blocking scan instead of
    /// decoding the rest of the file.
    #[test]
    fn review_callback_error_aborts_scan() {
        let mut calls = 0;
        let result = scan_core_file(
            build_core_file(),
            &logical_schema(),
            None,
            None,
            &mut |_batch| {
                calls += 1;
                Err(anyhow::anyhow!("scan consumer dropped"))
            },
        );
        assert!(result.is_err());
        assert_eq!(calls, 1, "scan must stop after the first callback error");
    }

    /// One core file with 10 rows `_timestamp` DESC starting at `newest`,
    /// stepping by `stride` (interleaves values across files while keeping
    /// every file's time RANGE overlapping the others').
    fn build_strided_core_file(newest: i64, stride: i64) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Int64,
            false,
        )]));
        let timestamps: Vec<i64> = (0..10).map(|i| newest - i * stride).collect();
        let sources: Vec<String> = timestamps
            .iter()
            .map(|ts| format!(r#"{{"_timestamp":{ts}}}"#))
            .collect();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(timestamps))],
        )
        .unwrap();
        let sources = StringArray::from_iter_values(sources.iter().map(String::as_str));
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    /// file_sort_order hazard probe: four MUTUALLY overlapping files while
    /// target_partitions = 2, so `split_groups_by_statistics_with_target_
    /// partitions` needs 4 chains > 2 and ListingTable falls back to the
    /// original (size-balanced) grouping — while `.with_output_ordering`
    /// still declares `_timestamp DESC`. The query must STILL return the
    /// globally correct ORDER BY / LIMIT rows (via a real sort or correct
    /// merge); if this test fails, the declared ordering is a lie and silent
    /// wrong results are possible.
    #[tokio::test]
    async fn review_order_by_desc_overlapping_files_exceeding_target_partitions() -> Result<()> {
        let store = Arc::new(InMemory::new());
        // stride 4, newest 300/299/298/297: values interleave, all four
        // ranges [261..300]-ish mutually overlap -> 4 chains
        for (name, newest) in [
            ("data/f1.vix", 300),
            ("data/f2.vix", 299),
            ("data/f3.vix", 298),
            ("data/f4.vix", 297),
        ] {
            let data = build_strided_core_file(newest, 4);
            store.put(&Path::from(name), data.into()).await?;
        }

        let registry = datafusion::datasource::object_store::DefaultObjectStoreRegistry::new();
        use datafusion::datasource::object_store::ObjectStoreRegistry;
        registry.register_store(&url::Url::parse("test:///").unwrap(), store);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(registry))
            .build()?;
        let mut session_config = SessionConfig::new()
            .with_collect_statistics(true)
            .with_target_partitions(2);
        session_config
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;
        let state = SessionStateBuilder::new()
            .with_config(session_config)
            .with_runtime_env(Arc::new(runtime_env))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);

        let table_schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(None)))
            .with_file_sort_order(vec![vec![
                datafusion::prelude::col(TIMESTAMP_COL_NAME).sort(false, false),
            ]]);
        let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
            .with_listing_options(listing_options)
            .with_schema(Arc::clone(&table_schema));
        ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;

        let df = ctx
            .sql("SELECT _timestamp FROM t ORDER BY _timestamp DESC LIMIT 8")
            .await?;
        let plan = df.create_physical_plan().await?;
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        let batches = collect_plan(plan, ctx.task_ctx()).await?;
        let mut got = Vec::new();
        for batch in &batches {
            let ts = batch.column_by_name(TIMESTAMP_COL_NAME).unwrap();
            let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
            got.extend((0..batch.num_rows()).map(|i| ts.value(i)));
        }
        // global truth: 300, 299, 298, 297, 296, 295, 294, 293
        let expected: Vec<i64> = (0..8).map(|i| 300 - i).collect();
        assert_eq!(
            got, expected,
            "ORDER BY _timestamp DESC over overlapping vix files returned wrong rows;\nplan:\n{rendered}"
        );
        Ok(())
    }

    /// FIXED (was a memory-accounting finding): the vix scan now registers
    /// a reservation with the DataFusion memory pool, starting from the
    /// object bytes for a whole read. An ample pool observes a
    /// non-zero peak covering at least the object bytes, and a tiny pool
    /// pushes back with a resources error instead of letting the scan
    /// allocate invisibly.
    #[tokio::test]
    async fn review_scan_is_invisible_to_the_memory_pool() -> Result<()> {
        use datafusion::datasource::object_store::ObjectStoreRegistry;

        let data = build_core_file();
        let object_size = data.len();

        let build_ctx = |pool_bytes: usize| -> Result<(SessionContext, Arc<PeakMemoryPool>)> {
            let store = Arc::new(InMemory::new());
            futures::executor::block_on(store.put(&Path::from("data/f1.vix"), data.clone().into()))
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let registry = datafusion::datasource::object_store::DefaultObjectStoreRegistry::new();
            registry.register_store(&url::Url::parse("test:///").unwrap(), store);
            let peak_pool = Arc::new(PeakMemoryPool::new(
                Arc::new(GreedyMemoryPool::new(pool_bytes)),
                "review".to_string(),
            ));
            let runtime_env = RuntimeEnvBuilder::new()
                .with_object_store_registry(Arc::new(registry))
                .with_memory_pool(Arc::clone(&peak_pool) as _)
                .build()?;
            let state = SessionStateBuilder::new()
                .with_config(
                    SessionConfig::new()
                        .with_collect_statistics(true)
                        .with_target_partitions(1),
                )
                .with_runtime_env(Arc::new(runtime_env))
                .with_default_features()
                .build();
            let ctx = SessionContext::new_with_state(state);
            let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(None)));
            let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
                .with_listing_options(listing_options)
                .with_schema(logical_schema());
            ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
            Ok((ctx, peak_pool))
        };

        // ample pool: the scan succeeds and the pool SAW the reservation
        let (ctx, peak_pool) = build_ctx(64 * 1024 * 1024)?;
        let batches = ctx.sql("SELECT * FROM t").await?.collect().await?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4);
        assert!(
            peak_pool.peak_memory() >= object_size,
            "scan reservation must cover the object bytes: peak {} < {object_size}",
            peak_pool.peak_memory(),
        );

        // absurdly small pool: the accounted scan is pushed back with a
        // resources error instead of allocating invisibly
        let (ctx, _peak_pool) = build_ctx(16)?;
        let result = ctx.sql("SELECT * FROM t").await?.collect().await;
        let err = result.expect_err("16-byte pool must reject the scan reservation");
        let msg = err.to_string();
        assert!(
            msg.contains("Failed to allocate") || msg.contains("Resources exhausted"),
            "expected a memory-pool error, got: {msg}"
        );
        Ok(())
    }
}

/// Ranged-mode scan tests: prove the point-read path never fetches whole
/// objects and matches the in-memory scan bit for bit.
#[cfg(test)]
mod ranged_tests {
    use futures::{TryStreamExt, stream::BoxStream};
    use object_store::{
        CopyOptions, Error as ObjectStoreError, GetResult, ListResult, MultipartUpload,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        Result as ObjectStoreResult, memory::InMemory, path::Path,
    };

    use super::{
        tests::{build_core_file, logical_schema},
        *,
    };
    use crate::vix::source::StoreRangeSource;

    /// Wraps a store and rejects every read that is not a range read (or a
    /// head probe): a whole-object `get` in the ranged path fails the test.
    #[derive(Debug)]
    struct RangeOnlyStore {
        inner: InMemory,
        reads: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for RangeOnlyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RangeOnlyStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for RangeOnlyStore {
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if options.range.is_none() && !options.head {
                return Err(ObjectStoreError::Generic {
                    store: "RangeOnlyStore",
                    source: format!("whole-object get of {location} in ranged mode").into(),
                });
            }
            self.inner.get_opts(location, options).await
        }

        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A ranged source scan admits no fixed allowance up front: projected
    /// output retained downstream after the scan has finished stays charged,
    /// and the pool returns to zero once that output is dropped.
    #[tokio::test(flavor = "multi_thread")]
    async fn ranged_source_scan_charges_retained_output() {
        use arrow::array::StringArray;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use vortex_index::{VixWriter, VixWriterOptions};
        let schema = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let mut state = 7u64;
        let sources: Vec<String> = (0..512)
            .map(|_| {
                let text: String = (0..32 * 1024)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (b'a' + (state % 26) as u8) as char
                    })
                    .collect();
                format!(r#"{{"message":"{text}"}}"#)
            })
            .collect();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(1..513))])
                .unwrap();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources.clone()), None)
            .unwrap();
        let data = bytes::Bytes::from(writer.finish().unwrap().0);
        assert!(data.len() > 8 * 1024 * 1024 && data.len() < 256 * 1024 * 1024);
        let store = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        let path = Path::from(
            "trace/schema=x/format=vix/$$/account/::/files/default/logs/app/2026/11/03/00/retained.vix",
        );
        store.put(&path, data.clone().into()).await.unwrap();
        let pool = Arc::new(GreedyMemoryPool::new(256 * 1024 * 1024));
        let opener = VixCoreOpener {
            object_store: store.clone(),
            projected_schema: Arc::new(Schema::new(vec![Field::new(
                SOURCE_COL_NAME,
                DataType::Utf8,
                true,
            )])),
            timestamp_filter: None,
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: true,
            emit_ts_desc: false,
            batch_size: 64,
            memory_pool: Some(pool.clone()),
            conversion_width: None,
            metrics: ExecutionPlanMetricsSet::new(),
            partition: 0,
        };
        let file = PartitionedFile::new(path.to_string(), data.len() as u64);
        let mut stream = opener
            .open_with_block_tier(file, true)
            .unwrap()
            .await
            .unwrap();
        let mut held = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            held.push(batch);
        }
        // The stream ends only after the scan thread and its watchdog have
        // dropped every sender, so no reader or IO charge is still live.
        drop(stream);
        let rows: usize = held.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, sources.len());
        let source_bytes: usize = sources.iter().map(String::len).sum();
        assert!(
            pool.reserved() >= source_bytes,
            "retained output must stay charged: reserved {} < {source_bytes}",
            pool.reserved(),
        );
        // The cast output is settled to its own bytes: no projection allowance
        // or decoded input stays charged next to it.
        assert!(
            pool.reserved() < source_bytes + source_bytes / 8,
            "retained output is over-charged: reserved {} for {source_bytes}",
            pool.reserved(),
        );
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pool.reserved() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    /// The rows an index selected come out of the opener as from the serial
    /// scan of the file, batch for batch, with their chunks decoded several
    /// at once: every chunk passes the admission, what the opener's
    /// reservation holds for chunks in flight stays under the setting's
    /// bound, the returned batches hold their rows and not their chunks, and
    /// nothing stays reserved once they are dropped.
    #[tokio::test(flavor = "multi_thread")]
    async fn selected_rows_decode_several_chunks_at_once() {
        use arrow::array::StringArray;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use vortex_index::{VixWriter, VixWriterOptions};
        const ROWS: usize = 16 * 1024;
        let schema = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                docs_chunk_bytes: 2 * 1024 * 1024,
                ..Default::default()
            },
            false,
        );
        // About 1 KiB a row: 16 MiB of `_source` in chunks of 2 MiB.
        let mut state = 7u64;
        let sources: Vec<String> = (0..ROWS)
            .map(|row| {
                let mut text = format!(r#"{{"row":{row},"level":"info""#);
                for part in 0..13 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    text.push_str(&format!(
                        r#","field_{part}":"request completed for /api/v1/items {state:016x} upstream ok""#
                    ));
                }
                text.push('}');
                text
            })
            .collect();
        let source_bytes: usize = sources.iter().map(String::len).sum();
        assert!(source_bytes > 12 * 1024 * 1024);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(
                (1..=ROWS as i64).rev(),
            ))],
        )
        .unwrap();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources.clone()), None)
            .unwrap();
        let data = bytes::Bytes::from(writer.finish().unwrap().0);
        // Three rows out of every 700: every chunk is touched.
        let selected: Vec<u32> = (0..ROWS as u32).filter(|row| row % 700 < 3).collect();
        let selection = RowIdBitmap::from_row_ids(ROWS, selected.iter().copied());
        let projected = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
        ]));
        let mut serial = Vec::new();
        scan_core_docs(
            VixDocs::open(data.clone()).unwrap(),
            &projected,
            Some(&selection),
            None,
            &[],
            8192,
            None,
            &mut |batch| {
                serial.push(batch);
                Ok(())
            },
        )
        .unwrap();
        let chunks = serial.len();
        assert!(chunks >= 6, "{chunks} touched chunks");
        let rows: Vec<Option<String>> = serial
            .iter()
            .flat_map(|batch| {
                let source = batch.column(1);
                let source = source.as_any().downcast_ref::<StringArray>().unwrap();
                source
                    .iter()
                    .map(|value| value.map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .collect();
        let expected: Vec<Option<String>> = selected
            .iter()
            .map(|&row| Some(sources[row as usize].clone()))
            .collect();
        assert_eq!(rows, expected);

        let store = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        let path = Path::from(
            "trace/schema=x/format=vix/$$/account/::/files/default/logs/app/2026/11/03/00/selected.vix",
        );
        store.put(&path, data.clone().into()).await.unwrap();
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024 * 1024));
        let metrics = ExecutionPlanMetricsSet::new();
        let opener = VixCoreOpener {
            object_store: store.clone(),
            projected_schema: Arc::clone(&projected),
            timestamp_filter: None,
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: true,
            emit_ts_desc: false,
            batch_size: 8192,
            memory_pool: Some(pool.clone()),
            conversion_width: None,
            metrics: metrics.clone(),
            partition: 0,
        };
        let mut file = PartitionedFile::new(path.to_string(), data.len() as u64);
        file.extensions.insert(VixScanSelection {
            row_ids: Some(Arc::new(selection)),
            native_predicate: Default::default(),
        });
        let decoded_chunks = || -> u64 {
            ["pool", "scan_thread"]
                .iter()
                .map(|place| {
                    config::metrics::VIX_SELECTION_DECODE_CHUNKS_TOTAL
                        .with_label_values(&[place])
                        .get()
                })
                .sum()
        };
        let decoded_before = decoded_chunks();
        let mut stream = opener
            .open_with_block_tier(file, true)
            .unwrap()
            .await
            .unwrap();
        let mut held = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            held.push(batch);
        }
        drop(stream);
        assert_eq!(held, serial);

        let metric = |name: &str| -> usize {
            metrics
                .clone_inner()
                .iter()
                .filter_map(|metric| match metric.value() {
                    MetricValue::Custom {
                        name: custom,
                        value,
                    } if custom == name => Some(value.as_usize()),
                    _ => None,
                })
                .sum()
        };
        let at_once = config::get_config().common.vix_selection_decode_chunks;
        if at_once > 1 {
            assert_eq!(
                metric("vix_conversion_completed") + metric("vix_conversion_inline_fallbacks"),
                chunks
            );
            let peak = metric("vix_conversion_max_file_peak_bytes");
            // A chunk in flight is admitted for its frame and more.
            assert!(peak >= 2 * 1024 * 1024, "peak {peak}");
            assert!(peak <= at_once * 32 * 1024 * 1024, "peak {peak}");
            assert!(metric("vix_conversion_max_file_peak_jobs") <= at_once);
            // The process counter takes the chunks of a scan when its task ends.
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while decoded_chunks() < decoded_before + chunks as u64 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("zo_vix_selection_decode_chunks_total counts the chunks of the scan");
        } else {
            assert_eq!(metric("vix_conversion_completed"), 0);
        }
        // The batches hold the selected rows, not the 16 MiB they came from.
        let held_bytes: usize = expected.iter().flatten().map(String::len).sum();
        let reserved = pool.reserved();
        assert!(reserved >= held_bytes, "reserved {reserved} < {held_bytes}");
        assert!(reserved < 1024 * 1024, "reserved {reserved}");
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pool.reserved() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    /// A scan operation charging `pool`, with the live-owned counter it
    /// keeps next to the pool reservation.
    fn charging_operation(
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> (CoreScanOperation, Arc<AtomicUsize>) {
        let reservation = Arc::new(parking_lot::Mutex::new(Some(
            MemoryConsumer::new("settle").register(pool),
        )));
        let metrics = ExecutionPlanMetricsSet::new();
        let live_owned_bytes = Arc::new(AtomicUsize::new(0));
        let io_stats = Arc::new(FetchStats::for_source(
            metrics.clone(),
            0,
            "settle".to_string(),
        ));
        let operation = CoreScanOperation {
            io: ReadOperation::new(io_stats, None),
            reservation: Arc::clone(&reservation),
            _workspace: Arc::new(FileWorkspace {
                reservation: Arc::clone(&reservation),
                live: Arc::clone(&live_owned_bytes),
            }),
            reader_high_water: parking_lot::Mutex::new(0),
            options: parking_lot::Mutex::new(vortex_index::NativeScanOptions::default()),
            downstream_wait_ns: MetricBuilder::new(&metrics).counter("wait", 0),
            live_owned_bytes: Arc::clone(&live_owned_bytes),
            peak_owned_bytes: AtomicUsize::new(0),
            peak_reserved_bytes: MetricBuilder::new(&metrics).counter("peak", 0),
            metrics,
            partition: 0,
            location: "settle".to_string(),
        };
        (operation, live_owned_bytes)
    }

    /// A computed output column is admitted at the decoded size before it is
    /// built, then the charge settles on what the returned batch references:
    /// a large decoded column the plan does not output stops being charged.
    #[test]
    fn projected_batch_charge_settles_on_the_output() {
        use arrow::array::StringArray;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let (operation, live_owned_bytes) = charging_operation(&pool);
        let scan_schema = Arc::new(Schema::new(vec![
            Field::new("body", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let decoded = RecordBatch::try_new(
            Arc::clone(&scan_schema),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..512).map(|i| format!("{i:04}").repeat(1024)),
                )),
                Arc::new(Int64Array::from_iter_values(0..512)),
            ],
        )
        .unwrap();
        let decoded_bytes = batch_slice_memory_size(&decoded).unwrap();
        let plan = LogicalProjectionPlan {
            physical_projection: vec!["body".to_string(), "n".to_string()],
            scan_schema: Arc::clone(&scan_schema),
            exprs: vec![cast_to(
                Arc::new(Column::new("n", 1)),
                &DataType::Int64,
                &DataType::Float64,
            )],
            output_schema: Arc::new(Schema::new(vec![Field::new("n", DataType::Float64, false)])),
            copies_values: true,
        };
        let projected = operation.own_projected_batch(&plan, decoded).unwrap();
        let output_bytes = batch_slice_memory_size(&projected).unwrap();
        assert!(
            output_bytes * 64 < decoded_bytes,
            "fixture must make the decoded input dominate: {output_bytes} vs {decoded_bytes}"
        );
        assert_eq!(pool.reserved(), output_bytes);
        assert_eq!(live_owned_bytes.load(Ordering::Relaxed), output_bytes);
        drop(projected);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(live_owned_bytes.load(Ordering::Relaxed), 0);
    }

    /// Settling a charge moves only the difference through the pool in both
    /// directions; a refused growth releases the charge it consumed.
    #[test]
    fn settle_moves_only_the_difference() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let (operation, live_owned_bytes) = charging_operation(&pool);
        let held = || (pool.reserved(), live_owned_bytes.load(Ordering::Relaxed));
        let charge = operation
            .settle(operation.reserve(600).unwrap(), 100)
            .unwrap();
        assert_eq!(held(), (100, 100));
        let charge = operation.settle(charge, 900).unwrap();
        assert_eq!(held(), (900, 900));
        let error = match operation.settle(charge, 1001) {
            Err(error) => error,
            Ok(_) => panic!("growth past the pool must be refused"),
        };
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error}"
        );
        assert_eq!(held(), (0, 0));
        let charge = operation
            .settle(operation.reserve(0).unwrap(), 300)
            .unwrap();
        assert_eq!(held(), (300, 300));
        drop(charge);
        assert_eq!(held(), (0, 0));
    }
    /// A medium source scan must reuse the block path without changing rows
    /// or retaining its reservation after completion, failure, or cancellation.
    #[tokio::test(flavor = "multi_thread")]
    async fn medium_source_full_scan_uses_blocks_and_preserves_rows() {
        use arrow::array::StringArray;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![Field::new(
            TIMESTAMP_COL_NAME,
            DataType::Int64,
            false,
        )]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let mut state = 42u64;
        let sources: Vec<String> = (0..512)
            .map(|_| {
                let text: String = (0..32 * 1024)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (b'a' + (state % 26) as u8) as char
                    })
                    .collect();
                format!(r#"{{"message":"{text}"}}"#)
            })
            .collect();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(1..513))])
                .unwrap();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources.clone()), None)
            .unwrap();
        let data = bytes::Bytes::from(writer.finish().unwrap().0);
        assert!(data.len() > 8 * 1024 * 1024 && data.len() < 256 * 1024 * 1024);
        let store = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        // Match the account-qualified paths produced by file_list::set.
        let path = Path::from(
            "trace/schema=x/format=vix/$$/account/::/files/default/logs/app/2026/11/03/00/source.vix",
        );
        store.put(&path, data.clone().into()).await.unwrap();
        let pool = Arc::new(GreedyMemoryPool::new(256 * 1024 * 1024));
        let opener = VixCoreOpener {
            object_store: store.clone(),
            projected_schema: Arc::new(Schema::new(vec![Field::new(
                SOURCE_COL_NAME,
                DataType::Utf8,
                true,
            )])),
            timestamp_filter: None,
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: true,
            emit_ts_desc: false,
            batch_size: 64,
            memory_pool: Some(pool.clone()),
            conversion_width: None,
            metrics: ExecutionPlanMetricsSet::new(),
            partition: 0,
        };
        let file = PartitionedFile::new(path.to_string(), data.len() as u64);
        let mut stream = opener
            .open_with_block_tier(file.clone(), true)
            .unwrap()
            .await
            .unwrap();
        let mut got = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            got.extend(array.iter().map(|value| value.unwrap().to_owned()));
        }
        drop(stream);
        assert_eq!(got, sources);
        assert_eq!(pool.reserved(), 0);

        // Without blocks, a medium wide scan still attempts a whole GET.
        assert!(
            opener
                .open_with_block_tier(file.clone(), false)
                .unwrap()
                .await
                .is_err()
        );
        assert_eq!(pool.reserved(), 0);

        // Dropping an active range scan must release its reservation after work exits.
        let mut stream = opener
            .open_with_block_tier(file, true)
            .unwrap()
            .await
            .unwrap();
        drop(stream.try_next().await.unwrap());
        drop(stream);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pool.reserved() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        // Small files and non-files keys retain their whole-object behavior.
        for (key, bytes) in [
            ("files/default/logs/app/small.vix", build_core_file()),
            ("wal/source.vix", data),
        ] {
            let path = Path::from(key);
            let size = bytes.len() as u64;
            store.put(&path, bytes.into()).await.unwrap();
            assert!(
                opener
                    .open_with_block_tier(PartitionedFile::new(key, size), true)
                    .unwrap()
                    .await
                    .is_err()
            );
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// A small native projection stays columnar below the wide-scan threshold.
    #[tokio::test(flavor = "multi_thread")]
    async fn small_narrow_full_scan_uses_range_reads_only() {
        let data = build_core_file();
        let store: Arc<dyn ObjectStore> = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        let path = Path::from("stream/narrow.vix");
        store.put(&path, data.into()).await.unwrap();
        let meta = store.head(&path).await.unwrap();
        assert!(meta.size < 256 * 1024 * 1024);

        let projected_schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let opener = VixCoreOpener {
            column_bounds: Vec::new(),
            null_rejected_columns: Vec::new(),
            str_predicates: Vec::new(),
            late_source_predicate: None,
            selective_source_range_prepass: true,
            emit_ts_desc: false,
            batch_size: usize::MAX,
            object_store: Arc::clone(&store),
            projected_schema,
            timestamp_filter: None,
            memory_pool: None,
            conversion_width: None,
            metrics: ExecutionPlanMetricsSet::new(),
            partition: 0,
        };
        let mut file = PartitionedFile::new(path.to_string(), meta.size);
        file.object_meta = meta;

        let batches: Vec<RecordBatch> = opener
            .open(file)
            .unwrap()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    }

    /// A selection-driven scan over a ranged docs blob returns exactly the
    /// batches of the in-memory scan while issuing only range reads, and
    /// plan-time stats inference stays ranged too.
    #[tokio::test(flavor = "multi_thread")]
    async fn ranged_scan_and_stats_use_range_reads_only() {
        let data = build_core_file();
        let store: Arc<dyn ObjectStore> = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        let path = Path::from("stream/f1.vix");
        store.put(&path, data.clone().into()).await.unwrap();
        let meta = store.head(&path).await.unwrap();

        // in-memory truth
        let bits = RowIdBitmap::from_row_ids(4, [1u32, 2]);
        let expect = {
            let mut out = Vec::new();
            scan_core_file(
                data.clone(),
                &logical_schema(),
                Some(&bits),
                None,
                &mut |batch| {
                    out.push(batch);
                    Ok(())
                },
            )
            .unwrap();
            out
        };

        // ranged scan through the guarded store (fails on any whole get)
        let source: Arc<dyn VixRangeSource> = Arc::new(StoreRangeSource::new(
            Arc::clone(&store),
            path.clone(),
            meta.size,
            tokio::runtime::Handle::current(),
        ));
        let projected = logical_schema();
        let got = tokio::task::spawn_blocking(move || {
            let docs = VixDocs::open_ranged(source)?;
            let mut out = Vec::new();
            scan_core_docs(
                docs,
                &projected,
                Some(&bits),
                None,
                &[],
                usize::MAX,
                None,
                &mut |batch| {
                    out.push(batch);
                    Ok(())
                },
            )?;
            anyhow::Ok(out)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(format!("{got:?}"), format!("{expect:?}"));

        // infer_stats goes ranged as well (default read mode is `ranged`)
        let state = datafusion::prelude::SessionContext::new().state();
        let format = VixCoreFormat::new(None);
        let stats = format
            .infer_stats(&state, &store, logical_schema(), &meta)
            .await
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Exact(4));
        let ts_index = logical_schema().index_of(TIMESTAMP_COL_NAME).unwrap();
        assert_eq!(
            stats.column_statistics[ts_index].min_value,
            Precision::Exact(ScalarValue::Int64(Some(1000)))
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_statistics_skip_io_only_for_qualified_files() {
        use config::meta::{
            search::StorageType,
            stream::{FileKey, FileMeta, FileSelection},
        };
        use datafusion::{
            datasource::{
                listing::{ListingOptions, ListingTableConfig, ListingTableUrl},
                object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
            },
            execution::runtime_env::RuntimeEnvBuilder,
            prelude::SessionContext,
        };

        use crate::datafusion::{
            exec::create_session_config, storage::file_list,
            table_provider::listing_adapter::ListingTableAdapter,
        };

        let fixture = rand::random::<u64>();
        let data = build_core_file();
        let counted_store = Arc::new(RangeOnlyStore {
            inner: InMemory::new(),
            reads: Default::default(),
        });
        let store: Arc<dyn ObjectStore> = counted_store.clone();
        let state = datafusion::prelude::SessionContext::new().state();
        let schema = logical_schema();
        let format = VixCoreFormat::new(None);
        let valid = FileMeta {
            records: 4,
            min_ts: 1000,
            max_ts: 1003,
            compressed_size: data.len() as i64,
            ..Default::default()
        };
        for case in 0..13 {
            let trace = format!("snapshot-stat-io-{fixture}-{case}");
            let mut file = FileKey::new(
                1,
                "account".into(),
                format!("files/default/logs/snapshot/2026/01/01/00/{fixture}-{case}.vix"),
                valid.clone(),
                false,
            );
            let mut storage_type = StorageType::Memory;
            let mut inferred_schema = schema.clone();
            match case {
                0 => {
                    file.with_selection(
                        FileSelection::Rows(Arc::new(RowIdBitmap::from_row_ids(4, [0, 2, 3]))),
                        None,
                    );
                    file.selection_exact = true;
                }
                1 => {
                    file.meta.records = 0;
                    file.meta.min_ts = 0;
                    file.meta.max_ts = 0;
                }
                2 => file.meta.records = -1,
                3 => {
                    file.meta.records = 99;
                    file.meta.max_ts = 999;
                }
                4 => {
                    file.meta.records = 99;
                    file.meta.min_ts = 0;
                }
                5 => {
                    file.id = 0;
                    file.meta.records = 99;
                }
                6 => {
                    storage_type = StorageType::Wal;
                    file.meta.records = 99;
                }
                7 => {
                    file.meta.compressed_size = -1;
                    file.meta.records = 99;
                }
                8 => {
                    file.deleted = true;
                    file.meta.records = 99;
                }
                9 => {
                    file.meta.max_ts = i64::MAX;
                    file.meta.records = 99;
                }
                10 => {
                    file.meta.records = 99;
                    let fields = schema
                        .fields()
                        .iter()
                        .map(|field| {
                            if field.name() == TIMESTAMP_COL_NAME {
                                Arc::new(Field::new(TIMESTAMP_COL_NAME, DataType::Float64, false))
                            } else {
                                field.clone()
                            }
                        })
                        .collect::<Vec<_>>();
                    inferred_schema = Arc::new(Schema::new(fields));
                }
                11 => {
                    file.meta.records = 99;
                    let mut fields = schema.fields().to_vec();
                    fields.push(Arc::new(Field::new("another_schema", DataType::Utf8, true)));
                    inferred_schema = Arc::new(Schema::new(fields));
                }
                12 => file.meta = FileMeta::default(),
                _ => unreachable!(),
            }
            let registered_schema = if case == 10 {
                inferred_schema.clone()
            } else {
                schema.clone()
            };
            file_list::set(
                &trace,
                &trace,
                "schema",
                "vix",
                vec![file],
                storage_type,
                registered_schema,
            )
            .await;
            let objects = file_list::get(&format!("{trace}/schema=schema/format=vix")).unwrap();
            let object = objects[0].clone();
            store
                .put(&object.location, data.clone().into())
                .await
                .unwrap();
            let object = file_list::resolve_listing_object(object, store.as_ref())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(object.size, data.len() as u64);
            let before = counted_store
                .reads
                .load(std::sync::atomic::Ordering::Relaxed);
            let statistics = format
                .infer_stats(&state, &store, inferred_schema, &object)
                .await
                .unwrap();
            assert_eq!(statistics.num_rows, Precision::Exact(4), "case {case}");
            let reads = counted_store
                .reads
                .load(std::sync::atomic::Ordering::Relaxed)
                - before;
            if case == 0 {
                assert_eq!(reads, 0, "qualified snapshot facts require no object read");
                let ts = schema.index_of(TIMESTAMP_COL_NAME).unwrap();
                assert_eq!(
                    statistics.column_statistics[ts].min_value,
                    Precision::Exact(ScalarValue::Int64(Some(1000)))
                );
                assert_eq!(
                    statistics.column_statistics[ts].max_value,
                    Precision::Exact(ScalarValue::Int64(Some(1003)))
                );
                // Whole-file facts must never answer COUNT after scan-time
                // bitmap/time filtering: only row 1002 survives both here.
                let registry = DefaultObjectStoreRegistry::new();
                registry.register_store(&url::Url::parse("test:///").unwrap(), store.clone());
                let runtime = RuntimeEnvBuilder::new()
                    .with_object_store_registry(Arc::new(registry))
                    .build()
                    .unwrap();
                // Registered objects live below request/account directories;
                // use the production listing configuration rather than DF's
                // default, which silently ignores these nested objects.
                let ctx = SessionContext::new_with_config_rt(
                    create_session_config(false, 1).unwrap(),
                    Arc::new(runtime),
                );
                let options = ListingOptions::new(Arc::new(VixCoreFormat::new(Some((1001, 1003)))));
                let config = ListingTableConfig::new(
                    ListingTableUrl::parse(format!("test:///{trace}/schema=schema/format=vix/"))
                        .unwrap(),
                )
                .with_listing_options(options)
                .with_schema(schema.clone());
                let table = ListingTableAdapter::try_new(
                    config,
                    trace.clone(),
                    None,
                    vec![],
                    Some((1001, 1003)),
                    None,
                )
                .unwrap();
                ctx.register_table("t", Arc::new(table)).unwrap();
                let batches = ctx
                    .sql("SELECT COUNT(*) FROM t")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                assert_eq!(
                    batches[0]
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    1
                );
                let batches = ctx
                    .sql("SELECT _timestamp FROM t ORDER BY _timestamp")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let timestamps = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(timestamps, vec![1002]);
            } else {
                assert!(
                    reads > 0,
                    "unproven case {case} must consult the real container"
                );
            }
            file_list::clear(&trace);
        }
    }
}

#[cfg(test)]
mod prod_probe_tests {
    use arrow::array::{Int64Array, StringArray};
    use datafusion::{
        datasource::{
            listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
            object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
        },
        execution::{runtime_env::RuntimeEnvBuilder, session_state::SessionStateBuilder},
        prelude::{SessionConfig, SessionContext},
    };
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

    use super::*;

    /// Ad-hoc probe: scan a downloaded PRODUCTION file through the real
    /// format and audit `_source` per row, with and without the narrow
    /// timestamp filter the live query used.
    /// VIX_PROBE_FILE=... VIX_PROBE_TS=... cargo test -p search \
    ///   probe_prod_file_star_source -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "ad-hoc production-file probe; set VIX_PROBE_FILE"]
    async fn probe_prod_file_star_source() -> datafusion::error::Result<()> {
        let path = std::env::var("VIX_PROBE_FILE").expect("set VIX_PROBE_FILE");
        let target_ts: i64 = std::env::var("VIX_PROBE_TS").unwrap().parse().unwrap();
        let data = std::fs::read(&path).unwrap();

        let variants: [(&str, Option<(i64, i64)>, String); 3] = [
            (
                "eq/no-ts-filter",
                None,
                format!("SELECT _timestamp, \"_source\" FROM t WHERE _timestamp = {target_ts}"),
            ),
            (
                "eq/narrow-ts-filter",
                Some((target_ts - 1_000_000, target_ts + 1_000_000)),
                format!("SELECT _timestamp, \"_source\" FROM t WHERE _timestamp = {target_ts}"),
            ),
            (
                "full-scan",
                None,
                "SELECT _timestamp, \"_source\" FROM t".to_string(),
            ),
        ];
        for (label, ts_filter, sql) in variants {
            let store = Arc::new(InMemory::new());
            store
                .put(&Path::from("data/probe.vix"), data.clone().into())
                .await
                .unwrap();
            let registry = DefaultObjectStoreRegistry::new();
            registry.register_store(&url::Url::parse("test:///").unwrap(), store);
            let runtime_env = RuntimeEnvBuilder::new()
                .with_object_store_registry(Arc::new(registry))
                .build()?;
            let state = SessionStateBuilder::new()
                .with_config(
                    SessionConfig::new()
                        .with_collect_statistics(true)
                        .with_target_partitions(1),
                )
                .with_runtime_env(Arc::new(runtime_env))
                .with_default_features()
                .build();
            let ctx = SessionContext::new_with_state(state);
            let table_schema: SchemaRef = Arc::new(Schema::new(vec![
                Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
                Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
            ]));
            let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(ts_filter)));
            let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
                .with_listing_options(listing_options)
                .with_schema(Arc::clone(&table_schema));
            ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
            let batches = ctx.sql(&sql).await?.collect().await?;
            let (mut rows, mut short) = (0usize, 0usize);
            for b in &batches {
                let ts = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let src = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                for i in 0..b.num_rows() {
                    rows += 1;
                    let len = if src.is_null(i) {
                        0
                    } else {
                        src.value(i).len()
                    };
                    if len < 40 {
                        short += 1;
                        println!("[{label}] SHORT ts {} _source len {len}", ts.value(i));
                    } else if ts.value(i) == target_ts {
                        println!("[{label}] target ts _source len {len} OK");
                    }
                }
            }
            println!("[{label}] rows {rows} short {short}");
        }
        Ok(())
    }
}

/// M4 pruning-tier tests: field presence (§4), chunk-stats file exclusion,
/// null-semantics fail-open pins, and the native-vs-json_get routing pin.
#[cfg(test)]
mod m4_pruning_tests {
    use arrow::array::StringArray;
    use datafusion::{
        datasource::{
            listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
            object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
        },
        execution::{runtime_env::RuntimeEnvBuilder, session_state::SessionStateBuilder},
        physical_plan::collect,
        prelude::{SessionConfig, SessionContext},
    };
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    use vortex_index::{VixWriter, VixWriterOptions};

    use super::*;

    /// Honest complete files have every ordinary field in their native schema;
    /// incomplete files may carry `ghost` and a literal dotted key in _source.
    fn build_presence_file(complete: bool, hidden: bool) -> bytes::Bytes {
        assert!(
            !(complete && hidden),
            "a complete fixture must not hide ordinary fields"
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            columns_complete: complete,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts: Vec<i64> = (0..4).map(|i| 1000 - i).collect();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| {
                if hidden {
                    format!(r#"{{"_timestamp":{t},"level":"info","ghost":"boo","ghost.dotted":"literal"}}"#)
                } else {
                    format!(r#"{{"_timestamp":{t},"level":"info"}}"#)
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(vec![Some("info"); 4])),
            ],
        )
        .unwrap();
        let sources = StringArray::from_iter_values(sources.iter().map(String::as_str));
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        bytes::Bytes::from(writer.finish().unwrap().0)
    }

    /// Tier-by-tier verdicts of [`file_provably_skippable`].
    #[test]
    fn skip_hook_tiers_fire_correctly() {
        // FIELD PRESENCE: a columns-complete file skips on an absent
        // null-rejected column; an incomplete file never does (fail-open)
        let complete = VixDocs::open(build_presence_file(true, false)).unwrap();
        assert_eq!(
            file_provably_skippable(&complete, None, &[], &["ghost".to_string()]),
            Some("field-presence")
        );
        // a PRESENT column with values never presence-skips
        assert_eq!(
            file_provably_skippable(&complete, None, &[], &["level".to_string()]),
            None
        );
        // reserved columns are in the docs schema, never presence-skipped
        assert_eq!(
            file_provably_skippable(&complete, None, &[], &[SOURCE_COL_NAME.to_string()]),
            None
        );
        let incomplete = VixDocs::open(build_presence_file(false, true)).unwrap();
        assert_eq!(
            file_provably_skippable(&incomplete, None, &[], &["ghost".to_string()]),
            None,
            "no completeness marker: ghost may hide in _source — fail open"
        );

        // ZERO-PRESENCE: an all-NULL column skips unconditionally (native
        // columns are authoritative for reads), completeness irrelevant
        let all_null = {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("empty_col", DataType::Int64, true),
            ]));
            let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![10i64, 9])),
                    Arc::new(Int64Array::from(vec![None::<i64>, None])),
                ],
            )
            .unwrap();
            let sources = StringArray::from(vec!["{}", "{}"]);
            writer
                .push_batch_with_source(&batch, &sources, None)
                .unwrap();
            VixDocs::open(bytes::Bytes::from(writer.finish().unwrap().0)).unwrap()
        };
        assert_eq!(
            file_provably_skippable(&all_null, None, &[], &["empty_col".to_string()]),
            Some("field-presence")
        );

        // FILE-STATS (vortex footer, first-encode numerics): code 0..=3
        let coded = {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("code", DataType::Int64, true),
            ]));
            let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![10i64, 9, 8, 7])),
                    Arc::new(Int64Array::from(vec![0i64, 1, 2, 3])),
                ],
            )
            .unwrap();
            let sources = StringArray::from(vec!["{}"; 4]);
            writer
                .push_batch_with_source(&batch, &sources, None)
                .unwrap();
            VixDocs::open(bytes::Bytes::from(writer.finish().unwrap().0)).unwrap()
        };
        let ge_code = |v: i64| {
            vec![ColumnBound {
                column: "code".to_string(),
                min: Some((BoundValue::I64(v), true)),
                max: None,
            }]
        };
        assert_eq!(
            file_provably_skippable(&coded, None, &ge_code(100), &["code".to_string()]),
            Some("file-stats")
        );
        assert_eq!(
            file_provably_skippable(&coded, None, &ge_code(2), &["code".to_string()]),
            None
        );

        // CHUNK-STATS-EMPTY: a STRING bound has no vortex file stats
        // (tier 2 silent), so the O2 chunk fold is what proves emptiness
        let eq_level = |v: &str| {
            vec![ColumnBound {
                column: "level".to_string(),
                min: Some((BoundValue::Str(v.to_string()), true)),
                max: Some((BoundValue::Str(v.to_string()), true)),
            }]
        };
        assert_eq!(
            file_provably_skippable(&complete, None, &eq_level("zzz"), &["level".to_string()]),
            Some("chunk-stats-empty")
        );
        assert_eq!(
            file_provably_skippable(&complete, None, &eq_level("info"), &["level".to_string()]),
            None
        );
    }

    async fn presence_ctx(files: Vec<(&str, bytes::Bytes)>) -> Result<SessionContext> {
        let store = Arc::new(InMemory::new());
        for (name, data) in files {
            store.put(&Path::from(name), data.into()).await?;
        }
        let registry = DefaultObjectStoreRegistry::new();
        registry.register_store(&url::Url::parse("test:///").unwrap(), store);
        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(registry))
            .build()?;
        let state = SessionStateBuilder::new()
            .with_config(
                SessionConfig::new()
                    .with_collect_statistics(true)
                    .with_target_partitions(1),
            )
            .with_runtime_env(Arc::new(runtime_env))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        // logical schema knows `ghost` (registry type Utf8); the files may not
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("ghost", DataType::Utf8, true),
        ]));
        let listing_options = ListingOptions::new(Arc::new(VixCoreFormat::new(None)));
        let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/")?)
            .with_listing_options(listing_options)
            .with_schema(table_schema);
        ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
        Ok(ctx)
    }

    async fn run_counting(ctx: &SessionContext, sql: &str) -> Result<usize> {
        let df = ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        // the follower-side injection pass (flight.rs applies it post-plan)
        let plan = inject_vix_scan_pruning(plan)?;
        let batches = collect(plan, ctx.task_ctx()).await?;
        Ok(batches.iter().map(|b| b.num_rows()).sum())
    }

    /// Presence pruning and typed-NULL projection must agree on an honest
    /// complete file, including null-accepting predicates and cross-field OR.
    #[tokio::test]
    async fn presence_pruning_e2e_null_semantics() -> Result<()> {
        let ctx = presence_ctx(vec![("data/honest.vix", build_presence_file(true, false))]).await?;

        // Null-rejecting predicates cannot match a proven absent column.
        for sql in [
            "SELECT _timestamp FROM t WHERE ghost = 'boo'",
            "SELECT _timestamp FROM t WHERE ghost != 'x'",
            "SELECT _timestamp FROM t WHERE ghost < 'zzz'",
            "SELECT _timestamp FROM t WHERE ghost LIKE 'b%'",
            "SELECT _timestamp FROM t WHERE ghost IN ('boo', 'bar')",
            "SELECT _timestamp FROM t WHERE ghost IS NOT NULL",
            "SELECT _timestamp FROM t WHERE str_match(ghost, 'boo')",
        ] {
            // register the udf-bearing context per query (str_match)
            crate::datafusion::exec::register_udf(&ctx, "org").unwrap();
            assert_eq!(
                run_counting(&ctx, sql).await?,
                0,
                "null-rejecting predicate must skip the file whole: {sql}"
            );
        }

        // A different column's OR arm still keeps the rows.
        assert_eq!(
            run_counting(
                &ctx,
                "SELECT _timestamp FROM t WHERE ghost = 'boo' OR level = 'info'"
            )
            .await?,
            4
        );

        // null-ACCEPTING shapes must NOT prune. Pinned on an HONEST
        // columns-complete file whose `ghost` really is all-NULL: a wrong
        // presence skip would return 0 where the truth is every row.
        for sql in [
            "SELECT _timestamp FROM t WHERE ghost IS NULL",
            "SELECT _timestamp FROM t WHERE COALESCE(ghost, 'x') = 'x'",
            "SELECT _timestamp FROM t WHERE ghost IS DISTINCT FROM 'boo'",
        ] {
            assert_eq!(
                run_counting(&ctx, sql).await?,
                4,
                "null-accepting predicate must keep every row: {sql}"
            );
        }
        Ok(())
    }

    /// An honest INCOMPLETE file (no marker) with `ghost` only in `_source`
    /// keeps the json_get fallback: the same equality returns the rows.
    #[tokio::test]
    async fn incomplete_file_keeps_json_get_fallback() -> Result<()> {
        let ctx = presence_ctx(vec![("data/honest.vix", build_presence_file(false, true))]).await?;
        assert_eq!(
            run_counting(&ctx, "SELECT _timestamp FROM t WHERE ghost = 'boo'").await?,
            4,
            "without the completeness marker the scan must fall back to json_get"
        );
        Ok(())
    }

    /// Task-5 pin: a column PRESENT in the file is read natively (no
    /// `_source` fetch, no json_get), an ABSENT one is a `json_get`
    /// extraction over `_source` with NULL-correct semantics.
    #[test]
    fn present_column_native_absent_column_json_get() {
        let docs = VixDocs::open(build_presence_file(false, true)).unwrap();

        let mixed: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("level", DataType::Utf8, true),
            Field::new("ghost", DataType::Utf8, true),
            Field::new("never_anywhere", DataType::Utf8, true),
        ]));

        let mut batches = Vec::new();
        scan_core_docs(
            docs,
            &mixed,
            None,
            None,
            &[],
            usize::MAX,
            None,
            &mut |batch| {
                batches.push(batch);
                Ok(())
            },
        )
        .unwrap();
        let batch = &batches[0];
        let level = batch.column_by_name("level").unwrap();
        let level = level.as_any().downcast_ref::<StringArray>().unwrap();
        let ghost = batch.column_by_name("ghost").unwrap();
        let ghost = ghost.as_any().downcast_ref::<StringArray>().unwrap();
        let never = batch.column_by_name("never_anywhere").unwrap();
        for row in 0..batch.num_rows() {
            assert_eq!(level.value(row), "info", "native column read");
            assert_eq!(ghost.value(row), "boo", "json_get extraction");
            assert!(never.is_null(row), "absent everywhere: NULL");
        }
    }

    #[test]
    fn complete_absence_preserves_types_slots_and_source() {
        for complete in [true, false] {
            let data = build_presence_file(complete, !complete);
            let projected = Arc::new(Schema::new(vec![
                Field::new("ghost.dotted", DataType::Utf8, true),
                Field::new("level", DataType::Utf8, true),
                Field::new(TIMESTAMP_COL_NAME, DataType::Float64, false),
                Field::new("ghost.dotted", DataType::Utf8, true),
                Field::new("missing_number", DataType::UInt64, true),
                Field::new("_original", DataType::Utf8, true),
                Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
            ]));
            let mut batches = Vec::new();
            scan_core_file(data.clone(), &projected, None, None, &mut |batch| {
                batches.push(batch);
                Ok(())
            })
            .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
            for batch in batches {
                assert_eq!(batch.schema(), projected);
                assert_eq!(batch.column(0), batch.column(3));
                let dotted = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let level = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let timestamp = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .unwrap();
                let source = batch
                    .column(6)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(dotted.is_null(row), complete);
                    if !complete {
                        assert_eq!(dotted.value(row), "literal");
                    }
                    assert_eq!(level.value(row), "info");
                    assert_eq!(timestamp.value(row), 1000.0 - row as f64);
                    assert!(batch.column(4).is_null(row));
                    assert!(batch.column(5).is_null(row));
                    let source: serde_json::Value =
                        serde_json::from_str(source.value(row)).unwrap();
                    assert_eq!(source["level"], "info");
                }
            }
            if complete {
                let nulls = Arc::new(Schema::new(vec![
                    Field::new("absent", DataType::Utf8, true),
                    Field::new("absent_uint", DataType::UInt64, true),
                ]));
                let mut rows = 0;
                scan_core_file(data, &nulls, None, Some((998, 1000)), &mut |batch| {
                    assert_eq!(batch.schema(), nulls);
                    assert!(
                        batch
                            .columns()
                            .iter()
                            .all(|column| column.null_count() == batch.num_rows())
                    );
                    rows += batch.num_rows();
                    Ok(())
                })
                .unwrap();
                assert_eq!(
                    rows, 2,
                    "all-NULL projection retains filtered row cardinality"
                );
            }
        }
    }

    #[tokio::test]
    async fn v4_datafusion_e2e_count_star_cast_missing_col_late_source_and_concat_ordered() {
        use arrow::array::Float64Array;
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use vortex_index::{VixDocsV4, VixV4WriteOptions, VixV4Writer, merge_v4_passthrough};

        let phys_schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
            Field::new("level", DataType::Utf8, true),
        ]));
        let make_v4 = |base_ts: i64, codes: &[i64], levels: &[&str]| -> bytes::Bytes {
            let ts: Vec<i64> = (0..codes.len()).map(|i| base_ts - (i as i64) * 100).collect();
            let sources: Vec<String> = (0..codes.len())
                .map(|i| {
                    format!(
                        "{{\"_timestamp\":{},\"code\":{},\"level\":\"{}\"}}",
                        ts[i], codes[i], levels[i]
                    )
                })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&phys_schema),
                vec![
                    Arc::new(Int64Array::from(ts)),
                    Arc::new(Int64Array::from(codes.to_vec())),
                    Arc::new(StringArray::from(levels.to_vec())),
                ],
            )
            .unwrap();
            let mut w =
                VixV4Writer::new(&phys_schema, VixV4WriteOptions::default(), false).unwrap();
            w.push_batch(batch, sources, None).unwrap();
            bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap())
        };

        let f1 = make_v4(
            10_000,
            &[200, 500, 200, 503],
            &["info", "error", "info", "error"],
        );
        let f2 = make_v4(
            10_050,
            &[200, 502, 404, 500],
            &["info", "error", "warn", "error"],
        );
        let merged = merge_v4_passthrough(
            &[VixDocsV4::open(f1.clone()).unwrap(), VixDocsV4::open(f2).unwrap()],
            None,
        )
        .unwrap();
        let merged_bytes = bytes::Bytes::from(merged.output.to_bytes().unwrap());

        // Logical schema evolves `code` from Int64 -> Float64 and adds an absent Int64 column!
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("code", DataType::Float64, true),
            Field::new("level", DataType::Utf8, true),
            Field::new("absent_int", DataType::Int64, true),
            Field::new(SOURCE_COL_NAME, DataType::Utf8, false),
        ]));

        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("single/a.vix"), f1.into())
            .await
            .unwrap();
        store
            .put(&Path::from("concat/merged.vix"), merged_bytes.into())
            .await
            .unwrap();

        let registry = Arc::new(DefaultObjectStoreRegistry::new());
        registry.register_store(&url::Url::parse("mem://v4").unwrap(), store);
        let runtime = RuntimeEnvBuilder::new()
            .with_object_store_registry(registry)
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)))
            .build_arc()
            .unwrap();
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_runtime_env(runtime)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(crate::datafusion::udf::str_match_udf::STR_MATCH_UDF.clone());
        ctx.register_udf(crate::datafusion::udf::str_match_udf::STR_MATCH_IGNORE_CASE_UDF.clone());

        // Register single v4 ts_desc table
        let opts1 = ListingOptions::new(Arc::new(VixCoreFormat::new(None)))
            .with_file_extension(VIX_EXT);
        let cfg1 = ListingTableConfig::new(ListingTableUrl::parse("mem://v4/single/").unwrap())
            .with_listing_options(opts1)
            .with_schema(Arc::clone(&logical_schema));
        ctx.register_table("t_single", Arc::new(ListingTable::try_new(cfg1).unwrap()))
            .unwrap();

        // 1. SELECT COUNT(*) (empty projection!) MUST return 4, NOT 0!
        let cnt_batches = ctx
            .sql("SELECT COUNT(*) FROM t_single")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let cnt = cnt_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(cnt, 4, "SELECT COUNT(*) on v4 file must preserve row count");

        // 2. Schema evolution Cast (Int64 -> Float64) + absent typed Int64 NULL + late_source filter!
        let plan = ctx
            .sql("SELECT code, absent_int, _source FROM t_single WHERE code >= 500.0")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan = inject_vix_scan_pruning_with_late_source(plan, true).unwrap();
        let filtered = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut got_codes = Vec::new();
        for b in &filtered {
            let c = b
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("code must be cast to logical Float64");
            let absent = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("absent_int must be typed Int64 NULL");
            assert_eq!(absent.null_count(), b.num_rows());
            for i in 0..c.len() {
                got_codes.push(c.value(i));
            }
        }
        assert_eq!(got_codes, vec![500.0, 503.0]);

        // 3. Passthrough-merged ROW_ORDER_CONCAT v4 file under declared `_timestamp DESC` table!
        let opts_concat = ListingOptions::new(Arc::new(
            VixCoreFormat::new(None).with_ordered_output(true),
        ))
        .with_file_extension(VIX_EXT);
        let cfg_concat =
            ListingTableConfig::new(ListingTableUrl::parse("mem://v4/concat/").unwrap())
                .with_listing_options(opts_concat)
                .with_schema(logical_schema);
        ctx.register_table(
            "t_concat",
            Arc::new(ListingTable::try_new(cfg_concat).unwrap()),
        )
        .unwrap();
        let ord_batches = ctx
            .sql("SELECT _timestamp, code FROM t_concat ORDER BY _timestamp DESC LIMIT 5")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut ord_ts = Vec::new();
        for b in &ord_batches {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                ord_ts.push(a.value(i));
            }
        }
        assert_eq!(ord_ts, vec![10_050, 10_000, 9_950, 9_900, 9_850]);

        // 4. LIKE / ILIKE / str_match pushdown on BOTH ts_desc (`t_single`) and concat (`t_concat`)!
        for (sql, expected_ts) in [
            (
                "SELECT _timestamp, _source FROM t_single WHERE level LIKE '%rr%' ORDER BY _timestamp DESC",
                vec![9_900i64, 9_700],
            ),
            (
                "SELECT _timestamp, _source FROM t_concat WHERE level ILIKE '%ERR%' ORDER BY _timestamp DESC LIMIT 3",
                vec![9_950, 9_900, 9_750],
            ),
            (
                "SELECT _timestamp, _source FROM t_concat WHERE str_match(level, 'wa') ORDER BY _timestamp DESC",
                vec![9_850],
            ),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan = inject_vix_scan_pruning_with_late_source(plan, true).unwrap();
            let got = collect(plan, ctx.task_ctx()).await.unwrap();
            let mut got_ts = Vec::new();
            for b in &got {
                let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..a.len() {
                    got_ts.push(a.value(i));
                }
            }
            assert_eq!(got_ts, expected_ts, "sql={sql}");
        }
    }
}

/// Walk a follower's physical plan; for every `FilterExec` sitting (through
/// pass-through nodes) above a vix scan, extract from its top-level-AND
/// conjuncts:
///
/// - RANGE BOUNDS (`col > | >= | < | <= | = literal`, numeric or string, type-family-matching the
///   scan schema; plus the min/max fold of a non-negated all-literal `IN` list) — pushed into the
///   scan for vortex row filtering (numerics) and O2 chunk/file stats pruning (strings included,
///   conservative prefix logic);
/// - NULL-REJECTED COLUMNS: plain columns on which the conjunct can NEVER hold for a NULL cell
///   (`=`, `!=`, `<`…, `LIKE`/`NOT LIKE`, `IN`/`NOT IN` over non-null literals, `IS NOT NULL`,
///   `str_match`/`match_field`/`fuzzy_match`) — the §4 field-presence file skip. Null-ACCEPTING
///   shapes (`IS NULL`, `IS [NOT] DISTINCT FROM`, `coalesce(...)`, OR branches, NOT wrappers,
///   casts) are deliberately NOT extracted: when in doubt, don't prune.
///
/// The FilterExec stays — pruning is conservative-only and every returned
/// row is re-checked.
pub fn inject_vix_scan_pruning(
    plan: Arc<dyn ExecutionPlan>,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let cfg = config::get_config();
    inject_vix_scan_pruning_with_all(
        plan,
        cfg.common.search_late_source_materialize,
        cfg.common.vix_equal_or_pruning_enabled,
        cfg.common.vix_like_prefix_pruning_enabled,
    )
}

/// Test entry for the late `_source` materialization switch. The OR and
/// LIKE-prefix pruning switches follow the process config.
#[cfg(test)]
fn inject_vix_scan_pruning_with_late_source(
    plan: Arc<dyn ExecutionPlan>,
    late_source_enabled: bool,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let cfg = config::get_config();
    inject_vix_scan_pruning_with_all(
        plan,
        late_source_enabled,
        cfg.common.vix_equal_or_pruning_enabled,
        cfg.common.vix_like_prefix_pruning_enabled,
    )
}

/// Test entry for the OR and LIKE-prefix pruning switches. Late `_source`
/// materialization follows the process config.
#[cfg(test)]
fn inject_vix_scan_pruning_with_options(
    plan: Arc<dyn ExecutionPlan>,
    equal_or_enabled: bool,
    like_prefix_enabled: bool,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    inject_vix_scan_pruning_with_all(
        plan,
        config::get_config().common.search_late_source_materialize,
        equal_or_enabled,
        like_prefix_enabled,
    )
}

fn inject_vix_scan_pruning_with_all(
    plan: Arc<dyn ExecutionPlan>,
    late_source_enabled: bool,
    equal_or_enabled: bool,
    like_prefix_enabled: bool,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    use datafusion::{
        common::tree_node::{Transformed, TreeNode},
        logical_expr::Operator,
        physical_plan::{expressions as phys, filter::FilterExec, repartition::RepartitionExec},
    };

    fn literal_value(value: &ScalarValue) -> Option<BoundValue> {
        match value {
            ScalarValue::Int8(Some(v)) => Some(BoundValue::I64(*v as i64)),
            ScalarValue::Int16(Some(v)) => Some(BoundValue::I64(*v as i64)),
            ScalarValue::Int32(Some(v)) => Some(BoundValue::I64(*v as i64)),
            ScalarValue::Int64(Some(v)) => Some(BoundValue::I64(*v)),
            ScalarValue::UInt8(Some(v)) => Some(BoundValue::U64(*v as u64)),
            ScalarValue::UInt16(Some(v)) => Some(BoundValue::U64(*v as u64)),
            ScalarValue::UInt32(Some(v)) => Some(BoundValue::U64(*v as u64)),
            ScalarValue::UInt64(Some(v)) => Some(BoundValue::U64(*v)),
            ScalarValue::Float32(Some(v)) => Some(BoundValue::F64(*v as f64)),
            ScalarValue::Float64(Some(v)) => Some(BoundValue::F64(*v)),
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)) => Some(BoundValue::Str(v.clone())),
            _ => None,
        }
    }

    fn value_matches_type(value: &BoundValue, data_type: &DataType) -> bool {
        matches!(
            (value, data_type),
            (
                BoundValue::I64(_),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) | (
                BoundValue::U64(_),
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            ) | (BoundValue::F64(_), DataType::Float32 | DataType::Float64)
                | (
                    BoundValue::Str(_),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
        )
    }

    /// Whether the conjunct's literal is non-null (a `col = NULL` shape is
    /// never true, but keep it out of the analysis entirely).
    fn non_null_literal(literal: &phys::Literal) -> bool {
        !literal.value().is_null()
    }

    #[derive(Default)]
    struct Extracted {
        bounds: Vec<ColumnBound>,
        null_rejected: Vec<String>,
        str_predicates: Vec<vortex_index::VixV4StrPredicate>,
        late_source: Option<LateSourcePredicate>,
    }

    impl Extracted {
        fn reject_null(&mut self, column: &str) {
            if !self.null_rejected.iter().any(|c| c == column) {
                self.null_rejected.push(column.to_string());
            }
        }

        fn push_str_predicate(&mut self, column: &str, needle: String, case_insensitive: bool) {
            if needle.is_empty()
                || matches!(
                    column,
                    SOURCE_COL_NAME | config::ORIGINAL_DATA_COL_NAME | config::ID_COL_NAME
                )
            {
                return;
            }
            let cand = vortex_index::VixV4StrPredicate::substring(column, needle, case_insensitive);
            if !self.str_predicates.iter().any(|p| p.is_same_predicate(&cand)) {
                self.str_predicates.push(cand);
            }
        }

        fn push_regex_predicate(
            &mut self,
            column: &str,
            pattern: String,
            regex: Arc<regex::Regex>,
            negated: bool,
        ) {
            if matches!(
                column,
                SOURCE_COL_NAME | config::ORIGINAL_DATA_COL_NAME | config::ID_COL_NAME
            ) {
                return;
            }
            let cand = vortex_index::VixV4StrPredicate::regex(column, pattern, regex, negated);
            if !self.str_predicates.iter().any(|p| p.is_same_predicate(&cand)) {
                self.str_predicates.push(cand);
            }
        }
    }

    /// Unwrap a column reference or a lossless string-to-string `CastExpr` (e.g.,
    /// `re_match(CAST(body AS Utf8), ...)` emitted when `body` is `Utf8View`).
    fn unwrap_string_column<'a>(
        expr: &'a Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Option<&'a phys::Column> {
        use crate::index::pruning;
        if let Some(col) = expr.downcast_ref::<phys::Column>() {
            return Some(col);
        }
        if let Some(cast) = expr.downcast_ref::<phys::CastExpr>()
            && pruning::string_type(cast.cast_type())
            && let Some(col) = cast.expr().downcast_ref::<phys::Column>()
            && let Ok(field) = schema.field_with_name(col.name())
            && pruning::string_type(field.data_type())
        {
            return Some(col);
        }
        None
    }

    /// Extract the longest non-empty literal substring required by a SQL `LIKE` pattern
    /// (respecting `\` escapes). Conservative superset: every row matching the LIKE pattern
    /// must contain the returned substring, while DataFusion's `FilterExec` re-applies the
    /// exact pattern above the scan.
    fn extract_like_longest_literal(pattern: &str) -> Option<String> {
        let mut best = String::new();
        let mut cur = String::new();
        let mut chars = pattern.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => {
                    // Match `pruning::like_prefix`: Arrow LikeExpr escapes only '%', '_', '\\';
                    // fail open on unknown/trailing escapes to guarantee zero false negatives.
                    match chars.next()? {
                        escaped @ ('%' | '_' | '\\') => cur.push(escaped),
                        _ => return None,
                    }
                }
                '%' | '_' => {
                    if cur.len() > best.len() {
                        best.clear();
                        best.push_str(&cur);
                    }
                    cur.clear();
                }
                other => cur.push(other),
            }
        }
        if cur.len() > best.len() {
            best = cur;
        }
        (!best.is_empty()).then_some(best)
    }

    /// The columns a predicate is null-rejecting on — NULL in the column
    /// makes the predicate non-true, whatever the other columns hold. AND
    /// unions its branches (any branch failing kills the row); OR
    /// INTERSECTS them (every branch must fail on NULL — this catches the
    /// `IN`-list shapes DataFusion rewrites into `=` OR-chains). Leaves are
    /// the allowlisted shapes; anything else contributes nothing.
    fn null_rejected_of(predicate: &Arc<dyn PhysicalExpr>, out: &mut Extracted) {
        if let Some(binary) = predicate.downcast_ref::<phys::BinaryExpr>() {
            match binary.op() {
                Operator::And => {
                    null_rejected_of(binary.left(), out);
                    null_rejected_of(binary.right(), out);
                    return;
                }
                Operator::Or => {
                    let mut left = Extracted::default();
                    let mut right = Extracted::default();
                    null_rejected_of(binary.left(), &mut left);
                    null_rejected_of(binary.right(), &mut right);
                    for column in left.null_rejected {
                        if right.null_rejected.iter().any(|c| *c == column) {
                            out.reject_null(&column);
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        // leaves share the AND-conjunct analysis, bounds discarded
        let mut leaf = Extracted::default();
        extract(predicate, &Schema::empty(), &mut leaf, false, false);
        for column in leaf.null_rejected {
            out.reject_null(&column);
        }
    }

    fn extract(
        predicate: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        out: &mut Extracted,
        equal_or_enabled: bool,
        like_prefix_enabled: bool,
    ) {
        use crate::index::pruning;

        if let Some(binary) = predicate.downcast_ref::<phys::BinaryExpr>() {
            if matches!(binary.op(), Operator::And) {
                extract(
                    binary.left(),
                    schema,
                    out,
                    equal_or_enabled,
                    like_prefix_enabled,
                );
                extract(
                    binary.right(),
                    schema,
                    out,
                    equal_or_enabled,
                    like_prefix_enabled,
                );
                return;
            }
            if equal_or_enabled && *binary.op() == Operator::Or {
                if let Some((column, literals)) = pruning::equal_or_literals(predicate)
                    && let Ok(field) = schema.field_with_name(column.name())
                    // Restrict this new path to string semantics. Numeric
                    // coercion, NaN ordering and drift retain the old path.
                    && pruning::string_type(field.data_type())
                    && literals.iter().all(|v| pruning::string_literal(v).is_some())
                    && let (Some(min), Some(max)) = (
                        literals.iter().filter_map(|v| pruning::string_literal(v)).min(),
                        literals.iter().filter_map(|v| pruning::string_literal(v)).max(),
                    )
                {
                    out.reject_null(column.name());
                    out.bounds.push(ColumnBound {
                        column: column.name().to_string(),
                        min: Some((BoundValue::Str(min.to_string()), true)),
                        max: Some((BoundValue::Str(max.to_string()), true)),
                    });
                }
                return;
            }
            let (column, literal, op) = match (
                binary.left().downcast_ref::<phys::Column>(),
                binary.right().downcast_ref::<phys::Literal>(),
                binary.right().downcast_ref::<phys::Column>(),
                binary.left().downcast_ref::<phys::Literal>(),
            ) {
                (Some(column), Some(literal), ..) => (column, literal, *binary.op()),
                // literal OP column: flip the comparison
                (_, _, Some(column), Some(literal)) => {
                    let flipped = match binary.op() {
                        Operator::Gt => Operator::Lt,
                        Operator::GtEq => Operator::LtEq,
                        Operator::Lt => Operator::Gt,
                        Operator::LtEq => Operator::GtEq,
                        Operator::Eq => Operator::Eq,
                        Operator::NotEq => Operator::NotEq,
                        _ => return,
                    };
                    (column, literal, flipped)
                }
                _ => return,
            };
            // Every plain comparison against a NON-NULL literal is
            // null-rejecting (NULL op x = NULL, filtered out). NOTE:
            // IsDistinctFrom/IsNotDistinctFrom are DIFFERENT operators and
            // never reach here as Eq/NotEq — they accept NULLs.
            if !matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) || !non_null_literal(literal)
            {
                return;
            }
            out.reject_null(column.name());
            let Some(value) = literal_value(literal.value()) else {
                return;
            };
            let Ok(field) = schema.field_with_name(column.name()) else {
                return;
            };
            if !value_matches_type(&value, field.data_type()) {
                return;
            }
            let name = column.name().to_string();
            let bound = match op {
                Operator::Gt => ColumnBound {
                    column: name,
                    min: Some((value, false)),
                    max: None,
                },
                Operator::GtEq => ColumnBound {
                    column: name,
                    min: Some((value, true)),
                    max: None,
                },
                Operator::Lt => ColumnBound {
                    column: name,
                    min: None,
                    max: Some((value, false)),
                },
                Operator::LtEq => ColumnBound {
                    column: name,
                    min: None,
                    max: Some((value, true)),
                },
                Operator::Eq => ColumnBound {
                    column: name,
                    min: Some((value.clone(), true)),
                    max: Some((value, true)),
                },
                // `!=` rejects NULL but bounds nothing
                _ => return,
            };
            out.bounds.push(bound);
            return;
        }
        // col [NOT] LIKE 'pattern': NULL LIKE p is NULL either way
        if let Some(like) = predicate.downcast_ref::<phys::LikeExpr>() {
            if let Some(column) = unwrap_string_column(like.expr(), schema)
                && let Some(literal) = like.pattern().downcast_ref::<phys::Literal>()
                && non_null_literal(literal)
            {
                out.reject_null(column.name());
                if !like.negated()
                    && let Ok(field) = schema.field_with_name(column.name())
                    && pruning::string_type(field.data_type())
                    && let Some(pattern) = pruning::string_literal(literal.value())
                    && let Some(needle) = extract_like_longest_literal(pattern)
                {
                    out.push_str_predicate(column.name(), needle, like.case_insensitive());
                }
                if like_prefix_enabled
                    && !like.negated()
                    && !like.case_insensitive()
                    && let Ok(field) = schema.field_with_name(column.name())
                    && pruning::string_type(field.data_type())
                    && let Some(pattern) = pruning::string_literal(literal.value())
                    && let Some(prefix) = pruning::like_prefix(pattern)
                {
                    let max = pruning::prefix_upper_bound(&prefix)
                        .map(|upper| (BoundValue::Str(upper), false));
                    out.bounds.push(ColumnBound {
                        column: column.name().to_string(),
                        min: Some((BoundValue::Str(prefix), true)),
                        max,
                    });
                }
            }
            return;
        }
        // col [NOT] IN (l1, l2, ...): NULL IN (...) is NULL either way when
        // the list is all non-null literals; the non-negated list also
        // folds to an inclusive [min, max] bound
        if let Some(in_list) = predicate.downcast_ref::<phys::InListExpr>() {
            let Some(column) = in_list.expr().downcast_ref::<phys::Column>() else {
                return;
            };
            let literals: Option<Vec<BoundValue>> = in_list
                .list()
                .iter()
                .map(|item| {
                    item.downcast_ref::<phys::Literal>()
                        .filter(|l| non_null_literal(l))
                        .and_then(|l| literal_value(l.value()))
                })
                .collect();
            let Some(values) = literals else {
                return; // non-literal or NULL member: fail-open
            };
            if values.is_empty() {
                return;
            }
            out.reject_null(column.name());
            if in_list.negated() {
                return; // NOT IN rejects NULL but bounds nothing
            }
            if let Ok(field) = schema.field_with_name(column.name())
                && values
                    .iter()
                    .all(|v| value_matches_type(v, field.data_type()))
                && let (Some(min), Some(max)) = (
                    values.iter().cloned().reduce(|a, b| bound_min(a, b)),
                    values.iter().cloned().reduce(|a, b| bound_max(a, b)),
                )
            {
                out.bounds.push(ColumnBound {
                    column: column.name().to_string(),
                    min: Some((min, true)),
                    max: Some((max, true)),
                });
            }
            return;
        }
        // col IS NOT NULL: rejects NULL by definition
        if let Some(is_not_null) = predicate.downcast_ref::<phys::IsNotNullExpr>() {
            if let Some(column) = is_not_null.arg().downcast_ref::<phys::Column>() {
                out.reject_null(column.name());
            }
            return;
        }
        // str_match/match_field/fuzzy_match/re_match/re_not_match(col, 'value'): the arrow string
        // kernels propagate NULL input to a non-true output
        if let Some(udf) = predicate.downcast_ref::<ScalarFunctionExpr>() {
            use crate::datafusion::udf::{
                FUZZY_MATCH_UDF_NAME, MATCH_FIELD_IGNORE_CASE_UDF_NAME, MATCH_FIELD_UDF_NAME,
                REGEX_MATCH_UDF_NAME, REGEX_NOT_MATCH_UDF_NAME, STR_MATCH_UDF_IGNORE_CASE_NAME,
                STR_MATCH_UDF_NAME,
            };
            let null_rejecting = matches!(
                udf.name(),
                STR_MATCH_UDF_NAME
                    | STR_MATCH_UDF_IGNORE_CASE_NAME
                    | MATCH_FIELD_UDF_NAME
                    | MATCH_FIELD_IGNORE_CASE_UDF_NAME
                    | FUZZY_MATCH_UDF_NAME
                    | REGEX_MATCH_UDF_NAME
                    | REGEX_NOT_MATCH_UDF_NAME
            );
            if null_rejecting
                && let Some(column) = udf
                    .args()
                    .first()
                    .and_then(|a| unwrap_string_column(a, schema))
            {
                out.reject_null(column.name());
                if matches!(
                    udf.name(),
                    STR_MATCH_UDF_NAME | STR_MATCH_UDF_IGNORE_CASE_NAME
                ) && let Ok(field) = schema.field_with_name(column.name())
                    && pruning::string_type(field.data_type())
                    && let Some(literal) = udf
                        .args()
                        .get(1)
                        .and_then(|a| a.downcast_ref::<phys::Literal>())
                    && let Some(needle) = pruning::string_literal(literal.value())
                {
                    out.push_str_predicate(
                        column.name(),
                        needle.to_string(),
                        udf.name() == STR_MATCH_UDF_IGNORE_CASE_NAME,
                    );
                } else if matches!(
                    udf.name(),
                    REGEX_MATCH_UDF_NAME | REGEX_NOT_MATCH_UDF_NAME
                ) && let Ok(field) = schema.field_with_name(column.name())
                    && pruning::string_type(field.data_type())
                    && let Some(literal) = udf
                        .args()
                        .get(1)
                        .and_then(|a| a.downcast_ref::<phys::Literal>())
                    && non_null_literal(literal)
                    && let Some(pattern) = pruning::string_literal(literal.value())
                    && let Some(compiled) =
                        crate::datafusion::udf::regexp_udf::compile_re_match_pattern(pattern)
                {
                    out.push_regex_predicate(
                        column.name(),
                        pattern.to_string(),
                        compiled,
                        udf.name() == REGEX_NOT_MATCH_UDF_NAME,
                    );
                }
            }
        }
        // everything else (IS NULL, IS [NOT] DISTINCT FROM, coalesce, OR,
        // NOT, casts, ...): fail-open — extracted nothing
    }

    /// Total order over same-family bound values (IN-list folding; the
    /// caller has type-gated the family). NaN floats sort last (max) /
    /// first (min) harmlessly — the fold stays conservative.
    fn bound_min(a: BoundValue, b: BoundValue) -> BoundValue {
        if bound_le(&a, &b) { a } else { b }
    }
    fn bound_max(a: BoundValue, b: BoundValue) -> BoundValue {
        if bound_le(&a, &b) { b } else { a }
    }
    fn bound_le(a: &BoundValue, b: &BoundValue) -> bool {
        match (a, b) {
            (BoundValue::I64(a), BoundValue::I64(b)) => a <= b,
            (BoundValue::U64(a), BoundValue::U64(b)) => a <= b,
            (BoundValue::F64(a), BoundValue::F64(b)) => a <= b || b.is_nan(),
            (BoundValue::Str(a), BoundValue::Str(b)) => a <= b,
            _ => true, // mixed families are type-gated out before folding
        }
    }

    /// Inject the extraction into every vix DataSourceExec under `node`,
    /// passing through repartition/coalesce/projection-free nodes only (a
    /// projection can rename columns — stop there).
    fn inject(
        node: Arc<dyn ExecutionPlan>,
        extracted: &Extracted,
    ) -> datafusion::common::Result<Transformed<Arc<dyn ExecutionPlan>>> {
        if let Some(exec) = node.downcast_ref::<DataSourceExec>()
            && let Some(conf) = exec.data_source().downcast_ref::<FileScanConfig>()
        {
            let source: &dyn std::any::Any = conf.file_source.as_ref();
            if let Some(source) = source.downcast_ref::<VixCoreSource>() {
                let mut source = source.clone();
                let mut merged = source.column_bounds.clone();
                merged.extend(extracted.bounds.iter().cloned());
                source.column_bounds = merged;
                // Filtering before an existing scan LIMIT changes its row domain.
                if extracted.late_source.is_some()
                    && conf.limit.is_none()
                    && source.projection.source.iter().all(|projection| {
                        projection
                            .expr
                            .downcast_ref::<Column>()
                            .is_some_and(|column| column.name() == projection.alias)
                    })
                {
                    source.late_source_predicate = extracted.late_source.clone();
                }
                if !extracted.str_predicates.is_empty() && conf.limit.is_none() {
                    for pred in &extracted.str_predicates {
                        if !source
                            .str_predicates
                            .iter()
                            .any(|existing| existing.is_same_predicate(pred))
                        {
                            source.str_predicates.push(pred.clone());
                        }
                    }
                }
                for column in &extracted.null_rejected {
                    if !source.null_rejected_columns.iter().any(|c| c == column) {
                        source.null_rejected_columns.push(column.clone());
                    }
                }
                let mut conf = conf.clone();
                conf.file_source = Arc::new(source);
                return Ok(Transformed::yes(DataSourceExec::from_data_source(conf)));
            }
            return Ok(Transformed::no(node));
        }
        let passthrough = node.downcast_ref::<RepartitionExec>().is_some();
        if !passthrough {
            return Ok(Transformed::no(node));
        }
        let mut changed = false;
        let children: Vec<Arc<dyn ExecutionPlan>> = node
            .children()
            .into_iter()
            .map(|child| {
                inject(Arc::clone(child), extracted).map(|t| {
                    changed |= t.transformed;
                    t.data
                })
            })
            .collect::<datafusion::common::Result<_>>()?;
        if changed {
            Ok(Transformed::yes(node.replace_children(
                children,
                datafusion::physical_plan::execution_plan::ReplaceChildrenOptions::new(
                    datafusion::physical_plan::execution_plan::ChildrenPropertiesMode::Recompute,
                ),
            )?))
        } else {
            Ok(Transformed::no(node))
        }
    }

    plan.transform_down(|node| {
        let Some(filter) = node.downcast_ref::<FilterExec>() else {
            return Ok(Transformed::no(node));
        };
        let mut extracted = Extracted::default();
        extract(
            filter.predicate(),
            &filter.input().schema(),
            &mut extracted,
            equal_or_enabled,
            like_prefix_enabled,
        );
        if late_source_enabled {
            extracted.late_source =
                LateSourcePredicate::try_new(filter.predicate(), &filter.input().schema())?;
        }
        // the null-rejection walk also crosses OR (intersection semantics),
        // catching the IN-list shapes the planner rewrites to `=` OR-chains
        let mut or_aware = Extracted::default();
        null_rejected_of(filter.predicate(), &mut or_aware);
        for column in or_aware.null_rejected {
            extracted.reject_null(&column);
        }
        if extracted.bounds.is_empty()
            && extracted.null_rejected.is_empty()
            && extracted.str_predicates.is_empty()
            && extracted.late_source.is_none()
        {
            return Ok(Transformed::no(node));
        }
        let injected = inject(Arc::clone(filter.input()), &extracted)?;
        if !injected.transformed {
            log::debug!(
                "vix scan pruning: {} bound(s) / {} null-rejected column(s) extracted but no \
                 vix scan adjacent",
                extracted.bounds.len(),
                extracted.null_rejected.len(),
            );
            return Ok(Transformed::no(node));
        }
        log::info!(
            "vix scan pruning: injected {} bound(s), {} null-rejected column(s)",
            extracted.bounds.len(),
            extracted.null_rejected.len(),
        );
        log::debug!(
            "vix scan pruning details: bounds {:?}, null-rejected {:?}",
            extracted.bounds,
            extracted.null_rejected,
        );
        Ok(Transformed::yes(node.replace_children(
            vec![injected.data],
            datafusion::physical_plan::execution_plan::ReplaceChildrenOptions::new(
                datafusion::physical_plan::execution_plan::ChildrenPropertiesMode::Recompute,
            ),
        )?))
    })
    .map(|t| t.data)
}

#[cfg(test)]
mod rc6_tests;

#[cfg(test)]
mod v4_cache_tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use vortex_index::{VixDocsV4, VixV4WriteOptions, VixV4Writer};

    fn make_shared_v4(tag: &str) -> Arc<vortex_index::VixDocsV4Shared> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("msg", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![100, 99, 98])),
                Arc::new(StringArray::from(vec![tag, tag, tag])),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, vec!["{}".to_string(); 3], None).unwrap();
        let bytes = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        VixDocsV4::open(bytes).unwrap().shared()
    }

    #[test]
    fn v4_docs_handle_cache_lru_budget_and_remove() {
        let s1 = make_shared_v4("a");
        let s2 = make_shared_v4("b");
        let s3 = make_shared_v4("c");
        let entry_bytes = s1.retained_bytes().max(4096);
        // Budget holds exactly 2 entries (and each entry <= max_bytes / 2).
        let cache = V4DocsHandleCache::new(entry_bytes * 2);
        cache.put("k1".into(), 100, Arc::clone(&s1));
        cache.put("k2".into(), 200, Arc::clone(&s2));
        assert!(cache.get("k1", 100).is_some()); // bumps k1 as MRU; k2 is now LRU
        // Re-publishing the exact same Arc is a zero-eviction no-op.
        cache.put("k1".into(), 100, Arc::clone(&s1));
        assert!(cache.get("k2", 200).is_some());
        assert!(cache.get("k1", 100).is_some()); // restore k1 as MRU; k2 is LRU
        cache.put("k3".into(), 300, Arc::clone(&s3));
        assert!(cache.get("k2", 200).is_none(), "LRU entry k2 must be evicted");
        assert!(cache.get("k1", 100).is_some(), "MRU entry k1 must survive");
        assert!(cache.get("k3", 300).is_some(), "new entry k3 must be cached");

        cache.remove_by_key("k1");
        assert!(cache.get("k1", 100).is_none(), "remove_by_key must evict k1");

        // Zero-budget cache is a no-op.
        let disabled = V4DocsHandleCache::new(0);
        disabled.put("k1".into(), 100, s1);
        assert!(disabled.get("k1", 100).is_none());

        // Item 6: lazy page_table / source_dir growth on a cached handle refreshes accounted bytes
        // on `get()` and evicts older LRU entries so total memory stays within `max_bytes`.
        let mut wide_fields = vec![Field::new("_timestamp", DataType::Int64, false)];
        let mut wide_cols: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![100i64, 99]))];
        for c in 0..1_200usize {
            wide_fields.push(Field::new(
                format!("kubernetes.labels.pod_template_long_col_{c:04}"),
                DataType::Int64,
                true,
            ));
            wide_cols.push(Arc::new(Int64Array::from(vec![Some(c as i64), None])));
        }
        let big_schema = Arc::new(Schema::new(wide_fields));
        let big_batch = RecordBatch::try_new(Arc::clone(&big_schema), wide_cols).unwrap();
        let mut bw = vortex_index::VixV4Writer::new(
            &big_schema,
            vortex_index::VixV4WriteOptions::default(),
            false,
        )
        .unwrap();
        bw.push_batch(big_batch, vec!["{}".to_string(); 2], None)
            .unwrap();
        let big_bytes = bytes::Bytes::from(bw.finish().unwrap().output.to_bytes().unwrap());
        struct SliceSource(bytes::Bytes);
        impl vortex_index::VixRangeSource for SliceSource {
            fn len(&self) -> u64 {
                self.0.len() as u64
            }
            fn fetch(
                &self,
                range: std::ops::Range<u64>,
            ) -> futures::future::BoxFuture<'static, anyhow::Result<bytes::Bytes>> {
                let s = self.0.slice(range.start as usize..range.end as usize);
                Box::pin(async move { Ok(s) })
            }
        }
        let make_lazy = || {
            let src = Arc::new(SliceSource(big_bytes.clone()));
            let v4 = vortex_index::VixDocsV4::open_ranged(src as _).unwrap();
            (v4.shared(), v4)
        };
        let (lazy_a, v4_a) = make_lazy();
        let (lazy_b, _v4_b) = make_lazy();
        let init_a = lazy_a.retained_bytes().max(4096);
        let init_b = lazy_b.retained_bytes().max(4096);
        // Budget fits BOTH before lazy schema load, but CANNOT fit both once `lazy_a` materializes its 1200-col Schema.
        let tight_budget = init_a + init_b + 64 * 1024;
        let lazy_cache = V4DocsHandleCache::new(tight_budget);
        lazy_cache.put("a".into(), 1, Arc::clone(&lazy_a));
        lazy_cache.put("b".into(), 2, Arc::clone(&lazy_b));
        // Trigger lazy Arrow Schema materialization on `v4_a` (>120 KiB growth).
        let _ = v4_a.schema();
        assert!(
            lazy_a.retained_bytes() > init_a + 32 * 1024,
            "expected >32KiB lazy schema growth: init={init_a}, now={}",
            lazy_a.retained_bytes()
        );
        // Touching `a` refreshes its accounted bytes and evicts `b` to honor `tight_budget`.
        assert!(lazy_cache.get("a", 1).is_some());
        let g = lazy_cache.inner.lock();
        assert!(
            g.total_bytes >= lazy_a.retained_bytes(),
            "cache accounting must reflect lazy growth: total={} vs retained={}",
            g.total_bytes,
            lazy_a.retained_bytes()
        );
        assert!(
            !g.entries.contains_key(&("b".to_string(), 2)),
            "LRU entry `b` must be evicted when `a`'s lazy growth pushes total over budget"
        );
        drop(g);

        // Same-Arc `put()` after lazy growth (e.g. post-scan `preload_page_tables` publish)
        // must ALSO refresh `recorded_bytes` and evict LRU overflow instead of returning early.
        let grown_bytes = lazy_a.retained_bytes();
        let put_budget = grown_bytes * 2 + 4096; // keeps `grown_bytes <= put_budget / 2`
        // Fill the cache close to `put_budget` before `a` grows, with `oldest` at the LRU front.
        let peer_count = (put_budget.saturating_sub(init_a) / init_b).max(2);
        let (put_a, v4_put_a) = make_lazy();
        let put_cache = V4DocsHandleCache::new(put_budget);
        put_cache.put("oldest".into(), 0, make_lazy().0);
        for idx in 1..peer_count {
            put_cache.put(format!("peer-{idx}"), idx as u64, make_lazy().0);
        }
        put_cache.put("a".into(), 999, Arc::clone(&put_a));
        assert!(
            put_cache.inner.lock().entries.contains_key(&("oldest".to_string(), 0)),
            "`oldest` must be resident at the LRU front before `a` grows"
        );
        let _ = v4_put_a.schema();
        assert!(put_a.retained_bytes() <= put_budget / 2);
        put_cache.put("a".into(), 999, Arc::clone(&put_a));
        {
            let g = put_cache.inner.lock();
            assert!(
                g.total_bytes <= put_budget,
                "same-Arc put() must enforce budget after growth: total={} > cap={put_budget}",
                g.total_bytes
            );
            assert!(
                g.entries.contains_key(&("a".to_string(), 999)),
                "updated handle `a` must stay cached when <= max_bytes / 2"
            );
            assert!(
                !g.entries.contains_key(&("oldest".to_string(), 0)),
                "same-Arc put() after growth must evict LRU entry `oldest`"
            );
        }
        // If a cached handle grows past `max_bytes / 2`, re-putting it evicts the stale entry
        // rather than leaving it pinned at its old small `recorded_bytes`.
        let (over_a, v4_over_a) = make_lazy();
        let small_cap = init_a * 2 + 16 * 1024;
        let over_cache = V4DocsHandleCache::new(small_cap);
        over_cache.put("over".into(), 1, Arc::clone(&over_a));
        let _ = v4_over_a.schema();
        assert!(over_a.retained_bytes() > small_cap / 2);
        over_cache.put("over".into(), 1, Arc::clone(&over_a));
        assert!(
            over_cache.get("over", 1).is_none(),
            "handle growing past max_bytes / 2 must be removed on re-put"
        );
    }

    #[test]
    fn pushdown_extracts_re_match_through_utf8view_cast_and_fails_open_on_invalid_regex() {
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
        use datafusion::physical_expr::ScalarFunctionExpr;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::scalar::ScalarValue;
        use crate::datafusion::udf::regexp_udf::{REGEX_MATCH_UDF, REGEX_NOT_MATCH_UDF};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("body", DataType::Utf8View, true),
            Field::new("status", DataType::Int64, true),
        ]));
        let run_inject = |pred: Arc<dyn PhysicalExpr>| -> (Vec<String>, Vec<vortex_index::VixV4StrPredicate>) {
            let src = Arc::new(VixCoreSource::new(Arc::clone(&schema).into(), None));
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), src)
                .with_file_group(FileGroup::default())
                .build();
            let scan = DataSourceExec::from_data_source(cfg);
            let filter: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(pred, scan).unwrap());
            let rewritten = inject_vix_scan_pruning_with_options(filter, false, false).unwrap();
            let ds = rewritten.children()[0].downcast_ref::<DataSourceExec>().unwrap();
            let fc = ds.data_source().downcast_ref::<FileScanConfig>().unwrap();
            let fs_any: &dyn std::any::Any = fc.file_source.as_ref();
            let vs = fs_any.downcast_ref::<VixCoreSource>().unwrap();
            (vs.null_rejected_columns.clone(), vs.str_predicates.clone())
        };
        let body_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("body", 1));
        let cast_body: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(Arc::clone(&body_col), DataType::Utf8, None));

        let mk_udf = |udf: &datafusion::logical_expr::ScalarUDF,
                      col_expr: Arc<dyn PhysicalExpr>,
                      pat: &str|
         -> Arc<dyn PhysicalExpr> {
            Arc::new(ScalarFunctionExpr::new(
                udf.name(),
                Arc::new(udf.clone()),
                vec![col_expr, Arc::new(Literal::new(ScalarValue::Utf8(Some(pat.to_string()))))],
                Arc::new(Field::new("r", DataType::Boolean, true)),
                Arc::new(ConfigOptions::default()),
            ))
        };

        // 1. re_match(CAST(body AS Utf8), 'stream end.*took: [0-9]{4,} ms') -> extracted!
        let pred_match = mk_udf(
            &REGEX_MATCH_UDF,
            Arc::clone(&cast_body),
            "stream end.*took: [0-9]{4,} ms",
        );
        let ext1 = run_inject(pred_match);
        assert_eq!(ext1.0, vec!["body".to_string()]);
        assert_eq!(ext1.1.len(), 1);
        assert_eq!(ext1.1[0].column, "body");
        match &ext1.1[0].matcher {
            vortex_index::VixV4StrMatch::Regex { pattern, negated, regex } => {
                assert_eq!(pattern, "stream end.*took: [0-9]{4,} ms");
                assert!(!negated);
                assert!(regex.is_match("flight->search: stream end, is_super: false, took: 5432 ms"));
                assert!(!regex.is_match("flight->search: stream end, is_super: false, took: 120 ms"));
            }
            other => panic!("expected Regex matcher, got {other:?}"),
        }

        // 2. re_not_match(body, 'foo\\:bar') -> Go escape cleaned & negated=true!
        let pred_not = mk_udf(&REGEX_NOT_MATCH_UDF, Arc::clone(&body_col), r"foo\:bar");
        let ext2 = run_inject(pred_not);
        assert_eq!(ext2.1.len(), 1);
        match &ext2.1[0].matcher {
            vortex_index::VixV4StrMatch::Regex { negated, regex, .. } => {
                assert!(*negated);
                assert!(regex.is_match("xx foo:bar yy"));
            }
            other => panic!("expected Regex matcher, got {other:?}"),
        }

        // 3. Invalid regex fails open (0 str_predicates so DataFusion surfaces the syntax error).
        let pred_bad = mk_udf(&REGEX_MATCH_UDF, Arc::clone(&cast_body), "[unclosed");
        let ext3 = run_inject(pred_bad);
        assert!(ext3.1.is_empty());

        // 4. Lossy cast from Int64 -> Utf8 must NOT be unwrapped!
        let cast_int: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            Arc::new(Column::new("status", 2)),
            DataType::Utf8,
            None,
        ));
        let pred_int = mk_udf(&REGEX_MATCH_UDF, cast_int, "50[0-9]");
        let ext4 = run_inject(pred_int);
        assert!(ext4.1.is_empty());
        assert!(ext4.0.is_empty());
    }
}
