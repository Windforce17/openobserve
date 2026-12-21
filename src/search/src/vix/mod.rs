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

//! `.vix` inverted-index read path.
//!
//! [`vix_search`] filters a file list through the per-file `.vix` indexes:
//! it opens each core file with [`vortex_index::VixReader`], evaluates the
//! [`IndexCondition`] into a per-row bitmap and attaches it to the [`FileKey`]
//! as a [`FileSelection`]. Files without a usable index (missing fields
//! skipped, partial fields, errors) keep the DataFusion filter
//! (`is_add_filter_back = true`).
//!
//! How the object is read is governed by `ZO_VIX_READ_MODE`
//! ([`source::VixReadMode`]):
//! - `ranged` (default): the reader fetches the puffin footer, the small dictionary DIRECTORY and
//!   only the FST-cell/postings/docs chunks the query touches, through the range-capable cache
//!   ladder (memory → disk → remote range GETs). Parsed readers are memoized in
//!   [`reader_cache::GLOBAL_CACHE`] and keep their lazily loaded FST cells, so hot files skip even
//!   the tail fetch. Optional whole-sidecar warming is admitted only after a result-cache miss and
//!   chosen sidecar use; native-only and exact metadata answers do not launch unrelated
//!   whole-sidecar downloads.
//! - `cached`: the whole object is downloaded through the file cache ladder and opened in memory
//!   (pre-F2 behavior).
//!
//! When an [`IndexOptimizeMode`] is set, the per-file evaluation instead runs
//! the matching aggregation fast path over the docs-blob columns (see
//! [`collect`]) and the per-file results merge exactly like the aggregate
//! semantics ([`MultiResultBuilder`]); SimpleSelect narrows the file list to
//! the exact global top-N rows via the [`pruner`]. Unfiltered full-range
//! single-field TopN/Distinct try complete term-dictionary counts first,
//! then stored columns; unsupported files retain the precise SQL scan.
//!
//! Only core data files (ending in `.vix`) enter this path. Their optional
//! `.vxi` sidecar supplies term indexes; indexless core files can still serve
//! query shapes that need only native docs columns, file metadata, or zones.
//! Legacy `.parquet`/`.vortex` files remain on the DataFusion scan path.
//!
//! Per-file opening and evaluation form one owned, bounded pipeline: one
//! continuous sliding window over the ordered file list, fed best-first for
//! `SimpleSelect` so its pruner can drop every file the window has not
//! answered once the limit is satisfied. Ready files run without waiting for
//! unrelated cold files. Process-wide execution and byte admission bound
//! concurrent followers; operation-owned cancellation and accounting remain
//! separate from shared immutable readers.

mod absent_or;
mod aggregate_reject;
pub mod cache;
#[cfg(test)]
mod cold_histogram_tests;
mod collect;
#[cfg(test)]
mod dispatch_bench;
#[cfg(test)]
mod docs_eq_batch_tests;
#[cfg(test)]
mod empty_topn_tests;
#[cfg(test)]
mod query_regressions;
#[cfg(test)]
mod rc4_regressions;

mod layout_memory;
mod partition;
mod pruner;
pub mod reader_cache;
mod residual;
mod result;
pub mod source;

use std::{
    collections::{BTreeSet, HashSet},
    panic::AssertUnwindSafe,
    sync::Arc,
};

use arrow::buffer::BooleanBuffer;
pub use collect::{histogram_bucket, histogram_range_bucket};
use config::{
    cluster::LOCAL_NODE,
    get_config,
    meta::{
        inverted_index::IndexOptimizeMode,
        search::ScanStats,
        stream::{FileKey, FileSelection, NativePredicateStrategy, RowIdBitmap, StreamType},
    },
    metrics::{self, QUERY_PARQUET_CACHE_RATIO_NODE},
    utils::size::bytes_to_human_readable,
};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use hashbrown::HashMap;
use infra::{cache::file_data, errors::Error};
use itertools::Itertools;
pub use result::{MinMaxValue, MultiResult, MultiResultBuilder, SkipReason, VixSearchResult};
use vortex_index::{VixDocs, VixRangeSource, VixReader};

use self::{
    cache::{self as vix_result_cache, CacheEntry},
    partition::order_vix_files,
    source::{LadderRangeSource, VixReadMode, vix_read_mode},
};
use crate::{
    file_cache::{
        CacheMissPolicy, cache_files_with_policy, calc_target_partitions, warm_cache_type,
        warm_used_sidecar,
    },
    index::{FieldCap, IndexCondition},
    inspector::{SearchInspectorFieldsBuilder, search_inspector_fields},
    types::QueryParams,
};

fn fully_covered_file_histogram_bucket(
    file: &FileKey,
    fully_covered: bool,
    mode: Option<&IndexOptimizeMode>,
) -> anyhow::Result<Option<usize>> {
    let Some(IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, num_buckets, ts_offset)) =
        mode
    else {
        return Ok(None);
    };
    if !fully_covered {
        return Ok(None);
    }
    histogram_range_bucket(
        file.meta.min_ts,
        file.meta.max_ts,
        *min_value,
        *bucket_width,
        *num_buckets,
        *ts_offset,
    )
}

fn fold_metadata_histogram(
    files: &mut HashMap<String, FileKey>,
    time_range: (i64, i64),
    index_condition: &Option<IndexCondition>,
    idx_optimize_mode: &Option<IndexOptimizeMode>,
) -> Result<(Option<Vec<u64>>, usize), Error> {
    let Some(condition) = index_condition.as_ref() else {
        return Ok((None, 0));
    };
    let Some(IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, num_buckets, ts_offset)) =
        idx_optimize_mode.as_ref()
    else {
        return Ok((None, 0));
    };
    if !condition.is_condition_all() {
        return Ok((None, 0));
    }

    let mut histogram = vec![0u64; *num_buckets];
    let mut answered = Vec::new();
    for (key, file) in files.iter() {
        let file_in_range = time_range == (0, 0)
            || (file.meta.min_ts >= time_range.0 && file.meta.max_ts < time_range.1);
        if !is_core_file(&file.key) || !file_in_range || file.meta.records < 0 {
            continue;
        }
        let bucket = histogram_range_bucket(
            file.meta.min_ts,
            file.meta.max_ts,
            *min_value,
            *bucket_width,
            *num_buckets,
            *ts_offset,
        )
        .map_err(|error| {
            Error::Message(format!(
                "metadata histogram bucket calculation failed for {}: {error:#}",
                file.key
            ))
        })?;
        let Some(bucket) = bucket else {
            continue;
        };
        let rows = u64::try_from(file.meta.records)
            .map_err(|_| Error::Message(format!("negative file row count for {}", file.key)))?;
        histogram[bucket] = histogram[bucket].checked_add(rows).ok_or_else(|| {
            Error::Message("metadata histogram bucket count overflowed u64".to_string())
        })?;
        answered.push(key.clone());
    }
    for key in &answered {
        files.remove(key);
    }
    Ok((Some(histogram), answered.len()))
}

/// Filter file list using the vix inverted index.
///
/// Contract on return: `file_list` holds exactly the files the index could
/// NOT answer — they must be scanned (with the filter re-applied when
/// `is_add_filter_back` is true). Under an aggregate [`IndexOptimizeMode`]
/// a fully-answered file is REMOVED from the list and its contribution
/// lives in the returned [`MultiResult`]; per-file failures (partial
/// fields, missing docs columns, IO errors after one retry, skipped
/// conditions) leave the file in the list — the caller degrades those to
/// the scan branch so a per-file condition never fails the whole query and
/// partial aggregates are impossible. A PANICKED evaluation task is not a
/// per-file condition: the remaining files are restored and an `Err` is
/// returned (both callers fail loudly).
#[tracing::instrument(name = "service:search:grpc:storage:vix_search", skip_all)]
pub async fn vix_search(
    query: Arc<QueryParams>,
    file_list: &mut Vec<FileKey>,
    index_condition: Option<IndexCondition>,
    idx_optimize_mode: Option<IndexOptimizeMode>,
) -> Result<(usize, bool, MultiResult), Error> {
    let start = std::time::Instant::now();
    let cfg = get_config();
    let trace_id = &query.trace_id;
    let read_mode = vix_read_mode();

    // Cache the corresponding index files
    let mut scan_stats = ScanStats::new();
    let mut file_list_map = file_list
        .drain(..)
        .map(|f| (f.key.clone(), f))
        .collect::<HashMap<_, _>>();
    // #27: a SimpleSelect over condition-ALL bounds its winners from
    // file_list metadata alone — files that provably cannot reach the
    // top-`limit` are dropped before they are cached, opened, or scanned
    // (zero index fetches for them).
    if let Some(IndexOptimizeMode::SimpleSelect(limit, ascend)) = &idx_optimize_mode
        && *limit > 0
        && index_condition
            .as_ref()
            .is_some_and(|condition| condition.is_condition_all())
    {
        pruner::metadata_preprune(
            trace_id,
            &mut file_list_map,
            *limit,
            *ascend,
            query.time_range,
        );
    }
    // Fold metadata-answerable ALL-histogram files as one bounded counter
    // vector before constructing per-file futures. This is the dominant hot
    // L0 shape and avoids thousands of task/result-vector allocations.
    let (metadata_histogram, metadata_answered) = fold_metadata_histogram(
        &mut file_list_map,
        query.time_range,
        &index_condition,
        &idx_optimize_mode,
    )?;
    if metadata_answered > 0 {
        log::info!(
            "[trace_id {trace_id}] search->vix: metadata histogram answered {metadata_answered} files without object reads"
        );
    }
    // Sidecar-backed core files always reach VIX evaluation. Indexless core
    // files are also exact for the native equality select/histogram/count
    // shapes and for a WHERE-less histogram or count: Condition::All needs
    // no term index, and the reader folds its data-file zone table. Legacy
    // parquet/vortex files stay on the ordinary DataFusion path.
    let single_equality = index_condition
        .as_ref()
        .is_some_and(|condition| condition.single_equal_term().is_some());
    let native_docs_exact = index_condition
        .as_ref()
        .is_some_and(|condition| compile_v4_docs_condition(condition, false).is_some());
    let native_docs_general = idx_optimize_mode.is_none()
        && index_condition
            .as_ref()
            .is_some_and(|condition| compile_v4_docs_condition(condition, true).is_some());
    let condition_all = index_condition
        .as_ref()
        .is_some_and(IndexCondition::is_condition_all);
    // Keep `native_simple_select`/`native_histogram`/`native_count` strictly bound
    // to `single_equality` so indexed-file projected-cost bail-out and concurrency
    // heuristics remain unchanged; generalized v4 docs pushdown applies only via
    // `data_only_capable` for index-less (`index_size == 0`) files.
    let native_simple_select = single_equality
        && matches!(
            &idx_optimize_mode,
            Some(IndexOptimizeMode::SimpleSelect(limit, _)) if *limit > 0
        );
    let native_histogram = single_equality
        && matches!(
            &idx_optimize_mode,
            Some(IndexOptimizeMode::SimpleHistogram(..))
        );
    let native_count = single_equality
        && matches!(&idx_optimize_mode, Some(IndexOptimizeMode::SimpleCount));
    let all_histogram = condition_all
        && matches!(
            &idx_optimize_mode,
            Some(IndexOptimizeMode::SimpleHistogram(..))
        );
    // Unfiltered histogram AND count evaluate from the data object alone
    // (row_count, zone table, docs `_timestamp` chunks); grouped ALL keeps
    // the sidecar for exact one-bucket value counts.
    let data_only_all_aggregate = all_histogram
        || (condition_all && matches!(&idx_optimize_mode, Some(IndexOptimizeMode::SimpleCount)));
    let data_only_capable = native_simple_select
        || native_histogram
        || native_count
        || (native_docs_exact && docs_equality_mode(idx_optimize_mode.as_ref()))
        || native_docs_general
        || data_only_all_aggregate;
    let mut eval_files = file_list_map
        .values()
        .filter(|file| is_core_file(&file.key) && (file.meta.index_size > 0 || data_only_capable))
        .cloned()
        .collect_vec();
    // Evaluate in a DETERMINISTIC but time-MIXED order: by a fixed hash of
    // the key, not the map's per-query random order and not time order.
    // Deterministic, because the reader cache admits by reuse distance: a
    // scan repeated over more files than fit keeps a stable subset only if
    // every pass visits the files in the same order - a random order turns
    // each pass's reuse distances into noise and churned a quarter of the
    // resident set per pass (prod 2026-10-01 `.192`: 17 % hits on repeated
    // 7 d traces counts; ordered `.193`/`.194`: 55 % / 40 %). Time-mixed,
    // because the skip-rate bail-out below judges the whole condition from
    // the first `eval_concurrency` files: in hour order that sample is one
    // hour, and a service absent from the window's oldest hour sent 6.8k
    // files to the scan branch (`.194`: a 7 d count took 90-98 s instead of
    // ~20). The window still evaluates `eval_concurrency` files at a time.
    eval_files.sort_unstable_by_key(|file| evaluation_order_key(&file.key));
    if native_histogram {
        let mut one_bucket_files = 0usize;
        for file in &eval_files {
            let fully_covered =
                file.meta.min_ts >= query.time_range.0 && file.meta.max_ts < query.time_range.1;
            let bucket = fully_covered_file_histogram_bucket(
                file,
                fully_covered,
                idx_optimize_mode.as_ref(),
            )
            .map_err(|error| {
                Error::Message(format!(
                    "native histogram bucket calculation failed for {}: {error:#}",
                    file.key
                ))
            })?;
            one_bucket_files += usize::from(bucket.is_some());
        }
        log::info!(
            "[trace_id {trace_id}] search->vix: native histogram one-bucket files: {one_bucket_files} of {}",
            eval_files.len(),
        );
    }
    // Probe sidecars only for evaluations that can use them.
    let index_files = eval_files
        .iter()
        .filter(|file| file.meta.index_size > 0 && !data_only_all_aggregate)
        .cloned()
        .collect_vec();
    scan_stats.compressed_size = index_files.iter().map(|file| file.meta.index_size).sum();
    scan_stats.querier_files = index_files.len() as i64;
    // v3 split: the INDEX object is the `.vxi` sidecar (its exact size is
    // the row's index_size); the data object is enqueued by the scan-side
    // cache step for the files that survive pruning.
    let index_cache_entries = index_files
        .iter()
        .filter_map(|f| {
            config::vix_sidecar_key(&f.key, f.meta.index_generation).map(|sidecar| {
                (
                    f.id,
                    f.account.clone(),
                    sidecar,
                    f.meta.index_size,
                    f.meta.max_ts,
                    f.meta.records,
                )
            })
        })
        .collect_vec();
    // Probe once for accounting and access choice. Admissions happen only
    // after an exact-result miss and a successful sidecar evaluation.
    let warm_cache = if idx_optimize_mode
        .as_ref()
        .is_some_and(|mode| !matches!(mode, IndexOptimizeMode::SimpleSelect(..)))
    {
        file_data::CacheType::None
    } else {
        warm_cache_type(scan_stats.compressed_size)
    };
    let (_, cache_hits, cache_misses) = cache_files_with_policy(
        &query.trace_id,
        &index_cache_entries
            .iter()
            .map(|(id, account, key, size, max_ts, records)| {
                (*id, account, key, *size, *max_ts, *records)
            })
            .collect_vec(),
        &mut scan_stats,
        "index",
        CacheMissPolicy::CheckOnly,
    )
    .await;

    // report cache hit and miss metrics
    metrics::QUERY_DISK_CACHE_HIT_COUNT
        .with_label_values(&[query.org_id.as_str(), query.stream_type.as_str(), "index"])
        .inc_by(cache_hits);
    metrics::QUERY_DISK_CACHE_MISS_COUNT
        .with_label_values(&[query.org_id.as_str(), query.stream_type.as_str(), "index"])
        .inc_by(cache_misses);
    // `cache_files` has already checked every sidecar. Preserve that
    // query-wide fact so an equality histogram can prefer the much smaller
    // term-postings path when all sidecars are local, without repeating a
    // cache-index lookup for every file.
    let all_index_sidecars_cached =
        index_cache_entries.len() == index_files.len() && cache_misses == 0;
    let sidecar_access = SidecarAccess {
        all_cached: all_index_sidecars_cached,
        warm_cache,
    };

    let cached_ratio = if scan_stats.querier_files == 0 {
        0.0
    } else {
        (scan_stats.querier_memory_cached_files + scan_stats.querier_disk_cached_files) as f64
            / scan_stats.querier_files as f64
    };

    let download_msg = "";
    log::info!(
        "{}",
        search_inspector_fields(
            format!(
                "[trace_id {trace_id}] search->vix: stream {}/{}/{}, load vix index files {}, index size: {}, memory cached {}, disk cached {}, cached ratio {}%,{download_msg} took: {} ms",
                query.org_id,
                query.stream_type,
                query.stream_name,
                scan_stats.querier_files,
                bytes_to_human_readable(scan_stats.compressed_size as f64),
                scan_stats.querier_memory_cached_files,
                scan_stats.querier_disk_cached_files,
                (cached_ratio * 100.0) as usize,
                start.elapsed().as_millis()
            ),
            SearchInspectorFieldsBuilder::new()
                .trace_id(query.trace_id.to_string())
                .node_name(LOCAL_NODE.name.clone())
                .component("vix load files".to_string())
                .search_role("follower".to_string())
                .duration(start.elapsed().as_millis() as usize)
                .desc(format!(
                    "load vix index files {}, memory cached {}, disk cached {}",
                    scan_stats.querier_files,
                    scan_stats.querier_memory_cached_files,
                    scan_stats.querier_disk_cached_files,
                ))
                .build()
        )
    );

    if scan_stats.querier_files > 0 {
        QUERY_PARQUET_CACHE_RATIO_NODE
            .with_label_values(&[&query.org_id, &StreamType::Index.to_string()])
            .observe(cached_ratio);
    }

    let target_partitions =
        calc_target_partitions(cfg.limit.cpu_num, cfg.limit.query_thread_num, cached_ratio);
    // Remote-cold readers stay on the conservative per-query cap: otherwise
    // five followers can multiply one histogram into an S3 request storm.
    // A fully local equality histogram is disk/CPU bound and already sits
    // behind the node-wide fetch gate, so let it use that larger concurrency.
    let eval_concurrency = if native_histogram && all_index_sidecars_cached {
        cfg.limit
            .vix_search_concurrency
            .max(cfg.common.vix_fetch_concurrency)
            .max(1)
    } else {
        cfg.limit.vix_search_concurrency.max(1)
    };

    log::info!(
        "[trace_id {trace_id}] search->vix: session target_partitions: {target_partitions}, eval_concurrency: {eval_concurrency}",
    );

    let search_start = std::time::Instant::now();
    let mut is_add_filter_back = file_list_map.len() != eval_files.len();
    if is_add_filter_back {
        log::info!(
            "[trace_id {trace_id}] search->vix: {} of {} files cannot produce exact vix candidates, the filter will be added back to datafusion for them",
            file_list_map.len() - eval_files.len(),
            file_list_map.len(),
        );
    }
    let time_range = query.time_range;
    // The evaluation order is best-first for the timestamp-ordered LIMIT
    // shape (`SimpleSelect`): the driver opens files in this order through
    // one continuous sliding window, and the pruner's early stop drops
    // everything not yet answered once the limit is satisfied. Every other
    // mode needs all files and keeps the deterministic hash order (the
    // skip-rate bail-out samples it).
    let simple_select_pruning = matches!(
        &idx_optimize_mode,
        Some(IndexOptimizeMode::SimpleSelect(limit, _)) if *limit > 0
    );
    let index_parquet_files = order_vix_files(eval_files, &idx_optimize_mode);

    // Every read is attributed to its active operation, including reads from
    // shared readers created by an earlier query.
    let fetch_stats = Arc::new(source::FetchStats::default());
    let operation = source::ReadOperation::new(Arc::clone(&fetch_stats), None);
    let _operation_owner = operation.owner_guard();
    let mut completed_file_bytes = 0u64;
    let mut completed_files = 0usize;

    let mut result_builder = MultiResultBuilder::new(&idx_optimize_mode, &index_parquet_files);
    if let Some(histogram) = metadata_histogram {
        result_builder.add_histogram(histogram);
    }
    // The sliding-window cap: SimpleSelect keeps the ramp that bounds
    // speculative reads (64, 128, 256, ... doublings), every other mode
    // runs at the full evaluation concurrency from the start.
    let staged_topn = cfg.limit.vix_agg_staged_probe_enabled
        && matches!(idx_optimize_mode, Some(IndexOptimizeMode::SimpleTopN(..)));
    let broad_dict_simple_select = simple_select_pruning
        && index_condition
            .as_ref()
            .is_some_and(index_condition_needs_broad_dict_scan);
    let evaluation_window = |completed, cap| {
        if staged_topn {
            aggregate_window_for(completed, cap)
        } else if broad_dict_simple_select {
            broad_select_window_for(completed, cap)
        } else {
            window_for(simple_select_pruning, completed, cap)
        }
    };
    let window_cap = if simple_select_pruning {
        eval_concurrency.max(64)
    } else {
        eval_concurrency
    };
    log::info!(
        "[trace_id {trace_id}] search->vix: target_partitions: {target_partitions}, files: {}, window: {}..{window_cap}",
        index_parquet_files.len(),
        evaluation_window(0, window_cap),
    );

    // Projected-cost bail-out for optimize-mode evaluations: a
    // low-selectivity condition (a service filter matching a large share of
    // rows) fetches dict cells + fat postings + timestamp chunks per file —
    // costlier than the columnar scan it is meant to beat. After a sample of
    // files, project the total fetch volume; past the cap, stop evaluating
    // and hand every not-yet-answered file to the scan branch (their exact
    // per-file answers already collected stay used — the optimize exec merges
    // index answers with scanned files). Files already answered are exact,
    // so bailing mid-flight never double-counts.
    let bail_bytes_cap = cfg.common.vix_eval_bail_bytes as u64;
    let eval_bail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let files_total: usize = index_parquet_files.len();
    let mut routes = RouteTally::new(&query.trace_id, files_total);
    let mut files_evaluated: usize = 0;
    // Whole-file skip accounting, QUERY-scoped (#32 — this used to reset per
    // file group, so a fleet of files each skipping after a costly open was
    // rediscovered group after group: the prod incident burned 122-167s per
    // follower opening ~1531 files that all bailed). Counts nameless
    // Skipped results AND per-file AllConditionsSkipped errors.
    let mut files_skipped: usize = 0;
    // Files handed to the scan branch, by reason, in every mode — one
    // summary line per follower (the per-file lines stay at debug) and
    // `vix_fast_path_fallback_total`.
    let mut fallbacks = FallbackTally::default();
    // the densities that were really measured, for the give-up log line
    let mut measured_density = MeasuredDensity::default();
    // The scan alternative the bail hands files to is not free: it reads the
    // needed data columns of every remaining file AND (post per-file
    // fallback) re-applies the condition on them. Bailing is only a win when
    // the projected index cost exceeds what the scan would read — estimated
    // as a fraction of the window's compressed bytes. The flat cap stays as
    // the floor so tiny windows keep the old behavior.
    // (Measured miss without this: a broad-term 12h histogram projected
    // 1.07 GB of index fetches, tripped the flat 512 MB cap, and pushed ~900
    // files to a ~2.4 GB-per-part scan — 2.6s instead of ~1.2s index-only.)
    let window_compressed_bytes: u64 = file_list_map
        .values()
        .map(|file| file.meta.compressed_size.max(0) as u64)
        .sum();
    let bail_threshold = eval_bail_threshold(bail_bytes_cap, window_compressed_bytes);
    // One evaluating query against the node's slots for the whole fan-out.
    let fair_share = source::FairShare::enter();

    // One continuous sliding window over the ordered file list: a file is
    // fed into `pending` while the window has room, and every completion
    // runs the per-result body below. SimpleSelect keeps the ramp that
    // bounds speculative reads (the first 64 keep the common one-file
    // answer from paying extra opens); the former barrier waves are what
    // idled the evaluation slots waiting for each wave's slowest cold
    // open (prod 7-day point lookup: 150 waves of 64 files against 256
    // slots, ~250 ms of S3 latency each).
    let mut pending = FuturesUnordered::new();
    // ordered positions of the futures currently inside `pending`
    let mut in_flight: BTreeSet<usize> = BTreeSet::new();
    // the position after the last file handed to the window
    let mut next_position = 0usize;
    'window: loop {
        while in_flight.len() < evaluation_window(completed_files, window_cap)
            && next_position < index_parquet_files.len()
        {
            let position = next_position;
            next_position += 1;
            in_flight.insert(position);
            let file = &index_parquet_files[position];
            // Opening and evaluation share a bounded per-file future: completed
            // opens need not wait for unrelated cold files. Each file's counters
            // are sampled only after it finishes, excluding unfinished lookahead.
            let task = {
                let trace_id = query.trace_id.to_string();
                let index_condition_clone = index_condition.clone();
                let idx_optimize_rule_clone = idx_optimize_mode.clone();
                let full_text_fields = query.full_text_fields.as_deref();
                let file_stats = Arc::new(source::FetchStats::default());
                let file_operation = operation.for_file(Arc::clone(&file_stats));
                let eval_bail = Arc::clone(&eval_bail);
                let fair_share = Arc::clone(&fair_share);
                async move {
                    let outcome = AssertUnwindSafe(async {
                        if file_operation.is_cancelled() {
                            return Err(vortex_index::VixError::Cancelled.into());
                        }
                        if eval_bail.load(std::sync::atomic::Ordering::Relaxed) {
                            return Ok((
                                file.key.clone(),
                                VixSearchResult::Skipped(SkipReason::BailedOut),
                                true,
                            ));
                        }
                        // Hold one of this query's fair-share slots for the whole
                        // open + evaluation, so a query never pins more of the
                        // node's evaluation slots than its share.
                        let _fair_slot = fair_share.admit().await;
                        let mut ret = search_vix_index(&trace_id,
                        time_range,
                        index_condition_clone.clone(),
                        idx_optimize_rule_clone.clone(),
                        &file,
                        read_mode,
                        sidecar_access,
                        &file_operation, full_text_fields)
                        .await;
                        if let Err(error) = &ret
                            && !file_operation.is_cancelled()
                            && !is_cancelled_read(error)
                            && !requires_exact_scan(error)
                            && error.downcast_ref::<crate::index::AllConditionsSkipped>().is_none()
                            && !infra::storage::is_not_found_error(error)
                        {
                            log::warn!(
                                "[trace_id {trace_id}] search->vix: retrying file {} after error: {error:?}",
                                file.key,
                            );
                            ret = search_vix_index(&trace_id,
                            time_range,
                            index_condition_clone,
                            idx_optimize_rule_clone,
                            &file,
                            read_mode,
                            sidecar_access,
                            &file_operation, full_text_fields)
                            .await;
                        }
                        if file_operation.is_cancelled() {
                            return Err(vortex_index::VixError::Cancelled.into());
                        }
                        ret
                    })
                    .catch_unwind()
                    .await;
                    let route = *file_stats.route.lock();
                    (
                        position,
                        outcome,
                        file_stats.bytes.load(std::sync::atomic::Ordering::Relaxed),
                        route,
                    )
                }
            };
            pending.push(task);
        }

        let Some((position, outcome, file_bytes, route)) = pending.next().await else {
            break 'window;
        };
        in_flight.remove(&position);
        let evaluated_file = &index_parquet_files[position].key;
        completed_files += 1;
        // whether this file came back as a whole-file skip
        let mut skipped_whole_file = false;
        'file: {
            completed_file_bytes = completed_file_bytes.saturating_add(file_bytes);
            let result = match outcome {
                Ok(result) => result,
                Err(payload) => {
                    // A panicked eval future is not a per-file condition:
                    // restore the remaining files and fail loudly.
                    let panic_message = payload
                        .downcast_ref::<&str>()
                        .map(|message| (*message).to_owned())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "non-string panic payload".to_string());
                    let took = start.elapsed().as_millis() as usize;
                    log::error!(
                        "[trace_id {trace_id}] search->vix: index evaluation panicked: {panic_message}, took: {took} ms",
                    );
                    file_list.extend(file_list_map.into_values());
                    return Err(Error::Message(format!(
                        "vix index evaluation panicked: {panic_message}"
                    )));
                }
            };
            if operation.is_cancelled() || result.as_ref().err().is_some_and(is_cancelled_read) {
                file_list.extend(file_list_map.into_values());
                return Err(Error::Message("VIX query cancelled".to_string()));
            }
            routes.record(route, &result);
            // Each result corresponds to a file in the file list
            match result {
                Ok((file_name, result, has_skipped_conditions)) => {
                    // when has_skipped_conditions is true, we should add filter back to datafusion,
                    // because the index result is not accurate
                    if has_skipped_conditions {
                        is_add_filter_back = true;
                    }
                    if let VixSearchResult::Skipped(reason) = &result {
                        // no need inverted index for this file, need add filter back
                        is_add_filter_back = true;
                        files_skipped += 1;
                        skipped_whole_file = true;
                        fallbacks.record(reason.label());
                        if let Some(percent) = reason.measured_percent() {
                            measured_density.record(percent);
                        }
                        break 'file;
                    }
                    // Only completed evaluations enter the projected-cost sample;
                    // typed skipped outcomes above never dilute the average.
                    files_evaluated += 1;
                    if bail_bytes_cap > 0
                        && idx_optimize_mode.is_some()
                        // Native SimpleSelect stays bounded by K, and an ALL
                        // histogram/count uses metadata/zones. MultiHistogram
                        // still reads the breakdown column and must keep this
                        // projected-cost bail. Bailing either exempt shape to
                        // a wide scan is strictly more expensive.
                        && !native_simple_select
                        && !data_only_all_aggregate
                        && files_evaluated >= BAIL_SAMPLE_FILES
                        && files_evaluated < files_total
                        && !eval_bail.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        // Only completed file operations enter the sample.
                        // Bytes from another file still opening/evaluating
                        // must not inflate the projected cost.
                        let bytes_so_far = completed_file_bytes;
                        let projected = ((bytes_so_far as u128 * files_total as u128)
                            / completed_files.max(1) as u128)
                            .min(u64::MAX as u128) as u64;
                        if projected > bail_threshold {
                            eval_bail.store(true, std::sync::atomic::Ordering::Relaxed);
                            is_add_filter_back = true;
                            log::warn!(
                                "[trace_id {trace_id}] search->vix: projected-cost bail-out: {files_evaluated}/{files_total} files fetched {} so far, projected {} > threshold {} (cap {}, window/2 {}) — remaining files go to the scan branch with the filter added back",
                                bytes_to_human_readable(bytes_so_far as f64),
                                bytes_to_human_readable(projected as f64),
                                bytes_to_human_readable(bail_threshold as f64),
                                bytes_to_human_readable(bail_bytes_cap as f64),
                                bytes_to_human_readable((window_compressed_bytes / 2) as f64),
                            );
                        }
                    }
                    // An aggregate fast-path result computed with skipped
                    // conditions answers a WEAKER predicate (it would
                    // overcount); keep the file for the scan branch instead.
                    // Bitmap/candidate selections stay usable: they are a
                    // superset the re-applied filter narrows.
                    if has_skipped_conditions
                        && matches!(
                            result,
                            VixSearchResult::Count(..)
                                | VixSearchResult::Histogram(..)
                                | VixSearchResult::MultiHistogram(..)
                                | VixSearchResult::TopN(..)
                                | VixSearchResult::Distinct(..)
                                | VixSearchResult::MinMax(..)
                        )
                    {
                        log::debug!(
                            "[trace_id {trace_id}] search->vix: file: {file_name}, aggregate fast path skipped a condition, keep file for the scan branch",
                        );
                        fallbacks.record("skipped_condition");
                        break 'file;
                    }
                    match result {
                        VixSearchResult::RowIdsSelection {
                            row_ids,
                            row_group_size,
                        } => {
                            let matched = row_ids.matched();
                            result_builder.add_row_nums(matched);
                            let file = file_list_map.get_mut(&file_name).unwrap();
                            file.with_selection(FileSelection::Rows(row_ids), row_group_size);
                            // no condition skipped => the selection IS the
                            // predicate for this file; the scan branch can
                            // skip the re-applied filter for it
                            file.selection_exact = !has_skipped_conditions;
                        }
                        VixSearchResult::SelectCandidates {
                            candidates,
                            row_group_size,
                        } => {
                            result_builder.add_select_candidates(
                                file_name,
                                candidates,
                                row_group_size,
                            );
                        }
                        VixSearchResult::NoMatch => {
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::Count(count) => {
                            result_builder.add_count(count as u64);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::Histogram(histogram) => {
                            result_builder.add_histogram(histogram);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::MultiHistogram(multi_histogram) => {
                            result_builder.add_multi_histogram(multi_histogram);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::TopN(top_n) => {
                            result_builder.add_top_n(top_n);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::Distinct(distinct) => {
                            result_builder.add_distinct(distinct);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::MinMax(value) => {
                            result_builder.add_min_max(value);
                            file_list_map.remove(&file_name);
                        }
                        VixSearchResult::Skipped(..) => unreachable!("handled above"),
                    }
                }
                Err(e) => {
                    if let Some(fallback) = e.downcast_ref::<AccessFallback>()
                        && let Some(file) = file_list_map.get_mut(evaluated_file)
                    {
                        file.native_predicate = fallback.native_predicate;
                    }
                    if requires_exact_scan(&e) {
                        log::debug!(
                            "[trace_id {trace_id}] search->vix: exact aggregate scan required: {e}"
                        );
                        fallbacks.record(fallback_reason(&e));
                    } else if e
                        .downcast_ref::<crate::index::AllConditionsSkipped>()
                        .is_some()
                    {
                        // Deterministic per-file capability outcome: no
                        // conjunct is servable by this file's term index
                        // (bloom-only / fts-only / partial fields). The scan
                        // branch with the filter re-applied IS the designed
                        // answer — not an error, and not the `error` reason
                        // that monitoring reads as a broken index.
                        log::debug!(
                            "[trace_id {trace_id}] search->vix: {evaluated_file} unservable by the index, scanning with the filter re-applied: {e}"
                        );
                        fallbacks.record("unservable");
                    } else {
                        log::error!(
                            "[trace_id {trace_id}] search->vix: error filtering via index. Keep file to search, error: {e}"
                        );
                        fallbacks.record("error");
                    }
                    is_add_filter_back = true;
                    // a deterministic per-file skip (every conjunct
                    // unservable — e.g. a lone condition on a partial field)
                    // is a whole-file skip for the bail accounting: a fleet
                    // of them must not be rediscovered file by file (#32)
                    if requires_exact_scan(&e)
                        || e.downcast_ref::<crate::index::AllConditionsSkipped>()
                            .is_some()
                    {
                        files_skipped += 1;
                        skipped_whole_file = true;
                        if let Some(fallback) = e.downcast_ref::<AccessFallback>() {
                            measured_density.record(fallback.percent);
                        }
                    }
                    break 'file;
                }
            }
        }
        // Skip-rate bail-out, the one give-up rule of every mode: when
        // at least 90% of a sample of at least `BAIL_SAMPLE_FILES` completed
        // files came back as whole-file skips, stop opening the rest.
        if skipped_whole_file
            && !eval_bail.load(std::sync::atomic::Ordering::Relaxed)
            && skip_rate_bails(files_evaluated, files_skipped)
        {
            let sampled = files_evaluated + files_skipped;
            if idx_optimize_mode.is_none() {
                // A plain row-id search removes a file from the map only
                // when the index proved that no row matches, so every other
                // file is still in the map: the evaluated ones keep their
                // row selection, the skipped and the unevaluated ones are
                // scanned whole with the filter added back.
                let took = start.elapsed().as_millis() as usize;
                let unevaluated = files_total.saturating_sub(completed_files);
                log::warn!(
                    "[trace_id {trace_id}] search->vix: skip vix search, {}, took: {took} ms",
                    give_up_summary(
                        files_skipped,
                        sampled,
                        &fallbacks,
                        &measured_density,
                        unevaluated,
                        files_total,
                    ),
                );
                fallbacks.record_many(SkipReason::BailedOut.label(), unevaluated);
                file_list.extend(file_list_map.into_values());
                return Ok((took, true, MultiResult::RowNums(0)));
            }
            // Under an optimize mode answered files were already removed
            // from the map, so the loop must go on: every remaining file
            // short-circuits to the scan branch with the filter added back
            // (answered files stay used, exactly like the projected-bytes
            // bail).
            eval_bail.store(true, std::sync::atomic::Ordering::Relaxed);
            is_add_filter_back = true;
            log::warn!(
                "[trace_id {trace_id}] search->vix: skip-rate bail-out: {files_skipped} of {sampled} sampled files skipped the index whole-file — remaining files go to the scan branch with the filter added back",
            );
        }
        // only for simple select: stop when the limit is already satisfied
        // by the candidates collected so far
        let first_incomplete = in_flight.first().copied().unwrap_or(next_position);
        if result_builder.should_prune_after(trace_id, first_incomplete) {
            // Drop every file the window has not consumed yet: the
            // in-flight ones (dropping `pending` cancels their
            // evaluations, the same way query cancellation does) and the
            // not-yet-started ones — exactly what the old "drop the rest
            // of the groups" did.
            for &pos in &in_flight {
                file_list_map.remove(&index_parquet_files[pos].key);
            }
            for file in &index_parquet_files[next_position..] {
                file_list_map.remove(&file.key);
            }
            drop(pending);
            break 'window;
        }
    }

    // get the merged result; for simple select this finalizes the global top-N
    let multi_result = result_builder.build(trace_id, &mut file_list_map);

    // Returned range bytes include cache hits; they are not S3 traffic.
    // Source-classified physical I/O is reported separately.
    let fetch_count = fetch_stats
        .fetches
        .load(std::sync::atomic::Ordering::Relaxed);
    scan_stats.idx_scan_size = fetch_stats.bytes.load(std::sync::atomic::Ordering::Relaxed) as i64;
    let load =
        |counter: &std::sync::atomic::AtomicU64| counter.load(std::sync::atomic::Ordering::Relaxed);
    // `fetch_batches` = `fetch_many` calls. Concurrent single-range calls of
    // one window slot each count once, so this bounds sequential depth from
    // above and is not itself the round-trip count.
    log::info!(
        "[trace_id {trace_id}] search->vix: io_accounting logical_ranges={} logical_bytes={} fetch_batches={} completed_coalesced_reads={} completed_coalesced_bytes={} memory_reads={} memory_bytes={} disk_reads={} disk_bytes={} block_reads={} block_bytes={} remote_reads={} remote_bytes={} remote_physical_bytes={} unknown_store_reads={} unknown_store_bytes={} queue_us={} active_us={} evaluation_wait_us={}",
        fetch_count,
        scan_stats.idx_scan_size,
        load(&fetch_stats.batches),
        load(&fetch_stats.physical_fetches),
        load(&fetch_stats.physical_bytes),
        load(&fetch_stats.memory_fetches),
        load(&fetch_stats.memory_bytes),
        load(&fetch_stats.disk_fetches),
        load(&fetch_stats.disk_bytes),
        load(&fetch_stats.block_fetches),
        load(&fetch_stats.block_bytes),
        load(&fetch_stats.remote_fetches),
        load(&fetch_stats.remote_bytes),
        load(&fetch_stats.remote_physical_bytes),
        load(&fetch_stats.object_store_fetches),
        load(&fetch_stats.object_store_bytes),
        load(&fetch_stats.queue_micros),
        load(&fetch_stats.active_micros),
        load(&fetch_stats.evaluation_queue_micros),
    );

    if !fallbacks.is_empty() {
        log::info!(
            "[trace_id {trace_id}] search->vix: fast path fallbacks {fallbacks} of {files_total} files (mode {idx_optimize_mode:?})",
        );
    }
    log::info!(
        "{}",
        search_inspector_fields(
            format!(
                "[trace_id {trace_id}] search->vix: total hits for index_condition: {index_condition:?} found {multi_result}, is_add_filter_back: {is_add_filter_back}, file_num: {}, index fetches: {fetch_count} ({}), took: {} ms",
                file_list_map.len(),
                bytes_to_human_readable(scan_stats.idx_scan_size as f64),
                search_start.elapsed().as_millis()
            ),
            SearchInspectorFieldsBuilder::new()
                .trace_id(query.trace_id.to_string())
                .node_name(LOCAL_NODE.name.clone())
                .component("vix search".to_string())
                .search_role("follower".to_string())
                .duration(search_start.elapsed().as_millis() as usize)
                .desc(format!(
                    "found {multi_result}, is_add_filter_back: {is_add_filter_back}, file_num: {}, index fetches: {fetch_count} ({} bytes)",
                    file_list_map.len(),
                    scan_stats.idx_scan_size,
                ))
                .build()
        )
    );

    file_list.extend(file_list_map.into_values());
    Ok((
        start.elapsed().as_millis() as usize,
        is_add_filter_back,
        multi_result,
    ))
}

/// Completed files have one final route, even after retries.
/// Drop also publishes partial totals for cancellation and early-LIMIT exits.
struct RouteTally<'a> {
    trace_id: &'a str,
    total: usize,
    counts: [usize; 5],
}

impl<'a> RouteTally<'a> {
    fn new(trace_id: &'a str, total: usize) -> Self {
        Self {
            trace_id,
            total,
            counts: [0; 5],
        }
    }

    fn record(
        &mut self,
        route: source::FileRoute,
        result: &anyhow::Result<(String, VixSearchResult, bool)>,
    ) {
        let route = match result {
            Ok((_, result, false)) if !matches!(result, VixSearchResult::Skipped(..)) => route,
            _ => source::FileRoute::Fallback,
        };
        self.counts[route as usize] += 1;
    }
}

impl Drop for RouteTally<'_> {
    fn drop(&mut self) {
        let [fallback, postings, native_docs, result_cache, metadata] = self.counts;
        let unfinished = self.total.saturating_sub(self.counts.iter().sum());
        log::info!(
            "[trace_id {}] search->vix: file_routes postings={postings} native_docs={native_docs} result_cache={result_cache} fallback={fallback} metadata={metadata} unfinished={unfinished} total={}",
            self.trace_id,
            self.total,
        );
    }
}

/// Errors that move the file to the scan branch by design, not by accident:
/// shapes the index cannot serve exactly and admission refusals. They count
/// as whole-file skips for the bail accounting.
fn requires_exact_scan(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.is::<collect::AggregateFallback>()
            || cause.is::<source::FetchBudgetExceeded>()
            || cause.is::<source::EvaluationMemoryExhausted>()
            || cause.is::<AccessFallback>()
    })
}

/// The stable reason label of an evaluation error that moved a file to the
/// scan branch (the `reason` label of `vix_fast_path_fallback_total`).
fn fallback_reason(error: &anyhow::Error) -> &'static str {
    for cause in error.chain() {
        if let Some(fallback) = cause.downcast_ref::<collect::AggregateFallback>() {
            return fallback.0;
        }
        if cause.is::<source::FetchBudgetExceeded>() {
            return "budget_refused";
        }
        if cause.is::<source::EvaluationMemoryExhausted>() {
            return "pool_exhausted";
        }
        if cause.is::<AccessFallback>() {
            return "dense_exact_term";
        }
    }
    "other"
}

/// Completed files a bail-out samples before it judges the whole query.
const BAIL_SAMPLE_FILES: usize = 32;

/// The skip-rate rule of the evaluation driver, the same for a plain row-id
/// search and for every optimize mode: the index is given up for the files
/// not evaluated yet once at least [`BAIL_SAMPLE_FILES`] files completed and
/// at least 90% of them were whole-file skips. The rate is taken over all
/// completed files of the query, so a number of skipped files that is small
/// against the file list never ends index use.
fn skip_rate_bails(files_evaluated: usize, files_skipped: usize) -> bool {
    let sampled = files_evaluated + files_skipped;
    sampled >= BAIL_SAMPLE_FILES && files_skipped * 10 >= sampled * 9
}

/// Per-follower fallback counts by reason (see [`fallback_reason`]).
#[derive(Default)]
struct FallbackTally(Vec<(&'static str, usize)>);

impl FallbackTally {
    fn record(&mut self, reason: &'static str) {
        self.record_many(reason, 1);
    }

    fn record_many(&mut self, reason: &'static str, files: usize) {
        if files == 0 {
            return;
        }
        metrics::VIX_FAST_PATH_FALLBACK_TOTAL
            .with_label_values(&[reason])
            .inc_by(files as u64);
        match self.0.iter_mut().find(|(name, _)| *name == reason) {
            Some((_, count)) => *count += files,
            None => self.0.push((reason, files)),
        }
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for FallbackTally {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total: usize = self.0.iter().map(|(_, count)| count).sum();
        write!(f, "{total} (")?;
        for (index, (reason, count)) in self.0.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{reason}: {count}")?;
        }
        write!(f, ")")
    }
}

/// The row densities that were measured for the skipped files of one search:
/// a bitmap above the skip threshold or a dense exact term. Skips for any
/// other reason measure nothing and are not part of it.
#[derive(Default)]
struct MeasuredDensity {
    files: usize,
    percent_sum: usize,
}

impl MeasuredDensity {
    fn record(&mut self, percent: usize) {
        self.files += 1;
        self.percent_sum += percent;
    }
}

impl std::fmt::Display for MeasuredDensity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.files == 0 {
            return write!(f, "none");
        }
        write!(
            f,
            "avg {:.1}% of rows over {} files",
            self.percent_sum as f64 / self.files as f64,
            self.files,
        )
    }
}

/// Why a plain row-id search gives the index up, for its warning line: the
/// sample that tripped the skip-rate rule, the fallbacks of the completed
/// files by reason, the measured densities, and the files that go to the
/// scan without having been evaluated.
fn give_up_summary(
    files_skipped: usize,
    sampled: usize,
    fallbacks: &FallbackTally,
    measured_density: &MeasuredDensity,
    unevaluated: usize,
    files_total: usize,
) -> String {
    format!(
        "{files_skipped} of {sampled} sampled files skipped the index whole-file, fallbacks by reason: {fallbacks}, measured density: {measured_density}; {unevaluated} of {files_total} files were not evaluated and go to the scan branch whole with the filter added back"
    )
}

fn is_cancelled_read(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<vortex_index::VixError>(),
            Some(vortex_index::VixError::Cancelled)
        )
    })
}

/// Own the permit in actual blocking work. Dropping the waiter aborts a queued
/// spawn; the root operation owner cancels running IO through both TLS scopes.
async fn run_evaluation<T: Send + 'static>(
    trace_id: &str,
    operation: &Arc<source::ReadOperation>,
    permit: source::EvaluationPermit,
    work: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    // Keep queued inputs before the permit in drop order as well: aborting a
    // queued blocking task must release whole-object buffers before its charge.
    struct AdmittedWork<F> {
        work: Option<F>,
        permit: source::EvaluationPermit,
    }
    let admitted = AdmittedWork {
        work: Some(work),
        permit,
    };
    let task_operation = Arc::clone(operation);
    let mut task = crate::utils::AbortOnDrop::new(
        tokio::task::spawn_blocking(move || {
            // Move all captures into the inner closure: its operation scopes,
            // inputs and permit must drop before owner-local collection, even
            // on error/panic. The returned result remains live and is not freed.
            config::eval_reclaim::run(move || {
                let mut admitted = admitted;
                task_operation.run_evaluation(&admitted.permit, || {
                    vortex_index::check_read_cancelled()?;
                    let result = admitted.work.take().expect("evaluation runs once")();
                    vortex_index::check_read_cancelled()?;
                    admitted.permit.check_refusal()?;
                    result
                })
            })
        }),
        trace_id,
    );
    tokio::select! {
        biased;
        _ = operation.cancelled() => Err(vortex_index::VixError::Cancelled.into()),
        result = task.join() => match result {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(error.into()),
        },
    }
}

async fn load_whole_object(
    operation: &Arc<source::ReadOperation>,
    account: &str,
    key: &str,
    size: i64,
) -> anyhow::Result<bytes::Bytes> {
    let size = u64::try_from(size)
        .ok()
        .filter(|size| *size > 0)
        .ok_or(collect::AggregateFallback("unknown whole-object size"))?;
    let source = LadderRangeSource::new(
        account.to_owned(),
        key,
        size,
        tokio::runtime::Handle::current(),
    );
    // Construct the future inside the operation scope so executor handoff
    // captures the current file's accounting/cancellation, including cache hits.
    let fetch = operation.run(|| source.fetch(0..size));
    tokio::select! {
        biased;
        _ = operation.cancelled() => Err(vortex_index::VixError::Cancelled.into()),
        result = fetch => result,
    }
}

#[derive(Clone, Copy)]
struct SidecarAccess {
    all_cached: bool,
    warm_cache: file_data::CacheType,
}

impl SidecarAccess {
    #[cfg(test)]
    fn check_only(all_cached: bool) -> Self {
        Self {
            all_cached,
            warm_cache: file_data::CacheType::None,
        }
    }
}

/// A proven refusal is retained with the file's identity through the follower
/// pipeline. It is not an exact selection and cannot remove SQL residuals.
#[derive(Debug, thiserror::Error)]
#[error("access fallback: {reason:?}")]
struct AccessFallback {
    reason: AccessFallbackReason,
    native_predicate: NativePredicateStrategy,
    percent: usize,
}

#[derive(Debug)]
enum AccessFallbackReason {
    DenseExactTerm,
}

/// The count is metadata-only precisely because this is one validated named
/// raw-value leaf. Generic AND/NOT/FTS counts may decode postings and never
/// enter this decision. Boundary density is unknown until timestamp clamping.
fn early_exact_access(
    reader: &VixReader,
    condition: &IndexCondition,
    records: i64,
    fully_covered: bool,
    mode: Option<&IndexOptimizeMode>,
) -> anyhow::Result<Option<RawVixResult>> {
    validate_row_alignment(records, reader.row_count())?;
    if mode.is_some() || !condition.can_remove_filter() {
        return Ok(None);
    }
    let [crate::index::Condition::Equal(field, value)] = condition.conditions.as_slice() else {
        return Ok(None);
    };
    if !matches!(field_capability(reader, field), FieldCap::Term)
        || reader.field_oversize_skips(field) != 0
    {
        return Ok(None);
    }
    let count = reader.count(&vortex_index::VixQuery::Exact {
        field: field.clone(),
        token: value.as_bytes().to_vec(),
    })?;
    decide_exact_term(
        count,
        reader.row_count(),
        fully_covered,
        get_config().limit.inverted_index_skip_threshold,
    )
}

/// One coherent decision from validated leaf evidence. The threshold is the
/// existing bitmap give-up policy, not a fitted native/index crossover.
fn decide_exact_term(
    count: u64,
    rows: u64,
    fully_covered: bool,
    bitmap_skip_threshold: usize,
) -> anyhow::Result<Option<RawVixResult>> {
    if count > rows {
        anyhow::bail!("exact term count {count} exceeds file rows {rows}");
    }
    if count == 0 {
        return Ok(Some(RawVixResult::ExactNoMatch));
    }
    if fully_covered
        && count == rows
        && let Ok(rows) = u32::try_from(rows)
    {
        return Ok(Some(RawVixResult::ExactAllRows(rows)));
    }
    let percent = count as f64 / rows as f64 * 100.0;
    if fully_covered && bitmap_skip_threshold > 0 && percent > bitmap_skip_threshold as f64 {
        return Err(AccessFallback {
            reason: AccessFallbackReason::DenseExactTerm,
            // SQL residuals remain authoritative for this scan strategy.
            native_predicate: NativePredicateStrategy::DirectResidual,
            percent: percent as usize,
        }
        .into());
    }
    Ok(None)
}

/// Raw output of the blocking index evaluation for one file.
#[derive(Debug)]
enum RawVixResult {
    ExactNoMatch,
    ExactAllRows(u32),
    /// a queried field has incomplete value terms (type drift, field-id
    /// overflow, source keys outside the term plan, or a legacy file's
    /// pre-2026-08-12 oversize taint): the index may miss documents, the
    /// whole file must be scanned
    PartialFields,
    /// a docs column the optimize mode reads is missing in this file (it
    /// predates the `column_store_fields` setting): scan fallback
    MissingColumn {
        field: String,
    },
    /// simple count fast path
    Count {
        count: u64,
        has_skipped: bool,
    },
    /// per-row match bitmap (length == index row_count)
    Bitmap {
        bitmap: BooleanBuffer,
        row_count: u64,
        row_group_size: Option<u32>,
        has_skipped: bool,
    },
    /// simple select fast path: top-`limit` matches as `(_timestamp, doc_id)`
    SelectCandidates {
        candidates: Vec<(i64, u32)>,
        row_count: u64,
        row_group_size: Option<u32>,
    },
    /// simple histogram fast path
    Histogram {
        histogram: Vec<u64>,
        has_skipped: bool,
    },
    /// simple multi-histogram fast path
    MultiHistogram {
        rows: Vec<(i64, String, u64)>,
        has_skipped: bool,
    },
    /// simple top-n fast path
    TopN {
        groups: Vec<(Vec<Option<String>>, u64)>,
        has_skipped: bool,
    },
    /// simple distinct fast path
    Distinct {
        values: HashSet<String>,
        has_skipped: bool,
    },
    /// M16 min/max(field) fast path (`None` = no non-null value matched)
    MinMax {
        value: Option<MinMaxValue>,
        has_skipped: bool,
    },
}

/// The three ways one core file (its `.vix` data object plus optional
/// `.vxi` index sidecar) reaches the blocking evaluation.
enum VixReaderInput {
    /// Complete (data, sidecar) bytes (cached mode, plus ranged-mode
    /// fallbacks).
    Bytes(bytes::Bytes, Option<bytes::Bytes>),
    /// Open over per-object range sources. `cache_key=None` keeps the parsed
    /// reader query-local; `Some(identity)` memoizes one reader per immutable
    /// sidecar generation in the shared reader cache.
    Ranged {
        source: Arc<dyn vortex_index::VixRangeSource>,
        index: Option<Arc<dyn vortex_index::VixRangeSource>>,
        cache_key: Option<reader_cache::ReaderCacheKey>,
        cached: Option<reader_cache::LockedReader>,
        /// `(stream, hour)` of the file, for the sidecar-first layout memory
        /// ([`layout_memory`]); `None` opens with the process-wide mode.
        hour: Option<String>,
    },
}

impl VixReaderInput {
    /// Open (or reuse) the reader. Blocking work: for ranged inputs, the
    /// two footer tails and dictionary-directory fetches (row-group FSTs
    /// load lazily during evaluation).
    fn open(self) -> anyhow::Result<reader_cache::ReaderLease> {
        match self {
            VixReaderInput::Bytes(bytes, index) => {
                reader_cache::ReaderLease::private(VixReader::open_with_index(bytes, index)?)
            }
            VixReaderInput::Ranged {
                source,
                index,
                cache_key,
                cached,
                hour,
            } => {
                if let Some(locked) = cached
                    && let Some(lease) = locked.upgrade()?
                {
                    return Ok(lease);
                }
                // S3: an hour remembered as pre-property opens the paired
                // way (both tails in one round trip) instead of paying the
                // data tail as a serial second round trip
                let sidecar_first = vortex_index::sidecar_first_open()
                    && !hour
                        .as_deref()
                        .is_some_and(layout_memory::hour_is_old_layout);
                let has_index = index.is_some();
                let reader =
                    VixReader::open_ranged_with_index_sidecar_first(source, index, sidecar_first)?;
                if let Some(hour) = hour
                    && has_index
                {
                    layout_memory::observe(hour, reader.layout_gen() == 0);
                }
                match cache_key {
                    Some(key) => reader_cache::GLOBAL_CACHE.put(key, reader),
                    None => reader_cache::ReaderLease::private(reader),
                }
            }
        }
    }
}

/// Data-only input for indexless native equality evaluation. Unlike a
/// [`VixReaderInput`], a ranged docs handle is deliberately not inserted in
/// the sidecar-aware reader cache: a later sidecar-bearing open must never
/// reuse a data-only reader.
enum VixDocsInput {
    Bytes(bytes::Bytes),
    Ranged {
        key: String,
        size: u64,
        source: Arc<dyn vortex_index::VixRangeSource>,
    },
}

impl VixDocsInput {
    fn open(self) -> anyhow::Result<VixDocs> {
        match self {
            Self::Bytes(bytes) => VixDocs::open(bytes),
            Self::Ranged { key, size, source } => {
                if let Some(shared) = crate::datafusion::vix_format::get_cached_v4_docs(&key, size)
                {
                    return Ok(VixDocs::from_v4(Arc::new(
                        vortex_index::VixDocsV4::from_shared(shared, source),
                    )));
                }
                let docs = VixDocs::open_ranged_data_only(source)?;
                if let Some(v4) = docs.as_v4() {
                    crate::datafusion::vix_format::put_cached_v4_docs(key, size, v4.shared());
                }
                Ok(docs)
            }
        }
    }
}

pub use vortex_index::{
    initialize_reader_compact, set_sidecar_first_open, set_source_prefix_decode,
    set_tail_fetch_size, set_v4_coalesce_gap_bytes, set_walk_verify_min_bytes,
};

/// A warmup attempt distinguishes retryable contention from terminal skips.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WarmFileOutcome {
    Warmed,
    AlreadyWarm,
    Busy,
    InvalidInput,
}

/// Warm one core `.vix` file's index metadata into the caches (#39 GAP 2):
/// opens the ranged reader — which eager-fetches the footer tail through
/// the same disk/memory cache ladder queries use — and memoizes the parsed
/// reader. Returns Ok(false) when the file is skipped (not a core file,
/// unknown size, or already warm). Best-effort: callers treat errors as
/// skip-and-continue.
pub async fn warm_file(
    account: &str,
    key: &str,
    compressed_size: i64,
    index_size: i64,
    index_generation: i64,
) -> anyhow::Result<bool> {
    Ok(warm_file_inner(
        account,
        key,
        compressed_size,
        index_size,
        index_generation,
        get_config().limit.warmup_supervisor_enabled,
    )
    .await?
        == WarmFileOutcome::Warmed)
}

/// Classified warmup entry. Dropping this future cancels its read operation;
/// the evaluation permit remains owned by the blocking worker until it exits.
pub async fn warm_file_outcome(
    account: &str,
    key: &str,
    compressed_size: i64,
    index_size: i64,
    index_generation: i64,
) -> anyhow::Result<WarmFileOutcome> {
    warm_file_inner(
        account,
        key,
        compressed_size,
        index_size,
        index_generation,
        true,
    )
    .await
}

async fn warm_file_inner(
    account: &str,
    key: &str,
    compressed_size: i64,
    index_size: i64,
    index_generation: i64,
    yield_to_foreground: bool,
) -> anyhow::Result<WarmFileOutcome> {
    if !is_core_file(key) {
        return Ok(WarmFileOutcome::InvalidInput);
    }
    // Nothing to warm without a sidecar. Reader identity includes both the
    // immutable sidecar generation and its exact-size compatibility witness.
    if index_size <= 0 {
        return Ok(WarmFileOutcome::InvalidInput);
    }
    let Some(size) = u64::try_from(compressed_size).ok().filter(|s| *s > 0) else {
        return Ok(WarmFileOutcome::InvalidInput);
    };
    let Some(sidecar_key) = config::vix_sidecar_key(key, index_generation) else {
        return Ok(WarmFileOutcome::InvalidInput);
    };
    let reader_key =
        reader_cache::ReaderCacheKey::new(key.to_string(), index_generation, index_size);
    // Warming is not the query's demand access of this file (that `get`
    // already happened); a probe keeps the cache's recency clock honest.
    let cached = match reader_cache::GLOBAL_CACHE.peek(&reader_key) {
        Some(handle) => {
            let Some(locked) = handle.try_lock() else {
                return Ok(WarmFileOutcome::Busy);
            };
            Some(locked)
        }
        None => None,
    };
    // Do not queue behind foreground work or steal its available slots.
    // The legacy one-shot switch preserves the old admission behavior.
    if yield_to_foreground && source::foreground_evaluation_active() {
        return Ok(WarmFileOutcome::Busy);
    }
    let handle = tokio::runtime::Handle::current();
    let source = Arc::new(source::LadderRangeSource::new(
        account.to_string(),
        key,
        size,
        handle.clone(),
    ));
    // The dictionary lives in the generation-addressed `.vxi` sidecar.
    // Invalid generations fail closed rather than warming a data-only reader.
    let index = Some(Arc::new(source::LadderRangeSource::new(
        account.to_string(),
        &sidecar_key,
        index_size as u64,
        handle,
    )) as Arc<dyn vortex_index::VixRangeSource>);
    let input = VixReaderInput::Ranged {
        source,
        index,
        cache_key: Some(reader_key),
        cached: None,
        hour: layout_memory::hour_bucket(key),
    };
    // Best-effort background work: a free slot or nothing.
    let Some(permit) = source::try_acquire_evaluation() else {
        return Ok(WarmFileOutcome::Busy);
    };
    let operation = source::ReadOperation::new(Arc::new(source::FetchStats::default()), None);
    let _owner = operation.owner_guard();
    run_evaluation("vix-warm", &operation, permit, move || {
        if let Some(locked) = cached
            && locked.upgrade()?.is_some()
        {
            return Ok(WarmFileOutcome::AlreadyWarm);
        }
        let reader = input.open()?;
        // A file without a field page directory builds the whole-file
        // dictionary index its lookups use. A file with the directory has
        // nothing to build here: its lookups use per-field indexes.
        let _ = reader.term_row_group_count();
        Ok(WarmFileOutcome::Warmed)
    })
    .await
}

/// Returns (file_key, result, has_skipped_conditions).
/// when has_skipped_conditions is true, we should add filter back to datafusion.
async fn search_vix_index(
    trace_id: &str,
    time_range: (i64, i64),
    index_condition: Option<IndexCondition>,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    parquet_file: &FileKey,
    read_mode: VixReadMode,
    sidecar_access: SidecarAccess,
    operation: &Arc<source::ReadOperation>,
    full_text_fields: Option<&[String]>,
) -> anyhow::Result<(String, VixSearchResult, bool)> {
    if operation.is_cancelled() {
        return Err(vortex_index::VixError::Cancelled.into());
    }
    // test-only rendezvous proving the per-file fan-out really runs
    // concurrently (see `test_eval_fan_out_runs_files_concurrently`)
    #[cfg(test)]
    if let Some(barrier) = tests::eval_concurrency_barrier(trace_id) {
        barrier.wait().await;
    }
    let file_account = parquet_file.account.clone();
    // A core .vix data file IS its own index. The caller only passes core
    // files; guard against anything else (legacy files are index-less).
    if !is_core_file(&parquet_file.key) {
        return Err(anyhow::anyhow!(
            "[trace_id {trace_id}] search->vix: {} is not a core .vix file (legacy data files \
             carry no readable index)",
            parquet_file.key
        ));
    }
    let vix_file_name = parquet_file.key.clone();
    let reader_key = reader_cache::ReaderCacheKey::new(
        vix_file_name.clone(),
        parquet_file.meta.index_generation,
        parquet_file.meta.index_size,
    );

    let condition: IndexCondition =
        index_condition.ok_or(anyhow::anyhow!("IndexCondition not found"))?;

    // when the file is not fully within the time range, add a timestamp filter
    let (start_time, end_time) = time_range;
    let file_in_range =
        parquet_file.meta.min_ts >= start_time && parquet_file.meta.max_ts < end_time;
    let time_clamp = if file_in_range {
        None
    } else {
        Some((
            start_time.max(parquet_file.meta.min_ts),
            end_time.min(parquet_file.meta.max_ts.saturating_add(1)),
        ))
    };
    // A file whose timestamps, as the file list records them, all lie
    // outside the range has no row for a select and needs no bytes from the
    // file. The leader's time bound (`distributed_plan::time_bound`) hands
    // followers such files: it cuts the time range of a search and leaves
    // the file lists as they are. A file without recorded timestamps proves
    // nothing and is evaluated.
    let file_outside_range = start_time < end_time
        && parquet_file.meta.min_ts > 0
        && parquet_file.meta.min_ts <= parquet_file.meta.max_ts
        && (parquet_file.meta.max_ts < start_time || parquet_file.meta.min_ts >= end_time);
    if file_outside_range && matches!(idx_optimize_rule, Some(IndexOptimizeMode::SimpleSelect(..)))
    {
        operation.set_route(source::FileRoute::Metadata);
        return Ok((
            parquet_file.key.to_string(),
            VixSearchResult::NoMatch,
            false,
        ));
    }
    // Stats-served count: an unfiltered COUNT over a file FULLY inside the
    // range needs no bytes from the file — file_list's `records` (the
    // writer-stamped row count already in hand) IS the answer. This is how
    // o2 answers the class in sub-second cold; without it a 3h/775M-span
    // window read ~5.6K files' zone tables for 33s. Straddling files keep
    // the open+zone path below, and any real condition still evaluates.
    if file_in_range
        && parquet_file.meta.records > 0
        && matches!(idx_optimize_rule, Some(IndexOptimizeMode::SimpleCount))
        && condition.is_condition_all()
    {
        operation.set_route(source::FileRoute::Metadata);
        return Ok((
            parquet_file.key.to_string(),
            VixSearchResult::Count(parquet_file.meta.records as usize),
            false,
        ));
    }
    let cfg = get_config();
    let reject_key = (cfg.limit.vix_agg_reject_cache_entries > 0
        && matches!(idx_optimize_rule, Some(IndexOptimizeMode::SimpleTopN(..))))
    .then(|| {
        aggregate_reject_key(
            &condition,
            &idx_optimize_rule,
            parquet_file,
            time_clamp,
            full_text_fields,
            &cfg.limit,
        )
    });
    if let Some(reason) = reject_key
        .as_deref()
        .and_then(|key| aggregate_reject::CACHE.get(key))
    {
        return Err(collect::AggregateFallback(reason).into());
    }
    let mut cache_key = String::new();
    if cfg.common.inverted_index_result_cache_enabled {
        metrics::VIX_RESULT_CACHE_REQUESTS_TOTAL
            .with_label_values::<&str>(&[])
            .inc();
        // A fully-covered file's result is time-independent: its key carries
        // no range and hits across shifted windows. A straddling file's
        // result depends on the applied timestamp filter, so its key pins
        // the effective clamp — deep-merged multi-hour files at the window
        // boundary are the most expensive evaluations we memoize.
        cache_key = generate_cache_key(
            &condition,
            &idx_optimize_rule,
            parquet_file,
            time_clamp,
            full_text_fields,
        );
        if let Some(result) =
            vix_result_cache::GLOBAL_CACHE.get(&cache_key, idx_optimize_rule.as_ref())
        {
            metrics::VIX_RESULT_CACHE_HITS_TOTAL
                .with_label_values::<&str>(&[])
                .inc();
            operation.set_route(source::FileRoute::ResultCache);
            return Ok((parquet_file.key.to_string(), result, false));
        }
        // A memoized SUPERSET (a previous `has_skipped` evaluation of this
        // condition on this file) is reusable the same way it was produced:
        // as candidates with the filter re-applied.
        if let Some(result) = vix_result_cache::GLOBAL_CACHE
            .get(&superset_cache_key(&cache_key), idx_optimize_rule.as_ref())
        {
            metrics::VIX_RESULT_CACHE_HITS_TOTAL
                .with_label_values::<&str>(&[])
                .inc();
            operation.set_route(source::FileRoute::ResultCache);
            return Ok((parquet_file.key.to_string(), result, true));
        }
    }

    // Ranged readers do not need a whole local sidecar. Try its dictionary
    // before scanning docs, retaining the evaluator's field-coverage checks.
    // Whole-object mode keeps its existing cold native route.
    let equality_histogram = condition.single_equal_term().is_some()
        && matches!(
            &idx_optimize_rule,
            Some(IndexOptimizeMode::SimpleHistogram(..))
        );
    let cached_equality_histogram = equality_histogram && read_mode == VixReadMode::Cached;
    let parsed_sidecar_available = cached_equality_histogram
        && reader_cache::GLOBAL_CACHE
            .peek(&reader_key)
            .is_some_and(|reader| reader.has_index());
    let local_sidecar_available = if cached_equality_histogram
        && parquet_file.meta.index_size > 0
        && !parsed_sidecar_available
        && !sidecar_access.all_cached
    {
        match config::vix_sidecar_key(&vix_file_name, parquet_file.meta.index_generation) {
            Some(sidecar_key) => {
                file_data::memory::exist(&sidecar_key).await
                    || file_data::disk::exist(&sidecar_key).await
            }
            None => false,
        }
    } else {
        cached_equality_histogram && parquet_file.meta.index_size > 0 && sidecar_access.all_cached
    };
    let cold_native_histogram =
        cached_equality_histogram && !parsed_sidecar_available && !local_sidecar_available;
    // Unfiltered histogram/count answers come from the DATA object alone:
    // `row_count` and the zone table are data-side properties and the
    // straddling clamp decodes docs `_timestamp` chunks — the sidecar adds
    // nothing but its (often remote) footer probe. Grouped ALL keeps the
    // sidecar: exact one-bucket value counts need it.
    let data_only_all_aggregate = condition.is_condition_all()
        && matches!(
            &idx_optimize_rule,
            Some(IndexOptimizeMode::SimpleHistogram(..)) | Some(IndexOptimizeMode::SimpleCount)
        );
    if (parquet_file.meta.index_size <= 0 && !data_only_all_aggregate) || cold_native_histogram {
        return search_vix_docs_optimized(
            trace_id,
            &condition,
            idx_optimize_rule,
            parquet_file,
            read_mode,
            operation,
            time_clamp,
            cache_key,
        )
        .await;
    }

    // Queue on the cache entry without owning its reader or any eval capacity.
    // Compatibility is immutable metadata copied into the weak lookup handle.
    let cached = if matches!(read_mode, VixReadMode::Ranged) {
        match reader_cache::GLOBAL_CACHE.get(&reader_key) {
            Some(handle) if data_only_all_aggregate || handle.has_index() => {
                Some(handle.lock(operation).await?)
            }
            Some(_) => {
                reader_cache::GLOBAL_CACHE.remove(&vix_file_name);
                None
            }
            None => None,
        }
    } else {
        None
    };
    let permit = source::acquire_evaluation(operation).await?;
    // Unknown sizes decline the shortcut; they never trigger an unbounded read.
    let reader_input = match read_mode {
        VixReadMode::Ranged => {
            u64::try_from(parquet_file.meta.compressed_size)
                .ok()
                .filter(|size| *size > 0)
                .zip(tokio::runtime::Handle::try_current().ok())
                .map(|(size, handle)| VixReaderInput::Ranged {
                    source: Arc::new(LadderRangeSource::new(
                        file_account.clone(),
                        &vix_file_name,
                        size,
                        handle.clone(),
                    )),
                    index: config::vix_sidecar_key(
                        &vix_file_name,
                        parquet_file.meta.index_generation,
                    )
                    .zip(u64::try_from(parquet_file.meta.index_size).ok())
                    .filter(|(_, size)| *size > 0 && !data_only_all_aggregate)
                    .map(|(sidecar_key, size)| {
                        Arc::new(LadderRangeSource::new(
                            file_account.clone(),
                            &sidecar_key,
                            size,
                            handle,
                        )) as Arc<dyn vortex_index::VixRangeSource>
                    }),
                    // An ALL histogram already memoizes its compact exact
                    // result. Keeping thousands of data-only readers would
                    // retain decoded timestamp chunks and force the
                    // size-accounted reader cache through an O(entries)
                    // resync on every cold file open; filtered queries
                    // cannot reuse those readers because they need the
                    // sidecar anyway.
                    cache_key: (!data_only_all_aggregate).then(|| reader_key.clone()),
                    cached,
                    hour: layout_memory::hour_bucket(&vix_file_name),
                })
        }
        VixReadMode::Cached => None,
    };
    let reader_input = match reader_input {
        Some(input) => input,
        None => {
            if matches!(read_mode, VixReadMode::Ranged) {
                return Err(collect::AggregateFallback("unknown ranged object size").into());
            }
            let data_size = usize::try_from(parquet_file.meta.compressed_size)
                .map_err(|_| collect::AggregateFallback("invalid whole-object size"))?;
            let index_size = if data_only_all_aggregate {
                0
            } else {
                usize::try_from(parquet_file.meta.index_size.max(0))
                    .map_err(|_| collect::AggregateFallback("invalid whole-index size"))?
            };
            permit.reserve_owned(data_size.checked_add(index_size).ok_or(
                collect::AggregateFallback("whole-object ownership overflow"),
            )?)?;
            let bytes = load_whole_object(
                operation,
                &file_account,
                &vix_file_name,
                parquet_file.meta.compressed_size,
            )
            .await?;
            let index_bytes =
                match config::vix_sidecar_key(&vix_file_name, parquet_file.meta.index_generation)
                    .filter(|_| parquet_file.meta.index_size > 0 && !data_only_all_aggregate)
                {
                    Some(sidecar_key) => Some(
                        load_whole_object(
                            operation,
                            &file_account,
                            &sidecar_key,
                            parquet_file.meta.index_size,
                        )
                        .await?,
                    ),
                    None => None,
                };
            VixReaderInput::Bytes(bytes, index_bytes)
        }
    };

    // open + evaluate is CPU-bound (in ranged mode it also blocks on range
    // fetches): run it off the runtime
    let task_trace_id = trace_id.to_string();
    // the rule moves into the eval task; keep a copy for the result-cache put
    let idx_optimize_rule_for_cache = idx_optimize_rule.clone();
    // ... and what the docs columns need to answer a lone string equality
    // when this file's term index turns out unable to serve it
    let docs_equality = (condition.single_equal_term().is_some()
        && docs_equality_mode(idx_optimize_rule.as_ref()))
    .then(|| (condition.clone(), idx_optimize_rule.clone()));
    // A straddling file's final result depends on the window clamp, so its
    // result-cache key shifts with every dashboard refresh and the file's
    // dense postings re-decode each time. The CONDITION bitmap is
    // time-independent: cache it under the clamp-free no-rule key (the same
    // key a covered-file no-rule query stores its bitmap under — identical
    // semantics BECAUSE both sides store exact bitmaps only; see the
    // `!has_skipped` gate on the memo put in `evaluate_vix_index`) and let
    // the eval AND the cheap timestamp clamp per query.
    let bitmap_cache_key = (cfg.common.inverted_index_result_cache_enabled && !file_in_range)
        .then(|| generate_cache_key(&condition, &None, parquet_file, None, full_text_fields));
    let file_range = Some((parquet_file.meta.min_ts, parquet_file.meta.max_ts));
    let full_text_fields = if condition.uses_full_text() {
        full_text_fields.map(<[String]>::to_vec)
    } else {
        None
    };
    let file_records = parquet_file.meta.records;
    let covered_for_access = file_in_range && parquet_file.meta.min_ts <= parquet_file.meta.max_ts;
    operation.set_route(if data_only_all_aggregate {
        source::FileRoute::Metadata
    } else {
        source::FileRoute::Postings
    });
    let v4_share_key = matches!(read_mode, VixReadMode::Ranged)
        .then(|| u64::try_from(parquet_file.meta.compressed_size).ok())
        .flatten()
        .filter(|&sz| sz > 0)
        .map(|sz| (vix_file_name.clone(), sz));
    let raw = run_evaluation(trace_id, operation, permit, move || {
        let reader = reader_input.open()?;
        // Bidirectional sharing with `V4_DOCS_CACHE`:
        // 1) Before evaluation, seed `VixReader`'s lazy v4 docs handle if a DataFusion
        //    scan already opened this file (0 extra S3 tail GET!).
        // 2) After evaluation, publish any freshly opened v4 handle into `V4_DOCS_CACHE`
        //    so subsequent DataFusion scans reuse it with 0 RTT!
        if let Some((ref key, size)) = v4_share_key
            && reader.is_v4()
            && reader.v4_docs_shared().is_none()
            && let Some(shared) = crate::datafusion::vix_format::get_cached_v4_docs(key, size)
        {
            reader.seed_v4_docs_shared(shared);
        }
        if let Some(answer) = early_exact_access(
            &reader,
            &condition,
            file_records,
            covered_for_access,
            idx_optimize_rule.as_ref(),
        )? {
            if let Some((key, size)) = v4_share_key
                && let Some(shared) = reader.v4_docs_shared()
            {
                crate::datafusion::vix_format::put_cached_v4_docs(key, size, shared);
            }
            return Ok(answer);
        }
        let eval_res = evaluate_vix_index(
            &task_trace_id,
            &reader,
            &condition,
            idx_optimize_rule,
            (start_time, end_time),
            file_in_range,
            file_range,
            bitmap_cache_key,
            full_text_fields.as_deref(),
        );
        if let Some((key, size)) = v4_share_key
            && let Some(shared) = reader.v4_docs_shared()
        {
            crate::datafusion::vix_format::put_cached_v4_docs(key, size, shared);
        }
        eval_res
    })
    .await;
    if let (Some(key), Err(error)) = (reject_key, &raw)
        && !operation.is_cancelled()
        && !is_cancelled_read(error)
    {
        aggregate_reject::CACHE.put(key, error);
    }
    let raw = match raw {
        Err(unservable)
            if docs_equality.is_some()
                && unservable
                    .downcast_ref::<crate::index::AllConditionsSkipped>()
                    .is_some()
                && !operation.is_cancelled() =>
        {
            let (condition, rule) = docs_equality.expect("checked by the match guard");
            return unservable_equality_from_docs(
                trace_id,
                unservable,
                &condition,
                rule,
                parquet_file,
                read_mode,
                operation,
                time_clamp,
                cache_key,
            )
            .await;
        }
        raw => raw?,
    };
    if !operation.is_cancelled()
        && !data_only_all_aggregate
        && !matches!(
            &raw,
            RawVixResult::ExactNoMatch
                | RawVixResult::ExactAllRows(_)
                | RawVixResult::PartialFields
                | RawVixResult::MissingColumn { .. }
        )
    {
        warm_used_sidecar(trace_id, parquet_file, sidecar_access.warm_cache).await;
    }

    let key = parquet_file.key.to_string();
    let (result, has_skipped) = match raw {
        RawVixResult::ExactNoMatch => (VixSearchResult::NoMatch, false),
        RawVixResult::PartialFields => {
            log::info!(
                "[trace_id {trace_id}] search->vix: file: {}, query touches partial-indexed fields, back to datafusion",
                parquet_file.key
            );
            // the whole file must be scanned: all of its rows stay candidates
            return Ok((
                key,
                VixSearchResult::Skipped(SkipReason::PartialFields),
                true,
            ));
        }
        RawVixResult::ExactAllRows(rows) => (
            VixSearchResult::RowIdsSelection {
                row_ids: Arc::new(RowIdBitmap::all_rows(rows)),
                row_group_size: None,
            },
            false,
        ),
        RawVixResult::MissingColumn { field } => {
            log::info!(
                "[trace_id {trace_id}] search->vix: file: {}, docs blob lacks column {field:?} needed by the optimize mode, back to datafusion",
                parquet_file.key
            );
            return Ok((
                key,
                VixSearchResult::Skipped(SkipReason::MissingColumn),
                true,
            ));
        }
        RawVixResult::Count { count, has_skipped } => {
            (VixSearchResult::Count(count as usize), has_skipped)
        }
        RawVixResult::Bitmap {
            bitmap,
            row_count,
            row_group_size,
            has_skipped,
        } => {
            let matched = bitmap.count_set_bits();
            match guard_matched_rows(trace_id, parquet_file, matched, row_count)? {
                Some(result) => {
                    // Every outcome retains its immutable file identity.
                    return match result {
                        VixSearchResult::NoMatch => {
                            // zero matches is deterministic per (condition,
                            // file) — memoize it like any other exact result
                            if !cache_key.is_empty() {
                                vix_result_cache::GLOBAL_CACHE.put(cache_key, CacheEntry::NoMatch);
                            }
                            Ok((key, result, false))
                        }
                        _ => Ok((key, result, true)),
                    };
                }
                None => (
                    // the guard passed => the match set is under the skip
                    // threshold; compress it once here so everything resident
                    // downstream (result cache, FileKey selection, per-query
                    // scan registry) holds the sparse form
                    VixSearchResult::RowIdsSelection {
                        row_ids: Arc::new(RowIdBitmap::from_dense(&bitmap)),
                        row_group_size,
                    },
                    has_skipped,
                ),
            }
        }
        RawVixResult::SelectCandidates {
            candidates,
            row_count,
            row_group_size,
        } => {
            if candidates.is_empty() || parquet_file.meta.records == 0 {
                // zero matches is deterministic per (condition, file)
                if !cache_key.is_empty() {
                    vix_result_cache::GLOBAL_CACHE.put(cache_key, CacheEntry::NoMatch);
                }
                return Ok((key, VixSearchResult::NoMatch, false));
            }
            // NO percent guard here (#27): candidates are bounded by the
            // query limit and merged into the exact global top-N — the
            // guard was pushing a small file's WHOLE row set to the scan
            // branch in place of its <= limit winning rows.
            if row_count != parquet_file.meta.records as u64 {
                return Err(anyhow::anyhow!(
                    "vix index row_count {row_count} does not match file records {}",
                    parquet_file.meta.records,
                ));
            }
            // candidates are exact by construction (no skipped conditions)
            (
                VixSearchResult::SelectCandidates {
                    candidates: Arc::new(candidates),
                    row_group_size,
                },
                false,
            )
        }
        RawVixResult::Histogram {
            histogram,
            has_skipped,
        } => (VixSearchResult::Histogram(histogram), has_skipped),
        RawVixResult::MultiHistogram { rows, has_skipped } => {
            (VixSearchResult::MultiHistogram(rows), has_skipped)
        }
        RawVixResult::TopN {
            groups,
            has_skipped,
        } => (VixSearchResult::TopN(groups), has_skipped),
        RawVixResult::Distinct {
            values,
            has_skipped,
        } => (VixSearchResult::Distinct(values), has_skipped),
        RawVixResult::MinMax { value, has_skipped } => {
            (VixSearchResult::MinMax(value), has_skipped)
        }
    };

    if !cache_key.is_empty()
        && result.get_memory_size() < cfg.limit.inverted_index_result_cache_max_entry_size
    {
        if !has_skipped {
            if let Some(entry) =
                get_cache_entry(result.clone(), idx_optimize_rule_for_cache.as_ref())
            {
                vix_result_cache::GLOBAL_CACHE.put(cache_key, entry);
            }
        } else if let VixSearchResult::RowIdsSelection {
            row_ids,
            row_group_size,
        } = &result
        {
            // the only has_skipped shape (aggregates fall back instead):
            // memoize the candidate rows under the superset key, so the
            // repeat of a residual-filtered query re-applies the filter to
            // cached candidates instead of re-reading postings
            vix_result_cache::GLOBAL_CACHE.put(
                superset_cache_key(&cache_key),
                CacheEntry::RowIds(Arc::clone(row_ids), *row_group_size),
            );
        }
    }
    Ok((key, result, has_skipped))
}

/// The optimize modes [`search_vix_docs_optimized`] implements.
fn docs_equality_mode(rule: Option<&IndexOptimizeMode>) -> bool {
    match rule {
        Some(IndexOptimizeMode::SimpleSelect(limit, _)) => *limit > 0,
        Some(IndexOptimizeMode::SimpleHistogram(..)) | Some(IndexOptimizeMode::SimpleCount) => true,
        _ => false,
    }
}

/// The optimize modes native v4 columnar docs evaluation supports (including
/// general `None` filtered queries returning `NoMatch` or `RowIdsSelection`).
fn docs_native_mode(rule: Option<&IndexOptimizeMode>) -> bool {
    rule.is_none() || docs_equality_mode(rule)
}

fn translate_condition_to_v4_docs(
    cond: &crate::index::Condition,
    allow_partial: bool,
) -> Option<(vortex_index::v4::VixV4DocsExpr, bool)> {
    use crate::index::{Condition, NumericKind};
    use vortex_index::v4::{VixV4DocsExpr, VixV4StrPredicate};

    match cond {
        Condition::NormalizedOr(inner) => translate_condition_to_v4_docs(inner, allow_partial),
        Condition::Equal(field, value) => Some((
            VixV4DocsExpr::StrEq {
                column: field.clone(),
                value: value.clone(),
            },
            false,
        )),
        Condition::NotEqual(field, value) => Some((
            VixV4DocsExpr::StrNotEq {
                column: field.clone(),
                value: value.clone(),
            },
            false,
        )),
        Condition::In(field, values, negated) => Some((
            VixV4DocsExpr::StrIn {
                column: field.clone(),
                values: values.clone(),
                negated: *negated,
            },
            false,
        )),
        Condition::Prefix(field, prefix) => Some((
            VixV4DocsExpr::StrPrefix {
                column: field.clone(),
                prefix: prefix.clone(),
            },
            false,
        )),
        Condition::StrMatch(field, needle, case_sensitive) => Some((
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring(
                field.clone(),
                needle.clone(),
                !*case_sensitive,
            )),
            false,
        )),
        Condition::Regex(field, pattern) => {
            let re = regex::Regex::new(pattern).ok()?;
            Some((
                VixV4DocsExpr::StrPred(VixV4StrPredicate::regex(
                    field.clone(),
                    pattern.clone(),
                    Arc::new(re),
                    false,
                )),
                false,
            ))
        }
        Condition::Like(field, pattern) if allow_partial => {
            let best = crate::index::pruning::like_literal_segments(pattern)?
                .into_iter()
                .max_by_key(String::len)?;
            Some((
                VixV4DocsExpr::StrPred(VixV4StrPredicate::substring(field.clone(), best, false)),
                true,
            ))
        }
        Condition::IsNull(field) => Some((
            VixV4DocsExpr::IsNull {
                column: field.clone(),
            },
            false,
        )),
        Condition::IsNotNull(field) => Some((
            VixV4DocsExpr::IsNotNull {
                column: field.clone(),
            },
            false,
        )),
        Condition::NumericCmp(field, values, negated, kind) => match kind {
            NumericKind::Int => {
                let mut i64_values = Vec::with_capacity(values.len());
                let mut u64_values = Vec::with_capacity(values.len());
                for s in values {
                    let parsed_i64 = s.parse::<i64>().ok();
                    let parsed_u64 = s.parse::<u64>().ok();
                    if parsed_i64.is_none() && parsed_u64.is_none() {
                        return None;
                    }
                    if let Some(v) = parsed_i64 {
                        i64_values.push(v);
                    }
                    if let Some(v) = parsed_u64 {
                        u64_values.push(v);
                    }
                }
                Some((
                    VixV4DocsExpr::IntIn {
                        column: field.clone(),
                        i64_values,
                        u64_values,
                        negated: *negated,
                    },
                    false,
                ))
            }
            NumericKind::Float => {
                let mut parsed = Vec::with_capacity(values.len());
                for s in values {
                    parsed.push(s.parse::<f64>().ok()?);
                }
                Some((
                    VixV4DocsExpr::FloatIn {
                        column: field.clone(),
                        values: parsed,
                        negated: *negated,
                    },
                    false,
                ))
            }
            NumericKind::Bool => {
                let mut parsed = Vec::with_capacity(values.len());
                for s in values {
                    if s.eq_ignore_ascii_case("true") {
                        parsed.push(true);
                    } else if s.eq_ignore_ascii_case("false") {
                        parsed.push(false);
                    } else {
                        return None;
                    }
                }
                Some((
                    VixV4DocsExpr::BoolIn {
                        column: field.clone(),
                        values: parsed,
                        negated: *negated,
                    },
                    false,
                ))
            }
        },
        Condition::And(children) => {
            let mut exprs = Vec::with_capacity(children.len());
            let mut skipped = false;
            for child in children {
                if matches!(child, Condition::All()) {
                    continue;
                }
                match translate_condition_to_v4_docs(child, allow_partial) {
                    Some((e, s)) => {
                        exprs.push(e);
                        skipped |= s;
                    }
                    None if allow_partial => skipped = true,
                    None => return None,
                }
            }
            if exprs.is_empty() {
                None
            } else if exprs.len() == 1 {
                Some((exprs.pop().unwrap(), skipped))
            } else {
                Some((VixV4DocsExpr::And(exprs), skipped))
            }
        }
        Condition::Or(children) => {
            // Every OR branch must be exact (an incomplete OR is not a sound superset).
            let mut exprs = Vec::with_capacity(children.len());
            for child in children {
                let (e, s) = translate_condition_to_v4_docs(child, false)?;
                if s {
                    return None;
                }
                exprs.push(e);
            }
            if exprs.is_empty() {
                None
            } else if exprs.len() == 1 {
                Some((exprs.pop().unwrap(), false))
            } else {
                Some((VixV4DocsExpr::Or(exprs), false))
            }
        }
        _ => None,
    }
}

fn compile_v4_docs_condition(
    condition: &IndexCondition,
    allow_partial: bool,
) -> Option<(vortex_index::v4::VixV4DocsExpr, bool)> {
    if condition.conditions.is_empty() || condition.is_condition_all() {
        return None;
    }
    let mut exprs = Vec::with_capacity(condition.conditions.len());
    let mut skipped = false;
    for cond in &condition.conditions {
        if matches!(cond, crate::index::Condition::All()) {
            continue;
        }
        match translate_condition_to_v4_docs(cond, allow_partial) {
            Some((e, s)) => {
                exprs.push(e);
                skipped |= s;
            }
            None if allow_partial => skipped = true,
            None => return None,
        }
    }
    if exprs.is_empty() {
        None
    } else if exprs.len() == 1 {
        Some((exprs.pop().unwrap(), skipped))
    } else {
        Some((vortex_index::v4::VixV4DocsExpr::And(exprs), skipped))
    }
}

/// A lone string equality the file's term index cannot serve (the field is
/// bloom-only, partially indexed or kept out of the term index) used to send
/// the whole file to the scan branch, which reads `_source` for every
/// matching row before the query's limit applies. The docs columns answer
/// the same equality exactly and in bounded memory, as they do for a file
/// that has no sidecar.
///
/// When the docs columns cannot answer either (no string column of that
/// name, or the read failed), `unservable` is returned: the caller scans the
/// file with the filter re-applied and accounts it exactly as before.
#[allow(clippy::too_many_arguments)]
async fn unservable_equality_from_docs(
    trace_id: &str,
    unservable: anyhow::Error,
    condition: &IndexCondition,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    file: &FileKey,
    read_mode: VixReadMode,
    operation: &Arc<source::ReadOperation>,
    time_clamp: Option<(i64, i64)>,
    cache_key: String,
) -> anyhow::Result<(String, VixSearchResult, bool)> {
    match search_vix_docs_optimized(
        trace_id,
        condition,
        idx_optimize_rule,
        file,
        read_mode,
        operation,
        time_clamp,
        cache_key,
    )
    .await
    {
        Ok((_, VixSearchResult::Skipped(SkipReason::NativeDocs), _)) => Err(unservable),
        Err(error) if !operation.is_cancelled() && !is_cancelled_read(&error) => {
            log::warn!(
                "[trace_id {trace_id}] search->vix: the term index of {} cannot serve the equality \
                 and its docs columns could not be read, scanning with the filter re-applied: \
                 {error:#}",
                file.key
            );
            Err(unservable)
        }
        answered => answered,
    }
}

/// Native exact-equality evaluation over a core file's docs columns.
/// SimpleSelect returns bounded timestamp candidates for the global pruner;
/// SimpleHistogram streams the equality column and timestamp directly into
/// fixed counters; SimpleCount counts the equality column alone (plus
/// `_timestamp` only for a window-straddling file). No path reads `_source`
/// or a `.vxi` sidecar.
#[allow(clippy::too_many_arguments)]
async fn search_vix_docs_optimized(
    trace_id: &str,
    condition: &IndexCondition,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    file: &FileKey,
    read_mode: VixReadMode,
    operation: &Arc<source::ReadOperation>,
    time_clamp: Option<(i64, i64)>,
    cache_key: String,
) -> anyhow::Result<(String, VixSearchResult, bool)> {
    if operation.is_cancelled() {
        return Err(vortex_index::VixError::Cancelled.into());
    }
    if !docs_native_mode(idx_optimize_rule.as_ref()) {
        log::info!(
            "[trace_id {trace_id}] search->vix: native docs file {} cannot use native docs \
             evaluation for optimize mode {idx_optimize_rule:?}; back to datafusion",
            file.key,
        );
        return Ok((
            file.key.clone(),
            VixSearchResult::Skipped(SkipReason::NativeDocs),
            true,
        ));
    }
    let cache_mode = idx_optimize_rule.clone();
    let allow_partial = idx_optimize_rule.is_none();
    let single_eq = condition.single_equal_term();
    let compiled_v4 = compile_v4_docs_condition(condition, allow_partial);
    if compiled_v4.is_none() && (single_eq.is_none() || idx_optimize_rule.is_none()) {
        log::info!(
            "[trace_id {trace_id}] search->vix: native docs file {} has no supported native docs \
             for evaluation; back to datafusion",
            file.key,
        );
        return Ok((
            file.key.clone(),
            VixSearchResult::Skipped(SkipReason::NativeDocs),
            true,
        ));
    }

    let permit = source::acquire_evaluation(operation).await?;
    let account = file.account.clone();
    let key = file.key.clone();
    let ranged = match read_mode {
        VixReadMode::Ranged => u64::try_from(file.meta.compressed_size)
            .ok()
            .filter(|size| *size > 0)
            .zip(tokio::runtime::Handle::try_current().ok())
            .map(|(size, handle)| {
                VixDocsInput::Ranged {
                    key: key.clone(),
                    size,
                    source: Arc::new(LadderRangeSource::new(
                        account.clone(),
                        &key,
                        size,
                        handle,
                    )),
                }
            }),
        VixReadMode::Cached => None,
    };
    let input = if let Some(input) = ranged {
        input
    } else {
        if matches!(read_mode, VixReadMode::Ranged) {
            return Err(collect::AggregateFallback("unknown ranged object size").into());
        }
        permit.reserve_owned(
            usize::try_from(file.meta.compressed_size)
                .map_err(|_| collect::AggregateFallback("invalid whole-object size"))?,
        )?;
        let bytes = load_whole_object(operation, &account, &key, file.meta.compressed_size).await?;
        VixDocsInput::Bytes(bytes)
    };

    let whole_file_bucket = fully_covered_file_histogram_bucket(
        file,
        time_clamp.is_none(),
        idx_optimize_rule.as_ref(),
    )?;
    let task_mode = idx_optimize_rule;
    operation.set_route(source::FileRoute::NativeDocs);
    let evaluated = run_evaluation(trace_id, operation, permit, move || {
        let docs = input.open()?;
        let row_count = docs.row_count();
        let row_group_size = u32::try_from(docs.row_group_size())
            .ok()
            .filter(|size| *size > 0);
        if let (Some(v4), Some((expr, expr_skipped))) = (docs.as_v4(), compiled_v4.as_ref()) {
            let (result, has_skipped) = match task_mode {
                Some(IndexOptimizeMode::SimpleSelect(limit, ascend)) => {
                    let r = v4
                        .eval_docs_expr_top_n(expr, time_clamp, limit, ascend)?
                        .map(|candidates| VixSearchResult::SelectCandidates {
                            candidates: Arc::new(candidates),
                            row_group_size,
                        });
                    (r, false)
                }
                Some(IndexOptimizeMode::SimpleHistogram(
                    min_value,
                    bucket_width,
                    num_buckets,
                    ts_offset,
                )) => {
                    let r = if let Some(bucket) = whole_file_bucket {
                        v4.eval_docs_expr_count(expr, None)?.map(|count| {
                            let mut histogram = vec![0u64; num_buckets];
                            histogram[bucket] = count;
                            VixSearchResult::Histogram(histogram)
                        })
                    } else {
                        v4.eval_docs_expr_histogram(
                            expr,
                            time_clamp,
                            min_value,
                            bucket_width,
                            num_buckets,
                            ts_offset,
                        )?
                        .map(VixSearchResult::Histogram)
                    };
                    (r, false)
                }
                Some(IndexOptimizeMode::SimpleCount) => {
                    let r = v4
                        .eval_docs_expr_count(expr, time_clamp)?
                        .map(|count| VixSearchResult::Count(count as usize));
                    (r, false)
                }
                None => {
                    let r = match v4.eval_docs_expr_row_ids(expr, time_clamp)? {
                        None => None,
                        Some(ids) if ids.is_empty() => Some(VixSearchResult::NoMatch),
                        Some(ids) => {
                            // If partial-superset evaluation matched >70% of the file, let
                            // DataFusion scan sequentially instead of row-id gather overhead.
                            if *expr_skipped
                                && (ids.len() as u64).saturating_mul(10)
                                    > row_count.saturating_mul(7)
                            {
                                None
                            } else {
                                let bitmap = if ids.len() as u64 == row_count {
                                    RowIdBitmap::all_rows(row_count as u32)
                                } else {
                                    RowIdBitmap::from_row_ids(row_count as usize, ids)
                                };
                                Some(VixSearchResult::RowIdsSelection {
                                    row_ids: Arc::new(bitmap),
                                    row_group_size,
                                })
                            }
                        }
                    };
                    (r, *expr_skipped)
                }
                _ => unreachable!("unsupported optimize mode rejected before task spawn"),
            };
            return Ok::<_, anyhow::Error>((result, row_count, false, has_skipped));
        }

        // Legacy v3 fallback: single exact string equality only.
        let Some((task_field, needle)) = single_eq else {
            return Ok((None, row_count, false, true));
        };
        let Some(task_mode) = task_mode else {
            return Ok((None, row_count, false, true));
        };
        let result = match task_mode {
            IndexOptimizeMode::SimpleSelect(limit, ascend) => docs
                .eq_string_top_n(&task_field, &needle, time_clamp, limit, ascend)
                .map(|candidates| {
                    candidates.map(|candidates| VixSearchResult::SelectCandidates {
                        candidates: Arc::new(candidates),
                        row_group_size,
                    })
                }),
            IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, num_buckets, ts_offset) => {
                if let Some(bucket) = whole_file_bucket {
                    docs.eq_string_count(&task_field, &needle, None)
                        .map(|count| {
                            count.map(|count| {
                                let mut histogram = vec![0u64; num_buckets];
                                histogram[bucket] = count;
                                VixSearchResult::Histogram(histogram)
                            })
                        })
                } else {
                    docs.eq_string_histogram(
                        &task_field,
                        &needle,
                        time_clamp,
                        min_value,
                        bucket_width,
                        num_buckets,
                        ts_offset,
                    )
                    .map(|histogram| histogram.map(VixSearchResult::Histogram))
                }
            }
            IndexOptimizeMode::SimpleCount => docs
                .eq_string_count(&task_field, &needle, time_clamp)
                .map(|count| count.map(|count| VixSearchResult::Count(count as usize))),
            _ => unreachable!("unsupported optimize mode rejected before task spawn"),
        }?;
        let column_absent = result.is_none()
            && docs.columns_complete()
            && !docs
                .column_presence()
                .iter()
                .any(|(name, _)| name == &task_field);
        Ok::<_, anyhow::Error>((result, row_count, column_absent, false))
    })
    .await?;

    let (result, row_count, column_absent, has_skipped) = evaluated;
    let expected_rows = u64::try_from(file.meta.records).map_err(|_| {
        anyhow::anyhow!(
            "[trace_id {trace_id}] native docs file {key} has negative record count {}",
            file.meta.records
        )
    })?;
    if row_count != expected_rows {
        return Err(anyhow::anyhow!(
            "[trace_id {trace_id}] native vix docs row_count {row_count} does not match \
             metadata records {expected_rows} for {key}"
        ));
    }
    let Some(result) = result else {
        if column_absent {
            if !cache_key.is_empty() {
                vix_result_cache::GLOBAL_CACHE.put(cache_key, CacheEntry::NoMatch);
            }
            return Ok((key, VixSearchResult::NoMatch, false));
        }
        log::info!(
            "[trace_id {trace_id}] search->vix: native docs file {key} could not evaluate \
             condition natively; back to datafusion",
        );
        return Ok((key, VixSearchResult::Skipped(SkipReason::NativeDocs), true));
    };

    let no_match = match &result {
        VixSearchResult::NoMatch => true,
        VixSearchResult::RowIdsSelection { row_ids, .. } => row_ids.is_empty(),
        VixSearchResult::SelectCandidates { candidates, .. } => candidates.is_empty(),
        VixSearchResult::Histogram(histogram) => histogram.iter().all(|count| *count == 0),
        VixSearchResult::Count(count) => *count == 0,
        _ => unreachable!("native docs evaluation only returns select, histogram or count"),
    };
    if no_match {
        if !cache_key.is_empty() {
            vix_result_cache::GLOBAL_CACHE.put(cache_key, CacheEntry::NoMatch);
        }
        return Ok((key, VixSearchResult::NoMatch, false));
    }

    let cfg = get_config();
    if !cache_key.is_empty()
        && result.get_memory_size() < cfg.limit.inverted_index_result_cache_max_entry_size
    {
        if !has_skipped {
            if let Some(entry) = get_cache_entry(result.clone(), cache_mode.as_ref()) {
                vix_result_cache::GLOBAL_CACHE.put(cache_key, entry);
            }
        } else if let VixSearchResult::RowIdsSelection {
            row_ids,
            row_group_size,
        } = &result
        {
            vix_result_cache::GLOBAL_CACHE.put(
                superset_cache_key(&cache_key),
                CacheEntry::RowIds(Arc::clone(row_ids), *row_group_size),
            );
        }
    }
    Ok((key, result, has_skipped))
}

/// Evaluate one opened `.vix` index against the condition (and optional
/// optimize mode). Pure and synchronous over the reader — the reader decides
/// whether reads are in-memory or ranged, which is exactly what the
/// cached/ranged parity tests pivot on.
#[allow(clippy::too_many_arguments)]
fn evaluate_vix_index(
    trace_id: &str,
    reader: &VixReader,
    condition: &IndexCondition,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    time_range: (i64, i64),
    file_in_range: bool,
    file_range: Option<(i64, i64)>,
    bitmap_cache_key: Option<String>,
    full_text_fields: Option<&[String]>,
) -> anyhow::Result<RawVixResult> {
    let absent_or_enabled = get_config().limit.vix_absent_or_pruning_enabled;
    let simplified = absent_or::simplify(
        reader,
        condition,
        absent_or_enabled,
    );
    let condition = simplified.as_ref().unwrap_or(condition);
    evaluate_vix_index_with_flags(
        trace_id,
        reader,
        condition,
        idx_optimize_rule,
        time_range,
        file_in_range,
        file_range,
        bitmap_cache_key,
        full_text_fields,
        get_config().limit.vix_topn_empty_filter_first_enabled,
        absent_or_enabled,
    )
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn evaluate_vix_index_with_empty_topn(
    trace_id: &str,
    reader: &VixReader,
    condition: &IndexCondition,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    time_range: (i64, i64),
    file_in_range: bool,
    file_range: Option<(i64, i64)>,
    bitmap_cache_key: Option<String>,
    full_text_fields: Option<&[String]>,
    empty_filter_first: bool,
) -> anyhow::Result<RawVixResult> {
    evaluate_vix_index_with_flags(
        trace_id,
        reader,
        condition,
        idx_optimize_rule,
        time_range,
        file_in_range,
        file_range,
        bitmap_cache_key,
        full_text_fields,
        empty_filter_first,
        get_config().limit.vix_absent_or_pruning_enabled,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_vix_index_with_flags(
    trace_id: &str,
    reader: &VixReader,
    condition: &IndexCondition,
    idx_optimize_rule: Option<IndexOptimizeMode>,
    time_range: (i64, i64),
    file_in_range: bool,
    file_range: Option<(i64, i64)>,
    bitmap_cache_key: Option<String>,
    full_text_fields: Option<&[String]>,
    empty_filter_first: bool,
    absent_or_enabled: bool,
) -> anyhow::Result<RawVixResult> {
    vortex_index::check_read_cancelled()?;
    let (start_time, end_time) = time_range;

    // Validate the current query scope, never the historical file's whole
    // FTS inventory — from the footer's field table (every docs column with
    // its index capability; zero IO). The scan re-applies full-text
    // predicates per COLUMN: a scope field that is not a column of this
    // file is NULL in every scanned row and can match nothing, so it is
    // simply omitted; a scope field that IS a column but is not token-
    // indexed here (the full-text configuration grew after the file was
    // written) can match rows the index never sees, so no full-text
    // predicate is servable for this file (`fulltext_servable = false`:
    // those conjuncts skip, the exact conjuncts still narrow or eliminate
    // the file — previously the WHOLE file went to the scan before any
    // other conjunct was consulted). A partial field keeps that whole-file
    // bail: its value terms are incomplete.
    let mut fulltext_servable = true;
    // the query's full-text scope as given (every scope field, token-indexed
    // here or not): what the scan branch's `match_all` rebuild reads, so
    // what the in-index residual filter must read too
    let scope_full_text_fields: &[String] = full_text_fields.unwrap_or(&[]);
    let full_text_fields = if condition.uses_full_text() {
        let Some(fields) = full_text_fields else {
            return Ok(RawVixResult::PartialFields);
        };
        if !reader.has_index() {
            return Ok(RawVixResult::PartialFields);
        }
        let mut available = Vec::with_capacity(fields.len());
        for field in fields {
            if reader.partial_fields().contains(field) {
                return Ok(RawVixResult::PartialFields);
            }
            if reader.fts_fields().contains(field) {
                available.push(field.clone());
            } else if reader.has_field(field) {
                log::info!(
                    "[trace_id {trace_id}] search->vix: full-text field {field:?} is a column of this file but not token-indexed; full-text conjuncts are skipped for it"
                );
                fulltext_servable = false;
            }
        }
        available.sort_unstable();
        available.dedup();
        Some(available)
    } else {
        None
    };

    // M16 §4 chunk-decidable equality: a COUNT-SHAPED aggregate whose whole
    // condition is one numeric equality/IN conjunct the term index cannot
    // serve for this file (bloom-only demoted numerics, partial fields)
    // can still be answered EXACTLY from the per-column chunk stats — a
    // chunk with `present == 0` (or every probed value outside [min, max])
    // matches nothing, `present == rows && min == max == value` matches
    // everything, and only inconclusive chunks decode the one column.
    // Fields the index serves (Term capability, or an exact absence proof)
    // keep the postings path — it is cheaper and result-cached.
    let stats_eq: Option<BooleanBuffer> = if matches!(
        idx_optimize_rule,
        Some(IndexOptimizeMode::SimpleCount)
            | Some(IndexOptimizeMode::SimpleHistogram(..))
            | Some(IndexOptimizeMode::SimpleCountField(..))
            | Some(IndexOptimizeMode::SimpleMinMax(..))
    ) && let Some((field, values, kind)) =
        condition.single_numeric_eq()
        && !matches!(
            field_capability(reader, field),
            FieldCap::Term | FieldCap::Absent
        ) {
        let served = collect::stats_eq_bitmap(reader, field, values, kind)?;
        if served.is_some() {
            log::debug!(
                "[trace_id {trace_id}] search->vix: chunk stats decide the skipped \
                 equality on {field:?} exactly (M16 §4)",
            );
        }
        served
    } else {
        None
    };

    let aggregate = idx_optimize_rule
        .as_ref()
        .is_some_and(|mode| !matches!(mode, IndexOptimizeMode::SimpleSelect(..)));
    if aggregate {
        let group_fields: &[String] = match idx_optimize_rule.as_ref() {
            Some(IndexOptimizeMode::SimpleTopN(fields, ..)) => fields,
            Some(IndexOptimizeMode::SimpleDistinct(field, ..))
            | Some(IndexOptimizeMode::SimpleMultiHistogram(.., field)) => {
                std::slice::from_ref(field)
            }
            _ => &[],
        };
        if group_fields.iter().any(|field| {
            reader.partial_fields().contains(field) || reader.field_oversize_skips(field) != 0
        }) {
            return Err(collect::AggregateFallback("incomplete aggregate grouping field").into());
        }
    }

    // #40 index-off route: a column-store-only file (`index=none`) can
    // answer NOTHING but condition-free evals — its dictionary is empty BY
    // DESIGN, so every absence proof is void. Bail the WHOLE file to the
    // scan branch (the same Skipped + add-filter-back handling as
    // PartialFields) for ANY real condition shape: per-field capability
    // covers the named-field conditions, but IsNull/IsNotNull/MatchAll
    // bypass per-field capability entirely, so only a whole-file bail is
    // safe (a NoMatch here would silently drop rows).
    if stats_eq.is_none() && !reader.has_index() && !condition.is_condition_all() {
        return Ok(RawVixResult::PartialFields);
    }

    // Evaluate oversize-skip and OR/LIKE stored-type safety at CONJUNCT
    // granularity: unsafe conjuncts skip and force DataFusion filter-back, while
    // safe sibling conjuncts in the top-level AND still prune files and rows.
    // Only bail the whole file (PartialFields) when zero conjuncts remain safe.
    let docs = reader.detached_docs();
    let safe_conjuncts: Vec<bool> = if stats_eq.is_some() {
        vec![true; condition.conditions.len()]
    } else {
        let mut safe = Vec::with_capacity(condition.conditions.len());
        for conjunct in &condition.conditions {
            let has_oversize = conjunct
                .get_schema_fields(&[])
                .iter()
                .any(|field| reader.field_oversize_skips(field) != 0);
            let ok = !has_oversize
                && crate::index::pruning::conjunct_candidates_safe(conjunct, reader, &docs)
                    .map_err(|e| {
                        e.context(format!("[trace_id {trace_id}] OR/LIKE coverage check"))
                    })?;
            safe.push(ok);
        }
        let has_or_conjunct = condition
            .conditions
            .iter()
            .any(|c| matches!(c, crate::index::Condition::Or(_)));
        if !condition.conditions.is_empty() && !has_or_conjunct && safe.iter().all(|&ok| !ok) {
            return Ok(RawVixResult::PartialFields);
        }
        safe
    };

    // build the per-file query. Fields the file carries without raw-value
    // term capability skip their condition (has_skipped => add filter
    // back); fields NO document carries evaluate to the exact empty result
    // (the file is eliminated, not scanned). match_all values tokenize with
    // the canonical index tokenizer (the writer's).
    let drop_absent_or_arms = absent_or_enabled
        && reader.has_index()
        && reader.columns_complete();
    let (query, verdicts) = match condition.to_vix_query_detailed_with_arm_guard(
        trace_id,
        &|field| field_capability(reader, field),
        &index_match_all_tokens,
        fulltext_servable,
        &|idx| safe_conjuncts.get(idx).copied().unwrap_or(true),
        drop_absent_or_arms,
        &|arm, cap| {
            crate::index::pruning::arm_candidates_safe(arm, cap, reader, &docs).unwrap_or(false)
        },
    ) {
        Ok(built) => built,
        // M16 §4: the whole condition is ONE skipped conjunct
        // (AllConditionsSkipped) — but the stats bitmap serves it exactly,
        // so evaluate as condition-all with the override in eval_bitmap
        Err(_) if stats_eq.is_some() => (
            vortex_index::VixQuery::All,
            vec![crate::index::ConjunctVerdict::Exact; condition.conditions.len()],
        ),
        Err(e) => return Err(e),
    };
    // the conjuncts the index did not answer exactly (skipped, token
    // superset, or a phrase whose token AND is a superset): what the row-id
    // contract re-applies downstream and the aggregate residual re-evaluates
    let inexact: Vec<usize> = verdicts
        .iter()
        .enumerate()
        .filter(|(_, verdict)| **verdict != crate::index::ConjunctVerdict::Exact)
        .map(|(index, _)| index)
        .collect();
    let has_skipped = !inexact.is_empty();
    // the active scope wraps the query only while full-text leaves are
    // evaluated; token supersets of fts-field equalities carry their own
    // single-field scope
    let query = match full_text_fields {
        Some(fields) if fulltext_servable => vortex_index::VixQuery::FullText {
            fields,
            query: Box::new(query),
        },
        _ => query,
    };
    // M16 §4: the (single) skipped conjunct is served exactly by the stats
    // bitmap — the evaluation is no longer a weaker predicate
    let has_skipped = has_skipped && stats_eq.is_none();
    // A superset under an aggregate or LIMIT-select mode is refined to the
    // exact match set in the index phase (`residual`, below the bitmap
    // memo) — an aggregate falls to the scan branch when the refinement is
    // refused, a select keeps its superset candidates for the scan.

    // This answer precedes docs availability and posting evaluation. Only a
    // whole-file single bucket and the entire ALL/positive same-field IN
    // predicate can reuse raw value counts; all other shapes use exact rows.
    if file_in_range
        && !has_skipped
        && let Some(file_range) = file_range
        && let Some(IndexOptimizeMode::SimpleMultiHistogram(min, max, width, offset, field)) =
            idx_optimize_rule.as_ref()
    {
        if let [crate::index::Condition::In(predicate_field, values, false)] =
            condition.conditions.as_slice()
            && predicate_field == field
        {
            if let Some(rows) = collect::single_bucket_value_counts(
                reader, field, values, file_range, time_range, *min, *max, *width, *offset,
            )? {
                return Ok(RawVixResult::MultiHistogram {
                    rows,
                    has_skipped: false,
                });
            }
        } else if condition.is_condition_all()
            && let Some(label) = collect::single_bucket_histogram_label(
                file_range, time_range, *min, *max, *width, *offset,
            )?
            && let Some(groups) = collect::unfiltered_top_n(reader, field, usize::MAX, false)?
        {
            let rows = groups
                .into_iter()
                .map(|(mut key, count)| {
                    key.remove(0).map(|value| (label, value, count)).ok_or(
                        collect::AggregateFallback("NULL aggregate group requires scan"),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(RawVixResult::MultiHistogram {
                rows,
                has_skipped: false,
            });
        }
    }

    // Complete single-field dictionary answers precede docs-column fallback;
    // neither route may produce a truncated per-file aggregate.
    let single_group_field = match idx_optimize_rule.as_ref() {
        Some(IndexOptimizeMode::SimpleTopN(fields, ..)) if fields.len() == 1 => {
            Some(fields[0].clone())
        }
        Some(IndexOptimizeMode::SimpleDistinct(field, ..)) => Some(field.clone()),
        _ => None,
    }
    // grouping on `_source` itself must never ride the fast paths (see
    // collect::missing_docs_column): the scan branch streams it instead
    .filter(|field| field != vortex_index::SOURCE_COL_NAME);
    let index_only_field = single_group_field
        .clone()
        .filter(|_| condition.is_condition_all() && file_in_range);

    let row_group_size = u32::try_from(reader.row_group_size())
        .ok()
        .filter(|v| *v > 0);

    // the per-row match bitmap; every mode but the pure count fast path
    // needs it. AND with `_timestamp in [start_time, end_time)` when the
    // file is only partially inside the query range (inclusive start,
    // exclusive end — the query layer's time-range convention).
    //
    // The pre-clamp condition bitmap is time-independent; for straddling
    // files it is memoized under `bitmap_cache_key` so a sliding window
    // re-clamps a cached bitmap instead of re-decoding dense postings.
    // The clamp-free no-rule key is byte-identical to the MAIN result-cache
    // key of a covered-file no-rule query on the same (condition, file),
    // and the main hit path serves entries under it as exact — so EXACT
    // bitmaps memoize under the key itself and SUPERSET bitmaps (this
    // evaluation has `has_skipped`) under `superset_cache_key`, which the
    // main path serves with the filter re-applied (#34). A superset
    // evaluation may re-clamp either memo (exact ⊆ superset of itself); an
    // exact evaluation only the exact one.
    let superset_bitmap = |reader: &VixReader| -> anyhow::Result<BooleanBuffer> {
        // M16 §4: the chunk-stats-decided equality bitmap replaces the index
        // evaluation outright (exact by construction); only the window
        // clamp still applies. Deliberately outside the bitmap memo — the
        // memo's entries are index-derived and shared with other shapes.
        if let Some(stats_bitmap) = &stats_eq {
            let mut bitmap = stats_bitmap.clone();
            if !file_in_range {
                bitmap = &bitmap & &reader.timestamp_range(start_time, end_time)?;
            }
            return Ok(bitmap);
        }
        let memo = |key: &str| match vix_result_cache::GLOBAL_CACHE.get(key, None) {
            Some(VixSearchResult::RowIdsSelection { row_ids, .. })
                if row_ids.num_rows() == reader.row_count() as usize =>
            {
                // materialize the dense form for the eval pipeline; for
                // the sparse sets the cache holds this is cheaper than
                // the full-buffer deep clone it replaced
                Some(row_ids.to_dense())
            }
            Some(VixSearchResult::NoMatch) => {
                Some(BooleanBuffer::new_unset(reader.row_count() as usize))
            }
            _ => None,
        };
        let cached: Option<BooleanBuffer> = bitmap_cache_key.as_deref().and_then(|key| {
            memo(key).or_else(|| {
                has_skipped
                    .then(|| memo(&superset_cache_key(key)))
                    .flatten()
            })
        });
        let mut bitmap = match cached {
            Some(bitmap) => bitmap,
            None => {
                let bitmap = reader.eval(&query)?;
                if let Some(key) = bitmap_cache_key.as_deref() {
                    let entry = CacheEntry::RowIds(
                        Arc::new(RowIdBitmap::from_dense(&bitmap)),
                        row_group_size,
                    );
                    if entry.get_memory_size()
                        < get_config()
                            .limit
                            .inverted_index_result_cache_max_entry_size
                    {
                        let key = if has_skipped {
                            superset_cache_key(key)
                        } else {
                            key.to_string()
                        };
                        vix_result_cache::GLOBAL_CACHE.put(key, entry);
                    }
                }
                bitmap
            }
        };
        // DESIGN-COLD-MISS §2 S3: an index miss needs no window clamp — the
        // clamp is a docs `_timestamp` read on files that straddle the
        // window (a data-object GET on a cold reader), and AND with an empty
        // bitmap is the empty bitmap.
        if !file_in_range && bitmap.count_set_bits() > 0 {
            bitmap = &bitmap & &reader.timestamp_range(start_time, end_time)?;
        }
        Ok(bitmap)
    };

    // A group-by over zero exact input rows contributes no groups, even when
    // a grouping column is absent. Inexact predicates keep the schema-first
    // fallback; an evaluation/admission error is never an emptiness proof.
    let early_bitmap = if empty_filter_first
        && matches!(idx_optimize_rule.as_ref(), Some(IndexOptimizeMode::SimpleTopN(fields, ..))
            if !fields.is_empty() && fields.len() <= config::meta::inverted_index::MAX_SIMPLE_TOPN_FIELDS)
        && reader.has_index()
        && !condition.is_condition_all()
        && !condition.uses_full_text()
        && !has_skipped
        && condition.get_schema_fields(&[]).iter().all(|field| {
            !reader.partial_fields().contains(field) && !reader.fts_fields().contains(field)
        }) {
        let bitmap = superset_bitmap(reader)?;
        if bitmap.count_set_bits() == 0 {
            return Ok(RawVixResult::TopN {
                groups: Vec::new(),
                has_skipped: false,
            });
        }
        Some(reader.retain_query_bitmap(bitmap)?)
    } else {
        None
    };

    // every non-`_timestamp` docs column a fast path reads must exist in
    // this file; files predating the setting fall back to a scan — EXCEPT a
    // single-field TopN/Distinct group field, which the arms below can serve
    // from the term dictionary (filtered via postings when a condition
    // applies), so its absence as a docs column is not disqualifying, and
    // the M16 count/min-max arms, which prove exact empty contributions for
    // absent columns on columns-complete files themselves
    if let Some(rule) = idx_optimize_rule.as_ref()
        && index_only_field.is_none()
        && !matches!(
            rule,
            IndexOptimizeMode::SimpleCountField(..) | IndexOptimizeMode::SimpleMinMax(..)
        )
        && let Some(field) = collect::missing_docs_column(reader, rule)?
        && single_group_field.as_deref() != Some(field.as_str())
    {
        return Ok(RawVixResult::MissingColumn { field });
    }

    // Residual filtering in the index phase: an aggregate over a superset
    // bitmap point-reads the candidates' predicate columns and evaluates
    // the whole condition on them (the scan branch's own physical
    // expression), so the collectors below run on the EXACT match set and
    // the file's result memoises as exact. The superset itself was just
    // memoised under the superset key by `superset_bitmap`. A refused
    // refinement (too many candidates, a column this file cannot serve)
    // is the pre-existing scan-branch fallback, with the reason counted.
    //
    // A LIMIT select is refined the same way: exact per-file candidates are
    // what the best-first order and the pruner's early stop run on, so a
    // superset select (a `str_match` / equality on a token-indexed field)
    // stops after the newest files hold `limit` verified rows instead of
    // sending every file's candidates to a scan that must see them all
    // before its TopK can answer. A refused select keeps today's superset
    // contract — the candidate rows go to the scan branch with the filter
    // re-applied — and the refusal is counted as a fast-path fallback.
    let select = matches!(idx_optimize_rule, Some(IndexOptimizeMode::SimpleSelect(..)));
    let residual: Option<BooleanBuffer> = if (aggregate || select) && has_skipped {
        let superset = superset_bitmap(reader)?;
        let shape = if select {
            residual::Shape::Select
        } else {
            residual::Shape::Aggregate
        };
        match residual::refine_superset(
            reader,
            condition,
            &inexact,
            scope_full_text_fields,
            &superset,
            shape,
        )? {
            Ok(exact) => {
                log::debug!(
                    "[trace_id {trace_id}] search->vix: residual filter kept {} of {} candidate rows",
                    exact.count_set_bits(),
                    superset.count_set_bits(),
                );
                Some(exact)
            }
            Err(refusal) if aggregate => {
                return Err(collect::AggregateFallback(refusal.reason()).into());
            }
            Err(refusal) => {
                log::debug!(
                    "[trace_id {trace_id}] search->vix: select keeps the superset of {} candidate rows: {}",
                    superset.count_set_bits(),
                    refusal.reason(),
                );
                metrics::VIX_FAST_PATH_FALLBACK_TOTAL
                    .with_label_values(&[refusal.reason()])
                    .inc();
                None
            }
        }
    } else {
        None
    };
    let has_skipped = has_skipped && residual.is_none();
    // every arm below reads the match set through this: the refined exact
    // bitmap when there is one, else the (exact, memoised) index bitmap
    let eval_bitmap = |reader: &VixReader| -> anyhow::Result<BooleanBuffer> {
        match (&early_bitmap, &residual) {
            (Some(bitmap), _) => Ok(bitmap.as_ref().clone()),
            (_, Some(exact)) => Ok(exact.clone()),
            (None, None) => superset_bitmap(reader),
        }
    };
    // the query-side shortcuts (`reader.count(&query)`, single-term plist
    // cursors) count the INDEX query; under a refinement that is the
    // superset, so they are off — like under the stats-decided bitmap
    let query_is_exact = stats_eq.is_none() && residual.is_none();

    match idx_optimize_rule {
        Some(IndexOptimizeMode::SimpleCount) => {
            let count = if !query_is_exact {
                // the stats-decided or residual-refined bitmap IS the
                // predicate (the dictionary `count(&query)` would count the
                // weaker conjunct-skipped query)
                eval_bitmap(reader)?.count_set_bits() as u64
            } else if file_in_range {
                reader.count(&query)?
            } else if !has_skipped
                && reader.zone_chunks().is_some()
                && let Some(cursor) = reader.single_term_plist_cursor(&query)?
            {
                // dense out-of-row term on a window-straddling file: rank
                // diffs per zone chunk instead of decoding the whole list
                // into a bitmap (stage 4 of the plist design)
                collect::ranked_count_in_window(reader, &cursor, start_time, end_time)?
            } else {
                eval_bitmap(reader)?.count_set_bits() as u64
            };
            Ok(RawVixResult::Count { count, has_skipped })
        }
        Some(IndexOptimizeMode::SimpleSelect(limit, ascend)) if !has_skipped => {
            // exact candidates only: no condition skipped, or the skipped
            // ones refined by the residual above — every candidate row
            // survives the filter, so the pruner may count it. A refused
            // superset select falls to the row-id arm below.
            let bitmap = eval_bitmap(reader)?;
            let candidates = collect::simple_select(reader, &bitmap, limit, ascend)?;
            Ok(RawVixResult::SelectCandidates {
                candidates,
                row_count: reader.row_count(),
                row_group_size,
            })
        }
        Some(IndexOptimizeMode::SimpleHistogram(
            min_value,
            bucket_width,
            num_buckets,
            ts_offset,
        )) => {
            // Most immutable log files span only a few seconds while UI
            // histogram buckets span a minute or more. If this fully covered
            // file lies in one bucket, count the predicate from the term's
            // `doc_count` and never open its potentially MB-sized postings
            // record or `_timestamp` chunks.
            if !has_skipped
                && file_in_range
                && let Some(bucket) = collect::whole_file_histogram_bucket(
                    reader,
                    min_value,
                    bucket_width,
                    num_buckets,
                    ts_offset,
                )?
            {
                let count = if !query_is_exact {
                    eval_bitmap(reader)?.count_set_bits() as u64
                } else {
                    reader.count(&query)?
                };
                let mut histogram = vec![0u64; num_buckets];
                histogram[bucket] = count;
                return Ok(RawVixResult::Histogram {
                    histogram,
                    has_skipped: false,
                });
            }
            // dense out-of-row term with a zone table: per-chunk rank diffs
            // fold straight into buckets, only bucket-straddling chunks
            // decode (stage 4 of the plist design). The grid IS the query
            // window, so out-of-window rows drop identically to the
            // time-clamped bitmap path.
            if query_is_exact
                && !has_skipped
                && reader.zone_chunks().is_some()
                && let Some(cursor) = reader.single_term_plist_cursor(&query)?
            {
                let histogram = collect::ranked_simple_histogram(
                    reader,
                    &cursor,
                    min_value,
                    bucket_width,
                    num_buckets,
                    ts_offset,
                    (start_time, end_time),
                )?;
                return Ok(RawVixResult::Histogram {
                    histogram,
                    has_skipped,
                });
            }
            let bitmap = eval_bitmap(reader)?;
            let histogram = collect::simple_histogram(
                reader,
                &bitmap,
                min_value,
                bucket_width,
                num_buckets,
                ts_offset,
            )?;
            Ok(RawVixResult::Histogram {
                histogram,
                has_skipped,
            })
        }
        Some(IndexOptimizeMode::SimpleMultiHistogram(
            min_value,
            max_value,
            bucket_width,
            ts_offset,
            breakdown_field,
        )) => {
            let bitmap = eval_bitmap(reader)?;
            let complete_file_range = file_range.filter(|&(min, max)| {
                file_in_range && min <= max && min >= time_range.0 && max < time_range.1
            });
            let rows = collect::simple_multi_histogram(
                reader,
                &bitmap,
                min_value,
                max_value,
                bucket_width,
                ts_offset,
                &breakdown_field,
                complete_file_range,
            )?;
            Ok(RawVixResult::MultiHistogram { rows, has_skipped })
        }
        Some(IndexOptimizeMode::SimpleCountField(field)) => {
            // `_source` never rides a fast path (full-column materialization
            // hazard); the detector cannot emit it — defense in depth
            if field == vortex_index::SOURCE_COL_NAME {
                return Ok(RawVixResult::MissingColumn { field });
            }
            if !collect::docs_column_available(reader, &field)? {
                // M16: a columns-complete file proves the absent field never
                // occurs — its count contribution is EXACTLY zero; anything
                // else scans (its `_source` may hide values)
                return if reader.columns_complete() {
                    Ok(RawVixResult::Count {
                        count: 0,
                        has_skipped,
                    })
                } else {
                    Ok(RawVixResult::MissingColumn { field })
                };
            }
            let count = if condition.is_condition_all() && query_is_exact {
                collect::count_field(
                    reader,
                    &field,
                    (!file_in_range).then_some((start_time, end_time)),
                    None,
                )?
            } else {
                let bitmap = eval_bitmap(reader)?;
                collect::count_field(reader, &field, None, Some(&bitmap))?
            };
            Ok(RawVixResult::Count { count, has_skipped })
        }
        Some(IndexOptimizeMode::SimpleMinMax(field, is_max)) => {
            if field == vortex_index::SOURCE_COL_NAME {
                return Ok(RawVixResult::MissingColumn { field });
            }
            if !collect::docs_column_available(reader, &field)? {
                // columns-complete: the field never occurs — no value, exact
                return if reader.columns_complete() {
                    Ok(RawVixResult::MinMax {
                        value: None,
                        has_skipped,
                    })
                } else {
                    Ok(RawVixResult::MissingColumn { field })
                };
            }
            let Some(family) = collect::min_max_family(reader, &field)? else {
                // non-numeric stored type (per-file drift): the scan branch
                // owns the cast semantics — never answer from prefix bounds
                return Ok(RawVixResult::MissingColumn { field });
            };
            let value = if condition.is_condition_all() && query_is_exact {
                collect::min_max_field(
                    reader,
                    &field,
                    family,
                    is_max,
                    (!file_in_range).then_some((start_time, end_time)),
                    None,
                )?
            } else {
                let bitmap = eval_bitmap(reader)?;
                collect::min_max_field(reader, &field, family, is_max, None, Some(&bitmap))?
            };
            Ok(RawVixResult::MinMax { value, has_skipped })
        }
        Some(IndexOptimizeMode::SimpleTopN(fields, limit, ascend)) => {
            if let Some(field) = &index_only_field {
                // Complete bounded dictionary counts precede any docs probe.
                if let Some(groups) = collect::unfiltered_top_n(reader, field, limit, ascend)? {
                    return Ok(RawVixResult::TopN {
                        groups,
                        has_skipped,
                    });
                }
                if !collect::docs_column_available(reader, field)? {
                    return Ok(RawVixResult::MissingColumn {
                        field: field.clone(),
                    });
                }
                // the dictionary refused; the docs column serves it below
            }
            let bitmap = eval_bitmap(reader)?;
            // conditioned single-field TopN on a file without the group
            // field's docs column: serve from the term dictionary — per
            // value, count its postings inside the condition bitmap (the
            // pre-column_store_fields history's fast path)
            if fields.len() == 1 && !collect::docs_column_available(reader, &fields[0])? {
                if let Some(groups) =
                    collect::filtered_top_n(reader, &bitmap, &fields[0], limit, ascend)?
                {
                    return Ok(RawVixResult::TopN {
                        groups,
                        has_skipped,
                    });
                }
                // dictionary cannot prove exact per-value counts here and
                // the docs column is absent: the scan path owns this file
                return Ok(RawVixResult::MissingColumn {
                    field: fields[0].clone(),
                });
            }
            let groups = collect::simple_top_n(reader, &bitmap, &fields, limit, ascend)?;
            Ok(RawVixResult::TopN {
                groups,
                has_skipped,
            })
        }
        Some(IndexOptimizeMode::SimpleDistinct(field, limit, ascend)) => {
            if let Some(field) = &index_only_field {
                // Complete dictionary values precede any docs probe.
                if let Some(values) = collect::unfiltered_distinct(reader, field, limit, ascend)? {
                    return Ok(RawVixResult::Distinct {
                        values,
                        has_skipped,
                    });
                }
                if !collect::docs_column_available(reader, field)? {
                    return Ok(RawVixResult::MissingColumn {
                        field: field.clone(),
                    });
                }
                // the dictionary refused; the docs column serves it below
            }
            let bitmap = eval_bitmap(reader)?;
            // same dictionary serve as the TopN arm for column-less files
            if !collect::docs_column_available(reader, &field)? {
                if let Some(values) =
                    collect::filtered_distinct(reader, &bitmap, &field, limit, ascend)?
                {
                    return Ok(RawVixResult::Distinct {
                        values,
                        has_skipped,
                    });
                }
                return Ok(RawVixResult::MissingColumn {
                    field: field.clone(),
                });
            }
            let values = collect::simple_distinct(reader, &bitmap, &field, limit, ascend)?;
            Ok(RawVixResult::Distinct {
                values,
                has_skipped,
            })
        }
        // plain row-id search (also the SimpleSelect fallback when a
        // condition was skipped)
        _ => {
            let bitmap = eval_bitmap(reader)?;
            Ok(RawVixResult::Bitmap {
                bitmap,
                row_count: reader.row_count(),
                row_group_size,
                has_skipped,
            })
        }
    }
}

/// Per-file capability of a named field for term-index lookups (the closure
/// [`IndexCondition::to_vix_query`] classifies conditions with), decided from
/// the footer's field table alone — every docs column of the file with its
/// index capability — so classification costs no IO:
///
/// - [`FieldCap::Term`] — the field's raw whole values are term-indexed in this file: conditions on
///   it map to index queries directly.
/// - [`FieldCap::Tokens`] — the field is full-text indexed in this file (token terms, no whole
///   values): equality / IN narrow to the value's tokens as a superset with the filter re-applied;
///   `str_match` narrows to the needle's decomposed token leaves the same way (a needle inside a
///   token the tokenizer dropped for length is the token index's accepted miss, as for
///   `match_all`); other shapes skip.
/// - [`FieldCap::Absent`] — the field is not a column of this file. The scan evaluates named
///   predicates per column, and a column the file lacks is NULL in every row, so never-TRUE-on-NULL
///   conditions become [`vortex_index::VixQuery::Nothing`], eliminating the file exactly instead of
///   scanning it. (The former key-term dictionary probe answered the stricter "does any document
///   carry the flattened path" — one extra cold round trip per file, and a path that is not a
///   column cannot match in the scan anyway.)
/// - [`FieldCap::Unservable`] — the column exists but the term index cannot serve predicates on it
///   (column-store/numeric storage, bloom-only demoted, internal columns). The condition is skipped
///   and the DataFusion filter re-applied — never a silent miss.
fn field_capability(reader: &VixReader, field: &str) -> FieldCap {
    // #40 defense in depth: a column-store-only file (index=none) proves
    // NOTHING through its index metadata, so it must never classify a field
    // Absent (that would eliminate the file and silently drop its rows).
    // Unservable keeps the scan fallback with the filter re-applied. (The
    // whole-file bail in evaluate_vix_index normally fires first; this
    // guards direct callers.)
    if !reader.has_index() {
        return FieldCap::Unservable;
    }
    // partial first: the field may HAVE terms (they are just incomplete),
    // so trusting has_term_capability here would silently miss documents
    if reader.partial_fields().contains(field) {
        return FieldCap::Partial;
    }
    if reader.has_term_capability(field) {
        return FieldCap::Term;
    }
    if reader.fts_fields().contains(field) {
        return FieldCap::Tokens;
    }
    if reader.has_field(field) {
        return FieldCap::Unservable;
    }
    FieldCap::Absent
}

/// The match_all tokenizer for index queries: the SINGLE canonical tokenizer
/// (`vortex_index::o2_tokenize`, the same function the writer indexes
/// with), applied unconditionally — files stamped with the legacy tokenizer
/// property re-tokenize at their next compaction (merge-mismatch rebuild);
/// ASCII behavior is identical across versions and non-ASCII on legacy files
/// was already broken before this fix. The config-side
/// `o2_collect_search_tokens` stays only for the DataFusion LIKE fallback
/// and SQL validation.
fn index_match_all_tokens(value: &str) -> Vec<String> {
    let cfg = get_config();
    vortex_index::o2_tokenize(
        value,
        cfg.limit.inverted_index_min_token_length,
        cfg.limit.inverted_index_max_token_length,
    )
    .collect()
}

fn validate_row_alignment(records: i64, row_count: u64) -> anyhow::Result<()> {
    if u64::try_from(records).ok() != Some(row_count) {
        anyhow::bail!("vix index row_count {row_count} does not match file records {records}");
    }
    Ok(())
}

/// Common guards for a matched-row bitmap: returns `Some(NoMatch)` when there
/// is nothing to select, `Some(Skipped)` when the match count exceeds the
/// skip threshold (the caller falls back to datafusion), and an error when
/// the bitmap does not line up with the parquet row count.
fn guard_matched_rows(
    trace_id: &str,
    parquet_file: &FileKey,
    matched: usize,
    row_count: u64,
) -> anyhow::Result<Option<VixSearchResult>> {
    validate_row_alignment(parquet_file.meta.records, row_count)?;
    if matched == 0 || parquet_file.meta.records == 0 {
        return Ok(Some(VixSearchResult::NoMatch));
    }
    let skip_threshold = get_config().limit.inverted_index_skip_threshold;
    let row_ids_percent = matched as f64 / parquet_file.meta.records as f64 * 100.0;
    if skip_threshold > 0 && row_ids_percent > skip_threshold as f64 {
        log::info!(
            "[trace_id {trace_id}] search->vix: file: {}, result percent {row_ids_percent}% is too large, back to datafusion",
            parquet_file.key
        );
        return Ok(Some(VixSearchResult::Skipped(SkipReason::DenseRowIds {
            percent: row_ids_percent as usize,
        })));
    }
    Ok(None)
}

/// Build the cache entry for an evaluated result. `None` means the result
/// cannot be represented as a reusable entry (a histogram evaluated without
/// its matching rule, or one whose arithmetic/grid is malformed) and is
/// simply not cached.
fn get_cache_entry(
    result: VixSearchResult,
    rule: Option<&IndexOptimizeMode>,
) -> Option<CacheEntry> {
    Some(match result {
        VixSearchResult::RowIdsSelection {
            row_ids,
            row_group_size,
        } => CacheEntry::RowIds(row_ids, row_group_size),
        VixSearchResult::SelectCandidates {
            candidates,
            row_group_size,
        } => CacheEntry::SelectCandidates(candidates, row_group_size),
        VixSearchResult::Count(count) => CacheEntry::Count(count),
        VixSearchResult::Histogram(histogram) => {
            // Store on the entry's own absolute grid (trimmed to the file's
            // occupied buckets) so any later query sharing width+phase can
            // reposition it — see [`CacheEntry::Histogram`].
            let Some(IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, _, ts_offset)) =
                rule
            else {
                return None;
            };
            let width = (*bucket_width).max(1) as i64;
            let grid_origin = min_value - ts_offset;
            let first = histogram.iter().position(|c| *c > 0).unwrap_or(0);
            let last = histogram
                .iter()
                .rposition(|c| *c > 0)
                .map_or(first, |i| i + 1);
            CacheEntry::Histogram {
                origin: grid_origin + first as i64 * width,
                width,
                counts: histogram[first..last].to_vec(),
            }
        }
        VixSearchResult::MultiHistogram(multi_histogram) => {
            // Store bucket starts in the raw timestamp domain so normalized
            // zero-offset hits can be filtered safely while entries with
            // nonzero offsets rematerialize their local bucket labels.
            let Some(IndexOptimizeMode::SimpleMultiHistogram(
                min_value,
                max_value,
                bucket_width,
                ts_offset,
                _,
            )) = rule
            else {
                return None;
            };
            let width = i64::try_from((*bucket_width).max(1)).ok()?;
            let raw_min = min_value.checked_sub(*ts_offset)?;
            let raw_max = max_value.checked_sub(*ts_offset)?;
            let phase = raw_min.rem_euclid(width);
            let mut rows = Vec::with_capacity(multi_histogram.len());
            for (bucket, value, count) in multi_histogram {
                let raw_bucket = bucket.checked_sub(*ts_offset)?;
                if raw_bucket < raw_min
                    || raw_bucket >= raw_max
                    || raw_bucket.rem_euclid(width) != phase
                {
                    return None;
                }
                rows.push((raw_bucket, value, count));
            }
            CacheEntry::MultiHistogram { width, phase, rows }
        }
        VixSearchResult::TopN(top_n) => CacheEntry::TopN(top_n),
        VixSearchResult::Distinct(distinct) => CacheEntry::Distinct(distinct),
        VixSearchResult::NoMatch => CacheEntry::NoMatch,
        // M16: min/max results are a few bytes and their evaluations are
        // stats-dominated already — not worth a cache entry kind
        VixSearchResult::MinMax(..) => return None,
        VixSearchResult::Skipped(..) => {
            unreachable!("unsupported vix search result in search_vix_index")
        }
    })
}

/// The per-file result-cache key. Keyed on the STRUCTURAL hash of the
/// condition (`IndexCondition` derives `Hash`), never on its display string:
/// display strings join conditions with unescaped separators, so a crafted
/// VALUE containing " AND " could collide with a different query and serve
/// its cached result. Plain row-selection (no optimize rule) caches under
/// the reserved rule tag "n" — its bitmap is a pure function of
/// (condition, active full-text scope, file), same as the optimize-mode results.
///
/// `time_clamp`: `None` for a file fully covered by the query range (the
/// result is time-independent, so the key reuses across shifted windows);
/// `Some((start, end))` — the range INTERSECTED with the file's own span —
/// for straddling files, whose result depends on the applied timestamp
/// filter. Clamping to the intersection maximizes reuse: any window with
/// the same effective overlap shares the key.
/// `full_text_fields` is the canonical current query scope, not the historical
/// file's FTS inventory. Unknown and empty scopes have distinct identities.
///
/// LAYOUT: `{file key}|{index_generation}|{index_size}|{condition hash}_{rule}_{clamp}`.
/// - The FILE KEY leads so [`VixResultCache::remove_file_entries`] can purge every entry of a
///   logical file by prefix (`'|'` never occurs in object keys, so the boundary is unambiguous).
/// - `index_generation` is the immutable sidecar identity. `index_size` remains a compatibility
///   witness, so neither a new equal-sized generation nor inconsistent metadata can reuse an old
///   result. Both call sites (the main result key and the straddling-file bitmap memo) flow through
///   here, preserving the documented memo/main-key identity.
///
/// Pub for the openobserve-core heal e2e (the result cache is only
/// CONSULTED here in the search crate, but heals happen core-side).
pub fn generate_cache_key(
    index_condition: &IndexCondition,
    idx_optimize_rule: &Option<IndexOptimizeMode>,
    parquet_file: &FileKey,
    time_clamp: Option<(i64, i64)>,
    full_text_fields: Option<&[String]>,
) -> String {
    use std::hash::{Hash, Hasher};

    let rule = match idx_optimize_rule {
        // Histogram keys carry bucket width + grid PHASE, not the absolute
        // window, so same-alignment dashboard slides reuse per-file entries.
        // SimpleMultiHistogram normalization is deliberately limited to
        // zero-offset rules until extraction and collection use one
        // coordinate system for nonzero offsets.
        Some(IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, _, ts_offset)) => {
            let width = (*bucket_width).max(1) as i64;
            format!(
                "h(p:{},b:{width})",
                (min_value - ts_offset).rem_euclid(width)
            )
        }
        Some(IndexOptimizeMode::SimpleMultiHistogram(
            min_value,
            _,
            bucket_width,
            ts_offset,
            breakdown_field,
        )) if *ts_offset == 0 => {
            // Use i128 arithmetic so even a malformed extreme rule still
            // gets a stable, collision-free identity instead of overflowing.
            let width = (*bucket_width).max(1);
            let phase = i128::from(*min_value).rem_euclid(i128::from(width));
            format!("mh(p:{phase},b:{width},f:{breakdown_field})")
        }
        Some(rule) => rule.to_rule_string(),
        None => "n".to_string(),
    };
    let mut hasher = std::hash::DefaultHasher::new();
    index_condition.hash(&mut hasher);
    if index_condition.uses_full_text() {
        full_text_fields.hash(&mut hasher);
    }
    let clamp = match time_clamp {
        Some((start, end)) => format!("{start}-{end}"),
        None => "full".to_string(),
    };
    format!(
        "{}|{}|{}|{:016x}_{rule}_{clamp}",
        parquet_file.key,
        parquet_file.meta.index_generation,
        parquet_file.meta.index_size,
        hasher.finish(),
    )
}

/// Semantic version and all rejection inputs prevent stale negative reuse.
/// TopN rules are not grid-normalized; filters and clamps use the same identity
/// as successful exact results. Account and data metadata additionally isolate
/// stores and immutable data generations under a reused logical file name.
fn aggregate_reject_key(
    condition: &IndexCondition,
    rule: &Option<IndexOptimizeMode>,
    file: &FileKey,
    clamp: Option<(i64, i64)>,
    full_text_fields: Option<&[String]>,
    limits: &config::config::Limit,
) -> String {
    format!(
        "agg-reject-v1|{:?}|{}|{}|{}|{}|{}|{}|{}|{}",
        file.account,
        file.id,
        file.meta.records,
        file.meta.compressed_size,
        limits.inverted_index_topn_max_group_num,
        limits.vix_topn_null_group_enabled,
        limits.vix_agg_selected_dictionary_budget_enabled,
        limits.vix_agg_early_cardinality_check_enabled,
        generate_cache_key(condition, rule, file, clamp, full_text_fields),
    )
}

/// The result-cache key of the SUPERSET memo of `key`: the row set a
/// `has_skipped` evaluation produced (every match plus rows the skipped
/// conjuncts would have removed). Kept apart from the exact key so a
/// superset can never serve as final rows (#34); a hit under this key
/// always returns with the filter re-applied.
pub fn superset_cache_key(key: &str) -> String {
    format!("{key}|superset")
}

/// Whether a stream data file is a core file (the object itself is the
/// `.vix` container holding records + index).
fn is_core_file(key: &str) -> bool {
    config::FileFormat::from_extension(key) == Some(config::FileFormat::Vix)
}
/// The sort key of the evaluation order of `vix_search`: a fixed hash of the
/// file key, so the order is the same for every query and mixes the hours of
/// the window.
fn evaluation_order_key(file_key: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    file_key.hash(&mut hasher);
    hasher.finish()
}
/// The projected-cost bail threshold. The flat cap (`ZO_VIX_EVAL_BAIL_BYTES`)
/// floors it; the scan alternative — approximated as HALF the window's
/// compressed bytes (the scan reads the needed data columns of every
/// remaining file, then re-applies the condition) — raises it: bailing to a
/// scan that reads more than the index projection would is never a win.
/// The `bail_bytes_cap > 0` gate upstream keeps bail fully disabled at 0.
fn eval_bail_threshold(cap: u64, window_compressed_bytes: u64) -> u64 {
    cap.max(window_compressed_bytes / 2)
}

/// The sliding-window size for the evaluation driver after `completed`
/// files have finished.
///
/// SimpleSelect starts at `min(64, cap)` and doubles each time `completed`
/// reaches the cumulative boundary of the old waves (64, 64+128,
/// 64+128+256, ...) up to `cap`: the first 64 keep the common one-file
/// answer from paying extra speculative opens, and the ramp bounds
/// speculative reads while the pruner has seen no candidates yet. Every
/// other mode runs at `cap` from the start — it has no early stop, so a
/// ramp only delays it.
fn window_for(simple_select: bool, completed: usize, cap: usize) -> usize {
    if !simple_select {
        return cap.max(1);
    }
    let mut size = 64usize.min(cap);
    let mut boundary = size;
    while completed >= boundary && size < cap {
        size = (size * 2).min(cap);
        boundary += size;
    }
    size.max(1)
}

/// Bound speculative TopN opens while the first 32-file refusal sample forms.
fn aggregate_window_for(completed: usize, cap: usize) -> usize {
    let cap = cap.max(1);
    let mut size = 32usize.min(cap);
    let mut boundary = size;
    while completed >= boundary && size < cap {
        size = size.saturating_mul(2).min(cap);
        boundary = boundary.saturating_add(size);
    }
    size
}

/// Returns true when any conjunct requires a full-dictionary scan (`StrMatch`,
/// `Like`, `Regex`, or `FuzzyMatchAll`). Under `SimpleSelect(LIMIT, ...)`,
/// opening 64 files in the first wave downloads up to several GB of cold `.vxi`
/// dictionaries from S3 even when the newest 1–2 files already satisfy `LIMIT`.
fn condition_needs_broad_dict_scan(cond: &crate::index::Condition) -> bool {
    use crate::index::Condition;
    match cond {
        Condition::StrMatch(..)
        | Condition::Like(..)
        | Condition::Regex(..)
        | Condition::FuzzyMatchAll(..) => true,
        Condition::NormalizedOr(inner) | Condition::Not(inner) => {
            condition_needs_broad_dict_scan(inner)
        }
        Condition::Or(children) | Condition::And(children) => {
            children.iter().any(condition_needs_broad_dict_scan)
        }
        _ => false,
    }
}

fn index_condition_needs_broad_dict_scan(cond: &IndexCondition) -> bool {
    cond.conditions.iter().any(condition_needs_broad_dict_scan)
}

/// Progressive sliding window for `SimpleSelect` with broad dictionary scans:
/// `2 -> 4 -> 8 -> 16 -> 32 -> 64 -> ...` up to `cap`.
/// Common hits satisfy `LIMIT` inside the newest 1–2 files without triggering
/// a 64-file cold S3 dictionary storm, while rare misses still ramp
/// exponentially to full concurrency.
fn broad_select_window_for(completed: usize, cap: usize) -> usize {
    let cap = cap.max(1);
    let mut size = 2usize.min(cap);
    let mut boundary = size;
    while completed >= boundary && size < cap {
        size = size.saturating_mul(2).min(cap);
        boundary = boundary.saturating_add(size);
    }
    size
}

#[cfg(test)]
mod tests {
    /// Bailing must compare the index projection against the SCAN
    /// alternative, not only a flat cap: a 12h broad-term histogram
    /// projecting ~1 GB of index fetches must NOT bail when the scan branch
    /// would read ~6 GB of data columns instead (measured regression: 2.6s
    /// scan vs ~1.2s index-only). Small windows keep the flat-cap behavior.
    #[test]
    fn test_eval_bail_threshold_scales_with_the_scan_alternative() {
        const MB: u64 = 1024 * 1024;
        // small window: the flat cap floors the threshold
        assert_eq!(eval_bail_threshold(512 * MB, 100 * MB), 512 * MB);
        // the prod shape: 12 GB window / 2 = 6 GB threshold — a 1 GB
        // projection stays on the index path
        let threshold = eval_bail_threshold(512 * MB, 12 * 1024 * MB);
        assert_eq!(threshold, 6 * 1024 * MB);
        assert!(1024 * MB < threshold, "1GB projection must not bail");
        // a genuinely pathological projection still bails
        assert!(8 * 1024 * MB > threshold);
    }

    /// The SimpleSelect window ramps 64 -> 128 -> 256 at the cumulative
    /// wave boundaries (64, 192, 448, ...) and stays flat past the cap;
    /// every other mode is at the cap from the first file.
    #[test]
    fn test_window_for_ramps_at_old_wave_boundaries() {
        let cases: &[(usize, usize)] = &[
            (0, 64),
            (63, 64),
            (64, 128),
            (191, 128),
            (192, 256),
            (447, 256),
            (448, 256),
            (10_000, 256),
        ];
        for &(completed, expected) in cases {
            assert_eq!(
                window_for(true, completed, 256),
                expected,
                "completed {completed}"
            );
        }
        // a cap below the first ramp step pins the window there
        for completed in [0usize, 1, 10, 100] {
            assert_eq!(window_for(true, completed, 16), 16, "completed {completed}");
        }
        // non-select modes never ramp
        for completed in [0usize, 1, 100, 10_000] {
            assert_eq!(window_for(false, completed, 256), 256);
            assert_eq!(window_for(false, completed, 1), 1);
        }
    }

    #[test]
    fn test_broad_select_window_for_ramps_from_two() {
        // Boundaries: 2 -> 4 (at 2) -> 8 (at 6) -> 16 (at 14) -> 32 (at 30) -> 64 (at 62)
        let cases: &[(usize, usize)] = &[
            (0, 2),
            (1, 2),
            (2, 4),
            (5, 4),
            (6, 8),
            (13, 8),
            (14, 16),
            (29, 16),
            (30, 32),
            (61, 32),
            (62, 64),
            (500, 64),
        ];
        for &(completed, expected) in cases {
            assert_eq!(
                broad_select_window_for(completed, 64),
                expected,
                "completed {completed}"
            );
        }
        assert_eq!(broad_select_window_for(0, 1), 1);
        assert_eq!(broad_select_window_for(0, 0), 1);

        let mut broad = IndexCondition::new();
        broad.add_condition(Condition::StrMatch(
            "body".into(),
            "error".into(),
            false,
        ));
        assert!(index_condition_needs_broad_dict_scan(&broad));

        let mut exact = IndexCondition::new();
        exact.add_condition(Condition::Equal("level".into(), "ERROR".into()));
        assert!(!index_condition_needs_broad_dict_scan(&exact));

        let mut nested = IndexCondition::new();
        nested.add_condition(Condition::And(vec![
            Condition::Equal("service".into(), "api".into()),
            Condition::Like("body".into(), "%timeout%".into()),
        ]));
        assert!(index_condition_needs_broad_dict_scan(&nested));
    }

    use config::meta::stream::FileMeta;

    use super::*;
    use crate::index::{Condition, IndexCondition};

    fn create_file_key(min_ts: i64, max_ts: i64) -> FileKey {
        FileKey {
            key: format!("file_{min_ts}_{max_ts}"),
            meta: FileMeta {
                min_ts,
                max_ts,
                records: 1000,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn reader_identity(file: &FileKey) -> reader_cache::ReaderCacheKey {
        reader_cache::ReaderCacheKey::new(
            file.key.clone(),
            file.meta.index_generation,
            file.meta.index_size,
        )
    }

    fn equal_condition() -> IndexCondition {
        let mut index_condition = IndexCondition::new();
        index_condition.add_condition(Condition::Equal("field1".to_string(), "value1".to_string()));
        index_condition
    }

    /// Immutable sidecar generations are the primary result-cache identity;
    /// exact size remains a compatibility witness. Equal-sized generations
    /// must never share either the main result or straddling bitmap entry.
    #[test]
    fn test_generate_cache_key_uses_generation_and_size() {
        let condition = equal_condition();
        let mut old = create_file_key(1, 10);
        old.meta.index_generation = 41;
        old.meta.index_size = 4096;
        let mut new_same_size = old.clone();
        new_same_size.meta.index_generation = 42;
        let mut inconsistent_size = new_same_size.clone();
        inconsistent_size.meta.index_size = 5120;

        for rule in [None, Some(IndexOptimizeMode::SimpleCount)] {
            let old_key = generate_cache_key(&condition, &rule, &old, None, None);
            let new_key = generate_cache_key(&condition, &rule, &new_same_size, None, None);
            let inconsistent_key =
                generate_cache_key(&condition, &rule, &inconsistent_size, None, None);
            assert_ne!(
                old_key, new_key,
                "equal-sized immutable generations must not share cache state (rule {rule:?})"
            );
            assert_ne!(
                new_key, inconsistent_key,
                "size remains a cache compatibility witness (rule {rule:?})"
            );
            let prefix = format!("{}|", old.key);
            assert!(
                old_key.starts_with(&prefix)
                    && new_key.starts_with(&prefix)
                    && inconsistent_key.starts_with(&prefix)
            );
        }
        let cache = vix_result_cache::VixResultCache::new(4);
        let old_key = generate_cache_key(&condition, &None, &old, None, None);
        let new_key = generate_cache_key(&condition, &None, &new_same_size, None, None);
        cache.put(old_key, CacheEntry::Count(7));
        assert!(
            cache.get(&new_key, None).is_none(),
            "a cached old generation must miss for an equal-sized new generation"
        );
        assert_eq!(
            generate_cache_key(&condition, &None, &old, None, None),
            generate_cache_key(&condition, &None, &old.clone(), None, None),
        );
    }

    /// Rule-independent results build their entry without a rule.
    fn get_cache_entry_none(result: VixSearchResult) -> CacheEntry {
        get_cache_entry(result, None).unwrap()
    }

    /// SimpleHistogram cache keys carry width + phase, not the absolute
    /// window: a slid dashboard window (same width, same alignment) shares
    /// keys; a phase or width change does not.
    #[test]
    fn test_histogram_cache_key_is_phase_aligned() {
        let file = create_file_key(1, 10);
        let condition = equal_condition();
        let key = |rule| generate_cache_key(&condition, &Some(rule), &file, None, None);

        // 1000 % 60 == 1600 % 60: the window slid by 10 buckets, key holds
        assert_eq!(
            key(IndexOptimizeMode::SimpleHistogram(1000, 60, 10, 0)),
            key(IndexOptimizeMode::SimpleHistogram(1600, 60, 99, 0)),
        );
        // ts_offset folds into the phase: m=1000/o=0 ≡ m=1060/o=60
        assert_eq!(
            key(IndexOptimizeMode::SimpleHistogram(1000, 60, 10, 0)),
            key(IndexOptimizeMode::SimpleHistogram(1060, 60, 10, 60)),
        );
        // different phase or width: different key
        assert_ne!(
            key(IndexOptimizeMode::SimpleHistogram(1000, 60, 10, 0)),
            key(IndexOptimizeMode::SimpleHistogram(1001, 60, 10, 0)),
        );
        assert_ne!(
            key(IndexOptimizeMode::SimpleHistogram(1000, 60, 10, 0)),
            key(IndexOptimizeMode::SimpleHistogram(1000, 120, 10, 0)),
        );
    }

    #[test]
    fn test_multi_histogram_cache_key_normalizes_range_and_separates_grid_and_field() {
        let file = create_file_key(1, 10);
        let condition = equal_condition();
        let key = |rule, clamp| generate_cache_key(&condition, &Some(rule), &file, clamp, None);
        let base = IndexOptimizeMode::SimpleMultiHistogram(1000, 1400, 60, 0, "level".to_string());

        // Zero-offset requests on the same grid share a key even when both
        // absolute bounds move.
        assert_eq!(
            key(base.clone(), None),
            key(
                IndexOptimizeMode::SimpleMultiHistogram(1600, 2500, 60, 0, "level".to_string(),),
                None,
            ),
        );
        // Nonzero-offset rules retain the full legacy identity. In
        // particular, same-raw-phase windows do not reuse one another.
        let offset_a =
            IndexOptimizeMode::SimpleMultiHistogram(1060, 1460, 60, 60, "level".to_string());
        let offset_b =
            IndexOptimizeMode::SimpleMultiHistogram(1660, 2500, 60, 60, "level".to_string());
        assert_ne!(key(offset_a.clone(), None), key(offset_b, None));
        assert!(key(offset_a.clone(), None).contains(&format!("_{}_", offset_a.to_rule_string())));
        let offset_max_changed =
            IndexOptimizeMode::SimpleMultiHistogram(1060, 1520, 60, 60, "level".to_string());
        assert_ne!(
            key(offset_a.clone(), None),
            key(offset_max_changed, None),
            "nonzero-offset max bounds retain their legacy separation"
        );
        assert_ne!(
            key(base.clone(), None),
            key(
                IndexOptimizeMode::SimpleMultiHistogram(1001, 1400, 60, 0, "level".to_string(),),
                None,
            ),
            "raw-grid phase must remain part of the key"
        );
        assert_ne!(
            key(base.clone(), None),
            key(
                IndexOptimizeMode::SimpleMultiHistogram(1000, 1400, 120, 0, "level".to_string(),),
                None,
            ),
            "bucket width must remain part of the key"
        );
        assert_ne!(
            key(base.clone(), None),
            key(
                IndexOptimizeMode::SimpleMultiHistogram(1000, 1400, 60, 0, "service".to_string(),),
                None,
            ),
            "breakdown field must remain part of the key"
        );
        assert_ne!(
            key(base.clone(), Some((1000, 1100))),
            key(base.clone(), Some((1060, 1160))),
            "the effective boundary clamp stays in the outer key"
        );

        let count_rule = IndexOptimizeMode::SimpleCount;
        let count_key = key(count_rule.clone(), None);
        assert!(
            count_key.contains(&format!("_{}_", count_rule.to_rule_string())),
            "unrelated optimize modes retain their existing identity"
        );
    }

    /// Entries trim to the occupied buckets and reposition into any
    /// same-width/same-phase query grid via the cache get path.
    #[test]
    fn test_histogram_cache_entry_repositions_across_windows() {
        let cache = vix_result_cache::VixResultCache::new(10);
        // evaluated under a grid starting at 1000: counts land in buckets
        // 2 and 3 -> stored trimmed with origin 1020
        let rule_a = IndexOptimizeMode::SimpleHistogram(1000, 10, 5, 0);
        let entry = get_cache_entry(
            VixSearchResult::Histogram(vec![0, 0, 5, 7, 0]),
            Some(&rule_a),
        )
        .unwrap();
        assert!(matches!(
            &entry,
            CacheEntry::Histogram { origin: 1020, width: 10, counts } if *counts == vec![5, 7]
        ));
        cache.put("k".to_string(), entry);

        // same grid: identical answer
        assert!(matches!(
            cache.get("k", Some(&rule_a)),
            Some(VixSearchResult::Histogram(h)) if h == vec![0, 0, 5, 7, 0]
        ));
        // window slid back 3 buckets (phase preserved): counts shift to 5, 6
        let rule_b = IndexOptimizeMode::SimpleHistogram(970, 10, 12, 0);
        assert!(matches!(
            cache.get("k", Some(&rule_b)),
            Some(VixSearchResult::Histogram(h))
                if h.len() == 12 && h[5] == 5 && h[6] == 7 && h.iter().sum::<u64>() == 12
        ));
        // phase mismatch: a defensive miss, never a shifted answer
        assert!(
            cache
                .get(
                    "k",
                    Some(&IndexOptimizeMode::SimpleHistogram(971, 10, 12, 0))
                )
                .is_none()
        );
        // grid that excludes the entry's occupied buckets: miss, not zeros
        assert!(
            cache
                .get(
                    "k",
                    Some(&IndexOptimizeMode::SimpleHistogram(1040, 10, 5, 0))
                )
                .is_none()
        );
        // width mismatch: miss
        assert!(
            cache
                .get(
                    "k",
                    Some(&IndexOptimizeMode::SimpleHistogram(1000, 20, 5, 0))
                )
                .is_none()
        );
        // no rule at all (defensive): miss
        assert!(cache.get("k", None).is_none());
    }

    #[test]
    fn test_multi_histogram_cache_entry_reuses_shifted_zero_offset_grid() {
        let cache = vix_result_cache::VixResultCache::new(10);
        let file = create_file_key(1, 10);
        let condition = equal_condition();
        let source_rule =
            IndexOptimizeMode::SimpleMultiHistogram(100, 140, 10, 0, "level".to_string());
        let entry = get_cache_entry(
            VixSearchResult::MultiHistogram(vec![
                (100, "outside-low".to_string(), 1),
                (110, "a".to_string(), 2),
                (120, "b".to_string(), 3),
                (130, "outside-high".to_string(), 4),
            ]),
            Some(&source_rule),
        )
        .unwrap();
        assert!(matches!(
            &entry,
            CacheEntry::MultiHistogram { width: 10, phase: 0, rows }
                if rows == &vec![
                    (100, "outside-low".to_string(), 1),
                    (110, "a".to_string(), 2),
                    (120, "b".to_string(), 3),
                    (130, "outside-high".to_string(), 4),
                ]
        ));
        let source_key = generate_cache_key(&condition, &Some(source_rule), &file, None, None);
        cache.put(source_key, entry);

        let shifted_rule =
            IndexOptimizeMode::SimpleMultiHistogram(110, 130, 10, 0, "level".to_string());
        let shifted_key =
            generate_cache_key(&condition, &Some(shifted_rule.clone()), &file, None, None);
        assert!(matches!(
            cache.get(&shifted_key, Some(&shifted_rule)),
            Some(VixSearchResult::MultiHistogram(rows))
                if rows == vec![(110, "a".to_string(), 2), (120, "b".to_string(), 3)]
        ));

        let nonzero_offset =
            IndexOptimizeMode::SimpleMultiHistogram(170, 190, 10, 60, "level".to_string());
        let nonzero_key = generate_cache_key(&condition, &Some(nonzero_offset), &file, None, None);
        assert_ne!(
            shifted_key, nonzero_key,
            "nonzero-offset windows retain their full cache identity"
        );
    }

    #[test]
    fn test_get_cache_entry_row_ids_selection() {
        let result = VixSearchResult::RowIdsSelection {
            row_ids: Arc::new(RowIdBitmap::from_row_ids(4, [0u32, 2])),
            row_group_size: Some(1024),
        };

        let entry = get_cache_entry(result, None).unwrap();
        match entry {
            CacheEntry::RowIds(packed, row_group_size) => {
                assert_eq!(packed.matched(), 2);
                assert_eq!(packed.iter().collect::<Vec<_>>(), vec![0, 2]);
                assert_eq!(row_group_size, Some(1024));
            }
            _ => panic!("Expected RowIds cache entry"),
        }
    }

    #[test]
    fn test_get_cache_entry_count() {
        let entry = get_cache_entry(VixSearchResult::Count(42), None).unwrap();
        match entry {
            CacheEntry::Count(count) => {
                assert_eq!(count, 42);
            }
            _ => panic!("Expected Count cache entry"),
        }
    }

    #[test]
    fn test_guard_matched_rows_no_match() {
        let file = create_file_key(1, 10);
        let guarded = guard_matched_rows("test", &file, 0, 1000).unwrap();
        assert!(matches!(guarded, Some(VixSearchResult::NoMatch)));

        let mut empty_file = create_file_key(1, 10);
        empty_file.meta.records = 0;
        assert!(guard_matched_rows("test", &empty_file, 5, 1000).is_err());
    }

    #[test]
    fn test_guard_matched_rows_row_count_mismatch_is_error() {
        let file = create_file_key(1, 10); // records = 1000
        let result = guard_matched_rows("test", &file, 5, 999);
        assert!(result.is_err());
        // Empty and dense results must not bypass the universe guard.
        assert!(guard_matched_rows("test", &file, 0, 999).is_err());
        assert!(guard_matched_rows("test", &file, 1000, 999).is_err());
    }

    #[test]
    fn test_guard_matched_rows_passes_aligned_bitmap() {
        let file = create_file_key(1, 10); // records = 1000
        let guarded = guard_matched_rows("test", &file, 5, 1000).unwrap();
        assert!(guarded.is_none());
    }
    /// A match set above the skip threshold is skipped with the density that
    /// was measured, not with a constant.
    #[test]
    fn test_guard_matched_rows_reports_the_measured_density() {
        let threshold = get_config().limit.inverted_index_skip_threshold;
        assert!(
            threshold > 0 && threshold < 60,
            "the case needs a skip threshold below 60%"
        );
        let file = create_file_key(1, 10); // records = 1000
        match guard_matched_rows("test", &file, 600, 1000).unwrap() {
            Some(VixSearchResult::Skipped(reason)) => {
                assert_eq!(reason, SkipReason::DenseRowIds { percent: 60 });
            }
            other => panic!("expected a density skip, got {other:?}"),
        }
    }

    /// Replay completed files through the skip-rate rule the way the driver
    /// consults it (when a skipped file completes); `true` is a whole-file
    /// skip. Returns how many files had completed when the index was given
    /// up.
    fn give_up_position(completed: impl IntoIterator<Item = bool>) -> Option<usize> {
        let (mut files_evaluated, mut files_skipped) = (0usize, 0usize);
        for skipped in completed {
            if !skipped {
                files_evaluated += 1;
                continue;
            }
            files_skipped += 1;
            if skip_rate_bails(files_evaluated, files_skipped) {
                return Some(files_evaluated + files_skipped);
            }
        }
        None
    }

    fn dense_then_sparse(dense: usize, sparse: usize) -> impl Iterator<Item = bool> {
        std::iter::repeat_n(true, dense).chain(std::iter::repeat_n(false, sparse))
    }

    /// The old rule ended index use after `cpu_num` (e.g. 16) skipped files,
    /// whatever the size of the file list.
    #[test]
    fn test_skip_rate_keeps_the_index_after_sixteen_dense_files() {
        // 16 dense files followed by many sparse ones
        assert_eq!(give_up_position(dense_then_sparse(16, 9_984)), None);
        // the same 16 dense files anywhere in the list
        assert_eq!(
            give_up_position((0..10_000).map(|position| position % 625 == 0)),
            None
        );
        // a file list that stays 80% dense never reaches the ratio
        assert_eq!(
            give_up_position((0..20_000).map(|position| position % 5 != 4)),
            None
        );
    }

    #[test]
    fn test_skip_rate_never_gives_up_below_the_sample_size() {
        for sampled in 0..32 {
            for files_skipped in 0..=sampled {
                assert!(
                    !skip_rate_bails(sampled - files_skipped, files_skipped),
                    "{files_skipped} of {sampled}"
                );
            }
        }
        assert_eq!(give_up_position(dense_then_sparse(31, 0)), None);
        assert_eq!(give_up_position(dense_then_sparse(31, 10_000)), None);
    }

    #[test]
    fn test_skip_rate_gives_up_at_ninety_percent_of_a_sample() {
        // the first sample is all dense
        assert_eq!(give_up_position(dense_then_sparse(32, 0)), Some(32));
        // 29 of 32 is 90.6%
        assert_eq!(
            give_up_position(dense_then_sparse(0, 3).chain(dense_then_sparse(29, 0))),
            Some(32)
        );
        // 28 of 32 is 87.5%: the rule waits until the rate reaches 36 of 40
        assert_eq!(
            give_up_position(dense_then_sparse(0, 4).chain(dense_then_sparse(100, 0))),
            Some(40)
        );
        // the ratio is inclusive and taken over all completed files
        assert!(skip_rate_bails(10, 90));
        assert!(!skip_rate_bails(11, 89));
        assert!(skip_rate_bails(1_000, 9_000));
        assert!(!skip_rate_bails(2_000, 8_000));
    }

    /// The give-up line names every reason with its file count and averages
    /// only the densities that were measured.
    #[test]
    fn test_give_up_summary_reports_the_tally_by_reason() {
        let mut fallbacks = FallbackTally::default();
        let mut measured_density = MeasuredDensity::default();
        // the two measured densities: a bitmap above the threshold and a
        // dense exact term
        fallbacks.record(SkipReason::DenseRowIds { percent: 40 }.label());
        measured_density.record(40);
        fallbacks.record("dense_exact_term");
        measured_density.record(90);
        // skips that measure nothing
        for _ in 0..20 {
            fallbacks.record(SkipReason::PartialFields.label());
        }
        for _ in 0..7 {
            fallbacks.record("unservable");
        }
        fallbacks.record("pool_exhausted");
        fallbacks.record("budget_refused");
        // an evaluation error is a fallback, but not a sampled skip
        fallbacks.record("error");
        fallbacks.record_many(SkipReason::BailedOut.label(), 0);
        assert_eq!(
            give_up_summary(31, 32, &fallbacks, &measured_density, 9_967, 10_000),
            "31 of 32 sampled files skipped the index whole-file, fallbacks by reason: 32 \
             (dense_row_ids: 1, dense_exact_term: 1, partial_fields: 20, unservable: 7, \
             pool_exhausted: 1, budget_refused: 1, error: 1), measured density: avg 65.0% of \
             rows over 2 files; 9967 of 10000 files were not evaluated and go to the scan \
             branch whole with the filter added back"
        );

        // no density was measured: the line must not suggest a dense value
        let mut fallbacks = FallbackTally::default();
        for _ in 0..32 {
            fallbacks.record(SkipReason::PartialFields.label());
        }
        let summary = give_up_summary(32, 32, &fallbacks, &MeasuredDensity::default(), 968, 1_000);
        assert_eq!(
            summary,
            "32 of 32 sampled files skipped the index whole-file, fallbacks by reason: 32 \
             (partial_fields: 32), measured density: none; 968 of 1000 files were not \
             evaluated and go to the scan branch whole with the filter added back"
        );
        // the files handed back without evaluation are tallied in one step
        fallbacks.record_many(SkipReason::BailedOut.label(), 968);
        assert_eq!(
            fallbacks.to_string(),
            "1000 (partial_fields: 32, bailed_out: 968)"
        );
    }

    #[test]
    fn test_get_cache_entry_fast_path_results() {
        let entry = get_cache_entry_none(VixSearchResult::SelectCandidates {
            candidates: Arc::new(vec![(100i64, 7u32), (99, 3)]),
            row_group_size: Some(1024),
        });
        match entry {
            CacheEntry::SelectCandidates(cached, row_group_size) => {
                assert_eq!(*cached, vec![(100, 7), (99, 3)]);
                assert_eq!(row_group_size, Some(1024));
            }
            _ => panic!("Expected SelectCandidates cache entry"),
        }

        let hist_rule = IndexOptimizeMode::SimpleHistogram(0, 60, 3, 0);
        let entry =
            get_cache_entry(VixSearchResult::Histogram(vec![1, 2, 3]), Some(&hist_rule)).unwrap();
        assert!(matches!(
            &entry,
            CacheEntry::Histogram { origin: 0, width: 60, counts } if *counts == vec![1, 2, 3]
        ));
        // a histogram without its rule is simply not cacheable
        assert!(get_cache_entry(VixSearchResult::Histogram(vec![1]), None).is_none());

        let multi_rule = IndexOptimizeMode::SimpleMultiHistogram(1, 11, 10, 0, "level".to_string());
        let entry = get_cache_entry(
            VixSearchResult::MultiHistogram(vec![(1, "a".to_string(), 2)]),
            Some(&multi_rule),
        )
        .unwrap();
        assert!(matches!(
            entry,
            CacheEntry::MultiHistogram { width: 10, phase: 1, rows }
                if rows == vec![(1, "a".to_string(), 2)]
        ));
        assert!(
            get_cache_entry(VixSearchResult::MultiHistogram(Vec::new()), None).is_none(),
            "a multi-histogram without its rule is not cacheable"
        );
        assert!(
            get_cache_entry(
                VixSearchResult::MultiHistogram(vec![(2, "misaligned".to_string(), 1)]),
                Some(&multi_rule),
            )
            .is_none(),
            "a misaligned result must not enter the cache"
        );
        let overflowing_rule =
            IndexOptimizeMode::SimpleMultiHistogram(i64::MIN, i64::MAX, 10, 1, "level".to_string());
        assert!(
            get_cache_entry(
                VixSearchResult::MultiHistogram(Vec::new()),
                Some(&overflowing_rule),
            )
            .is_none(),
            "normalization overflow must not enter the cache"
        );

        let entry = get_cache_entry_none(VixSearchResult::TopN(vec![(
            vec![Some("a".to_string())],
            2,
        )]));
        assert!(
            matches!(entry, CacheEntry::TopN(rows) if rows == vec![(vec![Some("a".to_string())], 2)])
        );

        let entry =
            get_cache_entry_none(VixSearchResult::Distinct(HashSet::from(["v".to_string()])));
        assert!(matches!(entry, CacheEntry::Distinct(values) if values.contains("v")));
    }

    /// Build one core file with 10 rows ordered `_timestamp` DESC starting
    /// at `max_ts`, and its FileKey.
    fn build_select_file(name: &str, max_ts: i64) -> (VixReader, FileKey) {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let ts: Vec<i64> = (0..10).map(|i| max_ts - i).collect();
        let levels: Vec<&str> = (0..10).map(|_| "info").collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t},"level":"info"}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        let file = FileKey {
            key: name.to_string(),
            meta: FileMeta {
                min_ts: max_ts - 9,
                max_ts,
                records: 10,
                // indexed core file: index candidates are filtered on
                // index_size > 0 (index-off files stay on the scan path)
                index_size: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        (reader, file)
    }

    #[test]
    fn early_exact_access_preserves_no_match_boundaries_and_selective_conjuncts() {
        let (reader, mut file) = build_select_file("early.vix", 100);
        let equality = |value: &str| IndexCondition {
            conditions: vec![Condition::Equal("level".into(), value.into())],
        };
        for covered in [false, true] {
            assert!(matches!(
                early_exact_access(
                    &reader,
                    &equality("missing"),
                    file.meta.records,
                    covered,
                    None
                )
                .unwrap(),
                Some(RawVixResult::ExactNoMatch),
            ));
        }
        // A dense whole-file leaf says nothing about density inside a boundary
        // window, so retain real timestamp-clamped bitmap evaluation.
        assert!(
            early_exact_access(&reader, &equality("info"), file.meta.records, false, None)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            early_exact_access(&reader, &equality("info"), file.meta.records, true, None).unwrap(),
            Some(RawVixResult::ExactAllRows(10)),
        ));
        let condition = IndexCondition {
            conditions: vec![
                Condition::Equal("level".into(), "info".into()),
                Condition::Equal("level".into(), "missing".into()),
            ],
        };
        assert!(
            early_exact_access(&reader, &condition, file.meta.records, true, None)
                .unwrap()
                .is_none()
        );
        let RawVixResult::Bitmap { bitmap, .. } = evaluate_vix_index(
            "early",
            &reader,
            &condition,
            None,
            (0, 101),
            true,
            None,
            None,
            None,
        )
        .unwrap() else {
            panic!("selective conjunction must remain index-usable");
        };
        assert_eq!(bitmap.count_set_bits(), 0);
        for condition in [
            IndexCondition {
                conditions: vec![Condition::MatchAll("info".into())],
            },
            IndexCondition {
                conditions: vec![Condition::All()],
            },
            IndexCondition {
                conditions: vec![Condition::IsNull("level".into())],
            },
        ] {
            assert!(
                early_exact_access(&reader, &condition, file.meta.records, true, None)
                    .unwrap()
                    .is_none()
            );
        }
        file.meta.records += 1;
        assert!(
            early_exact_access(&reader, &equality("missing"), file.meta.records, true, None)
                .is_err()
        );
    }

    #[test]
    fn early_dense_access_returns_scan_not_an_exact_answer() {
        let error = match decide_exact_term(36, 100, true, 35) {
            Err(error) => error,
            _ => panic!("dense leaf must retain residual scan"),
        };
        let fallback = error.downcast_ref::<AccessFallback>().unwrap();
        assert_eq!(fallback.percent, 36);
        assert_eq!(
            fallback.native_predicate,
            NativePredicateStrategy::DirectResidual
        );
        // Threshold equality is not a refusal, and full-file density may not
        // choose the boundary strategy. An invalid count never proves a miss.
        assert!(decide_exact_term(35, 100, true, 35).unwrap().is_none());
        assert!(decide_exact_term(100, 100, false, 35).unwrap().is_none());
        assert!(decide_exact_term(36, 100, true, 0).unwrap().is_none());
        assert!(matches!(
            decide_exact_term(100, 100, true, 35).unwrap(),
            Some(RawVixResult::ExactAllRows(100))
        ));
        assert!(decide_exact_term(101, 100, true, 35).is_err());
    }

    /// Equality on an fts field (tokens only, no raw values) narrows to the
    /// field-scoped AND of the value's tokens per file — a superset with the
    /// filter added back — never a silent empty result and never the exact
    /// answer.
    #[test]
    fn test_equality_on_fts_field_narrows_to_token_superset_per_file() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("message", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts = vec![100i64, 99, 98, 97];
        let levels = vec![Some("info"), Some("error"), Some("info"), Some("error")];
        let messages = vec![
            Some("hello world"),
            Some("goodbye world"),
            Some("hello again"),
            None,
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels)),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        assert!(!reader.has_term_capability("message"));
        assert!(reader.has_term_capability("level"));

        // mixed condition: the fts equality narrows to rows whose message
        // carries both `hello` and `world` (row 0; row 2 has only `hello`),
        // the term field narrows further; still a superset (filter re-applied)
        let condition = IndexCondition {
            conditions: vec![
                Condition::Equal("message".to_string(), "hello world".to_string()),
                Condition::Equal("level".to_string(), "info".to_string()),
            ],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (0, 1000),
            true,
            None,
            None,
            Some(&["message".to_string()]),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "a token superset is not the exact equality");
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0]);
            }
            _ => panic!("expected a bitmap"),
        }

        // a lone fts-field equality is served the same way: `world again`
        // has no row carrying both tokens, so the file is eliminated —
        // exactly, though still flagged as a superset evaluation
        let lone = IndexCondition {
            conditions: vec![Condition::Equal(
                "message".to_string(),
                "world again".to_string(),
            )],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &lone,
            None,
            (0, 1000),
            true,
            None,
            None,
            Some(&["message".to_string()]),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped);
                assert_eq!(bitmap.count_set_bits(), 0);
            }
            _ => panic!("expected a bitmap"),
        }

        // match_all over the fts tokens is unaffected by fix A
        let match_all = IndexCondition {
            conditions: vec![Condition::MatchAll("hello".to_string())],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &match_all,
            None,
            (0, 1000),
            true,
            None,
            None,
            Some(&["message".to_string()]),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(!has_skipped);
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0, 2]);
            }
            _ => panic!("expected a bitmap"),
        }
    }

    /// `str_match` on an fts field narrows to the needle's decomposed token
    /// leaves — the rows containing the needle inside a token or as a token
    /// survive, with `has_skipped` (superset, filter re-applied). The row
    /// whose covering token exceeds the tokenizer's length cap is the
    /// index's accepted miss (owner call 2026-10-07: inexact full-text
    /// results, the 64-byte cap stays) — exactly what `match_all` does.
    #[test]
    fn test_str_match_on_fts_field_narrows_to_token_superset_per_file() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["body".to_string()],
            // the production cap: a 79-byte token is dropped by the writer
            max_token_len: 64,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let needle = "asagent1";
        // the needle hidden inside a 79-byte token the tokenizer drops
        let long = format!("zz{needle}{}", "x".repeat(70));
        let bodies = vec![
            Some("xxasagent1yy"),        // needle inside a token
            Some("asagent1 standalone"), // needle as a token
            Some("asagent 1 split"),     // needle split across tokens
            Some("unrelated words"),     // no needle
            Some(long.as_str()),         // needle inside a long token
        ];
        let ts: Vec<i64> = (0..bodies.len() as i64).rev().map(|i| 100 - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(bodies)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        assert!(reader.fts_fields().contains("body"));

        // the needle's rows survive the decomposition: inside a token and
        // as a standalone token; the split-token row and the unrelated row
        // are absent, and so is the long-token row — its token was never
        // indexed (the accepted miss)
        let condition = IndexCondition {
            conditions: vec![Condition::StrMatch(
                "body".to_string(),
                needle.to_string(),
                true,
            )],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (0, 1000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "the token decomposition is a superset");
                assert_eq!(
                    bitmap.set_indices().collect::<Vec<_>>(),
                    vec![0, 1],
                    "rows with the needle inside a token (0) or as a token (1) \
                     survive; the split-token row (2) does not carry the needle in \
                     any single token, the unrelated row (3) matches nothing, and \
                     the long-token row (4) is the token index's accepted miss"
                );
            }
            other => panic!("expected a bitmap, got {other:?}"),
        }
    }

    /// Item 4 (2026-10-06): an aggregate over a SUPERSET predicate — an
    /// fts-field equality narrowed to its tokens, a multi-word `match_all`
    /// whose token AND is weaker than the SQL substring — is answered
    /// exactly in the index phase: the candidates' predicate columns are
    /// point-read and the whole condition re-evaluated with the scan
    /// branch's physical expression. No `AggregateFallback`, `has_skipped`
    /// false (the result memoises as exact), counts equal to what the scan
    /// would have produced.
    #[test]
    fn test_aggregate_superset_is_refined_in_the_index_phase() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("message", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts = vec![100i64, 99, 98, 97, 96];
        let levels = vec![
            Some("info"),
            Some("error"),
            Some("info"),
            Some("info"),
            Some("info"),
        ];
        // rows 0, 2, 3 carry both tokens of "hello world" (the superset);
        // only row 0 EQUALS it, only rows 0 and 3 CONTAIN the phrase
        let messages = vec![
            Some("hello world"),
            Some("goodbye world"),
            Some("world hello"),
            Some("hello world again"),
            None,
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels)),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        let fts = ["message".to_string()];

        // fts-field equality + term equality: the superset has 3 rows, the
        // exact count is 1
        let equality = IndexCondition {
            conditions: vec![
                Condition::Equal("message".to_string(), "hello world".to_string()),
                Condition::Equal("level".to_string(), "info".to_string()),
            ],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &equality,
            Some(IndexOptimizeMode::SimpleCount),
            (0, 1000),
            true,
            None,
            None,
            Some(&fts),
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert_eq!(count, 1, "only row 0 equals the value");
                assert!(!has_skipped, "the refined result is exact");
            }
            other => panic!("expected an exact count, got {other:?}"),
        }

        // multi-word match_all is a substring predicate: rows 0 and 3 hold
        // "hello world", row 2 ("world hello") only the tokens
        let phrase = IndexCondition {
            conditions: vec![
                Condition::MatchAll("hello world".to_string()),
                Condition::Equal("level".to_string(), "info".to_string()),
            ],
        };
        assert!(!phrase.can_remove_filter());
        match evaluate_vix_index(
            "t",
            &reader,
            &phrase,
            Some(IndexOptimizeMode::SimpleHistogram(0, 10, 11, 0)),
            (0, 1000),
            true,
            None,
            None,
            Some(&fts),
        )
        .unwrap()
        {
            RawVixResult::Histogram {
                histogram,
                has_skipped,
            } => {
                let mut expected = vec![0u64; 11];
                expected[10] = 1; // ts 100
                expected[9] = 1; // ts 97
                assert_eq!(histogram, expected);
                assert!(!has_skipped);
            }
            other => panic!("expected an exact histogram, got {other:?}"),
        }

        // a superset that eliminates every candidate is exact-empty, and the
        // plain row-id path is untouched (still the superset, still flagged)
        let none = IndexCondition {
            conditions: vec![
                Condition::Equal("message".to_string(), "world hello".to_string()),
                Condition::Equal("level".to_string(), "error".to_string()),
            ],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &none,
            Some(IndexOptimizeMode::SimpleCount),
            (0, 1000),
            true,
            None,
            None,
            Some(&fts),
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert_eq!(count, 0);
                assert!(!has_skipped);
            }
            other => panic!("expected an exact count, got {other:?}"),
        }
        match evaluate_vix_index(
            "t",
            &reader,
            &equality,
            None,
            (0, 1000),
            true,
            None,
            None,
            Some(&fts),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "row-id searches keep the superset contract");
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0, 2, 3]);
            }
            other => panic!("expected a bitmap, got {other:?}"),
        }

        // the refinement is bounded: past the candidate cap the file keeps
        // the scan-branch fallback (refused, not wrong)
        let superset = reader
            .eval(
                &equality
                    .to_vix_query(
                        "t",
                        &|field| field_capability(&reader, field),
                        &index_match_all_tokens,
                        true,
                    )
                    .unwrap()
                    .0,
            )
            .unwrap();
        assert_eq!(superset.count_set_bits(), 3);
        assert_eq!(
            residual::refine_superset_within(
                &reader,
                &equality,
                &[0],
                &fts,
                &superset,
                2,
                8,
                residual::Shape::Aggregate,
            )
            .unwrap()
            .unwrap_err(),
            residual::Refusal::TooManyRows(3)
        );
        let exact = residual::refine_superset_within(
            &reader,
            &equality,
            &[0],
            &fts,
            &superset,
            3,
            8,
            residual::Shape::Aggregate,
        )
        .unwrap()
        .unwrap();
        assert_eq!(exact.set_indices().collect::<Vec<_>>(), vec![0]);
    }

    /// #52/M7: equality on a field the writer AUTO-demoted to bloom-only at
    /// FIRST ENCODE takes exactly the fts-style per-file fallback — skipped
    /// with the filter added back (the scan applies it on the native
    /// column), never a silent empty result — while sibling term fields
    /// still narrow the file and `IS NOT NULL` proofs stay exact.
    #[test]
    fn test_equality_on_auto_demoted_bloom_only_field_falls_back() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("trace_id", DataType::Utf8, true),
        ]));
        // first-encode AUTO: 4 distinct trace ids over 4 rows (ratio 1.0)
        // with the floor shrunk to the test scale
        let opts = VixWriterOptions {
            bloom_composite: true,
            bloom_only_auto_ratio: 0.5,
            bloom_only_min_distinct: 4,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts = vec![100i64, 99, 98, 97];
        let levels = vec![Some("info"), Some("error"), Some("info"), Some("error")];
        let traces = vec![
            Some("t-0001"),
            Some("t-0002"),
            Some("t-0003"),
            Some("t-0004"),
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels)),
                Arc::new(StringArray::from(traces)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        // demoted at birth: bloom marker, no term capability, sibling keeps it
        assert_eq!(reader.bloom_only_fields().collect::<Vec<_>>(), ["trace_id"]);
        assert!(!reader.has_term_capability("trace_id"));
        assert!(reader.has_term_capability("level"));

        // mixed condition: the demoted-field equality is skipped, the term
        // field still narrows the file, and the caller re-applies the filter
        let condition = IndexCondition {
            conditions: vec![
                Condition::Equal("trace_id".to_string(), "t-0001".to_string()),
                Condition::Equal("level".to_string(), "info".to_string()),
            ],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (0, 1000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "demoted equality must be skipped");
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0, 2]);
            }
            _ => panic!("expected a bitmap"),
        }

        // a lone demoted-field equality builds no per-file query: the
        // evaluation errors and the caller keeps the file for the scan with
        // the filter re-applied (file-LEVEL pruning is the composite
        // bloom's job, before this code runs)
        let lone = IndexCondition {
            conditions: vec![Condition::Equal(
                "trace_id".to_string(),
                "t-0001".to_string(),
            )],
        };
        assert!(
            evaluate_vix_index("t", &reader, &lone, None, (0, 1000), true, None, None, None)
                .is_err()
        );
    }

    /// Straddle bitmap cache: a window-straddling file's CONDITION bitmap is
    /// time-independent and memoized under the clamp-free key, so a sliding
    /// dashboard window re-clamps a cached bitmap instead of re-decoding
    /// postings. Rows: ts 100/99/98/97, match_all("hello") matches rows 0
    /// (ts 100) and 2 (ts 98).
    #[test]
    fn test_straddle_bitmap_cache_serves_sliding_windows() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts = vec![100i64, 99, 98, 97];
        let messages = vec![
            Some("hello world"),
            Some("goodbye world"),
            Some("hello again"),
            None,
        ];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        let condition = IndexCondition {
            conditions: vec![Condition::MatchAll("hello".to_string())],
        };
        let clamped_rows = |raw: RawVixResult| match raw {
            RawVixResult::Bitmap { bitmap, .. } => bitmap.set_indices().collect::<Vec<_>>(),
            _ => panic!("expected a bitmap"),
        };

        // miss + populate: window [99, 1000) clamps row 2 (ts 98) away, but
        // the CACHED bitmap must be the PRE-clamp condition bitmap [0, 2]
        let key = "bitmap-cache-test-k1".to_string();
        let raw = evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (99, 1000),
            false,
            None,
            Some(key.clone()),
            Some(&["message".to_string()]),
        )
        .unwrap();
        assert_eq!(clamped_rows(raw), vec![0], "ts 98 is outside [99,1000)");
        match vix_result_cache::GLOBAL_CACHE.get(&key, None) {
            Some(VixSearchResult::RowIdsSelection { row_ids, .. }) => {
                assert_eq!(
                    row_ids.iter().collect::<Vec<_>>(),
                    vec![0, 2],
                    "the cache must hold the PRE-clamp condition bitmap"
                );
            }
            other => panic!("expected a cached RowIds bitmap, got {other:?}"),
        }

        // hit path proof by poisoning: overwrite the entry with all-rows-set;
        // a re-eval under the same key must reflect the poisoned bitmap
        // (clamp of all-set over [99,1000) = rows 0 and 1), proving the
        // condition bitmap was served from the cache, not recomputed
        vix_result_cache::GLOBAL_CACHE.put(
            key.clone(),
            CacheEntry::RowIds(Arc::new(RowIdBitmap::from_row_ids(4, 0..4u32)), None),
        );
        let raw = evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (99, 1000),
            false,
            None,
            Some(key.clone()),
            Some(&["message".to_string()]),
        )
        .unwrap();
        assert_eq!(clamped_rows(raw), vec![0, 1], "poisoned bitmap must serve");

        // SimpleCount over a straddling file flows through the same cache
        let raw = evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleCount),
            (99, 1000),
            false,
            None,
            Some(key.clone()),
            Some(&["message".to_string()]),
        )
        .unwrap();
        match raw {
            RawVixResult::Count { count, .. } => assert_eq!(count, 2, "poisoned count"),
            _ => panic!("expected a count"),
        }

        // a NoMatch entry under the key maps to the all-zeros bitmap
        let key_nm = "bitmap-cache-test-k2".to_string();
        vix_result_cache::GLOBAL_CACHE.put(key_nm.clone(), CacheEntry::NoMatch);
        let raw = evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (99, 1000),
            false,
            None,
            Some(key_nm),
            Some(&["message".to_string()]),
        )
        .unwrap();
        assert_eq!(clamped_rows(raw), Vec::<usize>::new());

        // defensive: a cached bitmap whose length mismatches the file's row
        // count is a MISS (recompute), never a wrong-length AND
        let key_bad = "bitmap-cache-test-k3".to_string();
        vix_result_cache::GLOBAL_CACHE.put(
            key_bad.clone(),
            CacheEntry::RowIds(Arc::new(RowIdBitmap::from_row_ids(3, 0..3u32)), None),
        );
        let raw = evaluate_vix_index(
            "t",
            &reader,
            &condition,
            None,
            (99, 1000),
            false,
            None,
            Some(key_bad.clone()),
            Some(&["message".to_string()]),
        )
        .unwrap();
        assert_eq!(
            clamped_rows(raw),
            vec![0],
            "mismatched entry must be recomputed"
        );
        match vix_result_cache::GLOBAL_CACHE.get(&key_bad, None) {
            Some(VixSearchResult::RowIdsSelection { row_ids, .. }) => {
                assert_eq!(
                    row_ids.num_rows(),
                    4,
                    "recompute must overwrite the bad entry"
                );
            }
            other => panic!("expected the overwritten RowIds bitmap, got {other:?}"),
        }
    }

    /// Stage 4 (cuts+ranks): SimpleCount and SimpleHistogram over a dense
    /// out-of-row term must match the bitmap path EXACTLY across full-range
    /// and straddling windows. The histogram grids cover the whole-file
    /// direct-count shortcut, coarse chunk folds, and fine boundary decodes.
    /// Multi-chunk file via tiny docs chunks; deterministic scattered timestamps.
    #[test]
    fn test_ranked_consumers_match_bitmap_path() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        const N: usize = 4000;
        let mut lcg = 0xBADC0FFEE0DDF00Du64;
        let mut next = move |bound: u64| {
            lcg = lcg
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (lcg >> 16) % bound
        };
        // timestamps scattered over [10_000, 90_000), ~70% of rows carry the
        // dense token, the rest a filler token
        let ts: Vec<i64> = (0..N).map(|_| 10_000 + next(80_000) as i64).collect();
        let msgs: Vec<Option<String>> = (0..N)
            .map(|i| {
                Some(if next(10) < 7 {
                    format!("hello event {i}")
                } else {
                    format!("filler event {i}")
                })
            })
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]));
        let build = |plist_min_docs: u32| -> VixReader {
            let opts = VixWriterOptions {
                fts_field_names: vec!["message".to_string()],
                postings_plist_min_docs: plist_min_docs,
                docs_chunk_bytes: 4096, // force many zone chunks
                ..Default::default()
            };
            let mut writer = VixWriter::new(&schema, opts, false);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ts.clone())),
                    Arc::new(StringArray::from(msgs.clone())),
                ],
            )
            .unwrap();
            let sources: Vec<String> = ts
                .iter()
                .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
                .collect();
            writer
                .push_batch_with_source(&batch, &StringArray::from(sources), None)
                .unwrap();
            {
                let (data, index) = writer.finish().unwrap();
                VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                    .unwrap()
            }
        };
        let bitmap_file = build(0);
        let plist_file = build(100);
        assert!(
            plist_file
                .zone_chunks()
                .map(|c| c.len() > 4)
                .unwrap_or(false),
            "test premise: the file must have several zone chunks, got {:?}",
            plist_file.zone_chunks().map(|c| c.len())
        );

        let condition = IndexCondition {
            conditions: vec![Condition::MatchAll("hello".to_string())],
        };
        // engagement proof: the plist file opens a cursor for this condition
        {
            let (query, has_skipped) = condition
                .to_vix_query(
                    "t",
                    &|field| field_capability(&plist_file, field),
                    &index_match_all_tokens,
                    true,
                )
                .unwrap();
            assert!(!has_skipped);
            assert!(
                plist_file
                    .single_term_plist_cursor(&query)
                    .unwrap()
                    .is_some(),
                "the dense token must resolve to an out-of-row cursor"
            );
            assert!(
                bitmap_file
                    .single_term_plist_cursor(&query)
                    .unwrap()
                    .is_none(),
                "the plist-less file must not"
            );
        }

        // (window, in_range) shapes: full-range and two straddles
        let windows = [
            ((0i64, 100_000i64), true),
            ((25_000, 100_000), false),
            ((33_333, 61_111), false),
        ];
        for (range, in_range) in windows {
            // SimpleCount
            let counts: Vec<u64> = [&plist_file, &bitmap_file]
                .iter()
                .map(|reader| {
                    match evaluate_vix_index(
                        "t",
                        reader,
                        &condition,
                        Some(IndexOptimizeMode::SimpleCount),
                        range,
                        in_range,
                        None,
                        None,
                        Some(&["message".to_string()]),
                    )
                    .unwrap()
                    {
                        RawVixResult::Count { count, .. } => count,
                        _ => panic!("expected a count"),
                    }
                })
                .collect();
            assert_eq!(counts[0], counts[1], "count mismatch at {range:?}");

            // SimpleHistogram: a whole-file bucket (direct term count),
            // coarse buckets (chunks fold), and fine buckets (boundary decode).
            for bucket_width in [100_000u64, 50_000, 1_000] {
                let num_buckets = ((range.1 - range.0) as u64).div_ceil(bucket_width) as usize;
                let hists: Vec<Vec<u64>> = [&plist_file, &bitmap_file]
                    .iter()
                    .map(|reader| {
                        match evaluate_vix_index(
                            "t",
                            reader,
                            &condition,
                            Some(IndexOptimizeMode::SimpleHistogram(
                                range.0,
                                bucket_width,
                                num_buckets,
                                0,
                            )),
                            range,
                            in_range,
                            None,
                            None,
                            Some(&["message".to_string()]),
                        )
                        .unwrap()
                        {
                            RawVixResult::Histogram { histogram, .. } => histogram,
                            _ => panic!("expected a histogram"),
                        }
                    })
                    .collect();
                assert_eq!(
                    hists[0], hists[1],
                    "histogram mismatch at {range:?} width={bucket_width}"
                );
                // grid totals must also equal the window count
                let total: u64 = hists[0].iter().sum();
                let expected = ts
                    .iter()
                    .zip(&msgs)
                    .filter(|(t, m)| {
                        **t >= range.0
                            && **t < range.1
                            && m.as_deref().is_some_and(|m| m.contains("hello"))
                    })
                    .count() as u64;
                assert_eq!(
                    total, expected,
                    "ground truth at {range:?} w={bucket_width}"
                );
            }
        }
    }

    /// One-off dict-shape probe (set BENCH_VIX_FILE, run --ignored
    /// --nocapture): prints the file's dictionary row-group count, indexed
    /// field count, and times ONE cold TokenAnyField lookup + count.
    #[test]
    #[ignore]
    fn probe_dict_shape_of_bench_file() {
        use std::time::Instant;
        let path = std::env::var("BENCH_VIX_FILE").expect("set BENCH_VIX_FILE");
        let bytes = std::fs::read(&path).unwrap();
        let index = std::fs::read(path.trim_end_matches(".vix").to_string() + ".vxi")
            .ok()
            .map(bytes::Bytes::from);
        let t = Instant::now();
        let reader = VixReader::open_with_index(bytes::Bytes::from(bytes), index).unwrap();
        eprintln!("open: {:?}", t.elapsed());
        eprintln!(
            "rows={} terms={} dict_row_groups={} ",
            reader.row_count(),
            reader.term_count(),
            reader.term_row_group_count(),
        );
        let query = vortex_index::VixQuery::TokenAnyField {
            token: b"failed".to_vec(),
        };
        let t = Instant::now();
        let count = reader.count(&query).unwrap();
        eprintln!(
            "cold TokenAnyField count: {:?} (count={count})",
            t.elapsed()
        );
        let t = Instant::now();
        let count2 = reader.count(&query).unwrap();
        eprintln!(
            "warm TokenAnyField count: {:?} (count={count2})",
            t.elapsed()
        );
    }

    /// Deep-merge-scale isolation bench (run with --ignored --nocapture):
    /// one 20M-row file, dense token in ~80% of rows — times the bitmap
    /// eval vs the ranked histogram/count on identical data. This is the
    /// profile where plist pays: per-file postings in the tens of millions.
    #[test]
    #[ignore]
    fn bench_ranked_vs_bitmap_at_deep_merge_scale() {
        use std::time::Instant;

        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        const N: usize = 20_000_000;
        const BASE: i64 = 1_000_000_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            postings_plist_min_docs: 8192,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let t_build = Instant::now();
        // push in 1M-row batches to bound memory
        let mut lcg = 0x5EEDCAFEF00Du64;
        let mut next = move |bound: u64| {
            lcg = lcg
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (lcg >> 16) % bound
        };
        for chunk_start in (0..N).step_by(1_000_000) {
            let n = 1_000_000.min(N - chunk_start);
            let ts: Vec<i64> = (0..n).map(|i| BASE + (chunk_start + i) as i64).collect();
            let msgs: Vec<Option<String>> = (0..n)
                .map(|_| {
                    Some(if next(10) < 8 {
                        "failed request".to_string()
                    } else {
                        "ok request".to_string()
                    })
                })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ts.clone())),
                    Arc::new(StringArray::from(msgs)),
                ],
            )
            .unwrap();
            let sources: Vec<String> = ts
                .iter()
                .map(|t| format!(r#"{{"_timestamp":{t}}}"#))
                .collect();
            writer
                .push_batch_with_source(&batch, &StringArray::from(sources), None)
                .unwrap();
        }
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        eprintln!("build: {:?} ({N} rows)", t_build.elapsed());
        let condition = IndexCondition {
            conditions: vec![Condition::MatchAll("failed".to_string())],
        };
        let (query, _) = condition
            .to_vix_query(
                "b",
                &|field| field_capability(&reader, field),
                &index_match_all_tokens,
                true,
            )
            .unwrap();
        let cursor = reader.single_term_plist_cursor(&query).unwrap().unwrap();
        eprintln!("dense term doc_count = {}", cursor.doc_count());

        // bitmap eval (what the pre-stage-4 histogram/straddle-count paid)
        let t = Instant::now();
        let bitmap = reader.eval(&query).unwrap();
        let t_eval = t.elapsed();
        eprintln!(
            "bitmap eval (decode {}M ids): {:?}",
            cursor.doc_count() / 1_000_000,
            t_eval
        );

        // bitmap histogram on top of the eval
        let t = Instant::now();
        let h_bitmap =
            collect::simple_histogram(&reader, &bitmap, BASE, 1_000_000, N / 1_000_000, 0).unwrap();
        eprintln!("bitmap histogram fold: {:?}", t.elapsed());

        // ranked histogram (stage 4): no bitmap at all
        let t = Instant::now();
        let h_ranked = collect::ranked_simple_histogram(
            &reader,
            &cursor,
            BASE,
            1_000_000,
            N / 1_000_000,
            0,
            (BASE, BASE + N as i64),
        )
        .unwrap();
        let t_ranked = t.elapsed();
        eprintln!("ranked histogram (rank diffs): {:?}", t_ranked);
        assert_eq!(h_bitmap, h_ranked, "the two paths must agree");

        // ranked windowed count (stage 4 straddle-count path)
        let t = Instant::now();
        let c =
            collect::ranked_count_in_window(&reader, &cursor, BASE + N as i64 / 3, BASE + N as i64)
                .unwrap();
        eprintln!("ranked windowed count: {:?} (count={c})", t.elapsed());
        let t = Instant::now();
        let clamped = &bitmap
            & &reader
                .timestamp_range(BASE + N as i64 / 3, BASE + N as i64)
                .unwrap();
        let c2 = clamped.count_set_bits() as u64;
        eprintln!(
            "bitmap windowed count (excl eval): {:?} (count={c2})",
            t.elapsed()
        );
        assert_eq!(c, c2);
    }

    /// Absent-field fix: a condition on a field NO document of the file
    /// carries evaluates to the exact empty result (`VixQuery::Nothing`) —
    /// `has_skipped` stays false, the empty bitmap becomes `NoMatch` via
    /// `guard_matched_rows`, and the collector removes the file instead of
    /// scanning it (the pre-fix behavior errored with AllConditionsSkipped
    /// and fully scanned every such file).
    #[test]
    fn test_absent_field_condition_eliminates_file() {
        let (reader, file) = build_select_file("file_absent.vix", 1000);
        assert!(reader.has_term_capability("level"));
        assert!(!reader.key_term_exists("client_id").unwrap());

        let expect_empty_bitmap = |condition: IndexCondition| {
            match evaluate_vix_index(
                "t",
                &reader,
                &condition,
                None,
                (0, 2000),
                true,
                None,
                None,
                None,
            )
            .unwrap()
            {
                RawVixResult::Bitmap {
                    bitmap,
                    has_skipped,
                    row_count,
                    ..
                } => {
                    assert!(!has_skipped, "absent fields are exact, never a skip");
                    assert_eq!(bitmap.count_set_bits(), 0);
                    // the empty bitmap turns into NoMatch (file removed, no
                    // filter-back) through the existing guard
                    let guarded =
                        guard_matched_rows("t", &file, bitmap.count_set_bits(), row_count).unwrap();
                    assert!(matches!(guarded, Some(VixSearchResult::NoMatch)));
                }
                _ => panic!("expected a bitmap"),
            }
        };

        // the live-bug shape: a lone equality on the absent field
        expect_empty_bitmap(IndexCondition {
            conditions: vec![Condition::Equal("client_id".into(), "x".into())],
        });
        // NotEqual: SQL three-valued logic (NULL != 'x' is not TRUE)
        expect_empty_bitmap(IndexCondition {
            conditions: vec![Condition::NotEqual("client_id".into(), "x".into())],
        });
        // absent + servable under the AND list: still exact and empty
        expect_empty_bitmap(IndexCondition {
            conditions: vec![
                Condition::Equal("client_id".into(), "x".into()),
                Condition::Equal("level".into(), "info".into()),
            ],
        });
        // IS NOT NULL goes through KeyExists (ungated) and is exact too
        expect_empty_bitmap(IndexCondition {
            conditions: vec![Condition::IsNotNull("client_id".into())],
        });

        // simple-select fast path: zero exact candidates, not a scan
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("client_id".into(), "x".into())],
        };
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleSelect(51, false)),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::SelectCandidates { candidates, .. } => {
                assert!(candidates.is_empty());
            }
            _ => panic!("expected select candidates"),
        }

        // simple-count fast path: exact zero
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleCount),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert_eq!(count, 0);
                assert!(!has_skipped);
            }
            _ => panic!("expected a count"),
        }

        // an OR mixing the absent field with a servable one cannot be
        // decided by the index: it keeps the skip + filter-back fallback
        let mixed = IndexCondition {
            conditions: vec![Condition::Or(vec![
                Condition::Equal("client_id".into(), "x".into()),
                Condition::Equal("level".into(), "info".into()),
            ])],
        };
        assert!(
            evaluate_vix_index(
                "t",
                &reader,
                &mixed,
                None,
                (0, 2000),
                true,
                None,
                None,
                None
            )
            .is_err()
        );
    }

    /// Build one core file whose `svc` values are term-indexed but NOT
    /// column-stored. `svc` values may be `None` or `""` (empty strings are
    /// raw-indexed like any other value since the wave-A writer fix, so the
    /// dictionary serves them too).
    fn build_term_only_file(
        name: &str,
        max_ts: i64,
        svcs: &[Option<&str>],
    ) -> (VixReader, FileKey) {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let rows = svcs.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| max_ts - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(svcs.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| match svcs[i] {
                Some(svc) => format!(
                    r#"{{"_timestamp":{},"svc":{}}}"#,
                    ts[i],
                    serde_json::to_string(svc).unwrap()
                ),
                None => format!(r#"{{"_timestamp":{}}}"#, ts[i]),
            })
            .collect();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        let file = FileKey {
            key: name.to_string(),
            meta: FileMeta {
                min_ts: max_ts - rows as i64 + 1,
                max_ts,
                records: rows as i64,
                // indexed core file: index candidates are filtered on
                // index_size > 0 (index-off files stay on the scan path)
                index_size: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        (reader, file)
    }

    /// Complete groups survive local limits; NULL-containing files refuse
    /// the aggregate rather than silently omitting their SQL NULL group.
    #[test]
    fn test_unfiltered_topn_distinct_over_term_indexed_field() {
        let condition = IndexCondition {
            conditions: vec![Condition::All()],
        };
        let (reader, _) = build_term_only_file(
            "complete.vix",
            1000,
            &[Some("api"), Some("api"), Some(""), Some("db")],
        );
        let (nullable, _) = build_term_only_file("nullable.vix", 1000, &[Some("api"), None]);
        for rule in [
            IndexOptimizeMode::SimpleTopN(vec!["svc".into()], 1, false),
            IndexOptimizeMode::SimpleDistinct("svc".into(), 1, true),
        ] {
            match evaluate_vix_index(
                "complete",
                &reader,
                &condition,
                Some(rule.clone()),
                (0, 2000),
                true,
                None,
                None,
                None,
            )
            .unwrap()
            {
                RawVixResult::TopN {
                    groups,
                    has_skipped,
                } => {
                    assert!(!has_skipped);
                    let totals: std::collections::BTreeMap<_, _> = groups
                        .into_iter()
                        .map(|(key, count)| (key[0].clone(), count))
                        .collect();
                    assert_eq!(
                        totals,
                        std::collections::BTreeMap::from([
                            (Some("".to_owned()), 1),
                            (Some("api".to_owned()), 2),
                            (Some("db".to_owned()), 1)
                        ])
                    );
                }
                RawVixResult::Distinct {
                    values,
                    has_skipped,
                } => {
                    assert!(!has_skipped);
                    assert_eq!(values, HashSet::from(["".into()]));
                }
                _ => panic!("complete string groups must be exact"),
            }
            let result = evaluate_vix_index(
                "nullable",
                &nullable,
                &condition,
                Some(rule.clone()),
                (0, 2000),
                true,
                None,
                None,
                None,
            );
            if matches!(rule, IndexOptimizeMode::SimpleTopN(..)) {
                match result.unwrap() {
                    RawVixResult::TopN {
                        groups,
                        has_skipped,
                    } => {
                        assert!(!has_skipped);
                        assert!(groups.contains(&(vec![None], 1)));
                    }
                    other => panic!("expected exact nullable groups: {other:?}"),
                }
            } else {
                assert!(result.as_ref().err().is_some_and(requires_exact_scan));
            }
        }
    }

    /// THE prod shape (2026-08-03, backlog #21): `WHERE service = X GROUP BY
    /// attribute ORDER BY count DESC LIMIT n` over files where the group
    /// attribute is term-indexed but NOT column-stored (all pre-setting
    /// history). Served from the dictionary: per value, its postings
    /// intersected with the condition bitmap — never the docs columns,
    /// never `_source`.
    #[test]
    fn test_filtered_topn_distinct_over_term_indexed_field() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let svcs = [
            Some("api"),
            Some("api"),
            Some("db"),
            Some("api"),
            Some("api"),
            Some("web"),
            None,
        ];
        let fns = [
            Some("handle"),
            Some("route"),
            Some("handle"),
            Some("handle"),
            None,
            Some("render"),
            Some("orphan"),
        ];
        let rows = svcs.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
            Field::new("code_fn", DataType::Utf8, true),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1000 - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(svcs.to_vec())),
                Arc::new(StringArray::from(fns.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                let mut obj = serde_json::Map::new();
                obj.insert("_timestamp".into(), ts[i].into());
                if let Some(svc) = svcs[i] {
                    obj.insert("svc".into(), svc.into());
                }
                if let Some(f) = fns[i] {
                    obj.insert("code_fn".into(), f.into());
                }
                serde_json::Value::Object(obj).to_string()
            })
            .collect();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let reader = {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        };
        // v2 all-columns: code_fn is a docs column too (the filtered
        // grouped read serves from it)
        assert!(reader.has_column_store_field("code_fn"), "test premise");

        let condition = IndexCondition {
            conditions: vec![Condition::Equal("svc".into(), "api".into())],
        };
        let full_range = (0i64, 2000i64);

        // The matched row without code_fn forms a SQL NULL group. It cannot
        // disappear from either TopN or DISTINCT merely because VIX groups
        // currently represent strings only.
        for rule in [
            IndexOptimizeMode::SimpleTopN(vec!["code_fn".into()], 1, false),
            IndexOptimizeMode::SimpleDistinct("code_fn".into(), 1, true),
        ] {
            let result = evaluate_vix_index(
                "nullable-filtered",
                &reader,
                &condition,
                Some(rule.clone()),
                full_range,
                true,
                None,
                None,
                None,
            );
            if matches!(rule, IndexOptimizeMode::SimpleTopN(..)) {
                match result.unwrap() {
                    RawVixResult::TopN {
                        groups,
                        has_skipped,
                    } => {
                        assert!(!has_skipped);
                        assert!(groups.contains(&(vec![None], 1)));
                    }
                    other => panic!("expected exact nullable groups: {other:?}"),
                }
            } else {
                assert!(result.as_ref().err().is_some_and(requires_exact_scan));
            }
        }
    }

    /// SimpleSelect end to end over three synthetic core files: per-file
    /// candidates from the docs columns, then the global cross-file merge
    /// narrows the file list to the exact top-N rows.
    #[test]
    fn test_simple_select_global_merge_across_three_files() {
        let (reader_a, file_a) = build_select_file("file_a", 300); // ts 300..291
        let (reader_b, file_b) = build_select_file("file_b", 200); // ts 200..191
        let (reader_c, file_c) = build_select_file("file_c", 100); // ts 100..91

        let limit = 5usize;
        let readers = [
            (&reader_a, &file_a),
            (&reader_b, &file_b),
            (&reader_c, &file_c),
        ];

        // ---- descending (ORDER BY _timestamp DESC LIMIT 5) ----
        let files = vec![file_a.clone(), file_b.clone(), file_c.clone()];
        let mut builder =
            MultiResultBuilder::new(&Some(IndexOptimizeMode::SimpleSelect(limit, false)), &files);
        let mut file_map: HashMap<String, FileKey> =
            files.iter().map(|f| (f.key.clone(), f.clone())).collect();
        for (reader, file) in readers {
            let bitmap = BooleanBuffer::new_set(reader.row_count() as usize);
            let candidates = collect::simple_select(reader, &bitmap, limit, false).unwrap();
            builder.add_select_candidates(file.key.clone(), Arc::new(candidates), None);
        }
        let result = builder.build("test", &mut file_map);
        match result {
            MultiResult::SimpleSelect(num) => assert_eq!(num, 15), // 5 per file
            _ => panic!("expected SimpleSelect"),
        }
        // global top-5 desc = the 5 newest rows, all in file_a (rows 0..4)
        assert_eq!(file_map.len(), 1);
        let selection = file_map["file_a"].selection.as_ref().unwrap();
        match selection {
            FileSelection::Rows(bits) => {
                assert_eq!(bits.iter().collect::<Vec<_>>(), vec![0, 1, 2, 3, 4]);
            }
            other => panic!("expected Rows selection, got {other:?}"),
        }

        // ---- ascending (ORDER BY _timestamp ASC LIMIT 5) ----
        let files = vec![file_a.clone(), file_b.clone(), file_c.clone()];
        let mut builder =
            MultiResultBuilder::new(&Some(IndexOptimizeMode::SimpleSelect(limit, true)), &files);
        let mut file_map: HashMap<String, FileKey> =
            files.iter().map(|f| (f.key.clone(), f.clone())).collect();
        for (reader, file) in [
            (&reader_a, &file_a),
            (&reader_b, &file_b),
            (&reader_c, &file_c),
        ] {
            let bitmap = BooleanBuffer::new_set(reader.row_count() as usize);
            let candidates = collect::simple_select(reader, &bitmap, limit, true).unwrap();
            builder.add_select_candidates(file.key.clone(), Arc::new(candidates), None);
        }
        builder.build("test", &mut file_map);
        // global top-5 asc = the 5 oldest rows: ts 91..95 = file_c rows 9..5
        assert_eq!(file_map.len(), 1);
        let selection = file_map["file_c"].selection.as_ref().unwrap();
        match selection {
            FileSelection::Rows(bits) => {
                assert_eq!(bits.iter().collect::<Vec<_>>(), vec![5, 6, 7, 8, 9]);
            }
            other => panic!("expected Rows selection, got {other:?}"),
        }

        // ---- desc with a limit spanning two files ----
        let files = vec![file_a.clone(), file_b.clone(), file_c.clone()];
        let mut builder =
            MultiResultBuilder::new(&Some(IndexOptimizeMode::SimpleSelect(12, false)), &files);
        let mut file_map: HashMap<String, FileKey> =
            files.iter().map(|f| (f.key.clone(), f.clone())).collect();
        for (reader, file) in [
            (&reader_a, &file_a),
            (&reader_b, &file_b),
            (&reader_c, &file_c),
        ] {
            let bitmap = BooleanBuffer::new_set(reader.row_count() as usize);
            let candidates = collect::simple_select(reader, &bitmap, 12, false).unwrap();
            builder.add_select_candidates(file.key.clone(), Arc::new(candidates), None);
        }
        builder.build("test", &mut file_map);
        // top-12 desc: all 10 rows of file_a + the 2 newest of file_b
        assert_eq!(file_map.len(), 2);
        match file_map["file_a"].selection.as_ref().unwrap() {
            FileSelection::Rows(bits) => assert_eq!(bits.matched(), 10),
            other => panic!("expected Rows selection, got {other:?}"),
        }
        match file_map["file_b"].selection.as_ref().unwrap() {
            FileSelection::Rows(bits) => {
                assert_eq!(bits.iter().collect::<Vec<_>>(), vec![0, 1]);
            }
            other => panic!("expected Rows selection, got {other:?}"),
        }
    }

    /// The no-filter select-star shape (condition ALL + SimpleSelect) that
    /// the storage gate now routes into the index: the evaluation answers
    /// with exact candidates, and a window-straddling file clamps them to
    /// the query range before ranking.
    #[test]
    fn test_condition_all_simple_select_eval_clamps_to_window() {
        let (reader, _file) = build_select_file("files/org/logs/t/all.vix", 1000); // ts 1000..991
        let condition = IndexCondition {
            conditions: vec![Condition::All()],
        };

        // fully covered window: top-3 DESC = the 3 newest rows
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleSelect(3, false)),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::SelectCandidates { candidates, .. } => {
                assert_eq!(candidates, vec![(1000, 0), (999, 1), (998, 2)]);
            }
            _ => panic!("expected select candidates"),
        }

        // straddling window [0, 999): ts >= 999 clamped away (exclusive
        // end), top-3 DESC inside the window = 998, 997, 996
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleSelect(3, false)),
            (0, 999),
            false,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::SelectCandidates { candidates, .. } => {
                assert_eq!(candidates, vec![(998, 2), (997, 3), (996, 4)]);
            }
            _ => panic!("expected select candidates"),
        }

        // ascending with a straddling lower bound [995, 2000): the oldest
        // in-window rows win, smallest timestamp first (inclusive start)
        match evaluate_vix_index(
            "t",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleSelect(2, true)),
            (995, 2000),
            false,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::SelectCandidates { candidates, .. } => {
                assert_eq!(candidates, vec![(995, 5), (996, 4)]);
            }
            _ => panic!("expected select candidates"),
        }
    }

    /// Test-only rendezvous gate: `search_vix_index` calls
    /// [`eval_concurrency_barrier`] at entry; when a test installed a
    /// barrier under its trace-id prefix, every per-file evaluation of that
    /// query waits on it. Keyed by trace id so concurrently running tests
    /// (one process, many test threads) never trip each other's gates.
    static EVAL_GATE: parking_lot::Mutex<Option<(String, Arc<tokio::sync::Barrier>)>> =
        parking_lot::Mutex::new(None);

    pub(super) fn eval_concurrency_barrier(trace_id: &str) -> Option<Arc<tokio::sync::Barrier>> {
        let gate = EVAL_GATE.lock();
        gate.as_ref()
            .filter(|(prefix, _)| trace_id.starts_with(prefix))
            .map(|(_, barrier)| Arc::clone(barrier))
    }

    /// Build one small core file pair and PUT both objects into the real
    /// (local) object store, returning a FileKey with true object sizes —
    /// used by the production ranged-ladder regressions.
    async fn store_core_file(key: &str, max_ts: i64) -> FileKey {
        store_core_file_with_rows(key, max_ts, 10).await
    }

    pub(super) async fn store_core_file_with_rows(key: &str, max_ts: i64, rows: usize) -> FileKey {
        store_core_file_with_levels(key, max_ts, &vec!["info"; rows]).await
    }

    /// One stored core file pair with one row per entry of `levels` (the
    /// value of the term-indexed `level` column of that row).
    async fn store_core_file_with_levels(key: &str, max_ts: i64, levels: &[&str]) -> FileKey {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let rows = i64::try_from(levels.len()).expect("test row count fits i64");
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
        ]));
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        let ts: Vec<i64> = (0..rows).map(|i| max_ts - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .zip(levels)
            .map(|(t, level)| format!(r#"{{"_timestamp":{t},"level":"{level}"}}"#))
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();

        let (data, index) = writer.finish().unwrap();
        let index = index.expect("core file writer emits a sidecar");
        let account = infra::storage::get_account("org", key).unwrap_or_default();
        let sidecar_key = config::vix_sidecar_key(key, 0).expect("core key has a sidecar key");
        let (data_len, index_len) = (data.len(), index.len());
        infra::storage::put(&account, key, bytes::Bytes::from(data))
            .await
            .expect("put data object");
        infra::storage::put(&account, &sidecar_key, bytes::Bytes::from(index))
            .await
            .expect("put index sidecar");
        FileKey {
            key: key.to_string(),
            account,
            meta: FileMeta {
                min_ts: max_ts - rows + 1,
                max_ts,
                records: rows,
                compressed_size: data_len as i64,
                index_size: index_len as i64,
                ..Default::default()
            },
            ..Default::default()
        }
    }
    /// One stored core file pair whose `user_id` column the writer demoted to
    /// bloom-only at first encode: the sidecar has no term capability for it
    /// while the docs blob keeps the string column. Row `i` has timestamp
    /// `max_ts - i` (newest first) and every third row belongs to `u-heavy`.
    async fn store_bloom_only_user_file(key: &str, max_ts: i64, rows: usize) -> FileKey {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, true),
            Field::new("user_id", DataType::Utf8, true),
        ]));
        let options = VixWriterOptions {
            bloom_composite: true,
            bloom_only_auto_ratio: 0.5,
            bloom_only_min_distinct: 4,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, options, false);
        let ts: Vec<i64> = (0..rows).map(|i| max_ts - i as i64).collect();
        let levels: Vec<&str> = (0..rows)
            .map(|i| if i % 2 == 0 { "info" } else { "error" })
            .collect();
        let users: Vec<String> = (0..rows)
            .map(|i| {
                if i % 3 == 0 {
                    "u-heavy".to_string()
                } else {
                    format!("u-{i:05}")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(levels.clone())),
                Arc::new(StringArray::from(users.clone())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = ts
            .iter()
            .zip(&levels)
            .zip(&users)
            .map(|((t, level), user)| {
                format!(r#"{{"_timestamp":{t},"level":"{level}","user_id":"{user}"}}"#)
            })
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let data = bytes::Bytes::from(data);
        let index = bytes::Bytes::from(index.expect("core file writer emits a sidecar"));
        let reader = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
        assert_eq!(reader.bloom_only_fields().collect::<Vec<_>>(), ["user_id"]);
        assert!(!reader.has_term_capability("user_id"));
        let account = infra::storage::get_account("org", key).unwrap_or_default();
        let sidecar_key = config::vix_sidecar_key(key, 0).expect("core key has a sidecar key");
        let (data_len, index_len) = (data.len(), index.len());
        infra::storage::put(&account, key, data)
            .await
            .expect("put data object");
        infra::storage::put(&account, &sidecar_key, index)
            .await
            .expect("put index sidecar");
        let rows = i64::try_from(rows).expect("test row count fits i64");
        FileKey {
            key: key.to_string(),
            account,
            meta: FileMeta {
                min_ts: max_ts - rows + 1,
                max_ts,
                records: rows,
                compressed_size: data_len as i64,
                index_size: index_len as i64,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Store only the data object for an ALL+SimpleMultiHistogram fixture.
    /// Metadata can advertise the omitted sidecar so tests prove the indexed
    /// zero-offset route never probes or opens it.
    async fn store_data_only_multi_histogram_file(key: &str, advertise_index: bool) -> FileKey {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let timestamps = vec![1_004i64, 1_003, 1_002, 1_001, 1_000];
        let breakdowns = vec![Some(7i64), None, Some(8), Some(7), Some(8)];
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(timestamps.clone())),
                Arc::new(Int64Array::from(breakdowns.clone())),
            ],
        )
        .unwrap();
        let sources = StringArray::from(
            timestamps
                .iter()
                .zip(&breakdowns)
                .map(|(timestamp, code)| match code {
                    Some(code) => format!(r#"{{"_timestamp":{timestamp},"code":{code}}}"#),
                    None => format!(r#"{{"_timestamp":{timestamp}}}"#),
                })
                .collect::<Vec<_>>(),
        );
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                columns_complete: true,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let index_len = index.expect("writer emits a sidecar").len();
        let data_len = data.len();
        let account = infra::storage::get_account("org", key).unwrap_or_default();
        infra::storage::put(&account, key, bytes::Bytes::from(data))
            .await
            .expect("put data object");
        FileKey {
            key: key.to_string(),
            account,
            meta: FileMeta {
                min_ts: 1_000,
                max_ts: 1_004,
                records: timestamps.len() as i64,
                compressed_size: data_len as i64,
                index_size: if advertise_index { index_len as i64 } else { 0 },
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Store a native-equality fixture with a numeric `code` column. Incomplete
    /// files also hide `ghost` in `_source`, outside the docs presence property.
    async fn store_native_column_file(key: &str, columns_complete: bool) -> FileKey {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("code", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1_002i64, 1_001, 1_000])),
                Arc::new(Int64Array::from(vec![7i64, 8, 9])),
            ],
        )
        .unwrap();
        let sources = StringArray::from(vec![
            r#"{"_timestamp":1002,"code":7}"#,
            if columns_complete {
                r#"{"_timestamp":1001,"code":8}"#
            } else {
                r#"{"_timestamp":1001,"code":8,"ghost":"value"}"#
            },
            r#"{"_timestamp":1000,"code":9}"#,
        ]);
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                columns_complete,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        let (data, _) = writer.finish().unwrap();
        let data_len = data.len();
        let account = infra::storage::get_account("org", key).unwrap_or_default();
        infra::storage::put(&account, key, bytes::Bytes::from(data))
            .await
            .expect("put data object");
        FileKey {
            key: key.to_string(),
            account,
            meta: FileMeta {
                min_ts: 1_000,
                max_ts: 1_002,
                records: 3,
                compressed_size: data_len as i64,
                index_size: 0,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_repeated_cold_files_count_exactly_once() {
        const FILES: usize = 3;
        let mut files_master: Vec<FileKey> = Vec::new();
        for i in 0..FILES {
            files_master.push(
                store_core_file(
                    &format!("files/org/logs/m14diff/2026/01/01/00/diff-{i}.vix"),
                    5_000 + i as i64 * 100,
                )
                .await,
            );
        }
        let condition = || {
            let mut c = IndexCondition::new();
            c.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
            Some(c)
        };
        let params = |trace: &str| {
            Arc::new(crate::types::QueryParams {
                trace_id: trace.to_string(),
                org_id: "org".to_string(),
                stream: datafusion::common::TableReference::from("t"),
                stream_type: StreamType::Logs,
                stream_name: "t".to_string(),
                time_range: (0, 10_000),
                work_group: None,
                use_inverted_index: true,
                full_text_fields: None,
            })
        };
        let run = |trace: &'static str, mut files: Vec<FileKey>| async move {
            // start truly cold: no memoized readers, no memoized results
            for file in &files {
                reader_cache::GLOBAL_CACHE.remove(&file.key);
            }
            vix_result_cache::GLOBAL_CACHE
                .remove_file_entries(files.iter().map(|f| f.key.as_str()));
            let result = vix_search(
                params(trace),
                &mut files,
                condition(),
                Some(IndexOptimizeMode::SimpleCount),
            )
            .await;
            let (_took, add_filter_back, result) = result.unwrap();
            (add_filter_back, result, files)
        };

        let (off_afb, off_result, off_files) = run("count-cold-first", files_master.clone()).await;
        let (on_afb, on_result, on_files) = run("count-cold-repeat", files_master.clone()).await;
        assert_eq!(off_afb, on_afb);
        assert!(off_files.is_empty() && on_files.is_empty());
        let (MultiResult::Count(off), MultiResult::Count(on)) = (&off_result, &on_result) else {
            panic!("expected counts, got {off_result:?} / {on_result:?}");
        };
        assert_eq!(off, on);
        assert_eq!(*on, (FILES * 10) as u64, "all rows are level=info");
        // Completed evaluations leave reusable immutable readers.
        for file in &files_master {
            assert!(reader_cache::GLOBAL_CACHE.contains(&reader_identity(file)));
        }
    }

    /// Rows per file of the plain row-id give-up fixtures.
    const GIVE_UP_ROWS: usize = 10;
    /// `level = 'error'` rows of a dense file: 50% of the rows, above the
    /// skip threshold, so the file is a whole-file skip.
    const DENSE: usize = 5;
    /// `level = 'error'` rows of a sparse file: 10% of the rows, below the
    /// skip threshold, so the file gets a row selection.
    const SPARSE: usize = 1;

    /// Store real index files and return them in the evaluation order of
    /// `vix_search`: the i-th evaluated file holds `error_rows[i]` rows with
    /// `level = 'error'` out of [`GIVE_UP_ROWS`].
    async fn store_files_in_evaluation_order(case: &str, error_rows: &[usize]) -> Vec<FileKey> {
        let threshold = get_config().limit.inverted_index_skip_threshold;
        assert!(
            SPARSE * 100 / GIVE_UP_ROWS < threshold && threshold < DENSE * 100 / GIVE_UP_ROWS,
            "the fixtures need a skip threshold between the sparse and the dense density"
        );
        let mut keys: Vec<String> = (0..error_rows.len())
            .map(|i| format!("files/org/logs/{case}/2026/01/01/00/f-{i}.vix"))
            .collect();
        keys.sort_unstable_by_key(|key| evaluation_order_key(key));
        let mut files = Vec::with_capacity(keys.len());
        for (key, errors) in keys.iter().zip(error_rows) {
            let levels: Vec<&str> = (0..GIVE_UP_ROWS)
                .map(|row| if row < *errors { "error" } else { "info" })
                .collect();
            files.push(store_core_file_with_levels(key, 1_000, &levels).await);
        }
        files
    }

    /// What a plain row-id search returned for one of its input files.
    #[derive(Debug, PartialEq)]
    enum Returned {
        /// not in the scan list: the index proved that no row matches
        Dropped,
        /// in the scan list without a row selection: scanned whole
        WholeFile,
        /// in the scan list with this many selected rows, marked exact
        ExactRows(u64),
        /// in the scan list with this many selected rows, not marked exact
        SupersetRows(u64),
    }

    /// Run one plain row-id search (no optimize mode) and classify every
    /// input file, in input order.
    async fn plain_row_id_search(
        trace_id: &str,
        files: &[FileKey],
        condition: IndexCondition,
    ) -> (bool, Vec<Returned>) {
        let params = Arc::new(crate::types::QueryParams {
            trace_id: trace_id.to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (0, 10_000),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut scan_list = files.to_vec();
        let (_took, add_filter_back, _rows) =
            vix_search(params, &mut scan_list, Some(condition), None)
                .await
                .unwrap();
        assert_eq!(
            scan_list.iter().map(|file| &file.key).unique().count(),
            scan_list.len(),
            "a file must not be returned twice"
        );
        let returned = files
            .iter()
            .map(
                |file| match scan_list.iter().find(|scan| scan.key == file.key) {
                    None => Returned::Dropped,
                    Some(scan) => match scan.selection.as_ref() {
                        None => Returned::WholeFile,
                        Some(FileSelection::Rows(rows)) if scan.selection_exact => {
                            Returned::ExactRows(rows.matched())
                        }
                        Some(FileSelection::Rows(rows)) => Returned::SupersetRows(rows.matched()),
                        Some(other) => panic!("unexpected selection {other:?}"),
                    },
                },
            )
            .collect();
        (add_filter_back, returned)
    }

    /// `level = 'error'`: a dense file is refused from the term's document
    /// count before any postings are read (an evaluation error that requires
    /// an exact scan).
    fn error_equality() -> IndexCondition {
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "error".to_string()));
        condition
    }

    /// `level IN ('error', 'fatal')`: a dense file is refused after its
    /// bitmap was built (a `Skipped` result).
    fn error_in_list() -> IndexCondition {
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::In(
            "level".to_string(),
            vec!["error".to_string(), "fatal".to_string()],
            false,
        ));
        condition
    }

    /// `match_all('error')` without a full-text scope: no file can serve it,
    /// every file is skipped for a reason that measures no density.
    fn unservable_match_all() -> IndexCondition {
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::MatchAll("error".to_string()));
        condition
    }

    /// Files counted so far under one reason of the fallback metric. The
    /// counter is process-wide and other tests add to it, so callers only
    /// assert a lower bound on its growth.
    fn fallback_files(reason: &str) -> u64 {
        metrics::VIX_FAST_PATH_FALLBACK_TOTAL
            .with_label_values(&[reason])
            .get()
    }

    /// The expected classification of a file that was evaluated.
    fn evaluated(error_rows: usize) -> Returned {
        match error_rows {
            0 => Returned::Dropped,
            SPARSE => Returned::ExactRows(SPARSE as u64),
            _ => Returned::WholeFile,
        }
    }

    /// The first 24 evaluated files are dense, the 96 after them sparse and
    /// the last 8 hold no match. 24 skipped files are more than the old
    /// absolute budget (`cpu_num`, e.g. 16), which
    /// handed every file that had not completed yet to a whole-file scan;
    /// 24 can never be 90% of a sample of 32, so the index is kept: only the
    /// dense files are scanned whole, every sparse file keeps its exact row
    /// selection and the files without a match leave the scan list.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_plain_search_keeps_the_index_after_a_minority_of_dense_files() {
        let mut error_rows = vec![DENSE; 24];
        error_rows.extend(vec![SPARSE; 96]);
        error_rows.extend(vec![0; 8]);
        let files = store_files_in_evaluation_order("giveup-dense-first", &error_rows).await;

        let dense_before = fallback_files("dense_exact_term");
        let (add_filter_back, returned) =
            plain_row_id_search("giveup-dense-first", &files, error_equality()).await;

        let whole_files = returned
            .iter()
            .filter(|file| **file == Returned::WholeFile)
            .count();
        println!(
            "giveup-dense-first: {whole_files} of {} files scanned whole",
            files.len()
        );
        assert!(add_filter_back, "the dense files need the filter back");
        let expected: Vec<Returned> = error_rows.iter().map(|rows| evaluated(*rows)).collect();
        assert_eq!(returned, expected);
        // a plain row-id search reports its fallbacks by reason as well
        assert!(fallback_files("dense_exact_term") - dense_before >= 24);
    }

    /// Every tenth evaluated file is dense: 40 dense files in a list of 400.
    /// The share of skipped files never reaches 90% of a sample, so no
    /// sparse file loses its row selection, however many dense files there
    /// are in absolute numbers.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_plain_search_keeps_the_index_for_a_mixed_file_list() {
        let error_rows: Vec<usize> = (0..400)
            .map(|position| if position % 10 == 0 { DENSE } else { SPARSE })
            .collect();
        let files = store_files_in_evaluation_order("giveup-mixed", &error_rows).await;

        let dense_before = fallback_files("dense_row_ids");
        let (add_filter_back, returned) =
            plain_row_id_search("giveup-mixed", &files, error_in_list()).await;

        let whole_files = returned
            .iter()
            .filter(|file| **file == Returned::WholeFile)
            .count();
        println!(
            "giveup-mixed: {whole_files} of {} files scanned whole",
            files.len()
        );
        assert!(add_filter_back, "the dense files need the filter back");
        let expected: Vec<Returned> = error_rows.iter().map(|rows| evaluated(*rows)).collect();
        assert_eq!(returned, expected);
        assert!(fallback_files("dense_row_ids") - dense_before >= 40);
    }

    /// Fewer than 32 files can never form the sample: 30 dense files do not
    /// cost the one sparse file after them its row selection.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_plain_search_never_gives_up_below_the_sample_size() {
        let mut error_rows = vec![DENSE; 30];
        error_rows.push(SPARSE);
        let files = store_files_in_evaluation_order("giveup-small", &error_rows).await;

        for (trace_id, condition) in [
            ("giveup-small-equality", error_equality()),
            ("giveup-small-in-list", error_in_list()),
        ] {
            let (add_filter_back, returned) =
                plain_row_id_search(trace_id, &files, condition).await;
            assert!(add_filter_back, "{trace_id}");
            let expected: Vec<Returned> = error_rows.iter().map(|rows| evaluated(*rows)).collect();
            assert_eq!(returned, expected, "{trace_id}");
        }
    }

    /// The index is given up when at least 90% of a sample of at least 32
    /// files were skipped. The dense prefix is longer than the evaluation
    /// window plus the sample, so the first 32 completed files are all dense
    /// and no file after the prefix was started. Every file that was not
    /// evaluated comes back for the scan without a row selection and with
    /// the filter added back, including the files in which the index would
    /// have found one row or none: giving up drops nothing. The rule counts
    /// every whole-file skip, so files that cannot serve the condition at
    /// all end index use the same way, under their own reason.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_plain_search_gives_up_by_rate_and_returns_every_unevaluated_file() {
        let window = get_config().limit.vix_search_concurrency.max(1);
        let mut error_rows = vec![DENSE; window + 32];
        error_rows.extend(vec![SPARSE; 6]);
        error_rows.extend(vec![0; 2]);
        let files = store_files_in_evaluation_order("giveup-dense", &error_rows).await;
        // the sample is 32 completed files: the rest was not evaluated
        let unevaluated = (files.len() - 32) as u64;

        for (trace_id, condition, reason) in [
            (
                "giveup-dense-equality",
                error_equality(),
                "dense_exact_term",
            ),
            ("giveup-dense-in-list", error_in_list(), "dense_row_ids"),
            (
                "giveup-dense-match-all",
                unservable_match_all(),
                "partial_fields",
            ),
        ] {
            let (skipped_before, bailed_before) =
                (fallback_files(reason), fallback_files("bailed_out"));
            let (add_filter_back, returned) =
                plain_row_id_search(trace_id, &files, condition).await;
            assert!(add_filter_back, "{trace_id}");
            assert_eq!(
                returned,
                files
                    .iter()
                    .map(|_| Returned::WholeFile)
                    .collect::<Vec<_>>(),
                "{trace_id}"
            );
            assert!(fallback_files(reason) - skipped_before >= 32, "{trace_id}");
            assert!(
                fallback_files("bailed_out") - bailed_before >= unevaluated,
                "{trace_id}"
            );
        }
    }

    /// The 200M-benchmark regression guard: per-file index evaluation must
    /// FAN OUT (`ZO_VIX_SEARCH_CONCURRENCY` permits, default 4x cpu). All
    /// files of one query rendezvous on a barrier INSIDE `search_vix_index`
    /// — a sequential per-file loop would deadlock there, which the timeout
    /// turns into a loud failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_eval_fan_out_runs_files_concurrently() {
        const FILES: usize = 4;
        let trace_prefix = "vix-fanout-gate-test";
        let barrier = Arc::new(tokio::sync::Barrier::new(FILES));
        *EVAL_GATE.lock() = Some((trace_prefix.to_string(), Arc::clone(&barrier)));
        struct ClearGate;
        impl Drop for ClearGate {
            fn drop(&mut self) {
                *EVAL_GATE.lock() = None;
            }
        }
        let _clear = ClearGate;

        let mut file_list = Vec::with_capacity(FILES);
        for i in 0..FILES {
            let (reader, mut file) =
                build_select_file(&format!("files/org/logs/t/fanout-{i}.vix"), 1000);
            file.meta.compressed_size = 4096;
            drop(
                reader_cache::GLOBAL_CACHE
                    .put(reader_identity(&file), reader)
                    .unwrap(),
            );
            file_list.push(file);
        }

        let params = Arc::new(crate::types::QueryParams {
            trace_id: trace_prefix.to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (0, 2000),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));

        let (_took, add_filter_back, result) = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            vix_search(
                params,
                &mut file_list,
                Some(condition),
                Some(IndexOptimizeMode::SimpleCount),
            ),
        )
        .await
        .expect(
            "per-file evaluation did NOT fan out: the files never met at the barrier \
             (sequential evaluation regression)",
        )
        .unwrap();

        assert!(!add_filter_back);
        assert!(
            file_list.is_empty(),
            "every file must be answered by the index"
        );
        // 4 files x 10 rows, all level=info
        assert!(
            matches!(result, MultiResult::Count(40)),
            "expected Count(40), got {result:?}"
        );
    }
    /// Broad equality on an index-off core file must still enter the
    /// SimpleSelect candidate path. The final file selection contains only
    /// global winners and is exact, so the scan point-reads `_source`.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_broad_equality_simple_select_late_materializes() {
        let mut master = store_core_file(
            "files/org/logs/native-select/2026/01/01/00/broad.vix",
            1_000,
        )
        .await;
        master.meta.index_size = 0;

        for (ascend, expected, trace_id) in [
            (false, vec![0, 1, 2], "native-select-desc"),
            (true, vec![7, 8, 9], "native-select-asc"),
        ] {
            let params = Arc::new(crate::types::QueryParams {
                trace_id: trace_id.to_string(),
                org_id: "org".to_string(),
                stream: datafusion::common::TableReference::from("t"),
                stream_type: StreamType::Logs,
                stream_name: "t".to_string(),
                time_range: (0, 2_000),
                work_group: None,
                use_inverted_index: true,
                full_text_fields: None,
            });
            let mut condition = IndexCondition::new();
            condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
            let mut files = vec![master.clone()];

            let (_took, add_filter_back, result) = vix_search(
                params,
                &mut files,
                Some(condition),
                Some(IndexOptimizeMode::SimpleSelect(3, ascend)),
            )
            .await
            .unwrap();

            assert!(!add_filter_back);
            assert!(matches!(result, MultiResult::SimpleSelect(3)));
            assert_eq!(files.len(), 1);
            assert!(files[0].selection_exact);
            match files[0].selection.as_ref().unwrap() {
                FileSelection::Rows(rows) => {
                    assert_eq!(rows.iter().collect::<Vec<_>>(), expected);
                }
                other => panic!("expected exact candidate rows, got {other:?}"),
            }
        }
    }
    /// One select evaluation of `field = value` in one file with empty
    /// result and reader caches: the route taken, the fetches the evaluation
    /// issued, and the result.
    async fn select_in_one_file(
        file: &FileKey,
        (field, value): (&str, &str),
        ascend: bool,
        time_range: (i64, i64),
    ) -> (
        source::FileRoute,
        u64,
        anyhow::Result<(String, VixSearchResult, bool)>,
    ) {
        reader_cache::GLOBAL_CACHE.remove(&file.key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(file.key.as_str()));
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal(field.into(), value.into()));
        let stats = Arc::new(source::FetchStats::default());
        let result = search_vix_index(
            "outside-range",
            time_range,
            Some(condition),
            Some(IndexOptimizeMode::SimpleSelect(3, ascend)),
            file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&stats), None),
            None,
        )
        .await;
        let route = *stats.route.lock();
        let fetches = stats.fetches.load(std::sync::atomic::Ordering::Relaxed)
            + stats
                .physical_fetches
                .load(std::sync::atomic::Ordering::Relaxed);
        (route, fetches, result)
    }

    /// A select gets no candidate from a file whose rows all lie outside the
    /// time range of the search, on either side of the range, and reads
    /// nothing of that file. The leader's time bound
    /// (`distributed_plan::time_bound`) hands followers such files: it cuts
    /// the time range of a search and leaves the file lists as they are.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_select_does_not_read_a_file_outside_the_time_range() {
        for (route, docs_columns) in [("index", false), ("docs", true)] {
            // rows 0..10 of a file hold the timestamps max_ts, max_ts - 1, ..
            let mut older = store_core_file(
                &format!("files/org/logs/outside-range-{route}/2026/01/01/00/older.vix"),
                1_000,
            )
            .await;
            let mut newer = store_core_file(
                &format!("files/org/logs/outside-range-{route}/2026/01/01/00/newer.vix"),
                2_000,
            )
            .await;
            if docs_columns {
                older.meta.index_size = 0;
                newer.meta.index_size = 0;
            }
            // (time range, ascending, the file with rows in the range, its best 3 rows)
            let cases = [
                // the newer file lies after the range
                ((900, 1_001), true, &older, vec![7, 8, 9]),
                ((900, 1_001), false, &older, vec![0, 1, 2]),
                // ... and the range ends inside the older file (991..=995)
                ((900, 996), true, &older, vec![7, 8, 9]),
                ((900, 996), false, &older, vec![5, 6, 7]),
                // the older file lies before the range
                ((1_991, 2_100), true, &newer, vec![7, 8, 9]),
                ((1_991, 2_100), false, &newer, vec![0, 1, 2]),
                // ... and the range starts inside the newer file (1_995..=2_000)
                ((1_995, 2_100), true, &newer, vec![3, 4, 5]),
                ((1_995, 2_100), false, &newer, vec![0, 1, 2]),
            ];
            for (case, (time_range, ascend, inside, expected)) in cases.into_iter().enumerate() {
                let params = Arc::new(crate::types::QueryParams {
                    trace_id: format!("outside-range-{route}-{case}"),
                    org_id: "org".to_string(),
                    stream: datafusion::common::TableReference::from("t"),
                    stream_type: StreamType::Logs,
                    stream_name: "t".to_string(),
                    time_range,
                    work_group: None,
                    use_inverted_index: true,
                    full_text_fields: None,
                });
                let mut condition = IndexCondition::new();
                condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
                let mut files = vec![older.clone(), newer.clone()];
                let (_took, add_filter_back, result) = vix_search(
                    params,
                    &mut files,
                    Some(condition),
                    Some(IndexOptimizeMode::SimpleSelect(3, ascend)),
                )
                .await
                .unwrap();
                let context = format!("{route} {time_range:?} ascend {ascend}");
                assert!(!add_filter_back, "{context}");
                assert!(matches!(result, MultiResult::SimpleSelect(3)), "{context}");
                let selected: Vec<(&str, Vec<u32>)> = files
                    .iter()
                    .map(|file| match file.selection.as_ref() {
                        Some(FileSelection::Rows(rows)) => {
                            (file.key.as_str(), rows.iter().collect())
                        }
                        other => panic!("{context}: expected candidate rows, got {other:?}"),
                    })
                    .collect();
                assert_eq!(selected, [(inside.key.as_str(), expected)], "{context}");
            }
        }

        // the file outside the range is answered without a single read,
        // whichever way its rows would be found: the term index, the docs
        // columns of a file without a sidecar, the docs columns of a file
        // whose term index cannot serve the field
        let indexed = store_core_file(
            "files/org/logs/outside-range-one/2026/01/01/00/indexed.vix",
            1_000,
        )
        .await;
        let mut indexless = indexed.clone();
        indexless.meta.index_size = 0;
        let (rows, max_ts) = (240usize, 10_000i64);
        let users = store_bloom_only_user_file(
            "files/org/logs/outside-range-one/2026/01/01/00/users.vix",
            max_ts,
            rows,
        )
        .await;
        for (file, equality) in [
            (&indexed, ("level", "info")),
            (&indexless, ("level", "info")),
            (&users, ("user_id", "u-heavy")),
        ] {
            let (min_ts, max_ts) = (file.meta.min_ts, file.meta.max_ts);
            // a row of the file lies inside the range: the file is read
            let (_route, fetches, result) =
                select_in_one_file(file, equality, true, (min_ts, max_ts + 1)).await;
            assert!(fetches > 0, "{}", file.key);
            assert!(
                matches!(
                    result,
                    Ok((_, VixSearchResult::SelectCandidates { .. }, false))
                ),
                "{}: {result:?}",
                file.key
            );
            // the range ends before the first row, at it, or starts after the last
            for time_range in [
                (min_ts - 100, min_ts - 50),
                (min_ts - 100, min_ts),
                (max_ts + 1, max_ts + 100),
            ] {
                for ascend in [true, false] {
                    let (route, fetches, result) =
                        select_in_one_file(file, equality, ascend, time_range).await;
                    let context = format!("{} {time_range:?} ascend {ascend}", file.key);
                    assert_eq!(route, source::FileRoute::Metadata, "{context}");
                    assert_eq!(fetches, 0, "{context}");
                    assert!(
                        matches!(result, Ok((_, VixSearchResult::NoMatch, false))),
                        "{context}: {result:?}"
                    );
                }
            }
        }
        // a file without recorded timestamps proves nothing: it is evaluated
        let mut unknown = indexed.clone();
        unknown.meta.min_ts = 0;
        unknown.meta.max_ts = 0;
        let (route, fetches, _result) =
            select_in_one_file(&unknown, ("level", "info"), true, (2_000, 3_000)).await;
        assert_ne!(route, source::FileRoute::Metadata);
        assert!(fetches > 0);
    }

    /// What a follower of the previous build does with a file whose rows all
    /// lie outside the time range of a select: it evaluates the file with the
    /// functions below, which find no candidate. (This build answers such a
    /// file before it reaches them.)
    #[tokio::test(flavor = "multi_thread")]
    async fn test_evaluation_finds_no_candidate_in_a_file_outside_the_time_range() {
        // the clamp `search_vix_index` derives for a file not covered by the range
        let clamp = |(start, end): (i64, i64), file: &FileKey| {
            Some((
                start.max(file.meta.min_ts),
                end.min(file.meta.max_ts.saturating_add(1)),
            ))
        };
        let equality = |field: &str, value: &str| {
            let mut condition = IndexCondition::new();
            condition.add_condition(Condition::Equal(field.into(), value.into()));
            condition
        };

        // the term index
        let (reader, file) = build_select_file("files/org/logs/t/outside.vix", 1_000);
        for time_range in [(900, 950), (900, 991), (1_001, 1_100)] {
            for ascend in [true, false] {
                let raw = evaluate_vix_index(
                    "t",
                    &reader,
                    &equality("level", "info"),
                    Some(IndexOptimizeMode::SimpleSelect(3, ascend)),
                    time_range,
                    false,
                    Some((file.meta.min_ts, file.meta.max_ts)),
                    None,
                    None,
                )
                .unwrap();
                let no_candidate = match &raw {
                    RawVixResult::ExactNoMatch => true,
                    RawVixResult::SelectCandidates { candidates, .. } => candidates.is_empty(),
                    _ => false,
                };
                assert!(no_candidate, "term index {time_range:?} ascend {ascend}");
            }
        }

        // the docs columns: a file without a sidecar, and a file whose term
        // index cannot serve the field
        let mut indexless = store_core_file(
            "files/org/logs/outside-range-eval/2026/01/01/00/indexless.vix",
            1_000,
        )
        .await;
        indexless.meta.index_size = 0;
        let users = store_bloom_only_user_file(
            "files/org/logs/outside-range-eval/2026/01/01/00/users.vix",
            10_000,
            240,
        )
        .await;
        for (file, condition) in [
            (&indexless, equality("level", "info")),
            (&users, equality("user_id", "u-heavy")),
        ] {
            let (min_ts, max_ts) = (file.meta.min_ts, file.meta.max_ts);
            for time_range in [
                (min_ts - 100, min_ts - 50),
                (min_ts - 100, min_ts),
                (max_ts + 1, max_ts + 100),
            ] {
                for ascend in [true, false] {
                    let stats = Arc::new(source::FetchStats::default());
                    let result = search_vix_docs_optimized(
                        "outside-range-eval",
                        &condition,
                        Some(IndexOptimizeMode::SimpleSelect(3, ascend)),
                        file,
                        VixReadMode::Ranged,
                        &source::ReadOperation::new(stats, None),
                        clamp(time_range, file),
                        String::new(),
                    )
                    .await;
                    let no_candidate = match &result {
                        Ok((_, VixSearchResult::NoMatch, false)) => true,
                        Ok((_, VixSearchResult::SelectCandidates { candidates, .. }, false)) => {
                            candidates.is_empty()
                        }
                        _ => false,
                    };
                    assert!(
                        no_candidate,
                        "{} {time_range:?} ascend {ascend}: {result:?}",
                        file.key
                    );
                }
            }
        }
    }

    /// A data-only core file with a native equality column contributes an
    /// exact histogram and is removed from the DataFusion scan list.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_broad_equality_histogram_is_aggregated_natively() {
        let mut master = store_core_file(
            "files/org/logs/native-histogram/2026/01/01/00/broad.vix",
            1_000,
        )
        .await;
        master.meta.index_size = 0;
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "native-histogram".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let mut files = vec![master];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty(), "native histogram must remove the file");
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![4, 5, 1, 0, 0]),
            other => panic!("expected native histogram, got {other:?}"),
        }
    }

    /// A fully covered file inside one histogram bucket uses the native
    /// predicate-only count and contributes that exact count to the bucket.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_equality_histogram_one_bucket_count_is_exact() {
        let mut master = store_core_file_with_rows(
            "files/org/logs/native-histogram/2026/01/01/00/one-bucket.vix",
            1_000,
            100,
        )
        .await;
        master.meta.index_size = 0;
        assert_eq!(
            fully_covered_file_histogram_bucket(
                &master,
                true,
                Some(&IndexOptimizeMode::SimpleHistogram(800, 500, 2, 0)),
            )
            .unwrap(),
            Some(0)
        );
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "native-histogram-one-bucket".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (800, 1_500),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let mut files = vec![master];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(800, 500, 2, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty());
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![100, 0]),
            other => panic!("expected native histogram, got {other:?}"),
        }
    }

    /// Indexless core files answer `count(*) WHERE col = 'v'` natively: a
    /// fully covered file counts the predicate column alone, a window-
    /// straddling file applies the half-open clamp, and neither falls back
    /// to the DataFusion scan branch. A needle absent from every file is a
    /// zero count, not a scan.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_equality_count_is_exact_with_clamp() {
        let mut covered = store_core_file_with_rows(
            "files/org/logs/native-count/2026/01/01/00/covered.vix",
            1_000,
            100,
        )
        .await;
        covered.meta.index_size = 0;
        // rows at 1_901..=2_000; the window ends at 1_951 → 50 rows inside
        let mut straddling = store_core_file_with_rows(
            "files/org/logs/native-count/2026/01/01/00/straddling.vix",
            2_000,
            100,
        )
        .await;
        straddling.meta.index_size = 0;
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "native-count-clamp".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (800, 1_951),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });

        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let mut files = vec![covered.clone(), straddling.clone()];
        let (_took, add_filter_back, result) = vix_search(
            Arc::clone(&params),
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleCount),
        )
        .await
        .unwrap();
        assert!(!add_filter_back);
        assert!(files.is_empty(), "both files must be answered natively");
        match result {
            MultiResult::Count(count) => assert_eq!(count, 150),
            other => panic!("expected native count, got {other:?}"),
        }

        let mut absent = IndexCondition::new();
        absent.add_condition(Condition::Equal("level".to_string(), "error".to_string()));
        let mut files = vec![covered, straddling];
        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(absent),
            Some(IndexOptimizeMode::SimpleCount),
        )
        .await
        .unwrap();
        assert!(!add_filter_back);
        assert!(
            files.is_empty(),
            "a missing needle is an exact zero, not a scan"
        );
        match result {
            MultiResult::Count(count) => assert_eq!(count, 0),
            other => panic!("expected zero count, got {other:?}"),
        }
    }

    /// A fully covered indexless file whose metadata range fits one bucket
    /// is answered without touching an object. The key deliberately does not
    /// exist in storage: any accidental open makes the test fail.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_all_histogram_uses_file_metadata() {
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "all-histogram-metadata".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::All());
        let mut files = vec![FileKey {
            key: "files/org/logs/native-histogram/2026/01/01/00/missing.vix".to_string(),
            meta: FileMeta {
                min_ts: 991,
                max_ts: 1_000,
                records: 10,
                compressed_size: 4_096,
                index_size: 0,
                ..Default::default()
            },
            ..Default::default()
        }];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 20, 2, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty(), "metadata histogram must remove the file");
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![10, 0]),
            other => panic!("expected metadata histogram, got {other:?}"),
        }
    }
    /// Production-shape smoke: every one of the 4,569 indexless current-hour
    /// ranges is metadata-answerable. Besides exact totals, nonexistent object
    /// keys prove the fan-out performs zero data/index reads.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_all_histogram_scales_across_current_hour_file_count() {
        const FILES: usize = 4_569;
        const BUCKETS: usize = 121;
        const WIDTH: u64 = 30_000_000;
        const ORIGIN: i64 = 1_000_000_000_000;

        let mut expected = vec![0u64; BUCKETS];
        let mut files = Vec::with_capacity(FILES);
        for i in 0..FILES {
            let bucket = i % BUCKETS;
            let min_ts = ORIGIN + bucket as i64 * WIDTH as i64 + 1;
            let records = (i % 97 + 1) as i64;
            expected[bucket] += records as u64;
            files.push(FileKey {
                key: format!("files/org/logs/native-histogram/2026/01/01/00/missing-{i}.vix"),
                meta: FileMeta {
                    min_ts,
                    max_ts: min_ts + 1_000,
                    records,
                    compressed_size: 4_096,
                    index_size: 0,
                    ..Default::default()
                },
                ..Default::default()
            });
        }
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "all-histogram-current-hour-scale".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (ORIGIN, ORIGIN + WIDTH as i64 * BUCKETS as i64),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::All());
        let mode = IndexOptimizeMode::SimpleHistogram(ORIGIN, WIDTH, BUCKETS, 0);

        // Warm process-global config/cache initialization outside the timed
        // run; production queriers pay it at startup, not per request.
        let mut warmup_files = files.clone();
        vix_search(
            Arc::clone(&params),
            &mut warmup_files,
            Some(condition.clone()),
            Some(mode.clone()),
        )
        .await
        .unwrap();

        let started = std::time::Instant::now();
        let (reported_ms, add_filter_back, result) =
            vix_search(params, &mut files, Some(condition), Some(mode))
                .await
                .unwrap();

        eprintln!(
            "metadata-only histogram: {FILES} files, {BUCKETS} buckets, reported {reported_ms} ms, wall {} ms",
            started.elapsed().as_millis()
        );
        assert!(!add_filter_back);
        assert!(files.is_empty());
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, expected),
            other => panic!("expected scaled metadata histogram, got {other:?}"),
        }
    }

    /// A bucket-straddling indexless file opens its data object without a
    /// sidecar, uses the existing zone/timestamp collector, and leaves the
    /// large parsed reader query-local.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_all_histogram_uses_zone_collector() {
        let mut master = store_core_file(
            "files/org/logs/native-histogram/2026/01/01/00/all-boundary.vix",
            1_000,
        )
        .await;
        master.meta.index_size = 0;
        let key = master.key.clone();
        let reader_key = reader_identity(&master);
        reader_cache::GLOBAL_CACHE.remove(&key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "all-histogram-zone".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::All());
        let mut files = vec![master];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty(), "zone histogram must remove the file");
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![4, 5, 1, 0, 0]),
            other => panic!("expected zone histogram, got {other:?}"),
        }
        assert!(
            !reader_cache::GLOBAL_CACHE.contains(&reader_key),
            "ALL histogram must not retain its data-only reader"
        );
    }

    /// An indexed ALL histogram is still data-only and query-local. Give the
    /// sidecar an impossible declared size so any attempted open fails; the
    /// zone collector must answer entirely from the data object.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexed_all_histogram_skips_sidecar() {
        let master = store_core_file(
            "files/org/logs/native-histogram/2026/01/01/00/all-indexed-boundary.vix",
            1_000,
        )
        .await;
        let mut histogram_file = master.clone();
        histogram_file.meta.index_size = i64::MAX;
        let histogram_reader_key = reader_identity(&histogram_file);
        let master_reader_key = reader_identity(&master);
        let key = master.key.clone();
        reader_cache::GLOBAL_CACHE.remove(&key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "all-indexed-histogram-zone".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::All());
        let mut files = vec![histogram_file];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty(), "zone histogram must remove the file");
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![4, 5, 1, 0, 0]),
            other => panic!("expected zone histogram, got {other:?}"),
        }
        assert!(
            !reader_cache::GLOBAL_CACHE.contains(&histogram_reader_key),
            "indexed ALL histogram must not retain its data-only reader"
        );

        let mut filtered_condition = IndexCondition::new();
        filtered_condition.add_condition(Condition::Equal(
            "level".to_string(),
            "not-present".to_string(),
        ));
        let fetch_stats = Arc::new(source::FetchStats::default());
        let (histogram_key, equality_histogram, has_skipped) = search_vix_index(
            "equality-histogram-after-all-indexed-histogram",
            (990, 1_010),
            Some(filtered_condition.clone()),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
            &master,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
            None,
        )
        .await
        .unwrap();
        assert_eq!(histogram_key, key);
        match equality_histogram {
            VixSearchResult::Histogram(histogram) => assert_eq!(histogram, vec![0; 5]),
            other => panic!("expected empty indexed histogram, got {other:?}"),
        }
        assert!(!has_skipped);
        assert!(
            reader_cache::GLOBAL_CACHE
                .get(&master_reader_key)
                .is_some_and(|reader| reader.has_index()),
            "ranged equality histogram must open its sidecar after a data-only ALL histogram"
        );

        let mut sidecar_condition = IndexCondition::new();
        sidecar_condition.add_condition(Condition::Equal(
            "level".to_string(),
            "also-not-present".to_string(),
        ));
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        let (result_key, filtered_result, has_skipped) = search_vix_index(
            "filter-after-all-indexed-histogram",
            (990, 1_010),
            Some(sidecar_condition),
            None,
            &master,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
            None,
        )
        .await
        .unwrap();

        assert_eq!(result_key, key);
        assert!(matches!(filtered_result, VixSearchResult::NoMatch));
        assert!(!has_skipped);
        assert!(
            reader_cache::GLOBAL_CACHE
                .get(&master_reader_key)
                .is_some_and(|reader| reader.has_index()),
            "a later filtered query must retain the indexed reader"
        );
    }

    /// A cold indexed equality histogram uses ranged postings without
    /// requiring a whole-file sidecar cache entry.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cold_indexed_equality_histogram_uses_postings() {
        let master = store_core_file_with_rows(
            "files/org/logs/native-histogram/2026/01/01/00/cold-indexed.vix",
            1_000,
            100,
        )
        .await;
        assert!(master.meta.index_size > 0);
        assert!(
            infra::cache::file_downloader::should_download(master.meta.records),
            "the fixture must remain eligible for the ordinary background downloader"
        );
        let key = master.key.clone();
        let sidecar_key = config::vix_sidecar_key(&key, master.meta.index_generation).unwrap();
        let reader_key = reader_identity(&master);
        reader_cache::GLOBAL_CACHE.remove(&key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        file_data::memory::remove(&sidecar_key).await.unwrap();
        file_data::disk::remove(&sidecar_key).await.unwrap();
        assert!(!file_data::memory::exist(&sidecar_key).await);
        assert!(!file_data::disk::exist(&sidecar_key).await);
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "cold-indexed-native-histogram".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let mut files = vec![master];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty(), "indexed histogram must remove the file");
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![5, 5, 1, 0, 0]),
            other => panic!("expected indexed histogram, got {other:?}"),
        }
        assert!(
            reader_cache::GLOBAL_CACHE
                .get(&reader_key)
                .is_some_and(|reader| reader.has_index()),
            "cold ranged histogram must open the sidecar"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cold_histogram_routes_count_hits_misses_and_cache_once() {
        let mut file = store_core_file_with_rows(
            "files/org/logs/cold-routes/2026/01/01/00/count.vix",
            1_000,
            100,
        )
        .await;
        let sidecar = config::vix_sidecar_key(&file.key, file.meta.index_generation).unwrap();
        let mut tally = RouteTally::new("cold-route-count", 5);
        for (needle, expected) in [("info", 100), ("missing", 0)] {
            reader_cache::GLOBAL_CACHE.remove(&file.key);
            vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(file.key.as_str()));
            file_data::memory::remove(&sidecar).await.unwrap();
            file_data::disk::remove(&sidecar).await.unwrap();
            let mut condition = IndexCondition::new();
            condition.add_condition(Condition::Equal("level".into(), needle.into()));
            for expected_route in [source::FileRoute::Postings, source::FileRoute::ResultCache] {
                let stats = Arc::new(source::FetchStats::default());
                let result = search_vix_index(
                    "cold-route-count",
                    (900, 1_100),
                    Some(condition.clone()),
                    Some(IndexOptimizeMode::SimpleHistogram(900, 200, 1, 0)),
                    &file,
                    VixReadMode::Ranged,
                    SidecarAccess::check_only(false),
                    &source::ReadOperation::new(Arc::clone(&stats), None),
                    None,
                )
                .await;
                let route = *stats.route.lock();
                tally.record(route, &result);
                let (_, result, skipped) = result.unwrap();
                assert!(!skipped);
                match result {
                    VixSearchResult::Histogram(counts) => assert_eq!(counts, vec![expected]),
                    VixSearchResult::NoMatch => assert_eq!(expected, 0),
                    other => panic!("unexpected histogram result: {other:?}"),
                }
                assert_eq!(route, expected_route);
                if expected_route == source::FileRoute::ResultCache {
                    assert_eq!(stats.fetches.load(std::sync::atomic::Ordering::Relaxed), 0);
                }
            }
        }
        // Indexless files still use native docs, including a boundary clamp.
        file.meta.index_size = 0;
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".into(), "info".into()));
        let stats = Arc::new(source::FetchStats::default());
        let result = search_vix_index(
            "cold-route-native",
            (990, 1_000),
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 2, 0)),
            &file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&stats), None),
            None,
        )
        .await;
        let route = *stats.route.lock();
        tally.record(route, &result);
        assert_eq!(route, source::FileRoute::NativeDocs);
        match result.unwrap() {
            (_, VixSearchResult::Histogram(counts), false) => assert_eq!(counts, vec![5, 5]),
            other => panic!("unexpected native histogram result: {other:?}"),
        }
        assert_eq!(tally.counts, [0, 2, 1, 2, 0]);
    }

    /// One `user_id = needle` evaluation of the bloom-only fixture with empty
    /// result and reader caches: the route taken and the result.
    async fn evaluate_user_equality(
        file: &FileKey,
        needle: &str,
        mode: Option<IndexOptimizeMode>,
        time_range: (i64, i64),
    ) -> (
        source::FileRoute,
        anyhow::Result<(String, VixSearchResult, bool)>,
    ) {
        reader_cache::GLOBAL_CACHE.remove(&file.key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(file.key.as_str()));
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("user_id".into(), needle.into()));
        let stats = Arc::new(source::FetchStats::default());
        let result = search_vix_index(
            "unservable-equality",
            time_range,
            Some(condition),
            mode,
            file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&stats), None),
            None,
        )
        .await;
        let route = *stats.route.lock();
        (route, result)
    }

    /// A lone string equality on a field the file's term index cannot serve
    /// (bloom-only `user_id`) is answered from the docs columns of a file
    /// that HAS a sidecar: at most `limit` candidates for a select and exact
    /// numbers for count and histogram, each checked against the rows the
    /// fixture wrote. Without one of those modes the file keeps its scan
    /// with the filter re-applied.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_unservable_equality_is_answered_from_docs_columns() {
        let (rows, max_ts) = (240usize, 10_000i64);
        let min_ts = max_ts - rows as i64 + 1;
        let file = store_bloom_only_user_file(
            "files/org/logs/unservable-equality/2026/01/01/00/users.vix",
            max_ts,
            rows,
        )
        .await;
        // (timestamp, row id) of the heavy user's rows, oldest first
        let heavy: Vec<(i64, u32)> = (0..rows)
            .rev()
            .filter(|row| row % 3 == 0)
            .map(|row| (max_ts - row as i64, row as u32))
            .collect();
        assert_eq!(heavy.len(), 80);
        let whole = (min_ts, max_ts + 1);
        let candidates = |result: anyhow::Result<(String, VixSearchResult, bool)>| match result {
            Ok((_, VixSearchResult::SelectCandidates { candidates, .. }, false)) => {
                let mut candidates = candidates.as_ref().clone();
                candidates.sort_unstable();
                candidates
            }
            other => panic!("expected exact select candidates, got {other:?}"),
        };

        // oldest 10 of 80 matches
        let (route, result) = evaluate_user_equality(
            &file,
            "u-heavy",
            Some(IndexOptimizeMode::SimpleSelect(10, true)),
            whole,
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        assert_eq!(candidates(result), heavy[..10]);

        // newest 10 of 80 matches
        let (route, result) = evaluate_user_equality(
            &file,
            "u-heavy",
            Some(IndexOptimizeMode::SimpleSelect(10, false)),
            whole,
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        assert_eq!(candidates(result), heavy[70..]);

        // a window that cuts the file: only rows 0..=99 are inside it
        let inside: Vec<(i64, u32)> = heavy
            .iter()
            .copied()
            .filter(|(ts, _)| *ts >= max_ts - 99)
            .collect();
        assert_eq!(inside.len(), 34);
        let (route, result) = evaluate_user_equality(
            &file,
            "u-heavy",
            Some(IndexOptimizeMode::SimpleSelect(5, true)),
            (max_ts - 99, max_ts + 1),
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        assert_eq!(candidates(result), inside[..5]);

        // a user with a single row
        let (route, result) = evaluate_user_equality(
            &file,
            "u-00100",
            Some(IndexOptimizeMode::SimpleSelect(10, true)),
            whole,
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        assert_eq!(candidates(result), [(max_ts - 100, 100)]);

        // count and histogram are exact
        let (route, result) = evaluate_user_equality(
            &file,
            "u-heavy",
            Some(IndexOptimizeMode::SimpleCount),
            whole,
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        match result.unwrap() {
            (_, VixSearchResult::Count(count), false) => assert_eq!(count, 80),
            other => panic!("unexpected count result: {other:?}"),
        }
        let (route, result) = evaluate_user_equality(
            &file,
            "u-heavy",
            Some(IndexOptimizeMode::SimpleHistogram(min_ts, 120, 2, 0)),
            whole,
        )
        .await;
        assert_eq!(route, source::FileRoute::NativeDocs);
        match result.unwrap() {
            (_, VixSearchResult::Histogram(counts), false) => assert_eq!(counts, vec![40, 40]),
            other => panic!("unexpected histogram result: {other:?}"),
        }

        // a value no row has matches nothing, exactly
        let (_, result) = evaluate_user_equality(
            &file,
            "u-nobody",
            Some(IndexOptimizeMode::SimpleSelect(10, true)),
            whole,
        )
        .await;
        match result.unwrap() {
            (_, VixSearchResult::NoMatch, false) => {}
            other => panic!("expected an exact no-match, got {other:?}"),
        }

        // no mode the docs columns implement: the scan with the filter
        // re-applied stays the answer
        for mode in [None, Some(IndexOptimizeMode::SimpleSelect(0, true))] {
            let (_, result) = evaluate_user_equality(&file, "u-heavy", mode, whole).await;
            let error = result.expect_err("the term index cannot serve the equality");
            assert!(
                error.is::<crate::index::AllConditionsSkipped>(),
                "unexpected error: {error:#}"
            );
        }
    }

    #[test]
    fn test_route_tally_classifies_final_fallbacks() {
        let mut tally = RouteTally::new("route-fallbacks", 4);
        tally.record(
            source::FileRoute::Postings,
            &Err(anyhow::anyhow!("read failed")),
        );
        tally.record(
            source::FileRoute::NativeDocs,
            &Ok((
                "file".into(),
                VixSearchResult::Skipped(SkipReason::NativeDocs),
                true,
            )),
        );
        tally.record(
            source::FileRoute::ResultCache,
            &Ok(("file".into(), VixSearchResult::Count(1), true)),
        );
        assert_eq!(tally.counts, [3, 0, 0, 0, 0]);
        assert_eq!(tally.total - tally.counts.iter().sum::<usize>(), 1);
    }

    /// Check-only miss handling must not weaken the all-local shortcut: when
    /// the sidecar bytes are already in the disk cache, top-level vix_search
    /// still opens an indexed reader and serves the histogram from postings.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_check_only_equality_histogram_still_uses_local_sidecar() {
        let master = store_core_file(
            "files/org/logs/native-histogram/2026/01/01/00/check-only-local.vix",
            1_000,
        )
        .await;
        let key = master.key.clone();
        let sidecar_key = config::vix_sidecar_key(&key, master.meta.index_generation).unwrap();
        let reader_key = reader_identity(&master);
        let sidecar = infra::storage::get(&master.account, &sidecar_key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        reader_cache::GLOBAL_CACHE.remove(&key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        file_data::memory::remove(&sidecar_key).await.unwrap();
        file_data::disk::remove(&sidecar_key).await.unwrap();
        file_data::disk::set(&sidecar_key, sidecar).await.unwrap();
        assert!(file_data::disk::exist(&sidecar_key).await);

        let trace_id = "check-only-local-sidecar-histogram";
        let params = Arc::new(crate::types::QueryParams {
            trace_id: trace_id.to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let mut files = vec![master];

        let (_took, add_filter_back, result) = vix_search(
            params,
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
        )
        .await
        .unwrap();

        assert!(!add_filter_back);
        assert!(files.is_empty());
        match result {
            MultiResult::Histogram(histogram) => assert_eq!(histogram, vec![4, 5, 1, 0, 0]),
            other => panic!("expected indexed histogram, got {other:?}"),
        }
        assert!(
            reader_cache::GLOBAL_CACHE
                .get(&reader_key)
                .is_some_and(|reader| reader.has_index()),
            "check-only probing must preserve the cached-sidecar postings path"
        );
        file_data::disk::remove(&sidecar_key).await.unwrap();
    }

    /// A first-touch equality histogram should use term postings when the
    /// sidecar file is already local, even if no parsed reader exists yet.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_local_sidecar_equality_histogram_uses_index() {
        let master = store_core_file(
            "files/org/logs/native-histogram/2026/01/01/00/local-sidecar.vix",
            1_000,
        )
        .await;
        let key = master.key.clone();
        let reader_key = reader_identity(&master);
        reader_cache::GLOBAL_CACHE.remove(&key);
        vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(key.as_str()));
        let mut condition = IndexCondition::new();
        condition.add_condition(Condition::Equal("level".to_string(), "info".to_string()));
        let fetch_stats = Arc::new(source::FetchStats::default());

        let (result_key, result, has_skipped) = search_vix_index(
            "local-sidecar-native-histogram",
            (990, 1_010),
            Some(condition),
            Some(IndexOptimizeMode::SimpleHistogram(990, 5, 5, 0)),
            &master,
            VixReadMode::Ranged,
            SidecarAccess::check_only(true),
            &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
            None,
        )
        .await
        .unwrap();

        assert_eq!(result_key, key);
        assert!(!has_skipped);
        match result {
            VixSearchResult::Histogram(histogram) => {
                assert_eq!(histogram, vec![4, 5, 1, 0, 0])
            }
            other => panic!("expected indexed histogram, got {other:?}"),
        }
        assert!(
            reader_cache::GLOBAL_CACHE
                .get(&reader_key)
                .is_some_and(|reader| reader.has_index()),
            "local sidecar histogram must retain its parsed indexed reader"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_all_multi_histogram_keeps_missing_sidecar_and_indexless_files_for_scan() {
        let indexed = store_data_only_multi_histogram_file(
            "files/org/logs/all-multi-data-only/2026/01/01/00/indexed.vix",
            true,
        )
        .await;
        let indexless = store_data_only_multi_histogram_file(
            "files/org/logs/all-multi-data-only/2026/01/01/00/indexless.vix",
            false,
        )
        .await;
        let condition = IndexCondition {
            conditions: vec![Condition::All()],
        };
        let zero_offset =
            IndexOptimizeMode::SimpleMultiHistogram(1_000, 1_010, 10, 0, "code".to_string());
        let fetch_stats = Arc::new(source::FetchStats::default());

        // Missing sidecars cannot be silently stripped from the grouped path.
        for read_mode in [VixReadMode::Ranged, VixReadMode::Cached] {
            reader_cache::GLOBAL_CACHE.remove(&indexed.key);
            vix_result_cache::GLOBAL_CACHE
                .remove_file_entries(std::iter::once(indexed.key.as_str()));
            let sidecar =
                config::vix_sidecar_key(&indexed.key, indexed.meta.index_generation).unwrap();
            file_data::memory::remove(&sidecar).await.unwrap();
            file_data::disk::remove(&sidecar).await.unwrap();

            let error = search_vix_index(
                "all-multi-missing-sidecar",
                (990, 1_010),
                Some(condition.clone()),
                Some(zero_offset.clone()),
                &indexed,
                read_mode,
                SidecarAccess::check_only(false),
                &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
                None,
            )
            .await
            .unwrap_err();
            assert!(infra::storage::is_not_found_error(&error));
        }

        // Indexless multi-histograms are never data-only eligible. Both the
        // zero-offset shape and the existing nonzero extracted shape must
        // decline to DataFusion when reached defensively.
        for mode in [
            zero_offset.clone(),
            IndexOptimizeMode::SimpleMultiHistogram(1_050, 1_060, 10, 50, "code".to_string()),
        ] {
            let (key, result, has_skipped) = search_vix_index(
                "all-multi-indexless-fallback",
                (990, 1_010),
                Some(condition.clone()),
                Some(mode),
                &indexless,
                VixReadMode::Ranged,
                SidecarAccess::check_only(false),
                &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
                None,
            )
            .await
            .unwrap();
            assert_eq!(key, indexless.key);
            assert!(matches!(
                result,
                VixSearchResult::Skipped(SkipReason::NativeDocs)
            ));
            assert!(has_skipped);
        }

        // Neither file can contribute an index aggregate; both must scan once.
        for file in [&indexed, &indexless] {
            reader_cache::GLOBAL_CACHE.remove(&file.key);
            vix_result_cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(file.key.as_str()));
        }
        let sidecar = config::vix_sidecar_key(&indexed.key, indexed.meta.index_generation).unwrap();
        file_data::memory::remove(&sidecar).await.unwrap();
        file_data::disk::remove(&sidecar).await.unwrap();
        let params = Arc::new(crate::types::QueryParams {
            trace_id: "all-multi-zero-offset-outer".to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (990, 1_010),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: None,
        });
        let mut files = vec![indexed.clone(), indexless.clone()];
        let (_, add_filter_back, result) =
            vix_search(params, &mut files, Some(condition), Some(zero_offset))
                .await
                .unwrap();
        assert!(add_filter_back);
        assert_eq!(
            files
                .iter()
                .map(|file| file.key.as_str())
                .collect::<HashSet<_>>(),
            HashSet::from([indexed.key.as_str(), indexless.key.as_str()])
        );
        match result {
            MultiResult::MultiHistogram(rows) => assert!(rows.is_empty()),
            other => panic!("expected empty index contribution, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_multi_histogram_refuses_real_condition_and_missing_breakdown() {
        let file = store_data_only_multi_histogram_file(
            "files/org/logs/all-multi-data-only/2026/01/01/00/fallback.vix",
            false,
        )
        .await;
        let fetch_stats = Arc::new(source::FetchStats::default());
        let real_condition = IndexCondition {
            conditions: vec![Condition::Equal("code".to_string(), "7".to_string())],
        };
        let mode =
            IndexOptimizeMode::SimpleMultiHistogram(1_050, 1_060, 10, 50, "code".to_string());
        let (key, result, has_skipped) = search_vix_index(
            "data-only-multi-real-condition",
            (990, 1_010),
            Some(real_condition),
            Some(mode),
            &file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
            None,
        )
        .await
        .unwrap();
        assert_eq!(key, file.key);
        assert!(matches!(
            result,
            VixSearchResult::Skipped(SkipReason::NativeDocs)
        ));
        assert!(has_skipped);

        let all = IndexCondition {
            conditions: vec![Condition::All()],
        };
        let missing_mode =
            IndexOptimizeMode::SimpleMultiHistogram(1_050, 1_060, 10, 50, "ghost".to_string());
        let (key, result, has_skipped) = search_vix_index(
            "data-only-multi-missing-breakdown",
            (990, 1_010),
            Some(all),
            Some(missing_mode),
            &file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(false),
            &source::ReadOperation::new(Arc::clone(&fetch_stats), None),
            None,
        )
        .await
        .unwrap();
        assert_eq!(key, file.key);
        assert!(matches!(
            result,
            VixSearchResult::Skipped(SkipReason::NativeDocs)
        ));
        assert!(has_skipped);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_native_equality_distinguishes_absent_from_non_string_columns() {
        use arrow::{
            array::Int64Array,
            datatypes::{DataType, Field, Schema},
        };
        use datafusion::{
            datasource::listing::{
                ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
            },
            physical_plan::collect,
            prelude::{SessionConfig, SessionContext},
        };
        use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

        use crate::datafusion::vix_format::{VixCoreFormat, inject_vix_scan_pruning};

        let complete = store_native_column_file(
            "files/org/logs/native-absence/2026/01/01/00/complete.vix",
            true,
        )
        .await;
        let incomplete = store_native_column_file(
            "files/org/logs/native-absence/2026/01/01/00/incomplete.vix",
            false,
        )
        .await;
        for (file, field, needle, retained, expected) in [
            (&complete, "ghost", "value", false, Some(vec![])),
            (&incomplete, "ghost", "value", true, Some(vec![1_001])),
            (&complete, "code", "8", true, Some(vec![1_001])),
            (&complete, "code", "not-a-number", true, None),
        ] {
            let condition = IndexCondition {
                conditions: vec![Condition::Equal(field.to_string(), needle.to_string())],
            };
            let params = Arc::new(crate::types::QueryParams {
                trace_id: format!("native-equality-{field}-{needle}"),
                org_id: "org".to_string(),
                stream: datafusion::common::TableReference::from("t"),
                stream_type: StreamType::Logs,
                stream_name: "t".to_string(),
                time_range: (990, 1_010),
                work_group: None,
                use_inverted_index: true,
                full_text_fields: None,
            });
            let mut files = vec![file.clone()];
            let (_, add_filter_back, _) = vix_search(
                params,
                &mut files,
                Some(condition),
                Some(IndexOptimizeMode::SimpleSelect(1, false)),
            )
            .await
            .unwrap();
            assert_eq!(
                files
                    .iter()
                    .map(|file| file.key.as_str())
                    .collect::<Vec<_>>(),
                if retained {
                    vec![file.key.as_str()]
                } else {
                    vec![]
                },
                "only proven absence may prune {field} = {needle:?}"
            );
            assert_eq!(add_filter_back, retained);

            // Scan exactly the surviving files and apply the residual only
            // when requested by the public pruning contract. Both matches
            // are below the first physical row, so dropping the residual or
            // applying LIMIT before it produces the wrong timestamp.
            let store = Arc::new(InMemory::new());
            for file in &files {
                let data = infra::storage::get_bytes(&file.account, &file.key)
                    .await
                    .unwrap();
                store
                    .put(&Path::from("data/file.vix"), data.into())
                    .await
                    .unwrap();
            }
            let ctx = SessionContext::new_with_config(
                SessionConfig::new()
                    .with_collect_statistics(true)
                    .with_target_partitions(1),
            );
            ctx.register_object_store(&url::Url::parse("test:///").unwrap(), store);
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("code", DataType::Int64, true),
                Field::new("ghost", DataType::Utf8, true),
            ]));
            let config = ListingTableConfig::new(ListingTableUrl::parse("test:///data/").unwrap())
                .with_listing_options(ListingOptions::new(Arc::new(VixCoreFormat::new(None))))
                .with_schema(schema);
            ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
                .unwrap();
            let residual = if add_filter_back {
                format!(" WHERE {field} = '{needle}'")
            } else {
                String::new()
            };
            let rows = async {
                let df = ctx
                    .sql(&format!(
                        "SELECT _timestamp FROM t{residual} ORDER BY _timestamp DESC LIMIT 1"
                    ))
                    .await?;
                let plan = inject_vix_scan_pruning(df.create_physical_plan().await?)?;
                let batches = collect(plan, ctx.task_ctx()).await?;
                Ok::<_, datafusion::error::DataFusionError>(
                    batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .values()
                                .iter()
                                .copied()
                        })
                        .collect::<Vec<_>>(),
                )
            }
            .await;
            match expected {
                Some(expected) => assert_eq!(rows.unwrap(), expected),
                None => assert!(rows.is_err(), "invalid numeric SQL must not become a miss"),
            }
        }
    }
}

/// Cached-vs-ranged parity: the same query battery, evaluated through the
/// production evaluation function over the same synthetic core files, once
/// with the in-memory reader (cached mode) and once with the ranged reader.
#[cfg(test)]
mod ranged_parity_tests {
    use std::ops::Range;

    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use bytes::Bytes;
    use futures::{FutureExt, future::BoxFuture};
    use vortex_index::{VixRangeSource, VixWriter, VixWriterOptions};

    use super::*;
    use crate::index::{Condition, NumericKind};

    /// Plain in-memory range source (ready futures), standing in for the
    /// infra cache ladder.
    pub(super) struct MemRangeSource(pub(super) Bytes);

    impl VixRangeSource for MemRangeSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            let out = if range.start <= range.end && range.end <= self.0.len() as u64 {
                Ok(self.0.slice(range.start as usize..range.end as usize))
            } else {
                Err(anyhow::anyhow!("range {range:?} out of bounds"))
            };
            async move { out }.boxed()
        }
    }

    /// One core file, 3000 rows: `svc`/`level` column-store + term fields,
    /// `code` term-only, `http.status` only inside `_source` (with per-row
    /// incompressible padding so the file exceeds the 64 KiB tail window and
    /// the ranged reader really fetches blob windows).
    pub(super) fn build_parity_file() -> (Bytes, Bytes) {
        build_parity_file_with_plist(VixWriterOptions::default().postings_plist_min_docs)
    }

    pub(super) fn build_parity_file_with_plist(postings_plist_min_docs: u32) -> (Bytes, Bytes) {
        let rows = 3000usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
            Field::new("level", DataType::Utf8, true),
            Field::new("code", DataType::Int64, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["level".to_string()],
            row_group_size: 512,
            postings_plist_min_docs,
            ..Default::default()
        };
        let services = ["api", "auth", "db", "web"];
        let levels = ["info", "warn", "error"];
        let mut lcg = 0x2F2F_1234_5678_9ABCu64;
        let mut pad = || {
            let mut out = String::with_capacity(64);
            for _ in 0..8 {
                lcg = lcg
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                out.push_str(&format!("{:08x}", (lcg >> 24) as u32));
            }
            out
        };
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1_000_000 - i).collect();
        let svc: Vec<Option<&str>> = (0..rows)
            .map(|i| (i % 7 != 3).then(|| services[i % services.len()]))
            .collect();
        let level: Vec<Option<&str>> = (0..rows)
            .map(|i| (i % 5 != 2).then(|| levels[i % levels.len()]))
            .collect();
        let code: Vec<Option<i64>> = (0..rows)
            .map(|i| (i % 3 != 1).then_some(200 + (i % 5) as i64 * 100))
            .collect();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                let mut parts = vec![format!("\"_timestamp\":{}", ts[i])];
                if let Some(s) = svc[i] {
                    parts.push(format!("\"svc\":\"{s}\""));
                }
                if let Some(l) = level[i] {
                    parts.push(format!("\"level\":\"{l}\""));
                }
                if let Some(c) = code[i] {
                    parts.push(format!("\"code\":{c}"));
                }
                if i % 2 == 0 {
                    parts.push(format!("\"http.status\":\"{}\"", 200 + (i % 4) * 100));
                }
                parts.push(format!("\"payload\":\"{}\"", pad()));
                format!("{{{}}}", parts.join(","))
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(svc)),
                Arc::new(StringArray::from(level)),
                Arc::new(Int64Array::from(code)),
            ],
        )
        .unwrap();
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(
                &batch,
                &StringArray::from_iter_values(sources.iter().map(String::as_str)),
                None,
            )
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        (
            Bytes::from(data),
            Bytes::from(index.expect("indexed parity fixture has a sidecar")),
        )
    }

    /// A deterministic, order-insensitive rendering of one evaluation result.
    pub(super) fn fingerprint(raw: &RawVixResult) -> String {
        match raw {
            RawVixResult::ExactNoMatch => "no-match".to_string(),
            RawVixResult::ExactAllRows(rows) => format!("all-rows:{rows}"),
            RawVixResult::PartialFields => "partial-fields".to_string(),
            RawVixResult::MissingColumn { field } => format!("missing-column:{field}"),
            RawVixResult::Count { count, has_skipped } => format!("count:{count}:{has_skipped}"),
            RawVixResult::Bitmap {
                bitmap,
                row_count,
                row_group_size,
                has_skipped,
            } => format!(
                "bitmap:{:?}:{row_count}:{row_group_size:?}:{has_skipped}",
                bitmap.set_indices().collect::<Vec<_>>()
            ),
            RawVixResult::SelectCandidates {
                candidates,
                row_count,
                row_group_size,
            } => format!("select:{candidates:?}:{row_count}:{row_group_size:?}"),
            RawVixResult::Histogram {
                histogram,
                has_skipped,
            } => format!("histogram:{histogram:?}:{has_skipped}"),
            RawVixResult::MultiHistogram { rows, has_skipped } => {
                // per-bucket breakdown order is hash-map driven (the merge
                // re-aggregates): compare as a sorted multiset
                let mut sorted = rows.clone();
                sorted.sort();
                format!("multi-histogram:{sorted:?}:{has_skipped}")
            }
            RawVixResult::TopN {
                groups,
                has_skipped,
            } => {
                // tied counts come back in hash-map order (the final
                // aggregate re-sums): compare as a sorted multiset
                let mut sorted = groups.clone();
                sorted.sort();
                format!("topn:{sorted:?}:{has_skipped}")
            }
            RawVixResult::Distinct {
                values,
                has_skipped,
            } => {
                let mut sorted: Vec<&String> = values.iter().collect();
                sorted.sort();
                format!("distinct:{sorted:?}:{has_skipped}")
            }
            RawVixResult::MinMax { value, has_skipped } => {
                format!("min-max:{value:?}:{has_skipped}")
            }
        }
    }

    fn condition(conditions: Vec<Condition>) -> IndexCondition {
        let mut index_condition = IndexCondition::new();
        for c in conditions {
            index_condition.add_condition(c);
        }
        index_condition
    }

    #[test]
    fn cached_and_ranged_modes_return_identical_results() {
        let (data, index) = build_parity_file();
        assert!(
            data.len() + index.len() > 64 * 1024,
            "parity pair must exceed the tail window to exercise ranged blobs"
        );
        // cached mode's reader: complete in-memory bytes
        let mem_reader = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
        // decode-path reader: the same bytes with the zone table stripped, so
        // the fast paths take the full-decode path — a third parity leg
        // proving the zone-map path (mem/ranged) agrees with the decode path
        // (old files) end-to-end through `evaluate_vix_index`
        let decode_reader = VixReader::open_with_index(
            Bytes::from(vortex_index::test_support::strip_zone_map_property(&data).unwrap()),
            Some(index.clone()),
        )
        .unwrap();
        assert!(mem_reader.zone_chunks().is_some());
        assert!(decode_reader.zone_chunks().is_none());
        // ranged mode's reader: range fetches against the same bytes
        let ranged_reader = VixReader::open_ranged_with_index(
            Arc::new(MemRangeSource(data)) as _,
            Some(Arc::new(MemRangeSource(index)) as _),
        )
        .unwrap();

        let full_range = (0i64, 2_000_000i64);
        let narrow_range = (995_000i64, 999_000i64);

        let conditions = vec![
            condition(vec![Condition::Equal("svc".into(), "api".into())]),
            condition(vec![Condition::Equal("svc".into(), "nope".into())]),
            condition(vec![Condition::NotEqual("level".into(), "info".into())]),
            condition(vec![Condition::In(
                "level".into(),
                vec!["warn".into(), "error".into()],
                false,
            )]),
            condition(vec![Condition::Regex("svc".into(), "a.*".into())]),
            condition(vec![Condition::MatchAll("error".into())]),
            condition(vec![Condition::MatchAll("err*".into())]),
            condition(vec![Condition::FuzzyMatchAll("erros".into(), 1)]),
            condition(vec![Condition::IsNotNull("http.status".into())]),
            condition(vec![Condition::All()]),
            condition(vec![
                Condition::Equal("svc".into(), "db".into()),
                Condition::Equal("level".into(), "error".into()),
            ]),
            condition(vec![Condition::Or(vec![
                Condition::Equal("svc".into(), "web".into()),
                Condition::Not(Box::new(Condition::Equal("level".into(), "info".into()))),
            ])]),
            // string-semantics Equal on the numeric field: numeric values
            // live under TAGGED canonical terms, so the raw-string probe
            // matches only string-stored rows (none here) — served exactly,
            // not skipped (json_get_str maps number-stored rows to NULL)
            condition(vec![
                Condition::Equal("code".into(), "200".into()),
                Condition::Equal("svc".into(), "api".into()),
            ]),
            // numeric-semantics comparisons probe the tagged canonical
            // forms (plus the raw spellings for string-stored drift)
            condition(vec![Condition::NumericCmp(
                "code".into(),
                vec!["200".into()],
                false,
                NumericKind::Int,
            )]),
            condition(vec![Condition::NumericCmp(
                "code".into(),
                vec!["200".into(), "400".into()],
                true,
                NumericKind::Int,
            )]),
            condition(vec![Condition::NumericCmp(
                "code".into(),
                vec!["200".into()],
                false,
                NumericKind::Float,
            )]),
            // references a field NO document carries -> that condition is
            // the exact empty result (VixQuery::Nothing), the AND matches
            // nothing and has_skipped stays false
            condition(vec![
                Condition::Equal("unknown_field".into(), "x".into()),
                Condition::Equal("svc".into(), "api".into()),
            ]),
        ];
        let rules: Vec<Option<IndexOptimizeMode>> = vec![
            None,
            Some(IndexOptimizeMode::SimpleCount),
            Some(IndexOptimizeMode::SimpleSelect(7, false)),
            Some(IndexOptimizeMode::SimpleSelect(7, true)),
            Some(IndexOptimizeMode::SimpleHistogram(990_000, 1_000, 12, 0)),
            // buckets narrower than a docs chunk, plus a ts_offset — stresses
            // the zone-map straddle/decode split and the origin shift
            Some(IndexOptimizeMode::SimpleHistogram(990_017, 100, 120, 17)),
            Some(IndexOptimizeMode::SimpleMultiHistogram(
                990_000,
                1_000_001,
                5_000,
                0,
                "level".into(),
            )),
            // narrow multi-histogram buckets with an offset
            Some(IndexOptimizeMode::SimpleMultiHistogram(
                990_017,
                1_000_018,
                500,
                17,
                "level".into(),
            )),
            Some(IndexOptimizeMode::SimpleTopN(vec!["svc".into()], 3, false)),
            Some(IndexOptimizeMode::SimpleDistinct("level".into(), 10, true)),
            // reads a docs column the file lacks -> MissingColumn parity
            Some(IndexOptimizeMode::SimpleTopN(
                vec!["http.status".into()],
                3,
                false,
            )),
            // M16 count(field): stats-answered (mem/ranged) must equal the
            // zone-stripped full-decode leg on every condition and range
            Some(IndexOptimizeMode::SimpleCountField("svc".into())),
            Some(IndexOptimizeMode::SimpleCountField("code".into())),
            // absent docs column: MissingColumn parity (columns_complete is
            // unset on this fixture, so no zero shortcut)
            Some(IndexOptimizeMode::SimpleCountField("http.status".into())),
            // M16 min/max: numeric stats folds vs the decode leg; string
            // and absent columns degrade identically on every leg
            Some(IndexOptimizeMode::SimpleMinMax("code".into(), false)),
            Some(IndexOptimizeMode::SimpleMinMax("code".into(), true)),
            Some(IndexOptimizeMode::SimpleMinMax("_timestamp".into(), true)),
            Some(IndexOptimizeMode::SimpleMinMax("_timestamp".into(), false)),
            Some(IndexOptimizeMode::SimpleMinMax("svc".into(), false)),
            Some(IndexOptimizeMode::SimpleMinMax("http.status".into(), true)),
        ];

        let mut cases = 0usize;
        for cond in &conditions {
            for rule in &rules {
                for (range, in_range) in [(full_range, true), (narrow_range, false)] {
                    let cached = evaluate_vix_index(
                        "parity-cached",
                        &mem_reader,
                        cond,
                        rule.clone(),
                        range,
                        in_range,
                        None,
                        None,
                        Some(&["level".to_string()]),
                    );
                    let ranged = evaluate_vix_index(
                        "parity-ranged",
                        &ranged_reader,
                        cond,
                        rule.clone(),
                        range,
                        in_range,
                        None,
                        None,
                        Some(&["level".to_string()]),
                    );
                    let decode = evaluate_vix_index(
                        "parity-decode",
                        &decode_reader,
                        cond,
                        rule.clone(),
                        range,
                        in_range,
                        None,
                        None,
                        Some(&["level".to_string()]),
                    );
                    let render = |result: &anyhow::Result<RawVixResult>| match result {
                        Ok(raw) => fingerprint(raw),
                        Err(e) => format!("error:{e}"),
                    };
                    assert_eq!(
                        render(&cached),
                        render(&ranged),
                        "parity failure for condition {:?} rule {rule:?} range {range:?}",
                        cond.to_query(),
                    );
                    assert_eq!(
                        render(&cached),
                        render(&decode),
                        "zone/decode parity failure for condition {:?} rule {rule:?} range \
                         {range:?}",
                        cond.to_query(),
                    );
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, conditions.len() * rules.len() * 2);

        // a condition referencing ONLY a field no document carries is the
        // exact empty result in both modes (the file gets eliminated, no
        // filter-back) — the ranged reader answers the key-term probe from
        // the same dictionary ranges
        let unknown = condition(vec![Condition::Equal("unknown_field".into(), "x".into())]);
        for reader in [&mem_reader, &ranged_reader] {
            match evaluate_vix_index(
                "p",
                reader,
                &unknown,
                None,
                full_range,
                true,
                None,
                None,
                Some(&["level".to_string()]),
            )
            .unwrap()
            {
                RawVixResult::Bitmap {
                    bitmap,
                    has_skipped,
                    ..
                } => {
                    assert!(!has_skipped, "absent fields are exact, never a skip");
                    assert_eq!(bitmap.count_set_bits(), 0);
                }
                other => panic!("expected an empty bitmap, got {}", fingerprint(&other)),
            }
        }

        // a condition referencing ONLY a carried-but-not-value-indexed field
        // (fts-only storage: tokens exist, raw whole values do not) narrows
        // to the field-scoped token superset identically in both modes
        // (has_skipped: the caller adds the filter back)
        let tokens_only = condition(vec![Condition::Equal("level".into(), "info".into())]);
        let superset = |reader: &VixReader| match evaluate_vix_index(
            "p",
            reader,
            &tokens_only,
            None,
            full_range,
            true,
            None,
            None,
            Some(&["level".to_string()]),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "a token superset is never served as exact");
                bitmap.set_indices().collect::<Vec<_>>()
            }
            other => panic!("expected a superset bitmap, got {}", fingerprint(&other)),
        };
        let cached_rows = superset(&mem_reader);
        assert!(!cached_rows.is_empty(), "the fixture carries `info` levels");
        assert_eq!(cached_rows, superset(&ranged_reader));

        // sanity: the battery had real matches, not a wall of empty bitmaps
        let probe = evaluate_vix_index(
            "parity-probe",
            &ranged_reader,
            &condition(vec![Condition::Equal("svc".into(), "api".into())]),
            None,
            full_range,
            true,
            None,
            None,
            Some(&["level".to_string()]),
        )
        .unwrap();
        match probe {
            RawVixResult::Bitmap { bitmap, .. } => assert!(bitmap.count_set_bits() > 100),
            other => panic!("expected a bitmap, got {}", fingerprint(&other)),
        }
    }

    /// M16 §4 e2e: a count-shaped aggregate whose SINGLE conjunct is a
    /// numeric equality the index cannot serve (the field is bloom-only
    /// demoted — no terms) is answered EXACTLY from chunk stats + decode:
    /// `has_skipped` comes back false (the file is answered, not sent to
    /// the scan branch), counts equal the per-row oracle, the window clamp
    /// composes, and every count-shaped consumer (count(*), count(field),
    /// min/max, histogram) agrees with its decode oracle. Without a zone
    /// table the arm stands down (`has_skipped` stays true — scan fallback).
    #[test]
    fn m16_stats_eq_serves_demoted_numeric_equality() {
        const ROWS: usize = 256; // 4 chunks x 64 rows
        let ts: Vec<i64> = (0..ROWS as i64).map(|i| 100_000 - i).collect();
        // the §4 verdict shapes: all-7s / mixed 7-8 / all-9s / 7s-with-nulls
        let gate: Vec<Option<i64>> = (0..ROWS)
            .map(|i| match i / 64 {
                0 => Some(7),
                1 => Some(if i % 2 == 0 { 7 } else { 8 }),
                2 => Some(9),
                _ => (i % 4 != 0).then_some(7),
            })
            .collect();
        let code: Vec<Option<i64>> = (0..ROWS).map(|i| Some(i as i64 % 31)).collect();
        let svc: Vec<Option<&str>> = (0..ROWS).map(|i| (i % 5 != 4).then_some("api")).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("gate", DataType::Int64, true),
            Field::new("code", DataType::Int64, true),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(Int64Array::from(gate.clone())),
                Arc::new(Int64Array::from(code.clone())),
                Arc::new(StringArray::from(svc.clone())),
            ],
        )
        .unwrap();
        let sources = StringArray::from(vec!["{}"; ROWS]);
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                docs_chunk_bytes: 1, // 64-row chunk floor
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &sources, None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let index = index.expect("indexed fixture has a sidecar");
        // mark `gate` PARTIAL in the sidecar (the prod shape: type drift /
        // term-plan taints) — its value terms cannot be trusted, so the
        // NumericCmp conjunct is index-unservable for this file
        let index = vortex_index::test_support::repack_properties(&index, |properties| {
            for (key, value) in properties.iter_mut() {
                if key == "partial_fields" {
                    *value = r#"["gate"]"#.to_string();
                }
            }
            Ok(())
        })
        .unwrap();
        let reader =
            VixReader::open_with_index(Bytes::from(data.clone()), Some(Bytes::from(index.clone())))
                .unwrap();
        assert!(
            reader.partial_fields().contains("gate"),
            "precondition: gate must be a partial field (index-unservable)"
        );
        let cond = condition(vec![Condition::NumericCmp(
            "gate".into(),
            vec!["7".into()],
            false,
            NumericKind::Int,
        )]);
        let in_window = |window: Option<(i64, i64)>, i: usize| {
            window.is_none_or(|(s, e)| ts[i] >= s && ts[i] < e)
        };
        let count_oracle = |window: Option<(i64, i64)>| -> u64 {
            (0..ROWS)
                .filter(|&i| gate[i] == Some(7) && in_window(window, i))
                .count() as u64
        };
        let full = (0i64, 200_000i64);
        // straddles chunks 1 and 2 mid-chunk
        let straddle = (100_000 - 170, 100_000 - 90 + 1);

        // count(*): exact, has_skipped false — the file is ANSWERED
        match evaluate_vix_index(
            "m16-eq",
            &reader,
            &cond,
            Some(IndexOptimizeMode::SimpleCount),
            full,
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert!(!has_skipped, "the stats-decided conjunct is exact");
                assert_eq!(count, count_oracle(None));
            }
            other => panic!("expected a count, got {}", fingerprint(&other)),
        }
        // straddling window: the clamp composes with the stats bitmap
        match evaluate_vix_index(
            "m16-eq",
            &reader,
            &cond,
            Some(IndexOptimizeMode::SimpleCount),
            straddle,
            false,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert!(!has_skipped);
                assert_eq!(count, count_oracle(Some(straddle)));
            }
            other => panic!("expected a count, got {}", fingerprint(&other)),
        }
        // count(field): non-null svc over the matched rows
        match evaluate_vix_index(
            "m16-eq",
            &reader,
            &cond,
            Some(IndexOptimizeMode::SimpleCountField("svc".into())),
            full,
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert!(!has_skipped);
                let oracle = (0..ROWS)
                    .filter(|&i| gate[i] == Some(7) && svc[i].is_some())
                    .count() as u64;
                assert_eq!(count, oracle);
            }
            other => panic!("expected a count, got {}", fingerprint(&other)),
        }
        // min/max(code) over the matched rows
        for is_max in [false, true] {
            match evaluate_vix_index(
                "m16-eq",
                &reader,
                &cond,
                Some(IndexOptimizeMode::SimpleMinMax("code".into(), is_max)),
                full,
                true,
                None,
                None,
                None,
            )
            .unwrap()
            {
                RawVixResult::MinMax { value, has_skipped } => {
                    assert!(!has_skipped);
                    let it = (0..ROWS)
                        .filter(|&i| gate[i] == Some(7))
                        .filter_map(|i| code[i]);
                    let oracle = (if is_max { it.max() } else { it.min() }).map(MinMaxValue::I64);
                    assert_eq!(value, oracle, "is_max={is_max}");
                }
                other => panic!("expected min/max, got {}", fingerprint(&other)),
            }
        }
        // histogram(count): the stats bitmap feeds the zone fold; compare
        // against the per-row oracle bucketing
        let (min_value, width, buckets) = (full.0, 25_000u64, 8usize);
        match evaluate_vix_index(
            "m16-eq",
            &reader,
            &cond,
            Some(IndexOptimizeMode::SimpleHistogram(
                min_value, width, buckets, 0,
            )),
            full,
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Histogram {
                histogram,
                has_skipped,
            } => {
                assert!(!has_skipped);
                let mut oracle = vec![0u64; buckets];
                for i in 0..ROWS {
                    if gate[i] == Some(7) {
                        let bucket = ((ts[i] - min_value) / width as i64) as usize;
                        if bucket < buckets {
                            oracle[bucket] += 1;
                        }
                    }
                }
                assert_eq!(histogram, oracle);
            }
            other => panic!("expected a histogram, got {}", fingerprint(&other)),
        }
        // zone-stripped file: no chunk geometry — the arm stands down and
        // the pre-M16 semantics govern (every conjunct skipped => the
        // per-file AllConditionsSkipped error, the caller scans the file)
        let stripped = VixReader::open_with_index(
            Bytes::from(vortex_index::test_support::strip_zone_map_property(&data).unwrap()),
            Some(Bytes::from(index)),
        )
        .unwrap();
        let err = match evaluate_vix_index(
            "m16-eq",
            &stripped,
            &cond,
            Some(IndexOptimizeMode::SimpleCount),
            full,
            true,
            None,
            None,
            None,
        ) {
            Err(e) => e,
            Ok(raw) => panic!(
                "no zone table: the all-skipped fallback must govern, got {}",
                fingerprint(&raw)
            ),
        };
        assert!(
            err.downcast_ref::<crate::index::AllConditionsSkipped>()
                .is_some(),
            "the fallback must stay the deterministic per-file skip: {err}"
        );
    }

    /// M16: on a COLUMNS-COMPLETE file, count(field)/min-max over an absent
    /// column are exact empty contributions (0 / no value) — never a scan;
    /// without the marker the same evaluations degrade to MissingColumn.
    #[test]
    fn m16_absent_column_exact_zero_on_columns_complete_files() {
        let build = |columns_complete: bool| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("svc", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![1_000i64, 999, 998])),
                    Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
                ],
            )
            .unwrap();
            // no hidden `_source` fields: the completeness claim is honest
            let sources = StringArray::from(vec![r#"{"svc":"a"}"#; 3]);
            let mut writer = VixWriter::new(
                &schema,
                VixWriterOptions {
                    columns_complete,
                    ..Default::default()
                },
                false,
            );
            writer
                .push_batch_with_source(&batch, &sources, None)
                .unwrap();
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(Bytes::from(data), index.map(Bytes::from)).unwrap()
        };
        let all = condition(vec![Condition::All()]);
        let complete = build(true);
        assert!(complete.columns_complete());
        match evaluate_vix_index(
            "m16-cc",
            &complete,
            &all,
            Some(IndexOptimizeMode::SimpleCountField("ghost".into())),
            (0, 2_000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count { count, has_skipped } => {
                assert_eq!((count, has_skipped), (0, false));
            }
            other => panic!("expected count 0, got {}", fingerprint(&other)),
        }
        match evaluate_vix_index(
            "m16-cc",
            &complete,
            &all,
            Some(IndexOptimizeMode::SimpleMinMax("ghost".into(), true)),
            (0, 2_000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::MinMax { value, has_skipped } => {
                assert_eq!((value, has_skipped), (None, false));
            }
            other => panic!("expected empty min/max, got {}", fingerprint(&other)),
        }
        // without the marker: `_source` may hide values — scan fallback
        let incomplete = build(false);
        for rule in [
            IndexOptimizeMode::SimpleCountField("ghost".into()),
            IndexOptimizeMode::SimpleMinMax("ghost".into(), false),
        ] {
            match evaluate_vix_index(
                "m16-cc",
                &incomplete,
                &all,
                Some(rule),
                (0, 2_000),
                true,
                None,
                None,
                None,
            )
            .unwrap()
            {
                RawVixResult::MissingColumn { field } => assert_eq!(field, "ghost"),
                other => panic!("expected missing-column, got {}", fingerprint(&other)),
            }
        }
    }
}

// =====================================================================
// Evaluation memory pool tests — admission is by count alone, so the
// pool (`ZO_VIX_EVAL_MAX_BYTES`) never refuses only while every evaluation's
// measured reader ownership fits its share of it: pool ÷ slots. The known
// shapes complete under a private pool of exactly that share, without the
// growth wait or a sticky refusal.
// =====================================================================
#[cfg(test)]
mod evaluation_memory_tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::*;
    use crate::{
        index::{Condition, IndexCondition},
        vix::ranged_parity_tests::{MemRangeSource, build_parity_file, fingerprint},
    };

    /// One slot's share of the pool at the repo defaults: a 1 GiB pool
    /// (`ZO_VIX_EVAL_MAX_BYTES` 0 => min(mem/8, 1 GiB)) over 64 slots
    /// (`ZO_VIX_SEARCH_CONCURRENCY` 0 => 4 x CPU, capped at 64). Prod runs
    /// 4 GiB over 256 slots - the same share.
    const POOL_SHARE_BYTES: usize = (1 << 30) / 64;

    fn condition_all() -> IndexCondition {
        let mut c = IndexCondition::new();
        c.add_condition(Condition::All());
        c
    }

    fn in_condition(field: &str, values: &[&str]) -> IndexCondition {
        let mut c = IndexCondition::new();
        c.add_condition(Condition::In(
            field.to_string(),
            values.iter().map(|v| v.to_string()).collect(),
            false,
        ));
        c
    }

    /// A 100k-row no-null fixture mirroring vortex_index's
    /// `build_large_core_file`: one distinct `svc` value per row (100k
    /// unique terms), `level` cycling three values. The group collectors
    /// answer without scan refusals on it (no NULL/missing values).
    fn build_large_no_null_file() -> (Bytes, Bytes) {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };

        let rows = 100_000usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, false),
            Field::new("level", DataType::Utf8, false),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1_000_000 + i).collect();
        let svc: Vec<String> = (0..rows).map(|i| format!("svc_{i:06}")).collect();
        let levels = ["info", "warn", "error"];
        let level: Vec<&str> = (0..rows).map(|i| levels[i % levels.len()]).collect();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                format!(
                    "{{\"_timestamp\":{},\"svc\":\"{}\",\"level\":\"{}\"}}",
                    ts[i], svc[i], level[i]
                )
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from_iter_values(
                    svc.iter().map(String::as_str),
                )),
                Arc::new(StringArray::from(level)),
            ],
        )
        .unwrap();
        let mut writer =
            vortex_index::VixWriter::new(&schema, vortex_index::VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(
                &batch,
                &StringArray::from_iter_values(sources.iter().map(String::as_str)),
                None,
            )
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        (
            Bytes::from(data),
            Bytes::from(index.expect("indexed fixture has a sidecar")),
        )
    }

    /// The fixture as a ranged (data, sidecar) pair.
    fn ranged_reader(data: Bytes, index: Bytes) -> VixReader {
        VixReader::open_ranged_with_index(
            Arc::new(MemRangeSource(data)) as _,
            Some(Arc::new(MemRangeSource(index)) as _),
        )
        .unwrap()
    }

    /// Run one evaluation on a private pool of exactly one slot's share and
    /// return (result, reader-owned peak). Panics on a growth wait or a
    /// refusal: the pool has no spare capacity beyond the share, so any
    /// ownership above it is refused here.
    #[allow(clippy::too_many_arguments)]
    fn evaluate_under_pool_share(
        label: &str,
        data: &Bytes,
        index: &Bytes,
        condition: &IndexCondition,
        mode: IndexOptimizeMode,
        time_range: (i64, i64),
        file_range: (i64, i64),
        full_text_fields: Option<&[String]>,
    ) -> (RawVixResult, usize) {
        let permit =
            source::try_acquire_evaluation_under(POOL_SHARE_BYTES).expect("a free evaluation slot");
        let operation = source::ReadOperation::new(Arc::new(source::FetchStats::default()), None);
        let (data, index) = (data.clone(), index.clone());
        let started = std::time::Instant::now();
        let (result, owned_peak) = operation
            .run_evaluation(&permit, || {
                let reader = ranged_reader(data, index);
                let result = evaluate_vix_index(
                    label,
                    &reader,
                    condition,
                    Some(mode),
                    time_range,
                    true,
                    Some(file_range),
                    None,
                    full_text_fields,
                )?;
                anyhow::Ok((result, reader.memory_peak()))
            })
            .unwrap_or_else(|error| {
                panic!("{label} must complete under the pool share: {error:#}")
            });
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "{label}: completion must not hit the 500 ms growth wait (owned peak {owned_peak} B)"
        );
        assert!(
            permit.check_refusal().is_ok(),
            "{label}: no sticky refusal (owned peak {owned_peak} B)"
        );
        eprintln!("{label}: reader-owned peak {owned_peak} B (pool share {POOL_SHARE_BYTES} B)");
        (result, owned_peak)
    }

    /// The dictionary-answer shapes (exact-term count, condition-all top-N
    /// and distinct, the sole positive IN multi-histogram) complete under
    /// one slot's share of the pool.
    #[test]
    fn dictionary_answer_shapes_fit_the_pool_share() {
        // Count answers on the 3000-row parity fixture (exact-term count);
        // group collectors need a no-null fixture (NULL/missing values
        // legitimately refuse the dictionary fast paths).
        let parity = build_parity_file();
        let large = build_large_no_null_file();
        let all = condition_all();
        let equal = {
            let mut c = IndexCondition::new();
            c.add_condition(Condition::Equal("svc".into(), "api".into()));
            c
        };
        let ins = in_condition("level", &["info", "warn"]);

        // (fixture, rows, condition, mode)
        #[allow(clippy::type_complexity)]
        let shapes: Vec<(&(Bytes, Bytes), i64, &IndexCondition, IndexOptimizeMode)> = vec![
            (&parity, 3000, &equal, IndexOptimizeMode::SimpleCount),
            // condition-all groups over the 100k-row/100k-distinct-svc
            // fixture, grouped on the 3-value field (the prod trace shape;
            // grouping on the 100k-distinct field exceeds the group cap and
            // legitimately scans instead)
            (
                &large,
                100_000,
                &all,
                IndexOptimizeMode::SimpleTopN(vec!["level".into()], 10, false),
            ),
            (
                &large,
                100_000,
                &all,
                IndexOptimizeMode::SimpleDistinct("level".into(), 10, false),
            ),
            // sole positive IN on the grouped field (large fixture; the
            // parity fixture declares `level` fts-only, so an IN on it is
            // skipped there and correctly never rides the fast path)
            (
                &large,
                100_000,
                &ins,
                IndexOptimizeMode::SimpleMultiHistogram(
                    0,
                    2_000_000,
                    60_000_000,
                    0,
                    "level".into(),
                ),
            ),
        ];
        for ((data, index), rows, condition, mode) in shapes {
            let name = mode.to_rule_string();
            let (result, _) = evaluate_under_pool_share(
                &name,
                data,
                index,
                condition,
                mode,
                (0, 2_000_000),
                (1_000_000, 1_000_000 + rows),
                None,
            );
            assert!(
                !matches!(
                    result,
                    RawVixResult::PartialFields | RawVixResult::MissingColumn { .. }
                ),
                "{name} must answer under the pool share, got {}",
                fingerprint(&result)
            );
        }
    }

    /// The `.201` failure mode, pinned: a residual-refined aggregate's
    /// measured ownership - the detached docs footer open charges the full
    /// `footer_memory_bound` on top of the ranged open - fits one slot's
    /// share. The file is ranged, 200k rows with an fts field, its docs
    /// blob larger than the detached open's 1 MiB initial read; the
    /// condition is an fts-field equality (a token superset) so the
    /// residual actually runs and point-reads the column. `.201` grew each
    /// such evaluation by ~37 MB (the then x64 footer charge), which this
    /// pool refuses.
    #[test]
    fn residual_refined_histogram_fits_the_pool_share() {
        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let rows = 200_000usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("level", DataType::Utf8, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1_000_000 + i * 10).collect();
        let level: Vec<&str> = (0..rows)
            .map(|i| if i % 3 == 0 { "info" } else { "warn" })
            .collect();
        // every 20,000th row holds the phrase; rows 10 apart hold its tokens
        // reordered (the superset the index returns, the residual rejects)
        let message: Vec<String> = (0..rows)
            .map(|i| {
                if i % 20_000 == 0 {
                    "deploy callback sent".to_string()
                } else if i % 20_000 == 10 {
                    "sent callback deploy".to_string()
                } else {
                    format!(
                        "worker {i} heartbeat ok payload-{:08x}-{:08x}",
                        i * 2654435761u64 as usize,
                        i ^ 0x5bd1e995
                    )
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(level.clone())),
                Arc::new(StringArray::from(message.clone())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                format!(
                    r#"{{"_timestamp":{},"level":"{}","message":{}}}"#,
                    ts[i],
                    level[i],
                    serde_json::to_string(&message[i]).unwrap()
                )
            })
            .collect();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let (data, index) = (Bytes::from(data), Bytes::from(index.unwrap()));
        assert!(
            data.len() as u64 > 2 * vortex_index::DETACHED_DOCS_FOOTER_READ_BYTES,
            "the docs object must exceed the detached initial read ({} B)",
            data.len()
        );

        let condition = IndexCondition {
            conditions: vec![
                Condition::Equal("message".into(), "deploy callback sent".into()),
                Condition::Equal("level".into(), "info".into()),
            ],
        };
        let mode = IndexOptimizeMode::SimpleHistogram(1_000_000, 500_000, 4, 0);
        let fts = ["message".to_string()];
        let (result, _) = evaluate_under_pool_share(
            "residual-under-pool-share",
            &data,
            &index,
            &condition,
            mode,
            (1_000_000, 1_000_000 + rows as i64 * 10),
            (1_000_000, 1_000_000 + (rows as i64 - 1) * 10),
            Some(&fts),
        );
        match result {
            RawVixResult::Histogram {
                histogram,
                has_skipped,
            } => {
                assert!(!has_skipped, "refined in the index phase");
                // phrase rows 0, 20k, ..., 180k; `info` = i % 3 == 0 -> rows
                // 0, 60k, 120k, 180k; buckets of 50k rows (500,000 us)
                assert_eq!(histogram, vec![1, 1, 1, 1]);
            }
            other => panic!("expected an exact histogram, got {other:?}"),
        }
    }
}

// =====================================================================
// Adversarial review tests — query-evaluation correctness pass.
//
// `review_finding_*` tests PIN currently-wrong behavior (each carries a
// FINDING comment stating the correct answer); they are tripwires that
// must be updated when the underlying bug is fixed. The other `review_*`
// tests VERIFY an attacked area as correct.
// =====================================================================
#[cfg(test)]
mod review_tests {
    use std::sync::Arc;

    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use config::meta::{
        inverted_index::IndexOptimizeMode,
        stream::{FileKey, FileMeta, FileSelection},
    };
    use hashbrown::HashMap;
    use vortex_index::{VixQuery, VixReader, VixWriter, VixWriterOptions};

    use super::{
        CacheEntry, MultiResult, RawVixResult, RowIdBitmap, VixSearchResult, evaluate_vix_index,
        generate_cache_key, pruner::SimpleSelectPruner, superset_cache_key, vix_result_cache,
    };
    use crate::index::{Condition, IndexCondition};

    /// One-batch core file with a single structured string field `svc`
    /// (term-indexed, not column-stored).
    pub(super) fn svc_file(svcs: &[Option<&str>]) -> VixReader {
        let rows = svcs.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1000 - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(svcs.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| match svcs[i] {
                Some(svc) => format!(
                    r#"{{"_timestamp":{},"svc":{}}}"#,
                    ts[i],
                    serde_json::to_string(svc).unwrap()
                ),
                None => format!(r#"{{"_timestamp":{}}}"#, ts[i]),
            })
            .collect();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        }
    }

    /// One-batch core file with `svc` fully term-indexed and `payload`
    /// PARTIAL via the source-driven unknown-key cause — `payload` is
    /// absent from the writer schema, so the rebuild derivation finds its
    /// string values in `_source` with no term field to file them under:
    /// value terms incomplete, key terms still emitted. The #32 incident
    /// shape in miniature. (This fixture historically manufactured the
    /// taint with an oversize value under a tiny `max_raw_term_len`; since
    /// the 2026-08-12 owner call oversize values skip WITHOUT degrading
    /// the field, so that cause can no longer produce a partial field.)
    fn partial_payload_file(svcs: &[Option<&str>], payloads: &[Option<&str>]) -> VixReader {
        let rows = svcs.len();
        assert_eq!(rows, payloads.len());
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1000 - i).collect();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                let mut doc = serde_json::json!({ "_timestamp": ts[i] });
                if let Some(svc) = svcs[i] {
                    doc["svc"] = serde_json::json!(svc);
                }
                if let Some(payload) = payloads[i] {
                    doc["payload"] = serde_json::json!(payload);
                }
                doc.to_string()
            })
            .collect();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        writer
            .push_docs_rows(
                &Int64Array::from(ts),
                &[],
                &StringArray::from(sources),
                None,
            )
            .unwrap();
        {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        }
    }

    /// #32: a partial field no longer sends the whole file to the scan
    /// branch — value-term conditions skip THEIR conjunct (superset +
    /// filter-back), and IS [NOT] NULL evaluates EXACTLY via key terms
    /// (which the writer emits even for the doc whose value term was
    /// skipped — the invariant this test pins end to end).
    #[test]
    fn partial_field_conditions_serve_at_conjunct_granularity() {
        // rows: 0=svc a + un-termed payload, 1=svc a + null payload,
        //       2=svc b + un-termed payload, 3=svc b + null payload
        let reader = partial_payload_file(
            &[Some("a"), Some("a"), Some("b"), Some("b")],
            &[Some("an-unindexed-payload-value"), None, Some("ok"), None],
        );
        assert!(
            reader.partial_fields().contains("payload"),
            "the unknown-key values must mark payload partial"
        );

        let eval = |conditions: Vec<Condition>| {
            evaluate_vix_index(
                "p32",
                &reader,
                &IndexCondition { conditions },
                None,
                (0, 2000),
                true,
                None,
                None,
                None,
            )
        };

        // IS NOT NULL alone: EXACT via key terms — doc 0 (value term
        // skipped) still counts as having the field
        match eval(vec![Condition::IsNotNull("payload".into())]).unwrap() {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(!has_skipped, "IS NOT NULL on a partial field is exact");
                assert_eq!(
                    bitmap.set_indices().collect::<Vec<_>>(),
                    vec![0, 2],
                    "the un-termed doc must be visible through its key term"
                );
            }
            RawVixResult::PartialFields => panic!("expected a bitmap, got PartialFields"),
            _ => panic!("expected a bitmap"),
        }

        // AND(svc=a, payload IS NULL): fully exact, no skip
        match eval(vec![
            Condition::Equal("svc".into(), "a".into()),
            Condition::IsNull("payload".into()),
        ])
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(!has_skipped);
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![1]);
            }
            _ => panic!("expected a bitmap"),
        }

        // AND(svc=a, payload='ok'): the payload conjunct skips (value terms
        // incomplete), svc=a serves as a SUPERSET with the filter re-applied
        match eval(vec![
            Condition::Equal("svc".into(), "a".into()),
            Condition::Equal("payload".into(), "ok".into()),
        ])
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(has_skipped, "the partial-field conjunct must be skipped");
                assert_eq!(
                    bitmap.set_indices().collect::<Vec<_>>(),
                    vec![0, 1],
                    "the residual svc=a superset"
                );
            }
            _ => panic!("expected a bitmap"),
        }

        // lone value-term condition on the partial field: every conjunct
        // skipped -> the deterministic AllConditionsSkipped error path (the
        // file keeps for the scan branch)
        assert!(eval(vec![Condition::Equal("payload".into(), "ok".into())]).is_err());
    }

    /// The pre-clamp bitmap memo and the main result cache share a key for
    /// (condition, rule=None, file): both reduce to
    /// `generate_cache_key(cond, &None, file, None, None)` when the file is fully
    /// covered. The main hit path serves entries under that key as EXACT —
    /// it has no reader open to re-derive `has_skipped` — so a SUPERSET
    /// bitmap must never land under it (#34). Pin: a superset eval memoizes
    /// under `superset_cache_key` only, an exact eval under the key itself;
    /// a later superset eval of the same shape re-clamps the superset memo
    /// (the planted memo is served instead of a fresh evaluation) while an
    /// exact eval ignores it.
    #[test]
    fn superset_bitmap_memoizes_under_its_own_key_only() {
        // rows ts 1000, 999, 998, 997; payload is partial (unknown-key
        // values, no term field)
        let reader = partial_payload_file(
            &[Some("a"), Some("a"), Some("b"), Some("b")],
            &[Some("an-unindexed-payload-value"), None, Some("ok"), None],
        );
        // window [999, 2000) straddles the file (min_ts 997)
        let straddle = |conditions: Vec<Condition>, key: &str| {
            evaluate_vix_index(
                "p0-memo",
                &reader,
                &IndexCondition { conditions },
                None,
                (999, 2000),
                false,
                None,
                Some(key.to_string()),
                None,
            )
        };
        let superset_shape = || {
            vec![
                Condition::Equal("svc".into(), "a".into()),
                Condition::Equal("payload".into(), "ok".into()),
            ]
        };
        let rows = |raw: RawVixResult| match raw {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => (bitmap.set_indices().collect::<Vec<_>>(), has_skipped),
            _ => panic!("expected a bitmap"),
        };

        let key_sup = "superset-memo-collision-sup";
        let (clamped, has_skipped) = rows(straddle(superset_shape(), key_sup).unwrap());
        assert!(has_skipped, "fixture must produce a superset eval");
        assert_eq!(clamped, vec![0, 1], "svc=a rows inside [999, 2000)");
        assert!(
            vix_result_cache::GLOBAL_CACHE.get(key_sup, None).is_none(),
            "a superset bitmap under the exact key would serve as EXACT on \
             the main cache-hit path — it must never be stored there"
        );
        match vix_result_cache::GLOBAL_CACHE.get(&superset_cache_key(key_sup), None) {
            Some(VixSearchResult::RowIdsSelection { row_ids, .. }) => {
                assert_eq!(
                    row_ids.iter().collect::<Vec<_>>(),
                    vec![0, 1],
                    "the pre-clamp superset (svc=a) under the superset key"
                );
            }
            other => panic!("superset memo missing: {other:?}"),
        }

        // a superset eval re-clamps the superset memo: plant a different
        // set and observe it served
        vix_result_cache::GLOBAL_CACHE.put(
            superset_cache_key(key_sup),
            CacheEntry::RowIds(Arc::new(RowIdBitmap::from_row_ids(4, [1u32, 3])), None),
        );
        let (clamped, has_skipped) = rows(straddle(superset_shape(), key_sup).unwrap());
        assert!(has_skipped);
        assert_eq!(clamped, vec![1], "row 3 (ts 997) is clamped away");

        // an exact eval of a shape sharing the key never reads the superset
        // memo: it evaluates, and memoizes under the exact key
        let key_exact = "superset-memo-collision-exact";
        vix_result_cache::GLOBAL_CACHE.put(
            superset_cache_key(key_exact),
            CacheEntry::RowIds(Arc::new(RowIdBitmap::from_row_ids(4, [3u32])), None),
        );
        let (clamped, has_skipped) =
            rows(straddle(vec![Condition::Equal("svc".into(), "a".into())], key_exact).unwrap());
        assert!(!has_skipped, "control eval must be exact");
        assert_eq!(
            clamped,
            vec![0, 1],
            "evaluated, not served from the superset memo"
        );
        match vix_result_cache::GLOBAL_CACHE.get(key_exact, None) {
            Some(VixSearchResult::RowIdsSelection { row_ids, .. }) => {
                assert_eq!(row_ids.iter().collect::<Vec<_>>(), vec![0, 1]);
            }
            other => panic!("exact pre-clamp bitmaps must keep memoizing: {other:?}"),
        }
    }

    /// One-batch core file with a full-text field `message` (tokens only).
    fn fts_file(messages: &[&str]) -> VixReader {
        let rows = messages.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("message", DataType::Utf8, true),
        ]));
        let opts = VixWriterOptions {
            fts_field_names: vec!["message".to_string()],
            ..Default::default()
        };
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1000 - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(messages.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| {
                format!(
                    r#"{{"_timestamp":{},"message":{}}}"#,
                    ts[i],
                    serde_json::to_string(messages[i]).unwrap()
                )
            })
            .collect();
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        }
    }

    /// The active full-text scope is validated from the field table, not a
    /// dictionary probe. A scope field the file has no column for is
    /// omitted (the scan cannot match on it either); a scope field that is
    /// a plain column here — not token-indexed — makes full-text
    /// unservable for the file: the match_all conjunct is skipped
    /// (`has_skipped`) while `svc = …` still narrows, and eliminates the
    /// file exactly when it matches nothing. Previously the whole file went
    /// to the scan (`PartialFields`) before any other conjunct was seen.
    #[test]
    fn partially_indexed_fulltext_scope_skips_the_fulltext_conjunct_only() {
        // `message` is fts-indexed, `log` is a raw column (term-indexed, NOT
        // fts), `svc` a term field; `body` is no column of this file
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
            Field::new("message", DataType::Utf8, true),
            Field::new("log", DataType::Utf8, true),
        ]));
        let ts = vec![1000i64, 999, 998, 997];
        let svc = vec![Some("a"), Some("a"), Some("b"), Some("b")];
        let message = vec!["hello world", "goodbye", "hello again", "nothing"];
        let log = vec!["x hello", "y", "z", "w"];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(svc.clone())),
                Arc::new(StringArray::from(message.clone())),
                Arc::new(StringArray::from(log.clone())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..4)
            .map(|i| {
                format!(
                    r#"{{"_timestamp":{},"svc":"{}","message":{},"log":{}}}"#,
                    ts[i],
                    svc[i].unwrap(),
                    serde_json::to_string(message[i]).unwrap(),
                    serde_json::to_string(log[i]).unwrap()
                )
            })
            .collect();
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                fts_field_names: vec!["message".to_string()],
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let reader =
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap();
        assert!(reader.has_field("log") && !reader.fts_fields().contains("log"));
        assert!(!reader.has_field("body"));
        let eval = |conditions: Vec<Condition>, scope: &[&str]| {
            let scope: Vec<String> = scope.iter().map(|s| s.to_string()).collect();
            evaluate_vix_index(
                "scope",
                &reader,
                &IndexCondition { conditions },
                None,
                (0, 2000),
                true,
                None,
                None,
                Some(&scope),
            )
            .unwrap()
        };
        let rows = |raw: RawVixResult| match raw {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => (bitmap.set_indices().collect::<Vec<_>>(), has_skipped),
            _ => panic!("expected a bitmap"),
        };

        // scope {message, body}: body is no column → omitted, match_all is
        // exact over message (rows 0 and 2 carry `hello`)
        let (hits, has_skipped) = rows(eval(
            vec![Condition::MatchAll("hello".into())],
            &["message", "body"],
        ));
        assert_eq!(hits, vec![0, 2]);
        assert!(!has_skipped);

        // scope {message, log}: log is an unindexed column → full text is
        // unservable; `svc = a` alone narrows (superset: rows 0, 1)
        let (hits, has_skipped) = rows(eval(
            vec![
                Condition::MatchAll("hello".into()),
                Condition::Equal("svc".into(), "a".into()),
            ],
            &["message", "log"],
        ));
        assert_eq!(hits, vec![0, 1]);
        assert!(has_skipped, "the skipped match_all re-applies in the scan");

        // ... and an exact conjunct that matches nothing eliminates the file
        let (hits, has_skipped) = rows(eval(
            vec![
                Condition::MatchAll("hello".into()),
                Condition::Equal("svc".into(), "zzz".into()),
            ],
            &["message", "log"],
        ));
        assert!(hits.is_empty());
        assert!(has_skipped);

        // a lone match_all with an unservable scope: every conjunct skipped,
        // the deterministic AllConditionsSkipped path (file to the scan)
        assert!(
            evaluate_vix_index(
                "scope",
                &reader,
                &IndexCondition {
                    conditions: vec![Condition::MatchAll("hello".into())]
                },
                None,
                (0, 2000),
                true,
                None,
                None,
                Some(&["message".to_string(), "log".to_string()]),
            )
            .is_err()
        );
    }

    fn eval_bits(reader: &VixReader, conditions: Vec<Condition>) -> (Vec<usize>, bool) {
        let condition = IndexCondition { conditions };
        match evaluate_vix_index(
            "review",
            reader,
            &condition,
            None,
            (0, 2000),
            true,
            None,
            None,
            Some(&["message".to_string()]),
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => (bitmap.set_indices().collect(), has_skipped),
            _ => panic!("expected a bitmap"),
        }
    }

    /// FIXED (was a finding): `field = ''` now matches from the index —
    /// the writer raw-indexes empty-string values (wave-A writer fix), and
    /// the negation carries the KeyExists non-null guard (fix 5), so
    /// `svc != ''` returns exactly the SQL rows with the filter still
    /// removable.
    #[test]
    fn review_finding_equal_empty_string_drops_rows() {
        let reader = svc_file(&[Some("a"), Some(""), Some("b"), None]);
        // the index's own key terms prove row 1 carries a svc value
        assert!(reader.key_exists("svc").unwrap().value(1));
        assert!(reader.partial_fields().is_empty());

        // svc = '' -> row 1, straight from the index
        let (rows, has_skipped) =
            eval_bits(&reader, vec![Condition::Equal("svc".into(), "".into())]);
        assert_eq!(rows, vec![1]);
        assert!(!has_skipped);

        // svc IN ('', 'a') -> rows 0 and 1
        let (rows, has_skipped) = eval_bits(
            &reader,
            vec![Condition::In(
                "svc".into(),
                vec!["".into(), "a".into()],
                false,
            )],
        );
        assert_eq!(rows, vec![0, 1]);
        assert!(!has_skipped);

        // svc != '' -> exactly the SQL rows {0, 2}: the '' row is excluded
        // by the negation and the null row by the KeyExists guard
        let (rows, has_skipped) =
            eval_bits(&reader, vec![Condition::NotEqual("svc".into(), "".into())]);
        assert_eq!(rows, vec![0, 2]);
        assert!(!has_skipped);
        // ... and the (now correct) index answer may drop the filter
        assert!(Condition::NotEqual("svc".into(), "".into()).can_remove_filter());
    }

    /// FIXED (was a finding inherited from the baseline implementation):
    /// `field != value` / `field NOT IN (..)` no longer match NULL rows.
    /// SQL three-valued logic excludes them (`NULL != 'a'` is NULL);
    /// to_vix_query now conjoins `KeyExists(field)` (key term ⇔ non-null,
    /// exact on core files), so `can_remove_filter() == true` stays sound.
    /// General `NOT(..)` shapes get no guard and keep the scan-side filter
    /// instead (`can_remove_filter() == false`).
    #[test]
    fn review_finding_not_equal_matches_null_rows() {
        let reader = svc_file(&[Some("a"), None, Some("b")]);
        let (rows, has_skipped) =
            eval_bits(&reader, vec![Condition::NotEqual("svc".into(), "a".into())]);
        // SQL answer: {2} — the null row 1 is excluded.
        assert_eq!(rows, vec![2]);
        assert!(!has_skipped);
        assert!(Condition::NotEqual("svc".into(), "a".into()).can_remove_filter());

        // negated IN carries the same guard
        let (rows, has_skipped) = eval_bits(
            &reader,
            vec![Condition::In(
                "svc".into(),
                vec!["a".into(), "c".into()],
                true,
            )],
        );
        assert_eq!(rows, vec![2]);
        assert!(!has_skipped);
        assert!(Condition::In("svc".into(), vec!["a".into()], true).can_remove_filter());

        // a general NOT(..) still inverts the bitmap (null row included),
        // but its filter is NOT removable, so the scan re-check repairs it
        let (rows, _) = eval_bits(
            &reader,
            vec![Condition::Not(Box::new(Condition::Equal(
                "svc".into(),
                "a".into(),
            )))],
        );
        assert_eq!(rows, vec![1, 2]);
        assert!(
            !Condition::Not(Box::new(Condition::Equal("svc".into(), "a".into())))
                .can_remove_filter()
        );
    }

    /// FIXED (was a finding): write side and match_all now share ONE
    /// canonical tokenizer (`vortex_index::o2_tokenize` — ASCII runs
    /// split at non-ASCII boundaries, per-char non-ASCII alphanumerics,
    /// byte-length filter), so match_all agrees with the indexed tokens on
    /// non-ASCII text. Files stamped with the legacy `o2-v1` tokenizer
    /// property re-tokenize at their next compaction; ASCII behavior is
    /// identical either way.
    /// Non-ASCII token conjunctions can be candidate supersets: the retained
    /// scan predicate must reject separated tokens that are not the literal.
    #[test]
    fn review_finding_match_all_tokenizer_mismatch_on_non_ascii() {
        let messages = [
            "用户admin登录",
            "plain admin login",
            "café latte",
            "size 中 large",
            "caf é",
        ];
        let reader = fts_file(&messages);

        // the index contains the canonical tokens
        let any = |token: &str| VixQuery::TokenAnyField {
            token: token.as_bytes().to_vec(),
        };
        assert_eq!(
            reader
                .eval(&any("admin"))
                .unwrap()
                .set_indices()
                .collect::<Vec<_>>(),
            vec![0, 1],
            "the CJK-glued 'admin' run is indexed as its own token"
        );
        assert_eq!(
            reader
                .eval(&any("caf"))
                .unwrap()
                .set_indices()
                .collect::<Vec<_>>(),
            vec![2, 4]
        );

        // ... and match_all tokenizes with the same function
        assert_eq!(
            super::index_match_all_tokens("café"),
            vec!["caf".to_string(), "é".to_string()]
        );
        assert_eq!(
            super::index_match_all_tokens("用户admin登录"),
            vec![
                "用".to_string(),
                "户".to_string(),
                "admin".to_string(),
                "登".to_string(),
                "录".to_string()
            ]
        );

        // The two tokens also match separated text: do not remove the
        // scan-side literal predicate or return its candidate count.
        let (rows, has_skipped) = eval_bits(&reader, vec![Condition::MatchAll("café".into())]);
        assert_eq!(rows, vec![2, 4]);
        assert!(has_skipped);
        let values: Arc<dyn arrow::array::Array> = if config::get_config().common.utf8_view_enabled
        {
            Arc::new(arrow::array::StringViewArray::from(messages.to_vec()))
        } else {
            Arc::new(StringArray::from(messages.to_vec()))
        };
        let schema = Arc::new(Schema::new(vec![Field::new(
            "message",
            values.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).unwrap();
        let selected = Condition::MatchAll("café".into())
            .to_physical_expr(&schema, &["message".to_string()])
            .unwrap()
            .evaluate(&batch)
            .unwrap()
            .into_array(messages.len())
            .unwrap();
        let selected = selected
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        assert_eq!(
            rows.into_iter()
                .filter(|&row| selected.value(row))
                .collect::<Vec<_>>(),
            vec![2]
        );

        // match_all('admin'): both the plain and the CJK-glued doc match
        let (rows, has_skipped) = eval_bits(&reader, vec![Condition::MatchAll("admin".into())]);
        assert_eq!(rows, vec![0, 1]);
        assert!(!has_skipped);

        // match_all('用户admin登录'): exactly the doc containing that text
        let (rows, has_skipped) =
            eval_bits(&reader, vec![Condition::MatchAll("用户admin登录".into())]);
        assert_eq!(rows, vec![0]);
        assert!(has_skipped);

        // a standalone CJK char (3 bytes >= min 2) is indexed AND queryable
        let (rows, has_skipped) = eval_bits(&reader, vec![Condition::MatchAll("中".into())]);
        assert_eq!(rows, vec![3]);
        assert!(has_skipped);
    }

    /// FIXED (was a finding inherited in shape from the baseline
    /// implementation):
    /// the per-file result-cache key now hashes the condition STRUCT
    /// (derived `Hash`) instead of concatenating display strings, so a
    /// crafted VALUE containing " AND " no longer collides with a
    /// two-condition query on the same file and rule.
    #[test]
    fn review_finding_result_cache_key_not_injective() {
        let file = FileKey {
            key: "files/org/logs/s/1.vix".to_string(),
            meta: FileMeta {
                min_ts: 1,
                max_ts: 10,
                records: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let rule = Some(IndexOptimizeMode::SimpleCount);

        let crafted = IndexCondition {
            conditions: vec![Condition::Equal("a".into(), "b AND c=d".into())],
        };
        let two = IndexCondition {
            conditions: vec![
                Condition::Equal("a".into(), "b".into()),
                Condition::Equal("c".into(), "d".into()),
            ],
        };
        let key_crafted = generate_cache_key(&crafted, &rule, &file, None, None);
        let key_two = generate_cache_key(&two, &rule, &file, None, None);
        assert!(!key_crafted.is_empty());
        assert!(!key_two.is_empty());
        // structurally different queries never share a key
        assert_ne!(key_crafted, key_two);

        // same condition still hits the same key (cache stays useful)
        assert_eq!(
            key_two,
            generate_cache_key(&two.clone(), &rule, &file, None, None)
        );
        // ...and the key still separates rules and files
        let other_rule = Some(IndexOptimizeMode::SimpleDistinct("a".into(), 10, true));
        assert_ne!(
            key_two,
            generate_cache_key(&two, &other_rule, &file, None, None)
        );
        let other_file = FileKey {
            key: "files/org/logs/s/2.vix".to_string(),
            ..file.clone()
        };
        assert_ne!(
            key_two,
            generate_cache_key(&two, &rule, &other_file, None, None)
        );
    }

    /// Plain row-selection (no optimize rule) caches under the reserved "n"
    /// rule tag: the key is non-empty, stable, and distinct from every
    /// optimize-mode key for the same condition + file.
    #[test]
    fn result_cache_key_covers_plain_row_selection() {
        let file = FileKey {
            key: "files/org/logs/s/1.vix".to_string(),
            meta: FileMeta {
                min_ts: 1,
                max_ts: 10,
                records: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("a".into(), "b".into())],
        };

        let plain = generate_cache_key(&condition, &None, &file, None, None);
        assert!(!plain.is_empty());
        assert_eq!(
            plain,
            generate_cache_key(&condition, &None, &file, None, None)
        );
        assert_ne!(
            plain,
            generate_cache_key(
                &condition,
                &Some(IndexOptimizeMode::SimpleCount),
                &file,
                None,
                None
            )
        );
        // "n" is reserved: no optimize-mode rule string may collide with it
        for rule in [
            IndexOptimizeMode::SimpleCount,
            IndexOptimizeMode::SimpleSelect(10, false),
            IndexOptimizeMode::SimpleHistogram(0, 60, 10, 0),
            IndexOptimizeMode::SimpleTopN(vec!["f".into()], 10, false),
            IndexOptimizeMode::SimpleDistinct("f".into(), 10, false),
        ] {
            assert_ne!(rule.to_rule_string(), "n");
        }
    }

    /// Straddling files key on the EFFECTIVE time clamp (query range
    /// intersected with the file span): different clamps never collide,
    /// and windows sharing the same overlap share the key.
    #[test]
    fn result_cache_key_pins_time_clamp_for_straddlers() {
        let file = FileKey {
            key: "files/org/logs/s/1.vix".to_string(),
            meta: FileMeta {
                min_ts: 100,
                max_ts: 200,
                records: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("a".into(), "b".into())],
        };
        let rule = Some(IndexOptimizeMode::SimpleCount);

        let full = generate_cache_key(&condition, &rule, &file, None, None);
        let clamp_a = generate_cache_key(&condition, &rule, &file, Some((150, 201)), None);
        let clamp_b = generate_cache_key(&condition, &rule, &file, Some((160, 201)), None);
        assert_ne!(full, clamp_a);
        assert_ne!(clamp_a, clamp_b);
        // identical effective overlap -> identical key (cross-window reuse)
        assert_eq!(
            clamp_a,
            generate_cache_key(&condition, &rule, &file, Some((150, 201)), None)
        );
    }

    /// VERIFIED (per-file layer): filtered aggregates route per file.
    /// Single-field TopN/Distinct serve EXACTLY from the term dictionary
    /// (per value, postings ∩ condition bitmap — backlog #21);
    /// MultiHistogram reads the docs column, which v2 all-columns files
    /// always carry for present fields — while a field ABSENT from the file
    /// entirely still reports MissingColumn (scan fallback). The
    /// MissingColumn probe remains the ONLY old/new-file routing: flight
    /// keeps every MissingColumn/PartialFields/error file in vix_search's
    /// returned list and moves it to the scan branch — degradation per
    /// file, never a hard error and never a partial aggregate. (There is
    /// no global settings stamp; see split_file_list_by_time_range.)
    #[test]
    fn review_filtered_aggregates_on_missing_docs_column_fall_back() {
        let reader = svc_file(&[Some("api"), Some("db"), Some("api")]);
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("svc".into(), "api".into())],
        };
        match evaluate_vix_index(
            "review",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleTopN(
                vec!["svc".to_string()],
                10,
                false,
            )),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::TopN {
                groups,
                has_skipped,
            } => {
                assert!(!has_skipped);
                assert_eq!(groups, vec![(vec![Some("api".to_string())], 2)]);
            }
            _ => panic!("filtered single-field TopN must serve from the dictionary"),
        }
        match evaluate_vix_index(
            "review",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleDistinct(
                "svc".to_string(),
                10,
                true,
            )),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Distinct {
                values,
                has_skipped,
            } => {
                assert!(!has_skipped);
                assert_eq!(values.len(), 1);
                assert!(values.contains("api"));
            }
            _ => panic!("filtered Distinct must serve from the dictionary"),
        }
        // MultiHistogram reads the docs column — present on every v2 file
        // for present fields, so it SERVES ...
        match evaluate_vix_index(
            "review",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleMultiHistogram(
                0,
                2000,
                100,
                0,
                "svc".to_string(),
            )),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::MultiHistogram { rows, has_skipped } => {
                assert!(!has_skipped);
                assert!(
                    rows.iter().all(|(_, value, _)| value == "api"),
                    "condition-filtered breakdown: {rows:?}"
                );
                assert_eq!(
                    rows.iter().map(|(_, _, count)| count).sum::<u64>(),
                    2,
                    "svc=api rows: {rows:?}"
                );
            }
            _ => panic!("v2: MultiHistogram over a present column must serve"),
        }
        // ... while a field ABSENT from the file keeps the per-file
        // MissingColumn fallback (the routing this test pins)
        match evaluate_vix_index(
            "review",
            &reader,
            &condition,
            Some(IndexOptimizeMode::SimpleMultiHistogram(
                0,
                2000,
                100,
                0,
                "ghost".to_string(),
            )),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::MissingColumn { field } => assert_eq!(field, "ghost"),
            _ => panic!("expected MissingColumn for a field absent from the file"),
        }
        // unfiltered single-field TopN over the same file is served
        // index-only (dictionary), never skipped
        let all = IndexCondition {
            conditions: vec![Condition::All()],
        };
        match evaluate_vix_index(
            "review",
            &reader,
            &all,
            Some(IndexOptimizeMode::SimpleTopN(
                vec!["svc".to_string()],
                10,
                false,
            )),
            (0, 2000),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::TopN {
                mut groups,
                has_skipped,
            } => {
                groups.sort();
                assert!(!has_skipped);
                assert_eq!(
                    groups,
                    vec![
                        (vec![Some("api".to_string())], 2),
                        (vec![Some("db".to_string())], 1),
                    ]
                );
            }
            _ => panic!("expected TopN"),
        }
    }

    /// VERIFIED: the SimpleSelect global merge selects exactly `limit`
    /// rows when candidates tie at the cut, and the weakest-winner file
    /// pruning keeps candidate-less files whose range TOUCHES the weakest
    /// winning timestamp (`>=`), so a tied row in an unindexed file is
    /// never wrongly dropped.
    #[test]
    fn review_simple_select_ties_at_the_cut() {
        let mk_file = |key: &str, min_ts: i64, max_ts: i64| FileKey {
            key: key.to_string(),
            meta: FileMeta {
                min_ts,
                max_ts,
                records: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        // desc, limit 2; candidates: a: (100, 99), b: (99) — the two 99s
        // tie at the cut; c has NO candidates but max_ts == 99 (tied)
        // and d sorts strictly below the weakest winner.
        let files = vec![
            mk_file("a", 90, 100),
            mk_file("b", 90, 99),
            mk_file("c", 10, 99),
            mk_file("d", 10, 98),
        ];
        let ordered = files.clone();
        let mut pruner = SimpleSelectPruner::new(2, false, &ordered);
        pruner.record_candidates("a".to_string(), Arc::new(vec![(100, 0), (99, 1)]), None);
        pruner.record_candidates("b".to_string(), Arc::new(vec![(99, 7)]), None);
        let mut map: HashMap<String, FileKey> =
            files.into_iter().map(|f| (f.key.clone(), f)).collect();
        pruner.finalize("review", &mut map);

        // exactly 2 winning rows across the candidate files
        let selected: u64 = ["a", "b"]
            .iter()
            .filter_map(|k| map.get(*k))
            .map(|f| match f.selection.as_ref() {
                Some(FileSelection::Rows(bits)) => bits.matched(),
                _ => 0,
            })
            .sum();
        assert_eq!(selected, 2);
        // ts=100 always wins, so file a keeps at least one row
        assert!(map.contains_key("a"));
        // the tied candidate-less file must survive (max_ts == weakest 99)
        assert!(
            map.contains_key("c"),
            "file tying the weakest winner must not be pruned"
        );
        // strictly-older file is safely pruned
        assert!(!map.contains_key("d"));
    }

    fn query_params(trace_id: &str) -> Arc<super::QueryParams> {
        Arc::new(crate::types::QueryParams {
            trace_id: trace_id.to_string(),
            org_id: "org".to_string(),
            stream: datafusion::common::TableReference::from("t"),
            stream_type: config::meta::stream::StreamType::Logs,
            stream_name: "t".to_string(),
            time_range: (0, 2000),
            work_group: None,
            use_inverted_index: true,
            full_text_fields: Some(vec!["message".to_string()]),
        })
    }

    fn agg_file_key(key: &str, records: i64, compressed_size: i64) -> FileKey {
        FileKey {
            key: key.to_string(),
            meta: FileMeta {
                min_ts: 1000 - records + 1,
                max_ts: 1000,
                records,
                compressed_size,
                // indexed core file: index candidates are filtered on
                // index_size > 0 (index-off files stay on the scan path)
                index_size: 1,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Fix 3 degradation, whole vix_search layer: under an aggregate mode a
    /// file that ERRORS twice (its bytes exist nowhere — open fails, the
    /// retry fails again) comes back in the file list for the caller's scan
    /// branch, while an answered file's contribution stays in the result —
    /// correct totals, no hard error, no lost files.
    #[tokio::test(flavor = "multi_thread")]
    async fn review_wave_b_erroring_file_lands_in_scan_branch_with_correct_totals() {
        // GOOD file: its parsed reader is pre-seeded into the reader cache
        // (ranged mode serves it with zero IO)
        let good_key = "files/org/logs/t/2024/01/01/00/wave_b_good_count.vix";
        let good_reader = svc_file(&[Some("api"), Some("db"), Some("api")]);
        let good_file = agg_file_key(good_key, 3, 4096);
        drop(
            crate::vix::reader_cache::GLOBAL_CACHE
                .put(
                    crate::vix::reader_cache::ReaderCacheKey::new(
                        good_file.key.clone(),
                        good_file.meta.index_generation,
                        good_file.meta.index_size,
                    ),
                    good_reader,
                )
                .unwrap(),
        );

        // BAD file: not cached anywhere, no such object in storage — every
        // read attempt (including the retry) fails
        let bad_key = "files/org/logs/t/2024/01/01/00/wave_b_missing_object.vix";
        let bad_file = agg_file_key(bad_key, 5, 4096);

        let condition = IndexCondition {
            conditions: vec![Condition::Equal("svc".into(), "api".into())],
        };
        let mut files = vec![good_file, bad_file];
        let (_took, add_filter_back, result) = super::vix_search(
            query_params("wave-b-error-degrade"),
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleCount),
        )
        .await
        .expect("per-file errors must degrade, not fail the query");

        // the failed file is BACK for the scan branch, with the filter
        assert!(add_filter_back);
        assert_eq!(
            files.iter().map(|f| f.key.as_str()).collect::<Vec<_>>(),
            vec![bad_key],
            "the twice-erroring file must land in the scan list"
        );
        // ... while the good file's exact count is already in the result
        match result {
            MultiResult::Count(count) => assert_eq!(count, 2, "svc=api matches 2 of 3 rows"),
            other => panic!("expected Count, got {other:?}"),
        }
    }

    /// Item 4 (2026-10-06): an aggregate fast-path result over a SKIPPED
    /// condition (here: equality on an fts-only field, a token superset)
    /// is refined in the index phase — the candidates' columns are
    /// point-read and the whole condition re-evaluated — so the file is
    /// answered EXACTLY instead of being kept for the scan branch. Before
    /// this the Count would have been an overcount and the file went back
    /// with the filter.
    #[tokio::test(flavor = "multi_thread")]
    async fn review_wave_b_skipped_condition_is_refined_to_the_exact_count() {
        let key = "files/org/logs/t/2024/01/01/00/wave_b_fts_skip.vix";
        let reader = fts_file(&["hello world", "goodbye world"]);
        let file = agg_file_key(key, 2, 4096);
        drop(
            crate::vix::reader_cache::GLOBAL_CACHE
                .put(
                    crate::vix::reader_cache::ReaderCacheKey::new(
                        file.key.clone(),
                        file.meta.index_generation,
                        file.meta.index_size,
                    ),
                    reader,
                )
                .unwrap(),
        );

        // both rows carry `world`; the fts-field equality narrows to its
        // tokens (`hello`, `world`: row 0 only) and is still a superset by
        // contract — the residual filter proves row 0 equals the value
        let condition = IndexCondition {
            conditions: vec![
                Condition::Equal("message".into(), "hello world".into()),
                Condition::MatchAll("world".into()),
            ],
        };
        let mut files = vec![file];
        let (_took, add_filter_back, result) = super::vix_search(
            query_params("wave-b-skip-refined"),
            &mut files,
            Some(condition),
            Some(IndexOptimizeMode::SimpleCount),
        )
        .await
        .unwrap();

        assert!(!add_filter_back, "the refined aggregate is exact");
        assert!(
            files.is_empty(),
            "the file is answered by the fast path, nothing goes to the scan"
        );
        match result {
            MultiResult::Count(count) => assert_eq!(count, 1, "row 0 alone equals the value"),
            other => panic!("expected Count, got {other:?}"),
        }
    }

    /// VERIFIED: partial-range files AND their match bitmap with the
    /// `_timestamp` range, including when the matched term is dense-elided
    /// (all-ones bitmap) — the range must still narrow it.
    #[test]
    fn review_dense_term_intersects_timestamp_range_on_partial_files() {
        // svc constant across all rows -> the value term is dense-elided
        let reader = svc_file(&[Some("k"), Some("k"), Some("k"), Some("k")]);
        // ts values are 1000, 999, 998, 997; query range covers the middle
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("svc".into(), "k".into())],
        };
        match evaluate_vix_index(
            "review",
            &reader,
            &condition,
            None,
            (998, 1000),
            false,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => {
                assert!(!has_skipped);
                // [998, 1000) -> rows with ts 999 (row 1) and 998 (row 2)
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![1, 2]);
            }
            _ => panic!("expected a bitmap"),
        }
    }

    /// One-batch COLUMN-STORE-ONLY core file (#40, `index_enabled: false`):
    /// `svc` is a docs column, the term dictionary is empty BY DESIGN.
    fn index_off_file(svcs: &[Option<&str>]) -> VixReader {
        let rows = svcs.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("svc", DataType::Utf8, true),
        ]));
        let ts: Vec<i64> = (0..rows as i64).map(|i| 1000 - i).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts.clone())),
                Arc::new(StringArray::from(svcs.to_vec())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows)
            .map(|i| match svcs[i] {
                Some(svc) => format!(
                    r#"{{"_timestamp":{},"svc":{}}}"#,
                    ts[i],
                    serde_json::to_string(svc).unwrap()
                ),
                None => format!(r#"{{"_timestamp":{}}}"#, ts[i]),
            })
            .collect();
        let opts = VixWriterOptions {
            // the index-off producer materializes every field as docs column
            index_enabled: false,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
        {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        }
    }

    /// #40: an index-off file answers NOTHING but condition-free evals.
    /// Every real condition shape — the named-field kinds AND the shapes
    /// that bypass per-field capability (IS [NOT] NULL) — must route the
    /// WHOLE file to the scan branch (PartialFields => Skipped +
    /// add-filter-back), never NoMatch/empty: the empty dictionary proves
    /// nothing, and an absence verdict would silently drop every row.
    /// Condition-free aggregation stays exact: SimpleCount over
    /// condition-ALL serves the true row count.
    #[test]
    fn index_off_file_bails_conditions_and_serves_condition_free_counts() {
        let reader = index_off_file(&[Some("a"), Some("a"), Some("b"), None]);
        assert!(!reader.has_index(), "fixture must be column-store only");

        let eval = |conditions: Vec<Condition>, rule: Option<IndexOptimizeMode>| {
            evaluate_vix_index(
                "p40",
                &reader,
                &IndexCondition { conditions },
                rule,
                (0, 2000),
                true,
                None,
                None,
                None,
            )
        };

        // named-field Equal: whole-file bail, NEVER an empty match set
        assert!(
            matches!(
                eval(vec![Condition::Equal("svc".into(), "a".into())], None).unwrap(),
                RawVixResult::PartialFields
            ),
            "a named-field condition on an index-off file must bail the whole file"
        );

        // IS NOT NULL bypasses per-field capability entirely — the
        // whole-file guard is its only protection
        assert!(
            matches!(
                eval(vec![Condition::IsNotNull("svc".into())], None).unwrap(),
                RawVixResult::PartialFields
            ),
            "IsNotNull must take the whole-file bail too"
        );

        // ... and under an optimize mode the bail must fire before any
        // fast-path arm can consult the (void) dictionary
        assert!(
            matches!(
                eval(
                    vec![Condition::Equal("svc".into(), "a".into())],
                    Some(IndexOptimizeMode::SimpleCount)
                )
                .unwrap(),
                RawVixResult::PartialFields
            ),
            "conditioned SimpleCount bails the whole file"
        );

        // condition-free SimpleCount: exact — condition ALL evals stay valid
        match eval(vec![Condition::All()], Some(IndexOptimizeMode::SimpleCount)).unwrap() {
            RawVixResult::Count { count, has_skipped } => {
                assert_eq!(count, 4, "the unfiltered count is the row count");
                assert!(!has_skipped, "nothing was skipped: the result is exact");
            }
            _ => panic!("expected an exact count"),
        }
    }
}

// =====================================================================
// End-to-end differential for the UI-generated histogram shapes (extends
// the zone-map differential battery above): the IndexOptimizeMode is
// extracted from the REAL planned SQL through the full leader pipeline +
// RemoteScan split + flight proto roundtrip + follower rule (the
// follower-fidelity harness), the fast path runs the vix collectors over a
// real `.vix` file with those exact parameters, and the referee is REAL
// DataFusion executing the same SQL over the same rows — wrong bucket
// width/edges (auto-interval drift, origin misalignment) fail here.
// =====================================================================
#[cfg(test)]
mod ui_histogram_differential_tests {
    use std::sync::Arc;

    use arrow::{
        array::{Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray},
        compute::cast,
        datatypes::{DataType, Field, Schema},
    };
    use config::meta::inverted_index::IndexOptimizeMode;
    use datafusion::{datasource::MemTable, prelude::SessionContext};
    use hashbrown::HashSet as HbHashSet;
    use vortex_index::{VixReader, VixWriter, VixWriterOptions};

    use super::{RawVixResult, evaluate_vix_index};
    use crate::{
        datafusion::{
            optimizer::{
                logical_optimizer::rewrite_histogram::RewriteHistogram,
                physical_optimizer::index_optimizer::test_harness::follower_extracted_mode,
            },
            udf::histogram_udf,
        },
        index::{Condition, IndexCondition},
        sql::visitor::histogram_interval::{
            convert_histogram_interval_to_seconds, generate_histogram_interval,
            validate_and_adjust_histogram_interval,
        },
    };

    const BREAKDOWN_FIELD: &str = "kubernetes.namespace.name";

    /// Deterministic rows: timestamps scattered over `[start, end)` (LCG),
    /// non-null breakdown values ns-a/ns-b/ns-c for exact bucket-grid parity;
    /// `with_out_of_range` is set, extra rows land before `start` and at/after
    /// `end` (the partial-range file case).
    struct Rows {
        ts: Vec<i64>,
        ns: Vec<Option<String>>,
    }

    fn make_rows(time_range: (i64, i64), in_window: usize, with_out_of_range: bool) -> Rows {
        let (start, end) = time_range;
        let span = (end - start) as u64;
        let mut lcg = 0xD1FF_C0DE_5EED_0001u64;
        let mut next = |bound: u64| {
            lcg = lcg
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (lcg >> 16) % bound
        };
        let mut ts: Vec<i64> = (0..in_window).map(|_| start + next(span) as i64).collect();
        if with_out_of_range {
            for _ in 0..40 {
                ts.push(start - 1 - next(span / 4) as i64); // before the window
                ts.push(end + next(span / 4) as i64); // at/after the window
            }
        }
        let values = ["ns-a", "ns-b", "ns-c"];
        let ns: Vec<Option<String>> = (0..ts.len())
            .map(|i| Some(values[i % values.len()].to_string()))
            .collect();
        Rows { ts, ns }
    }

    fn rows_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new(BREAKDOWN_FIELD, DataType::Utf8, true),
        ]))
    }

    fn build_vix_file(rows: &Rows) -> VixReader {
        let schema = rows_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(rows.ts.clone())),
                Arc::new(StringArray::from(rows.ns.clone())),
            ],
        )
        .unwrap();
        let sources: Vec<String> = (0..rows.ts.len())
            .map(|i| match &rows.ns[i] {
                Some(v) => format!(
                    r#"{{"_timestamp":{},"kubernetes.namespace.name":{}}}"#,
                    rows.ts[i],
                    serde_json::to_string(v).unwrap()
                ),
                None => format!(r#"{{"_timestamp":{}}}"#, rows.ts[i]),
            })
            .collect();
        let opts = VixWriterOptions {
            row_group_size: 128,
            ..Default::default()
        };
        let mut writer = VixWriter::new(&schema, opts, false);
        writer
            .push_batch_with_source(
                &batch,
                &StringArray::from_iter_values(sources.iter().map(String::as_str)),
                None,
            )
            .unwrap();
        {
            let (data, index) = writer.finish().unwrap();
            VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                .unwrap()
        }
    }

    /// Executes `sql` (the exact generated shape) over the same rows with
    /// REAL DataFusion — RewriteHistogram configured like the leader — and
    /// returns `(bucket µs, Option<breakdown>, count)` rows.
    async fn datafusion_scan(
        rows: &Rows,
        sql: &str,
        time_range: (i64, i64),
        preset_interval_secs: i64,
        with_breakdown: bool,
    ) -> Vec<(i64, Option<String>, u64)> {
        let schema = rows_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(rows.ts.clone())),
                Arc::new(StringArray::from(rows.ns.clone())),
            ],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let provider = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();
        ctx.register_udf(histogram_udf::HISTOGRAM_UDF.clone());
        ctx.add_optimizer_rule(Arc::new(RewriteHistogram::new(
            time_range.0,
            time_range.1,
            preset_interval_secs,
            None,
        )));
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for batch in &batches {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("zo_sql_key must be Timestamp(Microsecond)");
            let breakdown = with_breakdown.then(|| {
                cast(batch.column(1), &DataType::Utf8)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            });
            let counts = cast(
                batch.column(if with_breakdown { 2 } else { 1 }),
                &DataType::Int64,
            )
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
            for i in 0..batch.num_rows() {
                let value = breakdown
                    .as_ref()
                    .and_then(|b| (!b.is_null(i)).then(|| b.value(i).to_string()));
                out.push((keys.value(i), value, counts.value(i) as u64));
            }
        }
        out
    }

    /// The streaming preset for a request: the full-range auto interval in
    /// seconds (the exact chain `process_search_stream_request` pre-computes).
    fn preset_secs(full_range: (i64, i64)) -> i64 {
        let secs =
            convert_histogram_interval_to_seconds(generate_histogram_interval(full_range)).unwrap();
        validate_and_adjust_histogram_interval(secs, full_range)
    }

    fn condition_all() -> IndexCondition {
        IndexCondition {
            conditions: vec![Condition::All()],
        }
    }

    /// One differential case: plan the SQL, extract the mode, run the vix
    /// fast path with the extracted parameters, run the DataFusion scan, and
    /// assert equal groups. `eval_range` is the (sub-)range the follower
    /// evaluates (the streaming partition), `file_in_range` mirrors the
    /// production per-file routing input.
    #[allow(clippy::too_many_arguments)]
    async fn assert_fast_path_matches_scan(
        rows: &Rows,
        reader: &VixReader,
        sql: &str,
        full_range: (i64, i64),
        eval_range: (i64, i64),
        file_in_range: bool,
        with_breakdown: bool,
        context: &str,
    ) {
        let preset = preset_secs(full_range);
        let cs_fields: HbHashSet<String> = HbHashSet::from([BREAKDOWN_FIELD.to_string()]);
        let mode = follower_extracted_mode(sql, rows_schema(), eval_range, preset, cs_fields)
            .await
            .unwrap_or_else(|| panic!("{context}: no mode extracted for {sql}"));

        // fast path with the EXTRACTED parameters
        let raw = evaluate_vix_index(
            "ui-diff",
            reader,
            &condition_all(),
            Some(mode.clone()),
            eval_range,
            file_in_range,
            None,
            None,
            None,
        )
        .unwrap();

        // scan referee over the same rows
        let scan = datafusion_scan(rows, sql, eval_range, preset, with_breakdown).await;

        match (&mode, raw) {
            (
                IndexOptimizeMode::SimpleHistogram(min_value, bucket_width, num_buckets, _),
                RawVixResult::Histogram {
                    histogram,
                    has_skipped,
                },
            ) => {
                assert!(!has_skipped, "{context}: condition-all never skips");
                assert_eq!(histogram.len(), *num_buckets, "{context}: bucket count");
                let mut fast: Vec<(i64, Option<String>, u64)> = histogram
                    .iter()
                    .enumerate()
                    .filter(|(_, count)| **count > 0)
                    .map(|(i, count)| (min_value + i as i64 * *bucket_width as i64, None, *count))
                    .collect();
                let mut scan = scan;
                fast.sort();
                scan.sort();
                assert_eq!(fast, scan, "{context}: fast path != DataFusion scan");
            }
            (
                IndexOptimizeMode::SimpleMultiHistogram(..),
                RawVixResult::MultiHistogram {
                    rows: groups,
                    has_skipped,
                },
            ) => {
                assert!(!has_skipped, "{context}: condition-all never skips");
                let mut fast: Vec<(i64, Option<String>, u64)> = groups
                    .into_iter()
                    .map(|(bucket, value, count)| (bucket, Some(value), count))
                    .collect();
                let mut scan = scan;
                fast.sort();
                scan.sort();
                assert_eq!(fast, scan, "{context}: fast path != DataFusion scan");
            }
            (mode, raw) => panic!(
                "{context}: unexpected mode/result combination: {mode:?} / {}",
                match raw {
                    RawVixResult::MissingColumn { field } => format!("MissingColumn({field})"),
                    _ => "other".to_string(),
                }
            ),
        }
    }

    #[tokio::test]
    async fn ui_histogram_shapes_fast_path_matches_datafusion_scan() {
        let start = 1_757_401_694_060_000i64;
        let minute = 60 * 1_000_000i64;
        // two windows exercising different auto-interval steps
        for (window, expected_tier) in [(10 * minute, "10 second"), (3 * 60 * minute, "1 minute")] {
            let full_range = (start, start + window);
            assert_eq!(generate_histogram_interval(full_range), expected_tier);

            // ---- case A: file fully inside the window, exact generated SQL
            let rows = make_rows(full_range, 600, false);
            let reader = build_vix_file(&rows);
            let plain_sql = crate::sql::histogram::convert_to_histogram_query(
                "SELECT * FROM \"t\"",
                &["t".to_string()],
                false,
                None,
                full_range,
                0,
            )
            .unwrap();
            assert_fast_path_matches_scan(
                &rows,
                &reader,
                &plain_sql,
                full_range,
                full_range,
                true,
                false,
                &format!("plain/in-range/{expected_tier}"),
            )
            .await;
            let breakdown_sql = crate::sql::histogram::convert_to_histogram_query(
                "SELECT * FROM \"t\"",
                &["t".to_string()],
                false,
                Some(BREAKDOWN_FIELD),
                full_range,
                0,
            )
            .unwrap();
            assert_fast_path_matches_scan(
                &rows,
                &reader,
                &breakdown_sql,
                full_range,
                full_range,
                true,
                true,
                &format!("breakdown/in-range/{expected_tier}"),
            )
            .await;

            // ---- case B: file extends beyond the window (partial-range
            // routing), original query carries the window as WHERE — the
            // shape convert_to_histogram_query preserves
            let rows = make_rows(full_range, 600, true);
            let reader = build_vix_file(&rows);
            let original = format!(
                "SELECT * FROM \"t\" WHERE _timestamp >= {} AND _timestamp < {}",
                full_range.0, full_range.1
            );
            for (breakdown, with_breakdown) in [(None, false), (Some(BREAKDOWN_FIELD), true)] {
                let sql = crate::sql::histogram::convert_to_histogram_query(
                    &original,
                    &["t".to_string()],
                    false,
                    breakdown,
                    full_range,
                    0,
                )
                .unwrap();
                assert_fast_path_matches_scan(
                    &rows,
                    &reader,
                    &sql,
                    full_range,
                    full_range,
                    false,
                    with_breakdown,
                    &format!("partial/{with_breakdown}/{expected_tier}"),
                )
                .await;
            }

            // ---- case C: streaming partition sub-ranges — the SAME
            // generated SQL (full-range explicit interval) evaluated over
            // narrower partition windows; bucket widths must stay the
            // full-range width and results must match the scan of the same
            // partition
            if window == 3 * 60 * minute {
                let rows = make_rows(full_range, 600, false);
                let reader = build_vix_file(&rows);
                let partitions = [
                    (start, start + 37 * minute),
                    (start + 37 * minute, start + 120 * minute),
                ];
                for partition in partitions {
                    let original = format!(
                        "SELECT * FROM \"t\" WHERE _timestamp >= {} AND _timestamp < {}",
                        partition.0, partition.1
                    );
                    for (breakdown, with_breakdown) in
                        [(None, false), (Some(BREAKDOWN_FIELD), true)]
                    {
                        let sql = crate::sql::histogram::convert_to_histogram_query(
                            &original,
                            &["t".to_string()],
                            false,
                            breakdown,
                            full_range, // interval resolved from the FULL range
                            0,
                        )
                        .unwrap();
                        // partitions plan with their own (narrower) range
                        let mode = follower_extracted_mode(
                            &sql,
                            rows_schema(),
                            partition,
                            preset_secs(full_range),
                            HbHashSet::from([BREAKDOWN_FIELD.to_string()]),
                        )
                        .await
                        .expect("partition mode");
                        let width = match &mode {
                            IndexOptimizeMode::SimpleHistogram(_, width, ..) => *width,
                            IndexOptimizeMode::SimpleMultiHistogram(_, _, width, ..) => *width,
                            other => panic!("unexpected mode {other:?}"),
                        };
                        assert_eq!(
                            width, 60_000_000,
                            "partition {partition:?} must keep the full-range bucket width"
                        );
                        assert_fast_path_matches_scan(
                            &rows,
                            &reader,
                            &sql,
                            full_range,
                            partition,
                            false,
                            with_breakdown,
                            &format!("partition/{partition:?}/{with_breakdown}"),
                        )
                        .await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod rc6_tests;

#[cfg(test)]
mod token_superset_tests;

#[cfg(test)]
mod warm_file_tests {
    use super::*;
    use crate::index::Condition;

    #[tokio::test(flavor = "multi_thread")]
    async fn warm_file_memory_store_classification_and_query_parity() {
        // Never initialize a remote default store, even when run outside cargo_slot.
        assert!(config::is_local_disk_storage());
        let org = "warmup-memory-fixture";
        let account = format!("{org}:default");
        infra::storage::add_account(org, Box::new(object_store::memory::InMemory::new())).await;
        let key = "files/warmup-memory-fixture/logs/test/2026/01/01/00/warm.vix";
        let (data, index) = ranged_parity_tests::build_parity_file();
        let data_size = data.len() as i64;
        let index_size = index.len() as i64;
        let reference = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
        let condition = IndexCondition {
            conditions: vec![Condition::Equal("svc".into(), "api".into())],
        };
        let expected = match evaluate_vix_index(
            "warm-reference",
            &reference,
            &condition,
            Some(IndexOptimizeMode::SimpleCount),
            (0, i64::MAX),
            true,
            None,
            None,
            None,
        )
        .unwrap()
        {
            RawVixResult::Count {
                count,
                has_skipped: false,
            } => count,
            other => panic!("expected exact count, got {other:?}"),
        };
        let sidecar = config::vix_sidecar_key(key, 0).unwrap();
        infra::storage::put(&account, key, data).await.unwrap();
        infra::storage::put(&account, &sidecar, index)
            .await
            .unwrap();
        struct RemoveReader(&'static str);
        impl Drop for RemoveReader {
            fn drop(&mut self) {
                reader_cache::GLOBAL_CACHE.remove(self.0);
            }
        }
        let _cleanup = RemoveReader(key);
        reader_cache::GLOBAL_CACHE.remove(key);

        // The classification is available before opening any object.
        for (path, size, index_size, generation) in [
            ("not-core.parquet", data_size, index_size, 0),
            (key, 0, index_size, 0),
            (key, data_size, 0, 0),
            (key, data_size, index_size, -1),
        ] {
            assert_eq!(
                warm_file_outcome(&account, path, size, index_size, generation)
                    .await
                    .unwrap(),
                WarmFileOutcome::InvalidInput
            );
            assert!(
                !warm_file(&account, path, size, index_size, generation)
                    .await
                    .unwrap()
            );
        }
        let foreground = source::FairShare::enter();
        assert_eq!(
            warm_file_outcome(&account, key, data_size, index_size, 0)
                .await
                .unwrap(),
            WarmFileOutcome::Busy
        );
        drop(foreground);
        assert_eq!(
            warm_file_outcome(&account, key, data_size, index_size, 0)
                .await
                .unwrap(),
            WarmFileOutcome::Warmed
        );
        // This file has a field page directory, so no lookup uses its
        // whole-file dictionary index: warming must leave the cached reader
        // holding what a cached reader of the same pair holds right after
        // its open, not that index.
        let warmed_bytes = reader_cache::GLOBAL_CACHE
            .peek(&reader_cache::ReaderCacheKey::new(
                key.to_string(),
                0,
                index_size,
            ))
            .expect("warming publishes the reader")
            .try_lock()
            .unwrap()
            .upgrade()
            .unwrap()
            .expect("the warmed reader is cached")
            .memory_size();
        let opened_key = "files/warmup-memory-fixture/logs/test/2026/01/01/00/opened.vix";
        let _cleanup_opened = RemoveReader(opened_key);
        let opened_bytes = {
            let handle = tokio::runtime::Handle::current();
            let input = VixReaderInput::Ranged {
                source: Arc::new(source::LadderRangeSource::new(
                    account.clone(),
                    key,
                    data_size as u64,
                    handle.clone(),
                )),
                index: Some(Arc::new(source::LadderRangeSource::new(
                    account.clone(),
                    &sidecar,
                    index_size as u64,
                    handle,
                ))),
                cache_key: Some(reader_cache::ReaderCacheKey::new(
                    opened_key.to_string(),
                    0,
                    index_size,
                )),
                cached: None,
                hour: layout_memory::hour_bucket(key),
            };
            let operation =
                source::ReadOperation::new(Arc::new(source::FetchStats::default()), None);
            let _owner = operation.owner_guard();
            let permit = source::acquire_evaluation(&operation).await.unwrap();
            run_evaluation("warm-open-size", &operation, permit, move || {
                Ok(input.open()?.memory_size())
            })
            .await
            .unwrap()
        };
        assert!(
            warmed_bytes <= opened_bytes,
            "warming retained {warmed_bytes} bytes, the open alone {opened_bytes}"
        );
        assert_eq!(
            warm_file_outcome(&account, key, data_size, index_size, 0)
                .await
                .unwrap(),
            WarmFileOutcome::AlreadyWarm
        );
        assert!(
            !warm_file(&account, key, data_size, index_size, 0)
                .await
                .unwrap()
        );
        let mut file = FileKey::from_file_name(key);
        file.account = account.clone();
        file.meta.compressed_size = data_size;
        file.meta.index_size = index_size;
        file.meta.min_ts = 0;
        file.meta.max_ts = i64::MAX - 1;
        file.meta.records = 3000;
        let operation = source::ReadOperation::new(Arc::new(source::FetchStats::default()), None);
        let _owner = operation.owner_guard();
        let (_, actual, skipped) = search_vix_index(
            "warm-parity",
            (0, i64::MAX),
            Some(condition),
            Some(IndexOptimizeMode::SimpleCount),
            &file,
            VixReadMode::Ranged,
            SidecarAccess::check_only(true),
            &operation,
            None,
        )
        .await
        .unwrap();
        assert!(!skipped);
        match actual {
            VixSearchResult::Count(count) => assert_eq!(count as u64, expected),
            other => panic!("expected warmed exact count, got {other:?}"),
        }
        let missing = "files/warmup-memory-fixture/logs/test/2026/01/01/00/missing.vix";
        assert!(
            warm_file_outcome(&account, missing, 100, 100, 0)
                .await
                .is_err()
        );
    }

    /// End-to-end integration test verifying that indexless (`index_size == 0`) v4 L0
    /// files natively evaluate multi-predicate `AND` / `IN` / `str_match` / `NumericCmp`
    /// queries across SimpleSelect, SimpleCount, SimpleHistogram, and general `None`
    /// (RowIdsSelection + NoMatch file pruning) without falling back to DataFusion.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_indexless_v4_native_multi_predicate_pushdown_and_pruning() {
        use arrow::{
            array::{Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use vortex_index::v4::{VixV4WriteOptions, VixV4Writer};

        let schema = Arc::new(Schema::new(vec![
            Field::new(config::TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("service", DataType::Utf8, false),
            Field::new("level", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
        ]));
        let make_v4_file = |schema: Arc<Schema>, key: String, base_ts: i64, has_billing_timeout: bool| async move {
            const N: usize = 4_096;
            let ts: Vec<i64> = (0..N).map(|i| base_ts - (i as i64) * 1_000).collect();
            let svc: Vec<&str> = (0..N)
                .map(|i| {
                    if has_billing_timeout && i % 64 == 0 {
                        "billing"
                    } else if i % 2 == 0 {
                        "gateway"
                    } else {
                        "auth"
                    }
                })
                .collect();
            let lvl: Vec<&str> = (0..N)
                .map(|i| if i % 32 == 0 { "ERROR" } else { "INFO" })
                .collect();
            let body: Vec<String> = (0..N)
                .map(|i| {
                    if has_billing_timeout && i % 128 == 0 {
                        format!("upstream Timeout while charging order {i}")
                    } else {
                        format!("ok handled request {i}")
                    }
                })
                .collect();
            let status: Vec<i64> = (0..N)
                .map(|i| if i % 128 == 0 { 503 } else { 200 })
                .collect();
            let src: Vec<String> = (0..N).map(|i| format!("{{\"i\":{i}}}")).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ts.clone())),
                    Arc::new(StringArray::from(svc)),
                    Arc::new(StringArray::from(lvl)),
                    Arc::new(StringArray::from(body)),
                    Arc::new(Int64Array::from(status)),
                ],
            )
            .unwrap();
            let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
            w.push_batch(batch, src, None).unwrap();
            let fin = w.finish().unwrap();
            let bytes = bytes::Bytes::from(fin.output.to_bytes().unwrap());
            let size = bytes.len() as i64;
            infra::storage::put("", &key, bytes).await.unwrap();
            FileKey::new(
                0,
                String::new(),
                key,
                config::meta::stream::FileMeta {
                    min_ts: *ts.last().unwrap(),
                    max_ts: *ts.first().unwrap(),
                    records: N as i64,
                    original_size: size * 4,
                    compressed_size: size,
                    index_size: 0,
                    ..Default::default()
                },
                false,
            )
        };

        let t_base = 1_710_000_000_000_000i64;
        let f_hit = make_v4_file(
            Arc::clone(&schema),
            "files/org/logs/v4-docs-expr/2026/01/01/00/hit.vix".to_string(),
            t_base,
            true,
        )
        .await;
        let f_miss = make_v4_file(
            Arc::clone(&schema),
            "files/org/logs/v4-docs-expr/2026/01/01/00/miss.vix".to_string(),
            t_base - 10_000_000,
            false,
        )
        .await;

        let cond = IndexCondition {
            conditions: vec![
                Condition::Equal("service".into(), "billing".into()),
                Condition::In("level".into(), vec!["ERROR".into(), "FATAL".into()], false),
                Condition::StrMatch("body".into(), "timeout".into(), false),
                Condition::NumericCmp(
                    "status".into(),
                    vec!["503".into()],
                    false,
                    crate::index::NumericKind::Int,
                ),
            ],
        };
        let mk_params = |id: &str| {
            Arc::new(crate::types::QueryParams {
                trace_id: id.to_string(),
                org_id: "org".to_string(),
                stream: datafusion::common::TableReference::from("t"),
                stream_type: StreamType::Logs,
                stream_name: "t".to_string(),
                time_range: (t_base - 20_000_000, t_base + 1_000),
                work_group: None,
                use_inverted_index: true,
                full_text_fields: None,
            })
        };

        // 1. SimpleCount: exact 32 matches (4096 / 128), zero fallback!
        let mut files = vec![f_hit.clone(), f_miss.clone()];
        let (_, add_filter_back, result) = vix_search(
            mk_params("v4-docs-count"),
            &mut files,
            Some(cond.clone()),
            Some(IndexOptimizeMode::SimpleCount),
        )
        .await
        .unwrap();
        assert!(!add_filter_back);
        assert!(files.is_empty(), "all files answered natively by SimpleCount");
        match result {
            MultiResult::Count(c) => assert_eq!(c, 32),
            other => panic!("expected Count(32), got {other:?}"),
        }

        // 2. SimpleSelect(limit=5, DESC): prunes f_miss and returns exact top 5 doc ids in f_hit!
        let mut files = vec![f_hit.clone(), f_miss.clone()];
        let (_, add_filter_back, _) = vix_search(
            mk_params("v4-docs-select"),
            &mut files,
            Some(cond.clone()),
            Some(IndexOptimizeMode::SimpleSelect(5, false)),
        )
        .await
        .unwrap();
        assert!(!add_filter_back);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].key, f_hit.key);
        assert!(files[0].selection_exact);
        assert_eq!(
            match files[0].selection.as_ref().unwrap() {
                FileSelection::Rows(bm) => bm.matched(),
                other => panic!("expected Rows selection, got {other:?}"),
            },
            5
        );

        // 3. General filtered query (`None` mode): prunes f_miss completely and narrows f_hit to 32 exact rows!
        let mut files = vec![f_hit.clone(), f_miss.clone()];
        let (_, add_filter_back, _) = vix_search(
            mk_params("v4-docs-general"),
            &mut files,
            Some(cond),
            None,
        )
        .await
        .unwrap();
        assert!(!add_filter_back);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].key, f_hit.key);
        assert!(files[0].selection_exact);
        assert_eq!(
            match files[0].selection.as_ref().unwrap() {
                FileSelection::Rows(bm) => bm.matched(),
                other => panic!("expected Rows selection, got {other:?}"),
            },
            32
        );
    }

    /// Reproducible `--release` benchmark comparing legacy DataFusion fallback scan vs
    /// our new native `VixV4DocsExpr` pushdown across 20 unindexed v4 L0 `.vix` files
    /// (800,000 rows, 60 columns + realistic 500B `_source` JSON = ~500 MiB raw).
    ///
    /// Run with:
    /// `OPENOBSERVE_BUILD_GIT_VERSION=v0.15.0 cargo test --release -p search --lib bench_unindexed_v4_l0_native_vs_datafusion -- --ignored --nocapture`
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_unindexed_v4_l0_native_vs_datafusion() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use arrow::{
            array::{Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use datafusion::{
            datasource::listing::{
                ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
            },
            physical_plan::collect,
            prelude::{SessionConfig, SessionContext},
        };
        use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
        use vortex_index::v4::{VixV4DocsExpr, VixV4StrPredicate, VixV4WriteOptions, VixV4Writer};

        use crate::datafusion::vix_format::VixCoreFormat;

        const NUM_FILES: usize = 20;
        const ROWS_PER_FILE: usize = 40_000; // 800,000 rows total
        const EXTRA_COLS: usize = 55;

        let mut fields = vec![
            Field::new(config::TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("service", DataType::Utf8, false),
            Field::new("level", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
        ];
        for c in 0..EXTRA_COLS {
            fields.push(Field::new(format!("attr_{c}"), DataType::Utf8, true));
        }
        let schema = Arc::new(Schema::new(fields));

        let t_now = 1_720_000_000_000_000i64;
        let store = Arc::new(InMemory::new());
        let mut file_bytes_list: Vec<(String, bytes::Bytes, FileKey)> =
            Vec::with_capacity(NUM_FILES);
        let mut total_compressed = 0usize;

        for f_idx in 0..NUM_FILES {
            let f_base = t_now - (f_idx as i64) * 45_000_000; // 45s per L0 -> 15m window
            let ts: Vec<i64> = (0..ROWS_PER_FILE)
                .map(|r| f_base - (r as i64) * 1_000)
                .collect();
            let svc: Vec<&str> = (0..ROWS_PER_FILE)
                .map(|r| {
                    if (f_idx == 1 || f_idx == 12) && r % 400 == 0 {
                        "payments"
                    } else if r % 16 == 0 {
                        "billing"
                    } else if r % 8 == 0 {
                        "auth"
                    } else {
                        "gateway"
                    }
                })
                .collect();
            let lvl: Vec<&str> = (0..ROWS_PER_FILE)
                .map(|r| {
                    if r % 64 == 0 {
                        "ERROR"
                    } else if r % 256 == 0 {
                        "FATAL"
                    } else {
                        "INFO"
                    }
                })
                .collect();
            let body: Vec<String> = (0..ROWS_PER_FILE)
                .map(|r| {
                    if (f_idx == 1 || f_idx == 12) && r % 400 == 0 {
                        format!("fatal transaction deadlock detected on shard-{} req={r}", f_idx)
                    } else if r % 256 == 0 {
                        format!("upstream connection Timeout after 3000ms req={r} pad={}", "a".repeat(60))
                    } else if r % 512 == 0 {
                        format!("auth backend connection Refused req={r} pad={}", "b".repeat(60))
                    } else {
                        format!("handled http request ok latency=12ms req={r} pad={}", "c".repeat(60))
                    }
                })
                .collect();
            let status: Vec<i64> = (0..ROWS_PER_FILE)
                .map(|r| {
                    if r % 512 == 0 {
                        503
                    } else if r % 64 == 0 {
                        500
                    } else {
                        200
                    }
                })
                .collect();
            let src: Vec<String> = (0..ROWS_PER_FILE)
                .map(|r| {
                    format!(
                        "{{\"ts\":{},\"service\":\"{}\",\"level\":\"{}\",\"status\":{},\"req\":{},\"payload\":\"{}\"}}",
                        ts[r],
                        svc[r],
                        lvl[r],
                        status[r],
                        r,
                        "p".repeat(380)
                    )
                })
                .collect();

            let mut cols: Vec<arrow::array::ArrayRef> = Vec::with_capacity(5 + EXTRA_COLS);
            cols.push(Arc::new(Int64Array::from(ts.clone())));
            cols.push(Arc::new(StringArray::from(svc)));
            cols.push(Arc::new(StringArray::from(lvl)));
            cols.push(Arc::new(StringArray::from(body)));
            cols.push(Arc::new(Int64Array::from(status)));
            for c in 0..EXTRA_COLS {
                cols.push(Arc::new(StringArray::from(vec![
                    Some(format!("v-{f_idx}-{c}"));
                    ROWS_PER_FILE
                ])));
            }
            let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
            let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
            w.push_batch(batch, src, None).unwrap();
            let fin = w.finish().unwrap();
            let bytes = bytes::Bytes::from(fin.output.to_bytes().unwrap());
            total_compressed += bytes.len();
            let path = format!("bench_l0/f{f_idx:02}.vix");
            store.put(&Path::from(path.as_str()), bytes.clone().into()).await.unwrap();
            let fk = FileKey::new(
                0,
                String::new(),
                path.clone(),
                config::meta::stream::FileMeta {
                    min_ts: *ts.last().unwrap(),
                    max_ts: *ts.first().unwrap(),
                    records: ROWS_PER_FILE as i64,
                    original_size: (bytes.len() * 6) as i64,
                    compressed_size: bytes.len() as i64,
                    index_size: 0,
                    ..Default::default()
                },
                false,
            );
            file_bytes_list.push((path, bytes, fk));
        }

        // Set up DataFusion ListingTable over the 20 unindexed v4 L0 `.vix` files
        let mut df_fields: Vec<Field> = schema.fields().iter().map(|f| (**f).clone()).collect();
        df_fields.push(Field::new(vortex_index::SOURCE_COL_NAME, DataType::Utf8, true));
        let df_schema = Arc::new(Schema::new(df_fields));
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        let dyn_store: Arc<dyn object_store::ObjectStore> = store.clone();
        ctx.runtime_env()
            .register_object_store(&url::Url::parse("memory://bench").unwrap(), dyn_store);
        let table_url = ListingTableUrl::parse("memory://bench/bench_l0/").unwrap();
        let listing_opts = ListingOptions::new(Arc::new(VixCoreFormat::default()))
            .with_file_extension(".vix");
        let table = ListingTable::try_new(
            ListingTableConfig::new(table_url)
                .with_listing_options(listing_opts)
                .with_schema(Arc::clone(&df_schema)),
        )
        .unwrap();
        ctx.register_table("logs", Arc::new(table)).unwrap();

        struct ByteCounterSource {
            data: bytes::Bytes,
            bytes_read: Arc<AtomicU64>,
        }
        impl vortex_index::VixRangeSource for ByteCounterSource {
            fn len(&self) -> u64 {
                self.data.len() as u64
            }
            fn fetch(
                &self,
                range: std::ops::Range<u64>,
            ) -> futures::future::BoxFuture<'static, anyhow::Result<bytes::Bytes>> {
                let s = range.start as usize;
                let e = range.end as usize;
                self.bytes_read
                    .fetch_add((e - s) as u64, Ordering::Relaxed);
                let slice = self.data.slice(s..e);
                Box::pin(async move { Ok(slice) })
            }
        }

        // Pre-open VixDocsV4 handles (realistic cached MetaV4 handles across queries)
        let counter = Arc::new(AtomicU64::new(0));
        let readers: Vec<vortex_index::v4::VixDocsV4> = file_bytes_list
            .iter()
            .map(|(_, b, _)| {
                vortex_index::v4::VixDocsV4::open_ranged(Arc::new(ByteCounterSource {
                    data: b.clone(),
                    bytes_read: Arc::clone(&counter),
                }))
                .unwrap()
            })
            .collect();

        println!(
            "\n[BENCH unindexed v4 L0: {} files, {} rows, 60 cols + 500B _source, total compressed={:.1} MiB]",
            NUM_FILES,
            NUM_FILES * ROWS_PER_FILE,
            total_compressed as f64 / (1024.0 * 1024.0)
        );

        // Q1: Selective Multi-Condition Top-100 Explore
        // Old: DataFusion full scan over all 20 unindexed L0 files
        let t0 = std::time::Instant::now();
        let df_plan = ctx
            .sql("SELECT _timestamp, service, level, body, _source FROM logs WHERE service = 'billing' AND level = 'ERROR' AND body LIKE '%Timeout%' ORDER BY _timestamp DESC LIMIT 100")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let df_batches = collect(df_plan, ctx.task_ctx()).await.unwrap();
        let q1_old_ms = t0.elapsed().as_millis();
        let q1_old_rows: usize = df_batches.iter().map(|b| b.num_rows()).sum();

        // New: Native VixV4DocsExpr Top-N across files newest-first with global pruner early stop!
        let q1_expr = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrEq { column: "service".into(), value: "billing".into() },
            VixV4DocsExpr::StrEq { column: "level".into(), value: "ERROR".into() },
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("body", "Timeout", false)),
        ]);
        let b_start = counter.load(Ordering::Relaxed);
        let t1 = std::time::Instant::now();
        let mut q1_candidates: Vec<(i64, usize, u32)> = Vec::new();
        let mut files_touched = 0usize;
        for (fi, rdr) in readers.iter().enumerate() {
            // Global SimpleSelect pruner: stop once we have 100 rows newer than file[fi].max_ts!
            if q1_candidates.len() >= 100 && q1_candidates[99].0 >= file_bytes_list[fi].2.meta.max_ts {
                break;
            }
            files_touched += 1;
            if let Some(hits) = rdr.eval_docs_expr_top_n(&q1_expr, None, 100, false).unwrap() {
                for (ts, doc_id) in hits {
                    q1_candidates.push((ts, fi, doc_id));
                }
                q1_candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0));
                q1_candidates.truncate(100);
            }
        }
        let q1_new_ms = t1.elapsed().as_millis();
        let q1_new_bytes = counter.load(Ordering::Relaxed) - b_start;
        assert_eq!(q1_candidates.len(), q1_old_rows);
        println!(
            "Q1 Top-100 (service='billing' AND level='ERROR' AND str_match 'Timeout'):\n  OLD DataFusion fallback: {} ms (rows={}, scanned all 20 files)\n  NEW VixV4DocsExpr TopN:  {} ms (rows={}, touched {}/20 files, read {:.2} MiB = {:.1}% of corpus)",
            q1_old_ms,
            q1_old_rows,
            q1_new_ms,
            q1_candidates.len(),
            files_touched,
            q1_new_bytes as f64 / (1024.0 * 1024.0),
            q1_new_bytes as f64 * 100.0 / total_compressed as f64
        );

        // Q2: Multi-Condition Count
        let t0 = std::time::Instant::now();
        let df_plan = ctx
            .sql("SELECT COUNT(*) FROM logs WHERE service = 'billing' AND level IN ('ERROR', 'FATAL') AND body LIKE '%Timeout%'")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let df_batches = collect(df_plan, ctx.task_ctx()).await.unwrap();
        let q2_old_ms = t0.elapsed().as_millis();
        let q2_old_cnt = df_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0) as u64;

        let q2_expr = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrEq { column: "service".into(), value: "billing".into() },
            VixV4DocsExpr::StrIn {
                column: "level".into(),
                values: vec!["ERROR".into(), "FATAL".into()],
                negated: false,
            },
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("body", "Timeout", false)),
        ]);
        let b_start = counter.load(Ordering::Relaxed);
        let t1 = std::time::Instant::now();
        let mut q2_new_cnt = 0u64;
        for rdr in &readers {
            q2_new_cnt += rdr.eval_docs_expr_count(&q2_expr, None).unwrap().unwrap();
        }
        let q2_new_ms = t1.elapsed().as_millis();
        let q2_new_bytes = counter.load(Ordering::Relaxed) - b_start;
        assert_eq!(q2_new_cnt, q2_old_cnt);
        println!(
            "Q2 COUNT(*) (service='billing' AND level IN ('ERROR','FATAL') AND str_match 'Timeout'):\n  OLD DataFusion fallback: {} ms (count={})\n  NEW VixV4DocsExpr Count: {} ms (count={}, read {:.2} MiB = {:.1}% of corpus)",
            q2_old_ms,
            q2_old_cnt,
            q2_new_ms,
            q2_new_cnt,
            q2_new_bytes as f64 / (1024.0 * 1024.0),
            q2_new_bytes as f64 * 100.0 / total_compressed as f64
        );

        // Q3: Rare Needle File Pruning + RowIdsSelection (needle in only 2 of 20 files!)
        let t0 = std::time::Instant::now();
        let df_plan = ctx
            .sql("SELECT COUNT(*) FROM logs WHERE service = 'payments' AND body LIKE '%deadlock%'")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let df_batches = collect(df_plan, ctx.task_ctx()).await.unwrap();
        let q3_old_ms = t0.elapsed().as_millis();
        let q3_old_cnt = df_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0) as u64;

        let q3_expr = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrEq { column: "service".into(), value: "payments".into() },
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("body", "deadlock", false)),
        ]);
        let b_start = counter.load(Ordering::Relaxed);
        let t1 = std::time::Instant::now();
        let mut q3_surviving_files = 0usize;
        let mut q3_total_ids = 0usize;
        for rdr in &readers {
            let ids = rdr.eval_docs_expr_row_ids(&q3_expr, None).unwrap().unwrap();
            if !ids.is_empty() {
                q3_surviving_files += 1;
                q3_total_ids += ids.len();
            }
        }
        let q3_new_ms = t1.elapsed().as_millis();
        let q3_new_bytes = counter.load(Ordering::Relaxed) - b_start;
        assert_eq!(q3_total_ids as u64, q3_old_cnt);
        assert_eq!(q3_surviving_files, 2);
        println!(
            "Q3 Rare Needle Pruning (service='payments' AND str_match 'deadlock', in 2/20 files):\n  OLD DataFusion fallback:  {} ms (rows={})\n  NEW VixV4DocsExpr RowIds: {} ms (rows={}, pruned 18/20 files, read {:.2} MiB = {:.2}% of corpus)",
            q3_old_ms,
            q3_old_cnt,
            q3_new_ms,
            q3_total_ids,
            q3_new_bytes as f64 / (1024.0 * 1024.0),
            q3_new_bytes as f64 * 100.0 / total_compressed as f64
        );
    }
}
