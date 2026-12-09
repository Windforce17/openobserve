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

//! Search-side bloom prune layer — transposed (block-major) read, then
//! per-file probes for the files no group `.bf` covers yet.
//!
//! Given a candidate `Vec<FileKey>` and the query's `IndexCondition`,
//! this module pulls the bloom-decidable predicates out of it
//! ([`collect_decidable`]) and then:
//!
//! 1. Splits files into "has bloom" (`bloom_ver != 0`) and "no bloom" (`bloom_ver == 0`). The
//!    latter are probed against the bloom blob inside their own sidecar ([`file_probe`]): the open
//!    hour, fresh merge outputs and late stragglers — everything the assembler has not stamped yet
//!    — prune file by file instead of falling through to the scan.
//! 2. Groups "has bloom" files by `(date, bloom_ver)` so all files sharing a `.bf` are tested with
//!    one footer fetch.
//! 3. For each group, fetches **one block row per `(predicate, value)`** — a single contiguous `M ×
//!    32`-byte range (M = files in the group) that holds every file's SBBF block for that value
//!    (see the transposed layout in `infra::bloom`). So the per-group remote cost is
//!    O(predicate×value) reads, not O(files): a single trace_id lookup is **one read per group**.
//! 4. For each file, slices its column out of the fetched row and runs the SBBF point check. A file
//!    is kept iff every predicate's bloom returns *maybe* for at least one of its values (OR within
//!    a predicate, AND across predicates).
//!
//! Any failure (fetch, parse, schema mismatch) **falls back to "keep
//! all"** for the affected group or file — bloom is performance, not correctness.

mod file_probe;

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use config::{
    VixBloomCompositeScope,
    meta::stream::{FileKey, StreamType},
};
use futures::stream::{self, StreamExt};
use infra::bloom::{
    BLOOM_BODY_CACHE, BLOOM_CAPABILITY_CACHE, BLOOM_FOOTER_CACHE, BloomBodyCache,
    BloomCapabilityCache, BloomReader,
    path::bloom_path,
    sbbf::{BLOCK_BYTES, check_block_with_mask, mask_from_hash},
};
use object_store::{GetOptions, GetRange};

use super::index::{Condition, IndexCondition};

/// One bloom-decidable predicate: a field plus the candidate values to test.
/// Passes if **any** candidate's bloom check returns "maybe" (OR within a
/// predicate; predicates are AND'd across).
struct Predicate {
    field: String,
    values: Vec<String>,
    /// Whether policy permits this field to use the composite section when
    /// a file has no per-field section. Additive fields still prefer their
    /// per-field bloom; fields outside the additive set are admitted only
    /// when this fallback is enabled. Composite guards keep missing or
    /// mixed-era coverage fail-open.
    composite_fallback: bool,
    /// Whether the pre-B3 rule would have admitted this field: an explicit
    /// stream `bloom_filter_fields` entry or composite coverage. A query with
    /// no such predicate reaches the pruner only through structural
    /// admission (DESIGN-COLD-MISS §4 B3), whose `.bf` stage is bounded by
    /// [`structural_bf_stage_allowed`].
    legacy_admitted: bool,
}

/// Bytes pulled from the tail of a `.bf` on footer-cache miss. A v2 footer
/// (DESIGN-COLD-MISS §4 B1) carries the hour chunk's file table, column
/// table, presence bitmaps and per-section member lists, zstd-compressed:
/// 128 KiB covers wide-schema production chunks (measured ~90 KiB compressed
/// for 8k-column `default_logs` chunks) in a single RTT. When the
/// footer still overflows the probe, [`footer_shortfall`] issues one exact
/// second read.
const BLOOM_SUFFIX_PROBE_BYTES: u64 = 128 * 1024;

/// Outcome of running one (date, bloom_ver) bucket. The `Ok` variant carries
/// one tuple per resolvable `(file_idx, pred_idx, value_idx)`; missing
/// entries imply "no info" for that target and are handled by the caller.
/// `absent` lists the `(file_idx, pred_idx)` pairs decided by PRESENCE (a
/// v2 footer proving the file has no column for the predicate's field) —
/// their tuples are all `false`, this set only tells the counters why.
enum GroupResult {
    NoInfo,
    Ok {
        outcomes: Vec<(usize, usize, usize, bool)>,
        absent: Vec<(usize, usize)>,
    },
    Err(String, FetchError),
}

/// Errors observable by the per-group fetch helper. Folded into a `log::warn`
/// + "keep all" in the prune loop — never surfaced to the query caller.
#[derive(Debug, thiserror::Error)]
enum FetchError {
    #[error("object store: {0}")]
    Store(#[from] object_store::Error),
    #[error("bloom parse: {0:?}")]
    Parse(infra::bloom::ReadError),
    #[error("row count mismatch: expected {expected} got {got}")]
    RowMismatch { expected: usize, got: usize },
}

/// Outer concurrency cap on `.bf` buckets processed in parallel.
///
/// Decoupled from `query_thread_num` (which stays CPU-proportional) so
/// multi-day queries touching 1,000+ `.bf` hour groups can overlap remote
/// object-store latency just like VIX evaluation (`ZO_BLOOM_FETCH_CONCURRENCY`).
fn bloom_prefetch_concurrency() -> usize {
    let cfg = config::get_config();
    if cfg.limit.bloom_fetch_concurrency > 0 {
        cfg.limit.bloom_fetch_concurrency
    } else {
        cfg.limit.query_thread_num.max(1)
    }
}

/// Prune `files` against the bloom-decidable parts of `index_condition`,
/// returning the surviving subset. Files with `bloom_ver == 0` are always
/// kept (no bloom info). If no condition is bloom-decidable, `files` is
/// returned unchanged without touching any `.bf`.
///
/// Admission is structural (DESIGN-COLD-MISS §4 B3): every `=` / positive
/// `IN` / same-field `OR` predicate is decidable, and each file answers from
/// its per-field section, its presence bits or — when `composite_scope` /
/// `auto_id_scope` / `auto_id_never` allow the field — the composite
/// section. Those three knobs govern only composite coverage. Queries that
/// only the structural rule admits run their `.bf` stage against a CHUNKED
/// `.bf` set only ([`structural_bf_stage_allowed`]); their per-file probes
/// always run.
///
/// `trace_id` is threaded through purely for logging.
#[allow(clippy::too_many_arguments)]
pub async fn prune(
    trace_id: &str,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    files: Vec<FileKey>,
    index_condition: &IndexCondition,
    bloom_indexed_fields: Vec<String>,
    composite_scope: &VixBloomCompositeScope,
    auto_id_scope: bool,
    auto_id_never: &HashSet<String>,
) -> Vec<FileKey> {
    let bloom_indexed_fields = bloom_indexed_fields.into_iter().collect::<HashSet<_>>();
    let predicates = collect_decidable(
        index_condition,
        &bloom_indexed_fields,
        composite_scope,
        auto_id_scope,
        auto_id_never,
    );
    if predicates.is_empty() {
        return files;
    }
    let predicates = predicates.as_slice();

    // 1. Split files by whether they have a bloom_ver assigned.
    let total_input = files.len();
    let mut without_bloom: Vec<FileKey> = Vec::new();
    let mut with_bloom: Vec<FileKey> = Vec::with_capacity(files.len());
    for f in files {
        if f.meta.bloom_ver <= 0 {
            without_bloom.push(f);
        } else {
            with_bloom.push(f);
        }
    }
    let concurrency = bloom_prefetch_concurrency();

    // 1b. No `.bf` yet: probe each file's own sidecar bloom (fail-open).
    let without_bloom_total = without_bloom.len();
    let kept_without_bloom = if without_bloom.is_empty() {
        without_bloom
    } else {
        let outcome =
            file_probe::probe_files(trace_id, without_bloom, predicates, concurrency).await;
        log::info!(
            "[trace_id {trace_id}] search->bloom: stream {org_id}/{stream_type}/{stream_name}, \
             per-file blooms: probed={without_bloom_total}, dropped={} (bloom={}, absent={}), \
             kept={} (hit={}, no_info={}, no_blob={}, no_sidecar={}, failed={}, timed_out={}), \
             took: {} ms",
            outcome.dropped + outcome.dropped_absent,
            outcome.dropped,
            outcome.dropped_absent,
            outcome.kept.len(),
            outcome.hit,
            outcome.no_info,
            outcome.no_blob,
            outcome.no_sidecar,
            outcome.failed,
            outcome.timed_out,
            outcome.took.as_millis()
        );
        outcome.kept
    };
    if with_bloom.is_empty() {
        log::info!(
            "[trace_id {trace_id}] search->bloom: stream {org_id}/{stream_type}/{stream_name}, \
             all {total_input} files have bloom_ver=0 — no `.bf` covers any of them (the \
             compactor has not stamped this hour yet, or the files carry no blooms); \
             per-file blooms kept {}",
            kept_without_bloom.len()
        );
        return kept_without_bloom;
    }
    log::info!(
        "[trace_id {trace_id}] search->bloom: stream {org_id}/{stream_type}/{stream_name}, \
         input={total_input} (with_bloom={}, without_bloom={}), \
         predicates=[{}]",
        with_bloom.len(),
        without_bloom_total,
        predicates
            .iter()
            .map(|p| format!("{}({})", p.field, p.values.len()))
            .collect::<Vec<_>>()
            .join(", ")
    );

    // 2. Group by (date, bloom_ver) — one .bf per group.
    type Group = (String, i64);
    let mut groups: HashMap<Group, Vec<usize>> = HashMap::new();
    let mut date_for: Vec<Option<String>> = vec![None; with_bloom.len()];
    for (i, f) in with_bloom.iter().enumerate() {
        let date = match config::utils::parquet::parse_file_key_columns(&f.key) {
            Ok((_, d, _)) => d,
            Err(_) => continue,
        };
        date_for[i] = Some(date.clone());
        groups.entry((date, f.meta.bloom_ver)).or_default().push(i);
    }
    // B3 bound: a query that only structural admission brought here (no
    // explicit bloom field, no composite coverage) pays the `.bf` stage only
    // where that stage is cheap — a chunked set. On the one-group-per-file
    // set the old assembler left behind, every footer is one GET for a
    // field that has no section there, so the files are kept unprobed.
    if !predicates.iter().any(|p| p.legacy_admitted)
        && !structural_bf_stage_allowed(
            groups.len(),
            with_bloom.len(),
            config::get_config().limit.bloom_structural_min_group_files,
        )
    {
        log::info!(
            "[trace_id {trace_id}] search->bloom: stream {org_id}/{stream_type}/{stream_name}, \
             structural-only predicates over a fragmented `.bf` set ({} groups for {} files): \
             skipping the `.bf` stage, keeping all",
            groups.len(),
            with_bloom.len()
        );
        let mut kept = kept_without_bloom;
        kept.extend(with_bloom);
        return kept;
    }

    // 3. Plan per-group work. With the transposed layout the fetch unit is one block-row per
    //    (predicate, value) — shared by every file in the group — so we just carry the group's file
    //    indices.
    struct GroupSpec {
        group: Group,
        account: String,
        path: String,
        file_idxs: Vec<usize>,
    }
    let specs: Vec<GroupSpec> = groups
        .into_iter()
        .map(|((date, ver), idxs)| {
            let path = bloom_path(org_id, stream_type, stream_name, &date, ver);
            let account = infra::storage::get_account(org_id, &path).unwrap_or_default();
            GroupSpec {
                group: (date, ver),
                account,
                path,
                file_idxs: idxs,
            }
        })
        .collect();

    // 4. Run each group: fetch footer → compute 32-byte ranges → batched range GETs → run
    //    check_block per target. Outer concurrency is config-driven.
    let total_groups = specs.len();
    let with_bloom_ref = &with_bloom;
    // Scale outer group concurrency inversely when a predicate fans out into
    // many values (e.g. `IN(50)`) so total concurrent S3 range GETs stay near
    // ~1,000-1,500 instead of 256 × 50 socket storms, while single-value lookups
    // run at full `bloom_prefetch_concurrency()`.
    let max_pred_values = predicates
        .iter()
        .map(|p| p.values.len())
        .max()
        .unwrap_or(1)
        .max(1);
    let group_concurrency = if max_pred_values <= 4 {
        concurrency
    } else {
        (concurrency.saturating_mul(4) / max_pred_values).clamp(32, concurrency)
    };
    let results: Vec<(Group, GroupResult)> = stream::iter(specs)
        .map(|spec| async move {
            let group = spec.group.clone();
            let res = run_group(
                trace_id,
                &spec.account,
                &spec.path,
                &spec.file_idxs,
                predicates,
                with_bloom_ref,
            )
            .await;
            (group, res)
        })
        .buffer_unordered(group_concurrency)
        .collect()
        .await;

    // 5. Fold per-group outcomes into a per-file "did every predicate match?" table. Default = keep
    //    (no info = conservative).
    let mut per_file_match: HashMap<usize, Vec<Vec<bool>>> = HashMap::new();
    // (file_idx, pred_idx) pairs a v2 footer decided by presence (B2)
    let mut absent_pairs: HashSet<(usize, usize)> = HashSet::new();
    let mut failed_groups: HashSet<Group> = HashSet::new();
    for (group, result) in &results {
        match result {
            GroupResult::NoInfo => {}
            GroupResult::Ok { outcomes, absent } => {
                for (file_idx, pred_idx, value_idx, hit) in outcomes {
                    let entry = per_file_match.entry(*file_idx).or_insert_with(|| {
                        predicates
                            .iter()
                            .map(|p| vec![false; p.values.len()])
                            .collect()
                    });
                    entry[*pred_idx][*value_idx] = *hit;
                }
                absent_pairs.extend(absent.iter().copied());
            }
            GroupResult::Err(path, e) => {
                failed_groups.insert(group.clone());
                log::warn!(
                    "[trace_id {trace_id}] search->bloom: group `{path}` failed: {e}; keeping its files"
                );
            }
        }
    }

    // Also fold "checked successfully but some predicate had no info" — those
    // files default to keep. We track this by recording which (file_idx, pred_idx)
    // pairs produced at least one checked block (i.e. `row_range` resolved a row
    // and the file had a column in it). If a pair has no checked block at all for
    // any of its values, we treat that predicate as "unknown" → keep file.
    let mut has_info: HashMap<usize, Vec<bool>> = HashMap::new();
    for (_, result) in &results {
        if let GroupResult::Ok { outcomes, .. } = result {
            for (file_idx, pred_idx, ..) in outcomes {
                let entry = has_info
                    .entry(*file_idx)
                    .or_insert_with(|| vec![false; predicates.len()]);
                entry[*pred_idx] = true;
            }
        }
    }

    let mut kept = kept_without_bloom;
    let mut kept_no_info = 0usize;
    let mut kept_predicate_hit = 0usize;
    let mut dropped_bloom = 0usize;
    let mut dropped_absent = 0usize;
    let mut kept_unparseable_key = 0usize;
    let mut kept_bucket_failed = 0usize;
    for (idx, f) in with_bloom.into_iter().enumerate() {
        if date_for[idx].is_none() {
            kept_unparseable_key += 1;
            kept.push(f);
            continue;
        }
        let matches = match per_file_match.get(&idx) {
            Some(m) => m,
            None => {
                // Distinguish a genuine group fetch/parse error from a group
                // that simply had no section or presence info for the queried
                // predicates (e.g. `GroupResult::NoInfo` or empty `Ok`).
                let is_failed = date_for[idx]
                    .as_ref()
                    .is_some_and(|d| failed_groups.contains(&(d.clone(), f.meta.bloom_ver)));
                if is_failed {
                    kept_bucket_failed += 1;
                } else {
                    kept_no_info += 1;
                }
                kept.push(f);
                continue;
            }
        };
        let info = has_info
            .get(&idx)
            .cloned()
            .unwrap_or_else(|| vec![false; predicates.len()]);

        // AND across predicates, OR within each predicate's values. A predicate
        // with no info (unknown field / unknown file_id) counts as "match".
        let any_pred_lacks_info = info.iter().any(|i| !*i);
        let all_match = predicates.iter().enumerate().all(|(pi, _)| {
            if !info[pi] {
                return true; // unknown → conservatively true
            }
            matches[pi].iter().any(|hit| *hit)
        });
        if all_match {
            if any_pred_lacks_info {
                kept_no_info += 1;
            } else {
                kept_predicate_hit += 1;
            }
            kept.push(f);
        } else if predicates
            .iter()
            .enumerate()
            .any(|(pi, _)| absent_pairs.contains(&(idx, pi)))
        {
            dropped_absent += 1;
        } else {
            dropped_bloom += 1;
        }
    }
    let summary_skipped = results
        .iter()
        .filter(|(_, result)| matches!(result, GroupResult::NoInfo))
        .count();
    log::info!(
        "[trace_id {trace_id}] search->bloom: stream {org_id}/{stream_type}/{stream_name}, \
         groups={total_groups}, summary_skipped={summary_skipped}, input={total_input}, kept={} \
         (predicate_hit={kept_predicate_hit}, no_info={kept_no_info}, \
         bucket_failed={kept_bucket_failed}, unparseable_key={kept_unparseable_key}, \
         no_bloom={}), dropped={} (bloom={dropped_bloom}, absent={dropped_absent})",
        kept.len(),
        kept.len() - kept_predicate_hit - kept_no_info - kept_bucket_failed - kept_unparseable_key,
        dropped_bloom + dropped_absent
    );
    kept
}

async fn run_group(
    trace_id: &str,
    account: &str,
    path: &str,
    file_idxs: &[usize],
    predicates: &[Predicate],
    with_bloom: &[FileKey],
) -> GroupResult {
    run_group_with_cache(
        trace_id,
        account,
        path,
        file_idxs,
        predicates,
        with_bloom,
        &BLOOM_CAPABILITY_CACHE,
        get_footer(account, path),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_group_with_cache(
    trace_id: &str,
    account: &str,
    path: &str,
    file_idxs: &[usize],
    predicates: &[Predicate],
    with_bloom: &[FileKey],
    cache: &BloomCapabilityCache,
    footer: impl std::future::Future<Output = Result<Arc<BloomReader>, FetchError>>,
) -> GroupResult {
    // Facts cover every footer member, not this query's file subset. The
    // composite policy is evaluated now, not when the fact was learned.
    if predicates.iter().all(|pred| {
        cache
            .get(account, path, &pred.field)
            .is_some_and(|facts| facts.cannot_prune(pred.composite_fallback))
    }) {
        return GroupResult::NoInfo;
    }
    // Step 1: footer (parsed cache → suffix GET + parse on miss). `.bf` is
    // immutable so the cache entry is valid for the file's lifetime.
    let reader = match footer.await {
        Ok(reader) => reader,
        Err(e) => return GroupResult::Err(path.to_string(), e),
    };
    for pred in predicates {
        if cache.get(account, path, &pred.field).is_none() {
            cache.put(
                account,
                path,
                &pred.field,
                reader.field_capability(&pred.field, vortex_index::bloom::COMPOSITE_BLOOM_FIELD),
            );
        }
    }
    run_group_with_reader(
        trace_id, account, path, file_idxs, predicates, with_bloom, &reader,
    )
    .await
}

async fn run_group_with_reader(
    trace_id: &str,
    account: &str,
    path: &str,
    file_idxs: &[usize],
    predicates: &[Predicate],
    with_bloom: &[FileKey],
    reader: &BloomReader,
) -> GroupResult {
    // Step 2: one block-ROW per (predicate, value) — shared across all files
    // in this group. This is the transposed-layout win: O(predicate×value)
    // reads per group instead of O(files).
    let composite_section = vortex_index::bloom::COMPOSITE_BLOOM_FIELD;
    let mut rows: Vec<RowPlan> = Vec::new();
    let mut guard_buf = Vec::new();
    // One guard-row set per predicate that needs COMPOSITE fallback.
    let mut push_guard_rows = |pi: usize, field: &str, rows: &mut Vec<RowPlan>| {
        for probe in 0..vortex_index::bloom::COMPOSITE_GUARD_PROBES {
            let Some(key) = vortex_index::bloom::composite_guard_key(field, probe, &mut guard_buf)
            else {
                break; // unreachable post collect_decidable filter
            };
            if let Some((range, hash)) = reader.row_range(composite_section, key) {
                rows.push(RowPlan {
                    pred_idx: pi,
                    value_idx: None,
                    range,
                    mask: mask_from_hash(hash),
                    composite_row: true,
                });
            }
        }
    };
    // B2 presence, footer-local (v2 `.bf` only): a file whose licensed
    // column set lacks the predicate's field matches no row of that file —
    // decided here, before any block-row read. The file keeps no per-field
    // or composite verdict for that predicate (it needs none).
    let mut absent: Vec<(usize, usize)> = Vec::new();
    let mut presence_outcomes: Vec<(usize, usize, usize, bool)> = Vec::new();
    if reader.is_v2() {
        for (pi, pred) in predicates.iter().enumerate() {
            for &fi in file_idxs {
                if reader.file_has_column(with_bloom[fi].id as u64, &pred.field) == Some(false) {
                    absent.push((fi, pi));
                    presence_outcomes.extend((0..pred.values.len()).map(|vi| (fi, pi, vi, false)));
                }
            }
        }
    }
    for (pi, pred) in predicates.iter().enumerate() {
        for (vi, value) in pred.values.iter().enumerate() {
            if let Some((range, hash)) = reader.row_range(&pred.field, value.as_bytes()) {
                rows.push(RowPlan {
                    pred_idx: pi,
                    value_idx: Some(vi),
                    range,
                    mask: mask_from_hash(hash),
                    composite_row: false,
                });
            }
            // section absent in this .bf → no row → those (file, pred)
            // pairs stay "no info" and are conservatively kept.
        }
        if pred.composite_fallback
            && !file_idxs.iter().all(|&fi| {
                reader
                    .column_index(&pred.field, with_bloom[fi].id as u64)
                    .is_some()
            })
        {
            // The per-field section does NOT cover every group file. Probe
            // the composite as the fallback for exactly those files: tagged
            // value keys plus guard rows keep missing field coverage
            // fail-open. Files covered by the per-field section keep that
            // verdict (see the outcome pass). This footer-local decision
            // adds no IO when the per-field section covers the whole group.
            for (vi, value) in pred.values.iter().enumerate() {
                let mut buf = Vec::new();
                if let Some(key) = vortex_index::bloom::composite_value_key(
                    &pred.field,
                    value.as_bytes(),
                    &mut buf,
                ) && let Some((range, hash)) = reader.row_range(composite_section, key)
                {
                    rows.push(RowPlan {
                        pred_idx: pi,
                        value_idx: Some(vi),
                        range,
                        mask: mask_from_hash(hash),
                        composite_row: true,
                    });
                }
            }
            push_guard_rows(pi, &pred.field, &mut rows);
        }
    }
    if rows.is_empty() {
        if absent.is_empty() {
            // Under structural admission (B3) this is routine, not a
            // misconfiguration: a field with no per-field section in this
            // chunk (below the AUTO distinct threshold, not a stream bloom
            // field, no composite coverage) is "no info" by design and the
            // group's files are kept. Debug, not warn - it would otherwise
            // fire once per group per query for every low-cardinality
            // equality predicate.
            log::debug!(
                "[trace_id {trace_id}] search->bloom: group `{path}`: no section for \
                 requested=[{}] (footer fields=[{}]); no info, keeping its files",
                predicates
                    .iter()
                    .map(|p| p.field.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                reader.fields().collect::<Vec<_>>().join(", "),
            );
        }
        return GroupResult::Ok {
            outcomes: presence_outcomes,
            absent,
        };
    }

    // Step 3: resolve the rows through the in-memory `.bf` body cache,
    // coalescing multi-value lookups in small/dense sections into one
    // contiguous section read and passing the known `.bf` file size to
    // `BlockCache` to avoid the cold 2-RTT serial size probe.
    let known_size = (reader.file_size() > 0).then_some(reader.file_size());
    let effective_bs = bloom_effective_block_size();
    // Cap `BlockCache` gap-bridging for `.bf` sparse row reads to 2 cache
    // blocks (32 KiB on 16 KiB blocks) so 50 random rows inside a 26 MiB
    // `o2:any` composite section do not bridge 500 KiB holes into a 26 MiB
    // whole-section download (20+ GB burst / FillQueue saturation).
    let max_coalesce_gap = Some(effective_bs.saturating_mul(2));
    let fetched = match resolve_rows_with_cache(
        account,
        path,
        reader,
        predicates,
        &rows,
        &BLOOM_BODY_CACHE,
        effective_bs,
        |ranges| async move {
            infra::cache::storage::get_ranges_sized(
                account,
                &path.into(),
                &ranges,
                known_size,
                max_coalesce_gap,
            )
            .await
        },
    )
    .await
    {
        Ok(v) => v,
        Err(e) => return GroupResult::Err(path.to_string(), e),
    };

    // Step 4: for each file, slice its column out of each fetched row and run
    // the 8-bit check. A file whose column is absent from a row's section
    // stays "no info" for that predicate.
    //
    // Guard pass first: a (file, predicate) pair whose guard probes don't ALL
    // hit is NOT covered — its composite value outcomes are suppressed
    // entirely, so the caller's fold sees "no info" (keep) instead of a false
    // "definitely not". Guards gate COMPOSITE rows only: a per-field verdict
    // never depends on composite coverage (M15 — a legacy file with a
    // per-field section but no composite must keep pruning per-field).
    let check = |r: &RowPlan, row_bytes: &bytes::Bytes, file_idx: usize| -> Option<bool> {
        let file_id = with_bloom[file_idx].id as u64;
        let section = if r.composite_row {
            composite_section
        } else {
            &predicates[r.pred_idx].field
        };
        // file not a column for this section → no info
        let col = reader.column_index(section, file_id)?;
        let off = col * BLOCK_BYTES;
        // footer/body disagreement shouldn't happen; treat as no info
        if off + BLOCK_BYTES > row_bytes.len() {
            return None;
        }
        let block: &[u8; BLOCK_BYTES] = row_bytes[off..off + BLOCK_BYTES].try_into().unwrap();
        Some(check_block_with_mask(block, &r.mask))
    };
    let mut guard_miss: HashSet<(usize, usize)> = HashSet::new();
    for (r, row_bytes) in rows.iter().zip(fetched.iter()) {
        if r.value_idx.is_some() {
            continue;
        }
        for &file_idx in file_idxs {
            if check(r, row_bytes, file_idx) == Some(false) {
                guard_miss.insert((file_idx, r.pred_idx));
            }
        }
    }
    // presence-decided pairs take no block verdict: `false` for every value
    // is already final (a later `true` from a block row could only be a
    // stale section of a file the footer proves lacks the column)
    let absent_pairs: HashSet<(usize, usize)> = absent.iter().copied().collect();
    let mut outcomes = presence_outcomes;
    for (r, row_bytes) in rows.iter().zip(fetched.iter()) {
        let Some(value_idx) = r.value_idx else {
            continue;
        };
        for &file_idx in file_idxs {
            if absent_pairs.contains(&(file_idx, r.pred_idx)) {
                continue;
            }
            if r.composite_row {
                // composite verdicts require proven coverage (all guards hit)
                if guard_miss.contains(&(file_idx, r.pred_idx)) {
                    continue;
                }
                // Fallback rows govern ONLY files the predicate's own
                // per-field section does not cover; per-field-covered files
                // keep their exact per-field verdict.
                if reader
                    .column_index(
                        &predicates[r.pred_idx].field,
                        with_bloom[file_idx].id as u64,
                    )
                    .is_some()
                {
                    continue;
                }
            }
            if let Some(hit) = check(r, row_bytes, file_idx) {
                outcomes.push((file_idx, r.pred_idx, value_idx, hit));
            }
        }
    }

    GroupResult::Ok { outcomes, absent }
}

/// One block-row lookup inside a `.bf` group.
struct RowPlan {
    pred_idx: usize,
    /// `Some(vi)` = value probe; `None` = a #48 guard probe (does this
    /// file's composite cover `pred_idx`'s field at all?).
    value_idx: Option<usize>,
    range: std::ops::Range<u64>,
    /// SBBF bit-mask for this value, computed once and reused for every
    /// file's block in the row (the mask depends only on the hash, which
    /// is identical across all files in the group).
    mask: [u32; 8],
    /// Whether this fallback row probes the COMPOSITE section.
    composite_row: bool,
}

enum PlannedFetch {
    WholeSection {
        sec_range: std::ops::Range<u64>,
        row_indices: Vec<usize>,
    },
    SingleRow {
        range: std::ops::Range<u64>,
        row_indices: Vec<usize>,
    },
}

/// Upper bound on a `.bf` field section eligible for adaptive whole-section
/// coalescing. Larger sections still use per-row ranged reads.
const BLOOM_WHOLE_SECTION_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Small-section threshold: when a query probes at least 4 distinct rows in a
/// section of at most this size, a single contiguous read beats 4+ S3 range
/// GETs even if aligned block math is slightly below 50%.
const BLOOM_WHOLE_SECTION_SMALL_MAX_BYTES: u64 = 256 * 1024;

/// Effective cache-block granularity used to estimate whether coalescing into
/// one contiguous whole-section read saves I/O over fetching disjoint rows.
fn bloom_effective_block_size() -> u64 {
    let cfg = config::get_config();
    if cfg.disk_cache.block_enabled && cfg.disk_cache.block_size > 0 {
        cfg.disk_cache.block_size as u64
    } else {
        16 * 1024
    }
}

/// Resolve `rows` in order via `body_cache`, adaptively coalescing dense or
/// multi-row misses within a `.bf` field section into a single contiguous
/// section read to eliminate `BlockCache` 16/64 KiB write amplification.
#[allow(clippy::too_many_arguments)]
async fn resolve_rows_with_cache<F, Fut>(
    account: &str,
    path: &str,
    reader: &BloomReader,
    predicates: &[Predicate],
    rows: &[RowPlan],
    body_cache: &BloomBodyCache,
    block_size: u64,
    fetch_ranges: F,
) -> Result<Vec<bytes::Bytes>, FetchError>
where
    F: FnOnce(Vec<std::ops::Range<u64>>) -> Fut,
    Fut: std::future::Future<Output = object_store::Result<Vec<bytes::Bytes>>>,
{
    let composite_section = vortex_index::bloom::COMPOSITE_BLOOM_FIELD;
    let bs = block_size.max(1);
    let mut resolved: Vec<Option<bytes::Bytes>> = vec![None; rows.len()];

    // Group row indices by section name while keeping deterministic order.
    let mut by_section: HashMap<&str, Vec<usize>> = HashMap::new();
    let mut section_order: Vec<&str> = Vec::new();
    for (ri, r) in rows.iter().enumerate() {
        let sec = if r.composite_row {
            composite_section
        } else {
            predicates[r.pred_idx].field.as_str()
        };
        if !by_section.contains_key(sec) {
            section_order.push(sec);
        }
        by_section.entry(sec).or_default().push(ri);
    }

    let mut planned: Vec<PlannedFetch> = Vec::new();
    let mut fetch_vec: Vec<std::ops::Range<u64>> = Vec::new();

    for sec in section_order {
        let row_indices = &by_section[sec];
        let sec_range = reader.section_range(sec);

        // 1. Deduplicate ranges within this section first so colliding hashes
        //    look up and fetch once, then do ONE batched lock acquisition on
        //    `body_cache` for the whole section plus all unique rows.
        let mut by_range: HashMap<(u64, u64), Vec<usize>> = HashMap::new();
        let mut all_unique_ranges: Vec<std::ops::Range<u64>> = Vec::new();
        for &ri in row_indices {
            let r = &rows[ri].range;
            let key = (r.start, r.end);
            if !by_range.contains_key(&key) {
                all_unique_ranges.push(r.clone());
            }
            by_range.entry(key).or_default().push(ri);
        }

        let (sec_hit, row_hits) = body_cache.get_section_or_rows(
            account,
            path,
            sec_range.clone(),
            &all_unique_ranges,
        );

        // 2. Whole-section cache hit serves every row in-bounds at zero I/O.
        if let (Some(sr), Some(sec_bytes)) = (&sec_range, sec_hit) {
            let mut all_ok = true;
            for &ri in row_indices {
                let r = &rows[ri].range;
                if r.start >= sr.start && r.end <= sr.end {
                    let s = (r.start - sr.start) as usize;
                    let e = (r.end - sr.start) as usize;
                    resolved[ri] = Some(sec_bytes.slice(s..e));
                } else {
                    all_ok = false;
                }
            }
            if all_ok {
                continue;
            }
        }

        // 3. Apply per-row cache hits and collect the remaining missed ranges.
        let mut missed: Vec<usize> = Vec::new();
        let mut unique_ranges: Vec<std::ops::Range<u64>> = Vec::new();
        for (r, hit) in all_unique_ranges.into_iter().zip(row_hits) {
            let Some(ris) = by_range.get(&(r.start, r.end)) else {
                continue;
            };
            let remaining: Vec<usize> = ris
                .iter()
                .copied()
                .filter(|&ri| resolved[ri].is_none())
                .collect();
            if remaining.is_empty() {
                continue;
            }
            if let Some(row_bytes) = hit {
                for ri in remaining {
                    resolved[ri] = Some(row_bytes.clone());
                }
            } else {
                missed.extend(remaining);
                unique_ranges.push(r);
            }
        }
        if missed.is_empty() {
            continue;
        }

        // 4. Adaptive whole-section coalescing: when the aligned cache-block
        //    footprint of disjoint row reads approaches the whole section size
        //    (or 4+ rows hit a <= 256 KiB section), read the section in 1 GET.
        //    For a single-value miss, only promote to whole-section when one
        //    aligned block already covers the entire section and the body cache
        //    can retain it (zero extra remote bytes, warms future values).
        let coalesce_whole = sec_range.as_ref().is_some_and(|sr| {
            let sec_len = sr.end.saturating_sub(sr.start);
            if sec_len == 0 || sec_len > BLOOM_WHOLE_SECTION_MAX_BYTES {
                return false;
            }
            if !missed
                .iter()
                .all(|&ri| rows[ri].range.start >= sr.start && rows[ri].range.end <= sr.end)
            {
                return false;
            }
            let mut unique_blocks: HashSet<u64> = HashSet::new();
            for r in &unique_ranges {
                if r.start < r.end {
                    let b0 = r.start / bs;
                    let b1 = r.end.div_ceil(bs);
                    for b in b0..b1 {
                        unique_blocks.insert(b);
                    }
                }
            }
            let est_block_bytes = (unique_blocks.len() as u64).saturating_mul(bs);
            if unique_ranges.len() == 1 {
                body_cache.enabled()
                    && sec_len <= body_cache.max_entry_bytes() as u64
                    && est_block_bytes >= sec_len
            } else {
                est_block_bytes.saturating_mul(2) >= sec_len
                    || (unique_ranges.len() >= 4 && sec_len <= BLOOM_WHOLE_SECTION_SMALL_MAX_BYTES)
            }
        });

        if coalesce_whole {
            let sr = sec_range.unwrap();
            fetch_vec.push(sr.clone());
            planned.push(PlannedFetch::WholeSection {
                sec_range: sr,
                row_indices: missed,
            });
        } else {
            unique_ranges.sort_by_key(|r| (r.start, r.end));
            for r in unique_ranges {
                let ris = by_range.remove(&(r.start, r.end)).unwrap_or_default();
                fetch_vec.push(r.clone());
                planned.push(PlannedFetch::SingleRow {
                    range: r,
                    row_indices: ris,
                });
            }
        }
    }

    if !planned.is_empty() {
        let fetched = fetch_ranges(fetch_vec).await.map_err(FetchError::Store)?;
        if fetched.len() != planned.len() {
            return Err(FetchError::RowMismatch {
                expected: planned.len(),
                got: fetched.len(),
            });
        }
        for (item, bytes) in planned.into_iter().zip(fetched) {
            match item {
                PlannedFetch::WholeSection {
                    sec_range,
                    row_indices,
                } => {
                    let expected = (sec_range.end - sec_range.start) as usize;
                    if bytes.len() != expected {
                        return Err(FetchError::RowMismatch {
                            expected,
                            got: bytes.len(),
                        });
                    }
                    body_cache.put(account, path, sec_range.start, sec_range.end, bytes.clone());
                    for ri in row_indices {
                        let r = &rows[ri].range;
                        let s = (r.start - sec_range.start) as usize;
                        let e = (r.end - sec_range.start) as usize;
                        resolved[ri] = Some(bytes.slice(s..e));
                    }
                }
                PlannedFetch::SingleRow { range, row_indices } => {
                    let expected = (range.end - range.start) as usize;
                    if bytes.len() != expected {
                        return Err(FetchError::RowMismatch {
                            expected,
                            got: bytes.len(),
                        });
                    }
                    body_cache.put(account, path, range.start, range.end, bytes.clone());
                    for ri in row_indices {
                        resolved[ri] = Some(bytes.clone());
                    }
                }
            }
        }
    }

    let mut out = Vec::with_capacity(rows.len());
    for (ri, slot) in resolved.into_iter().enumerate() {
        let Some(b) = slot else {
            return Err(FetchError::RowMismatch {
                expected: rows.len(),
                got: ri,
            });
        };
        out.push(b);
    }
    Ok(out)
}

/// Footer retrieval: parsed-footer cache → suffix-range GET + parse on miss.
///
/// Two-step read: the first probe pulls a fixed tail
/// (`BLOOM_SUFFIX_PROBE_BYTES`), which covers the whole footer for the common
/// case (few fields / a few hundred files). When the footer is bigger than
/// the probe — many bloom fields, or a large chunk — we re-read exactly
/// `footer_len + 8` from the tail so a big `.bf` still prunes instead of
/// silently falling back to keep-all. The parsed reader is cached by path
/// (a `.bf` is immutable), so a hit skips the GET AND the v2 footer decode.
async fn get_footer(account: &str, path: &str) -> Result<Arc<BloomReader>, FetchError> {
    if let Some(reader) = BLOOM_FOOTER_CACHE.get(path) {
        return Ok(reader);
    }

    let (total, suffix) = fetch_suffix(account, path, BLOOM_SUFFIX_PROBE_BYTES).await?;
    let suffix = match footer_shortfall(&suffix, total) {
        Some(needed) => fetch_suffix(account, path, needed).await?.1,
        None => suffix,
    };
    let reader = Arc::new(BloomReader::parse_suffix(&suffix, total).map_err(FetchError::Parse)?);
    BLOOM_FOOTER_CACHE.put(path.to_string(), Arc::clone(&reader));
    Ok(reader)
}

/// One `Suffix(n)` GET. Returns (total_file_size, suffix_bytes).
async fn fetch_suffix(
    account: &str,
    path: &str,
    n: u64,
) -> Result<(u64, bytes::Bytes), FetchError> {
    let opts = GetOptions {
        range: Some(GetRange::Suffix(n)),
        ..Default::default()
    };
    let res = infra::cache::storage::get_opts(account, &path.into(), opts).await?;
    let total = res.meta.size;
    let suffix = res.bytes().await?;
    Ok((total, suffix))
}

/// If the footer doesn't fully fit in `suffix`, return how many trailing
/// bytes to re-read (`footer_len + footer_len_field + magic`). The last 8
/// bytes of any `.bf` are `footer_len(4) + MAGIC(4)`, and the probe always
/// includes them, so we can read `footer_len` here. Returns `None` when the
/// footer already fits, the suffix is too short to hold the trailer, or
/// `footer_len` is implausible (corrupt) — let `parse_suffix` reject those.
fn footer_shortfall(suffix: &[u8], total: u64) -> Option<u64> {
    let n = suffix.len();
    if n < 8 {
        return None;
    }
    let footer_len = u32::from_le_bytes(suffix[n - 8..n - 4].try_into().ok()?) as u64;
    let needed = footer_len + 8;
    if needed <= n as u64 || needed > total {
        return None;
    }
    Some(needed)
}

/// Returns the borrowed field when `condition` has exactly a Bloom-supported
/// shape. Recursive ORs are supported only when every leaf is a positive
/// equality/non-empty IN on the same field.
fn decidable_field(condition: &Condition) -> Option<&str> {
    match condition {
        Condition::NormalizedOr(inner) => decidable_field(inner),
        Condition::Equal(field, _) => Some(field),
        Condition::In(field, values, false) if !values.is_empty() => Some(field),
        Condition::Or(items) => {
            let mut iter = items.iter();
            let first = decidable_field(iter.next()?)?;
            iter.all(|item| decidable_field(item) == Some(first))
                .then_some(first)
        }
        _ => None,
    }
}

/// Returns whether this condition contains any predicate that the Bloom
/// pruner can actually evaluate — an equality, a positive `IN`, or a
/// same-field `OR` of those, on ANY field (DESIGN-COLD-MISS §4 B3): with
/// AUTO additive per-field sections and v2 presence bits every file decides
/// for itself whether it has information on a field, so admission carries
/// no name heuristic and no scope gate. This preflight borrows the
/// condition throughout: large IN/OR payloads are neither cloned nor sorted
/// before the caller transfers ownership of its file list.
pub fn is_applicable(cond: &IndexCondition) -> bool {
    cond.conditions
        .iter()
        .any(|condition| decidable_field(condition).is_some())
}

/// A `.bf` set of at most this many groups is probed by structural-only
/// queries whatever its shape: the stage is then at most this many footer
/// GETs, cheaper than being clever about it.
const STRUCTURAL_SMALL_SET_GROUPS: usize = 64;

/// Whether a query admitted ONLY structurally may run its `.bf` stage: the
/// set is small ([`STRUCTURAL_SMALL_SET_GROUPS`]) or the stamped files
/// average at least `min_group_files` per `.bf` group (0 = always). The
/// threshold separates the two assemblers, not big from small streams: the
/// pre-B4 assembler left ~1 file per group (prod `default` 2026-10-13:
/// 9,034–10,239 files in 8,563–9,674 groups), the B4 assembler builds a
/// whole hour per group, so any stream with ≥ 2 files an hour averages ≥ 2
/// once its window is rebuilt — hence the default of 2 (dev `default`
/// 2026-10-15: 4 files/hour, 221 groups for 335 files while still
/// fragmented). On a fragmented set each group is one footer GET that
/// cannot answer a field without a section. Legacy-admitted predicates
/// never consult this: they paid that stage before B3 and keep doing so.
fn structural_bf_stage_allowed(
    groups: usize,
    stamped_files: usize,
    min_group_files: usize,
) -> bool {
    min_group_files == 0
        || groups <= STRUCTURAL_SMALL_SET_GROUPS
        || stamped_files / groups >= min_group_files
}

/// Pull the bloom-decidable predicates out of a top-level `IndexCondition`.
///
/// Each top-level (AND'd) condition is run through [`try_predicate`]; those
/// that fold cleanly become bloom checks, the rest are silently skipped (the
/// affected files pass the bloom step untouched).
///
/// Every decidable predicate is admitted whatever its field (B3). A file
/// answers it from its per-field section (explicit `bloom_filter_fields` or
/// an AUTO additive one), from its presence bits, or — when the composite
/// policy covers the field — from the composite section; a file with none
/// of these is "no info" and kept. `composite_scope` / `auto_id_scope` /
/// `auto_id_never` therefore decide ONLY composite coverage
/// ([`Predicate::composite_fallback`]), exactly as before; together with
/// `bloom_indexed_fields` they also mark which predicates the pre-B3 rule
/// admitted ([`Predicate::legacy_admitted`]).
fn collect_decidable(
    cond: &IndexCondition,
    bloom_indexed_fields: &HashSet<String>,
    composite_scope: &VixBloomCompositeScope,
    auto_id_scope: bool,
    auto_id_never: &HashSet<String>,
) -> Vec<Predicate> {
    cond.conditions
        .iter()
        .filter_map(|condition| {
            decidable_field(condition)?;
            let mut predicate = try_predicate(condition)?;
            predicate.composite_fallback = composite_fallback_allowed(
                &predicate.field,
                composite_scope,
                auto_id_scope,
                auto_id_never,
            );
            predicate.legacy_admitted =
                predicate.composite_fallback || bloom_indexed_fields.contains(&predicate.field);
            Some(predicate)
        })
        .collect()
}

/// Whether policy and key encoding permit this field to use the composite
/// section. Broad scope intentionally remains any-field. Selective scope
/// admits explicit names and, only when enabled by the query snapshot, ID-like
/// names not blocked by the AUTO NEVER list.
fn composite_fallback_allowed(
    field: &str,
    composite_scope: &VixBloomCompositeScope,
    auto_id_scope: bool,
    auto_id_never: &HashSet<String>,
) -> bool {
    field.len() <= u16::MAX as usize
        && match composite_scope {
            VixBloomCompositeScope::All => true,
            VixBloomCompositeScope::Only(fields) => {
                fields.contains(field)
                    || (auto_id_scope
                        && !auto_id_never.contains(field)
                        && vortex_index::is_id_like_field_name(field))
            }
        }
}

/// Try to convert a single `Condition` into one bloom-decidable `Predicate`.
///
/// A bloom can prove a value is definitely *absent* from a file, never that
/// it's present — so we only fold **positive equality / IN** shapes:
///
/// - `Equal(f, v)` → `Predicate { f, [v] }`.
/// - `In(f, vs, false)` with non-empty `vs` → `Predicate { f, vs }`.
/// - `Or(l, r)` whose every leaf folds to the **same** field → one `Predicate` whose `values` is
///   the deduped union of leaves' values (semantically `f IN (...)`). Handles arbitrarily nested
///   `Or`s by recursion.
///
/// Returns `None` on anything else — `NotEqual` / `Not` / `Regex` / `StrMatch`
/// / `MatchAll` / `FuzzyMatchAll`, nested `And`, negated or empty `In`, or an
/// `Or` whose leaves don't all fold or don't share a field.
fn try_predicate(cond: &Condition) -> Option<Predicate> {
    match cond {
        Condition::NormalizedOr(inner) => try_predicate(inner),
        Condition::Equal(field, value) => Some(Predicate {
            field: field.clone(),
            values: vec![value.clone()],
            composite_fallback: false,
            legacy_admitted: false,
        }),
        Condition::In(field, values, false) if !values.is_empty() => Some(Predicate {
            field: field.clone(),
            values: values.clone(),
            composite_fallback: false,
            legacy_admitted: false,
        }),
        Condition::Or(items) => {
            let mut iter = items.iter();
            let mut acc = try_predicate(iter.next()?)?;
            for item in iter {
                let predicate = try_predicate(item)?;
                if predicate.field != acc.field {
                    return None;
                }
                acc.values.extend(predicate.values);
            }
            // Dedup so e.g. `f = a OR f IN (a, b)` doesn't fetch the same row twice.
            acc.values.sort();
            acc.values.dedup();
            Some(acc)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use config::meta::stream::{FileKey, FileMeta};
    use infra::bloom::{BloomBuilder, BloomReader, BloomWriter};

    use super::*;

    fn fk(key: &str, bloom_ver: i64) -> FileKey {
        let mut k = FileKey::new(0, "default".into(), key.into(), FileMeta::default(), false);
        k.meta.bloom_ver = bloom_ver;
        k
    }

    fn fields(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }
    fn cond(conditions: Vec<Condition>) -> IndexCondition {
        let mut condition = IndexCondition::new();
        for item in conditions {
            condition.add_condition(item);
        }
        condition
    }

    fn only_scope(names: &[&str]) -> VixBloomCompositeScope {
        VixBloomCompositeScope::Only(names.iter().map(|s| s.to_string()).collect())
    }

    fn assert_applicability_parity(
        condition: &IndexCondition,
        additive_fields: &[&str],
        composite_scope: &VixBloomCompositeScope,
        auto_id_scope: bool,
        auto_id_never: &[&str],
        expected: bool,
    ) {
        let auto_id_never = fields(auto_id_never);
        assert_eq!(is_applicable(condition), expected);
        assert_eq!(
            !collect_decidable(
                condition,
                &fields(additive_fields),
                composite_scope,
                auto_id_scope,
                &auto_id_never,
            )
            .is_empty(),
            expected,
            "borrowed preflight and owned prune planning must agree"
        );
    }

    // ---- collect_decidable dispatch ----

    #[test]
    fn test_collect_equal_on_indexed_field() {
        let c = cond(vec![Condition::Equal("trace_id".into(), "abc".into())]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].field, "trace_id");
        assert_eq!(p[0].values, vec!["abc".to_string()]);
    }

    /// B3: a field outside the stream's additive set and outside the
    /// composite scope is admitted all the same — a file decides for itself
    /// (AUTO per-field section, presence bits) and files with no information
    /// are kept — but it gets NO composite fallback.
    #[test]
    fn test_collect_admits_non_indexed_field_without_composite_fallback() {
        let c = cond(vec![Condition::Equal("body".into(), "abc".into())]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].field, "body");
        assert!(!p[0].composite_fallback);
    }

    #[test]
    fn test_collect_positive_in() {
        let c = cond(vec![Condition::In(
            "trace_id".into(),
            vec!["a".into(), "b".into()],
            false,
        )]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].values, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn test_collect_skips_empty_and_negated_in() {
        let empty = cond(vec![Condition::In("trace_id".into(), vec![], false)]);
        assert!(
            collect_decidable(
                &empty,
                &fields(&["trace_id"]),
                &only_scope(&[]),
                false,
                &HashSet::new(),
            )
            .is_empty()
        );
        let negated = cond(vec![Condition::In(
            "trace_id".into(),
            vec!["a".into()],
            true,
        )]);
        assert!(
            collect_decidable(
                &negated,
                &fields(&["trace_id"]),
                &only_scope(&[]),
                false,
                &HashSet::new(),
            )
            .is_empty()
        );
    }

    #[test]
    fn test_collect_skips_negation_regex_strmatch() {
        let c = cond(vec![
            Condition::NotEqual("trace_id".into(), "abc".into()),
            Condition::Regex("trace_id".into(), "^abc.*".into()),
            Condition::StrMatch("trace_id".into(), "abc".into(), true),
        ]);
        assert!(
            collect_decidable(
                &c,
                &fields(&["trace_id"]),
                &only_scope(&[]),
                false,
                &HashSet::new(),
            )
            .is_empty()
        );
    }

    // ---- same-field Or folding ----

    #[test]
    fn test_collect_same_field_or_of_equals_flattens() {
        // `trace_id = b OR trace_id = a` → one Predicate, values sorted+deduped
        // (semantically `trace_id IN (a, b)`).
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "b".into()),
            Condition::Equal("trace_id".into(), "a".into()),
        ])]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].field, "trace_id");
        assert_eq!(p[0].values, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn test_collect_same_field_or_mixed_eq_and_in_flattens() {
        // `trace_id = a OR trace_id IN (b, c)` → one Predicate { values: [a, b, c] }
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::In("trace_id".into(), vec!["b".into(), "c".into()], false),
        ])]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(
            p[0].values,
            vec!["a".to_string(), "b".to_string(), "c".to_string()]
        );
    }

    #[test]
    fn test_collect_nested_or_chain_flattens() {
        // (trace_id = 1 OR trace_id = 2) OR trace_id = 3 → one Predicate.
        // from_physical_expr flattens same-operator chains, but a nested Or
        // built by hand must still fold the same way
        let inner = Condition::Or(vec![
            Condition::Equal("trace_id".into(), "1".into()),
            Condition::Equal("trace_id".into(), "2".into()),
        ]);
        let outer = Condition::Or(vec![inner, Condition::Equal("trace_id".into(), "3".into())]);
        let p = collect_decidable(
            &cond(vec![outer]),
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(
            p[0].values,
            vec!["1".to_string(), "2".to_string(), "3".to_string()]
        );
    }

    #[test]
    fn test_collect_or_dedups_values() {
        // `trace_id = a OR trace_id IN (a, b)` → values = [a, b], one row each.
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::In("trace_id".into(), vec!["a".into(), "b".into()], false),
        ])]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].values, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn test_collect_cross_field_or_skipped() {
        // `trace_id = a OR service = x` — joining across fields would weaken
        // the filter, so the whole Or is dropped.
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::Equal("service".into(), "x".into()),
        ])]);
        assert!(
            collect_decidable(
                &c,
                &fields(&["trace_id", "service"]),
                &only_scope(&[]),
                false,
                &HashSet::new(),
            )
            .is_empty()
        );
    }

    #[test]
    fn test_collect_or_with_negated_in_skipped() {
        // Any leaf we can't fold (here a negated In) collapses the whole Or.
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::In("trace_id".into(), vec!["b".into()], true),
        ])]);
        assert!(
            collect_decidable(
                &c,
                &fields(&["trace_id"]),
                &only_scope(&[]),
                false,
                &HashSet::new(),
            )
            .is_empty()
        );
    }

    #[test]
    fn test_collect_or_on_non_indexed_field_admitted() {
        // Both branches positive Eq on the same name: the Or folds to one
        // predicate whatever the field (B3), composite fallback off outside
        // the scope.
        let c = cond(vec![Condition::Or(vec![
            Condition::Equal("body".into(), "a".into()),
            Condition::Equal("body".into(), "b".into()),
        ])]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].field, "body");
        assert_eq!(p[0].values, vec!["a".to_string(), "b".to_string()]);
        assert!(!p[0].composite_fallback);
    }

    #[test]
    fn test_collect_or_alongside_and_top_level() {
        // Top-level AND of (same-field Or) + (Equal on a different bloom field):
        // both produce a Predicate; pruner ANDs them.
        let c = cond(vec![
            Condition::Or(vec![
                Condition::Equal("trace_id".into(), "a".into()),
                Condition::Equal("trace_id".into(), "b".into()),
            ]),
            Condition::Equal("user_id".into(), "u-1".into()),
        ]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id", "user_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 2);
        let trace = p.iter().find(|p| p.field == "trace_id").unwrap();
        assert_eq!(trace.values, vec!["a".to_string(), "b".to_string()]);
        let user = p.iter().find(|p| p.field == "user_id").unwrap();
        assert_eq!(user.values, vec!["u-1".to_string()]);
    }

    #[test]
    fn test_collect_multiple_top_level_ands() {
        // Top-level AND: each prunable predicate is picked; non-prunable ones
        // (here the NotEqual) are ignored.
        let c = cond(vec![
            Condition::Equal("trace_id".into(), "x".into()),
            Condition::NotEqual("body".into(), "noise".into()),
            Condition::Equal("user_id".into(), "u-1".into()),
        ]);
        let p = collect_decidable(
            &c,
            &fields(&["trace_id", "user_id"]),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 2);
        assert!(p.iter().any(|x| x.field == "trace_id"));
        assert!(p.iter().any(|x| x.field == "user_id"));
    }

    /// End-to-end: writer produces a `.bf`, reader's single-block API resolves
    /// the same membership the prune logic expects.
    #[test]
    fn test_writer_reader_predicate_contract() {
        let id_a: u64 = 101;
        let id_b: u64 = 102;

        // Both files share a uniform B (transposed layout requirement).
        let nb = infra::bloom::num_blocks_for(100, 0.01);
        let mut bb = BloomBuilder::new();
        let i_a = bb.begin_with_blocks(id_a, "trace_id", nb);
        bb.insert(i_a, b"present-A");
        let i_b = bb.begin_with_blocks(id_b, "trace_id", nb);
        bb.insert(i_b, b"present-B");
        let blob = BloomWriter::serialize(bb.finish()).unwrap();
        let r = BloomReader::parse(&blob).unwrap();

        let check = |field: &str, file_id: u64, v: &[u8]| {
            let (range, h) = r.row_range(field, v).unwrap();
            let col = r.column_index(field, file_id).unwrap();
            let row = &blob[range.start as usize..range.end as usize];
            let off = col * BLOCK_BYTES;
            let block: &[u8; BLOCK_BYTES] = row[off..off + BLOCK_BYTES].try_into().unwrap();
            BloomReader::check_block_with_hash(block, h)
        };

        let pred = Predicate {
            field: "trace_id".into(),
            values: vec!["present-A".into()],
            composite_fallback: false,
            legacy_admitted: true,
        };
        // file A: any value matches → kept
        assert!(
            pred.values
                .iter()
                .any(|v| check(&pred.field, id_a, v.as_bytes()))
        );
        // file B: no value matches → would be dropped
        assert!(
            !pred
                .values
                .iter()
                .any(|v| check(&pred.field, id_b, v.as_bytes()))
        );

        // IN list with one present + one absent → still kept (OR within)
        let pred_in = Predicate {
            field: "trace_id".into(),
            values: vec!["present-A".into(), "absent-X".into()],
            composite_fallback: false,
            legacy_admitted: true,
        };
        assert!(
            pred_in
                .values
                .iter()
                .any(|v| check(&pred_in.field, id_a, v.as_bytes()))
        );

        // AND across predicates: any all-miss drops
        let pred_other = Predicate {
            field: "trace_id".into(),
            values: vec!["absent-Z".into()],
            composite_fallback: false,
            legacy_admitted: true,
        };
        let preds = [pred, pred_other];
        let kept = preds
            .iter()
            .all(|p| p.values.iter().any(|v| check(&p.field, id_a, v.as_bytes())));
        assert!(!kept);
    }

    /// B3: the composite scope no longer gates ADMISSION — every decidable
    /// predicate is planned — it decides only whether a predicate may fall
    /// back to the composite section.
    #[test]
    fn composite_scope_controls_only_the_composite_fallback() {
        let only_trace_id = only_scope(&["trace_id"]);
        let trace = cond(vec![Condition::Equal("trace_id".into(), "abc".into())]);
        let infer = cond(vec![Condition::Equal(
            "infer_service_name".into(),
            "api".into(),
        )]);

        let p = collect_decidable(&trace, &fields(&[]), &only_trace_id, false, &HashSet::new());
        assert_eq!(p.len(), 1, "explicit Bloom-only field is admitted");
        assert!(p[0].composite_fallback);
        let p = collect_decidable(&infer, &fields(&[]), &only_trace_id, false, &HashSet::new());
        assert_eq!(p.len(), 1, "a field outside the scope is admitted too");
        assert!(
            !p[0].composite_fallback,
            "selective scope denies it the composite fallback"
        );

        let p = collect_decidable(
            &infer,
            &fields(&["infer_service_name"]),
            &only_trace_id,
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1, "additive fields always remain decidable");
        assert!(
            !p[0].composite_fallback,
            "additive field outside the scope stays per-field only"
        );

        let p = collect_decidable(
            &infer,
            &fields(&[]),
            &VixBloomCompositeScope::All,
            false,
            &HashSet::new(),
        );
        assert_eq!(p.len(), 1, "All preserves legacy any-field admission");
        assert!(p[0].composite_fallback);
    }

    #[test]
    fn applicability_preflight_admits_any_decidable_field() {
        let only_trace_id = only_scope(&["trace_id"]);
        let trace = cond(vec![Condition::Equal("trace_id".into(), "abc".into())]);
        let infer = cond(vec![Condition::Equal(
            "infer_service_name".into(),
            "api".into(),
        )]);

        assert_applicability_parity(&trace, &[], &only_trace_id, false, &[], true);
        assert_applicability_parity(&infer, &[], &only_trace_id, false, &[], true);
        assert_applicability_parity(
            &infer,
            &["infer_service_name"],
            &only_trace_id,
            false,
            &[],
            true,
        );
        assert_applicability_parity(&infer, &[], &VixBloomCompositeScope::All, false, &[], true);
        // the shape still decides: a negated IN is never bloom-decidable
        let negated = cond(vec![Condition::In(
            "infer_service_name".into(),
            vec!["a".into()],
            true,
        )]);
        assert_applicability_parity(
            &negated,
            &[],
            &VixBloomCompositeScope::All,
            false,
            &[],
            false,
        );
    }

    /// The AUTO-ID scope knob keeps deciding composite COVERAGE for ID-like
    /// names (and the NEVER list keeps removing it); admission itself is
    /// field-agnostic since B3.
    #[test]
    fn auto_id_scope_governs_composite_fallback_not_admission() {
        let selective = only_scope(&["trace_id"]);
        let fallback = |field: &str, auto_id_scope: bool, never: &[&str]| -> bool {
            let condition = cond(vec![Condition::Equal(field.into(), "abc".into())]);
            let p = collect_decidable(
                &condition,
                &fields(&[]),
                &selective,
                auto_id_scope,
                &fields(never),
            );
            assert_eq!(p.len(), 1, "{field}: admitted regardless of scope");
            p[0].composite_fallback
        };
        for field in ["reference.parent_trace_id", "event_id"] {
            assert!(!fallback(field, false, &[]));
            assert!(fallback(field, true, &[]));
            assert!(!fallback(field, true, &[field]));
        }
        for field in ["span_duration_nano", "events", "infer_service_name"] {
            assert!(!fallback(field, true, &[]));
            let condition = cond(vec![Condition::Equal(field.into(), "abc".into())]);
            let p = collect_decidable(
                &condition,
                &fields(&[]),
                &VixBloomCompositeScope::All,
                false,
                &HashSet::new(),
            );
            assert!(p[0].composite_fallback, "{field}: broad scope covers all");
        }
    }

    #[test]
    fn applicability_preflight_matches_recursive_or_and_in_rejections() {
        let broad = VixBloomCompositeScope::All;
        let nested_same_field = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::Or(vec![
                Condition::In("trace_id".into(), vec!["b".into(), "c".into()], false),
                Condition::Equal("trace_id".into(), "d".into()),
            ]),
        ])]);
        let nested_mixed_fields = cond(vec![Condition::Or(vec![
            Condition::Equal("trace_id".into(), "a".into()),
            Condition::Or(vec![
                Condition::Equal("trace_id".into(), "b".into()),
                Condition::Equal("span_id".into(), "c".into()),
            ]),
        ])]);
        let empty_in = cond(vec![Condition::In("trace_id".into(), vec![], false)]);
        let negated_in = cond(vec![Condition::In(
            "trace_id".into(),
            vec!["a".into()],
            true,
        )]);

        assert_applicability_parity(&nested_same_field, &[], &broad, false, &[], true);
        assert_applicability_parity(&nested_mixed_fields, &[], &broad, false, &[], false);
        assert_applicability_parity(&empty_in, &["trace_id"], &broad, false, &[], false);
        assert_applicability_parity(&negated_in, &["trace_id"], &broad, false, &[], false);
    }

    #[test]
    fn applicability_preflight_borrows_large_in_payload() {
        let condition = cond(vec![Condition::In(
            "trace_id".into(),
            (0..4096).map(|value| value.to_string()).collect(),
            false,
        )]);
        let Condition::In(original_field, original_values, false) = &condition.conditions[0] else {
            panic!("test condition must remain a positive IN");
        };
        let borrowed_field = decidable_field(&condition.conditions[0]).unwrap();

        assert_eq!(original_values.len(), 4096);
        assert!(
            std::ptr::eq(borrowed_field.as_ptr(), original_field.as_ptr()),
            "the shape preflight must return the condition's borrowed field"
        );
        assert_applicability_parity(
            &condition,
            &[],
            &only_scope(&["trace_id"]),
            false,
            &[],
            true,
        );
    }

    /// Composite-section guard contract over REAL accumulator-built bytes:
    /// a value hit keeps, a covered miss drops, and both an uncovered field
    /// (guard miss) and a composite-less legacy file stay "no info" — the
    /// keep direction used by policy-scoped composite fallback.
    #[test]
    fn composite_probe_contract_with_guards() {
        use vortex_index::bloom::{
            BloomHashAcc, COMPOSITE_BLOOM_FIELD, COMPOSITE_GUARD_PROBES, composite_guard_key,
            composite_value_key,
        };

        let v1_key = |value: &[u8], id: u16| {
            let mut k = value.to_vec();
            k.push(0);
            k.extend_from_slice(&id.to_be_bytes());
            k
        };
        let build_composite = |file_id: u64, value: &str| -> infra::bloom::FieldBloom {
            let mut acc = BloomHashAcc::default();
            acc.enable_composite([(1u16, "svc".to_string())]);
            acc.observe(&v1_key(value.as_bytes(), 1));
            let blooms = acc.build(0.001);
            assert_eq!(blooms.len(), 1);
            infra::bloom::FieldBloom {
                field: blooms[0].field.clone(),
                file_id,
                n_items: blooms[0].n_items,
                bytes: blooms[0].bytes.clone(),
            }
        };
        let (id_a, id_b, id_c) = (301u64, 302, 303);
        // files A/B carry a composite covering `svc`; legacy file C carries
        // only a per-field trace_id section (pre-composite writer)
        let mut sections = vec![
            build_composite(id_a, "api-1"),
            build_composite(id_b, "api-2"),
        ];
        {
            let mut acc = BloomHashAcc::from_pairs([(1u16, "trace_id".to_string())]);
            acc.observe(&v1_key(b"t-1", 1));
            let blooms = acc.build(0.001);
            sections.push(infra::bloom::FieldBloom {
                field: blooms[0].field.clone(),
                file_id: id_c,
                n_items: blooms[0].n_items,
                bytes: blooms[0].bytes.clone(),
            });
        }
        let blob = BloomWriter::serialize(sections).unwrap();
        let r = BloomReader::parse(&blob).unwrap();

        // the run_group primitive: probe one key for one file, None = no info
        let probe = |section: &str, key: &[u8], file_id: u64| -> Option<bool> {
            let (range, hash) = r.row_range(section, key)?;
            let col = r.column_index(section, file_id)?;
            let row = &blob[range.start as usize..range.end as usize];
            let off = col * BLOCK_BYTES;
            let block: &[u8; BLOCK_BYTES] = row[off..off + BLOCK_BYTES].try_into().unwrap();
            Some(check_block_with_mask(block, &mask_from_hash(hash)))
        };
        let covered = |field: &str, file_id: u64| -> Option<bool> {
            let mut buf = Vec::new();
            let mut all = true;
            for p in 0..COMPOSITE_GUARD_PROBES {
                let key = composite_guard_key(field, p, &mut buf).unwrap();
                all &= probe(COMPOSITE_BLOOM_FIELD, key, file_id)?;
            }
            Some(all)
        };
        let composite_probe = |field: &str, value: &str, file_id: u64| -> Option<bool> {
            let mut buf = Vec::new();
            let key = composite_value_key(field, value.as_bytes(), &mut buf).unwrap();
            probe(COMPOSITE_BLOOM_FIELD, key, file_id)
        };

        // A and B are covered for scoped `svc`…
        assert_eq!(covered("svc", id_a), Some(true));
        assert_eq!(covered("svc", id_b), Some(true));
        // …so their fallback value probes are authoritative: A keeps, B drops
        assert_eq!(composite_probe("svc", "api-1", id_a), Some(true));
        assert_eq!(composite_probe("svc", "api-1", id_b), Some(false));
        // Legacy C has no composite column at all → no info → keep.
        assert_eq!(composite_probe("svc", "api-1", id_c), None);
        assert_eq!(covered("svc", id_c), None);

        // A field the file did not cover stays no-info because its guards miss.
        assert_eq!(covered("severity", id_a), Some(false));
        assert_eq!(covered("severity", id_b), Some(false));
    }

    #[tokio::test]
    async fn test_files_without_bloom_pass_through() {
        let files = vec![
            fk("files/o/logs/s/2026/05/08/14/a.parquet", 0),
            fk("files/o/logs/s/2026/05/08/14/b.parquet", 0),
        ];
        let c = cond(vec![Condition::Equal("trace_id".into(), "x".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s",
            files.clone(),
            &c,
            vec!["trace_id".to_string()],
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept.len(), files.len());
    }

    #[tokio::test]
    async fn test_no_decidable_predicate_keeps_everything() {
        let files = vec![fk("files/o/logs/s/2026/05/08/14/a.parquet", 123)];
        // A NotEqual is not bloom-decidable → prune returns input untouched.
        let c = cond(vec![Condition::NotEqual("trace_id".into(), "x".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s",
            files.clone(),
            &c,
            vec!["trace_id".to_string()],
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept.len(), 1);
    }

    #[tokio::test]
    async fn test_missing_bf_keeps_all_files_in_group() {
        let files = vec![fk("files/o/logs/missing/2026/05/08/14/a.parquet", 9_999)];
        let c = cond(vec![Condition::Equal("trace_id".into(), "x".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "missing",
            files.clone(),
            &c,
            vec!["trace_id".to_string()],
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept.len(), 1);
    }

    /// End-to-end policy check against a real old broad-composite `.bf`.
    /// Selective AUTO-ID admits semantic IDs but not ordinary fields, the
    /// gate-off and broad policies remain compatible, NEVER wins for semantic
    /// admission, and a mixed-era file without coverage remains fail-open.
    #[tokio::test(flavor = "multi_thread")] // the disk-cache read path uses block_in_place
    async fn composite_scope_policy_against_old_broad_bytes() {
        use vortex_index::bloom::BloomHashAcc;

        let v1_key = |value: &[u8], id: u16| {
            let mut key = value.to_vec();
            key.push(0);
            key.extend_from_slice(&id.to_be_bytes());
            key
        };
        let broad_composite = |file_id: u64, values: [&str; 6]| {
            let mut acc = BloomHashAcc::default();
            acc.enable_composite([
                (1u16, "trace_id".to_string()),
                (2u16, "reference.parent_trace_id".to_string()),
                (3u16, "event_id".to_string()),
                (4u16, "infer_service_name".to_string()),
                (5u16, "span_duration_nano".to_string()),
                (6u16, "events".to_string()),
            ]);
            for (offset, value) in values.into_iter().enumerate() {
                acc.observe(&v1_key(value.as_bytes(), offset as u16 + 1));
            }
            let blooms = acc.build(0.001);
            assert_eq!(blooms.len(), 1);
            infra::bloom::FieldBloom {
                field: blooms[0].field.clone(),
                file_id,
                n_items: blooms[0].n_items,
                bytes: blooms[0].bytes.clone(),
            }
        };
        let legacy_unrelated = |file_id: u64| {
            let mut acc = BloomHashAcc::from_pairs([(7u16, "legacy_other".to_string())]);
            acc.observe(&v1_key(b"legacy", 7));
            let blooms = acc.build(0.001);
            infra::bloom::FieldBloom {
                field: blooms[0].field.clone(),
                file_id,
                n_items: blooms[0].n_items,
                bytes: blooms[0].bytes.clone(),
            }
        };
        let blob = BloomWriter::serialize(vec![
            broad_composite(
                301,
                ["trace-a", "parent-a", "event-a", "api-a", "100", "events-a"],
            ),
            broad_composite(
                302,
                ["trace-b", "parent-b", "event-b", "api-b", "200", "events-b"],
            ),
            legacy_unrelated(303),
        ])
        .unwrap();

        const VER: i64 = 424_242;
        let date = "2026/05/08/14";
        let stream = "s-composite-scope-e2e";
        let path = bloom_path("o", StreamType::Logs, stream, date, VER);
        let account = infra::storage::get_account("o", &path).unwrap_or_default();
        infra::storage::put(&account, &path, bytes::Bytes::from(blob))
            .await
            .expect("local test object store accepts the .bf");

        let file = |id: i64, name: &str| {
            let mut key = fk(&format!("files/o/logs/{stream}/{date}/{name}.parquet"), VER);
            key.id = id;
            key
        };
        let files = vec![file(301, "a"), file(302, "b"), file(303, "legacy")];
        let selective = only_scope(&["trace_id"]);

        // Explicit scope remains authoritative even with AUTO-ID disabled.
        let condition = cond(vec![Condition::Equal("trace_id".into(), "trace-a".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &condition,
            Vec::new(),
            &selective,
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(
            kept.iter().map(|file| file.id).collect::<Vec<_>>(),
            vec![301, 303],
            "explicit scope prunes covered misses and keeps missing coverage"
        );

        // Gate-off selective behavior is unchanged: non-explicit IDs do no
        // Bloom work even when old broad composite bytes cover them.
        for (field, value) in [
            ("reference.parent_trace_id", "parent-a"),
            ("event_id", "event-a"),
        ] {
            let condition = cond(vec![Condition::Equal(field.into(), value.into())]);
            let kept = prune(
                "tid",
                "o",
                StreamType::Logs,
                stream,
                files.clone(),
                &condition,
                Vec::new(),
                &selective,
                false,
                &HashSet::new(),
            )
            .await;
            assert_eq!(
                kept.len(),
                files.len(),
                "gate-off selective policy touched {field}"
            );
        }

        // AUTO-ID extends selective composite admission only to semantic IDs.
        for (field, value) in [
            ("trace_id", "trace-a"),
            ("reference.parent_trace_id", "parent-a"),
            ("event_id", "event-a"),
        ] {
            let condition = cond(vec![Condition::Equal(field.into(), value.into())]);
            let kept = prune(
                "tid",
                "o",
                StreamType::Logs,
                stream,
                files.clone(),
                &condition,
                Vec::new(),
                &selective,
                true,
                &HashSet::new(),
            )
            .await;
            assert_eq!(
                kept.iter().map(|file| file.id).collect::<Vec<_>>(),
                vec![301, 303],
                "AUTO-ID must prune covered misses and keep missing coverage for {field}"
            );
        }

        for (field, value) in [
            ("span_duration_nano", "100"),
            ("events", "events-a"),
            ("infer_service_name", "api-a"),
        ] {
            let condition = cond(vec![Condition::Equal(field.into(), value.into())]);
            let kept = prune(
                "tid",
                "o",
                StreamType::Logs,
                stream,
                files.clone(),
                &condition,
                Vec::new(),
                &selective,
                true,
                &HashSet::new(),
            )
            .await;
            assert_eq!(
                kept.len(),
                files.len(),
                "AUTO-ID selective policy must never use old broad bytes for {field}"
            );
        }

        let condition = cond(vec![Condition::Equal(
            "reference.parent_trace_id".into(),
            "parent-a".into(),
        )]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &condition,
            Vec::new(),
            &selective,
            true,
            &fields(&["reference.parent_trace_id"]),
        )
        .await;
        assert_eq!(
            kept.len(),
            files.len(),
            "NEVER must override semantic AUTO-ID admission"
        );

        // Broad All remains compatible with legacy any-field admission.
        let condition = cond(vec![Condition::Equal(
            "infer_service_name".into(),
            "api-a".into(),
        )]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &condition,
            Vec::new(),
            &VixBloomCompositeScope::All,
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(
            kept.iter().map(|file| file.id).collect::<Vec<_>>(),
            vec![301, 303],
            "All preserves legacy any-field composite pruning"
        );
    }

    /// #52/M7 end-to-end: a field AUTO-demoted at first encode has only a
    /// composite section. It must not prune outside the effective composite
    /// scope; once explicitly scoped, fallback keeps a value hit, drops
    /// covered misses, and preserves the writer/pruner key contract.
    #[tokio::test(flavor = "multi_thread")] // the disk-cache read path uses block_in_place
    async fn demoted_at_birth_blob_prunes_end_to_end() {
        use std::sync::Arc;

        use arrow::{
            array::{ArrayRef, Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixReader, VixWriter, VixWriterOptions};

        // one demoted-at-birth file per salt: 8 distinct trace ids / 8 rows
        // crosses the (shrunk) AUTO thresholds at finish
        let demoted_blooms = |salt: &str| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("trace_id", DataType::Utf8, true),
            ]));
            let ids: Vec<String> = (0..8).map(|i| format!("t-{salt}-{i:04}")).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(
                        (0..8i64).map(|i| 1_000 - i).collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(StringArray::from(
                        ids.iter().map(String::as_str).collect::<Vec<_>>(),
                    )) as ArrayRef,
                ],
            )
            .unwrap();
            let source = StringArray::from_iter_values(
                ids.iter().map(|t| format!(r#"{{"trace_id":"{t}"}}"#)),
            );
            let mut writer = VixWriter::new(
                &schema,
                VixWriterOptions {
                    bloom_composite: true,
                    bloom_only_auto_ratio: 0.5,
                    bloom_only_min_distinct: 4,
                    ..Default::default()
                },
                false,
            );
            writer
                .push_batch_with_source(&batch, &source, None)
                .unwrap();
            let (data, index) = writer.finish().unwrap();
            let reader =
                VixReader::open_with_index(bytes::Bytes::from(data), index.map(bytes::Bytes::from))
                    .unwrap();
            assert_eq!(
                reader.bloom_only_fields().collect::<Vec<_>>(),
                ["trace_id"],
                "precondition: demoted at first encode"
            );
            reader.file_blooms().unwrap().expect("per-file blob")
        };

        // the group assembler's transpose: per-file blob sections -> .bf
        let to_field_blooms = |file_id: u64, salt: &str| {
            demoted_blooms(salt)
                .into_iter()
                .map(move |b| infra::bloom::FieldBloom {
                    field: b.field,
                    file_id,
                    n_items: b.n_items,
                    bytes: b.bytes,
                })
                .collect::<Vec<_>>()
        };
        let mut sections = to_field_blooms(401, "a");
        sections.extend(to_field_blooms(402, "b"));
        let blob = BloomWriter::serialize(sections).unwrap();

        const VER: i64 = 525_252;
        let date = "2026/05/08/15";
        let path = bloom_path("o", StreamType::Logs, "s-m7-demoted", date, VER);
        let account = infra::storage::get_account("o", &path).unwrap_or_default();
        infra::storage::put(&account, &path, bytes::Bytes::from(blob))
            .await
            .expect("local test object store accepts the .bf");

        let file = |id: i64, name: &str| {
            let mut k = fk(
                &format!("files/o/logs/s-m7-demoted/{date}/{name}.parquet"),
                VER,
            );
            k.id = id;
            k
        };
        let files = vec![file(401, "a"), file(402, "b")];

        // Composite data alone is insufficient: without effective scope,
        // the demoted trace_id predicate must leave both files untouched.
        let c = cond(vec![Condition::Equal("trace_id".into(), "t-a-0003".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s-m7-demoted",
            files.clone(),
            &c,
            Vec::new(),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept.len(), 2, "out-of-scope demoted field is untouched");

        // Once explicitly scoped, the missing per-field section falls back to
        // composite: the holder stays and the covered miss drops.
        let only_trace_id = only_scope(&["trace_id"]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s-m7-demoted",
            files.clone(),
            &c,
            Vec::new(),
            &only_trace_id,
            false,
            &HashSet::new(),
        )
        .await;
        let kept_ids: Vec<i64> = kept.iter().map(|f| f.id).collect();
        assert_eq!(kept_ids, vec![401], "holder kept, covered miss dropped");

        // an absent value: both files claim coverage → both drop
        let c = cond(vec![Condition::Equal(
            "trace_id".into(),
            "t-nowhere".into(),
        )]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s-m7-demoted",
            files.clone(),
            &c,
            Vec::new(),
            &only_trace_id,
            false,
            &HashSet::new(),
        )
        .await;
        assert!(kept.is_empty(), "covered misses drop every file");
    }

    /// DESIGN-COLD-MISS §4 B2 over a v2 `.bf`: presence decides before any
    /// block read. A predicate on a field a licensed member provably lacks
    /// drops that member (column absent from the group table, or bit
    /// clear); a member WITH the column but no section is kept (no info); an
    /// unlicensed member is never dropped on presence; and a member with a
    /// per-field section still gets the block verdict. B3 admits the
    /// predicate on an unconfigured, out-of-scope field.
    #[tokio::test(flavor = "multi_thread")]
    async fn v2_presence_bits_prune_absent_columns_before_any_block_read() {
        use infra::bloom::{BloomBuilder, GroupMember};

        // file 501: has `host`, bloomed → block verdict (hit for host-7,
        //           miss for host-9)
        // file 502: has `host`, no section → no info → kept
        // file 503: no `host` column, licensed → presence drop
        // file 504: no `host` column, UNLICENSED → kept (no info)
        let mut b = BloomBuilder::new();
        let i = b.begin_with_blocks(501, "host", 8);
        b.insert(i, b"host-7");
        let members = vec![
            GroupMember::new(501, vec!["host".into(), "msg".into()]),
            GroupMember::new(502, vec!["host".into(), "msg".into()]),
            GroupMember::new(503, vec!["msg".into()]),
            GroupMember::new(504, vec!["msg".into()]).with_complete(false),
        ];
        let blob = BloomWriter::serialize_v2(&members, b.finish()).unwrap();

        const VER: i64 = 606_060;
        let date = "2026/05/08/16";
        let stream = "s-v2-presence";
        let path = bloom_path("o", StreamType::Logs, stream, date, VER);
        let account = infra::storage::get_account("o", &path).unwrap_or_default();
        infra::storage::put(&account, &path, bytes::Bytes::from(blob))
            .await
            .expect("local test object store accepts the .bf");
        let file = |id: i64, name: &str| {
            let mut k = fk(&format!("files/o/logs/{stream}/{date}/{name}.parquet"), VER);
            k.id = id;
            k
        };
        let files = vec![
            file(501, "a"),
            file(502, "b"),
            file(503, "c"),
            file(504, "d"),
        ];
        let kept_ids = |kept: Vec<FileKey>| {
            let mut ids: Vec<i64> = kept.iter().map(|f| f.id).collect();
            ids.sort();
            ids
        };

        // `host` is neither a stream bloom field nor in the composite scope:
        // admitted anyway (B3), no composite fallback
        let present = cond(vec![Condition::Equal("host".into(), "host-7".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &present,
            Vec::new(),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(
            kept_ids(kept),
            vec![501, 502, 504],
            "block hit kept, no-section kept, licensed absent dropped, unlicensed kept"
        );

        let absent_value = cond(vec![Condition::Equal("host".into(), "host-9".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &absent_value,
            Vec::new(),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(
            kept_ids(kept),
            vec![502, 504],
            "block miss dropped too; presence verdicts unchanged"
        );

        // a column no member has: every licensed member drops, the
        // unlicensed one stays — and no block row is needed at all
        let nowhere = cond(vec![Condition::Equal("tenant".into(), "x".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &nowhere,
            Vec::new(),
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept_ids(kept), vec![504]);
    }

    #[test]
    fn structural_gate_boundaries() {
        // small set: any shape
        assert!(structural_bf_stage_allowed(1, 4, 2));
        assert!(structural_bf_stage_allowed(
            STRUCTURAL_SMALL_SET_GROUPS,
            64,
            2
        ));
        // beyond the floor the average decides: the pre-B4 one-group-per-file
        // shape (dev 2026-10-15: 221 groups for 335 files) fails, an hour
        // per group with two files passes
        assert!(!structural_bf_stage_allowed(65, 65, 2));
        assert!(!structural_bf_stage_allowed(221, 335, 2));
        assert!(structural_bf_stage_allowed(168, 336, 2));
        assert!(structural_bf_stage_allowed(65, 65 * 32, 32));
        assert!(!structural_bf_stage_allowed(65, 65 * 31, 32));
        // 0 = always
        assert!(structural_bf_stage_allowed(10_000, 10_000, 0));
    }

    /// B3 bound: on a one-group-per-file `.bf` set (what the pre-B4 assembler
    /// left behind) a predicate that only structural admission brings here
    /// keeps every file without reading a footer, while a legacy-admitted
    /// predicate (composite scope) still prunes it — each group here holds a
    /// section that misses the probed value, so the stage would drop all.
    #[tokio::test(flavor = "multi_thread")]
    async fn structural_only_predicates_skip_a_fragmented_bf_set() {
        use infra::bloom::{BloomBuilder, GroupMember};

        let date = "2026/05/09/10";
        let stream = "s-fragmented";
        let groups = STRUCTURAL_SMALL_SET_GROUPS + 1;
        let mut files = Vec::with_capacity(groups);
        for n in 0..groups {
            let id = 700 + n as u64;
            let ver = 707_000 + n as i64;
            let mut b = BloomBuilder::new();
            let host = b.begin_with_blocks(id, "host", 8);
            b.insert(host, b"host-other");
            let trace = b.begin_with_blocks(id, "trace_id", 8);
            b.insert(trace, b"t-other");
            let members = vec![GroupMember::new(id, vec!["host".into(), "trace_id".into()])];
            let blob = BloomWriter::serialize_v2(&members, b.finish()).unwrap();
            let path = bloom_path("o", StreamType::Logs, stream, date, ver);
            let account = infra::storage::get_account("o", &path).unwrap_or_default();
            infra::storage::put(&account, &path, bytes::Bytes::from(blob))
                .await
                .expect("local test object store accepts the .bf");
            let mut key = fk(&format!("files/o/logs/{stream}/{date}/f{n}.parquet"), ver);
            key.id = id as i64;
            files.push(key);
        }

        // structural-only: `host` is no stream bloom field and outside the
        // composite scope -> the fragmented set is left unprobed
        let host = cond(vec![Condition::Equal("host".into(), "host-7".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &host,
            Vec::new(),
            &only_scope(&["trace_id"]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(
            kept.len(),
            groups,
            "structural-only: fragmented set kept whole"
        );

        // the same shape with `host` as an explicit stream bloom field is
        // legacy-admitted and prunes as before
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files.clone(),
            &host,
            vec!["host".into()],
            &only_scope(&["trace_id"]),
            false,
            &HashSet::new(),
        )
        .await;
        assert!(
            kept.is_empty(),
            "legacy-admitted: every section misses -> all dropped"
        );

        // composite-scope admission is legacy too
        let trace = cond(vec![Condition::Equal("trace_id".into(), "t-7".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            stream,
            files,
            &trace,
            Vec::new(),
            &only_scope(&["trace_id"]),
            false,
            &HashSet::new(),
        )
        .await;
        assert!(kept.is_empty());
    }

    /// M15: a CONFIGURED bloom field (stream-settings `bloom_filter_fields`)
    /// that was #52-demoted has NO per-field `.bf` section — the pruner
    /// falls back to the COMPOSITE section for exactly the uncovered files:
    /// keep/drop PARITY with a per-field-covered (non-demoted) control
    /// group, per-file verdict priority in a MIXED group, guard fail-open
    /// for uncovered fields, and the disabled-scope behavior unchanged.
    #[tokio::test(flavor = "multi_thread")] // the disk-cache read path uses block_in_place
    async fn configured_demoted_field_prunes_via_composite_fallback() {
        use vortex_index::bloom::BloomHashAcc;

        let v1_key = |value: &[u8], id: u16| {
            let mut k = value.to_vec();
            k.push(0);
            k.extend_from_slice(&id.to_be_bytes());
            k
        };
        // a non-demoted #48-era file: per-field section AND composite
        let both_sections = |file_id: u64, field: &str, value: &str| {
            let mut acc = BloomHashAcc::from_pairs([(1u16, field.to_string())]);
            acc.enable_composite([(1u16, field.to_string())]);
            acc.observe(&v1_key(value.as_bytes(), 1));
            acc.build(0.001)
                .into_iter()
                .map(|b| infra::bloom::FieldBloom {
                    field: b.field,
                    file_id,
                    n_items: b.n_items,
                    bytes: b.bytes,
                })
                .collect::<Vec<_>>()
        };
        // a #52-DEMOTED file: composite section only (no per-field bloom)
        let composite_only = |file_id: u64, field: &str, value: &str| {
            let mut acc = BloomHashAcc::default();
            acc.enable_composite([(1u16, field.to_string())]);
            acc.observe(&v1_key(value.as_bytes(), 1));
            acc.build(0.001)
                .into_iter()
                .map(|b| infra::bloom::FieldBloom {
                    field: b.field,
                    file_id,
                    n_items: b.n_items,
                    bytes: b.bytes,
                })
                .collect::<Vec<_>>()
        };

        let stream = "s-m15-demoted-configured";
        let date = "2026/05/08/16";
        let store_bf = |ver: i64, sections: Vec<infra::bloom::FieldBloom>| async move {
            let blob = BloomWriter::serialize(sections).unwrap();
            let path = bloom_path("o", StreamType::Logs, stream, date, ver);
            let account = infra::storage::get_account("o", &path).unwrap_or_default();
            infra::storage::put(&account, &path, bytes::Bytes::from(blob))
                .await
                .expect("local test object store accepts the .bf");
        };
        let file = |id: i64, ver: i64, name: &str| {
            let mut k = fk(&format!("files/o/logs/{stream}/{date}/{name}.parquet"), ver);
            k.id = id;
            k
        };

        // CONTROL group (ver 611): per-field sections present (non-demoted)
        const CONTROL_VER: i64 = 611_000;
        let mut sections = both_sections(601, "trace_id", "t-1");
        sections.extend(both_sections(602, "trace_id", "t-2"));
        store_bf(CONTROL_VER, sections).await;
        // DEMOTED group (ver 612): composite only — the M15 shape
        const DEMOTED_VER: i64 = 612_000;
        let mut sections = composite_only(603, "trace_id", "t-1");
        sections.extend(composite_only(604, "trace_id", "t-2"));
        store_bf(DEMOTED_VER, sections).await;
        // MIXED group (ver 613): one covered, one demoted
        const MIXED_VER: i64 = 613_000;
        let mut sections = both_sections(605, "trace_id", "m-1");
        sections.extend(composite_only(606, "trace_id", "m-2"));
        store_bf(MIXED_VER, sections).await;
        // UNCOVERED group (ver 614): composite covers a DIFFERENT field only
        const UNCOVERED_VER: i64 = 614_000;
        store_bf(UNCOVERED_VER, composite_only(607, "other_field", "x-1")).await;

        let all_files = || {
            vec![
                file(601, CONTROL_VER, "c1"),
                file(602, CONTROL_VER, "c2"),
                file(603, DEMOTED_VER, "d1"),
                file(604, DEMOTED_VER, "d2"),
                file(605, MIXED_VER, "m1"),
                file(606, MIXED_VER, "m2"),
                file(607, UNCOVERED_VER, "u1"),
            ]
        };
        let run = |value: &str, composite_scope: VixBloomCompositeScope| {
            let c = cond(vec![Condition::Equal("trace_id".into(), value.into())]);
            let files = all_files();
            async move {
                let mut kept: Vec<i64> = prune(
                    "tid",
                    "o",
                    StreamType::Logs,
                    stream,
                    files,
                    &c,
                    vec!["trace_id".to_string()], // CONFIGURED field
                    &composite_scope,
                    false,
                    &HashSet::new(),
                )
                .await
                .iter()
                .map(|f| f.id)
                .collect();
                kept.sort_unstable();
                kept
            }
        };

        // t-1: PARITY — the demoted holder (603) keeps and the demoted
        // non-holder (604) drops exactly like the per-field control pair;
        // mixed group: 605 drops per-field, 606 drops via composite;
        // uncovered 607 stays (guards miss → no info)
        assert_eq!(
            run("t-1", only_scope(&["trace_id"])).await,
            vec![601, 603, 607]
        );
        // t-2: the mirror image
        assert_eq!(
            run("t-2", only_scope(&["trace_id"])).await,
            vec![602, 604, 607]
        );
        // m-2 (mixed group): 605's PER-FIELD verdict governs it (miss →
        // drop) even though its composite also covers the field; 606 (no
        // per-field column) keeps via its composite hit
        assert_eq!(run("m-2", only_scope(&["trace_id"])).await, vec![606, 607]);
        // m-1: 605 per-field hit keeps; 606 composite covered miss drops
        assert_eq!(run("m-1", only_scope(&["trace_id"])).await, vec![605, 607]);
        // absent value: every covered file drops, only the uncovered stays
        assert_eq!(run("t-9", only_scope(&["trace_id"])).await, vec![607]);
        // Composite disabled: the per-field control still prunes, every
        // demoted/uncovered file is no-info kept.
        assert_eq!(
            run("t-1", only_scope(&[])).await,
            vec![601, 603, 604, 606, 607]
        );
    }

    #[tokio::test]
    async fn test_unparseable_key_kept() {
        let files = vec![fk("not-a-files-path", 1234)];
        let c = cond(vec![Condition::Equal("trace_id".into(), "x".into())]);
        let kept = prune(
            "tid",
            "o",
            StreamType::Logs,
            "s",
            files,
            &c,
            vec!["trace_id".to_string()],
            &only_scope(&[]),
            false,
            &HashSet::new(),
        )
        .await;
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn test_footer_shortfall() {
        let total = 10_000u64;
        let mut s = vec![0u8; 64]; // last 8 bytes = footer_len(4) + magic(4)
        // footer fits within the 64-byte suffix (needed = 40 + 8 = 48 <= 64)
        s[56..60].copy_from_slice(&40u32.to_le_bytes());
        assert_eq!(footer_shortfall(&s, total), None);
        // footer bigger than the suffix → re-read footer_len + 8
        s[56..60].copy_from_slice(&5000u32.to_le_bytes());
        assert_eq!(footer_shortfall(&s, total), Some(5008));
        // implausible footer_len (> total) → None, let parse reject it
        s[56..60].copy_from_slice(&20_000u32.to_le_bytes());
        assert_eq!(footer_shortfall(&s, total), None);
        // too short to even hold the trailer → None
        assert_eq!(footer_shortfall(&[0u8; 4], total), None);
    }

    /// A `.bf` whose footer exceeds a small probe must still parse once we
    /// re-read exactly `footer_shortfall` bytes from the tail — the two-step
    /// read that keeps large `.bf`s prunable instead of falling back.
    #[test]
    fn test_large_footer_two_step_parse() {
        // 300 files in one field → footer ≈ 3.6 KB, well over a 256 B probe.
        let mut bb = BloomBuilder::new();
        for fid in 0..300u64 {
            let i = bb.begin_with_blocks(fid, "trace_id", 4);
            bb.insert(i, format!("v-{fid}").as_bytes());
        }
        let blob = BloomWriter::serialize(bb.finish()).unwrap();
        let total = blob.len() as u64;

        // Small probe that does NOT cover the whole footer.
        let probe = 256.min(blob.len());
        let small = &blob[blob.len() - probe..];
        let needed = footer_shortfall(small, total).expect("footer exceeds the small probe");

        // Re-read exactly `needed` trailing bytes and parse — must succeed.
        let big = &blob[blob.len() - needed as usize..];
        let r = BloomReader::parse_suffix(big, total).expect("parse with precise footer suffix");
        assert!(r.column_index("trace_id", 0).is_some());
        assert!(r.column_index("trace_id", 299).is_some());
    }

    /// Stage 1b: files the assembler has not stamped (`bloom_ver = 0`) prune
    /// through the bloom blob in their OWN sidecar — the prod shape of the
    /// open hour (`trace_id` demoted to bloom-only, values in the composite
    /// section). Holder kept, covered misses dropped, IN = OR within the
    /// predicate, index-less and blob-less files kept, scope respected, and
    /// the section table memoized across queries.
    #[tokio::test(flavor = "multi_thread")] // the cache-ladder read path uses block_in_place
    async fn files_without_bf_prune_via_their_own_sidecar_bloom() {
        use std::sync::Arc;

        use arrow::{
            array::{ArrayRef, Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixWriter, VixWriterOptions};

        let sidecar = |salt: &str, opts: VixWriterOptions| -> Vec<u8> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("trace_id", DataType::Utf8, true),
            ]));
            let ids: Vec<String> = (0..64).map(|i| format!("t-{salt}-{i:04}")).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(
                        (0..64i64).map(|i| 1_000 + i).collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(StringArray::from(
                        ids.iter().map(String::as_str).collect::<Vec<_>>(),
                    )) as ArrayRef,
                ],
            )
            .unwrap();
            let source = StringArray::from_iter_values(
                ids.iter().map(|t| format!(r#"{{"trace_id":"{t}"}}"#)),
            );
            let mut writer = VixWriter::new(&schema, opts, false);
            writer
                .push_batch_with_source(&batch, &source, None)
                .unwrap();
            let (_, index) = writer.finish().unwrap();
            index.expect("indexed build emits a sidecar")
        };
        let demoted = || VixWriterOptions {
            bloom_only_field_names: vec!["trace_id".to_string()],
            ..Default::default()
        };
        // a sidecar with NO bloom blob (pre-capability shape): term-indexed
        // trace_id, every bloom source off
        let bloomless = || VixWriterOptions {
            bloom_field_names: Vec::new(),
            bloom_only_field_names: Vec::new(),
            bloom_composite: false,
            ..Default::default()
        };

        let date = "2026/05/08/15";
        let stream = "s-file-probe";
        let dir = format!("files/o/traces/{stream}/{date}");
        let file = |id: i64, name: &str, index_size: usize| {
            let key = format!("{dir}/{name}.vix");
            let mut k = fk(&key, 0);
            k.id = id;
            k.account = infra::storage::get_account("o", &key).unwrap_or_default();
            k.meta.index_size = index_size as i64;
            k
        };
        let a_index = sidecar("a", demoted());
        let b_index = sidecar("b", demoted());
        let c_index = sidecar("c", bloomless());
        let a = file(501, "a", a_index.len());
        let b = file(502, "b", b_index.len());
        let index_less = file(503, "l0-index-off", 0);
        let blob_less = file(504, "pre-capability", c_index.len());
        for (f, index) in [(&a, a_index), (&b, b_index), (&blob_less, c_index)] {
            let sidecar_key = config::vix_sidecar_key(&f.key, 0).unwrap();
            infra::storage::put(&f.account, &sidecar_key, bytes::Bytes::from(index))
                .await
                .expect("local test object store accepts the sidecar");
        }
        let files = vec![a.clone(), b.clone(), index_less.clone(), blob_less.clone()];
        let ids = |kept: &[FileKey]| {
            let mut ids: Vec<i64> = kept.iter().map(|f| f.id).collect();
            ids.sort_unstable();
            ids
        };
        let only_trace_id = only_scope(&["trace_id"]);
        let run = |files: Vec<FileKey>, c: IndexCondition, scope: VixBloomCompositeScope| async move {
            prune(
                "tid",
                "o",
                StreamType::Traces,
                stream,
                files,
                &c,
                Vec::new(),
                &scope,
                false,
                &HashSet::new(),
            )
            .await
        };

        // holder kept; the covered miss drops; no sidecar / no blob stay
        let c = cond(vec![Condition::Equal("trace_id".into(), "t-a-0003".into())]);
        let kept = run(files.clone(), c, only_trace_id.clone()).await;
        assert_eq!(ids(&kept), vec![501, 503, 504], "holder + fail-open files");

        // an absent value: both covered files drop, fail-open files stay
        let c = cond(vec![Condition::Equal(
            "trace_id".into(),
            "t-nowhere".into(),
        )]);
        let kept = run(files.clone(), c, only_trace_id.clone()).await;
        assert_eq!(ids(&kept), vec![503, 504]);

        // IN is OR within the predicate: b holds one of the values
        let c = cond(vec![Condition::In(
            "trace_id".into(),
            vec!["t-b-0001".into(), "t-nowhere".into()],
            false,
        )]);
        let kept = run(files.clone(), c, only_trace_id.clone()).await;
        assert_eq!(ids(&kept), vec![502, 503, 504]);

        // AND across predicates: a second conjunct on a field the file never
        // covered is "no info" and cannot rescue a covered miss
        let c = cond(vec![
            Condition::Equal("trace_id".into(), "t-a-0003".into()),
            Condition::Equal("span_id".into(), "anything".into()),
        ]);
        let kept = run(files.clone(), c, only_scope(&["trace_id", "span_id"])).await;
        assert_eq!(ids(&kept), vec![501, 503, 504]);

        // out of scope: the demoted field is not bloom-decidable, nothing moves
        let c = cond(vec![Condition::Equal(
            "trace_id".into(),
            "t-nowhere".into(),
        )]);
        let kept = run(files.clone(), c, only_scope(&[])).await;
        assert_eq!(kept.len(), 4);

        // the section tables of the opened sidecars are memoized (a, b, and
        // the blob-less sidecar as a negative entry)
        assert!(
            file_probe::probe_cache_len() >= 3,
            "probe cache holds the opened sidecars, len {}",
            file_probe::probe_cache_len()
        );
    }

    /// Regression for the deep-chain stack-overflow class (#14469): a
    /// 5,000-term `x = v_i OR …` chain — the shape UI-generated filters and
    /// DataFusion's small-IN expansion produce — must flatten, round-trip
    /// through the physical expr, and fold into ONE bloom predicate without
    /// recursing a frame per term. Runs on a 256 KiB stack so the
    /// pre-n-ary binary tree would overflow here.
    #[test]
    fn deep_or_chain_flattens_and_folds_without_recursion() {
        use std::sync::Arc;

        use datafusion::{
            arrow::datatypes::DataType,
            logical_expr::Operator,
            physical_expr::expressions::{BinaryExpr, Column, Literal},
            physical_plan::PhysicalExpr,
            scalar::ScalarValue,
        };
        type HashMap = hashbrown::HashMap<String, DataType>;

        let leaf = |i: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("trace_id", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Utf8(Some(format!("v{i}"))))),
            ))
        };
        // left-deep, exactly as DataFusion emits it
        let expr = (1..5_000).fold(leaf(0), |acc, i| {
            Arc::new(BinaryExpr::new(acc, Operator::Or, leaf(i))) as Arc<dyn PhysicalExpr>
        });

        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let index_fields: HashMap = HashMap::new();
                let condition = Condition::from_physical_expr(&expr, &index_fields);
                // the left-deep INPUT tree drops one Arc frame per level —
                // 5,000 frames would overflow this small stack on its own;
                // leaking it keeps the test about OUR recursion only
                std::mem::forget(expr);
                let Condition::Or(items) = &condition else {
                    panic!("expected a flattened Or, got {condition:?}");
                };
                assert_eq!(items.len(), 5_000);
                assert_eq!(items[0], Condition::Equal("trace_id".into(), "v0".into()));
                assert_eq!(
                    items[4_999],
                    Condition::Equal("trace_id".into(), "v4999".into())
                );

                // bloom predicate extraction folds ALL children into one
                // same-field predicate
                let predicate = try_predicate(&condition).expect("same-field Or must fold");
                assert_eq!(predicate.field, "trace_id");
                assert_eq!(predicate.values.len(), 5_000);
                // values are sorted lexicographically ("v0" first, "v999"
                // last), so check membership instead of end positions
                assert!(predicate.values.contains(&"v0".to_string()));
                assert!(predicate.values.contains(&"v4999".to_string()));
                assert_eq!(
                    decidable_field(&condition),
                    Some("trace_id"),
                    "decidable_field must iterate the children too"
                );
            })
            .expect("spawn small-stack thread")
            .join()
            .expect("deep OR chain must not overflow the stack");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn capability_summary_matches_old_group_path() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use infra::bloom::{BloomBuilder, BloomCapabilityCache, GroupMember};

        let composite = vortex_index::bloom::COMPOSITE_BLOOM_FIELD;
        for v2 in [false, true] {
            for with_composite in [false, true] {
                let mut b = BloomBuilder::new();
                let i = b.begin_with_blocks(1, "auto_id", 8);
                b.insert(i, b"hit");
                if with_composite {
                    let ci = b.begin_with_blocks(1, composite, 8);
                    let mut buf = Vec::new();
                    for probe in 0..vortex_index::bloom::COMPOSITE_GUARD_PROBES {
                        let key = vortex_index::bloom::composite_guard_key(
                            "service_name",
                            probe,
                            &mut buf,
                        )
                        .unwrap();
                        b.insert(ci, key);
                    }
                    let key =
                        vortex_index::bloom::composite_value_key("service_name", b"api", &mut buf)
                            .unwrap();
                    b.insert(ci, key);
                }
                let members = vec![
                    GroupMember::new(
                        1,
                        vec![
                            "service_name".into(),
                            "auto_id".into(),
                            "subset_field".into(),
                        ],
                    ),
                    GroupMember::new(2, vec!["service_name".into()]),
                    GroupMember::new(3, vec![]).with_complete(false),
                    GroupMember::new(4, vec!["service_name".into()]),
                ];
                let blob = if v2 {
                    BloomWriter::serialize_v2(&members, b.finish()).unwrap()
                } else {
                    BloomWriter::serialize(b.finish()).unwrap()
                };
                capability_group_case(&blob, v2, with_composite).await;
            }
        }

        async fn capability_group_case(blob: &[u8], v2: bool, composite: bool) {
            let path = format!(
                "files/o/bloom/u4-tests_logs/2026/05/08/16/{}{}.bf",
                u8::from(v2),
                u8::from(composite)
            );
            let account = infra::storage::get_account("o", &path).unwrap_or_default();
            infra::storage::put(&account, &path, bytes::Bytes::copy_from_slice(blob))
                .await
                .unwrap();
            let reader = Arc::new(BloomReader::parse(blob).unwrap());
            let cache = BloomCapabilityCache::new(4096);
            let files: Vec<_> = (1..=5)
                .map(|id| {
                    let mut f = fk("unused", 1);
                    f.id = id;
                    f
                })
                .collect();
            for field in ["service_name", "auto_id", "missing", "subset_field"] {
                // A first query may see only a present member. The summary
                // must still remember presence absence in another member.
                for idxs in [&[0usize][..], &[1, 2, 3, 4][..], &[0, 1, 2, 3, 4][..]] {
                    for policy in [false, true, false] {
                        let predicates = vec![Predicate {
                            field: field.into(),
                            values: vec!["api".into(), "miss".into()],
                            composite_fallback: policy,
                            legacy_admitted: true,
                        }];
                        let old = run_group_with_reader(
                            "u4-old",
                            &account,
                            &path,
                            idxs,
                            &predicates,
                            &files,
                            &reader,
                        )
                        .await;
                        let gets = AtomicUsize::new(0);
                        let new = run_group_with_cache(
                            "u4-new",
                            &account,
                            &path,
                            idxs,
                            &predicates,
                            &files,
                            &cache,
                            async {
                                gets.fetch_add(1, Ordering::Relaxed);
                                Ok(Arc::clone(&reader))
                            },
                        )
                        .await;
                        assert_eq!(
                            capability_kept(&old, idxs, &predicates),
                            capability_kept(&new, idxs, &predicates)
                        );
                        let before_repeat = gets.load(Ordering::Relaxed);
                        let repeat = run_group_with_cache(
                            "u4-repeat",
                            &account,
                            &path,
                            idxs,
                            &predicates,
                            &files,
                            &cache,
                            async {
                                gets.fetch_add(1, Ordering::Relaxed);
                                Ok(Arc::clone(&reader))
                            },
                        )
                        .await;
                        assert_eq!(
                            capability_kept(&old, idxs, &predicates),
                            capability_kept(&repeat, idxs, &predicates)
                        );
                        let cannot = reader
                            .field_capability(field, vortex_index::bloom::COMPOSITE_BLOOM_FIELD)
                            .cannot_prune(policy);
                        assert_eq!(matches!(repeat, GroupResult::NoInfo), cannot);
                        if cannot {
                            assert_eq!(gets.load(Ordering::Relaxed), before_repeat);
                        } else {
                            assert_eq!(gets.load(Ordering::Relaxed), 2);
                        }
                    }
                }
            }
            let predicates = vec![
                Predicate {
                    field: "service_name".into(),
                    values: vec!["api".into()],
                    composite_fallback: false,
                    legacy_admitted: true,
                },
                Predicate {
                    field: "auto_id".into(),
                    values: vec!["miss".into()],
                    composite_fallback: false,
                    legacy_admitted: true,
                },
            ];
            let gets = AtomicUsize::new(0);
            let idxs = &[0, 1, 2, 3, 4];
            let old =
                run_group_with_reader("old", &account, &path, idxs, &predicates, &files, &reader)
                    .await;
            let new = run_group_with_cache(
                "new",
                &account,
                &path,
                idxs,
                &predicates,
                &files,
                &cache,
                async {
                    gets.fetch_add(1, Ordering::Relaxed);
                    Ok(Arc::clone(&reader))
                },
            )
            .await;
            assert_eq!(
                gets.load(Ordering::Relaxed),
                1,
                "one useful predicate must prevent a group skip"
            );
            assert_eq!(
                capability_kept(&old, idxs, &predicates),
                capability_kept(&new, idxs, &predicates)
            );
        }
    }

    fn capability_kept(
        result: &GroupResult,
        idxs: &[usize],
        predicates: &[Predicate],
    ) -> Vec<usize> {
        let outcomes = match result {
            GroupResult::Ok { outcomes, .. } => outcomes,
            GroupResult::NoInfo => return idxs.to_vec(),
            GroupResult::Err(path, error) => panic!("unexpected fetch failure for {path}: {error}"),
        };
        idxs.iter()
            .copied()
            .filter(|fi| {
                predicates.iter().enumerate().all(|(pi, _)| {
                    let hits: Vec<_> = outcomes
                        .iter()
                        .filter(|(f, p, ..)| f == fi && *p == pi)
                        .collect();
                    hits.is_empty() || hits.iter().any(|(_, _, _, hit)| *hit)
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn capability_summary_learns_cached_footer_and_reprobes_after_both_evictions() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use infra::bloom::BloomFooterCache;

        let mut builder = BloomBuilder::new();
        builder.begin_with_blocks(1, "trace_id", 8);
        let blob = BloomWriter::serialize(builder.finish()).unwrap();
        let reader = Arc::new(BloomReader::parse(&blob).unwrap());
        let footers = BloomFooterCache::new(1 + reader.memory_size());
        let cache = BloomCapabilityCache::new(4096);
        let gets = AtomicUsize::new(0);
        let predicates = vec![Predicate {
            field: "service_name".into(),
            values: vec!["api".into()],
            composite_fallback: false,
            legacy_admitted: true,
        }];
        let mut file = fk("unused", 1);
        file.id = 1;
        let files = vec![file];
        let idxs = &[0];
        let old =
            run_group_with_reader("old", "local", "a", idxs, &predicates, &files, &reader).await;
        footers.put("a".into(), Arc::clone(&reader));

        // Learning must also work when no physical footer read occurs.
        let first = run_group_with_cache(
            "cached",
            "local",
            "a",
            idxs,
            &predicates,
            &files,
            &cache,
            async { Ok(footers.get("a").expect("resident footer")) },
        )
        .await;
        assert_eq!(
            capability_kept(&first, idxs, &predicates),
            capability_kept(&old, idxs, &predicates)
        );
        assert!(cache.get("local", "a", "service_name").is_some());
        footers.put("b".into(), Arc::clone(&reader));
        assert!(footers.get("a").is_none());
        let repeat = run_group_with_cache(
            "summary",
            "local",
            "a",
            idxs,
            &predicates,
            &files,
            &cache,
            async {
                gets.fetch_add(1, Ordering::Relaxed);
                Ok(Arc::clone(&reader))
            },
        )
        .await;
        assert!(matches!(repeat, GroupResult::NoInfo));
        assert_eq!(gets.load(Ordering::Relaxed), 0);
        assert_eq!(
            capability_kept(&repeat, idxs, &predicates),
            capability_kept(&old, idxs, &predicates)
        );

        let facts =
            reader.field_capability("service_name", vortex_index::bloom::COMPOSITE_BLOOM_FIELD);
        for index in 0..1000 {
            cache.put("local", &format!("{index}.bf"), "service_name", facts);
        }
        assert!(cache.get("local", "a", "service_name").is_none());
        assert!(footers.get("a").is_none());
        let reprobe = run_group_with_cache(
            "evicted",
            "local",
            "a",
            idxs,
            &predicates,
            &files,
            &cache,
            async {
                assert!(footers.get("a").is_none());
                gets.fetch_add(1, Ordering::Relaxed);
                let parsed = Arc::new(BloomReader::parse(&blob).unwrap());
                footers.put("a".into(), Arc::clone(&parsed));
                Ok(parsed)
            },
        )
        .await;
        assert!(!matches!(reprobe, GroupResult::NoInfo));
        assert_eq!(gets.load(Ordering::Relaxed), 1);
        assert_eq!(
            capability_kept(&reprobe, idxs, &predicates),
            capability_kept(&old, idxs, &predicates)
        );
    }

    #[tokio::test]
    async fn capability_summary_parse_failure_is_not_cached() {
        use infra::bloom::BloomCapabilityCache;
        let cache = BloomCapabilityCache::new(4096);
        let predicates = vec![Predicate {
            field: "service_name".into(),
            values: vec!["api".into()],
            composite_fallback: false,
            legacy_admitted: true,
        }];
        for _ in 0..2 {
            let result =
                run_group_with_cache("u4", "", "bad.bf", &[], &predicates, &[], &cache, async {
                    Err(FetchError::Parse(BloomReader::parse(b"bad").unwrap_err()))
                })
                .await;
            assert!(matches!(result, GroupResult::Err(..)));
            assert!(cache.get("", "bad.bf", "service_name").is_none());
        }
    }

    #[tokio::test]
    async fn resolve_rows_coalesces_multi_value_in_to_whole_section_and_caches_warm() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Build a `.bf` with 4 files and 256 blocks for `session_id` -> section size = 4 * 256 * 32 = 32 KiB.
        let mut b = BloomBuilder::new();
        for fid in 1u64..=4 {
            let idx = b.begin_with_blocks(fid, "session_id", 256);
            b.insert(idx, format!("sid_{fid}").as_bytes());
        }
        let blob = bytes::Bytes::from(BloomWriter::serialize(b.finish()).unwrap());
        let reader = BloomReader::parse(&blob).unwrap();
        assert_eq!(reader.file_size(), blob.len() as u64);
        let sec_range = reader.section_range("session_id").unwrap();
        assert_eq!(sec_range.end - sec_range.start, 4 * 256 * 32);

        let values: Vec<String> = (0..50).map(|i| format!("sid_{i}")).collect();
        let predicates = vec![Predicate {
            field: "session_id".into(),
            values: values.clone(),
            composite_fallback: false,
            legacy_admitted: true,
        }];
        let rows: Vec<RowPlan> = values
            .iter()
            .enumerate()
            .map(|(vi, v)| {
                let (range, hash) = reader.row_range("session_id", v.as_bytes()).unwrap();
                RowPlan {
                    pred_idx: 0,
                    value_idx: Some(vi),
                    range,
                    mask: mask_from_hash(hash),
                    composite_row: false,
                }
            })
            .collect();

        let body_cache = BloomBodyCache::new(4 * 1024 * 1024);
        let fetch_calls = AtomicUsize::new(0);
        let fetched_range_count = AtomicUsize::new(0);

        // 1. Cold run: 50 values coalesce into ONE contiguous whole-section fetch.
        let cold = resolve_rows_with_cache(
            "default",
            "files/default/bloom/default_logs/2026/12/08/10/100.bf",
            &reader,
            &predicates,
            &rows,
            &body_cache,
            16 * 1024,
            |ranges| {
                fetch_calls.fetch_add(1, Ordering::Relaxed);
                fetched_range_count.fetch_add(ranges.len(), Ordering::Relaxed);
                let blob = blob.clone();
                async move {
                    assert_eq!(ranges.len(), 1, "expected 1 coalesced whole-section fetch");
                    assert_eq!(ranges[0], sec_range);
                    Ok(ranges
                        .into_iter()
                        .map(|r| blob.slice(r.start as usize..r.end as usize))
                        .collect())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(cold.len(), 50);
        assert_eq!(fetch_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetched_range_count.load(Ordering::Relaxed), 1);
        for (r, got) in rows.iter().zip(&cold) {
            assert_eq!(*got, blob.slice(r.range.start as usize..r.range.end as usize));
        }

        // 2. Warm run with COMPLETELY NEW values in the same section: 0 storage fetches!
        let new_values: Vec<String> = (100..150).map(|i| format!("sid_{i}")).collect();
        let new_rows: Vec<RowPlan> = new_values
            .iter()
            .enumerate()
            .map(|(vi, v)| {
                let (range, hash) = reader.row_range("session_id", v.as_bytes()).unwrap();
                RowPlan {
                    pred_idx: 0,
                    value_idx: Some(vi),
                    range,
                    mask: mask_from_hash(hash),
                    composite_row: false,
                }
            })
            .collect();
        let warm = resolve_rows_with_cache(
            "default",
            "files/default/bloom/default_logs/2026/12/08/10/100.bf",
            &reader,
            &predicates,
            &new_rows,
            &body_cache,
            16 * 1024,
            |_ranges| async { panic!("warm whole-section hit must not call fetch_ranges") },
        )
        .await
        .unwrap();
        assert_eq!(warm.len(), 50);
        for (r, got) in new_rows.iter().zip(&warm) {
            assert_eq!(*got, blob.slice(r.range.start as usize..r.range.end as usize));
        }
    }

    #[tokio::test]
    async fn resolve_rows_keeps_single_row_for_sparse_probe_on_large_section_and_caches_row() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 8 files * 4096 blocks * 32 B = 1 MiB section: 1 sparse value (16 KiB block << 512 KiB)
        // must fetch ONLY the 1 single row (256 B), NOT the whole 1 MiB section.
        let mut b = BloomBuilder::new();
        for fid in 1u64..=8 {
            let idx = b.begin_with_blocks(fid, "user.id", 4096);
            b.insert(idx, format!("u_{fid}").as_bytes());
        }
        let blob = bytes::Bytes::from(BloomWriter::serialize(b.finish()).unwrap());
        let reader = BloomReader::parse(&blob).unwrap();
        let (range, hash) = reader.row_range("user.id", b"u_1").unwrap();
        assert_eq!(range.end - range.start, 8 * 32);

        let predicates = vec![Predicate {
            field: "user.id".into(),
            values: vec!["u_1".into()],
            composite_fallback: false,
            legacy_admitted: true,
        }];
        let rows = vec![RowPlan {
            pred_idx: 0,
            value_idx: Some(0),
            range: range.clone(),
            mask: mask_from_hash(hash),
            composite_row: false,
        }];

        let body_cache = BloomBodyCache::new(4 * 1024 * 1024);
        let calls = AtomicUsize::new(0);
        let cold = resolve_rows_with_cache(
            "default",
            "files/default/bloom/default_logs/2026/12/08/10/200.bf",
            &reader,
            &predicates,
            &rows,
            &body_cache,
            16 * 1024,
            |ranges| {
                calls.fetch_add(1, Ordering::Relaxed);
                let blob = blob.clone();
                let expected = range.clone();
                async move {
                    assert_eq!(ranges, vec![expected]);
                    Ok(ranges
                        .into_iter()
                        .map(|r| blob.slice(r.start as usize..r.end as usize))
                        .collect())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(cold[0], blob.slice(range.start as usize..range.end as usize));

        // Warm repeat of the same single value hits the per-row cache with 0 storage I/O.
        let warm = resolve_rows_with_cache(
            "default",
            "files/default/bloom/default_logs/2026/12/08/10/200.bf",
            &reader,
            &predicates,
            &rows,
            &body_cache,
            16 * 1024,
            |_ranges| async { panic!("warm single-row hit must not call fetch_ranges") },
        )
        .await
        .unwrap();
        assert_eq!(warm, cold);
    }
}
