// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Follower-side native Format Version 4 Partial Aggregation pushdown (`V4PartialAggExec`).
//!
//! Rewrites eligible `AggregateExec(mode=Partial)` over `DataSourceExec(VixCoreSource)` (and
//! `DataSourceExec` branches under `UnionExec`) into [`V4PartialAggExec`], which executes
//! page-level `Constant` / `DictUtf8` / 2-key dict-pair aggregation directly inside
//! `vortex_index::VixDocsV4::partial_aggregate_into`.
//!
//! Safety & compatibility guarantees:
//! - Strict fail-closed eligibility: verifies exact output `Schema` column counts and Arrow
//!   `DataType`s against `AggregateExec.schema()`, declines `GROUPING SETS`, `DISTINCT`, `FILTER
//!   (WHERE ...)`, ordered aggregates, `limit`, and any unrecognized UDAF/expression.
//! - Transparent per-file fallback: any legacy `.vix v3` file, non-complete absent column, or
//!   type-evolved file inside a mixed partition is seamlessly executed through the original
//!   `AggregateExec(mode=Partial)` scoped to just those fallback files and appended to the
//!   partition's partial-state stream.

use std::{collections::HashMap, fmt, sync::Arc, time::Instant};

use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
        RecordBatch, StringBuilder, StringViewBuilder, UInt32Builder, UInt64Builder,
    },
    datatypes::{DataType, SchemaRef},
};
use datafusion::{
    common::{
        Result,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    datasource::{
        listing::PartitionedFile,
        physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder},
        source::DataSourceExec,
    },
    error::DataFusionError,
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::Operator,
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
        aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy},
        execution_plan::{Boundedness, EmissionType},
        expressions::{BinaryExpr, CaseExpr, CastExpr, Column, LikeExpr, Literal},
        filter::{FilterExec, FilterExecBuilder},
        metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
        projection::ProjectionExec,
        repartition::RepartitionExec,
        stream::RecordBatchStreamAdapter,
        union::UnionExec,
    },
    scalar::ScalarValue,
};
use datafusion_functions_aggregate_common::tdigest::TDigest;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{GetOptions, ObjectStore};
use tokio_stream::wrappers::ReceiverStream;
use vortex_index::{
    BoundValue, ColumnBound, V4AggColState, V4AggExprSpec, V4AggOutcome, V4AggQuery, V4AggTable,
    V4F64Sink, V4GroupKeyKind, V4GroupKeySpec, V4KeyVal, V4ScalarKind, VixDocs, VixDocsV4,
    VixV4StrPredicate,
};

use super::{
    udaf::shared_percentile::{self, SharedPercentiles},
    vix_format::{
        MIN_PAGES_PER_V4_SLICE, VixCoreSource, VixScanSelection, VixV4ScanSlice,
        compute_v4_slice_page_range, docs_range_source, error_text_is_not_found,
        file_provably_skippable, get_cached_v4_docs, put_cached_v4_docs, spawn_stale_row_cleanup,
        stale_row_cleanup_key,
    },
    vortex_support::VORTEX_RUNTIME,
};
use crate::vix::source::{FetchStats, ReadOperation, VixReadMode, vix_read_mode};

const MIN_BYTES_PER_V4_SLICE: u64 = 2 * 1024 * 1024;

#[derive(Clone)]
enum CoalescedOpen {
    V4(Arc<vortex_index::VixDocsV4Shared>),
    NonV4,
    NotFound,
}

type SharedOpenMap =
    Arc<parking_lot::Mutex<HashMap<(String, u64), Arc<parking_lot::Mutex<Option<CoalescedOpen>>>>>>;

#[cfg(test)]
pub fn push_v4_partial_agg(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    push_v4_partial_agg_with_options(plan, None, true)
}

/// Rewrite eligible partial aggregates over `VixCoreSource` into `V4PartialAggExec`,
/// using an explicit DataFusion `target_partitions` budget so single/few-file v4 scans
/// can split across cores even when no `RoundRobinBatch` sits below `AggregateExec(Partial)`.
pub fn push_v4_partial_agg_with_target_partitions(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    push_v4_partial_agg_with_options(plan, Some(target_partitions), true)
}

fn push_v4_partial_agg_with_options(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: Option<usize>,
    enable_v4_slicing: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let transformed = plan.transform_up(|node| {
        let Some(agg) = node.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(node));
        };
        if !is_agg_candidate(agg) {
            return Ok(Transformed::no(node));
        }

        let (top_proj, after_top_proj) =
            if let Some(proj) = agg.input().downcast_ref::<ProjectionExec>() {
                (Some(proj), proj.input())
            } else {
                (None, agg.input())
            };
        if let Some(rewritten) = try_rewrite_single_input(
            agg,
            after_top_proj,
            top_proj,
            target_partitions,
            enable_v4_slicing,
        )? {
            return Ok(Transformed::yes(rewritten));
        }

        if let Some(union_exec) = after_top_proj.downcast_ref::<UnionExec>()
            && union_exec.children().len() >= 2
        {
            let mut any_rewritten = false;
            let mut new_children: Vec<Arc<dyn ExecutionPlan>> =
                Vec::with_capacity(union_exec.children().len());
            for child in union_exec.children() {
                if let Some(rewritten_child) = try_rewrite_single_input(
                    agg,
                    child,
                    top_proj,
                    target_partitions,
                    enable_v4_slicing,
                )? {
                    new_children.push(rewritten_child);
                    any_rewritten = true;
                } else {
                    let agg_input: Arc<dyn ExecutionPlan> = if let Some(proj) = top_proj {
                        Arc::new(ProjectionExec::try_new(
                            proj.expr().to_vec(),
                            Arc::clone(child),
                        )?)
                    } else {
                        Arc::clone(child)
                    };
                    let input_schema = agg_input.schema();
                    let wrapped = AggregateExec::try_new(
                        AggregateMode::Partial,
                        agg.group_expr().clone(),
                        agg.aggr_expr().to_vec(),
                        agg.filter_expr().to_vec(),
                        agg_input,
                        input_schema,
                    )?;
                    new_children.push(Arc::new(wrapped));
                }
            }
            if any_rewritten {
                let new_union = UnionExec::try_new(new_children)?;
                return Ok(Transformed::yes(new_union));
            }
        }

        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}

fn is_agg_candidate(agg: &AggregateExec) -> bool {
    *agg.mode() == AggregateMode::Partial
        && agg.group_expr().is_single()
        && agg.group_expr().expr().len() <= 4
        && !agg.aggr_expr().is_empty()
        && agg.fetch().is_none()
        && agg.filter_expr().iter().all(Option::is_none)
        && agg.aggr_expr().iter().all(|e| e.order_bys().is_empty())
}

#[derive(Debug, Clone)]
enum ScanColOrigin {
    Direct { name: String, dt: DataType },
    CastToF64 { name: String, src_dt: DataType },
    EqStr { name: String, lit: String },
    Unsupported,
}

fn is_numeric_dt(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

fn is_signed_int_dt(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn is_unsigned_int_dt(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    )
}

fn is_utf8_dt(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

fn try_rewrite_single_input(
    agg: &AggregateExec,
    input: &Arc<dyn ExecutionPlan>,
    top_proj: Option<&ProjectionExec>,
    target_partitions: Option<usize>,
    enable_v4_slicing: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let (proj_opt, after_proj) = if top_proj.is_some() {
        (top_proj, input)
    } else if let Some(proj) = input.downcast_ref::<ProjectionExec>() {
        (Some(proj), proj.input())
    } else {
        (None, input)
    };
    let (filter_opt, round_robin_parts, leaf) =
        if let Some(filter) = after_proj.downcast_ref::<FilterExec>() {
            if let Some(repart) = filter.input().downcast_ref::<RepartitionExec>()
                && let Partitioning::RoundRobinBatch(n) = repart.partitioning()
            {
                (Some(filter), Some(*n), repart.input())
            } else {
                (Some(filter), None, filter.input())
            }
        } else if let Some(repart) = after_proj.downcast_ref::<RepartitionExec>()
            && let Partitioning::RoundRobinBatch(n) = repart.partitioning()
        {
            if let Some(filter) = repart.input().downcast_ref::<FilterExec>() {
                (Some(filter), Some(*n), filter.input())
            } else {
                (None, Some(*n), repart.input())
            }
        } else {
            (None, None, after_proj)
        };
    let Some(dse) = leaf.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let slice_budget = if !enable_v4_slicing {
        None
    } else if let Some(n) = round_robin_parts {
        Some(n)
    } else if let Some(tp) = target_partitions
        && agg.properties().output_partitioning().partition_count() > 1
    {
        Some(tp)
    } else {
        None
    };
    let Some(exec) = try_build_v4_partial_agg(agg, dse, filter_opt, proj_opt, slice_budget)? else {
        return Ok(None);
    };
    let produced_parts = exec.properties().output_partitioning().partition_count();
    let exec_arc: Arc<dyn ExecutionPlan> = Arc::new(exec);
    if let Some(n) = round_robin_parts {
        if produced_parts == n {
            Ok(Some(exec_arc))
        } else {
            let repart = RepartitionExec::try_new(exec_arc, Partitioning::RoundRobinBatch(n))?;
            Ok(Some(Arc::new(repart)))
        }
    } else {
        Ok(Some(exec_arc))
    }
}

fn resolve_proj_expr(
    expr: &dyn PhysicalExpr,
    lookup: &dyn Fn(&Column) -> Option<ScanColOrigin>,
) -> ScanColOrigin {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return lookup(col).unwrap_or(ScanColOrigin::Unsupported);
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
        && let Some(col) = cast.expr().downcast_ref::<Column>()
        && let Some(origin) = lookup(col)
    {
        match origin {
            ScanColOrigin::Direct { name, dt }
                if cast.cast_type() == &DataType::Float64 && is_numeric_dt(&dt) =>
            {
                return ScanColOrigin::CastToF64 { name, src_dt: dt };
            }
            ScanColOrigin::CastToF64 { name, src_dt } if cast.cast_type() == &DataType::Float64 => {
                return ScanColOrigin::CastToF64 { name, src_dt };
            }
            ScanColOrigin::Direct { name, dt }
                if is_utf8_dt(cast.cast_type()) && is_utf8_dt(&dt) =>
            {
                return ScanColOrigin::Direct {
                    name,
                    dt: cast.cast_type().clone(),
                };
            }
            _ => {}
        }
    }
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && *bin.op() == Operator::Eq
    {
        let pair = if let Some(lit) = bin.right().downcast_ref::<Literal>()
            && let Some(s) = scalar_as_str(lit.value())
        {
            Some((bin.left(), s))
        } else if let Some(lit) = bin.left().downcast_ref::<Literal>()
            && let Some(s) = scalar_as_str(lit.value())
        {
            Some((bin.right(), s))
        } else {
            None
        };
        if let Some((col_expr, lit_str)) = pair {
            let col_opt = col_expr.downcast_ref::<Column>().or_else(|| {
                col_expr
                    .downcast_ref::<CastExpr>()
                    .filter(|c| is_utf8_dt(c.cast_type()))
                    .and_then(|c| c.expr().downcast_ref::<Column>())
            });
            if let Some(col) = col_opt
                && let Some(ScanColOrigin::Direct { name, dt }) = lookup(col)
                && is_utf8_dt(&dt)
            {
                return ScanColOrigin::EqStr {
                    name,
                    lit: lit_str.to_string(),
                };
            }
        }
    }
    ScanColOrigin::Unsupported
}

fn resolve_scan_outputs(source: &VixCoreSource) -> Vec<ScanColOrigin> {
    let file_schema = source.file_schema();
    let lookup = |col: &Column| {
        file_schema
            .field_with_name(col.name())
            .ok()
            .map(|f| ScanColOrigin::Direct {
                name: col.name().to_string(),
                dt: f.data_type().clone(),
            })
    };
    source
        .projection_exprs()
        .iter()
        .map(|pe| resolve_proj_expr(pe.expr.as_ref(), &lookup))
        .collect()
}

fn resolve_expr_to_scan_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    scan_cols: &'a [ScanColOrigin],
) -> Option<(&'a ScanColOrigin, Option<DataType>)> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return scan_cols.get(col.index()).map(|o| (o, None));
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
        && let Some(col) = cast.expr().downcast_ref::<Column>()
    {
        return scan_cols
            .get(col.index())
            .map(|o| (o, Some(cast.cast_type().clone())));
    }
    None
}

fn scalar_as_str(sv: &ScalarValue) -> Option<&str> {
    match sv {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::Utf8View(Some(s))
        | ScalarValue::LargeUtf8(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn scalar_as_i64(sv: &ScalarValue) -> Option<i64> {
    match sv {
        ScalarValue::Int64(Some(v)) => Some(*v),
        ScalarValue::Int32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int8(Some(v)) => Some(i64::from(*v)),
        _ => None,
    }
}

fn match_case_eq_str(
    expr: &Arc<dyn PhysicalExpr>,
    scan_cols: &[ScanColOrigin],
) -> Option<V4AggExprSpec> {
    let case = expr.downcast_ref::<CaseExpr>()?;
    if case.when_then_expr().len() != 1 {
        return None;
    }
    let (when_expr, then_expr) = &case.when_then_expr()[0];
    let then_lit = then_expr.downcast_ref::<Literal>()?;
    let then_val = scalar_as_i64(then_lit.value())?;

    let else_val = match case.else_expr() {
        None => None,
        Some(e) => {
            let lit = e.downcast_ref::<Literal>()?;
            if lit.value().is_null() {
                None
            } else {
                Some(scalar_as_i64(lit.value())?)
            }
        }
    };

    let (col_expr, lit_str) = if let Some(base_expr) = case.expr() {
        let when_lit = when_expr.downcast_ref::<Literal>()?;
        (base_expr, scalar_as_str(when_lit.value())?)
    } else if let Some(col) = when_expr.downcast_ref::<Column>()
        && let Some(ScanColOrigin::EqStr { name, lit }) = scan_cols.get(col.index())
    {
        return Some(V4AggExprSpec::SumCaseEqStr {
            col: name.clone(),
            lit: lit.clone(),
            then_val,
            else_val,
        });
    } else {
        let bin = when_expr.downcast_ref::<BinaryExpr>()?;
        if *bin.op() != Operator::Eq {
            return None;
        }
        if let Some(lit) = bin.right().downcast_ref::<Literal>()
            && let Some(s) = scalar_as_str(lit.value())
        {
            (bin.left(), s)
        } else if let Some(lit) = bin.left().downcast_ref::<Literal>()
            && let Some(s) = scalar_as_str(lit.value())
        {
            (bin.right(), s)
        } else {
            return None;
        }
    };

    let (origin, cast_dt) = resolve_expr_to_scan_col(col_expr, scan_cols)?;
    if let Some(dt) = cast_dt
        && !is_utf8_dt(&dt)
    {
        return None;
    }
    match origin {
        ScanColOrigin::Direct { name, dt } if is_utf8_dt(dt) => Some(V4AggExprSpec::SumCaseEqStr {
            col: name.clone(),
            lit: lit_str.to_string(),
            then_val,
            else_val,
        }),
        _ => None,
    }
}

#[derive(Debug, Clone)]
struct LoweredAggSpec {
    keys: Vec<V4GroupKeySpec>,
    key_out_types: Vec<DataType>,
    aggs: Vec<V4AggExprSpec>,
    agg_state_types: Vec<Vec<DataType>>,
    tdigest_max_centroids: Vec<Option<usize>>,
}

fn split_v4_file_groups(
    file_scan_config: &FileScanConfig,
    target_partitions: usize,
) -> FileScanConfig {
    if target_partitions <= 1 || vix_read_mode() != VixReadMode::Ranged {
        return file_scan_config.clone();
    }
    let files: Vec<PartitionedFile> = file_scan_config
        .file_groups
        .iter()
        .flat_map(|g| g.files().iter().cloned())
        .collect();
    if files.is_empty() || files.len() >= target_partitions {
        return file_scan_config.clone();
    }
    if files
        .iter()
        .any(|f| f.extensions.get::<VixV4ScanSlice>().is_some())
    {
        return file_scan_config.clone();
    }

    let mut cached_pages: Vec<Option<usize>> = Vec::with_capacity(files.len());
    let mut max_slices: Vec<usize> = Vec::with_capacity(files.len());
    for file in &files {
        let location = &file.object_meta.location;
        let size = file.object_meta.size;
        let cleanup_key = stale_row_cleanup_key(location);
        let (_, fmt_key) = super::storage::format_location(location);
        let cache_key = cleanup_key.unwrap_or_else(|| fmt_key.as_ref().to_string());
        let bytes_cap = usize::try_from(size / MIN_BYTES_PER_V4_SLICE)
            .unwrap_or(target_partitions)
            .max(1);
        let pages_opt = get_cached_v4_docs(&cache_key, size).map(|s| s.page_count());
        let pages_cap = pages_opt
            .map(|p| (p / MIN_PAGES_PER_V4_SLICE).max(1))
            .unwrap_or(target_partitions);
        cached_pages.push(pages_opt);
        max_slices.push(bytes_cap.min(pages_cap).clamp(1, target_partitions));
    }

    let mut alloc: Vec<usize> = vec![1; files.len()];
    let mut remaining = target_partitions.saturating_sub(files.len());
    while remaining > 0 {
        let best = (0..files.len())
            .filter(|&i| alloc[i] < max_slices[i])
            .max_by(|&a, &b| {
                let lhs = u128::from(files[a].object_meta.size) * (alloc[b] as u128);
                let rhs = u128::from(files[b].object_meta.size) * (alloc[a] as u128);
                lhs.cmp(&rhs).then_with(|| b.cmp(&a))
            });
        let Some(idx) = best else {
            break;
        };
        alloc[idx] += 1;
        remaining -= 1;
    }

    if alloc.iter().all(|&k| k == 1) {
        return file_scan_config.clone();
    }

    let mut new_groups: Vec<FileGroup> = Vec::with_capacity(alloc.iter().sum());
    for (i, file) in files.into_iter().enumerate() {
        let k = alloc[i];
        if k <= 1 {
            new_groups.push(FileGroup::new(vec![file]));
            continue;
        }
        let pages_opt = cached_pages[i];
        for s in 0..k {
            let mut sliced = file.clone();
            let page_range = pages_opt.map(|p| compute_v4_slice_page_range(p, s, k));
            sliced.extensions.insert(VixV4ScanSlice {
                page_range,
                logical_slice: Some((s, k)),
            });
            new_groups.push(FileGroup::new(vec![sliced]));
        }
    }

    FileScanConfigBuilder::from(file_scan_config.clone())
        .with_file_groups(new_groups)
        .build()
}

fn collect_preload_col_names<'a>(
    lowered: &'a LoweredAggSpec,
    timestamp_filter: Option<(i64, i64)>,
    column_bounds: &'a [vortex_index::ColumnBound],
    str_predicates: &'a [vortex_index::VixV4StrPredicate],
) -> Vec<&'a str> {
    let mut cols: Vec<&'a str> = Vec::new();
    let mut push_unique = |name: &'a str| {
        if !cols.contains(&name) {
            cols.push(name);
        }
    };
    if timestamp_filter.is_some() {
        push_unique(vortex_index::TIMESTAMP_COL_NAME);
    }
    for k in &lowered.keys {
        push_unique(k.column.as_str());
    }
    for a in &lowered.aggs {
        match a {
            V4AggExprSpec::CountAll => {}
            V4AggExprSpec::CountCol { col }
            | V4AggExprSpec::SumI64 { col }
            | V4AggExprSpec::SumU64 { col }
            | V4AggExprSpec::SumF64 { col }
            | V4AggExprSpec::AvgF64 { col }
            | V4AggExprSpec::Min { col, .. }
            | V4AggExprSpec::Max { col, .. }
            | V4AggExprSpec::SumCaseEqStr { col, .. }
            | V4AggExprSpec::CollectF64 { col } => push_unique(col.as_str()),
        }
    }
    for b in column_bounds {
        push_unique(b.column.as_str());
    }
    for sp in str_predicates {
        push_unique(sp.column.as_str());
    }
    cols
}

fn clear_v4_slice_range(mut file: PartitionedFile) -> PartitionedFile {
    if file.extensions.get::<VixV4ScanSlice>().is_some() {
        file.extensions.insert(VixV4ScanSlice::default());
    }
    file
}

/// Extract a 100%-exact native `(ColumnBound, VixV4StrPredicate)` representation
/// of `filter.predicate()` over `base_scan_cols`. Returns `None` on ANY conjunct
/// that cannot be proven 100% equivalent so `FilterExec` is never dropped unsafely.
fn extract_exact_v4_filter(
    predicate: &Arc<dyn PhysicalExpr>,
    base_scan_cols: &[ScanColOrigin],
) -> Option<(Vec<ColumnBound>, Vec<VixV4StrPredicate>)> {
    let mut bounds = Vec::new();
    let mut str_preds = Vec::new();
    if !extract_exact_conjunct(predicate, base_scan_cols, &mut bounds, &mut str_preds) {
        return None;
    }
    Some((bounds, str_preds))
}

fn resolve_plain_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    base_scan_cols: &'a [ScanColOrigin],
) -> Option<(&'a str, &'a DataType)> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        if let Some(ScanColOrigin::Direct { name, dt }) = base_scan_cols.get(col.index()) {
            return Some((name.as_str(), dt));
        }
        return None;
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
        && is_utf8_dt(cast.cast_type())
        && let Some(col) = cast.expr().downcast_ref::<Column>()
        && let Some(ScanColOrigin::Direct { name, dt }) = base_scan_cols.get(col.index())
        && is_utf8_dt(dt)
    {
        return Some((name.as_str(), dt));
    }
    None
}

fn exact_literal_for_dtype(val: &ScalarValue, dt: &DataType) -> Option<BoundValue> {
    match (val, dt) {
        (ScalarValue::Int64(Some(v)), DataType::Int64) => Some(BoundValue::I64(*v)),
        (ScalarValue::Int32(Some(v)), DataType::Int32 | DataType::Int64) => {
            Some(BoundValue::I64(i64::from(*v)))
        }
        (ScalarValue::Int64(Some(v)), DataType::Int32) if i32::try_from(*v).is_ok() => {
            Some(BoundValue::I64(*v))
        }
        (ScalarValue::UInt64(Some(v)), DataType::UInt64) => Some(BoundValue::U64(*v)),
        (ScalarValue::UInt32(Some(v)), DataType::UInt32 | DataType::UInt64) => {
            Some(BoundValue::U64(u64::from(*v)))
        }
        (ScalarValue::UInt64(Some(v)), DataType::UInt32) if u32::try_from(*v).is_ok() => {
            Some(BoundValue::U64(*v))
        }
        (ScalarValue::Float64(Some(v)), DataType::Float64) if v.is_finite() => {
            Some(BoundValue::F64(*v))
        }
        (
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => Some(BoundValue::Str(s.clone())),
        _ => None,
    }
}

fn extract_exact_conjunct(
    predicate: &Arc<dyn PhysicalExpr>,
    base_scan_cols: &[ScanColOrigin],
    bounds: &mut Vec<ColumnBound>,
    str_preds: &mut Vec<VixV4StrPredicate>,
) -> bool {
    if let Some(bin) = predicate.downcast_ref::<BinaryExpr>() {
        if *bin.op() == Operator::And {
            return extract_exact_conjunct(bin.left(), base_scan_cols, bounds, str_preds)
                && extract_exact_conjunct(bin.right(), base_scan_cols, bounds, str_preds);
        }
        let (col_expr, lit, op) = if let Some(l) = bin.right().downcast_ref::<Literal>() {
            (bin.left(), l, *bin.op())
        } else if let Some(l) = bin.left().downcast_ref::<Literal>() {
            let flipped = match bin.op() {
                Operator::Gt => Operator::Lt,
                Operator::GtEq => Operator::LtEq,
                Operator::Lt => Operator::Gt,
                Operator::LtEq => Operator::GtEq,
                Operator::Eq => Operator::Eq,
                _ => return false,
            };
            (bin.right(), l, flipped)
        } else {
            return false;
        };
        if !matches!(
            op,
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) || lit.value().is_null()
        {
            return false;
        }
        let Some((col_name, col_dt)) = resolve_plain_col(col_expr, base_scan_cols) else {
            return false;
        };
        let Some(bv) = exact_literal_for_dtype(lit.value(), col_dt) else {
            return false;
        };
        let b = match op {
            Operator::Eq => ColumnBound {
                column: col_name.to_string(),
                min: Some((bv.clone(), true)),
                max: Some((bv, true)),
            },
            Operator::Gt => ColumnBound {
                column: col_name.to_string(),
                min: Some((bv, false)),
                max: None,
            },
            Operator::GtEq => ColumnBound {
                column: col_name.to_string(),
                min: Some((bv, true)),
                max: None,
            },
            Operator::Lt => ColumnBound {
                column: col_name.to_string(),
                min: None,
                max: Some((bv, false)),
            },
            Operator::LtEq => ColumnBound {
                column: col_name.to_string(),
                min: None,
                max: Some((bv, true)),
            },
            _ => return false,
        };
        bounds.push(b);
        return true;
    }

    if let Some(like) = predicate.downcast_ref::<LikeExpr>() {
        if like.negated() {
            return false;
        }
        let Some((col_name, col_dt)) = resolve_plain_col(like.expr(), base_scan_cols) else {
            return false;
        };
        if !is_utf8_dt(col_dt) {
            return false;
        }
        let Some(lit) = like.pattern().downcast_ref::<Literal>() else {
            return false;
        };
        let Some(pat) = scalar_as_str(lit.value()) else {
            return false;
        };
        let has_wild = |s: &str| s.contains(['%', '_', '\\']);
        // Exact substring: `%needle%` with no inner wildcards or escapes.
        if let Some(inner) = pat.strip_prefix('%').and_then(|s| s.strip_suffix('%'))
            && !inner.is_empty()
            && !has_wild(inner)
        {
            str_preds.push(VixV4StrPredicate::substring(
                col_name,
                inner,
                like.case_insensitive(),
            ));
            return true;
        }
        // Exact case-sensitive prefix: `prefix%` with no wildcards or escapes.
        if !like.case_insensitive()
            && let Some(prefix) = pat.strip_suffix('%')
            && !prefix.is_empty()
            && !has_wild(prefix)
            && let Some(upper) = crate::index::pruning::prefix_upper_bound(prefix)
        {
            bounds.push(ColumnBound {
                column: col_name.to_string(),
                min: Some((BoundValue::Str(prefix.to_string()), true)),
                max: Some((BoundValue::Str(upper), false)),
            });
            return true;
        }
        // Exact literal match: no wildcards, case-sensitive.
        if !like.case_insensitive() && !has_wild(pat) {
            bounds.push(ColumnBound {
                column: col_name.to_string(),
                min: Some((BoundValue::Str(pat.to_string()), true)),
                max: Some((BoundValue::Str(pat.to_string()), true)),
            });
            return true;
        }
        return false;
    }

    if let Some(sfn) = predicate.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>() {
        let fn_name = sfn.name().to_ascii_lowercase();
        let args = sfn.args();
        if args.len() != 2 {
            return false;
        }
        let Some((col_name, col_dt)) = resolve_plain_col(&args[0], base_scan_cols) else {
            return false;
        };
        if !is_utf8_dt(col_dt) {
            return false;
        }
        let Some(lit) = args[1].downcast_ref::<Literal>() else {
            return false;
        };
        let Some(arg_str) = scalar_as_str(lit.value()) else {
            return false;
        };
        match fn_name.as_str() {
            "str_match" | "str_match_ignore_case" => {
                if arg_str.is_empty() {
                    return false;
                }
                let ci = fn_name == "str_match_ignore_case";
                if ci && arg_str.to_lowercase() != arg_str.to_ascii_lowercase() {
                    return false;
                }
                str_preds.push(VixV4StrPredicate::substring(col_name, arg_str, ci));
                return true;
            }
            "re_match" | "re_not_match" => {
                let Some(re) =
                    crate::datafusion::udf::regexp_udf::compile_re_match_pattern(arg_str)
                else {
                    return false;
                };
                str_preds.push(VixV4StrPredicate::regex(
                    col_name,
                    arg_str,
                    re,
                    fn_name == "re_not_match",
                ));
                return true;
            }
            _ => return false,
        }
    }

    false
}

fn try_build_v4_partial_agg(
    agg: &AggregateExec,
    dse: &DataSourceExec,
    filter_opt: Option<&FilterExec>,
    proj_opt: Option<&ProjectionExec>,
    slice_budget: Option<usize>,
) -> Result<Option<V4PartialAggExec>> {
    let Some(file_scan_config) = dse.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    let file_source_any: &dyn std::any::Any = file_scan_config.file_source.as_ref();
    let Some(source) = file_source_any.downcast_ref::<VixCoreSource>() else {
        return Ok(None);
    };
    if source.has_late_source_predicate() || !file_scan_config.table_partition_cols().is_empty() {
        return Ok(None);
    }
    if file_scan_config
        .file_groups
        .iter()
        .all(|g| g.files().is_empty())
    {
        return Ok(None);
    }

    let base_scan_cols = resolve_scan_outputs(source);
    let (extra_column_bounds, extra_str_predicates, after_filter_cols) = if let Some(filter) =
        filter_opt
    {
        if filter.fetch().is_some() {
            return Ok(None);
        }
        let Some((eb, esp)) = extract_exact_v4_filter(filter.predicate(), &base_scan_cols) else {
            return Ok(None);
        };
        let cols = if let Some(fproj) = filter.projection() {
            fproj
                .iter()
                .map(|&idx| {
                    base_scan_cols
                        .get(idx)
                        .cloned()
                        .unwrap_or(ScanColOrigin::Unsupported)
                })
                .collect()
        } else {
            base_scan_cols
        };
        (eb, esp, cols)
    } else {
        (Vec::new(), Vec::new(), base_scan_cols)
    };
    let scan_cols: Vec<ScanColOrigin> = if let Some(proj) = proj_opt {
        let lookup = |col: &Column| after_filter_cols.get(col.index()).cloned();
        proj.expr()
            .iter()
            .map(|pe| resolve_proj_expr(pe.expr.as_ref(), &lookup))
            .collect()
    } else {
        after_filter_cols
    };
    let out_schema = agg.schema();

    let mut keys = Vec::with_capacity(agg.group_expr().expr().len());
    let mut key_out_types = Vec::with_capacity(agg.group_expr().expr().len());
    for (k_idx, (g_expr, _name)) in agg.group_expr().expr().iter().enumerate() {
        let Some((origin, cast_dt)) = resolve_expr_to_scan_col(g_expr, &scan_cols) else {
            return Ok(None);
        };
        let out_dt = out_schema.field(k_idx).data_type().clone();
        let (col_name, kind) = match origin {
            ScanColOrigin::Direct { name, dt } => {
                if let Some(cdt) = &cast_dt {
                    if !(is_utf8_dt(dt) && is_utf8_dt(cdt)) {
                        return Ok(None);
                    }
                }
                let kind = match &out_dt {
                    DataType::Utf8 | DataType::Utf8View if is_utf8_dt(dt) => V4GroupKeyKind::Utf8,
                    DataType::Int64 if is_signed_int_dt(dt) => V4GroupKeyKind::I64,
                    DataType::Int32 if *dt == DataType::Int32 => V4GroupKeyKind::I32,
                    DataType::UInt64 if is_unsigned_int_dt(dt) => V4GroupKeyKind::U64,
                    DataType::UInt32 if *dt == DataType::UInt32 => V4GroupKeyKind::U32,
                    DataType::Boolean if *dt == DataType::Boolean => V4GroupKeyKind::Bool,
                    _ => return Ok(None),
                };
                (name.clone(), kind)
            }
            _ => return Ok(None),
        };
        keys.push(V4GroupKeySpec {
            column: col_name,
            kind,
        });
        key_out_types.push(out_dt);
    }

    let mut aggs = Vec::with_capacity(agg.aggr_expr().len());
    let mut agg_state_types: Vec<Vec<DataType>> = Vec::with_capacity(agg.aggr_expr().len());
    let mut tdigest_max_centroids: Vec<Option<usize>> = Vec::with_capacity(agg.aggr_expr().len());
    let mut col_cursor = keys.len();

    for aggr_expr in agg.aggr_expr() {
        if aggr_expr.is_distinct() || !aggr_expr.order_bys().is_empty() {
            return Ok(None);
        }
        let state_fields = aggr_expr.state_fields()?;
        if col_cursor + state_fields.len() > out_schema.fields().len() {
            return Ok(None);
        }
        let mut st_types = Vec::with_capacity(state_fields.len());
        for (i, sf) in state_fields.iter().enumerate() {
            let out_f = out_schema.field(col_cursor + i);
            if out_f.data_type() != sf.data_type() {
                return Ok(None);
            }
            st_types.push(sf.data_type().clone());
        }
        col_cursor += state_fields.len();

        let fn_name = aggr_expr.fun().name().to_ascii_lowercase();
        let args = aggr_expr.expressions();
        let mut max_centroids = None;

        let spec = match fn_name.as_str() {
            "count" => {
                if st_types.as_slice() != [DataType::Int64] || args.len() != 1 {
                    return Ok(None);
                }
                if let Some(lit) = args[0].downcast_ref::<Literal>() {
                    if lit.value().is_null() {
                        return Ok(None);
                    }
                    V4AggExprSpec::CountAll
                } else if let Some((ScanColOrigin::Direct { name, dt }, cast_dt)) =
                    resolve_expr_to_scan_col(&args[0], &scan_cols)
                {
                    if let Some(cdt) = &cast_dt
                        && !(is_utf8_dt(dt) && is_utf8_dt(cdt))
                    {
                        return Ok(None);
                    }
                    V4AggExprSpec::CountCol { col: name.clone() }
                } else {
                    return Ok(None);
                }
            }
            "sum" => {
                if st_types.len() != 1 || args.len() != 1 {
                    return Ok(None);
                }
                if let Some(case_spec) = match_case_eq_str(&args[0], &scan_cols) {
                    if st_types[0] != DataType::Int64 {
                        return Ok(None);
                    }
                    case_spec
                } else if let Some((origin, cast_dt)) =
                    resolve_expr_to_scan_col(&args[0], &scan_cols)
                {
                    match (&st_types[0], origin) {
                        (DataType::Int64, ScanColOrigin::Direct { name, dt })
                            if is_signed_int_dt(dt)
                                && cast_dt
                                    .as_ref()
                                    .is_none_or(|c| *c == DataType::Int64 || c == dt) =>
                        {
                            V4AggExprSpec::SumI64 { col: name.clone() }
                        }
                        (DataType::UInt64, ScanColOrigin::Direct { name, dt })
                            if is_unsigned_int_dt(dt)
                                && cast_dt
                                    .as_ref()
                                    .is_none_or(|c| *c == DataType::UInt64 || c == dt) =>
                        {
                            V4AggExprSpec::SumU64 { col: name.clone() }
                        }
                        (DataType::Float64, ScanColOrigin::Direct { name, dt })
                            if is_numeric_dt(dt)
                                && cast_dt
                                    .as_ref()
                                    .is_none_or(|c| *c == DataType::Float64 || c == dt) =>
                        {
                            V4AggExprSpec::SumF64 { col: name.clone() }
                        }
                        (DataType::Float64, ScanColOrigin::CastToF64 { name, src_dt })
                            if is_numeric_dt(src_dt)
                                && cast_dt.as_ref().is_none_or(|c| *c == DataType::Float64) =>
                        {
                            V4AggExprSpec::SumF64 { col: name.clone() }
                        }
                        _ => return Ok(None),
                    }
                } else {
                    return Ok(None);
                }
            }
            "avg" => {
                if st_types.as_slice() != [DataType::UInt64, DataType::Float64] || args.len() != 1 {
                    return Ok(None);
                }
                let Some((origin, cast_dt)) = resolve_expr_to_scan_col(&args[0], &scan_cols) else {
                    return Ok(None);
                };
                match origin {
                    ScanColOrigin::Direct { name, dt }
                        if is_numeric_dt(dt)
                            && cast_dt
                                .as_ref()
                                .is_none_or(|c| *c == DataType::Float64 || c == dt) =>
                    {
                        V4AggExprSpec::AvgF64 { col: name.clone() }
                    }
                    ScanColOrigin::CastToF64 { name, src_dt }
                        if is_numeric_dt(src_dt)
                            && cast_dt.as_ref().is_none_or(|c| *c == DataType::Float64) =>
                    {
                        V4AggExprSpec::AvgF64 { col: name.clone() }
                    }
                    _ => return Ok(None),
                }
            }
            "min" | "max" => {
                if st_types.len() != 1 || args.len() != 1 {
                    return Ok(None);
                }
                let Some((ScanColOrigin::Direct { name, dt }, cast_dt)) =
                    resolve_expr_to_scan_col(&args[0], &scan_cols)
                else {
                    return Ok(None);
                };
                if let Some(cdt) = &cast_dt {
                    if !(is_utf8_dt(dt) && is_utf8_dt(cdt)) {
                        return Ok(None);
                    }
                }
                let kind = match &st_types[0] {
                    DataType::Int64 if is_signed_int_dt(dt) => V4ScalarKind::I64,
                    DataType::Int32 if *dt == DataType::Int32 => V4ScalarKind::I32,
                    DataType::UInt64 if is_unsigned_int_dt(dt) => V4ScalarKind::U64,
                    DataType::UInt32 if *dt == DataType::UInt32 => V4ScalarKind::U32,
                    DataType::Float64 if matches!(dt, DataType::Float64 | DataType::Float32) => {
                        V4ScalarKind::F64
                    }
                    DataType::Float32 if *dt == DataType::Float32 => V4ScalarKind::F32,
                    DataType::Utf8 | DataType::Utf8View if is_utf8_dt(dt) => V4ScalarKind::Utf8,
                    _ => return Ok(None),
                };
                if fn_name == "min" {
                    V4AggExprSpec::Min {
                        col: name.clone(),
                        kind,
                    }
                } else {
                    V4AggExprSpec::Max {
                        col: name.clone(),
                        kind,
                    }
                }
            }
            shared_percentile::NAME => {
                let inner_any: &dyn std::any::Any = aggr_expr.fun().inner().as_ref();
                let Some(sp) = inner_any.downcast_ref::<SharedPercentiles>() else {
                    return Ok(None);
                };
                if st_types.len() != 6
                    || st_types[0] != DataType::UInt64
                    || st_types[1] != DataType::Float64
                    || st_types[2] != DataType::Float64
                    || st_types[3] != DataType::Float64
                    || st_types[4] != DataType::Float64
                    || !matches!(&st_types[5], DataType::List(f) if f.data_type() == &DataType::Float64)
                    || args.len() != 1
                {
                    return Ok(None);
                }
                let Some((origin, cast_dt)) = resolve_expr_to_scan_col(&args[0], &scan_cols) else {
                    return Ok(None);
                };
                let col_name = match origin {
                    ScanColOrigin::Direct { name, dt }
                        if is_numeric_dt(dt)
                            && cast_dt
                                .as_ref()
                                .is_none_or(|c| *c == DataType::Float64 || c == dt) =>
                    {
                        name.clone()
                    }
                    ScanColOrigin::CastToF64 { name, src_dt }
                        if is_numeric_dt(src_dt)
                            && cast_dt.as_ref().is_none_or(|c| *c == DataType::Float64) =>
                    {
                        name.clone()
                    }
                    _ => return Ok(None),
                };
                max_centroids = Some(sp.max_centroids());
                V4AggExprSpec::CollectF64 { col: col_name }
            }
            _ => return Ok(None),
        };

        aggs.push(spec);
        agg_state_types.push(st_types);
        tdigest_max_centroids.push(max_centroids);
    }

    if col_cursor != out_schema.fields().len() {
        return Ok(None);
    }

    let lowered = Arc::new(LoweredAggSpec {
        keys,
        key_out_types,
        aggs,
        agg_state_types,
        tdigest_max_centroids,
    });

    let effective_scan_config = match slice_budget {
        Some(tp) => split_v4_file_groups(file_scan_config, tp),
        None => file_scan_config.clone(),
    };
    let num_partitions = effective_scan_config.file_groups.len();
    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(&out_schema)),
        Partitioning::UnknownPartitioning(num_partitions),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    Ok(Some(V4PartialAggExec {
        file_scan_config: effective_scan_config,
        vix_source: source.clone(),
        lowered,
        extra_column_bounds,
        extra_str_predicates,
        fallback_filter: filter_opt.map(|f| {
            (
                Arc::clone(f.predicate()),
                f.projection().as_ref().map(|p| p.to_vec()),
            )
        }),
        fallback_projection: proj_opt.map(|p| p.expr().to_vec()),
        fallback_group_by: agg.group_expr().clone(),
        fallback_aggr_expr: agg.aggr_expr().to_vec(),
        fallback_filter_expr: agg.filter_expr().to_vec(),
        fallback_input_schema: proj_opt.map_or_else(
            || filter_opt.map_or_else(|| dse.schema(), |f| f.schema()),
            |p| p.schema(),
        ),
        schema: out_schema,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
        shared_opens: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    }))
}

struct TDigestF64Sink {
    slots: Vec<Option<TDigestSlot>>,
}

struct TDigestSlot {
    max_centroids: usize,
    digests: Vec<TDigest>,
    bufs: Vec<Vec<f64>>,
    total_buffered: usize,
}

const PER_GROUP_FLUSH_LEN: usize = 16_384;
const PARTITION_MAX_BUFFERED: usize = 131_072;
const MAX_GROUPS_BEFORE_EARLY_EMIT: usize = 32_768;

impl TDigestSlot {
    fn new(max_centroids: usize) -> Self {
        Self {
            max_centroids,
            digests: Vec::new(),
            bufs: Vec::new(),
            total_buffered: 0,
        }
    }

    #[inline]
    fn ensure_group(&mut self, gid: usize) {
        if self.digests.len() <= gid {
            let mc = self.max_centroids;
            self.digests.resize_with(gid + 1, || TDigest::new(mc));
            self.bufs.resize_with(gid + 1, Vec::new);
        }
    }

    fn flush_group(&mut self, gid: usize) {
        let buf = &mut self.bufs[gid];
        if buf.is_empty() {
            return;
        }
        self.total_buffered -= buf.len();
        buf.sort_unstable_by(f64::total_cmp);
        self.digests[gid] = self.digests[gid].merge_sorted_f64(buf);
        buf.clear();
    }

    fn flush_all(&mut self) {
        for gid in 0..self.bufs.len() {
            if !self.bufs[gid].is_empty() {
                self.flush_group(gid);
            }
        }
    }

    fn take_states(&mut self, num_groups: usize) -> Result<Vec<ArrayRef>> {
        if self.digests.len() < num_groups {
            let mc = self.max_centroids;
            self.digests.resize_with(num_groups, || TDigest::new(mc));
            self.bufs.resize_with(num_groups, Vec::new);
        }
        self.flush_all();
        let states = shared_percentile::digest_states(self.digests.iter())?;
        self.clear();
        Ok(states)
    }

    fn clear(&mut self) {
        self.digests.clear();
        self.digests.shrink_to_fit();
        self.bufs.clear();
        self.bufs.shrink_to_fit();
        self.total_buffered = 0;
    }

    fn estimated_bytes(&self) -> usize {
        let digest_bytes: usize = self.digests.iter().map(TDigest::size).sum();
        let buf_bytes: usize = self
            .bufs
            .iter()
            .map(|b| b.capacity() * std::mem::size_of::<f64>())
            .sum();
        digest_bytes + buf_bytes + self.bufs.capacity() * std::mem::size_of::<Vec<f64>>()
    }
}

impl TDigestF64Sink {
    fn new(max_centroids_per_agg: &[Option<usize>]) -> Self {
        Self {
            slots: max_centroids_per_agg
                .iter()
                .map(|mc| mc.map(TDigestSlot::new))
                .collect(),
        }
    }

    fn take_slot_states(&mut self, agg_idx: usize, num_groups: usize) -> Result<Vec<ArrayRef>> {
        let slot = self.slots[agg_idx]
            .as_mut()
            .ok_or_else(|| DataFusionError::Internal("missing TDigest slot".into()))?;
        slot.take_states(num_groups)
    }

    fn clear(&mut self) {
        for slot in self.slots.iter_mut().flatten() {
            slot.clear();
        }
    }

    fn estimated_bytes(&self) -> usize {
        self.slots
            .iter()
            .flatten()
            .map(TDigestSlot::estimated_bytes)
            .sum()
    }
}

impl V4F64Sink for TDigestF64Sink {
    #[inline]
    fn on_new_group(&mut self, group_id: usize) {
        for slot in self.slots.iter_mut().flatten() {
            slot.ensure_group(group_id);
        }
    }

    #[inline]
    fn push_value(&mut self, agg_idx: usize, group_id: usize, value: f64) {
        if let Some(slot) = &mut self.slots[agg_idx] {
            slot.ensure_group(group_id);
            slot.bufs[group_id].push(value);
            slot.total_buffered += 1;
            if slot.bufs[group_id].len() >= PER_GROUP_FLUSH_LEN {
                slot.flush_group(group_id);
            } else if slot.total_buffered >= PARTITION_MAX_BUFFERED {
                slot.flush_all();
            }
        }
    }

    #[inline]
    fn push_slice(&mut self, agg_idx: usize, group_id: usize, values: &[f64]) {
        if values.is_empty() {
            return;
        }
        if let Some(slot) = &mut self.slots[agg_idx] {
            slot.ensure_group(group_id);
            slot.bufs[group_id].extend_from_slice(values);
            slot.total_buffered += values.len();
            if slot.bufs[group_id].len() >= PER_GROUP_FLUSH_LEN {
                slot.flush_group(group_id);
            } else if slot.total_buffered >= PARTITION_MAX_BUFFERED {
                slot.flush_all();
            }
        }
    }
}

fn build_partial_batch(
    schema: &SchemaRef,
    lowered: &LoweredAggSpec,
    table: &V4AggTable,
    tdigest_sink: &mut TDigestF64Sink,
) -> Result<Option<RecordBatch>> {
    let n = table.num_groups;
    if n == 0 {
        return Ok(None);
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for (k_idx, out_dt) in lowered.key_out_types.iter().enumerate() {
        let vals = &table.key_cols[k_idx];
        let arr: ArrayRef = match out_dt {
            DataType::Utf8View => {
                let mut b = StringViewBuilder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::Str(s) => b.append_value(s.as_ref()),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (Utf8View)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Utf8 => {
                let mut b = StringBuilder::with_capacity(n, n * 16);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::Str(s) => b.append_value(s.as_ref()),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (Utf8)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::I64(x) => b.append_value(*x),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (Int64)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Int32 => {
                let mut b = Int32Builder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::I64(x) => b.append_value(*x as i32),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (Int32)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::UInt64 => {
                let mut b = UInt64Builder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::U64(x) => b.append_value(*x),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (UInt64)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::UInt32 => {
                let mut b = UInt32Builder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::U64(x) => b.append_value(*x as u32),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (UInt32)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(n);
                for v in vals {
                    match v {
                        V4KeyVal::Null => b.append_null(),
                        V4KeyVal::Bool(x) => b.append_value(*x),
                        _ => {
                            return Err(DataFusionError::Internal(
                                "v4 agg key type mismatch (Boolean)".into(),
                            ));
                        }
                    }
                }
                Arc::new(b.finish())
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "v4 agg unsupported key out type {other}"
                )));
            }
        };
        columns.push(arr);
    }

    for (agg_idx, state) in table.agg_cols.iter().enumerate() {
        let st_types = &lowered.agg_state_types[agg_idx];
        match state {
            V4AggColState::Count(counts) => {
                let mut b = Int64Builder::with_capacity(n);
                for &c in counts {
                    b.append_value(c as i64);
                }
                columns.push(Arc::new(b.finish()));
            }
            V4AggColState::SumI64(vals) | V4AggColState::MinMaxI64(vals) => match &st_types[0] {
                DataType::Int64 => {
                    let mut b = Int64Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v);
                    }
                    columns.push(Arc::new(b.finish()));
                }
                DataType::Int32 => {
                    let mut b = Int32Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v.map(|x| x as i32));
                    }
                    columns.push(Arc::new(b.finish()));
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "v4 agg unexpected i64 state type {other}"
                    )));
                }
            },
            V4AggColState::SumU64(vals) | V4AggColState::MinMaxU64(vals) => match &st_types[0] {
                DataType::UInt64 => {
                    let mut b = UInt64Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v);
                    }
                    columns.push(Arc::new(b.finish()));
                }
                DataType::UInt32 => {
                    let mut b = UInt32Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v.map(|x| x as u32));
                    }
                    columns.push(Arc::new(b.finish()));
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "v4 agg unexpected u64 state type {other}"
                    )));
                }
            },
            V4AggColState::SumF64(vals) | V4AggColState::MinMaxF64(vals) => match &st_types[0] {
                DataType::Float64 => {
                    let mut b = Float64Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v);
                    }
                    columns.push(Arc::new(b.finish()));
                }
                DataType::Float32 => {
                    let mut b = Float32Builder::with_capacity(n);
                    for &v in vals {
                        b.append_option(v.map(|x| x as f32));
                    }
                    columns.push(Arc::new(b.finish()));
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "v4 agg unexpected f64 state type {other}"
                    )));
                }
            },
            V4AggColState::AvgF64 { counts, sums } => {
                let mut cb = UInt64Builder::with_capacity(n);
                let mut sb = Float64Builder::with_capacity(n);
                for (&c, &s) in counts.iter().zip(sums.iter()) {
                    if c == 0 {
                        cb.append_null();
                        sb.append_null();
                    } else {
                        cb.append_value(c);
                        sb.append_value(s);
                    }
                }
                columns.push(Arc::new(cb.finish()));
                columns.push(Arc::new(sb.finish()));
            }
            V4AggColState::MinMaxStr(vals) => match &st_types[0] {
                DataType::Utf8View => {
                    let mut b = StringViewBuilder::with_capacity(n);
                    for v in vals {
                        b.append_option(v.as_deref());
                    }
                    columns.push(Arc::new(b.finish()));
                }
                DataType::Utf8 => {
                    let mut b = StringBuilder::with_capacity(n, n * 16);
                    for v in vals {
                        b.append_option(v.as_deref());
                    }
                    columns.push(Arc::new(b.finish()));
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "v4 agg unexpected str state type {other}"
                    )));
                }
            },
            V4AggColState::CollectF64 => {
                let state_cols = tdigest_sink.take_slot_states(agg_idx, n)?;
                columns.extend(state_cols);
            }
        }
    }

    Ok(Some(RecordBatch::try_new(Arc::clone(schema), columns)?))
}

struct V4AggReadOp {
    io: Arc<ReadOperation>,
}

impl vortex_index::VixReadOperation for V4AggReadOp {
    fn is_cancelled(&self) -> bool {
        self.io.is_cancelled()
    }
}

/// Follower physical execution plan performing native `v4` dict/constant page-level Partial
/// Aggregation with transparent per-file fallback to standard `AggregateExec`.
pub struct V4PartialAggExec {
    file_scan_config: FileScanConfig,
    vix_source: VixCoreSource,
    lowered: Arc<LoweredAggSpec>,
    extra_column_bounds: Vec<ColumnBound>,
    extra_str_predicates: Vec<VixV4StrPredicate>,
    fallback_filter: Option<(Arc<dyn PhysicalExpr>, Option<Vec<usize>>)>,
    fallback_projection: Option<Vec<datafusion::physical_expr::projection::ProjectionExpr>>,
    fallback_group_by: PhysicalGroupBy,
    fallback_aggr_expr: Vec<Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>>,
    fallback_filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    fallback_input_schema: SchemaRef,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    shared_opens: SharedOpenMap,
}

impl fmt::Debug for V4PartialAggExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("V4PartialAggExec")
            .field("keys", &self.lowered.keys)
            .field("aggs", &self.lowered.aggs)
            .field("partitions", &self.file_scan_config.file_groups.len())
            .finish()
    }
}

impl DisplayAs for V4PartialAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let total_files: usize = self
            .file_scan_config
            .file_groups
            .iter()
            .map(|g| g.files().len())
            .sum();
        let key_names: Vec<&str> = self
            .lowered
            .keys
            .iter()
            .map(|k| k.column.as_str())
            .collect();
        write!(
            f,
            "V4PartialAggExec: gby={key_names:?}, aggs={}, files={total_files}, partitions={}",
            self.lowered.aggs.len(),
            self.file_scan_config.file_groups.len()
        )
    }
}

impl ExecutionPlan for V4PartialAggExec {
    fn name(&self) -> &str {
        "V4PartialAggExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "V4PartialAggExec takes no children".into(),
            ));
        }
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let files: Vec<PartitionedFile> = self
            .file_scan_config
            .file_groups
            .get(partition)
            .map(|g| g.files().to_vec())
            .unwrap_or_default();

        let schema = Arc::clone(&self.schema);
        if files.is_empty() {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::empty(),
            )));
        }

        let object_store: Arc<dyn ObjectStore> = context
            .runtime_env()
            .object_store(&self.file_scan_config.object_store_url)?;
        let lowered = Arc::clone(&self.lowered);
        let timestamp_filter = self.vix_source.timestamp_filter();
        let mut column_bounds = self.vix_source.column_bounds().to_vec();
        for b in &self.extra_column_bounds {
            if !column_bounds.contains(b) {
                column_bounds.push(b.clone());
            }
        }
        let null_rejected_columns = self.vix_source.null_rejected_columns().to_vec();
        let mut source_str_predicates = self.vix_source.str_predicates().to_vec();
        for sp in &self.extra_str_predicates {
            if !source_str_predicates
                .iter()
                .any(|p| p.is_same_predicate(sp))
            {
                source_str_predicates.push(sp.clone());
            }
        }
        let batch_size = self.vix_source.batch_size_or_default();

        let metrics = self.metrics.clone();
        let shared_opens = Arc::clone(&self.shared_opens);
        let fallback_scan_config = self.file_scan_config.clone();
        let fallback_filter = self.fallback_filter.clone();
        let fallback_projection = self.fallback_projection.clone();
        let fallback_group_by = self.fallback_group_by.clone();
        let fallback_aggr_expr = self.fallback_aggr_expr.clone();
        let fallback_filter_expr = self.fallback_filter_expr.clone();
        let fallback_input_schema = Arc::clone(&self.fallback_input_schema);
        let out_schema = Arc::clone(&self.schema);

        let fut_stream = stream::once(async move {
            let output_rows = MetricBuilder::new(&metrics).output_rows(partition);
            let elapsed_compute = MetricBuilder::new(&metrics).elapsed_compute(partition);
            let v4_files_accel = MetricBuilder::new(&metrics).counter("v4_files_accelerated", partition);
            let v4_files_fb = MetricBuilder::new(&metrics).counter("v4_files_fallback", partition);
            let v4_files_skip = MetricBuilder::new(&metrics).counter("v4_files_skipped", partition);
            let tokio_handle = tokio::runtime::Handle::try_current().ok();
            let mut reservation: MemoryReservation =
                MemoryConsumer::new(format!("V4PartialAggExec[p{partition}]"))
                    .register(context.memory_pool());

            let io_stats = Arc::new(FetchStats::for_source(
                metrics.clone(),
                partition,
                format!("v4_partial_agg_p{partition}"),
            ));
            let io_operation = ReadOperation::new(Arc::clone(&io_stats), None);
            let _op_owner = io_operation.owner_guard();
            let vix_op = Arc::new(V4AggReadOp {
                io: Arc::clone(&io_operation),
            });

            enum PreparedFile {
                Ranged {
                    file: PartitionedFile,
                    cache_key: String,
                    cleanup_key: Option<String>,
                    source: Arc<dyn vortex_index::VixRangeSource>,
                },
                Whole {
                    file: PartitionedFile,
                    bytes: bytes::Bytes,
                },
            }

            let mut prepared = Vec::with_capacity(files.len());
            for file in files {
                let location = file.object_meta.location.clone();
                let cleanup_key = stale_row_cleanup_key(&location);
                let (_, fmt_key) = super::storage::format_location(&location);
                let cache_key = cleanup_key
                    .clone()
                    .unwrap_or_else(|| fmt_key.as_ref().to_string());
                if let Some(source) = docs_range_source(&object_store, &file.object_meta, true) {
                    let bound = io_operation.run(|| source.for_current_operation().unwrap_or(source));
                    prepared.push(PreparedFile::Ranged {
                        file,
                        cache_key,
                        cleanup_key,
                        source: bound,
                    });
                } else {
                    let get_res = object_store
                        .get_opts(&location, GetOptions::default())
                        .await;
                    let bytes = match get_res {
                        Ok(r) => r.bytes().await.map_err(DataFusionError::from)?,
                        Err(e @ object_store::Error::NotFound { .. }) if cleanup_key.is_some() => {
                            log::warn!(
                                "v4 partial agg: object {location} is gone (deleted externally): degrading to empty ({e})"
                            );
                            if let Some(key) = cleanup_key {
                                spawn_stale_row_cleanup(tokio_handle.as_ref(), key);
                            }
                            continue;
                        }
                        Err(e) => return Err(DataFusionError::from(e)),
                    };
                    prepared.push(PreparedFile::Whole { file, bytes });
                }
            }

            let lowered_clone = Arc::clone(&lowered);
            let out_schema_clone = Arc::clone(&out_schema);
            let handle_clone = tokio_handle.clone();
            let io_op_clone = Arc::clone(&io_operation);
            let vix_op_clone = Arc::clone(&vix_op);
            let accel_c = v4_files_accel.clone();
            let fb_c = v4_files_fb.clone();
            let skip_c = v4_files_skip.clone();
            let elapsed_c = elapsed_compute.clone();

            let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch>>(2);
            let (fb_tx, fb_rx) = tokio::sync::oneshot::channel::<Vec<PartitionedFile>>();
            let rows_metric_bg = output_rows.clone();

            let producer = VORTEX_RUNTIME.spawn_blocking(move || {
                let started = Instant::now();
                let run_res: Result<Vec<PartitionedFile>> = io_op_clone.run(|| {
                    vortex_index::with_read_operation(vix_op_clone, || {
                        let mut table = V4AggTable::new(&lowered_clone.keys, &lowered_clone.aggs);
                        let mut tdigest_sink =
                            TDigestF64Sink::new(&lowered_clone.tdigest_max_centroids);
                        let mut fallback_files: Vec<PartitionedFile> = Vec::new();

                        let emit_table = |table: &mut V4AggTable,
                                          sink: &mut TDigestF64Sink,
                                          resv: &mut MemoryReservation|
                         -> Result<()> {
                            if let Some(full) = build_partial_batch(
                                &out_schema_clone,
                                &lowered_clone,
                                table,
                                sink,
                            )? {
                                let mut off = 0usize;
                                while off < full.num_rows() {
                                    let len = (full.num_rows() - off).min(batch_size);
                                    let slice = full.slice(off, len);
                                    rows_metric_bg.add(slice.num_rows());
                                    if tx.blocking_send(Ok(slice)).is_err() {
                                        table.clear();
                                        sink.clear();
                                        resv.resize(0);
                                        return Ok(());
                                    }
                                    off += len;
                                }
                            }
                            table.clear();
                            sink.clear();
                            resv.resize(0);
                            Ok(())
                        };

                        for item in prepared {
                            if tx.is_closed() {
                                break;
                            }
                            let is_primary_slice = match &item {
                                PreparedFile::Ranged { file, .. }
                                | PreparedFile::Whole { file, .. } => file
                                    .extensions
                                    .get::<VixV4ScanSlice>()
                                    .is_none_or(VixV4ScanSlice::is_primary_slice),
                            };
                            let (file, cleanup_key, docs_res) = match item {
                                PreparedFile::Ranged {
                                    file,
                                    cache_key,
                                    cleanup_key,
                                    source,
                                } => {
                                    let v4_slice_opt = file.extensions.get::<VixV4ScanSlice>();
                                    let is_sliced = v4_slice_opt.is_some_and(|s| {
                                        s.logical_slice.is_some_and(|(_, n)| n > 1)
                                    });
                                    let size = file.object_meta.size;
                                    let opened = if let Some(shared) =
                                        get_cached_v4_docs(&cache_key, size)
                                    {
                                        Some(Ok(VixDocs::from_v4(Arc::new(
                                            VixDocsV4::from_shared(shared, source),
                                        ))))
                                    } else if is_sliced {
                                        let file_lock = {
                                            let mut map = shared_opens.lock();
                                            Arc::clone(
                                                map.entry((cache_key.clone(), size))
                                                    .or_insert_with(|| {
                                                        Arc::new(parking_lot::Mutex::new(None))
                                                    }),
                                            )
                                        };
                                        let mut slot = file_lock.lock();
                                        if tx.is_closed() {
                                            break;
                                        }
                                        match slot.as_ref() {
                                            Some(CoalescedOpen::V4(shared)) => Some(Ok(
                                                VixDocs::from_v4(Arc::new(
                                                    VixDocsV4::from_shared(
                                                        Arc::clone(shared),
                                                        source,
                                                    ),
                                                )),
                                            )),
                                            Some(CoalescedOpen::NonV4) => {
                                                if is_primary_slice {
                                                    None
                                                } else {
                                                    continue;
                                                }
                                            }
                                            Some(CoalescedOpen::NotFound) => {
                                                continue;
                                            }
                                            None => {
                                                if let Some(shared) =
                                                    get_cached_v4_docs(&cache_key, size)
                                                {
                                                    *slot = Some(CoalescedOpen::V4(Arc::clone(
                                                        &shared,
                                                    )));
                                                    Some(Ok(VixDocs::from_v4(Arc::new(
                                                        VixDocsV4::from_shared(shared, source),
                                                    ))))
                                                } else {
                                                    let o = VixDocs::open_ranged(source);
                                                    match o {
                                                        Ok(d) => {
                                                            if let Some(v4) = d.as_v4() {
                                                                let skippable =
                                                                    file_provably_skippable(
                                                                        &d,
                                                                        timestamp_filter,
                                                                        &column_bounds,
                                                                        &null_rejected_columns,
                                                                    )
                                                                    .is_some();
                                                                if !skippable {
                                                                    let preload_cols =
                                                                        collect_preload_col_names(
                                                                            &lowered_clone,
                                                                            timestamp_filter,
                                                                            &column_bounds,
                                                                            &source_str_predicates,
                                                                        );
                                                                    let _ = v4
                                                                        .preload_columns_by_name(
                                                                            &preload_cols,
                                                                        );
                                                                }
                                                                let sh = v4.shared();
                                                                put_cached_v4_docs(
                                                                    cache_key,
                                                                    size,
                                                                    Arc::clone(&sh),
                                                                );
                                                                *slot =
                                                                    Some(CoalescedOpen::V4(sh));
                                                            } else {
                                                                *slot = Some(CoalescedOpen::NonV4);
                                                            }
                                                            Some(Ok(d))
                                                        }
                                                        Err(e)
                                                            if cleanup_key.is_some()
                                                                && error_text_is_not_found(
                                                                    &format!("{e:#}"),
                                                                ) =>
                                                        {
                                                            log::warn!(
                                                                "v4 partial agg: object {} is gone (deleted externally): degrading to empty ({e:#})",
                                                                file.object_meta.location
                                                            );
                                                            if let Some(key) = cleanup_key {
                                                                spawn_stale_row_cleanup(
                                                                    handle_clone.as_ref(),
                                                                    key,
                                                                );
                                                            }
                                                            *slot = Some(CoalescedOpen::NotFound);
                                                            continue;
                                                        }
                                                        Err(e) => Some(Err(e)),
                                                    }
                                                }
                                            }
                                        }
                                    } else {
                                        let o = VixDocs::open_ranged(source);
                                        if let Ok(ref d) = o
                                            && let Some(v4) = d.as_v4()
                                        {
                                            put_cached_v4_docs(cache_key, size, v4.shared());
                                        }
                                        Some(o)
                                    };
                                    (file, cleanup_key, opened)
                                }
                                PreparedFile::Whole { file, bytes } => {
                                    let opened = VixDocs::open(bytes);
                                    (file, None, Some(opened))
                                }
                            };

                            let Some(docs_res) = docs_res else {
                                fb_c.add(1);
                                fallback_files.push(clear_v4_slice_range(file));
                                continue;
                            };

                            let docs = match docs_res {
                                Ok(d) => d,
                                Err(e)
                                    if cleanup_key.is_some()
                                        && error_text_is_not_found(&format!("{e:#}")) =>
                                {
                                    log::warn!(
                                        "v4 partial agg: object {} is gone (deleted externally): degrading to empty ({e:#})",
                                        file.object_meta.location
                                    );
                                    if is_primary_slice
                                        && let Some(key) = cleanup_key
                                    {
                                        spawn_stale_row_cleanup(handle_clone.as_ref(), key);
                                    }
                                    continue;
                                }
                                Err(e) => {
                                    return Err(DataFusionError::Execution(format!(
                                        "v4 partial agg open {}: {e:#}",
                                        file.object_meta.location
                                    )));
                                }
                            };

                            if file_provably_skippable(
                                &docs,
                                timestamp_filter,
                                &column_bounds,
                                &null_rejected_columns,
                            )
                            .is_some()
                            {
                                skip_c.add(1);
                                continue;
                            }

                            let Some(v4) = docs.as_v4() else {
                                if is_primary_slice {
                                    fb_c.add(1);
                                    fallback_files.push(clear_v4_slice_range(file));
                                }
                                continue;
                            };

                            let v4_slice = file.extensions.get::<VixV4ScanSlice>();
                            let selection = file
                                .extensions
                                .get::<VixScanSelection>()
                                .and_then(|s| s.row_ids.as_ref());
                            if selection.is_some_and(|b| b.is_empty()) {
                                skip_c.add(1);
                                continue;
                            }
                            let sel_vec: Option<Vec<u64>> = selection
                                .map(|bits| bits.to_roaring_treemap().iter().collect());

                            let page_range = v4_slice
                                .map_or(0..v4.page_count(), |s| {
                                    s.resolve_page_range(v4.page_count())
                                });
                            if page_range.is_empty() {
                                continue;
                            }

                            let query = V4AggQuery {
                                keys: &lowered_clone.keys,
                                aggs: &lowered_clone.aggs,
                                page_range,
                                timestamp_filter,
                                column_bounds: &column_bounds,
                                str_predicates: &source_str_predicates,
                                selection: sel_vec.as_deref(),
                            };
                            let mut hook_err: Option<DataFusionError> = None;
                            let mut on_page =
                                |tbl: &mut V4AggTable, sink: &mut TDigestF64Sink| -> vortex_index::Result<()> {
                                    let total_bytes = tbl.estimated_bytes() + sink.estimated_bytes();
                                    let pool_err = reservation.try_resize(total_bytes).err();
                                    let should_flush = tbl.num_groups >= MAX_GROUPS_BEFORE_EARLY_EMIT
                                        || pool_err.is_some();
                                    if should_flush {
                                        if let Some(pe) = pool_err
                                            && total_bytes <= 64 * 1024
                                        {
                                            hook_err = Some(pe);
                                            return Err(vortex_index::VixError::Cancelled);
                                        }
                                        if let Err(e) = emit_table(tbl, sink, &mut reservation) {
                                            hook_err = Some(e);
                                            return Err(vortex_index::VixError::Cancelled);
                                        }
                                    }
                                    Ok(())
                                };
                            match v4.partial_aggregate_into_with_hook(
                                &query,
                                &mut table,
                                &mut tdigest_sink,
                                &mut on_page,
                            ) {
                                Ok(V4AggOutcome::Completed) => {
                                    accel_c.add(1);
                                }
                                Ok(V4AggOutcome::Fallback) => {
                                    if is_primary_slice {
                                        fb_c.add(1);
                                        fallback_files.push(clear_v4_slice_range(file));
                                    }
                                }
                                Err(e) => {
                                    if let Some(he) = hook_err {
                                        return Err(he);
                                    }
                                    return Err(DataFusionError::Execution(format!(
                                        "v4 partial agg {}: {e:#}",
                                        file.object_meta.location
                                    )));
                                }
                            }
                        }

                        if table.num_groups > 0 && !tx.is_closed() {
                            emit_table(&mut table, &mut tdigest_sink, &mut reservation)?;
                        }
                        reservation.resize(0);
                        Ok(fallback_files)
                    })
                });
                elapsed_c.add_duration(started.elapsed());
                match run_res {
                    Ok(fb) => {
                        let _ = fb_tx.send(fb);
                    }
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e));
                    }
                }
            });

            let v4_stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&out_schema),
                ReceiverStream::new(rx),
            ));
            let fb_out_schema = Arc::clone(&out_schema);
            let fb_tail = stream::once(async move {
                let _keep_op_owner = _op_owner;
                if let Err(join_err) = producer.await {
                    return Err(DataFusionError::Execution(format!(
                        "v4 partial agg task join error: {join_err}"
                    )));
                }
                let Ok(fallback_files) = fb_rx.await else {
                    return Ok(Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&fb_out_schema),
                        stream::empty(),
                    )) as SendableRecordBatchStream);
                };
                if fallback_files.is_empty() {
                    return Ok(Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&fb_out_schema),
                        stream::empty(),
                    )) as SendableRecordBatchStream);
                }
                let fb_conf = FileScanConfigBuilder::from(fallback_scan_config)
                    .with_file_groups(vec![FileGroup::new(fallback_files)])
                    .build();
                let fb_input: Arc<dyn ExecutionPlan> = {
                    let mut node: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(fb_conf);
                    if let Some((pred, fproj)) = fallback_filter {
                        let fe = FilterExecBuilder::new(pred, node)
                            .apply_projection(fproj)?
                            .build()?;
                        node = Arc::new(fe);
                    }
                    if let Some(proj_exprs) = fallback_projection {
                        node = Arc::new(ProjectionExec::try_new(proj_exprs, node)?);
                    }
                    node
                };
                let fb_agg = Arc::new(AggregateExec::try_new(
                    AggregateMode::Partial,
                    fallback_group_by,
                    fallback_aggr_expr,
                    fallback_filter_expr,
                    fb_input,
                    fallback_input_schema,
                )?);
                let fb_stream = fb_agg.execute(0, Arc::clone(&context))?;
                let rows_metric = output_rows.clone();
                let tracked = fb_stream.map(move |item| {
                    if let Ok(ref b) = item {
                        rows_metric.add(b.num_rows());
                    }
                    item
                });
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    fb_out_schema,
                    tracked,
                )) as SendableRecordBatchStream)
            })
            .try_flatten();

            Ok::<_, DataFusionError>(v4_stream.chain(fb_tail))
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, fut_stream)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow::{
        array::{Array, Float64Array, Int64Array, StringArray, StringViewArray, StructArray},
        datatypes::{Field, Schema},
    };
    use datafusion::{
        datasource::listing::ListingTableUrl,
        execution::{context::SessionContext, object_store::ObjectStoreUrl},
        physical_plan::{collect, displayable},
    };
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path as ObjPath};
    use vortex_index::{VixV4WriteOptions, VixV4Writer, VixWriter, VixWriterOptions};

    use super::*;
    use crate::datafusion::vix_format::VixCoreFormat;

    fn build_v4_file(rows: usize, offset: usize) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
        ]));
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut bytes_col = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        let services = ["svc-a", "svc-b", "svc-c"];
        for i in 0..rows {
            let g = offset + i;
            ts.push(1_700_000_000_000_000i64 - (g as i64) * 1_000);
            if g % 17 == 0 {
                svc.push(None);
            } else {
                svc.push(Some(services[g % services.len()]));
            }
            if g % 11 == 0 {
                status.push(Some("ERROR"));
            } else if g % 23 == 0 {
                status.push(None);
            } else {
                status.push(Some("OK"));
            }
            if g % 19 == 0 {
                dur.push(None);
            } else {
                dur.push(Some(((g * 37) % 10_000) as i64 + 10));
            }
            if g % 13 == 0 {
                bytes_col.push(None);
            } else {
                bytes_col.push(Some(((g * 13) % 4_096) as i64));
            }
            src.push(format!("{{\"id\":{g}}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringViewArray::from(svc)),
                Arc::new(StringViewArray::from(status)),
                Arc::new(Int64Array::from(dur)),
                Arc::new(Int64Array::from(bytes_col)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, src, None).unwrap();
        bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap())
    }

    fn build_v3_file(rows: usize, offset: usize) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8, true),
            Field::new("span_status", DataType::Utf8, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
        ]));
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut bytes_col = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        for i in 0..rows {
            let g = offset + i;
            ts.push(1_700_000_000_000_000i64 - (g as i64) * 1_000);
            svc.push(if g % 5 == 0 { None } else { Some("svc-v3") });
            status.push(if g % 3 == 0 {
                Some("ERROR")
            } else {
                Some("OK")
            });
            dur.push(Some((g % 500 + 5) as i64));
            bytes_col.push(Some(100i64));
            src.push(format!("{{\"id\":{g}}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(svc)),
                Arc::new(StringArray::from(status)),
                Arc::new(Int64Array::from(dur)),
                Arc::new(Int64Array::from(bytes_col)),
            ],
        )
        .unwrap();
        let src_arr = StringArray::from(src);
        let mut w = VixWriter::new(&schema, VixWriterOptions::default(), false);
        w.push_batch_with_source(&batch, &src_arr, None).unwrap();
        bytes::Bytes::from(w.finish().unwrap().0)
    }

    #[tokio::test]
    async fn v4_partial_agg_exact_parity_mixed_v3_v4_case_avg_percentiles() {
        let store = Arc::new(InMemory::new());
        let f1 = build_v4_file(10_000, 0);
        let f2 = build_v4_file(9_000, 10_000);
        let f3 = build_v3_file(1_000, 19_000);
        for (name, data) in [("f1.vix", f1), ("f2.vix", f2), ("f3.vix", f3)] {
            store.put(&ObjPath::from(name), data.into()).await.unwrap();
        }

        let ctx = SessionContext::new();
        ctx.register_udaf(
            shared_percentile::create_udaf(vec![0.5, 0.95], 100)
                .unwrap()
                .as_ref()
                .clone(),
        );
        let store_url = ObjectStoreUrl::parse("mem://v4agg/").unwrap();
        ctx.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));
        let fmt = Arc::new(VixCoreFormat::new(None));
        let listing_url = ListingTableUrl::parse("mem://v4agg/").unwrap();
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(listing_url)
            .with_listing_options(
                datafusion::datasource::listing::ListingOptions::new(fmt)
                    .with_file_extension(".vix"),
            )
            .with_schema(logical_schema);
        let table = Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap());
        ctx.register_table("t", table).unwrap();

        let sql = "SELECT service_name, \
                   COUNT(*) AS c, \
                   COUNT(bytes) AS cb, \
                   SUM(bytes) AS sb, \
                   SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS errs, \
                   AVG(CAST(duration AS DOUBLE)) AS avg_d, \
                   MIN(duration) AS min_d, \
                   MAX(duration) AS max_d, \
                   __oo_shared_percentiles(CAST(duration AS DOUBLE)) AS pct \
                   FROM t GROUP BY service_name ORDER BY service_name";

        let df = ctx.sql(sql).await.unwrap();
        let baseline_plan = df.clone().create_physical_plan().await.unwrap();
        let baseline_batches = collect(Arc::clone(&baseline_plan), ctx.task_ctx())
            .await
            .unwrap();

        let rewritten = push_v4_partial_agg(baseline_plan).unwrap();
        let plan_str = displayable(rewritten.as_ref()).indent(true).to_string();
        assert!(
            plan_str.contains("V4PartialAggExec"),
            "expected V4PartialAggExec in rewritten plan:\n{plan_str}"
        );
        let v4_batches = collect(rewritten, ctx.task_ctx()).await.unwrap();

        type RowVal = (
            i64,
            i64,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            Option<f64>,
            Option<f64>,
        );
        let extract = |batches: &[RecordBatch]| -> BTreeMap<Option<String>, RowVal> {
            let mut m = BTreeMap::new();
            for b in batches {
                let k = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let c = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let cb = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                let sb = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
                let errs = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
                let avg = b.column(5).as_any().downcast_ref::<Float64Array>().unwrap();
                let mind = b.column(6).as_any().downcast_ref::<Int64Array>().unwrap();
                let maxd = b.column(7).as_any().downcast_ref::<Int64Array>().unwrap();
                let pct = b.column(8).as_any().downcast_ref::<StructArray>().unwrap();
                let p50 = pct
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for r in 0..b.num_rows() {
                    let key = k.is_valid(r).then(|| k.value(r).to_string());
                    m.insert(
                        key,
                        (
                            c.value(r),
                            cb.value(r),
                            sb.is_valid(r).then(|| sb.value(r)),
                            errs.is_valid(r).then(|| errs.value(r)),
                            mind.is_valid(r).then(|| mind.value(r)),
                            maxd.is_valid(r).then(|| maxd.value(r)),
                            avg.is_valid(r).then(|| avg.value(r)),
                            p50.is_valid(r).then(|| p50.value(r)),
                        ),
                    );
                }
            }
            m
        };

        let base_map = extract(&baseline_batches);
        let v4_map = extract(&v4_batches);
        assert_eq!(base_map.len(), v4_map.len());
        assert_eq!(base_map.len(), 5);
        for (k, bv) in &base_map {
            let vv = v4_map.get(k).expect("missing group in v4 output");
            assert_eq!(bv.0, vv.0, "COUNT(*) mismatch for {k:?}");
            assert_eq!(bv.1, vv.1, "COUNT(bytes) mismatch for {k:?}");
            assert_eq!(bv.2, vv.2, "SUM(bytes) mismatch for {k:?}");
            assert_eq!(bv.3, vv.3, "SUM(CASE) errs mismatch for {k:?}");
            assert_eq!(bv.4, vv.4, "MIN(duration) mismatch for {k:?}");
            assert_eq!(bv.5, vv.5, "MAX(duration) mismatch for {k:?}");
            match (bv.6, vv.6) {
                (Some(a), Some(b)) => {
                    assert!((a - b).abs() < 1e-6, "AVG mismatch for {k:?}: {a} vs {b}")
                }
                (None, None) => {}
                other => panic!("AVG nullability mismatch for {k:?}: {other:?}"),
            }
            match (bv.7, vv.7) {
                (Some(a), Some(b)) => assert!(
                    (a - b).abs() / a.abs().max(1.0) < 0.03,
                    "p50 mismatch for {k:?}: {a} vs {b}"
                ),
                (None, None) => {}
                other => panic!("p50 nullability mismatch for {k:?}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn v4_partial_agg_all_null_group_two_key_zero_key_and_direct_dse() {
        let store = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
        ]));
        let rows = 300usize;
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut bytes_col = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        for i in 0..rows {
            ts.push(1_700_000_000_000_000i64 - (i as i64) * 100);
            if i < 100 {
                svc.push(Some("all-null"));
                status.push(None);
                dur.push(None);
                bytes_col.push(None);
            } else if i < 200 {
                svc.push(Some("no-err"));
                status.push(Some("OK"));
                dur.push(Some((i as i64) * 10));
                bytes_col.push(Some(50));
            } else {
                svc.push(Some("mix"));
                status.push(if i % 4 == 0 {
                    Some("ERROR")
                } else {
                    Some("OK")
                });
                dur.push(Some((i as i64) * 5));
                bytes_col.push(Some(i as i64));
            }
            src.push(format!("{{\"i\":{i}}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringViewArray::from(svc)),
                Arc::new(StringViewArray::from(status)),
                Arc::new(Int64Array::from(dur)),
                Arc::new(Int64Array::from(bytes_col)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, src, None).unwrap();
        let f_bytes = bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        for name in ["a.vix", "b.vix", "c.vix"] {
            store
                .put(&ObjPath::from(name), f_bytes.clone().into())
                .await
                .unwrap();
        }

        let session_cfg = datafusion::prelude::SessionConfig::new().with_target_partitions(2);
        let ctx = SessionContext::new_with_config(session_cfg);
        ctx.register_udaf(
            shared_percentile::create_udaf(vec![0.5], 100)
                .unwrap()
                .as_ref()
                .clone(),
        );
        let store_url = ObjectStoreUrl::parse("mem://v4edge/").unwrap();
        ctx.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));
        let fmt = Arc::new(VixCoreFormat::new(None));
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4edge/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(fmt).with_file_extension(".vix"),
        )
        .with_schema(logical_schema);
        ctx.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap()),
        )
        .unwrap();

        let sql1 = "SELECT service_name, \
            COUNT(*) AS c, \
            COUNT(bytes) AS cb, \
            SUM(bytes) AS sb, \
            AVG(duration) AS av, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS e0, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 END) AS enull, \
            __oo_shared_percentiles(CAST(duration AS DOUBLE)) AS pct \
            FROM t GROUP BY service_name ORDER BY service_name";
        let base1 = ctx
            .sql(sql1)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base1_out = collect(Arc::clone(&base1), ctx.task_ctx()).await.unwrap();
        let rw1 = push_v4_partial_agg(base1).unwrap();
        let p1 = displayable(rw1.as_ref()).indent(true).to_string();
        assert!(p1.contains("V4PartialAggExec"), "rw1 plan:\n{p1}");
        let v4_1_out = collect(rw1, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base1_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_1_out)
                .unwrap()
                .to_string()
        );

        let sql2 = "SELECT service_name, span_status, COUNT(*) AS c, AVG(duration) AS av \
            FROM t GROUP BY service_name, span_status ORDER BY service_name, span_status";
        let base2 = ctx
            .sql(sql2)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base2_out = collect(Arc::clone(&base2), ctx.task_ctx()).await.unwrap();
        let rw2 = push_v4_partial_agg(base2).unwrap();
        assert!(
            displayable(rw2.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec")
        );
        let v4_2_out = collect(rw2, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base2_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_2_out)
                .unwrap()
                .to_string()
        );

        let sql3 = "SELECT COUNT(*) AS c, SUM(bytes) AS sb, AVG(duration) AS av, \
            MIN(duration) AS mi, MAX(duration) AS ma FROM t";
        let base3 = ctx
            .sql(sql3)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base3_out = collect(Arc::clone(&base3), ctx.task_ctx()).await.unwrap();
        let rw3 = push_v4_partial_agg(base3).unwrap();
        assert!(
            displayable(rw3.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec")
        );
        let v4_3_out = collect(rw3, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base3_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_3_out)
                .unwrap()
                .to_string()
        );

        let wal_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_timestamp", DataType::Int64, false),
                Field::new("service_name", DataType::Utf8View, true),
                Field::new("span_status", DataType::Utf8View, true),
                Field::new("duration", DataType::Int64, true),
                Field::new("bytes", DataType::Int64, true),
                Field::new("_source", DataType::Utf8View, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1_700_000_000_000_000i64; 2])),
                Arc::new(StringViewArray::from(vec![Some("mix"), Some("wal-only")])),
                Arc::new(StringViewArray::from(vec![Some("ERROR"), Some("OK")])),
                Arc::new(Int64Array::from(vec![1234i64, 5678])),
                Arc::new(Int64Array::from(vec![10i64, 20])),
                Arc::new(StringViewArray::from(vec!["{}", "{}"])),
            ],
        )
        .unwrap();
        let wal_mem = Arc::new(
            datafusion::datasource::MemTable::try_new(wal_batch.schema(), vec![vec![wal_batch]])
                .unwrap(),
        );
        ctx.register_table("t_wal", wal_mem).unwrap();
        let sql4 = "SELECT service_name, \
            COUNT(*) AS c, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS errs, \
            AVG(CAST(duration AS DOUBLE)) AS av, \
            __oo_shared_percentiles(CAST(duration AS DOUBLE)) AS pct \
            FROM (SELECT service_name, span_status, duration FROM t \
                  UNION ALL \
                  SELECT service_name, span_status, duration FROM t_wal) u \
            GROUP BY service_name ORDER BY service_name";
        let base4 = ctx
            .sql(sql4)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base4_out = collect(Arc::clone(&base4), ctx.task_ctx()).await.unwrap();
        let rw4 = push_v4_partial_agg(base4).unwrap();
        let p4 = displayable(rw4.as_ref()).indent(true).to_string();
        assert!(
            p4.contains("V4PartialAggExec"),
            "expected V4PartialAggExec in UNION+Projection plan:\n{p4}"
        );
        let v4_4_out = collect(rw4, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base4_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_4_out)
                .unwrap()
                .to_string()
        );

        let sql5 = "SELECT service_name, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS e0, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 END) AS e1 \
            FROM (SELECT service_name, span_status, duration FROM t \
                  UNION ALL \
                  SELECT service_name, span_status, duration FROM t_wal) u \
            GROUP BY service_name ORDER BY service_name";
        let base5 = ctx
            .sql(sql5)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base5_out = collect(base5, ctx.task_ctx()).await.unwrap();
        let plan5 = ctx
            .sql(sql5)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw5 = push_v4_partial_agg(plan5).unwrap();
        let p5 = displayable(rw5.as_ref()).indent(true).to_string();
        assert!(
            p5.contains("V4PartialAggExec"),
            "expected V4PartialAggExec on Projection->Union CSE EqStr:\n{p5}"
        );
        let v4_5_out = collect(rw5, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base5_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_5_out)
                .unwrap()
                .to_string()
        );
    }

    #[tokio::test]
    async fn v4_partial_agg_review_fixes_memory_pool_lossy_cast_and_i32_truncation() {
        use datafusion::execution::{
            memory_pool::{GreedyMemoryPool, MemoryPool},
            runtime_env::RuntimeEnvBuilder,
        };

        let rows = 60_000usize;
        let hc_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("trace_id", DataType::Utf8View, true),
        ]));
        let ts: Vec<i64> = (0..rows).map(|i| 1_700_000_000_000 - i as i64).collect();
        let tids: Vec<String> = (0..rows)
            .map(|i| format!("trace-{i:08}-abcdef0123456789abcdef0123456789"))
            .collect();
        let hc_batch = RecordBatch::try_new(
            Arc::clone(&hc_schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringViewArray::from(
                    tids.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&hc_schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(hc_batch, vec!["{}".to_string(); rows], None)
            .unwrap();
        let hc_bytes = bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        let store = Arc::new(InMemory::new());
        for name in ["hc1.vix", "hc2.vix"] {
            store
                .put(&ObjPath::from(name), hc_bytes.clone().into())
                .await
                .unwrap();
        }
        let pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
        let rt = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as _)
            .build_arc()
            .unwrap();
        let ctx = SessionContext::new_with_config_rt(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
            rt,
        );
        ctx.runtime_env().register_object_store(
            ObjectStoreUrl::parse("mem://hc_fix/").unwrap().as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let hc_logical = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("trace_id", DataType::Utf8View, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));
        let hc_cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://hc_fix/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(hc_logical);
        ctx.register_table(
            "t_hc",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(hc_cfg).unwrap()),
        )
        .unwrap();
        let plan = ctx
            .sql("SELECT trace_id, COUNT(*) AS c FROM t_hc GROUP BY trace_id")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw = push_v4_partial_agg(plan).unwrap();
        fn find_v4(p: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
            if p.name() == "V4PartialAggExec" {
                return Some(Arc::clone(p));
            }
            for c in p.children() {
                if let Some(f) = find_v4(c) {
                    return Some(f);
                }
            }
            None
        }
        let leaf = find_v4(&rw).expect("V4PartialAggExec expected");
        let out = collect(leaf, ctx.task_ctx()).await.unwrap();
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, rows * 2);
        assert!(
            out.len() >= 2,
            "expected early-emit multiple batches, got {}",
            out.len()
        );
        assert_eq!(
            pool.reserved(),
            0,
            "MemoryPool reservation leaked after stream completion"
        );

        let bad_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("grp", DataType::Utf8View, true),
            Field::new("str_col", DataType::Utf8View, true),
            Field::new("k", DataType::Int64, true),
        ]));
        let bad_batch = RecordBatch::try_new(
            Arc::clone(&bad_schema),
            vec![
                Arc::new(Int64Array::from(vec![100i64, 99])),
                Arc::new(StringViewArray::from(vec![Some("g1"), Some("g1")])),
                Arc::new(StringViewArray::from(vec![
                    Some("123"),
                    Some("not_a_number"),
                ])),
                Arc::new(Int64Array::from(vec![5_000_000_000i64, 5_000_000_000i64])),
            ],
        )
        .unwrap();
        let mut bw = VixV4Writer::new(&bad_schema, VixV4WriteOptions::default(), false).unwrap();
        bw.push_batch(bad_batch, vec!["{}".to_string(); 2], None)
            .unwrap();
        let bad_bytes = bytes::Bytes::from(bw.finish().unwrap().output.to_bytes().unwrap());
        let store2 = Arc::new(InMemory::new());
        for name in ["b1.vix", "b2.vix"] {
            store2
                .put(&ObjPath::from(name), bad_bytes.clone().into())
                .await
                .unwrap();
        }
        let ctx2 = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
        );
        ctx2.runtime_env().register_object_store(
            ObjectStoreUrl::parse("mem://cast_fix/").unwrap().as_ref(),
            Arc::clone(&store2) as Arc<dyn ObjectStore>,
        );
        let bad_logical = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("grp", DataType::Utf8View, true),
            Field::new("str_col", DataType::Utf8View, true),
            Field::new("k", DataType::Int32, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));
        let bad_cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://cast_fix/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(bad_logical);
        ctx2.register_table(
            "t_bad",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(bad_cfg).unwrap()),
        )
        .unwrap();

        let p_cast = ctx2
            .sql("SELECT grp, COUNT(CAST(str_col AS BIGINT)) FROM t_bad GROUP BY grp")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_cast = push_v4_partial_agg(p_cast).unwrap();
        assert!(
            !displayable(rw_cast.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "lossy COUNT(CAST(str AS BIGINT)) must NOT hit V4PartialAggExec"
        );
        assert!(
            collect(rw_cast, ctx2.task_ctx()).await.is_err(),
            "invalid string cast must still error"
        );

        let p_i32 = ctx2
            .sql("SELECT k, COUNT(*), MIN(k), MAX(k) FROM t_bad GROUP BY k")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_i32 = push_v4_partial_agg(p_i32).unwrap();
        assert!(
            collect(rw_i32, ctx2.task_ctx()).await.is_err(),
            "widened Int64 -> Int32 overflow must fall back and error, never silently truncate"
        );
    }

    fn build_padded_v4_file(rows: usize, ts_base: i64, pad_bytes: usize) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8, true),
            Field::new("span_status", DataType::Utf8, true),
            Field::new("duration", DataType::Int64, true),
        ]));
        let svcs = ["api", "worker", "auth", "gateway", "billing"];
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15 ^ (ts_base as u64);
        let mut next_pad = |len: usize| -> String {
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                s.push(char::from(b'a' + (state % 26) as u8));
            }
            s
        };
        for i in 0..rows {
            ts.push(ts_base + (i as i64) * 10);
            svc.push(Some(svcs[i % svcs.len()]));
            status.push(Some(if i % 7 == 0 { "ERROR" } else { "OK" }));
            dur.push(Some(((i * 19) % 5000) as i64));
            let pad = next_pad(pad_bytes);
            src.push(format!("{{\"id\":{i},\"p\":\"{pad}\"}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(svc)),
                Arc::new(StringArray::from(status)),
                Arc::new(Int64Array::from(dur)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(
            &schema,
            VixV4WriteOptions {
                page_rows: 1024,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        w.push_batch(batch, src, None).unwrap();
        bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap())
    }

    fn build_padded_v3_file(rows: usize, ts_base: i64, pad_bytes: usize) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8, true),
            Field::new("span_status", DataType::Utf8, true),
            Field::new("duration", DataType::Int64, true),
        ]));
        let svcs = ["api", "worker", "auth", "gateway", "billing"];
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        let mut state: u64 = 0xD1B5_4A32_D192_ED03 ^ (ts_base as u64);
        let mut next_pad = |len: usize| -> String {
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                s.push(char::from(b'a' + (state % 26) as u8));
            }
            s
        };
        for i in 0..rows {
            ts.push(ts_base + (i as i64) * 10);
            svc.push(Some(svcs[i % svcs.len()]));
            status.push(Some(if i % 7 == 0 { "ERROR" } else { "OK" }));
            dur.push(Some(((i * 19) % 5000) as i64));
            let pad = next_pad(pad_bytes);
            src.push(format!("{{\"id\":{i},\"p\":\"{pad}\"}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(svc)),
                Arc::new(StringArray::from(status)),
                Arc::new(Int64Array::from(dur)),
            ],
        )
        .unwrap();
        let src_arr = StringArray::from(src);
        let mut w = VixWriter::new(&schema, VixWriterOptions::default(), false);
        w.push_batch_with_source(&batch, &src_arr, None).unwrap();
        bytes::Bytes::from(w.finish().unwrap().0)
    }

    #[test]
    fn v4_slice_page_range_is_disjoint_and_complete() {
        for (total, slices) in [
            (0, 4),
            (2, 8),
            (4, 8),
            (47, 8),
            (182, 8),
            (547, 8),
            (547, 16),
        ] {
            let mut covered = Vec::new();
            for s in 0..slices {
                let r = compute_v4_slice_page_range(total, s, slices);
                if !r.is_empty() {
                    if let Some(&last) = covered.last() {
                        assert_eq!(
                            r.start,
                            last + 1,
                            "gap/overlap for total={total}, slices={slices}"
                        );
                    } else {
                        assert_eq!(r.start, 0);
                    }
                    covered.extend(r);
                }
            }
            assert_eq!(covered, (0..total).collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn v4_partial_agg_intra_file_slicing_cold_warm_and_mixed_v3_parity() {
        let big_v4 = build_padded_v4_file(32 * 1024, 1_000, 512);
        assert!(
            big_v4.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 4,
            "expected big_v4 >= 8 MiB, got {}",
            big_v4.len()
        );
        let big_v3 = build_padded_v3_file(16 * 1024, 500_000, 512);
        assert!(
            big_v3.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 2,
            "expected big_v3 >= 4 MiB, got {}",
            big_v3.len()
        );

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));

        let store1 = Arc::new(InMemory::new());
        store1
            .put(&ObjPath::from("single_big_v4.vix"), big_v4.clone().into())
            .await
            .unwrap();
        let ctx1 = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url1 = ObjectStoreUrl::parse("mem://v4slice1/").unwrap();
        ctx1.runtime_env()
            .register_object_store(url1.as_ref(), store1 as Arc<dyn ObjectStore>);
        let cfg1 = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4slice1/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(Arc::clone(&logical_schema));
        ctx1.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg1).unwrap()),
        )
        .unwrap();

        let sql = "SELECT service_name, COUNT(*) AS c, SUM(duration) AS sd, \
                   MIN(duration) AS mi, MAX(duration) AS ma, \
                   SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS errs \
                   FROM t GROUP BY service_name ORDER BY service_name";
        let base_plan = ctx1
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let base_out = collect(Arc::clone(&base_plan), ctx1.task_ctx())
            .await
            .unwrap();

        let sliced_cold = push_v4_partial_agg(Arc::clone(&base_plan)).unwrap();
        let cold_str = displayable(sliced_cold.as_ref()).indent(true).to_string();
        assert!(
            cold_str.contains("V4PartialAggExec") && cold_str.contains("partitions=4"),
            "expected sliced 4-partition V4PartialAggExec, got:\n{cold_str}"
        );
        assert!(
            !cold_str.contains("RoundRobinBatch"),
            "redundant RoundRobinBatch should be eliminated when slices match n:\n{cold_str}"
        );
        let cold_out = collect(sliced_cold, ctx1.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&cold_out)
                .unwrap()
                .to_string()
        );

        let sliced_warm = push_v4_partial_agg(base_plan).unwrap();
        let warm_out = collect(sliced_warm, ctx1.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&warm_out)
                .unwrap()
                .to_string()
        );

        let store2 = Arc::new(InMemory::new());
        store2
            .put(&ObjPath::from("mix_v4.vix"), big_v4.into())
            .await
            .unwrap();
        store2
            .put(&ObjPath::from("mix_v3.vix"), big_v3.into())
            .await
            .unwrap();
        let ctx2 = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url2 = ObjectStoreUrl::parse("mem://v4slice_mix/").unwrap();
        ctx2.runtime_env()
            .register_object_store(url2.as_ref(), store2 as Arc<dyn ObjectStore>);
        let cfg2 = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4slice_mix/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(logical_schema);
        ctx2.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg2).unwrap()),
        )
        .unwrap();

        let mix_base = ctx2
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let mix_base_out = collect(Arc::clone(&mix_base), ctx2.task_ctx())
            .await
            .unwrap();
        let mix_sliced = push_v4_partial_agg(mix_base).unwrap();
        let mix_str = displayable(mix_sliced.as_ref()).indent(true).to_string();
        assert!(
            mix_str.contains("V4PartialAggExec") && mix_str.contains("partitions=4"),
            "expected sliced 4-partition mixed V4PartialAggExec, got:\n{mix_str}"
        );
        let mix_sliced_out = collect(mix_sliced, ctx2.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&mix_base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&mix_sliced_out)
                .unwrap()
                .to_string()
        );
    }

    fn build_padded_v4_file_ver(
        rows: usize,
        ts_base: i64,
        pad_bytes: usize,
        meta_version: u16,
    ) -> bytes::Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8, true),
            Field::new("span_status", DataType::Utf8, true),
            Field::new("sparse_tag", DataType::Utf8, true),
            Field::new("duration", DataType::Int64, true),
        ]));
        let svcs = ["api", "worker", "auth", "gateway", "billing"];
        let mut ts = Vec::with_capacity(rows);
        let mut svc = Vec::with_capacity(rows);
        let mut status = Vec::with_capacity(rows);
        let mut sparse = Vec::with_capacity(rows);
        let mut dur = Vec::with_capacity(rows);
        let mut src = Vec::with_capacity(rows);
        let mut state: u64 =
            0x517C_C1B7_2722_0A95 ^ (ts_base as u64) ^ (u64::from(meta_version) << 40);
        let mut next_pad = |len: usize| -> String {
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                s.push(char::from(b'a' + (state % 26) as u8));
            }
            s
        };
        for i in 0..rows {
            ts.push(ts_base + (i as i64) * 10);
            svc.push(Some(svcs[i % svcs.len()]));
            status.push(Some(if i % 7 == 0 { "ERROR" } else { "OK" }));
            let page = i / 1024;
            sparse.push(if page % 4 == 1 {
                Some(if i % 2 == 0 { "hot" } else { "cold" })
            } else {
                None
            });
            dur.push(Some(((i * 19 + meta_version as usize) % 5000) as i64));
            let pad = next_pad(pad_bytes);
            src.push(format!("{{\"id\":{i},\"p\":\"{pad}\"}}"));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(svc)),
                Arc::new(StringArray::from(status)),
                Arc::new(StringArray::from(sparse)),
                Arc::new(Int64Array::from(dur)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(
            &schema,
            VixV4WriteOptions {
                page_rows: 1024,
                meta_version,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        w.push_batch(batch, src, None).unwrap();
        bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap())
    }

    #[derive(Debug)]
    struct CountingMemStore {
        inner: Arc<InMemory>,
        gets: std::sync::atomic::AtomicUsize,
        bytes: std::sync::atomic::AtomicU64,
    }

    impl CountingMemStore {
        fn new(inner: Arc<InMemory>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                gets: std::sync::atomic::AtomicUsize::new(0),
                bytes: std::sync::atomic::AtomicU64::new(0),
            })
        }
        fn reset(&self) {
            self.gets.store(0, std::sync::atomic::Ordering::Relaxed);
            self.bytes.store(0, std::sync::atomic::Ordering::Relaxed);
        }
        fn stats(&self) -> (usize, u64) {
            (
                self.gets.load(std::sync::atomic::Ordering::Relaxed),
                self.bytes.load(std::sync::atomic::Ordering::Relaxed),
            )
        }
    }

    impl std::fmt::Display for CountingMemStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingMemStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingMemStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let res = self.inner.get_opts(location, options).await?;
            self.bytes.fetch_add(
                res.range.end.saturating_sub(res.range.start),
                std::sync::atomic::Ordering::Relaxed,
            );
            Ok(res)
        }
        async fn get_ranges(
            &self,
            location: &ObjPath,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.gets
                .fetch_add(ranges.len(), std::sync::atomic::Ordering::Relaxed);
            let total: u64 = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
            self.bytes
                .fetch_add(total, std::sync::atomic::Ordering::Relaxed);
            self.inner.get_ranges(location, ranges).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn v4_partial_agg_meta_v1_v2_v3_mixed_coalesced_and_selection_parity() {
        let v4_m1 = build_padded_v4_file_ver(32 * 1024, 1_000, 512, 1);
        let v4_m2 = build_padded_v4_file_ver(32 * 1024, 1_000_000, 512, 2);
        let v3_file = build_padded_v3_file(16 * 1024, 2_000_000, 512);
        assert!(v4_m1.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 4);
        assert!(v4_m2.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 4);
        assert!(v3_file.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 2);

        assert_eq!(
            VixDocs::open(v4_m1.clone())
                .unwrap()
                .as_v4()
                .unwrap()
                .meta()
                .meta_version,
            1
        );
        assert_eq!(
            VixDocs::open(v4_m2.clone())
                .unwrap()
                .as_v4()
                .unwrap()
                .meta()
                .meta_version,
            2
        );

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("sparse_tag", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));
        let sql = "SELECT service_name, sparse_tag, COUNT(*) AS c, \
                   COUNT(sparse_tag) AS cs, SUM(duration) AS sd, \
                   MIN(duration) AS mi, MAX(duration) AS ma, \
                   SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS errs \
                   FROM t GROUP BY service_name, sparse_tag ORDER BY service_name, sparse_tag";

        let raw_u = Arc::new(InMemory::new());
        raw_u
            .put(&ObjPath::from("cold_v2_unsliced.vix"), v4_m2.clone().into())
            .await
            .unwrap();
        let store_u = CountingMemStore::new(raw_u);
        let ctx_u = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url_u = ObjectStoreUrl::parse("mem://v4m2u/").unwrap();
        ctx_u
            .runtime_env()
            .register_object_store(url_u.as_ref(), Arc::clone(&store_u) as Arc<dyn ObjectStore>);
        let cfg_u = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4m2u/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(Arc::clone(&logical_schema));
        ctx_u
            .register_table(
                "t",
                Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg_u).unwrap()),
            )
            .unwrap();
        let plan_u_base = ctx_u
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        store_u.reset();
        let plan_u =
            push_v4_partial_agg_with_options(Arc::clone(&plan_u_base), Some(4), false).unwrap();
        let out_u = collect(plan_u, ctx_u.task_ctx()).await.unwrap();
        let (gets_u, bytes_u) = store_u.stats();

        let raw_s = Arc::new(InMemory::new());
        raw_s
            .put(&ObjPath::from("cold_v2_sliced.vix"), v4_m2.clone().into())
            .await
            .unwrap();
        let store_s = CountingMemStore::new(raw_s);
        let ctx_s = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url_s = ObjectStoreUrl::parse("mem://v4m2s/").unwrap();
        ctx_s
            .runtime_env()
            .register_object_store(url_s.as_ref(), Arc::clone(&store_s) as Arc<dyn ObjectStore>);
        let cfg_s = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4m2s/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(Arc::clone(&logical_schema));
        ctx_s
            .register_table(
                "t",
                Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg_s).unwrap()),
            )
            .unwrap();
        let plan_s_base = ctx_s
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        store_s.reset();
        let plan_s =
            push_v4_partial_agg_with_options(Arc::clone(&plan_s_base), Some(4), true).unwrap();
        let plan_s_str = displayable(plan_s.as_ref()).indent(true).to_string();
        assert!(
            plan_s_str.contains("V4PartialAggExec") && plan_s_str.contains("partitions=4"),
            "expected 4-partition V4PartialAggExec on MetaV4 v2:\n{plan_s_str}"
        );
        let out_s = collect(plan_s, ctx_s.task_ctx()).await.unwrap();
        let (gets_s, bytes_s) = store_s.stats();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&out_u)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&out_s)
                .unwrap()
                .to_string(),
            "MetaV4 v2 sliced vs unsliced parity mismatch"
        );
        assert!(
            gets_s <= gets_u + 3,
            "cold MetaV4 v2 sliced GETs not coalesced: sliced={gets_s} ({bytes_s}B) vs unsliced={gets_u} ({bytes_u}B)"
        );
        assert!(
            bytes_s < bytes_u * 2,
            "cold MetaV4 v2 sliced bytes unexpectedly high: sliced={bytes_s}B vs unsliced={bytes_u}B"
        );

        let store_mix = Arc::new(InMemory::new());
        store_mix
            .put(&ObjPath::from("mix_m1.vix"), v4_m1.clone().into())
            .await
            .unwrap();
        store_mix
            .put(&ObjPath::from("mix_m2.vix"), v4_m2.clone().into())
            .await
            .unwrap();
        store_mix
            .put(&ObjPath::from("mix_v3.vix"), v3_file.into())
            .await
            .unwrap();
        let ctx_mix = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(8),
        );
        let url_mix = ObjectStoreUrl::parse("mem://v4m1m2v3/").unwrap();
        ctx_mix
            .runtime_env()
            .register_object_store(url_mix.as_ref(), store_mix as Arc<dyn ObjectStore>);
        let cfg_mix = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4m1m2v3/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(Arc::clone(&logical_schema));
        ctx_mix
            .register_table(
                "t",
                Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg_mix).unwrap()),
            )
            .unwrap();
        let mix_base_plan = ctx_mix
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let mix_base_out = collect(Arc::clone(&mix_base_plan), ctx_mix.task_ctx())
            .await
            .unwrap();
        let mix_cold = push_v4_partial_agg(Arc::clone(&mix_base_plan)).unwrap();
        let mix_cold_str = displayable(mix_cold.as_ref()).indent(true).to_string();
        assert!(
            mix_cold_str.contains("V4PartialAggExec") && mix_cold_str.contains("partitions=8"),
            "expected 8-partition mixed v1+v2+v3 V4PartialAggExec:\n{mix_cold_str}"
        );
        let mix_cold_out = collect(mix_cold, ctx_mix.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&mix_base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&mix_cold_out)
                .unwrap()
                .to_string(),
            "mixed v1+v2+v3 cold sliced parity mismatch"
        );
        let mix_warm = push_v4_partial_agg(mix_base_plan).unwrap();
        let mix_warm_out = collect(mix_warm, ctx_mix.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&mix_base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&mix_warm_out)
                .unwrap()
                .to_string(),
            "mixed v1+v2+v3 warm sliced parity mismatch"
        );

        let store_sel = Arc::new(InMemory::new());
        store_sel
            .put(&ObjPath::from("sel_m1.vix"), v4_m1.into())
            .await
            .unwrap();
        store_sel
            .put(&ObjPath::from("sel_m2.vix"), v4_m2.into())
            .await
            .unwrap();
        let ctx_sel = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(8),
        );
        let url_sel = ObjectStoreUrl::parse("mem://v4sel/").unwrap();
        ctx_sel
            .runtime_env()
            .register_object_store(url_sel.as_ref(), store_sel as Arc<dyn ObjectStore>);
        let cfg_sel = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4sel/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(logical_schema);
        ctx_sel
            .register_table(
                "t",
                Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg_sel).unwrap()),
            )
            .unwrap();
        let selected_rows: Vec<u32> = (0..(32 * 1024) as u32).filter(|r| r % 13 == 3).collect();
        let bitmap = Arc::new(config::meta::stream::RowIdBitmap::from_row_ids(
            32 * 1024,
            selected_rows,
        ));
        let raw_sel_plan = ctx_sel
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let attach_sel = |plan: Arc<dyn ExecutionPlan>,
                          bm: Arc<config::meta::stream::RowIdBitmap>|
         -> Arc<dyn ExecutionPlan> {
            plan.transform_up(|node| {
                let Some(dse) = node.downcast_ref::<DataSourceExec>() else {
                    return Ok(Transformed::no(node));
                };
                let Some(fsc) = dse.data_source().downcast_ref::<FileScanConfig>() else {
                    return Ok(Transformed::no(node));
                };
                let groups: Vec<FileGroup> = fsc
                    .file_groups
                    .iter()
                    .map(|g| {
                        let files = g
                            .files()
                            .iter()
                            .cloned()
                            .map(|mut f| {
                                f.extensions.insert(VixScanSelection {
                                    row_ids: Some(Arc::clone(&bm)),
                                    native_predicate: Default::default(),
                                });
                                f
                            })
                            .collect();
                        FileGroup::new(files)
                    })
                    .collect();
                let new_fsc = FileScanConfigBuilder::from(fsc.clone())
                    .with_file_groups(groups)
                    .build();
                Ok(Transformed::yes(DataSourceExec::from_data_source(new_fsc)))
            })
            .unwrap()
            .data
        };
        let sel_base = attach_sel(raw_sel_plan, bitmap);
        let sel_df_out = collect(Arc::clone(&sel_base), ctx_sel.task_ctx())
            .await
            .unwrap();
        let sel_unsliced =
            push_v4_partial_agg_with_options(Arc::clone(&sel_base), Some(8), false).unwrap();
        let sel_unsliced_out = collect(sel_unsliced, ctx_sel.task_ctx()).await.unwrap();
        let sel_sliced = push_v4_partial_agg_with_options(sel_base, Some(8), true).unwrap();
        let sel_sliced_str = displayable(sel_sliced.as_ref()).indent(true).to_string();
        assert!(
            sel_sliced_str.contains("V4PartialAggExec") && sel_sliced_str.contains("partitions=8"),
            "expected 8-partition VixScanSelection V4PartialAggExec:\n{sel_sliced_str}"
        );
        let sel_sliced_out = collect(sel_sliced, ctx_sel.task_ctx()).await.unwrap();
        let expected = arrow::util::pretty::pretty_format_batches(&sel_df_out)
            .unwrap()
            .to_string();
        assert_eq!(
            expected,
            arrow::util::pretty::pretty_format_batches(&sel_unsliced_out)
                .unwrap()
                .to_string()
        );
        assert_eq!(
            expected,
            arrow::util::pretty::pretty_format_batches(&sel_sliced_out)
                .unwrap()
                .to_string(),
            "VixScanSelection sliced parity mismatch across MetaV4 v1 + v2"
        );
    }

    #[tokio::test]
    async fn v4_partial_agg_sliced_cold_not_found_coalesces_to_single_get() {
        let v4_bytes = build_padded_v4_file_ver(32 * 1024, 5_000_000, 512, 2);
        assert!(v4_bytes.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 4);

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));

        let obj_path = ObjPath::from("files/org1/logs/s1/2026/12/21/00/deleted_sliced_v4_test.vix");
        let raw = Arc::new(InMemory::new());
        raw.put(&obj_path, v4_bytes.into()).await.unwrap();
        let store = CountingMemStore::new(Arc::clone(&raw));

        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url = ObjectStoreUrl::parse("mem://v4notfound/").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4notfound/files/org1/logs/s1/2026/12/21/00/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(logical_schema);
        ctx.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap()),
        )
        .unwrap();

        let base_plan = ctx
            .sql("SELECT service_name, COUNT(*) AS c, SUM(duration) AS sd FROM t GROUP BY service_name")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let sliced = push_v4_partial_agg_with_options(base_plan, Some(4), true).unwrap();
        let plan_str = displayable(sliced.as_ref()).indent(true).to_string();
        assert!(
            plan_str.contains("V4PartialAggExec") && plan_str.contains("partitions=4"),
            "expected 4-partition sliced V4PartialAggExec:\n{plan_str}"
        );

        raw.delete(&obj_path).await.unwrap();
        store.reset();

        let out = collect(sliced, ctx.task_ctx()).await.unwrap();
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 0,
            "externally deleted file must degrade to 0 groups"
        );
        let (gets, _) = store.stats();
        assert_eq!(
            gets, 1,
            "4 sibling slices must coalesce a cold NotFound into exactly 1 GET (got {gets})"
        );
    }

    #[tokio::test]
    async fn v4_partial_agg_sliced_cold_pruned_file_skips_page_table_preload() {
        let v4_m1 = build_padded_v4_file_ver(32 * 1024, 1_000, 512, 1);
        assert!(v4_m1.len() as u64 >= MIN_BYTES_PER_V4_SLICE * 4);
        let fresh_unloaded_bytes = VixDocs::open(v4_m1.clone())
            .unwrap()
            .as_v4()
            .unwrap()
            .shared()
            .retained_bytes();

        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service_name", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
            Field::new("_source", DataType::Utf8View, false),
        ]));

        let obj_path = ObjPath::from("cold_pruned_m1_skip_preload.vix");
        let raw = Arc::new(InMemory::new());
        let file_size = v4_m1.len() as u64;
        raw.put(&obj_path, v4_m1.into()).await.unwrap();
        let store = CountingMemStore::new(raw);

        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        let url = ObjectStoreUrl::parse("mem://v4pruned/").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4pruned/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                Some((999_999_999, 2_000_000_000)),
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(logical_schema);
        ctx.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap()),
        )
        .unwrap();

        let sql = "SELECT service_name, COUNT(*) AS c, SUM(duration) AS sd \
                   FROM t GROUP BY service_name";
        let base_plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        store.reset();
        let sliced = push_v4_partial_agg_with_options(base_plan, Some(4), true).unwrap();
        let plan_str = displayable(sliced.as_ref()).indent(true).to_string();
        assert!(
            plan_str.contains("V4PartialAggExec") && plan_str.contains("partitions=4"),
            "expected 4-partition sliced V4PartialAggExec:\n{plan_str}"
        );
        let out = collect(sliced, ctx.task_ctx()).await.unwrap();
        let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 0, "pruned file must return 0 groups");

        let (gets, _) = store.stats();
        assert_eq!(
            gets, 1,
            "4 sibling slices on a provably skippable cold file must issue only 1 tail GET (got {gets})"
        );
        let cached = get_cached_v4_docs(obj_path.as_ref(), file_size)
            .expect("footer handle should still be cached for future queries");
        assert_eq!(
            cached.retained_bytes(),
            fresh_unloaded_bytes,
            "provably skippable cold file must not preload/decode column page tables into cache"
        );
    }

    #[tokio::test]
    async fn v4_partial_agg_penetrates_exact_filter_and_supports_3_and_4_group_keys() {
        use arrow::array::{Float64Array, Int64Array, StringArray};
        use vortex_index::{VixOutput, VixV4WriteOptions, VixV4Writer};

        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("env", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("service", DataType::Utf8, true),
            Field::new("status", DataType::Int64, true),
            Field::new("msg", DataType::Utf8, true),
            Field::new("latency", DataType::Float64, true),
        ]));
        let n = 16_384usize;
        let ts: Vec<i64> = (0..n).map(|i| 1_700_000_000_000 + i as i64).collect();
        let env: Vec<&str> = vec!["prod"; n];
        let region: Vec<&str> = (0..n)
            .map(|i| if i < 8192 { "ap-se-1" } else { "us-east-1" })
            .collect();
        let svc: Vec<String> = (0..n).map(|i| format!("svc-{}", i % 12)).collect();
        let status: Vec<i64> = (0..n).map(|i| if i % 5 == 0 { 500 } else { 200 }).collect();
        let msg: Vec<&str> = (0..n)
            .map(|i| {
                if i % 3 == 0 {
                    "upstream timeout retrying"
                } else {
                    "request ok"
                }
            })
            .collect();
        let latency: Vec<f64> = (0..n).map(|i| (i % 100) as f64 + 0.5).collect();
        let sources: Vec<String> = vec!["{}".to_string(); n];

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(env)),
                Arc::new(StringArray::from(region)),
                Arc::new(StringArray::from(svc)),
                Arc::new(Int64Array::from(status)),
                Arc::new(StringArray::from(msg)),
                Arc::new(Float64Array::from(latency)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        for off in (0..n).step_by(4096) {
            w.push_batch(
                batch.slice(off, 4096),
                sources[off..off + 4096].to_vec(),
                None,
            )
            .unwrap();
        }
        let VixOutput::Bytes(v4_bytes) = w.finish().unwrap().output else {
            unreachable!();
        };

        // Second file with dtype drift on `status` (Utf8 instead of Int64) to prove
        // `V4AggOutcome::Fallback` re-executes `fallback_filter` cleanly.
        let drifted_schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("env", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("service", DataType::Utf8, true),
            Field::new("status", DataType::Utf8, true),
            Field::new("msg", DataType::Utf8, true),
            Field::new("latency", DataType::Float64, true),
        ]));
        let drifted_batch = RecordBatch::try_new(
            drifted_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1_700_000_999_001, 1_700_000_999_002])),
                Arc::new(StringArray::from(vec!["prod", "prod"])),
                Arc::new(StringArray::from(vec!["ap-se-1", "ap-se-1"])),
                Arc::new(StringArray::from(vec!["svc-0", "svc-1"])),
                Arc::new(StringArray::from(vec!["200", "500"])),
                Arc::new(StringArray::from(vec![
                    "upstream timeout retrying",
                    "upstream timeout retrying",
                ])),
                Arc::new(Float64Array::from(vec![10.0, 20.0])),
            ],
        )
        .unwrap();
        let mut wd =
            VixV4Writer::new(&drifted_schema, VixV4WriteOptions::default(), false).unwrap();
        wd.push_batch(drifted_batch, vec!["{}".into(); 2], None)
            .unwrap();
        let VixOutput::Bytes(drifted_bytes) = wd.finish().unwrap().output else {
            unreachable!();
        };

        let store = Arc::new(InMemory::new());
        store
            .put(&ObjPath::from("f1.vix"), v4_bytes.into())
            .await
            .unwrap();
        store
            .put(&ObjPath::from("f2_drift.vix"), drifted_bytes.into())
            .await
            .unwrap();

        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
        );
        let url = ObjectStoreUrl::parse("mem://v4u6/").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), store as Arc<dyn ObjectStore>);
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4u6/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(schema);
        ctx.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap()),
        )
        .unwrap();

        // 1. Exact FilterExec penetration (with dtype-drifted sibling file falling back cleanly)
        let sql_filt = "SELECT service, COUNT(*) AS c, SUM(latency) AS sl \
                        FROM t WHERE status = 200 AND msg LIKE '%timeout%' \
                        GROUP BY service ORDER BY service";
        let base_filt = crate::datafusion::vix_format::inject_vix_scan_pruning(
            ctx.sql(sql_filt)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
        )
        .unwrap();
        let rw_filt = push_v4_partial_agg(Arc::clone(&base_filt)).unwrap();
        let rw_filt_str = displayable(rw_filt.as_ref()).indent(true).to_string();
        assert!(
            rw_filt_str.contains("V4PartialAggExec"),
            "exact FilterExec should penetrate into V4PartialAggExec:\n{rw_filt_str}"
        );
        let base_out = collect(base_filt, ctx.task_ctx()).await.unwrap();
        let rw_out = collect(rw_filt, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base_out)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&rw_out)
                .unwrap()
                .to_string()
        );

        // 2. Inexact FilterExec (`!=` / `OR`) must NOT penetrate
        let sql_inexact = "SELECT service, COUNT(*) FROM t WHERE status != 500 OR service = 'svc-1' GROUP BY service";
        let base_inexact = ctx
            .sql(sql_inexact)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_inexact = push_v4_partial_agg(base_inexact).unwrap();
        assert!(
            !displayable(rw_inexact.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "inexact OR/!= FilterExec must refuse penetration"
        );

        // 3. 3-key and 4-key GROUP BY parity
        for sql_multi in [
            "SELECT env, region, service, COUNT(*) AS c, SUM(latency) AS sl \
             FROM t GROUP BY env, region, service ORDER BY env, region, service",
            "SELECT env, region, service, status, COUNT(*) AS c \
             FROM t GROUP BY env, region, service, status ORDER BY env, region, service, status",
        ] {
            let base = ctx
                .sql(sql_multi)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let rw = push_v4_partial_agg(Arc::clone(&base)).unwrap();
            assert!(
                displayable(rw.as_ref())
                    .indent(true)
                    .to_string()
                    .contains("V4PartialAggExec"),
                "expected V4PartialAggExec for {sql_multi}"
            );
            let b_out = collect(base, ctx.task_ctx()).await.unwrap();
            let r_out = collect(rw, ctx.task_ctx()).await.unwrap();
            assert_eq!(
                arrow::util::pretty::pretty_format_batches(&b_out)
                    .unwrap()
                    .to_string(),
                arrow::util::pretty::pretty_format_batches(&r_out)
                    .unwrap()
                    .to_string(),
                "mismatch for {sql_multi}"
            );
        }
    }

    #[tokio::test]
    async fn v4_partial_agg_exact_filter_respects_fetch_non_ascii_ci_and_regex_escapes() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("msg", DataType::Utf8View, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![100i64, 200, 300, 400])),
                Arc::new(StringViewArray::from(vec![
                    Some("café"),
                    Some("CAFÉ"),
                    Some("literal_n"),
                    Some("line1\nline2"),
                ])),
            ],
        )
        .unwrap();
        let src: Vec<String> = (0..4).map(|i| format!("{{\"i\":{i}}}")).collect();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, src, None).unwrap();
        let bytes = bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        let store = Arc::new(InMemory::new());
        store
            .put(&ObjPath::from("edge.vix"), bytes.clone().into())
            .await
            .unwrap();
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
        );
        ctx.register_udf(crate::datafusion::udf::str_match_udf::STR_MATCH_UDF.clone());
        ctx.register_udf(
            crate::datafusion::udf::str_match_udf::STR_MATCH_IGNORE_CASE_UDF.clone(),
        );
        ctx.register_udf(crate::datafusion::udf::regexp_udf::REGEX_MATCH_UDF.clone());
        let url = ObjectStoreUrl::parse("mem://v4edge/").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), store as Arc<dyn ObjectStore>);
        let cfg = datafusion::datasource::listing::ListingTableConfig::new(
            ListingTableUrl::parse("mem://v4edge/").unwrap(),
        )
        .with_listing_options(
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(
                None,
            )))
            .with_file_extension(".vix"),
        )
        .with_schema(schema);
        ctx.register_table(
            "t",
            Arc::new(datafusion::datasource::listing::ListingTable::try_new(cfg).unwrap()),
        )
        .unwrap();

        // Positive control: ASCII str_match_ignore_case rewrites to V4PartialAggExec.
        let sql_ci_ok = "SELECT COUNT(*) AS c FROM t WHERE str_match_ignore_case(msg, 'CAF')";
        let base_ci_ok = ctx
            .sql(sql_ci_ok)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_ci_ok = push_v4_partial_agg(Arc::clone(&base_ci_ok)).unwrap();
        assert!(
            displayable(rw_ci_ok.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "ASCII str_match_ignore_case should rewrite to V4PartialAggExec"
        );

        // 1. Non-ASCII uppercase needle in str_match_ignore_case must NOT lower as exact
        //    (UDF ASCII-lowercases needle only, so 'É' never matches 'é').
        let sql_ci = "SELECT COUNT(*) AS c FROM t WHERE str_match_ignore_case(msg, 'É')";
        let base_ci = ctx
            .sql(sql_ci)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_ci = ctx
            .sql(sql_ci)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_ci = push_v4_partial_agg(plan_ci).unwrap();
        assert!(
            !displayable(rw_ci.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "non-ASCII uppercase str_match_ignore_case must decline exact FilterExec rewrite"
        );
        let b_ci = collect(base_ci, ctx.task_ctx()).await.unwrap();
        let r_ci = collect(rw_ci, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&b_ci)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&r_ci)
                .unwrap()
                .to_string()
        );

        // 2. re_match(msg, '\n') normalizes non-meta '\n' -> literal 'n' via compile_re_match_pattern.
        let sql_re = r"SELECT COUNT(*) AS c FROM t WHERE re_match(msg, '\n')";
        let base_re = ctx
            .sql(sql_re)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_re = ctx
            .sql(sql_re)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_re = push_v4_partial_agg(plan_re).unwrap();
        assert!(
            displayable(rw_re.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec")
        );
        let b_re = collect(base_re, ctx.task_ctx()).await.unwrap();
        let r_re = collect(rw_re, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&b_re)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&r_re)
                .unwrap()
                .to_string()
        );

        // 3. FilterExec with fetch = Some(1) must NOT be rewritten (would discard row cap).
        let base_plain = ctx
            .sql("SELECT COUNT(*) AS c FROM t WHERE _timestamp >= 100")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rw_plain = push_v4_partial_agg(Arc::clone(&base_plain)).unwrap();
        assert!(
            displayable(rw_plain.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "plain FilterExec without fetch should rewrite to V4PartialAggExec"
        );
        #[allow(deprecated)]
        fn inject_filter_fetch(
            plan: Arc<dyn ExecutionPlan>,
        ) -> Arc<dyn ExecutionPlan> {
            if let Some(f) = plan.as_ref().downcast_ref::<FilterExec>() {
                let mut nf = FilterExec::try_new(
                    Arc::clone(f.predicate()),
                    Arc::clone(f.input()),
                )
                .unwrap();
                if let Some(proj) = f.projection() {
                    nf = nf.with_projection(Some(proj.to_vec())).unwrap();
                }
                return nf.with_fetch(Some(1)).unwrap();
            }
            let children: Vec<_> = plan
                .children()
                .into_iter()
                .map(|c| inject_filter_fetch(Arc::clone(c)))
                .collect();
            if children.is_empty() {
                plan
            } else {
                plan.with_new_children(children).unwrap()
            }
        }
        let fetched_plan = inject_filter_fetch(base_plain);
        let fetched_plan2 = inject_filter_fetch(
            ctx.sql("SELECT COUNT(*) AS c FROM t WHERE _timestamp >= 100")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
        );
        let rw_fetch = push_v4_partial_agg(fetched_plan2).unwrap();
        assert!(
            !displayable(rw_fetch.as_ref())
                .indent(true)
                .to_string()
                .contains("V4PartialAggExec"),
            "FilterExec with fetch() must not be rewritten by V4PartialAggExec"
        );
        let b_f = collect(fetched_plan, ctx.task_ctx()).await.unwrap();
        let r_f = collect(rw_fetch, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&b_f)
                .unwrap()
                .to_string(),
            arrow::util::pretty::pretty_format_batches(&r_f)
                .unwrap()
                .to_string()
        );
    }
}
