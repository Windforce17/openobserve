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
//!   `DataType`s against `AggregateExec.schema()`, declines `GROUPING SETS`, `DISTINCT`,
//!   `FILTER (WHERE ...)`, ordered aggregates, `limit`, and any unrecognized UDAF/expression.
//! - Transparent per-file fallback: any legacy `.vix v3` file, non-complete absent column, or
//!   type-evolved file inside a mixed partition is seamlessly executed through the original
//!   `AggregateExec(mode=Partial)` scoped to just those fallback files and appended to the
//!   partition's partial-state stream.

use std::{
    fmt,
    sync::Arc,
    time::Instant,
};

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
        expressions::{BinaryExpr, CaseExpr, CastExpr, Column, Literal},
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
    V4AggColState, V4AggExprSpec, V4AggOutcome, V4AggQuery, V4AggTable, V4F64Sink,
    V4GroupKeyKind, V4GroupKeySpec, V4KeyVal, V4ScalarKind, VixDocs, VixDocsV4,
};

use super::{
    udaf::shared_percentile::{self, SharedPercentiles},
    vix_format::{
        VixCoreSource, VixScanSelection, VixV4ScanSlice, docs_range_source,
        error_text_is_not_found, file_provably_skippable, get_cached_v4_docs, put_cached_v4_docs,
        spawn_stale_row_cleanup, stale_row_cleanup_key,
    },
    vortex_support::VORTEX_RUNTIME,
};
use crate::vix::source::{FetchStats, ReadOperation};

/// Physical optimizer pass for follower plans (invoked after `ProjectionPushdown` and
/// `aggregate_optimize_rewrite`).
pub fn push_v4_partial_agg(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let transformed = plan.transform_up(|node| {
        let Some(agg) = node.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(node));
        };
        if !is_agg_candidate(agg) {
            return Ok(Transformed::no(node));
        }

        // Case 1: `AggregateExec(Partial)` directly over `DataSourceExec(VixCoreSource)`.
        // Case 1: `AggregateExec(Partial)` over `[ProjectionExec] -> [RepartitionExec(RoundRobin)] -> DataSourceExec(VixCoreSource)`.
        let (top_proj, after_top_proj) =
            if let Some(proj) = agg.input().downcast_ref::<ProjectionExec>() {
                (Some(proj), proj.input())
            } else {
                (None, agg.input())
            };
        if let Some(rewritten) = try_rewrite_single_input(agg, after_top_proj, top_proj)? {
            return Ok(Transformed::yes(rewritten));
        }

        // Case 2: `AggregateExec(Partial)` over `[ProjectionExec] -> UnionExec` where >= 1 child
        // is a vix `DataSourceExec` (e.g. P1 with late WAL rows under `ProjectionExec -> UnionExec`,
        // or P3 indexed `DataSourceExec` + unindexed `FilterExec -> DataSourceExec`).
        if let Some(union_exec) = after_top_proj.downcast_ref::<UnionExec>()
            && union_exec.children().len() >= 2
        {
            let mut any_rewritten = false;
            let mut new_children: Vec<Arc<dyn ExecutionPlan>> =
                Vec::with_capacity(union_exec.children().len());
            for child in union_exec.children() {
                if let Some(rewritten_child) = try_rewrite_single_input(agg, child, top_proj)? {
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
        && agg.group_expr().expr().len() <= 2
        && !agg.aggr_expr().is_empty()
        && agg.fetch().is_none()
        && agg.filter_expr().iter().all(Option::is_none)
        && agg.aggr_expr().iter().all(|e| e.order_bys().is_empty())
}

#[derive(Debug, Clone)]
enum ScanColOrigin {
    Direct { name: String, dt: DataType },
    CastToF64 { name: String, src_dt: DataType },
    /// CSE-factored `col = 'lit'` pushed into `DataSourceExec` / `ProjectionExec`.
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
    matches!(dt, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

fn try_rewrite_single_input(
    agg: &AggregateExec,
    input: &Arc<dyn ExecutionPlan>,
    top_proj: Option<&ProjectionExec>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let (proj_opt, after_proj) = if top_proj.is_some() {
        (top_proj, input)
    } else if let Some(proj) = input.downcast_ref::<ProjectionExec>() {
        (Some(proj), proj.input())
    } else {
        (None, input)
    };
    let (round_robin_parts, leaf) = if let Some(repart) = after_proj.downcast_ref::<RepartitionExec>()
        && let Partitioning::RoundRobinBatch(n) = repart.partitioning()
    {
        (Some(*n), repart.input())
    } else {
        (None, after_proj)
    };
    let Some(dse) = leaf.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(exec) = try_build_v4_partial_agg(agg, dse, proj_opt)? else {
        return Ok(None);
    };
    let exec_arc: Arc<dyn ExecutionPlan> = Arc::new(exec);
    if let Some(n) = round_robin_parts {
        // Preserve exact output partition count expected by upstream operators.
        let repart = RepartitionExec::try_new(exec_arc, Partitioning::RoundRobinBatch(n))?;
        Ok(Some(Arc::new(repart)))
    } else {
        Ok(Some(exec_arc))
    }
}

/// Resolve one `ProjectionExpr` expression against an input column table (shared between
/// `VixCoreSource.projection_exprs()` and an outer `ProjectionExec` above `DataSourceExec` / `UnionExec`).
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
            ScanColOrigin::CastToF64 { name, src_dt }
                if cast.cast_type() == &DataType::Float64 =>
            {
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

/// Match `CASE WHEN col = 'lit' THEN then_i64 [ELSE else_i64] END` (and `CASE col WHEN 'lit' ...`).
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
    /// Output Arrow DataTypes of each lowered aggregate's partial-state column(s).
    agg_state_types: Vec<Vec<DataType>>,
    /// For `CollectF64` (`__oo_shared_percentiles`) slots: `Some(max_centroids)`.
    tdigest_max_centroids: Vec<Option<usize>>,
}

fn try_build_v4_partial_agg(
    agg: &AggregateExec,
    dse: &DataSourceExec,
    proj_opt: Option<&ProjectionExec>,
) -> Result<Option<V4PartialAggExec>> {
    let Some(file_scan_config) = dse.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    let file_source_any: &dyn std::any::Any = file_scan_config.file_source.as_ref();
    let Some(source) = file_source_any.downcast_ref::<VixCoreSource>()
    else {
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
    let scan_cols: Vec<ScanColOrigin> = if let Some(proj) = proj_opt {
        let lookup = |col: &Column| base_scan_cols.get(col.index()).cloned();
        proj.expr()
            .iter()
            .map(|pe| resolve_proj_expr(pe.expr.as_ref(), &lookup))
            .collect()
    } else {
        base_scan_cols
    };
    let out_schema = agg.schema();

    // 1. Lower GROUP BY keys.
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

    // 2. Lower AggregateFunctionExprs and validate exact partial-state schema alignment!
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
                    // Only lossless casts can preserve exact nullness and never error (e.g. reject
                    // `COUNT(CAST(str_col AS Int64))`).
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
                                && cast_dt
                                    .as_ref()
                                    .is_none_or(|c| *c == DataType::Float64) =>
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
                let Some((origin, cast_dt)) = resolve_expr_to_scan_col(&args[0], &scan_cols)
                else {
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
                            && cast_dt
                                .as_ref()
                                .is_none_or(|c| *c == DataType::Float64) =>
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
                let Some(sp) = inner_any.downcast_ref::<SharedPercentiles>()
                else {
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
                            && cast_dt
                                .as_ref()
                                .is_none_or(|c| *c == DataType::Float64) =>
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

    let num_partitions = file_scan_config.file_groups.len();
    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(&out_schema)),
        Partitioning::UnknownPartitioning(num_partitions),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    Ok(Some(V4PartialAggExec {
        file_scan_config: file_scan_config.clone(),
        vix_source: source.clone(),
        lowered,
        fallback_projection: proj_opt.map(|p| p.expr().to_vec()),
        fallback_group_by: agg.group_expr().clone(),
        fallback_aggr_expr: agg.aggr_expr().to_vec(),
        fallback_filter_expr: agg.filter_expr().to_vec(),
        fallback_input_schema: proj_opt.map_or_else(|| dse.schema(), |p| p.schema()),
        schema: out_schema,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
    }))
}

/// Partition-local buffered TDigest sink for `__oo_shared_percentiles`.
/// Buffers up to `PER_GROUP_FLUSH_LEN` f64s per group (capped at `PARTITION_MAX_BUFFERED`
/// across all groups in the partition) before sorting + merging into `TDigest`, cutting
/// TDigest merge frequency 10–40x vs DataFusion's per-batch `GroupsAccumulator`.
struct TDigestF64Sink {
    /// Indexed by `agg_idx`; `Some(...)` for `CollectF64` slots.
    slots: Vec<Option<TDigestSlot>>,
}

struct TDigestSlot {
    max_centroids: usize,
    digests: Vec<TDigest>,
    bufs: Vec<Vec<f64>>,
    total_buffered: usize,
}

const PER_GROUP_FLUSH_LEN: usize = 16_384;
const PARTITION_MAX_BUFFERED: usize = 131_072; // 1 MiB cap per partition
/// Per-partition group cap before early-emitting a Partial batch and clearing `V4AggTable`,
/// bounding memory tightly even on high-cardinality `GROUP BY trace_id` queries.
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
        digest_bytes
            + buf_bytes
            + self.bufs.capacity() * std::mem::size_of::<Vec<f64>>()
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

/// Convert accumulated `V4AggTable` + `TDigestF64Sink` into a DataFusion Partial-mode `RecordBatch`.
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

    // 1. Key columns.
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

    // 2. Partial aggregate state columns.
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

/// Minimal `VixReadOperation` forwarding cancellation from `ReadOperation` into `VixDocsV4`.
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
    fallback_projection: Option<Vec<datafusion::physical_expr::projection::ProjectionExpr>>,
    fallback_group_by: PhysicalGroupBy,
    fallback_aggr_expr: Vec<Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>>,
    fallback_filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    fallback_input_schema: SchemaRef,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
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
        let column_bounds = self.vix_source.column_bounds().to_vec();
        let null_rejected_columns = self.vix_source.null_rejected_columns().to_vec();
        let source_str_predicates = self.vix_source.str_predicates().to_vec();
        let batch_size = self.vix_source.batch_size_or_default();

        let metrics = self.metrics.clone();
        let fallback_scan_config = self.file_scan_config.clone();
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

            // Prepare range sources / whole-object bytes for each file asynchronously where needed,
            // then run the tight v4 aggregation loop on `VORTEX_RUNTIME`.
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

            // Stream partial batches over a bounded channel so high-cardinality GROUP BY
            // early-emits incrementally with backpressure and never buffers unbounded output!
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
                                        // Downstream cancelled/dropped.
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
                            let (file, cleanup_key, docs_res) = match item {
                                PreparedFile::Ranged {
                                    file,
                                    cache_key,
                                    cleanup_key,
                                    source,
                                } => {
                                    let preopened = file
                                        .extensions
                                        .get::<VixV4ScanSlice>()
                                        .and_then(|s| s.preopened.clone());
                                    let size = file.object_meta.size;
                                    let opened = if let Some(v4) = preopened {
                                        Ok(VixDocs::from_v4(v4))
                                    } else if let Some(shared) =
                                        get_cached_v4_docs(&cache_key, size)
                                    {
                                        Ok(VixDocs::from_v4(Arc::new(
                                            VixDocsV4::from_shared(shared, source),
                                        )))
                                    } else {
                                        let o = VixDocs::open_ranged(source);
                                        if let Ok(ref d) = o
                                            && let Some(v4) = d.as_v4()
                                        {
                                            put_cached_v4_docs(cache_key, size, v4.shared());
                                        }
                                        o
                                    };
                                    (file, cleanup_key, opened)
                                }
                                PreparedFile::Whole { file, bytes } => {
                                    let opened = VixDocs::open(bytes);
                                    (file, None, opened)
                                }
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
                                    if let Some(key) = cleanup_key {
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
                                fb_c.add(1);
                                fallback_files.push(file);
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
                                .and_then(|s| s.page_range.clone())
                                .unwrap_or(0..v4.page_count());
                            let mut eff_str_preds = source_str_predicates.clone();
                            if let Some(s) = v4_slice {
                                eff_str_preds.extend(s.str_predicates.iter().cloned());
                            }

                            let query = V4AggQuery {
                                keys: &lowered_clone.keys,
                                aggs: &lowered_clone.aggs,
                                page_range,
                                timestamp_filter,
                                column_bounds: &column_bounds,
                                str_predicates: &eff_str_preds,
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
                                    fb_c.add(1);
                                    fallback_files.push(file);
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
                // Keep `_op_owner` alive until the stream finishes or is cancelled/dropped.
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
                    let dse = DataSourceExec::from_data_source(fb_conf);
                    if let Some(proj_exprs) = fallback_projection {
                        Arc::new(ProjectionExec::try_new(proj_exprs, dse)?)
                    } else {
                        dse
                    }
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
            status.push(if g % 3 == 0 { Some("ERROR") } else { Some("OK") });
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
            store
                .put(&ObjPath::from(name), data.into())
                .await
                .unwrap();
        }

        let ctx = SessionContext::new();
        ctx.register_udaf(
            shared_percentile::create_udaf(vec![0.5, 0.95], 100)
                .unwrap()
                .as_ref()
                .clone(),
        );
        let store_url = ObjectStoreUrl::parse("mem://v4agg/").unwrap();
        ctx.runtime_env()
            .register_object_store(store_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);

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

        type RowVal = (i64, i64, Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<f64>, Option<f64>);
        let extract = |batches: &[RecordBatch]| -> BTreeMap<Option<String>, RowVal> {
            let mut m = BTreeMap::new();
            for b in batches {
                let k = b.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
                let c = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let cb = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                let sb = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
                let errs = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
                let avg = b.column(5).as_any().downcast_ref::<Float64Array>().unwrap();
                let mind = b.column(6).as_any().downcast_ref::<Int64Array>().unwrap();
                let maxd = b.column(7).as_any().downcast_ref::<Int64Array>().unwrap();
                let pct = b.column(8).as_any().downcast_ref::<StructArray>().unwrap();
                let p50 = pct.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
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
        assert_eq!(base_map.len(), 5); // NULL, svc-a, svc-b, svc-c, svc-v3
        for (k, bv) in &base_map {
            let vv = v4_map.get(k).expect("missing group in v4 output");
            assert_eq!(bv.0, vv.0, "COUNT(*) mismatch for {k:?}");
            assert_eq!(bv.1, vv.1, "COUNT(bytes) mismatch for {k:?}");
            assert_eq!(bv.2, vv.2, "SUM(bytes) mismatch for {k:?}");
            assert_eq!(bv.3, vv.3, "SUM(CASE) errs mismatch for {k:?}");
            assert_eq!(bv.4, vv.4, "MIN(duration) mismatch for {k:?}");
            assert_eq!(bv.5, vv.5, "MAX(duration) mismatch for {k:?}");
            match (bv.6, vv.6) {
                (Some(a), Some(b)) => assert!((a - b).abs() < 1e-6, "AVG mismatch for {k:?}: {a} vs {b}"),
                (None, None) => {}
                other => panic!("AVG nullability mismatch for {k:?}: {other:?}"),
            }
            match (bv.7, vv.7) {
                (Some(a), Some(b)) => assert!((a - b).abs() / a.abs().max(1.0) < 0.03, "p50 mismatch for {k:?}: {a} vs {b}"),
                (None, None) => {}
                other => panic!("p50 nullability mismatch for {k:?}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn v4_partial_agg_all_null_group_two_key_zero_key_and_direct_dse() {
        let store = Arc::new(InMemory::new());
        // Build a v4 file with:
        // - group "all-null": all value columns are NULL (tests AVG/SUM/MIN/MAX/CASE/TDigest nullability)
        // - group "no-err": span_status is constant "OK" (tests Dict/Const 0-error CASE ELSE 0 vs no-ELSE NULL)
        // - group "mix": mixed values + NULLs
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
                status.push(if i % 4 == 0 { Some("ERROR") } else { Some("OK") });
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

        // target_partitions = 2 with 3 files -> direct `AggregateExec(Partial) -> DataSourceExec`
        // (no `RoundRobinBatch`), matching prod P1 / vpc plans!
        let session_cfg = datafusion::prelude::SessionConfig::new().with_target_partitions(2);
        let ctx = SessionContext::new_with_config(session_cfg);
        ctx.register_udaf(
            shared_percentile::create_udaf(vec![0.5], 100)
                .unwrap()
                .as_ref()
                .clone(),
        );
        let store_url = ObjectStoreUrl::parse("mem://v4edge/").unwrap();
        ctx.runtime_env()
            .register_object_store(store_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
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

        // 1. All-NULL group + CASE ELSE 0 vs CASE without ELSE + AVG + TDigest
        let sql1 = "SELECT service_name, \
            COUNT(*) AS c, \
            COUNT(bytes) AS cb, \
            SUM(bytes) AS sb, \
            AVG(duration) AS av, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS e0, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 END) AS enull, \
            __oo_shared_percentiles(CAST(duration AS DOUBLE)) AS pct \
            FROM t GROUP BY service_name ORDER BY service_name";
        let base1 = ctx.sql(sql1).await.unwrap().create_physical_plan().await.unwrap();
        let base1_out = collect(Arc::clone(&base1), ctx.task_ctx()).await.unwrap();
        let rw1 = push_v4_partial_agg(base1).unwrap();
        let p1 = displayable(rw1.as_ref()).indent(true).to_string();
        assert!(p1.contains("V4PartialAggExec"), "rw1 plan:\n{p1}");
        let v4_1_out = collect(rw1, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base1_out).unwrap().to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_1_out).unwrap().to_string()
        );

        // 2. Two-key GROUP BY (DictUtf8 x DictUtf8, like P3)
        let sql2 = "SELECT service_name, span_status, COUNT(*) AS c, AVG(duration) AS av \
            FROM t GROUP BY service_name, span_status ORDER BY service_name, span_status";
        let base2 = ctx.sql(sql2).await.unwrap().create_physical_plan().await.unwrap();
        let base2_out = collect(Arc::clone(&base2), ctx.task_ctx()).await.unwrap();
        let rw2 = push_v4_partial_agg(base2).unwrap();
        assert!(displayable(rw2.as_ref()).indent(true).to_string().contains("V4PartialAggExec"));
        let v4_2_out = collect(rw2, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base2_out).unwrap().to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_2_out).unwrap().to_string()
        );

        // 3. Zero-key global aggregation
        let sql3 = "SELECT COUNT(*) AS c, SUM(bytes) AS sb, AVG(duration) AS av, \
            MIN(duration) AS mi, MAX(duration) AS ma FROM t";
        let base3 = ctx.sql(sql3).await.unwrap().create_physical_plan().await.unwrap();
        let base3_out = collect(Arc::clone(&base3), ctx.task_ctx()).await.unwrap();
        let rw3 = push_v4_partial_agg(base3).unwrap();
        assert!(displayable(rw3.as_ref()).indent(true).to_string().contains("V4PartialAggExec"));
        let v4_3_out = collect(rw3, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base3_out).unwrap().to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_3_out).unwrap().to_string()
        );

        // 4. Exact P1 live-dev shape: `AggregateExec(Partial) -> ProjectionExec(CAST duration) -> UnionExec([vix DataSourceExec, WAL MemoryTable])`!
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
        let base4 = ctx.sql(sql4).await.unwrap().create_physical_plan().await.unwrap();
        let base4_out = collect(Arc::clone(&base4), ctx.task_ctx()).await.unwrap();
        let rw4 = push_v4_partial_agg(base4).unwrap();
        let p4 = displayable(rw4.as_ref()).indent(true).to_string();
        assert!(p4.contains("V4PartialAggExec"), "expected V4PartialAggExec in UNION+Projection plan:\n{p4}");
        let v4_4_out = collect(rw4, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base4_out).unwrap().to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_4_out).unwrap().to_string()
        );

        // 5. CSE EqStr inside `ProjectionExec -> UnionExec` (Item 5: 2x CASE WHEN span_status = 'ERROR')
        let sql5 = "SELECT service_name, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 ELSE 0 END) AS e0, \
            SUM(CASE WHEN span_status = 'ERROR' THEN 1 END) AS e1 \
            FROM (SELECT service_name, span_status, duration FROM t \
                  UNION ALL \
                  SELECT service_name, span_status, duration FROM t_wal) u \
            GROUP BY service_name ORDER BY service_name";
        let base5 = ctx.sql(sql5).await.unwrap().create_physical_plan().await.unwrap();
        let base5_out = collect(base5, ctx.task_ctx()).await.unwrap();
        let plan5 = ctx.sql(sql5).await.unwrap().create_physical_plan().await.unwrap();
        let rw5 = push_v4_partial_agg(plan5).unwrap();
        let p5 = displayable(rw5.as_ref()).indent(true).to_string();
        assert!(p5.contains("V4PartialAggExec"), "expected V4PartialAggExec on Projection->Union CSE EqStr:\n{p5}");
        let v4_5_out = collect(rw5, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&base5_out).unwrap().to_string(),
            arrow::util::pretty::pretty_format_batches(&v4_5_out).unwrap().to_string()
        );
    }

    #[tokio::test]
    async fn v4_partial_agg_review_fixes_memory_pool_lossy_cast_and_i32_truncation() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        // 1. Item 1: High-cardinality GROUP BY (100k unique keys across 2 files) respects
        //    a tight 4 MiB MemoryPool via early-emit flushing and releases all memory on drop.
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
        w.push_batch(hc_batch, vec!["{}".to_string(); rows], None).unwrap();
        let hc_bytes = bytes::Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        let store = Arc::new(InMemory::new());
        for name in ["hc1.vix", "hc2.vix"] {
            store.put(&ObjPath::from(name), hc_bytes.clone().into()).await.unwrap();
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
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(None)))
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
        // Early-emit must have split the 60k unique keys per partition into multiple flushed batches!
        assert!(out.len() >= 2, "expected early-emit multiple batches, got {}", out.len());
        assert_eq!(pool.reserved(), 0, "MemoryPool reservation leaked after stream completion");

        // 2. Item 2: COUNT(CAST(str_col AS BIGINT)) must NOT be rewritten into V4PartialAggExec,
        //    so invalid numeric strings still surface DataFusion's cast error!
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
                Arc::new(StringViewArray::from(vec![Some("123"), Some("not_a_number")])),
                Arc::new(Int64Array::from(vec![5_000_000_000i64, 5_000_000_000i64])),
            ],
        )
        .unwrap();
        let mut bw = VixV4Writer::new(&bad_schema, VixV4WriteOptions::default(), false).unwrap();
        bw.push_batch(bad_batch, vec!["{}".to_string(); 2], None).unwrap();
        let bad_bytes = bytes::Bytes::from(bw.finish().unwrap().output.to_bytes().unwrap());
        let store2 = Arc::new(InMemory::new());
        for name in ["b1.vix", "b2.vix"] {
            store2.put(&ObjPath::from(name), bad_bytes.clone().into()).await.unwrap();
        }
        let ctx2 = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
        );
        ctx2.runtime_env().register_object_store(
            ObjectStoreUrl::parse("mem://cast_fix/").unwrap().as_ref(),
            Arc::clone(&store2) as Arc<dyn ObjectStore>,
        );
        // Register logical schema with `k: Int32` (Item 3!) and `str_col: Utf8View` (Item 2!)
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
            datafusion::datasource::listing::ListingOptions::new(Arc::new(VixCoreFormat::new(None)))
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
            !displayable(rw_cast.as_ref()).indent(true).to_string().contains("V4PartialAggExec"),
            "lossy COUNT(CAST(str AS BIGINT)) must NOT hit V4PartialAggExec"
        );
        assert!(
            collect(rw_cast, ctx2.task_ctx()).await.is_err(),
            "invalid string cast must still error"
        );

        // 3. Item 3: Int32 logical schema over widened Int64 physical file (5_000_000_000 > i32::MAX)
        //    must fall back to DataFusion checked cast and error instead of silently truncating to 705032704!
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
}
