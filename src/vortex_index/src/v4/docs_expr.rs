// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Generalized native columnar predicate evaluator for Format Version 4 `.vix` files.
//!
//! Enables index-less (`index_size == 0`) v4 L0/intermediate files to serve real-world
//! multi-predicate queries (`AND`, `OR`, `=`, `!=`, `IN`, `NOT IN`, `LIKE 'prefix%'`,
//! `str_match` / `str_match_ignore_case`, `Regex`, `IS NULL`, `IS NOT NULL`, numeric/bool
//! `=`/`IN`) directly over v4 columnar pages without falling back to DataFusion or
//! touching `_source` or unreferenced columns:
//! - File- and page-level zero-IO pruning via `ColDirEntry` / `PageMeta` min/max & `non_null_count`
//!   plus `_timestamp` zone maps;
//! - Automatic cost-ordered `AND` short-circuiting with per-wave coalesced `fetch_many` IO
//!   (secondary predicate columns and `_timestamp` are fetched ONLY for pages with surviving rows);
//! - Direct `DictUtf8` dictionary-domain evaluation and SIMD masked `VixV4StrPredicate` page scans;
//! - Four consumers sharing the same page evaluator: `TopN` (progressive early stop),
//!   `Count` (skips `_timestamp` on fully-covered pages), `Histogram` (skips `_timestamp` on
//!   single-bucket pages), and `RowIds` (exact file pruning & `FileSelection` for arbitrary SQL).

use std::{collections::HashSet, sync::Arc};

use arrow::array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringViewArray,
    UInt32Array, UInt64Array,
};
use bytes::Bytes;
use zstd::bulk::Decompressor;

use super::{
    codec::{
        PageCodec, StringPageMatch, decode_column_page, decode_dict_utf8_view,
    },
    meta::{ColDType, PageMeta, StatScalar},
    reader::{VixDocsV4, VixV4StrMatch, VixV4StrPredicate},
};
use crate::{
    BoundValue, ColumnBound, Result, TIMESTAMP_COL_NAME, VixError, check_read_cancelled,
};

const FULL_SCAN_WAVE_PAGES: usize = 32;
const COALESCE_GAP_BYTES: u64 = 64 * 1024;

/// Native v4 columnar predicate AST evaluated directly over `cols_v4` pages.
#[derive(Debug, Clone)]
pub enum VixV4DocsExpr {
    /// `column = value` on a `Utf8` column.
    StrEq { column: String, value: String },
    /// `column != value` on a `Utf8` column (SQL semantics: NULL rows are excluded).
    StrNotEq { column: String, value: String },
    /// `column IN (...)` or `column NOT IN (...)` on a `Utf8` column (NULL rows excluded).
    StrIn {
        column: String,
        values: Vec<String>,
        negated: bool,
    },
    /// Case-sensitive prefix `column LIKE 'prefix%'` on a `Utf8` column.
    StrPrefix { column: String, prefix: String },
    /// Substring (`str_match` / `str_match_ignore_case`) or regex predicate on a `Utf8` column.
    StrPred(VixV4StrPredicate),
    /// `column IS NULL` on any column type.
    IsNull { column: String },
    /// `column IS NOT NULL` on any column type.
    IsNotNull { column: String },
    /// Exact integer equality/IN (`Int32`/`Int64`/`UInt32`/`UInt64`; bails on `Utf8` drift).
    IntIn {
        column: String,
        i64_values: Vec<i64>,
        u64_values: Vec<u64>,
        negated: bool,
    },
    /// Exact floating-point equality/IN (`Float32`/`Float64`; bails on `Utf8` drift).
    FloatIn {
        column: String,
        values: Vec<f64>,
        negated: bool,
    },
    /// Exact boolean equality/IN (`Boolean`; bails on `Utf8` drift).
    BoolIn {
        column: String,
        values: Vec<bool>,
        negated: bool,
    },
    And(Vec<VixV4DocsExpr>),
    Or(Vec<VixV4DocsExpr>),
}

/// Internal compiled expression bound to `MetaV4` column indices after file-level pruning.
enum CompiledExpr {
    ConstTrue,
    ConstFalse,
    Atom(CompiledAtom),
    And(Vec<CompiledExpr>),
    Or(Vec<CompiledExpr>),
}

struct CompiledAtom {
    col_idx: usize,
    dtype: ColDType,
    kind: AtomKind,
}

enum AtomKind {
    StrEq {
        value: String,
        bound: ColumnBound,
    },
    StrNotEq {
        value: String,
        eq_bound: ColumnBound,
    },
    StrIn {
        values: Vec<String>,
        set: Option<HashSet<String>>,
        bounds: Vec<ColumnBound>,
        negated: bool,
    },
    StrPrefix {
        prefix: String,
    },
    StrPred(VixV4StrPredicate),
    IsNull,
    IsNotNull,
    IntIn {
        i64_values: Vec<i64>,
        u64_values: Vec<u64>,
        bounds: Vec<ColumnBound>,
        negated: bool,
    },
    FloatIn {
        values: Vec<f64>,
        bounds: Vec<ColumnBound>,
        negated: bool,
    },
    BoolIn {
        values: Vec<bool>,
        negated: bool,
    },
}

impl CompiledExpr {
    /// Relative execution cost used to order `AND` children cheapest-first.
    fn cost_rank(&self) -> u8 {
        match self {
            Self::ConstFalse | Self::ConstTrue => 0,
            Self::Atom(atom) => match &atom.kind {
                AtomKind::IsNull | AtomKind::IsNotNull => 1,
                AtomKind::BoolIn { .. }
                | AtomKind::IntIn { negated: false, .. }
                | AtomKind::FloatIn { negated: false, .. }
                | AtomKind::StrEq { .. } => 2,
                AtomKind::StrIn { negated: false, .. } => 3,
                AtomKind::StrPrefix { .. } => 4,
                AtomKind::StrNotEq { .. }
                | AtomKind::StrIn { negated: true, .. }
                | AtomKind::IntIn { negated: true, .. }
                | AtomKind::FloatIn { negated: true, .. } => 5,
                AtomKind::StrPred(pred) => match pred.matcher {
                    VixV4StrMatch::Substring { .. } => 6,
                    VixV4StrMatch::Regex { .. } => 7,
                },
            },
            Self::Or(_) => 8,
            Self::And(_) => 9,
        }
    }

    fn collect_col_indices(&self, out: &mut Vec<usize>) {
        match self {
            Self::ConstTrue | Self::ConstFalse => {}
            Self::Atom(atom) => {
                if !out.contains(&atom.col_idx) {
                    out.push(atom.col_idx);
                }
            }
            Self::And(children) | Self::Or(children) => {
                for c in children {
                    c.collect_col_indices(out);
                }
            }
        }
    }
}

/// Result of pure metadata page pruning (zero data bytes read).
#[derive(Clone, Copy, PartialEq, Eq)]
enum PageMetaVerdict {
    AllFalse,
    AllTrue,
    Maybe,
}

#[inline]
fn str_prefix_can_prune(non_null: u64, min: Option<&StatScalar>, max: Option<&StatScalar>, prefix: &str) -> bool {
    if non_null == 0 {
        return true;
    }
    if prefix.is_empty() {
        return false;
    }
    if let Some(StatScalar::Str(s_max)) = max
        && s_max.as_str() < prefix
    {
        return true;
    }
    if let Some(StatScalar::Str(s_min)) = min
        && s_min.as_str() > prefix
        && !s_min.starts_with(prefix)
    {
        return true;
    }
    false
}

/// Compile `expr` against `VixDocsV4`'s file metadata.
/// Returns `Ok(None)` when any referenced column has an incompatible stored type
/// (e.g., string drift in a numeric column) or is absent in a file with
/// `columns_complete == false`, signaling the caller to fall back cleanly.
fn compile_expr(v4: &VixDocsV4, expr: &VixV4DocsExpr) -> Option<CompiledExpr> {
    let meta = &v4.shared.meta;
    let total_rows = meta.row_count;
    let absent_const = |col: &str, result: CompiledExpr| -> Option<CompiledExpr> {
        if super::is_reserved_non_col(col) {
            return None;
        }
        meta.columns_complete.then_some(result)
    };
    match expr {
        VixV4DocsExpr::StrEq { column, value } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Utf8 {
                return None;
            }
            let bound = ColumnBound {
                column: column.clone(),
                min: Some((BoundValue::Str(value.clone()), true)),
                max: Some((BoundValue::Str(value.clone()), true)),
            };
            if StatScalar::can_prune(
                entry.non_null_count,
                entry.min(),
                entry.max(),
                &bound,
            ) {
                return Some(CompiledExpr::ConstFalse);
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::StrEq {
                    value: value.clone(),
                    bound,
                },
            }))
        }
        VixV4DocsExpr::StrNotEq { column, value } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Utf8 {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            // If file min/max proves `value` cannot appear anywhere, `col != value`
            // simplifies to `col IS NOT NULL` (zero-IO on fully non-null pages!).
            let eq_bound = ColumnBound {
                column: column.clone(),
                min: Some((BoundValue::Str(value.clone()), true)),
                max: Some((BoundValue::Str(value.clone()), true)),
            };
            if StatScalar::can_prune(
                entry.non_null_count,
                entry.min(),
                entry.max(),
                &eq_bound,
            ) {
                if entry.non_null_count == total_rows {
                    return Some(CompiledExpr::ConstTrue);
                }
                return Some(CompiledExpr::Atom(CompiledAtom {
                    col_idx,
                    dtype: entry.dtype,
                    kind: AtomKind::IsNotNull,
                }));
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::StrNotEq {
                    value: value.clone(),
                    eq_bound,
                },
            }))
        }
        VixV4DocsExpr::StrIn {
            column,
            values,
            negated,
        } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Utf8 {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            if values.is_empty() {
                return if *negated {
                    if entry.non_null_count == total_rows {
                        Some(CompiledExpr::ConstTrue)
                    } else {
                        Some(CompiledExpr::Atom(CompiledAtom {
                            col_idx,
                            dtype: entry.dtype,
                            kind: AtomKind::IsNotNull,
                        }))
                    }
                } else {
                    Some(CompiledExpr::ConstFalse)
                };
            }
            // Filter values against file-level min/max stats.
            let mut surviving: Vec<String> = Vec::with_capacity(values.len());
            let mut bounds: Vec<ColumnBound> = Vec::with_capacity(values.len());
            for v in values {
                let b = ColumnBound {
                    column: column.clone(),
                    min: Some((BoundValue::Str(v.clone()), true)),
                    max: Some((BoundValue::Str(v.clone()), true)),
                };
                if !StatScalar::can_prune(
                    entry.non_null_count,
                    entry.min(),
                    entry.max(),
                    &b,
                ) {
                    surviving.push(v.clone());
                    bounds.push(b);
                }
            }
            if surviving.is_empty() {
                return if *negated {
                    if entry.non_null_count == total_rows {
                        Some(CompiledExpr::ConstTrue)
                    } else {
                        Some(CompiledExpr::Atom(CompiledAtom {
                            col_idx,
                            dtype: entry.dtype,
                            kind: AtomKind::IsNotNull,
                        }))
                    }
                } else {
                    Some(CompiledExpr::ConstFalse)
                };
            }
            if surviving.len() == 1 {
                let only = surviving.pop().unwrap();
                let bound = bounds.pop().unwrap();
                return Some(CompiledExpr::Atom(CompiledAtom {
                    col_idx,
                    dtype: entry.dtype,
                    kind: if *negated {
                        AtomKind::StrNotEq {
                            value: only,
                            eq_bound: bound,
                        }
                    } else {
                        AtomKind::StrEq { value: only, bound }
                    },
                }));
            }
            let set = (surviving.len() > 8).then(|| surviving.iter().cloned().collect());
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::StrIn {
                    values: surviving,
                    set,
                    bounds,
                    negated: *negated,
                },
            }))
        }
        VixV4DocsExpr::StrPrefix { column, prefix } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Utf8 {
                return None;
            }
            if str_prefix_can_prune(entry.non_null_count, entry.min(), entry.max(), prefix)
            {
                return Some(CompiledExpr::ConstFalse);
            }
            if prefix.is_empty() {
                return if entry.non_null_count == total_rows {
                    Some(CompiledExpr::ConstTrue)
                } else {
                    Some(CompiledExpr::Atom(CompiledAtom {
                        col_idx,
                        dtype: entry.dtype,
                        kind: AtomKind::IsNotNull,
                    }))
                };
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::StrPrefix {
                    prefix: prefix.clone(),
                },
            }))
        }
        VixV4DocsExpr::StrPred(pred) => {
            let Some((col_idx, entry)) = meta.find_column(&pred.column) else {
                return absent_const(&pred.column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Utf8 {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            if let VixV4StrMatch::Substring { needle, .. } = &pred.matcher
                && needle.is_empty()
            {
                return if entry.non_null_count == total_rows {
                    Some(CompiledExpr::ConstTrue)
                } else {
                    Some(CompiledExpr::Atom(CompiledAtom {
                        col_idx,
                        dtype: entry.dtype,
                        kind: AtomKind::IsNotNull,
                    }))
                };
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::StrPred(pred.clone()),
            }))
        }
        VixV4DocsExpr::IsNull { column } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstTrue);
            };
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstTrue);
            }
            if entry.non_null_count == total_rows {
                return Some(CompiledExpr::ConstFalse);
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::IsNull,
            }))
        }
        VixV4DocsExpr::IsNotNull { column } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            if entry.non_null_count == total_rows {
                return Some(CompiledExpr::ConstTrue);
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::IsNotNull,
            }))
        }
        VixV4DocsExpr::IntIn {
            column,
            i64_values,
            u64_values,
            negated,
        } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if !matches!(
                entry.dtype,
                ColDType::Int64 | ColDType::Int32 | ColDType::UInt64 | ColDType::UInt32
            ) {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            let mut bounds = Vec::new();
            let mut keep_i64 = Vec::new();
            let mut keep_u64 = Vec::new();
            match entry.dtype {
                ColDType::Int64 | ColDType::Int32 => {
                    for &v in i64_values {
                        let b = ColumnBound {
                            column: column.clone(),
                            min: Some((BoundValue::I64(v), true)),
                            max: Some((BoundValue::I64(v), true)),
                        };
                        if !StatScalar::can_prune(
                            entry.non_null_count,
                            entry.min(),
                            entry.max(),
                            &b,
                        ) {
                            keep_i64.push(v);
                            bounds.push(b);
                        }
                    }
                }
                ColDType::UInt64 | ColDType::UInt32 => {
                    for &v in u64_values {
                        let b = ColumnBound {
                            column: column.clone(),
                            min: Some((BoundValue::U64(v), true)),
                            max: Some((BoundValue::U64(v), true)),
                        };
                        if !StatScalar::can_prune(
                            entry.non_null_count,
                            entry.min(),
                            entry.max(),
                            &b,
                        ) {
                            keep_u64.push(v);
                            bounds.push(b);
                        }
                    }
                }
                _ => unreachable!(),
            }
            if keep_i64.is_empty() && keep_u64.is_empty() {
                return if *negated {
                    if entry.non_null_count == total_rows {
                        Some(CompiledExpr::ConstTrue)
                    } else {
                        Some(CompiledExpr::Atom(CompiledAtom {
                            col_idx,
                            dtype: entry.dtype,
                            kind: AtomKind::IsNotNull,
                        }))
                    }
                } else {
                    Some(CompiledExpr::ConstFalse)
                };
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::IntIn {
                    i64_values: keep_i64,
                    u64_values: keep_u64,
                    bounds,
                    negated: *negated,
                },
            }))
        }
        VixV4DocsExpr::FloatIn {
            column,
            values,
            negated,
        } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            // Only match native Float64 directly; Float32 widening (`f64::from(0.1f32) != 0.1f64`)
            // must fall back to DataFusion so literal coercion remains 100% exact.
            if entry.dtype != ColDType::Float64 {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            let mut bounds = Vec::new();
            let mut keep = Vec::new();
            for &v in values {
                if v.is_nan() {
                    continue;
                }
                let b = ColumnBound {
                    column: column.clone(),
                    min: Some((BoundValue::F64(v), true)),
                    max: Some((BoundValue::F64(v), true)),
                };
                if !StatScalar::can_prune(
                    entry.non_null_count,
                    entry.min(),
                    entry.max(),
                    &b,
                ) {
                    keep.push(v);
                    bounds.push(b);
                }
            }
            if keep.is_empty() {
                return if *negated {
                    if entry.non_null_count == total_rows {
                        Some(CompiledExpr::ConstTrue)
                    } else {
                        Some(CompiledExpr::Atom(CompiledAtom {
                            col_idx,
                            dtype: entry.dtype,
                            kind: AtomKind::IsNotNull,
                        }))
                    }
                } else {
                    Some(CompiledExpr::ConstFalse)
                };
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::FloatIn {
                    values: keep,
                    bounds,
                    negated: *negated,
                },
            }))
        }
        VixV4DocsExpr::BoolIn {
            column,
            values,
            negated,
        } => {
            let Some((col_idx, entry)) = meta.find_column(column) else {
                return absent_const(column, CompiledExpr::ConstFalse);
            };
            if entry.dtype != ColDType::Boolean {
                return None;
            }
            if entry.non_null_count == 0 {
                return Some(CompiledExpr::ConstFalse);
            }
            if values.is_empty() {
                return if *negated {
                    if entry.non_null_count == total_rows {
                        Some(CompiledExpr::ConstTrue)
                    } else {
                        Some(CompiledExpr::Atom(CompiledAtom {
                            col_idx,
                            dtype: entry.dtype,
                            kind: AtomKind::IsNotNull,
                        }))
                    }
                } else {
                    Some(CompiledExpr::ConstFalse)
                };
            }
            Some(CompiledExpr::Atom(CompiledAtom {
                col_idx,
                dtype: entry.dtype,
                kind: AtomKind::BoolIn {
                    values: values.clone(),
                    negated: *negated,
                },
            }))
        }
        VixV4DocsExpr::And(children) => {
            let mut compiled = Vec::with_capacity(children.len());
            for child in children {
                let c = compile_expr(v4, child)?;
                match c {
                    CompiledExpr::ConstFalse => return Some(CompiledExpr::ConstFalse),
                    CompiledExpr::ConstTrue => {}
                    CompiledExpr::And(nested) => compiled.extend(nested),
                    other => compiled.push(other),
                }
            }
            if compiled.is_empty() {
                return Some(CompiledExpr::ConstTrue);
            }
            if compiled.len() == 1 {
                return Some(compiled.pop().unwrap());
            }
            compiled.sort_by_key(CompiledExpr::cost_rank);
            Some(CompiledExpr::And(compiled))
        }
        VixV4DocsExpr::Or(children) => {
            let mut compiled = Vec::with_capacity(children.len());
            for child in children {
                let c = compile_expr(v4, child)?;
                match c {
                    CompiledExpr::ConstTrue => return Some(CompiledExpr::ConstTrue),
                    CompiledExpr::ConstFalse => {}
                    CompiledExpr::Or(nested) => compiled.extend(nested),
                    other => compiled.push(other),
                }
            }
            if compiled.is_empty() {
                return Some(CompiledExpr::ConstFalse);
            }
            if compiled.len() == 1 {
                return Some(compiled.pop().unwrap());
            }
            compiled.sort_by_key(CompiledExpr::cost_rank);
            Some(CompiledExpr::Or(compiled))
        }
    }
}

/// Evaluate pure per-page metadata pruning (ZERO data IO).
fn page_meta_verdict(
    expr: &CompiledExpr,
    page: usize,
    row_count: u32,
    page_tables: &[Option<Arc<Vec<PageMeta>>>],
) -> PageMetaVerdict {
    match expr {
        CompiledExpr::ConstTrue => PageMetaVerdict::AllTrue,
        CompiledExpr::ConstFalse => PageMetaVerdict::AllFalse,
        CompiledExpr::Atom(atom) => {
            let pm = &page_tables[atom.col_idx].as_ref().unwrap()[page];
            let nn = u64::from(pm.non_null_count);
            let rc = u64::from(row_count);
            match &atom.kind {
                AtomKind::IsNull => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllTrue
                    } else if nn == rc {
                        PageMetaVerdict::AllFalse
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::IsNotNull => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else if nn == rc {
                        PageMetaVerdict::AllTrue
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::StrEq { bound, .. } => {
                    if StatScalar::can_prune(nn, pm.min.as_ref(), pm.max.as_ref(), bound) {
                        PageMetaVerdict::AllFalse
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::StrNotEq { eq_bound, .. } => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else {
                        if nn == rc
                            && StatScalar::can_prune(nn, pm.min.as_ref(), pm.max.as_ref(), eq_bound)
                        {
                            PageMetaVerdict::AllTrue
                        } else {
                            PageMetaVerdict::Maybe
                        }
                    }
                }
                AtomKind::StrIn {
                    bounds, negated, ..
                } => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else if bounds
                        .iter()
                        .all(|b| StatScalar::can_prune(nn, pm.min.as_ref(), pm.max.as_ref(), b))
                    {
                        if *negated {
                            if nn == rc {
                                PageMetaVerdict::AllTrue
                            } else {
                                PageMetaVerdict::Maybe
                            }
                        } else {
                            PageMetaVerdict::AllFalse
                        }
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::StrPrefix { prefix } => {
                    if str_prefix_can_prune(nn, pm.min.as_ref(), pm.max.as_ref(), prefix) {
                        PageMetaVerdict::AllFalse
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::StrPred(_) => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::IntIn {
                    bounds, negated, ..
                }
                | AtomKind::FloatIn {
                    bounds, negated, ..
                } => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else if bounds
                        .iter()
                        .all(|b| StatScalar::can_prune(nn, pm.min.as_ref(), pm.max.as_ref(), b))
                    {
                        if *negated {
                            if nn == rc {
                                PageMetaVerdict::AllTrue
                            } else {
                                PageMetaVerdict::Maybe
                            }
                        } else {
                            PageMetaVerdict::AllFalse
                        }
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
                AtomKind::BoolIn { .. } => {
                    if nn == 0 || pm.codec == PageCodec::AllNull as u8 {
                        PageMetaVerdict::AllFalse
                    } else {
                        PageMetaVerdict::Maybe
                    }
                }
            }
        }
        CompiledExpr::And(children) => {
            let mut all_true = true;
            for c in children {
                match page_meta_verdict(c, page, row_count, page_tables) {
                    PageMetaVerdict::AllFalse => return PageMetaVerdict::AllFalse,
                    PageMetaVerdict::AllTrue => {}
                    PageMetaVerdict::Maybe => all_true = false,
                }
            }
            if all_true {
                PageMetaVerdict::AllTrue
            } else {
                PageMetaVerdict::Maybe
            }
        }
        CompiledExpr::Or(children) => {
            let mut all_false = true;
            for c in children {
                match page_meta_verdict(c, page, row_count, page_tables) {
                    PageMetaVerdict::AllTrue => return PageMetaVerdict::AllTrue,
                    PageMetaVerdict::AllFalse => {}
                    PageMetaVerdict::Maybe => all_false = false,
                }
            }
            if all_false {
                PageMetaVerdict::AllFalse
            } else {
                PageMetaVerdict::Maybe
            }
        }
    }
}

/// Evaluate one compiled atom against `active` rows in `0..row_count`, returning a
/// boolean mask (length `row_count`) where `out[r]` is `true` iff `active[r]` AND the atom holds.
#[allow(clippy::too_many_arguments)]
fn eval_atom_on_page(
    v4: &VixDocsV4,
    atom: &CompiledAtom,
    page: usize,
    row_count: usize,
    active: &[bool],
    page_tables: &[Option<Arc<Vec<PageMeta>>>],
    prefetched_raw: Option<&Bytes>,
    dec: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Vec<bool>> {
    let pm = &page_tables[atom.col_idx].as_ref().unwrap()[page];
    let nn = pm.non_null_count as usize;
    let codec = PageCodec::from_u8(pm.codec)?;

    // Zero-IO shortcuts from page metadata before touching bytes.
    match &atom.kind {
        AtomKind::IsNull => {
            if nn == 0 || codec == PageCodec::AllNull {
                return Ok(active.to_vec());
            }
            if nn == row_count {
                return Ok(vec![false; row_count]);
            }
        }
        AtomKind::IsNotNull => {
            if nn == 0 || codec == PageCodec::AllNull {
                return Ok(vec![false; row_count]);
            }
            if nn == row_count {
                return Ok(active.to_vec());
            }
        }
        _ => {
            if nn == 0 || codec == PageCodec::AllNull {
                return Ok(vec![false; row_count]);
            }
        }
    }

    let owned_raw;
    let raw: &[u8] = if let Some(b) = prefetched_raw {
        b.as_ref()
    } else if pm.comp_len > 0 {
        let s = v4.shared.cols_blob_range.start + pm.byte_offset;
        owned_raw = v4.storage.fetch_range(s..s + u64::from(pm.comp_len))?;
        owned_raw.as_ref()
    } else {
        &[]
    };

    let mut out = vec![false; row_count];
    match &atom.kind {
        AtomKind::StrPred(pred) => {
            if let StringPageMatch::Rows(rows) =
                pred.match_page(raw, pm.raw_len, codec, row_count, Some(active), dec, scratch)?
            {
                for r in rows {
                    let i = r as usize;
                    if active[i] {
                        out[i] = true;
                    }
                }
            }
        }
        AtomKind::StrEq { value, .. } => {
            eval_utf8_pred(raw, pm.raw_len, codec, row_count, active, dec, scratch, &mut out, |s| {
                s == value.as_str()
            })?;
        }
        AtomKind::StrNotEq { value, .. } => {
            eval_utf8_pred(raw, pm.raw_len, codec, row_count, active, dec, scratch, &mut out, |s| {
                s != value.as_str()
            })?;
        }
        AtomKind::StrIn {
            values,
            set,
            negated,
            ..
        } => {
            eval_utf8_pred(raw, pm.raw_len, codec, row_count, active, dec, scratch, &mut out, |s| {
                let found = match set {
                    Some(hs) => hs.contains(s),
                    None => values.iter().any(|v| v.as_str() == s),
                };
                if *negated { !found } else { found }
            })?;
        }
        AtomKind::StrPrefix { prefix } => {
            eval_utf8_pred(raw, pm.raw_len, codec, row_count, active, dec, scratch, &mut out, |s| {
                s.starts_with(prefix.as_str())
            })?;
        }
        AtomKind::IsNull => {
            let arr = decode_column_page(raw, pm.raw_len, codec, atom.dtype, row_count, dec, scratch)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if active[i] && arr.is_null(i) {
                    *slot = true;
                }
            }
        }
        AtomKind::IsNotNull => {
            let arr = decode_column_page(raw, pm.raw_len, codec, atom.dtype, row_count, dec, scratch)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if active[i] && arr.is_valid(i) {
                    *slot = true;
                }
            }
        }
        AtomKind::IntIn {
            i64_values,
            u64_values,
            negated,
            ..
        } => {
            let arr = decode_column_page(raw, pm.raw_len, codec, atom.dtype, row_count, dec, scratch)?;
            match atom.dtype {
                ColDType::Int64 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 Int64 page decoded to wrong type".into()))?;
                    for (i, slot) in out.iter_mut().enumerate() {
                        if active[i] && a.is_valid(i) {
                            let hit = i64_values.contains(&a.value(i));
                            *slot = if *negated { !hit } else { hit };
                        }
                    }
                }
                ColDType::Int32 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| VixError::Malformed("v4 Int32 page decoded to wrong type".into()))?;
                    for (i, slot) in out.iter_mut().enumerate() {
                        if active[i] && a.is_valid(i) {
                            let hit = i64_values.contains(&i64::from(a.value(i)));
                            *slot = if *negated { !hit } else { hit };
                        }
                    }
                }
                ColDType::UInt64 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 UInt64 page decoded to wrong type".into()))?;
                    for (i, slot) in out.iter_mut().enumerate() {
                        if active[i] && a.is_valid(i) {
                            let hit = u64_values.contains(&a.value(i));
                            *slot = if *negated { !hit } else { hit };
                        }
                    }
                }
                ColDType::UInt32 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<UInt32Array>()
                        .ok_or_else(|| VixError::Malformed("v4 UInt32 page decoded to wrong type".into()))?;
                    for (i, slot) in out.iter_mut().enumerate() {
                        if active[i] && a.is_valid(i) {
                            let hit = u64_values.contains(&u64::from(a.value(i)));
                            *slot = if *negated { !hit } else { hit };
                        }
                    }
                }
                _ => unreachable!(),
            }
        }
        AtomKind::FloatIn {
            values, negated, ..
        } => {
            let arr = decode_column_page(raw, pm.raw_len, codec, atom.dtype, row_count, dec, scratch)?;
            let a = arr
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| VixError::Malformed("v4 Float64 page decoded to wrong type".into()))?;
            for (i, slot) in out.iter_mut().enumerate() {
                if active[i] && a.is_valid(i) {
                    let v = a.value(i);
                    let hit = values.iter().any(|&t| v == t);
                    *slot = if *negated { !hit } else { hit };
                }
            }
        }
        AtomKind::BoolIn { values, negated } => {
            let arr = decode_column_page(raw, pm.raw_len, codec, atom.dtype, row_count, dec, scratch)?;
            let a = arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| VixError::Malformed("v4 Boolean page decoded to wrong type".into()))?;
            for (i, slot) in out.iter_mut().enumerate() {
                if active[i] && a.is_valid(i) {
                    let hit = values.contains(&a.value(i));
                    *slot = if *negated { !hit } else { hit };
                }
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn eval_utf8_pred(
    raw: &[u8],
    raw_len: u32,
    codec: PageCodec,
    row_count: usize,
    active: &[bool],
    dec: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
    out: &mut [bool],
    mut pred: impl FnMut(&str) -> bool,
) -> Result<()> {
    if codec == PageCodec::DictUtf8 {
        let view = decode_dict_utf8_view(raw, row_count, dec)?;
        for r in view.matching_rows(pred) {
            let i = r as usize;
            if active[i] {
                out[i] = true;
            }
        }
    } else {
        let arr = decode_column_page(raw, raw_len, codec, ColDType::Utf8, row_count, dec, scratch)?;
        let sa = arr
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| VixError::Malformed("v4 Utf8 page decoded to wrong type".into()))?;
        for (i, slot) in out.iter_mut().enumerate() {
            if active[i] && sa.is_valid(i) && pred(sa.value(i)) {
                *slot = true;
            }
        }
    }
    Ok(())
}

/// Evaluate a full compiled boolean tree on one page over `active` rows, with
/// short-circuiting on both `AND` (stop as soon as 0 active rows remain) and
/// `OR` (only evaluate remaining rows not yet proven `true`).
#[allow(clippy::too_many_arguments)]
fn eval_expr_on_page(
    v4: &VixDocsV4,
    expr: &CompiledExpr,
    page: usize,
    row_count: usize,
    active: &[bool],
    page_tables: &[Option<Arc<Vec<PageMeta>>>],
    prefetched_first: Option<(usize, &Bytes)>,
    dec: &mut Decompressor<'_>,
    scratch: &mut Vec<u8>,
) -> Result<Vec<bool>> {
    match page_meta_verdict(expr, page, row_count as u32, page_tables) {
        PageMetaVerdict::AllFalse => return Ok(vec![false; row_count]),
        PageMetaVerdict::AllTrue => return Ok(active.to_vec()),
        PageMetaVerdict::Maybe => {}
    }
    match expr {
        CompiledExpr::ConstTrue => Ok(active.to_vec()),
        CompiledExpr::ConstFalse => Ok(vec![false; row_count]),
        CompiledExpr::Atom(atom) => {
            let pre = prefetched_first
                .filter(|(c, _)| *c == atom.col_idx)
                .map(|(_, b)| b);
            eval_atom_on_page(v4, atom, page, row_count, active, page_tables, pre, dec, scratch)
        }
        CompiledExpr::And(children) => {
            let mut cur = active.to_vec();
            for (idx, child) in children.iter().enumerate() {
                if !cur.iter().any(|&b| b) {
                    break;
                }
                let pre = if idx == 0 { prefetched_first } else { None };
                cur = eval_expr_on_page(v4, child, page, row_count, &cur, page_tables, pre, dec, scratch)?;
            }
            Ok(cur)
        }
        CompiledExpr::Or(children) => {
            let mut matched = vec![false; row_count];
            let mut remaining = active.to_vec();
            for child in children {
                if !remaining.iter().any(|&b| b) {
                    break;
                }
                let hit = eval_expr_on_page(
                    v4,
                    child,
                    page,
                    row_count,
                    &remaining,
                    page_tables,
                    None,
                    dec,
                    scratch,
                )?;
                for i in 0..row_count {
                    if hit[i] {
                        matched[i] = true;
                        remaining[i] = false;
                    }
                }
            }
            Ok(matched)
        }
    }
}

/// If the root expression's first evaluated step is an atom on a single column `col_idx`,
/// return that `col_idx` so the wave driver can batch-fetch it in 1 coalesced `fetch_many`.
fn lead_column_idx(expr: &CompiledExpr) -> Option<usize> {
    match expr {
        CompiledExpr::Atom(atom) => Some(atom.col_idx),
        CompiledExpr::And(children) => children.first().and_then(lead_column_idx),
        _ => None,
    }
}

/// Batch-fetch a wave of pages for `col_idx` in a single coalesced `fetch_many` call.
fn fetch_wave_column(
    v4: &VixDocsV4,
    col_idx: usize,
    pages: &[usize],
    page_tables: &[Option<Arc<Vec<PageMeta>>>],
) -> Result<Vec<Option<Bytes>>> {
    let pt = page_tables[col_idx].as_ref().unwrap();
    let mut ranges = Vec::with_capacity(pages.len());
    let mut slots = Vec::with_capacity(pages.len());
    for &p in pages {
        let pm = &pt[p];
        if pm.comp_len > 0 && pm.non_null_count > 0 && pm.codec != PageCodec::AllNull as u8 {
            let s = v4.shared.cols_blob_range.start + pm.byte_offset;
            slots.push(Some(ranges.len()));
            ranges.push(s..s + u64::from(pm.comp_len));
        } else {
            slots.push(None);
        }
    }
    let fetched = if ranges.is_empty() {
        Vec::new()
    } else {
        v4.storage.fetch_many(ranges, COALESCE_GAP_BYTES)?
    };
    Ok(slots
        .into_iter()
        .map(|slot| slot.map(|i| fetched[i].clone()))
        .collect())
}

impl VixDocsV4 {
    fn prepare_docs_expr(
        &self,
        expr: &VixV4DocsExpr,
        need_ts: bool,
    ) -> Result<Option<(CompiledExpr, Vec<Option<Arc<Vec<PageMeta>>>>, Option<usize>)>> {
        let Some(compiled) = compile_expr(self, expr) else {
            return Ok(None);
        };
        let mut col_idxs = Vec::new();
        compiled.collect_col_indices(&mut col_idxs);
        let ts_idx = if need_ts {
            let Some((idx, _)) = self.shared.meta.find_column(TIMESTAMP_COL_NAME) else {
                return Ok(None);
            };
            if !col_idxs.contains(&idx) {
                col_idxs.push(idx);
            }
            Some(idx)
        } else {
            None
        };
        if !col_idxs.is_empty() {
            self.preload_page_tables(&col_idxs)?;
        }
        let mut page_tables: Vec<Option<Arc<Vec<PageMeta>>>> =
            vec![None; self.shared.meta.columns.len()];
        for idx in col_idxs {
            page_tables[idx] = Some(self.get_page_table(idx)?);
        }
        Ok(Some((compiled, page_tables, ts_idx)))
    }

    /// Evaluate a generalized native predicate into exact per-file top-N `(_timestamp, doc_id)`
    /// candidates ordered best-first (`!ascend` = DESC, `ascend` = ASC).
    ///
    /// Returns `Ok(None)` when any referenced column is non-native / type-mismatched / unproven-absent.
    pub fn eval_docs_expr_top_n(
        &self,
        expr: &VixV4DocsExpr,
        ts_range: Option<(i64, i64)>,
        limit: usize,
        ascend: bool,
    ) -> Result<Option<Vec<(i64, u32)>>> {
        if limit == 0 || self.shared.meta.row_count == 0 {
            return Ok(Some(Vec::new()));
        }
        if self.shared.meta.row_count > u64::from(u32::MAX) {
            return Ok(None);
        }
        let Some((compiled, page_tables, ts_idx_opt)) = self.prepare_docs_expr(expr, true)? else {
            return Ok(None);
        };
        if matches!(compiled, CompiledExpr::ConstFalse) {
            return Ok(Some(Vec::new()));
        }
        let ts_idx = ts_idx_opt.unwrap();
        let ts_pt = page_tables[ts_idx].as_ref().unwrap();
        let lead_col = lead_column_idx(&compiled);

        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 docs_expr zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);

        let mut eval_page_slices = |slices: &[(usize, u32, u32)],
                                    reverse_in_page: bool,
                                    out: &mut Vec<(i64, u32)>,
                                    stop_at: Option<usize>|
         -> Result<()> {
            // Progressive wave sizing (4 -> 8 -> 16 -> 32) keeps small-limit TTFR tiny
            // while coalescing IO when selectivity is low.
            let mut cursor = 0usize;
            let mut wave_len = if stop_at.is_some() { 4 } else { FULL_SCAN_WAVE_PAGES };
            while cursor < slices.len() {
                check_read_cancelled()?;
                let end = (cursor + wave_len).min(slices.len());
                let wave = &slices[cursor..end];
                cursor = end;
                wave_len = (wave_len * 2).min(FULL_SCAN_WAVE_PAGES);

                // Filter wave pages by timestamp zone map & pure page metadata first.
                let mut candidates: Vec<(usize, u32, u32)> = Vec::with_capacity(wave.len());
                for &(p, r_lo, r_hi) in wave {
                    let z = self.shared.meta.zones[p];
                    if let Some((lo, hi)) = ts_range
                        && (z.ts_max < lo || z.ts_min >= hi)
                    {
                        continue;
                    }
                    if page_meta_verdict(&compiled, p, z.row_count, &page_tables)
                        == PageMetaVerdict::AllFalse
                    {
                        continue;
                    }
                    candidates.push((p, r_lo, r_hi));
                }
                if candidates.is_empty() {
                    continue;
                }
                let cand_pages: Vec<usize> = candidates.iter().map(|&(p, _, _)| p).collect();
                let prefetched = match lead_col {
                    Some(c) => Some(fetch_wave_column(self, c, &cand_pages, &page_tables)?),
                    None => None,
                };

                for (idx, &(p, r_lo, r_hi)) in candidates.iter().enumerate() {
                    let rc = self.shared.meta.zones[p].row_count as usize;
                    let mut active = vec![false; rc];
                    for slot in &mut active[r_lo as usize..r_hi as usize] {
                        *slot = true;
                    }
                    let pre = lead_col.and_then(|c| {
                        prefetched
                            .as_ref()
                            .and_then(|v| v[idx].as_ref())
                            .map(|b| (c, b))
                    });
                    let mask = eval_expr_on_page(
                        self,
                        &compiled,
                        p,
                        rc,
                        &active,
                        &page_tables,
                        pre,
                        &mut dec,
                        &mut scratch,
                    )?;
                    let mut matched_local: Vec<u32> = (r_lo..r_hi)
                        .filter(|&r| mask[r as usize])
                        .collect();
                    if matched_local.is_empty() {
                        continue;
                    }
                    if reverse_in_page {
                        matched_local.reverse();
                    }
                    let tpm = &ts_pt[p];
                    let ts_raw = if tpm.comp_len > 0 {
                        let s = self.shared.cols_blob_range.start + tpm.byte_offset;
                        self.storage.fetch_range(s..s + u64::from(tpm.comp_len))?
                    } else {
                        Bytes::new()
                    };
                    let ts_arr_ref = decode_column_page(
                        &ts_raw,
                        tpm.raw_len,
                        PageCodec::from_u8(tpm.codec)?,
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
                            return Ok(());
                        }
                    }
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
                let mut slices = Vec::with_capacity(p_last - p_first + 1);
                if !ascend {
                    for p in p_first..=p_last {
                        let r_lo = if p == p_first { off_first } else { 0 };
                        let r_hi = if p == p_last {
                            off_last_incl + 1
                        } else {
                            self.shared.meta.zones[p].row_count
                        };
                        slices.push((p, r_lo, r_hi));
                    }
                } else {
                    for p in (p_first..=p_last).rev() {
                        let r_lo = if p == p_first { off_first } else { 0 };
                        let r_hi = if p == p_last {
                            off_last_incl + 1
                        } else {
                            self.shared.meta.zones[p].row_count
                        };
                        slices.push((p, r_lo, r_hi));
                    }
                }
                let mut reg_hits = Vec::new();
                eval_page_slices(&slices, ascend, &mut reg_hits, Some(limit))?;
                all_candidates.extend(reg_hits);
            }
        } else {
            let slices: Vec<(usize, u32, u32)> = (0..self.shared.meta.zones.len())
                .map(|p| (p, 0, self.shared.meta.zones[p].row_count))
                .collect();
            eval_page_slices(&slices, false, &mut all_candidates, None)?;
        }

        if ascend {
            all_candidates.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        } else {
            all_candidates.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        }
        all_candidates.truncate(limit);
        Ok(Some(all_candidates))
    }

    /// Evaluate a generalized native predicate into an exact matching row count.
    /// Skips reading `_timestamp` on every page whose zone fits fully inside `ts_range`.
    pub fn eval_docs_expr_count(
        &self,
        expr: &VixV4DocsExpr,
        ts_range: Option<(i64, i64)>,
    ) -> Result<Option<u64>> {
        if self.shared.meta.row_count == 0 {
            return Ok(Some(0));
        }
        let need_ts = ts_range.is_some();
        let Some((compiled, page_tables, ts_idx_opt)) = self.prepare_docs_expr(expr, need_ts)?
        else {
            return Ok(None);
        };
        if matches!(compiled, CompiledExpr::ConstFalse) {
            return Ok(Some(0));
        }
        let lead_col = lead_column_idx(&compiled);

        let mut active_pages = Vec::new();
        let mut total = 0u64;
        for p in 0..self.shared.meta.zones.len() {
            let z = self.shared.meta.zones[p];
            if let Some((lo, hi)) = ts_range
                && (z.ts_max < lo || z.ts_min >= hi)
            {
                continue;
            }
            let verdict = page_meta_verdict(&compiled, p, z.row_count, &page_tables);
            if verdict == PageMetaVerdict::AllFalse {
                continue;
            }
            let fully_in_range = ts_range
                .map(|(lo, hi)| z.ts_min >= lo && z.ts_max < hi)
                .unwrap_or(true);
            if fully_in_range && verdict == PageMetaVerdict::AllTrue {
                // Count fully-covered AllTrue pages with 0 data bytes fetched.
                total += u64::from(z.row_count);
                continue;
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(Some(total));
        }

        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 docs_expr count zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);

        for wave in active_pages.chunks(FULL_SCAN_WAVE_PAGES) {
            check_read_cancelled()?;
            let prefetched = match lead_col {
                Some(c) => Some(fetch_wave_column(self, c, wave, &page_tables)?),
                None => None,
            };
            let mut straddling_hits: Vec<(usize, Vec<bool>)> = Vec::new();

            for (idx, &p) in wave.iter().enumerate() {
                let z = self.shared.meta.zones[p];
                let rc = z.row_count as usize;
                let fully_in_range = ts_range
                    .map(|(lo, hi)| z.ts_min >= lo && z.ts_max < hi)
                    .unwrap_or(true);
                let active = vec![true; rc];
                let pre = lead_col.and_then(|c| {
                    prefetched
                        .as_ref()
                        .and_then(|v| v[idx].as_ref())
                        .map(|b| (c, b))
                });
                let mask = eval_expr_on_page(
                    self,
                    &compiled,
                    p,
                    rc,
                    &active,
                    &page_tables,
                    pre,
                    &mut dec,
                    &mut scratch,
                )?;
                let count = mask.iter().filter(|&&b| b).count() as u64;
                if count == 0 {
                    continue;
                }
                if fully_in_range {
                    total += count;
                } else {
                    straddling_hits.push((p, mask));
                }
            }

            if !straddling_hits.is_empty() {
                let (lo, hi) = ts_range.unwrap();
                let ts_idx = ts_idx_opt.unwrap();
                let ts_pt = page_tables[ts_idx].as_ref().unwrap();
                let straddle_pages: Vec<usize> = straddling_hits.iter().map(|(p, _)| *p).collect();
                let ts_bytes = fetch_wave_column(self, ts_idx, &straddle_pages, &page_tables)?;
                for ((p, mask), raw_opt) in straddling_hits.into_iter().zip(ts_bytes.into_iter()) {
                    let rc = self.shared.meta.zones[p].row_count as usize;
                    let tpm = &ts_pt[p];
                    let ts_raw = raw_opt.as_deref().unwrap_or(&[]);
                    let ts_arr_ref = decode_column_page(
                        ts_raw,
                        tpm.raw_len,
                        PageCodec::from_u8(tpm.codec)?,
                        ColDType::Int64,
                        rc,
                        &mut dec,
                        &mut scratch,
                    )?;
                    let ts_arr = ts_arr_ref
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
                    for (i, &hit) in mask.iter().enumerate() {
                        if hit {
                            let ts = ts_arr.value(i);
                            if ts >= lo && ts < hi {
                                total += 1;
                            }
                        }
                    }
                }
            }
        }
        Ok(Some(total))
    }

    /// Evaluate a generalized native predicate into an exact fixed-width `_timestamp` histogram.
    /// Skips reading `_timestamp` on pages whose zone fits inside a single histogram bucket.
    #[allow(clippy::too_many_arguments)]
    pub fn eval_docs_expr_histogram(
        &self,
        expr: &VixV4DocsExpr,
        ts_range: Option<(i64, i64)>,
        min_value: i64,
        bucket_width: u64,
        num_buckets: usize,
        ts_offset: i64,
    ) -> Result<Option<Vec<u64>>> {
        let mut counts = vec![0u64; num_buckets];
        if num_buckets == 0 || self.shared.meta.row_count == 0 {
            return Ok(Some(counts));
        }
        let width = i64::try_from(bucket_width.max(1)).map_err(|_| {
            VixError::Malformed(format!("histogram bucket width overflows i64: {bucket_width}"))
        })?;
        let origin = min_value
            .checked_sub(ts_offset)
            .ok_or_else(|| VixError::Malformed("histogram origin underflow".into()))?;

        let Some((compiled, page_tables, ts_idx_opt)) = self.prepare_docs_expr(expr, true)? else {
            return Ok(None);
        };
        if matches!(compiled, CompiledExpr::ConstFalse) {
            return Ok(Some(counts));
        }
        let ts_idx = ts_idx_opt.unwrap();
        let ts_pt = page_tables[ts_idx].as_ref().unwrap();
        let lead_col = lead_column_idx(&compiled);

        let mut active_pages = Vec::new();
        let single_bucket_for_zone = |ts_min: i64, ts_max: i64| -> Option<usize> {
            let off_min = ts_min.checked_sub(origin)?;
            let off_max = ts_max.checked_sub(origin)?;
            if off_min < 0 || off_max < 0 {
                return None;
            }
            let b_min = (off_min / width) as usize;
            let b_max = (off_max / width) as usize;
            (b_min == b_max && b_min < num_buckets).then_some(b_min)
        };

        for p in 0..self.shared.meta.zones.len() {
            let z = self.shared.meta.zones[p];
            if let Some((lo, hi)) = ts_range
                && (z.ts_max < lo || z.ts_min >= hi)
            {
                continue;
            }
            let verdict = page_meta_verdict(&compiled, p, z.row_count, &page_tables);
            if verdict == PageMetaVerdict::AllFalse {
                continue;
            }
            let fully_in_range = ts_range
                .map(|(lo, hi)| z.ts_min >= lo && z.ts_max < hi)
                .unwrap_or(true);
            if fully_in_range
                && verdict == PageMetaVerdict::AllTrue
                && let Some(bucket) = single_bucket_for_zone(z.ts_min, z.ts_max)
            {
                // Single-bucket AllTrue page: 0 data bytes fetched.
                counts[bucket] += u64::from(z.row_count);
                continue;
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(Some(counts));
        }

        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 docs_expr hist zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);

        for wave in active_pages.chunks(FULL_SCAN_WAVE_PAGES) {
            check_read_cancelled()?;
            let prefetched = match lead_col {
                Some(c) => Some(fetch_wave_column(self, c, wave, &page_tables)?),
                None => None,
            };
            let mut need_ts_pages: Vec<(usize, Vec<bool>)> = Vec::new();

            for (idx, &p) in wave.iter().enumerate() {
                let z = self.shared.meta.zones[p];
                let rc = z.row_count as usize;
                let fully_in_range = ts_range
                    .map(|(lo, hi)| z.ts_min >= lo && z.ts_max < hi)
                    .unwrap_or(true);
                let whole_bucket = if fully_in_range {
                    single_bucket_for_zone(z.ts_min, z.ts_max)
                } else {
                    None
                };
                let active = vec![true; rc];
                let pre = lead_col.and_then(|c| {
                    prefetched
                        .as_ref()
                        .and_then(|v| v[idx].as_ref())
                        .map(|b| (c, b))
                });
                let mask = eval_expr_on_page(
                    self,
                    &compiled,
                    p,
                    rc,
                    &active,
                    &page_tables,
                    pre,
                    &mut dec,
                    &mut scratch,
                )?;
                let hit_count = mask.iter().filter(|&&b| b).count() as u64;
                if hit_count == 0 {
                    continue;
                }
                if let Some(bucket) = whole_bucket {
                    counts[bucket] += hit_count;
                } else {
                    need_ts_pages.push((p, mask));
                }
            }

            if !need_ts_pages.is_empty() {
                let ts_pages: Vec<usize> = need_ts_pages.iter().map(|(p, _)| *p).collect();
                let ts_bytes = fetch_wave_column(self, ts_idx, &ts_pages, &page_tables)?;
                for ((p, mask), raw_opt) in need_ts_pages.into_iter().zip(ts_bytes.into_iter()) {
                    let rc = self.shared.meta.zones[p].row_count as usize;
                    let tpm = &ts_pt[p];
                    let ts_raw = raw_opt.as_deref().unwrap_or(&[]);
                    let ts_arr_ref = decode_column_page(
                        ts_raw,
                        tpm.raw_len,
                        PageCodec::from_u8(tpm.codec)?,
                        ColDType::Int64,
                        rc,
                        &mut dec,
                        &mut scratch,
                    )?;
                    let ts_arr = ts_arr_ref
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
                    for (i, &hit) in mask.iter().enumerate() {
                        if !hit {
                            continue;
                        }
                        let ts = ts_arr.value(i);
                        if let Some((lo, hi)) = ts_range
                            && (ts < lo || ts >= hi)
                        {
                            continue;
                        }
                        if let Some(off) = ts.checked_sub(origin)
                            && off >= 0
                        {
                            let bucket = (off / width) as usize;
                            if bucket < num_buckets {
                                counts[bucket] += 1;
                            }
                        }
                    }
                }
            }
        }
        Ok(Some(counts))
    }

    /// Evaluate a generalized native predicate into exact sorted matching `doc_id`s (`u32`)
    /// for arbitrary SQL queries (`GROUP BY`, `ORDER BY`, `SELECT *`) on index-less v4 files.
    pub fn eval_docs_expr_row_ids(
        &self,
        expr: &VixV4DocsExpr,
        ts_range: Option<(i64, i64)>,
    ) -> Result<Option<Vec<u32>>> {
        if self.shared.meta.row_count == 0 {
            return Ok(Some(Vec::new()));
        }
        if self.shared.meta.row_count > u64::from(u32::MAX) {
            return Ok(None);
        }
        let need_ts = ts_range.is_some();
        let Some((compiled, page_tables, ts_idx_opt)) = self.prepare_docs_expr(expr, need_ts)?
        else {
            return Ok(None);
        };
        if matches!(compiled, CompiledExpr::ConstFalse) {
            return Ok(Some(Vec::new()));
        }
        let lead_col = lead_column_idx(&compiled);

        let mut active_pages = Vec::new();
        for p in 0..self.shared.meta.zones.len() {
            let z = self.shared.meta.zones[p];
            if let Some((lo, hi)) = ts_range
                && (z.ts_max < lo || z.ts_min >= hi)
            {
                continue;
            }
            if page_meta_verdict(&compiled, p, z.row_count, &page_tables)
                == PageMetaVerdict::AllFalse
            {
                continue;
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(Some(Vec::new()));
        }

        let mut dec = Decompressor::new()
            .map_err(|e| VixError::Malformed(format!("v4 docs_expr row_ids zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(256 * 1024);
        let mut out_ids: Vec<u32> = Vec::new();

        for wave in active_pages.chunks(FULL_SCAN_WAVE_PAGES) {
            check_read_cancelled()?;
            let prefetched = match lead_col {
                Some(c) => Some(fetch_wave_column(self, c, wave, &page_tables)?),
                None => None,
            };
            // Preserve ascending doc_id order across pages in the wave.
            let mut straddling_indices: Vec<usize> = Vec::new();
            let mut wave_masks: Vec<(usize, bool, Option<Vec<bool>>)> =
                Vec::with_capacity(wave.len());

            for (idx, &p) in wave.iter().enumerate() {
                let z = self.shared.meta.zones[p];
                let rc = z.row_count as usize;
                let fully_in_range = ts_range
                    .map(|(lo, hi)| z.ts_min >= lo && z.ts_max < hi)
                    .unwrap_or(true);
                if fully_in_range
                    && page_meta_verdict(&compiled, p, z.row_count, &page_tables)
                        == PageMetaVerdict::AllTrue
                {
                    wave_masks.push((p, true, None));
                    continue;
                }
                let active = vec![true; rc];
                let pre = lead_col.and_then(|c| {
                    prefetched
                        .as_ref()
                        .and_then(|v| v[idx].as_ref())
                        .map(|b| (c, b))
                });
                let mask = eval_expr_on_page(
                    self,
                    &compiled,
                    p,
                    rc,
                    &active,
                    &page_tables,
                    pre,
                    &mut dec,
                    &mut scratch,
                )?;
                if !mask.iter().any(|&b| b) {
                    continue;
                }
                if !fully_in_range {
                    straddling_indices.push(wave_masks.len());
                }
                wave_masks.push((p, fully_in_range, Some(mask)));
            }

            let mut straddle_ts_bytes = if !straddling_indices.is_empty() {
                let ts_idx = ts_idx_opt.unwrap();
                let spages: Vec<usize> = straddling_indices
                    .iter()
                    .map(|&slot| wave_masks[slot].0)
                    .collect();
                Some(
                    fetch_wave_column(self, ts_idx, &spages, &page_tables)?
                        .into_iter(),
                )
            } else {
                None
            };

            for (p, fully_in_range, mask_opt) in wave_masks {
                let rc = self.shared.meta.zones[p].row_count as usize;
                let base = self.shared.page_row_starts[p] as u32;
                match mask_opt {
                    None => {
                        // All rows in fully-in-range page matched via zero-IO metadata!
                        out_ids.extend(base..base + rc as u32);
                    }
                    Some(mask) if fully_in_range => {
                        for (i, &hit) in mask.iter().enumerate() {
                            if hit {
                                out_ids.push(base + i as u32);
                            }
                        }
                    }
                    Some(mask) => {
                        let (lo, hi) = ts_range.unwrap();
                        let ts_idx = ts_idx_opt.unwrap();
                        let tpm = &page_tables[ts_idx].as_ref().unwrap()[p];
                        let raw_opt = straddle_ts_bytes.as_mut().unwrap().next().unwrap();
                        let ts_raw = raw_opt.as_deref().unwrap_or(&[]);
                        let ts_arr_ref = decode_column_page(
                            ts_raw,
                            tpm.raw_len,
                            PageCodec::from_u8(tpm.codec)?,
                            ColDType::Int64,
                            rc,
                            &mut dec,
                            &mut scratch,
                        )?;
                        let ts_arr = ts_arr_ref
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| VixError::Malformed("v4 _timestamp is not Int64".into()))?;
                        for (i, &hit) in mask.iter().enumerate() {
                            if hit {
                                let ts = ts_arr.value(i);
                                if ts >= lo && ts < hi {
                                    out_ids.push(base + i as u32);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(Some(out_ids))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use arrow::{
        array::{BooleanArray, Float64Array, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };

    use super::*;
    use crate::{
        VixRangeSource,
        v4::{VixV4WriteOptions, VixV4Writer},
    };

    struct CountingSource {
        data: Bytes,
        bytes_read: Arc<AtomicU64>,
        gets: Arc<AtomicU64>,
    }

    impl VixRangeSource for CountingSource {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn fetch(
            &self,
            range: std::ops::Range<u64>,
        ) -> futures::future::BoxFuture<'static, anyhow::Result<Bytes>> {
            let s = range.start as usize;
            let e = range.end as usize;
            self.bytes_read
                .fetch_add((e - s) as u64, Ordering::Relaxed);
            self.gets.fetch_add(1, Ordering::Relaxed);
            let slice = self.data.slice(s..e);
            Box::pin(async move { Ok(slice) })
        }
    }

    #[test]
    fn v4_docs_expr_exactness_null_semantics_and_io_pruning_matrix() {
        // 49,152 rows = 6 pages of 8,192 rows, descending _timestamp.
        const N: usize = 49_152;
        let base_ts = 1_700_000_000_000_000i64;
        let mut ts_vals = Vec::with_capacity(N);
        let mut svc_vals: Vec<Option<String>> = Vec::with_capacity(N);
        let mut lvl_vals: Vec<Option<String>> = Vec::with_capacity(N);
        let mut msg_vals: Vec<Option<String>> = Vec::with_capacity(N);
        let mut path_vals: Vec<Option<String>> = Vec::with_capacity(N);
        let mut status_vals: Vec<Option<i64>> = Vec::with_capacity(N);
        let mut lat_vals: Vec<Option<f64>> = Vec::with_capacity(N);
        let mut ok_vals: Vec<Option<bool>> = Vec::with_capacity(N);
        let mut sparse_vals: Vec<Option<String>> = Vec::with_capacity(N);
        let mut src_vals = Vec::with_capacity(N);

        for i in 0..N {
            let page = i / 8_192;
            ts_vals.push(base_ts - (i as i64) * 1_000);
            let svc = if page == 4 && i % 17 == 0 {
                Some("rare_svc".to_string())
            } else if i % 10 == 0 {
                None
            } else {
                Some(format!("svc-{}", i % 5))
            };
            let lvl = if i % 23 == 0 {
                None
            } else if i % 7 == 0 {
                Some("ERROR".to_string())
            } else if i % 19 == 0 {
                Some("FATAL".to_string())
            } else {
                Some("INFO".to_string())
            };
            let msg = if i % 31 == 0 {
                None
            } else if i % 41 == 0 {
                Some(format!("request err-code-502 Timeout upstream id={i}"))
            } else if i % 53 == 0 {
                Some(format!("request err-code-503 deadlock id={i}"))
            } else {
                Some(format!("ok processed request payload padding_text_aaaaaaaa {i}"))
            };
            let path = if i % 13 == 0 {
                Some(format!("/api/v2/orders/{i}"))
            } else {
                Some(format!("/health/{i}"))
            };
            let status = if i % 29 == 0 {
                None
            } else if i % 11 == 0 {
                Some(500)
            } else if i % 17 == 0 {
                Some(502)
            } else {
                Some(200)
            };
            let lat = if i % 37 == 0 {
                None
            } else if i % 19 == 0 {
                Some(12.5)
            } else {
                Some(1.0)
            };
            let ok = if i % 43 == 0 {
                None
            } else {
                Some(i % 2 == 0)
            };
            let sparse = if page == 2 && i % 5 == 0 {
                Some("present".to_string())
            } else {
                None
            };
            src_vals.push(format!("{{\"i\":{i},\"pad\":\"{}\"}}", "x".repeat(120)));
            svc_vals.push(svc);
            lvl_vals.push(lvl);
            msg_vals.push(msg);
            path_vals.push(path);
            status_vals.push(status);
            lat_vals.push(lat);
            ok_vals.push(ok);
            sparse_vals.push(sparse);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("service", DataType::Utf8, true),
            Field::new("level", DataType::Utf8, true),
            Field::new("msg", DataType::Utf8, true),
            Field::new("path", DataType::Utf8, true),
            Field::new("status", DataType::Int64, true),
            Field::new("latency", DataType::Float64, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("sparse", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts_vals.clone())),
                Arc::new(StringArray::from(svc_vals.clone())),
                Arc::new(StringArray::from(lvl_vals.clone())),
                Arc::new(StringArray::from(msg_vals.clone())),
                Arc::new(StringArray::from(path_vals.clone())),
                Arc::new(Int64Array::from(status_vals.clone())),
                Arc::new(Float64Array::from(lat_vals.clone())),
                Arc::new(BooleanArray::from(ok_vals.clone())),
                Arc::new(StringArray::from(sparse_vals.clone())),
            ],
        )
        .unwrap();

        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, src_vals, None).unwrap();
        let fin = w.finish().unwrap();
        let file_bytes = Bytes::from(fin.output.to_bytes().unwrap());

        let bytes_read = Arc::new(AtomicU64::new(0));
        let gets = Arc::new(AtomicU64::new(0));
        let src: Arc<dyn VixRangeSource> = Arc::new(CountingSource {
            data: file_bytes.clone(),
            bytes_read: Arc::clone(&bytes_read),
            gets: Arc::clone(&gets),
        });
        let v4 = VixDocsV4::open_ranged(src).unwrap();

        let check_expr = |label: &str,
                          expr: &VixV4DocsExpr,
                          ts_clamp: Option<(i64, i64)>,
                          oracle: &dyn Fn(usize) -> bool| {
            let expected_ids: Vec<u32> = (0..N)
                .filter(|&i| {
                    let ts_ok = ts_clamp.is_none_or(|(lo, hi)| ts_vals[i] >= lo && ts_vals[i] < hi);
                    ts_ok && oracle(i)
                })
                .map(|i| i as u32)
                .collect();
            let actual_ids = v4
                .eval_docs_expr_row_ids(expr, ts_clamp)
                .unwrap()
                .expect(label);
            assert_eq!(actual_ids, expected_ids, "{label}: row_ids mismatch");

            let actual_count = v4
                .eval_docs_expr_count(expr, ts_clamp)
                .unwrap()
                .expect(label);
            assert_eq!(
                actual_count,
                expected_ids.len() as u64,
                "{label}: count mismatch"
            );

            let expected_desc: Vec<(i64, u32)> = expected_ids
                .iter()
                .take(25)
                .map(|&id| (ts_vals[id as usize], id))
                .collect();
            let actual_desc = v4
                .eval_docs_expr_top_n(expr, ts_clamp, 25, false)
                .unwrap()
                .expect(label);
            assert_eq!(actual_desc, expected_desc, "{label}: top_n DESC mismatch");

            let expected_asc: Vec<(i64, u32)> = expected_ids
                .iter()
                .rev()
                .take(25)
                .map(|&id| (ts_vals[id as usize], id))
                .collect();
            let actual_asc = v4
                .eval_docs_expr_top_n(expr, ts_clamp, 25, true)
                .unwrap()
                .expect(label);
            assert_eq!(actual_asc, expected_asc, "{label}: top_n ASC mismatch");

            let h_min = base_ts - (N as i64) * 1_000;
            let h_width = 5_000_000u64;
            let h_buckets = 12usize;
            let mut expected_hist = vec![0u64; h_buckets];
            for &id in &expected_ids {
                let off = ts_vals[id as usize] - h_min;
                if off >= 0 {
                    let b = (off / h_width as i64) as usize;
                    if b < h_buckets {
                        expected_hist[b] += 1;
                    }
                }
            }
            let actual_hist = v4
                .eval_docs_expr_histogram(expr, ts_clamp, h_min, h_width, h_buckets, 0)
                .unwrap()
                .expect(label);
            assert_eq!(actual_hist, expected_hist, "{label}: histogram mismatch");
        };

        let e1 = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrIn {
                column: "level".into(),
                values: vec!["ERROR".into(), "FATAL".into()],
                negated: false,
            },
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("msg", "timeout", true)),
            VixV4DocsExpr::IntIn {
                column: "status".into(),
                i64_values: vec![200, 500],
                u64_values: vec![200, 500],
                negated: false,
            },
        ]);
        check_expr("and_in_substr_int", &e1, None, &|i| {
            matches!(lvl_vals[i].as_deref(), Some("ERROR" | "FATAL"))
                && msg_vals[i]
                    .as_deref()
                    .is_some_and(|s| s.to_ascii_lowercase().contains("timeout"))
                && matches!(status_vals[i], Some(200 | 500))
        });

        let re = Arc::new(regex::Regex::new("err-code-50[23]").unwrap());
        let e2 = VixV4DocsExpr::Or(vec![
            VixV4DocsExpr::And(vec![
                VixV4DocsExpr::StrPrefix {
                    column: "path".into(),
                    prefix: "/api/v2/".into(),
                },
                VixV4DocsExpr::StrPred(VixV4StrPredicate::regex("msg", "err-code-50[23]", re, false)),
            ]),
            VixV4DocsExpr::And(vec![
                VixV4DocsExpr::FloatIn {
                    column: "latency".into(),
                    values: vec![12.5],
                    negated: false,
                },
                VixV4DocsExpr::BoolIn {
                    column: "ok".into(),
                    values: vec![true],
                    negated: false,
                },
            ]),
        ]);
        let clamp = Some((base_ts - 35_000_000, base_ts - 5_000_000));
        check_expr("or_prefix_regex_float_bool_clamped", &e2, clamp, &|i| {
            let left = path_vals[i].as_deref().is_some_and(|p| p.starts_with("/api/v2/"))
                && msg_vals[i]
                    .as_deref()
                    .is_some_and(|m| m.contains("err-code-502") || m.contains("err-code-503"));
            let right = lat_vals[i] == Some(12.5) && ok_vals[i] == Some(true);
            left || right
        });

        let e3 = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrNotEq {
                column: "service".into(),
                value: "svc-0".into(),
            },
            VixV4DocsExpr::StrIn {
                column: "level".into(),
                values: vec!["INFO".into()],
                negated: true,
            },
            VixV4DocsExpr::IsNotNull {
                column: "sparse".into(),
            },
        ]);
        check_expr("not_eq_not_in_is_not_null", &e3, None, &|i| {
            svc_vals[i].as_deref().is_some_and(|s| s != "svc-0")
                && lvl_vals[i].as_deref().is_some_and(|s| s != "INFO")
                && sparse_vals[i].is_some()
        });

        let bytes_before = bytes_read.load(Ordering::Relaxed);
        let absent_eq = VixV4DocsExpr::StrEq {
            column: "nonexistent".into(),
            value: "x".into(),
        };
        assert_eq!(v4.eval_docs_expr_count(&absent_eq, None).unwrap(), Some(0));
        assert_eq!(
            bytes_read.load(Ordering::Relaxed),
            bytes_before,
            "absent column on columns_complete v4 must read 0 bytes"
        );
        let absent_is_null = VixV4DocsExpr::IsNull {
            column: "nonexistent".into(),
        };
        assert_eq!(
            v4.eval_docs_expr_count(&absent_is_null, None).unwrap(),
            Some(N as u64)
        );
        let mismatch = VixV4DocsExpr::StrEq {
            column: "status".into(),
            value: "500".into(),
        };
        assert!(v4.eval_docs_expr_count(&mismatch, None).unwrap().is_none());

        let rare_and_msg = VixV4DocsExpr::And(vec![
            VixV4DocsExpr::StrEq {
                column: "service".into(),
                value: "rare_svc".into(),
            },
            VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("msg", "deadlock", false)),
        ]);
        v4.eval_docs_expr_count(&rare_and_msg, None).unwrap();
        let b0 = bytes_read.load(Ordering::Relaxed);
        let rare_cnt = v4.eval_docs_expr_count(&rare_and_msg, None).unwrap().unwrap();
        let rare_bytes = bytes_read.load(Ordering::Relaxed) - b0;
        let msg_only = VixV4DocsExpr::StrPred(VixV4StrPredicate::substring("msg", "deadlock", false));
        let b1 = bytes_read.load(Ordering::Relaxed);
        let _ = v4.eval_docs_expr_count(&msg_only, None).unwrap().unwrap();
        let full_msg_bytes = bytes_read.load(Ordering::Relaxed) - b1;
        assert_eq!(
            rare_cnt as usize,
            (0..N)
                .filter(|&i| svc_vals[i].as_deref() == Some("rare_svc")
                    && msg_vals[i].as_deref().is_some_and(|m| m.contains("deadlock")))
                .count()
        );
        assert!(
            rare_bytes * 2 < full_msg_bytes,
            "short-circuit AND read {rare_bytes} B vs full msg scan {full_msg_bytes} B — expected >2x IO pruning"
        );
    }
}
