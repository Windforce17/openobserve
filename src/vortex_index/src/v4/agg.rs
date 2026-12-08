// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Native Format Version 4 page-level Partial Aggregation engine.
//!
//! Eliminates DataFusion's row-at-a-time string hashing (`time_calculating_group_ids`),
//! `StringViewArray` materialization, `CAST(duration AS Float64)` allocations,
//! `CASE WHEN span_status = 'ERROR'` per-row string comparisons, and 2-pass `Gather`
//! scatter-gather overhead by aggregating directly over v4's `Constant`, `DictUtf8`,
//! `AllNull`, and primitive numeric pages:
//! - `Constant` key page (or 0-key global agg): 1 group lookup per 8,192 rows + tight
//!   contiguous slice accumulation (O(1) on `Constant` value pages!).
//! - `DictUtf8` key page (1-key or 2-key dict pairs): resolves each distinct dictionary
//!   entry to its partition-global `group_id` ONCE per 8,192-row page, then aggregates
//!   into tiny L1-resident local accumulators indexed by `u32` dict code!
//! - `SumCaseEqStr` (`SUM(CASE WHEN col = 'X' THEN 1 ELSE 0 END)`): skips entire `AllNull`,
//!   non-matching `Constant`, and non-matching `DictUtf8` pages in O(1) without scanning rows!
//! - `CollectF64` (`__oo_shared_percentiles` / TDigest): scatters decoded numeric values per
//!   active dict slot and emits one batched `push_slice` per group per page (cutting dynamic
//!   virtual dispatch by ~1,000x!).
//! - Selective filters (`column_bounds` / `str_predicates`): two-phase late materialization
//!   with 64 KiB coalescing gap, reusing bound-decoded arrays and fetching key/agg columns
//!   only for pages with surviving rows!
//! - High-cardinality safety: exposes `estimated_bytes()`, `clear()`, and per-wave flush hook
//!   so callers can enforce DataFusion `MemoryPool` bounds and early-emit partial batches.

use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, atomic::Ordering},
};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray, StringViewArray, UInt32Array, UInt64Array,
};
use bytes::Bytes;
use rapidhash::fast::GlobalState;
use zstd::bulk::Decompressor;

use super::{
    codec::{
        DictPageView, PageCodec, decode_column_page_with_options, decode_dict_utf8_view,
        decode_utf8_constant_scalar,
    },
    meta::{ColDType, PageMeta, StatScalar},
    reader::{
        ACTIVE_V4_SCANS, ActiveScanGuard, VixDocsV4, VixV4StrPredicate, apply_column_bound_mask,
        page_fully_satisfies_bound,
    },
};
use crate::{
    TIMESTAMP_COL_NAME,
    docs::ColumnBound,
    error::{Result, VixError},
    source::check_read_cancelled,
};

/// Default coalescing gap for `cols_v4` analytical column reads (matches `VixV4ScanOptions`).
const AGG_COLS_COALESCE_GAP_BYTES: u64 = 64 * 1024;

/// Logical grouping key type supported by `v4::agg`.
/// 32-bit variants (`I32`, `U32`) require exact 32-bit physical storage so wider 64-bit files
/// transparently fall back to DataFusion's checked cast instead of silently truncating.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V4GroupKeyKind {
    Utf8,
    I64,
    I32,
    U64,
    U32,
    Bool,
}

/// Grouping key column specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V4GroupKeySpec {
    pub column: String,
    pub kind: V4GroupKeyKind,
}

/// Scalar type for `MIN` / `MAX` aggregates (32-bit variants require exact 32-bit physical storage).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V4ScalarKind {
    I64,
    I32,
    U64,
    U32,
    F64,
    F32,
    Utf8,
}

/// One partial aggregate expression executed inside `VixDocsV4::partial_aggregate_into`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum V4AggExprSpec {
    /// `COUNT(*)` / `COUNT(1)` / `COUNT(non-null literal)`.
    CountAll,
    /// `COUNT(col)` (counts non-null values).
    CountCol { col: String },
    /// `SUM(col)` accumulating into signed 64-bit integer (`Option<i64>`).
    SumI64 { col: String },
    /// `SUM(col)` accumulating into unsigned 64-bit integer (`Option<u64>`).
    SumU64 { col: String },
    /// `SUM(col)` accumulating into 64-bit float (`Option<f64>`).
    SumF64 { col: String },
    /// `AVG(col)` producing DataFusion's `(count: u64, sum: f64)` partial state.
    AvgF64 { col: String },
    /// `MIN(col)` for primitive or UTF-8 columns.
    Min { col: String, kind: V4ScalarKind },
    /// `MAX(col)` for primitive or UTF-8 columns.
    Max { col: String, kind: V4ScalarKind },
    /// `SUM(CASE WHEN col = lit THEN then_val [ELSE else_val] END)`.
    SumCaseEqStr {
        col: String,
        lit: String,
        then_val: i64,
        else_val: Option<i64>,
    },
    /// Stream non-null numeric values cast to `f64` into `V4F64Sink` (for `__oo_shared_percentiles`).
    CollectF64 { col: String },
}

impl V4AggExprSpec {
    pub fn input_column(&self) -> Option<&str> {
        match self {
            Self::CountAll => None,
            Self::CountCol { col }
            | Self::SumI64 { col }
            | Self::SumU64 { col }
            | Self::SumF64 { col }
            | Self::AvgF64 { col }
            | Self::Min { col, .. }
            | Self::Max { col, .. }
            | Self::SumCaseEqStr { col, .. }
            | Self::CollectF64 { col } => Some(col.as_str()),
        }
    }
}

/// Parameters for one `.vix v4` file's partial aggregation.
pub struct V4AggQuery<'a> {
    pub keys: &'a [V4GroupKeySpec],
    pub aggs: &'a [V4AggExprSpec],
    pub page_range: Range<usize>,
    pub timestamp_filter: Option<(i64, i64)>,
    pub column_bounds: &'a [ColumnBound],
    pub str_predicates: &'a [VixV4StrPredicate],
    pub selection: Option<&'a [u64]>,
}

/// Outcome of attempting native v4 partial aggregation on one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V4AggOutcome {
    /// File was aggregated cleanly into `V4AggTable` (including 0-row pruned files).
    Completed,
    /// File was ineligible (e.g. non-complete absent column or incompatible physical dtype);
    /// `V4AggTable` was NOT modified and the caller must run standard DataFusion fallback.
    Fallback,
}

/// Group key value stored inside `V4AggTable`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum V4KeyVal {
    Null,
    Str(Arc<str>),
    I64(i64),
    U64(u64),
    Bool(bool),
}

impl V4KeyVal {
    #[inline]
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Str(s) => s.len() + 16,
            _ => 0,
        }
    }
}

/// Column-major accumulator storage for one aggregate slot across all groups in a partition.
#[derive(Debug, Clone)]
pub enum V4AggColState {
    Count(Vec<u64>),
    SumI64(Vec<Option<i64>>),
    SumU64(Vec<Option<u64>>),
    SumF64(Vec<Option<f64>>),
    AvgF64 { counts: Vec<u64>, sums: Vec<f64> },
    MinMaxI64(Vec<Option<i64>>),
    MinMaxU64(Vec<Option<u64>>),
    MinMaxF64(Vec<Option<f64>>),
    MinMaxStr(Vec<Option<String>>),
    CollectF64,
}

impl V4AggColState {
    fn new_for_spec(spec: &V4AggExprSpec) -> Self {
        match spec {
            V4AggExprSpec::CountAll | V4AggExprSpec::CountCol { .. } => Self::Count(Vec::new()),
            V4AggExprSpec::SumI64 { .. } | V4AggExprSpec::SumCaseEqStr { .. } => {
                Self::SumI64(Vec::new())
            }
            V4AggExprSpec::SumU64 { .. } => Self::SumU64(Vec::new()),
            V4AggExprSpec::SumF64 { .. } => Self::SumF64(Vec::new()),
            V4AggExprSpec::AvgF64 { .. } => Self::AvgF64 {
                counts: Vec::new(),
                sums: Vec::new(),
            },
            V4AggExprSpec::Min { kind, .. } | V4AggExprSpec::Max { kind, .. } => match kind {
                V4ScalarKind::I64 | V4ScalarKind::I32 => Self::MinMaxI64(Vec::new()),
                V4ScalarKind::U64 | V4ScalarKind::U32 => Self::MinMaxU64(Vec::new()),
                V4ScalarKind::F64 | V4ScalarKind::F32 => Self::MinMaxF64(Vec::new()),
                V4ScalarKind::Utf8 => Self::MinMaxStr(Vec::new()),
            },
            V4AggExprSpec::CollectF64 { .. } => Self::CollectF64,
        }
    }

    #[inline]
    fn push_default(&mut self) {
        match self {
            Self::Count(v) => v.push(0),
            Self::SumI64(v) => v.push(None),
            Self::SumU64(v) => v.push(None),
            Self::SumF64(v) => v.push(None),
            Self::AvgF64 { counts, sums } => {
                counts.push(0);
                sums.push(0.0);
            }
            Self::MinMaxI64(v) => v.push(None),
            Self::MinMaxU64(v) => v.push(None),
            Self::MinMaxF64(v) => v.push(None),
            Self::MinMaxStr(v) => v.push(None),
            Self::CollectF64 => {}
        }
    }

    fn clear_and_shrink(&mut self) {
        match self {
            Self::Count(v) => {
                v.clear();
                v.shrink_to_fit();
            }
            Self::SumI64(v) | Self::MinMaxI64(v) => {
                v.clear();
                v.shrink_to_fit();
            }
            Self::SumU64(v) | Self::MinMaxU64(v) => {
                v.clear();
                v.shrink_to_fit();
            }
            Self::SumF64(v) | Self::MinMaxF64(v) => {
                v.clear();
                v.shrink_to_fit();
            }
            Self::AvgF64 { counts, sums } => {
                counts.clear();
                counts.shrink_to_fit();
                sums.clear();
                sums.shrink_to_fit();
            }
            Self::MinMaxStr(v) => {
                v.clear();
                v.shrink_to_fit();
            }
            Self::CollectF64 => {}
        }
    }

    fn estimated_bytes(&self) -> usize {
        match self {
            Self::Count(v) => v.capacity() * std::mem::size_of::<u64>(),
            Self::SumI64(v) | Self::MinMaxI64(v) => {
                v.capacity() * std::mem::size_of::<Option<i64>>()
            }
            Self::SumU64(v) | Self::MinMaxU64(v) => {
                v.capacity() * std::mem::size_of::<Option<u64>>()
            }
            Self::SumF64(v) | Self::MinMaxF64(v) => {
                v.capacity() * std::mem::size_of::<Option<f64>>()
            }
            Self::AvgF64 { counts, sums } => {
                counts.capacity() * std::mem::size_of::<u64>()
                    + sums.capacity() * std::mem::size_of::<f64>()
            }
            Self::MinMaxStr(v) => {
                v.capacity() * std::mem::size_of::<Option<String>>()
                    + v.iter()
                        .filter_map(|s| s.as_ref().map(String::capacity))
                        .sum::<usize>()
            }
            Self::CollectF64 => 0,
        }
    }
}

/// Sink receiving decoded `f64` values for `V4AggExprSpec::CollectF64` (e.g. TDigest).
pub trait V4F64Sink {
    fn on_new_group(&mut self, _group_id: usize) {}
    fn push_value(&mut self, agg_idx: usize, group_id: usize, value: f64);
    fn push_slice(&mut self, agg_idx: usize, group_id: usize, values: &[f64]) {
        for &v in values {
            self.push_value(agg_idx, group_id, v);
        }
    }
}

/// Zero-overhead sink for queries without `CollectF64`.
#[derive(Debug, Default)]
pub struct NoopF64Sink;
impl V4F64Sink for NoopF64Sink {
    #[inline]
    fn push_value(&mut self, _agg_idx: usize, _group_id: usize, _value: f64) {}
}

/// Partition-scoped hash table + column-major accumulator arrays shared across all v4 files
/// in a DataFusion partition.
#[derive(Debug)]
pub struct V4AggTable {
    key_count: usize,
    key0_gid: Option<usize>,
    /// Zero-allocation `&str` lookup for 1-key UTF-8 grouping (hottest path: `service_name`, `action`).
    str1_non_null: HashMap<Arc<str>, usize, GlobalState>,
    str1_null_gid: Option<usize>,
    gen1_map: HashMap<V4KeyVal, usize, GlobalState>,
    gen2_map: HashMap<(V4KeyVal, V4KeyVal), usize, GlobalState>,
    /// Running estimate of heap bytes held by string group keys.
    key_heap_bytes: usize,
    /// Column-major group key vectors (`key_cols[k][group_id]`).
    pub key_cols: Vec<Vec<V4KeyVal>>,
    /// Column-major aggregate state vectors (`agg_cols[agg_idx]`).
    pub agg_cols: Vec<V4AggColState>,
    pub num_groups: usize,
}

impl V4AggTable {
    pub fn new(keys: &[V4GroupKeySpec], aggs: &[V4AggExprSpec]) -> Self {
        Self {
            key_count: keys.len(),
            key0_gid: None,
            str1_non_null: HashMap::with_hasher(GlobalState::default()),
            str1_null_gid: None,
            gen1_map: HashMap::with_hasher(GlobalState::default()),
            gen2_map: HashMap::with_hasher(GlobalState::default()),
            key_heap_bytes: 0,
            key_cols: (0..keys.len()).map(|_| Vec::new()).collect(),
            agg_cols: aggs.iter().map(V4AggColState::new_for_spec).collect(),
            num_groups: 0,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.num_groups == 0
    }

    /// Clear all accumulated groups and release heap allocations (used after early-emit flush).
    pub fn clear(&mut self) {
        self.key0_gid = None;
        self.str1_non_null.clear();
        self.str1_non_null.shrink_to_fit();
        self.str1_null_gid = None;
        self.gen1_map.clear();
        self.gen1_map.shrink_to_fit();
        self.gen2_map.clear();
        self.gen2_map.shrink_to_fit();
        self.key_heap_bytes = 0;
        for col in &mut self.key_cols {
            col.clear();
            col.shrink_to_fit();
        }
        for col in &mut self.agg_cols {
            col.clear_and_shrink();
        }
        self.num_groups = 0;
    }

    /// Approximate heap bytes currently owned by this aggregation table (for `MemoryPool` accounting).
    pub fn estimated_bytes(&self) -> usize {
        let map_bytes = self.str1_non_null.capacity()
            * (std::mem::size_of::<(Arc<str>, usize)>() + 8)
            + self.gen1_map.capacity() * (std::mem::size_of::<(V4KeyVal, usize)>() + 8)
            + self.gen2_map.capacity()
                * (std::mem::size_of::<((V4KeyVal, V4KeyVal), usize)>() + 8);
        let key_vec_bytes: usize = self
            .key_cols
            .iter()
            .map(|v| v.capacity() * std::mem::size_of::<V4KeyVal>())
            .sum();
        let agg_bytes: usize = self.agg_cols.iter().map(V4AggColState::estimated_bytes).sum();
        map_bytes + key_vec_bytes + self.key_heap_bytes + agg_bytes
    }

    #[inline]
    fn alloc_group(&mut self, sink: &mut dyn V4F64Sink) -> usize {
        let gid = self.num_groups;
        self.num_groups += 1;
        for col in &mut self.agg_cols {
            col.push_default();
        }
        sink.on_new_group(gid);
        gid
    }

    #[inline]
    fn intern_key0(&mut self, sink: &mut dyn V4F64Sink) -> usize {
        if let Some(gid) = self.key0_gid {
            return gid;
        }
        let gid = self.alloc_group(sink);
        self.key0_gid = Some(gid);
        gid
    }

    #[inline]
    fn intern_str1(&mut self, val: Option<&str>, sink: &mut dyn V4F64Sink) -> usize {
        match val {
            None => {
                if let Some(gid) = self.str1_null_gid {
                    return gid;
                }
                let gid = self.alloc_group(sink);
                self.key_cols[0].push(V4KeyVal::Null);
                self.str1_null_gid = Some(gid);
                gid
            }
            Some(s) => {
                if let Some(&gid) = self.str1_non_null.get(s) {
                    return gid;
                }
                let gid = self.alloc_group(sink);
                let arc: Arc<str> = Arc::from(s);
                self.key_heap_bytes += s.len() + 16;
                self.key_cols[0].push(V4KeyVal::Str(Arc::clone(&arc)));
                self.str1_non_null.insert(arc, gid);
                gid
            }
        }
    }

    #[inline]
    fn intern_gen1(&mut self, val: V4KeyVal, sink: &mut dyn V4F64Sink) -> usize {
        if let V4KeyVal::Str(ref s) = val {
            return self.intern_str1(Some(s.as_ref()), sink);
        }
        if let Some(&gid) = self.gen1_map.get(&val) {
            return gid;
        }
        let gid = self.alloc_group(sink);
        self.key_heap_bytes += val.heap_bytes();
        self.key_cols[0].push(val.clone());
        self.gen1_map.insert(val, gid);
        gid
    }

    #[inline]
    fn intern_gen2(&mut self, k0: V4KeyVal, k1: V4KeyVal, sink: &mut dyn V4F64Sink) -> usize {
        let pair = (k0, k1);
        if let Some(&gid) = self.gen2_map.get(&pair) {
            return gid;
        }
        let gid = self.alloc_group(sink);
        self.key_heap_bytes += pair.0.heap_bytes() + pair.1.heap_bytes();
        self.key_cols[0].push(pair.0.clone());
        self.key_cols[1].push(pair.1.clone());
        self.gen2_map.insert(pair, gid);
        gid
    }

    #[inline]
    fn add_count(&mut self, agg_idx: usize, gid: usize, delta: u64) {
        if let V4AggColState::Count(v) = &mut self.agg_cols[agg_idx] {
            v[gid] += delta;
        }
    }

    #[inline]
    fn add_sum_i64(&mut self, agg_idx: usize, gid: usize, delta: i64) {
        if let V4AggColState::SumI64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].unwrap_or(0).wrapping_add(delta));
        }
    }

    #[inline]
    fn add_sum_u64(&mut self, agg_idx: usize, gid: usize, delta: u64) {
        if let V4AggColState::SumU64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].unwrap_or(0).wrapping_add(delta));
        }
    }

    #[inline]
    fn add_sum_f64(&mut self, agg_idx: usize, gid: usize, delta: f64) {
        if let V4AggColState::SumF64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].unwrap_or(0.0) + delta);
        }
    }

    #[inline]
    fn add_avg_f64(&mut self, agg_idx: usize, gid: usize, count: u64, sum: f64) {
        if count == 0 {
            return;
        }
        if let V4AggColState::AvgF64 { counts, sums } = &mut self.agg_cols[agg_idx] {
            counts[gid] += count;
            sums[gid] += sum;
        }
    }

    #[inline]
    fn update_min_i64(&mut self, agg_idx: usize, gid: usize, val: i64) {
        if let V4AggColState::MinMaxI64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].map_or(val, |cur| cur.min(val)));
        }
    }

    #[inline]
    fn update_max_i64(&mut self, agg_idx: usize, gid: usize, val: i64) {
        if let V4AggColState::MinMaxI64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].map_or(val, |cur| cur.max(val)));
        }
    }

    #[inline]
    fn update_min_u64(&mut self, agg_idx: usize, gid: usize, val: u64) {
        if let V4AggColState::MinMaxU64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].map_or(val, |cur| cur.min(val)));
        }
    }

    #[inline]
    fn update_max_u64(&mut self, agg_idx: usize, gid: usize, val: u64) {
        if let V4AggColState::MinMaxU64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(v[gid].map_or(val, |cur| cur.max(val)));
        }
    }

    #[inline]
    fn update_min_f64(&mut self, agg_idx: usize, gid: usize, val: f64) {
        if let V4AggColState::MinMaxF64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(match v[gid] {
                None => val,
                Some(cur) => {
                    if val.total_cmp(&cur).is_lt() {
                        val
                    } else {
                        cur
                    }
                }
            });
        }
    }

    #[inline]
    fn update_max_f64(&mut self, agg_idx: usize, gid: usize, val: f64) {
        if let V4AggColState::MinMaxF64(v) = &mut self.agg_cols[agg_idx] {
            v[gid] = Some(match v[gid] {
                None => val,
                Some(cur) => {
                    if val.total_cmp(&cur).is_gt() {
                        val
                    } else {
                        cur
                    }
                }
            });
        }
    }

    #[inline]
    fn update_min_str(&mut self, agg_idx: usize, gid: usize, val: &str) {
        if let V4AggColState::MinMaxStr(v) = &mut self.agg_cols[agg_idx] {
            match &mut v[gid] {
                None => v[gid] = Some(val.to_string()),
                Some(cur) => {
                    if val < cur.as_str() {
                        cur.clear();
                        cur.push_str(val);
                    }
                }
            }
        }
    }

    #[inline]
    fn update_max_str(&mut self, agg_idx: usize, gid: usize, val: &str) {
        if let V4AggColState::MinMaxStr(v) = &mut self.agg_cols[agg_idx] {
            match &mut v[gid] {
                None => v[gid] = Some(val.to_string()),
                Some(cur) => {
                    if val > cur.as_str() {
                        cur.clear();
                        cur.push_str(val);
                    }
                }
            }
        }
    }
}

/// Decoded physical column representation for one 8,192-row page (shared across keys & aggs).
enum DecodedColPage {
    AllNull,
    ConstUtf8 {
        val: Arc<str>,
        nulls: Option<arrow::buffer::NullBuffer>,
    },
    DictUtf8(DictPageView),
    Array(ArrayRef),
}

impl DecodedColPage {
    #[inline]
    fn key_val_at(&self, r: usize, kind: V4GroupKeyKind) -> V4KeyVal {
        match self {
            Self::AllNull => V4KeyVal::Null,
            Self::ConstUtf8 { val, nulls } => {
                if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                    V4KeyVal::Null
                } else {
                    V4KeyVal::Str(Arc::clone(val))
                }
            }
            Self::DictUtf8(view) => {
                let c = view.codes[r];
                if c == u32::MAX {
                    V4KeyVal::Null
                } else {
                    V4KeyVal::Str(Arc::from(view.dict_value(c as usize)))
                }
            }
            Self::Array(arr) => {
                if arr.is_null(r) {
                    return V4KeyVal::Null;
                }
                match kind {
                    V4GroupKeyKind::Utf8 => {
                        if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
                            V4KeyVal::Str(Arc::from(a.value(r)))
                        } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                            V4KeyVal::Str(Arc::from(a.value(r)))
                        } else {
                            V4KeyVal::Null
                        }
                    }
                    V4GroupKeyKind::I64 | V4GroupKeyKind::I32 => {
                        if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                            V4KeyVal::I64(a.value(r))
                        } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                            V4KeyVal::I64(i64::from(a.value(r)))
                        } else {
                            V4KeyVal::Null
                        }
                    }
                    V4GroupKeyKind::U64 | V4GroupKeyKind::U32 => {
                        if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
                            V4KeyVal::U64(a.value(r))
                        } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
                            V4KeyVal::U64(u64::from(a.value(r)))
                        } else {
                            V4KeyVal::Null
                        }
                    }
                    V4GroupKeyKind::Bool => {
                        if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
                            V4KeyVal::Bool(a.value(r))
                        } else {
                            V4KeyVal::Null
                        }
                    }
                }
            }
        }
    }
}

/// Grouping layout resolved ONCE per 8,192-row page (borrows reusable scratch buffers).
enum PageGrouping<'a> {
    Single {
        gid: usize,
        surviving_rows: u64,
    },
    Dict1 {
        view: &'a DictPageView,
        local_to_global: &'a [usize],
        local_counts: &'a [u64],
    },
    PerSurvivingRow {
        gids: &'a [usize],
    },
}

fn check_key_dtype_compat(dtype: ColDType, kind: V4GroupKeyKind) -> bool {
    match kind {
        V4GroupKeyKind::Utf8 => dtype == ColDType::Utf8,
        V4GroupKeyKind::I64 => matches!(dtype, ColDType::Int64 | ColDType::Int32),
        V4GroupKeyKind::I32 => dtype == ColDType::Int32,
        V4GroupKeyKind::U64 => matches!(dtype, ColDType::UInt64 | ColDType::UInt32),
        V4GroupKeyKind::U32 => dtype == ColDType::UInt32,
        V4GroupKeyKind::Bool => dtype == ColDType::Boolean,
    }
}

fn check_agg_dtype_compat(dtype: ColDType, spec: &V4AggExprSpec) -> bool {
    match spec {
        V4AggExprSpec::CountAll | V4AggExprSpec::CountCol { .. } => true,
        V4AggExprSpec::SumI64 { .. } => matches!(dtype, ColDType::Int64 | ColDType::Int32),
        V4AggExprSpec::SumU64 { .. } => matches!(dtype, ColDType::UInt64 | ColDType::UInt32),
        V4AggExprSpec::SumF64 { .. }
        | V4AggExprSpec::AvgF64 { .. }
        | V4AggExprSpec::CollectF64 { .. } => matches!(
            dtype,
            ColDType::Int64
                | ColDType::Int32
                | ColDType::UInt64
                | ColDType::UInt32
                | ColDType::Float64
                | ColDType::Float32
        ),
        V4AggExprSpec::Min { kind, .. } | V4AggExprSpec::Max { kind, .. } => match kind {
            V4ScalarKind::I64 => matches!(dtype, ColDType::Int64 | ColDType::Int32),
            V4ScalarKind::I32 => dtype == ColDType::Int32,
            V4ScalarKind::U64 => matches!(dtype, ColDType::UInt64 | ColDType::UInt32),
            V4ScalarKind::U32 => dtype == ColDType::UInt32,
            V4ScalarKind::F64 => matches!(dtype, ColDType::Float64 | ColDType::Float32),
            V4ScalarKind::F32 => dtype == ColDType::Float32,
            V4ScalarKind::Utf8 => dtype == ColDType::Utf8,
        },
        V4AggExprSpec::SumCaseEqStr { .. } => dtype == ColDType::Utf8,
    }
}

fn is_reserved_absent_unsafe(name: &str) -> bool {
    matches!(
        name,
        TIMESTAMP_COL_NAME | crate::SOURCE_COL_NAME | crate::ORIGINAL_DATA_COL_NAME | "_o2_id"
    )
}

/// Fetch ranges in byte-bounded chunks (`<= cap`) using `AGG_COLS_COALESCE_GAP_BYTES` (64 KiB).
fn fetch_ranges_bounded(
    storage: &super::reader::V4Storage,
    ranges: Vec<Range<u64>>,
    cap_bytes: u64,
) -> Result<Vec<Bytes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let total: u64 = ranges.iter().map(|r| r.end - r.start).sum();
    if total <= cap_bytes || ranges.len() <= 1 {
        return storage.fetch_many(ranges, AGG_COLS_COALESCE_GAP_BYTES);
    }
    let mut out = Vec::with_capacity(ranges.len());
    let mut start = 0usize;
    while start < ranges.len() {
        let mut acc = 0u64;
        let mut end = start;
        while end < ranges.len() {
            let len = ranges[end].end - ranges[end].start;
            if end > start && acc + len > cap_bytes {
                break;
            }
            acc += len;
            end += 1;
        }
        let chunk = storage.fetch_many(ranges[start..end].to_vec(), AGG_COLS_COALESCE_GAP_BYTES)?;
        out.extend(chunk);
        start = end;
    }
    Ok(out)
}

impl VixDocsV4 {
    /// Execute native page-level partial aggregation directly into `table` + `f64_sink`.
    pub fn partial_aggregate_into(
        &self,
        query: &V4AggQuery<'_>,
        table: &mut V4AggTable,
        f64_sink: &mut dyn V4F64Sink,
    ) -> Result<V4AggOutcome> {
        struct DynSinkWrap<'a>(&'a mut dyn V4F64Sink);
        impl V4F64Sink for DynSinkWrap<'_> {
            #[inline]
            fn on_new_group(&mut self, group_id: usize) {
                self.0.on_new_group(group_id);
            }
            #[inline]
            fn push_value(&mut self, agg_idx: usize, group_id: usize, value: f64) {
                self.0.push_value(agg_idx, group_id, value);
            }
            #[inline]
            fn push_slice(&mut self, agg_idx: usize, group_id: usize, values: &[f64]) {
                self.0.push_slice(agg_idx, group_id, values);
            }
        }
        let mut wrapped = DynSinkWrap(f64_sink);
        self.partial_aggregate_into_with_hook(query, table, &mut wrapped, &mut |_, _| Ok(()))
    }

    /// Execute native page-level partial aggregation directly into `table` + `f64_sink`,
    /// invoking `on_after_page` after each aggregated page so callers can enforce `MemoryPool`
    /// accounting and trigger early-emit flushing on high-cardinality `GROUP BY` queries.
    pub fn partial_aggregate_into_with_hook<S: V4F64Sink>(
        &self,
        query: &V4AggQuery<'_>,
        table: &mut V4AggTable,
        f64_sink: &mut S,
        on_after_page: &mut dyn FnMut(&mut V4AggTable, &mut S) -> Result<()>,
    ) -> Result<V4AggOutcome> {
        if query.keys.len() > 2 || table.key_count != query.keys.len() {
            return Ok(V4AggOutcome::Fallback);
        }
        let meta = &self.shared.meta;
        if meta.row_count == 0 {
            return Ok(V4AggOutcome::Completed);
        }

        // 1. Validate EVERY referenced column's presence and physical dtype BEFORE touching state.
        // Assign dense local column slots `0..needed_col_indices.len()` so per-page decode uses
        // a tiny stack/reused `Vec<Option<DecodedColPage>>` instead of a fresh `HashMap`!
        let mut needed_col_indices: Vec<usize> = Vec::new();
        let mut add_needed = |cidx: usize| -> usize {
            if let Some(pos) = needed_col_indices.iter().position(|&x| x == cidx) {
                pos
            } else {
                let pos = needed_col_indices.len();
                needed_col_indices.push(cidx);
                pos
            }
        };

        let mut key_local_slots: Vec<Option<usize>> = Vec::with_capacity(query.keys.len());
        let mut key_col_indices: Vec<Option<usize>> = Vec::with_capacity(query.keys.len());
        for k in query.keys {
            if is_reserved_absent_unsafe(&k.column) && k.column != TIMESTAMP_COL_NAME {
                return Ok(V4AggOutcome::Fallback);
            }
            match meta.find_column(&k.column) {
                Some((idx, entry)) => {
                    if !check_key_dtype_compat(entry.dtype, k.kind) {
                        return Ok(V4AggOutcome::Fallback);
                    }
                    let slot = add_needed(idx);
                    key_col_indices.push(Some(idx));
                    key_local_slots.push(Some(slot));
                }
                None if meta.columns_complete && !is_reserved_absent_unsafe(&k.column) => {
                    key_col_indices.push(None);
                    key_local_slots.push(None);
                }
                None => return Ok(V4AggOutcome::Fallback),
            }
        }

        let mut agg_local_slots: Vec<Option<usize>> = Vec::with_capacity(query.aggs.len());
        let mut agg_col_indices: Vec<Option<usize>> = Vec::with_capacity(query.aggs.len());
        for a in query.aggs {
            match a.input_column() {
                None => {
                    agg_col_indices.push(None);
                    agg_local_slots.push(None);
                }
                Some(col_name) => {
                    if is_reserved_absent_unsafe(col_name) && col_name != TIMESTAMP_COL_NAME {
                        return Ok(V4AggOutcome::Fallback);
                    }
                    match meta.find_column(col_name) {
                        Some((idx, entry)) => {
                            if !check_agg_dtype_compat(entry.dtype, a) {
                                return Ok(V4AggOutcome::Fallback);
                            }
                            let slot = add_needed(idx);
                            agg_col_indices.push(Some(idx));
                            agg_local_slots.push(Some(slot));
                        }
                        None if meta.columns_complete && !is_reserved_absent_unsafe(col_name) => {
                            agg_col_indices.push(None);
                            agg_local_slots.push(None);
                        }
                        None => return Ok(V4AggOutcome::Fallback),
                    }
                }
            }
        }

        // Validate filter columns (`column_bounds` and `str_predicates`).
        let mut bound_col_indices: Vec<(usize, usize, &ColumnBound)> = Vec::new();
        for b in query.column_bounds {
            match meta.find_column(&b.column) {
                Some((idx, _)) => {
                    let slot = add_needed(idx);
                    bound_col_indices.push((idx, slot, b));
                }
                None if meta.columns_complete && !is_reserved_absent_unsafe(&b.column) => {
                    return Ok(V4AggOutcome::Completed);
                }
                None => return Ok(V4AggOutcome::Fallback),
            }
        }

        let mut str_pred_indices: Vec<(usize, usize, &VixV4StrPredicate)> = Vec::new();
        for sp in query.str_predicates {
            match meta.find_column(&sp.column) {
                Some((idx, entry)) => {
                    if entry.dtype != ColDType::Utf8 {
                        return Ok(V4AggOutcome::Fallback);
                    }
                    if entry.non_null_count == 0 {
                        return Ok(V4AggOutcome::Completed);
                    }
                    let slot = add_needed(idx);
                    str_pred_indices.push((idx, slot, sp));
                }
                None if meta.columns_complete && !is_reserved_absent_unsafe(&sp.column) => {
                    return Ok(V4AggOutcome::Completed);
                }
                None => return Ok(V4AggOutcome::Fallback),
            }
        }

        let ts_col_slot: Option<(usize, usize)> = if query.timestamp_filter.is_some() {
            match meta.find_column(TIMESTAMP_COL_NAME) {
                Some((idx, _)) => {
                    let slot = add_needed(idx);
                    Some((idx, slot))
                }
                None => return Ok(V4AggOutcome::Fallback),
            }
        } else {
            None
        };

        let n_slots = needed_col_indices.len();
        let mut slot_is_key_or_agg = vec![false; n_slots];
        for &s in key_local_slots.iter().chain(agg_local_slots.iter()).flatten() {
            slot_is_key_or_agg[s] = true;
        }
        let mut slot_is_filter = vec![false; n_slots];
        for &(_, s, _) in &bound_col_indices {
            slot_is_filter[s] = true;
        }
        for &(_, s, _) in &str_pred_indices {
            slot_is_filter[s] = true;
        }
        let has_selective_filters = !bound_col_indices.is_empty() || !str_pred_indices.is_empty();

        // 2. File-level pruning (0 data IO).
        if self.can_prune_file(query.timestamp_filter, query.column_bounds, &[]) {
            return Ok(V4AggOutcome::Completed);
        }
        if let Some(sel) = query.selection
            && sel.is_empty()
        {
            return Ok(V4AggOutcome::Completed);
        }

        let total_pages = meta.zones.len();
        let p_start = query.page_range.start.min(total_pages);
        let p_end = query.page_range.end.min(total_pages);
        if p_start >= p_end {
            return Ok(V4AggOutcome::Completed);
        }

        let _active_guard = ActiveScanGuard::enter();
        check_read_cancelled()?;

        // 3. Batch-fetch all needed v2 column page tables in ONE single S3 RTT!
        self.preload_page_tables(&needed_col_indices)?;
        let mut page_tables: Vec<Arc<Vec<PageMeta>>> = Vec::with_capacity(n_slots);
        for &cidx in &needed_col_indices {
            page_tables.push(self.get_page_table(cidx)?);
        }

        // 4. Bucket optional `selection` by page (with sort + dedup!) and prune pages.
        let mut sel_by_page: HashMap<usize, Vec<u32>> = HashMap::new();
        let candidate_pages: Vec<usize> = if let Some(sel) = query.selection {
            for &doc_id in sel {
                if doc_id >= meta.row_count {
                    continue;
                }
                let (p, local) = self.locate_page(doc_id);
                if p < p_start || p >= p_end || local >= meta.zones[p].row_count {
                    continue;
                }
                sel_by_page.entry(p).or_default().push(local);
            }
            for rows in sel_by_page.values_mut() {
                rows.sort_unstable();
                rows.dedup();
            }
            let mut ps: Vec<usize> = sel_by_page.keys().copied().collect();
            ps.sort_unstable();
            ps
        } else {
            (p_start..p_end).collect()
        };

        let mut active_pages = Vec::with_capacity(candidate_pages.len());
        'page: for p in candidate_pages {
            let z = meta.zones[p];
            if z.row_count == 0 {
                continue;
            }
            if let Some((ts_lo, ts_hi)) = query.timestamp_filter
                && (z.ts_max < ts_lo || z.ts_min >= ts_hi)
            {
                continue;
            }
            for &(_, slot, b) in &bound_col_indices {
                let pm = &page_tables[slot][p];
                if StatScalar::can_prune(
                    u64::from(pm.non_null_count),
                    pm.min.as_ref(),
                    pm.max.as_ref(),
                    b,
                ) {
                    continue 'page;
                }
            }
            for &(_, slot, _) in &str_pred_indices {
                let pm = &page_tables[slot][p];
                if pm.non_null_count == 0 || pm.codec == PageCodec::AllNull as u8 {
                    continue 'page;
                }
            }
            active_pages.push(p);
        }
        if active_pages.is_empty() {
            return Ok(V4AggOutcome::Completed);
        }

        // 5. Compressed-byte-bounded wave sizing (excluding skipped `_timestamp` pages and,
        // when selective filters exist, sizing Phase 1 on filter columns only!).
        let ts_is_bound = ts_col_slot.is_some_and(|(_, s)| slot_is_filter[s]);
        let ts_is_key_or_agg = ts_col_slot.is_some_and(|(_, s)| slot_is_key_or_agg[s]);
        let mut total_wave_bytes = 0u64;
        for &p in &active_pages {
            let z = meta.zones[p];
            let ts_straddles = query
                .timestamp_filter
                .is_some_and(|(lo, hi)| z.ts_min < lo || z.ts_max >= hi);
            for slot in 0..n_slots {
                if ts_col_slot.is_some_and(|(_, ts_s)| ts_s == slot)
                    && !ts_is_key_or_agg
                    && !ts_is_bound
                    && !ts_straddles
                {
                    continue;
                }
                if has_selective_filters && !slot_is_filter[slot] {
                    continue;
                }
                total_wave_bytes += u64::from(page_tables[slot][p].comp_len);
            }
        }
        let high_fanout = ACTIVE_V4_SCANS.load(Ordering::Relaxed) > 8;
        let single_wave_max = if high_fanout {
            4 * 1024 * 1024
        } else {
            8 * 1024 * 1024
        };
        let target_wave_bytes = if high_fanout {
            3 * 1024 * 1024
        } else {
            6 * 1024 * 1024
        };
        let wave_pages = if total_wave_bytes <= single_wave_max {
            active_pages.len().max(1)
        } else {
            let avg_per_page = (total_wave_bytes / (active_pages.len().max(1) as u64)).max(1);
            let target = (target_wave_bytes / avg_per_page) as usize;
            if target >= 64 {
                ((target / 64) * 64).clamp(64, 256)
            } else {
                target.clamp(4, 64)
            }
        };

        let mut dec =
            Decompressor::new().map_err(|e| VixError::Malformed(format!("v4 agg zstd dec: {e}")))?;
        let mut scratch = Vec::with_capacity(128 * 1024);
        let mut f64_scratch: Vec<f64> = Vec::with_capacity(8192);
        let mut slot_f64_bufs: Vec<Vec<f64>> = Vec::new();
        let cols_base = self.shared.cols_blob_range.start;

        // Reusable per-page scratch buffers (zero heap churn across 100k+ pages!).
        let mut local_counts: Vec<u64> = Vec::new();
        let mut local_to_global: Vec<usize> = Vec::new();
        let mut gids_scratch: Vec<usize> = Vec::new();
        let mut local_i64: Vec<i64> = Vec::new();
        let mut local_u64: Vec<u64> = Vec::new();
        let mut local_f64: Vec<f64> = Vec::new();
        let mut local_valid: Vec<u64> = Vec::new();
        let mut decoded_cols: Vec<Option<DecodedColPage>> = (0..n_slots).map(|_| None).collect();

        // 6. Stream waves with two-phase late materialization when selective filters exist!
        for wave in active_pages.chunks(wave_pages) {
            check_read_cancelled()?;
            let wave_len = wave.len();
            // Dense wave-local storage: `wave_raw[wi * n_slots + slot]` (zero HashMap per wave!).
            let mut wave_raw: Vec<Option<Bytes>> = vec![None; wave_len * n_slots];
            let mut wave_predecoded: Vec<Option<ArrayRef>> = vec![None; wave_len * n_slots];

            // Phase 6a: Fetch Phase 1 columns (all needed cols when `!has_selective_filters`;
            // ONLY filter columns when `has_selective_filters`!).
            let mut phase1_keys: Vec<(usize, usize)> = Vec::new();
            let mut phase1_ranges: Vec<Range<u64>> = Vec::new();
            for (wi, &p) in wave.iter().enumerate() {
                let z = meta.zones[p];
                let ts_straddles = query
                    .timestamp_filter
                    .is_some_and(|(lo, hi)| z.ts_min < lo || z.ts_max >= hi);
                for slot in 0..n_slots {
                    let pm = &page_tables[slot][p];
                    if pm.comp_len == 0 || pm.codec == PageCodec::AllNull as u8 {
                        continue;
                    }
                    let want_in_phase1 = if has_selective_filters {
                        let is_ts_needed =
                            ts_col_slot.is_some_and(|(_, ts_s)| ts_s == slot) && ts_straddles;
                        let is_bound_needed = bound_col_indices.iter().any(|&(_, bs, b)| {
                            bs == slot && !page_fully_satisfies_bound(pm, z.row_count as usize, b)
                        });
                        let is_str_needed = str_pred_indices.iter().any(|&(_, ss, _)| ss == slot);
                        is_ts_needed || is_bound_needed || is_str_needed
                    } else {
                        if ts_col_slot.is_some_and(|(_, ts_s)| ts_s == slot)
                            && !ts_is_key_or_agg
                            && !ts_straddles
                        {
                            false
                        } else {
                            true
                        }
                    };
                    if want_in_phase1 {
                        let s = cols_base + pm.byte_offset;
                        phase1_keys.push((wi, slot));
                        phase1_ranges.push(s..s + u64::from(pm.comp_len));
                    }
                }
            }
            if !phase1_ranges.is_empty() {
                let fetched =
                    fetch_ranges_bounded(&self.storage, phase1_ranges, target_wave_bytes)?;
                for ((wi, slot), b) in phase1_keys.into_iter().zip(fetched.into_iter()) {
                    wave_raw[wi * n_slots + slot] = Some(b);
                }
            }

            // Phase 6b: Evaluate row-level filters per page to determine surviving pages & rows!
            let mut surviving: Vec<(usize, usize, Option<Vec<u32>>)> =
                Vec::with_capacity(wave_len);
            for (wi, &p) in wave.iter().enumerate() {
                check_read_cancelled()?;
                let row_count = meta.zones[p].row_count as usize;
                if row_count == 0 {
                    continue;
                }
                let mut mask: Option<Vec<bool>> = None;
                let mut active_sel: Option<Vec<u32>> = sel_by_page.remove(&p);

                // Straddling timestamp filter
                if let (Some((_, slot)), Some((ts_lo, ts_hi))) = (ts_col_slot, query.timestamp_filter)
                {
                    let z = meta.zones[p];
                    if z.ts_min < ts_lo || z.ts_max >= ts_hi {
                        let pm = &page_tables[slot][p];
                        let raw = wave_raw[wi * n_slots + slot].as_deref().unwrap_or(&[]);
                        let codec = PageCodec::from_u8(pm.codec)?;
                        let arr = decode_column_page_with_options(
                            raw,
                            pm.raw_len,
                            codec,
                            ColDType::Int64,
                            row_count,
                            true,
                            None,
                            &mut dec,
                            &mut scratch,
                        )?;
                        let ts = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                            VixError::Malformed("v4 agg _timestamp not Int64".into())
                        })?;
                        let m = mask
                            .get_or_insert_with(|| init_mask(row_count, active_sel.as_deref()));
                        for r in 0..row_count {
                            if m[r] && (ts.is_null(r) || ts.value(r) < ts_lo || ts.value(r) >= ts_hi)
                            {
                                m[r] = false;
                            }
                        }
                        if slot_is_key_or_agg[slot] {
                            wave_predecoded[wi * n_slots + slot] = Some(arr);
                        }
                    }
                }

                // Column bounds on non-fully-contained pages (reuse decoded array if col is key/agg!)
                for &(cidx, slot, bound) in &bound_col_indices {
                    let pm = &page_tables[slot][p];
                    if page_fully_satisfies_bound(pm, row_count, bound) {
                        continue;
                    }
                    let raw = wave_raw[wi * n_slots + slot].as_deref().unwrap_or(&[]);
                    let codec = PageCodec::from_u8(pm.codec)?;
                    let m = mask.get_or_insert_with(|| init_mask(row_count, active_sel.as_deref()));
                    // Keep array for non-dict/const key/agg columns so Phase 6d never decodes twice.
                    let want_arr = slot_is_key_or_agg[slot]
                        && !(meta.columns[cidx].dtype == ColDType::Utf8
                            && matches!(codec, PageCodec::DictUtf8 | PageCodec::Constant));
                    if let Some(arr) = apply_column_bound_mask(
                        raw,
                        pm.raw_len,
                        codec,
                        meta.columns[cidx].dtype,
                        row_count,
                        bound,
                        want_arr,
                        true,
                        m,
                        &mut dec,
                        &mut scratch,
                    )? {
                        wave_predecoded[wi * n_slots + slot] = Some(arr);
                    }
                }

                // String predicates (SIMD memmem / regex)
                for &(_, slot, sp) in &str_pred_indices {
                    let pm = &page_tables[slot][p];
                    let raw = wave_raw[wi * n_slots + slot].as_deref().unwrap_or(&[]);
                    let codec = PageCodec::from_u8(pm.codec)?;
                    let m_ref = mask.as_deref();
                    let cur_mask_owned;
                    let pass_mask: Option<&[bool]> = if let Some(m) = m_ref {
                        Some(m)
                    } else if let Some(sel) = active_sel.as_deref() {
                        cur_mask_owned = init_mask(row_count, Some(sel));
                        Some(&cur_mask_owned)
                    } else {
                        None
                    };
                    let hit = sp.match_page(
                        raw,
                        pm.raw_len,
                        codec,
                        row_count,
                        pass_mask,
                        &mut dec,
                        &mut scratch,
                    )?;
                    match hit {
                        super::codec::StringPageMatch::None => {
                            active_sel = Some(Vec::new());
                            mask = None;
                            break;
                        }
                        super::codec::StringPageMatch::Rows(rows) => {
                            let m = mask
                                .get_or_insert_with(|| init_mask(row_count, active_sel.as_deref()));
                            let mut keep = vec![false; row_count];
                            for r in rows {
                                if m[r as usize] {
                                    keep[r as usize] = true;
                                }
                            }
                            *m = keep;
                        }
                    }
                }

                if let Some(m) = mask {
                    let mut rows = Vec::new();
                    for (r, &k) in m.iter().enumerate() {
                        if k {
                            rows.push(r as u32);
                        }
                    }
                    if rows.len() == row_count {
                        active_sel = None;
                    } else {
                        active_sel = Some(rows);
                    }
                }

                if active_sel.as_ref().is_some_and(Vec::is_empty) {
                    continue;
                }
                surviving.push((wi, p, active_sel));
            }

            if surviving.is_empty() {
                continue;
            }

            // Phase 6c: Two-phase late fetch for non-filter key/agg columns ONLY on surviving pages!
            if has_selective_filters {
                let mut phase2_keys: Vec<(usize, usize)> = Vec::new();
                let mut phase2_ranges: Vec<Range<u64>> = Vec::new();
                for &(wi, p, _) in &surviving {
                    for slot in 0..n_slots {
                        if !slot_is_key_or_agg[slot]
                            || wave_raw[wi * n_slots + slot].is_some()
                            || wave_predecoded[wi * n_slots + slot].is_some()
                        {
                            continue;
                        }
                        let pm = &page_tables[slot][p];
                        if pm.comp_len == 0 || pm.codec == PageCodec::AllNull as u8 {
                            continue;
                        }
                        let s = cols_base + pm.byte_offset;
                        phase2_keys.push((wi, slot));
                        phase2_ranges.push(s..s + u64::from(pm.comp_len));
                    }
                }
                if !phase2_ranges.is_empty() {
                    let fetched =
                        fetch_ranges_bounded(&self.storage, phase2_ranges, target_wave_bytes)?;
                    for ((wi, slot), b) in phase2_keys.into_iter().zip(fetched.into_iter()) {
                        wave_raw[wi * n_slots + slot] = Some(b);
                    }
                }
            }

            // Phase 6d: Decode each surviving page's key/agg columns ONCE & aggregate!
            for (wi, p, active_sel) in surviving {
                check_read_cancelled()?;
                let row_count = meta.zones[p].row_count as usize;
                let local_sel: Option<&[u32]> = active_sel.as_deref();
                let surviving_rows = local_sel.map_or(row_count, |s| s.len()) as u64;

                for slot in 0..n_slots {
                    decoded_cols[slot] = None;
                }
                for slot in 0..n_slots {
                    if !slot_is_key_or_agg[slot] {
                        continue;
                    }
                    if let Some(arr) = wave_predecoded[wi * n_slots + slot].take() {
                        decoded_cols[slot] = Some(DecodedColPage::Array(arr));
                        continue;
                    }
                    let cidx = needed_col_indices[slot];
                    let pm = &page_tables[slot][p];
                    let dtype = meta.columns[cidx].dtype;
                    let codec = PageCodec::from_u8(pm.codec)?;
                    let page = if codec == PageCodec::AllNull || pm.non_null_count == 0 {
                        DecodedColPage::AllNull
                    } else {
                        let raw = wave_raw[wi * n_slots + slot].as_deref().unwrap_or(&[]);
                        if dtype == ColDType::Utf8 && codec == PageCodec::DictUtf8 {
                            DecodedColPage::DictUtf8(decode_dict_utf8_view(
                                raw, row_count, &mut dec,
                            )?)
                        } else if dtype == ColDType::Utf8 && codec == PageCodec::Constant {
                            let (nulls, s) = decode_utf8_constant_scalar(raw, row_count)?;
                            DecodedColPage::ConstUtf8 {
                                val: Arc::from(s),
                                nulls,
                            }
                        } else {
                            let arr = decode_column_page_with_options(
                                raw,
                                pm.raw_len,
                                codec,
                                dtype,
                                row_count,
                                true,
                                None,
                                &mut dec,
                                &mut scratch,
                            )?;
                            DecodedColPage::Array(arr)
                        }
                    };
                    decoded_cols[slot] = Some(page);
                }

                let grouping = resolve_page_grouping(
                    query.keys,
                    &key_local_slots,
                    &decoded_cols,
                    row_count,
                    local_sel,
                    surviving_rows,
                    table,
                    f64_sink,
                    &mut local_counts,
                    &mut local_to_global,
                    &mut gids_scratch,
                );

                for (agg_idx, spec) in query.aggs.iter().enumerate() {
                    let col_page = agg_local_slots[agg_idx]
                        .and_then(|slot| decoded_cols[slot].as_ref());
                    accumulate_agg_on_page(
                        agg_idx,
                        spec,
                        col_page,
                        &grouping,
                        local_sel,
                        row_count,
                        table,
                        f64_sink,
                        &mut f64_scratch,
                        &mut slot_f64_bufs,
                        &mut local_i64,
                        &mut local_u64,
                        &mut local_f64,
                        &mut local_valid,
                    )?;
                }

                // Release decoded page arrays before calling flush hook so peak memory stays tight.
                for slot in 0..n_slots {
                    decoded_cols[slot] = None;
                }
                on_after_page(table, f64_sink)?;
            }
        }

        let _ = (&key_col_indices, &agg_col_indices);
        Ok(V4AggOutcome::Completed)
    }
}

#[inline]
fn init_mask(row_count: usize, sel: Option<&[u32]>) -> Vec<bool> {
    match sel {
        None => vec![true; row_count],
        Some(rows) => {
            let mut m = vec![false; row_count];
            for &r in rows {
                if (r as usize) < row_count {
                    m[r as usize] = true;
                }
            }
            m
        }
    }
}

/// Extract a constant key value if the entire page has ONE identical value across all rows.
fn try_single_page_key(col_page: Option<&DecodedColPage>, row_count: usize) -> Option<V4KeyVal> {
    match col_page {
        None | Some(DecodedColPage::AllNull) => Some(V4KeyVal::Null),
        Some(DecodedColPage::ConstUtf8 { val, nulls }) if nulls.is_none() => {
            Some(V4KeyVal::Str(Arc::clone(val)))
        }
        Some(DecodedColPage::DictUtf8(view))
            if view.dict_len() == 1 && view.codes.iter().all(|&c| c == 0) =>
        {
            Some(V4KeyVal::Str(Arc::from(view.dict_value(0))))
        }
        Some(DecodedColPage::Array(arr)) if row_count > 0 && arr.null_count() == row_count => {
            Some(V4KeyVal::Null)
        }
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_page_grouping<'a>(
    keys: &[V4GroupKeySpec],
    key_local_slots: &[Option<usize>],
    decoded_cols: &'a [Option<DecodedColPage>],
    row_count: usize,
    local_sel: Option<&[u32]>,
    surviving_rows: u64,
    table: &mut V4AggTable,
    f64_sink: &mut dyn V4F64Sink,
    local_counts_buf: &'a mut Vec<u64>,
    local_to_global_buf: &'a mut Vec<usize>,
    gids_buf: &'a mut Vec<usize>,
) -> PageGrouping<'a> {
    match keys.len() {
        0 => {
            let gid = table.intern_key0(f64_sink);
            PageGrouping::Single {
                gid,
                surviving_rows,
            }
        }
        1 => {
            let col_page = key_local_slots[0].and_then(|s| decoded_cols[s].as_ref());
            if let Some(const_val) = try_single_page_key(col_page, row_count) {
                let gid = match &const_val {
                    V4KeyVal::Null if keys[0].kind == V4GroupKeyKind::Utf8 => {
                        table.intern_str1(None, f64_sink)
                    }
                    V4KeyVal::Str(s) => table.intern_str1(Some(s.as_ref()), f64_sink),
                    _ => table.intern_gen1(const_val, f64_sink),
                };
                return PageGrouping::Single {
                    gid,
                    surviving_rows,
                };
            }
            if let Some(DecodedColPage::DictUtf8(view)) = col_page {
                let n_dict = view.dict_len();
                let n_local = n_dict + 1;
                local_counts_buf.clear();
                local_counts_buf.resize(n_local, 0);
                match local_sel {
                    None => {
                        for &c in &view.codes {
                            let slot = if c == u32::MAX { n_dict } else { c as usize };
                            local_counts_buf[slot] += 1;
                        }
                    }
                    Some(rows) => {
                        for &r in rows {
                            let c = view.codes[r as usize];
                            let slot = if c == u32::MAX { n_dict } else { c as usize };
                            local_counts_buf[slot] += 1;
                        }
                    }
                }
                local_to_global_buf.clear();
                local_to_global_buf.resize(n_local, usize::MAX);
                for slot in 0..n_local {
                    if local_counts_buf[slot] > 0 {
                        let gid = if slot == n_dict {
                            table.intern_str1(None, f64_sink)
                        } else {
                            table.intern_str1(Some(view.dict_value(slot)), f64_sink)
                        };
                        local_to_global_buf[slot] = gid;
                    }
                }
                return PageGrouping::Dict1 {
                    view,
                    local_to_global: local_to_global_buf.as_slice(),
                    local_counts: local_counts_buf.as_slice(),
                };
            }
            // General 1-key (Zstd1Utf8, ConstUtf8 with nulls, Int64/Int32/UInt64/UInt32/Bool)
            let p0 = col_page.unwrap();
            gids_buf.clear();
            gids_buf.reserve(surviving_rows as usize);
            let mut push_row = |r: usize| {
                let gid = match p0 {
                    DecodedColPage::ConstUtf8 { val, nulls } => {
                        if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                            table.intern_str1(None, f64_sink)
                        } else {
                            table.intern_str1(Some(val.as_ref()), f64_sink)
                        }
                    }
                    DecodedColPage::Array(arr) if keys[0].kind == V4GroupKeyKind::Utf8 => {
                        if arr.is_null(r) {
                            table.intern_str1(None, f64_sink)
                        } else if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
                            table.intern_str1(Some(a.value(r)), f64_sink)
                        } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                            table.intern_str1(Some(a.value(r)), f64_sink)
                        } else {
                            table.intern_str1(None, f64_sink)
                        }
                    }
                    _ => {
                        let kv = p0.key_val_at(r, keys[0].kind);
                        table.intern_gen1(kv, f64_sink)
                    }
                };
                gids_buf.push(gid);
            };
            match local_sel {
                None => {
                    for r in 0..row_count {
                        push_row(r);
                    }
                }
                Some(rows) => {
                    for &r in rows {
                        push_row(r as usize);
                    }
                }
            }
            PageGrouping::PerSurvivingRow {
                gids: gids_buf.as_slice(),
            }
        }
        2 => {
            let p0 = key_local_slots[0].and_then(|s| decoded_cols[s].as_ref());
            let p1 = key_local_slots[1].and_then(|s| decoded_cols[s].as_ref());
            let c0 = try_single_page_key(p0, row_count);
            let c1 = try_single_page_key(p1, row_count);
            if let (Some(v0), Some(v1)) = (c0.as_ref(), c1.as_ref()) {
                let gid = table.intern_gen2(v0.clone(), v1.clone(), f64_sink);
                return PageGrouping::Single {
                    gid,
                    surviving_rows,
                };
            }
            gids_buf.clear();
            gids_buf.reserve(surviving_rows as usize);

            // Fast path: 2-key DictUtf8 × DictUtf8 (zero per-row hashing!)
            if let (Some(DecodedColPage::DictUtf8(v0)), Some(DecodedColPage::DictUtf8(v1))) =
                (p0, p1)
            {
                let d0 = v0.dict_len();
                let d1 = v1.dict_len();
                let stride = d1 + 1;
                if (d0 + 1).saturating_mul(stride) <= 4096 {
                    local_to_global_buf.clear();
                    local_to_global_buf.resize((d0 + 1) * stride, usize::MAX);
                    let mut resolve_pair = |r: usize| {
                        let s0 = if v0.codes[r] == u32::MAX {
                            d0
                        } else {
                            v0.codes[r] as usize
                        };
                        let s1 = if v1.codes[r] == u32::MAX {
                            d1
                        } else {
                            v1.codes[r] as usize
                        };
                        let pidx = s0 * stride + s1;
                        let mut gid = local_to_global_buf[pidx];
                        if gid == usize::MAX {
                            let k0 = if s0 == d0 {
                                V4KeyVal::Null
                            } else {
                                V4KeyVal::Str(Arc::from(v0.dict_value(s0)))
                            };
                            let k1 = if s1 == d1 {
                                V4KeyVal::Null
                            } else {
                                V4KeyVal::Str(Arc::from(v1.dict_value(s1)))
                            };
                            gid = table.intern_gen2(k0, k1, f64_sink);
                            local_to_global_buf[pidx] = gid;
                        }
                        gids_buf.push(gid);
                    };
                    match local_sel {
                        None => {
                            for r in 0..row_count {
                                resolve_pair(r);
                            }
                        }
                        Some(rows) => {
                            for &r in rows {
                                resolve_pair(r as usize);
                            }
                        }
                    }
                    return PageGrouping::PerSurvivingRow {
                        gids: gids_buf.as_slice(),
                    };
                }
            }
            // Fast path: 1 side Constant + other side DictUtf8
            if let (Some(DecodedColPage::DictUtf8(v0)), Some(const1)) = (p0, c1.as_ref()) {
                let d0 = v0.dict_len();
                local_to_global_buf.clear();
                local_to_global_buf.resize(d0 + 1, usize::MAX);
                let mut resolve_one = |r: usize| {
                    let s0 = if v0.codes[r] == u32::MAX {
                        d0
                    } else {
                        v0.codes[r] as usize
                    };
                    let mut gid = local_to_global_buf[s0];
                    if gid == usize::MAX {
                        let k0 = if s0 == d0 {
                            V4KeyVal::Null
                        } else {
                            V4KeyVal::Str(Arc::from(v0.dict_value(s0)))
                        };
                        gid = table.intern_gen2(k0, const1.clone(), f64_sink);
                        local_to_global_buf[s0] = gid;
                    }
                    gids_buf.push(gid);
                };
                match local_sel {
                    None => {
                        for r in 0..row_count {
                            resolve_one(r);
                        }
                    }
                    Some(rows) => {
                        for &r in rows {
                            resolve_one(r as usize);
                        }
                    }
                }
                return PageGrouping::PerSurvivingRow {
                    gids: gids_buf.as_slice(),
                };
            }
            if let (Some(const0), Some(DecodedColPage::DictUtf8(v1))) = (c0.as_ref(), p1) {
                let d1 = v1.dict_len();
                local_to_global_buf.clear();
                local_to_global_buf.resize(d1 + 1, usize::MAX);
                let mut resolve_one = |r: usize| {
                    let s1 = if v1.codes[r] == u32::MAX {
                        d1
                    } else {
                        v1.codes[r] as usize
                    };
                    let mut gid = local_to_global_buf[s1];
                    if gid == usize::MAX {
                        let k1 = if s1 == d1 {
                            V4KeyVal::Null
                        } else {
                            V4KeyVal::Str(Arc::from(v1.dict_value(s1)))
                        };
                        gid = table.intern_gen2(const0.clone(), k1, f64_sink);
                        local_to_global_buf[s1] = gid;
                    }
                    gids_buf.push(gid);
                };
                match local_sel {
                    None => {
                        for r in 0..row_count {
                            resolve_one(r);
                        }
                    }
                    Some(rows) => {
                        for &r in rows {
                            resolve_one(r as usize);
                        }
                    }
                }
                return PageGrouping::PerSurvivingRow {
                    gids: gids_buf.as_slice(),
                };
            }

            // General 2-key fallback
            let mut push_row = |r: usize| {
                let k0 = p0.map_or(V4KeyVal::Null, |p| p.key_val_at(r, keys[0].kind));
                let k1 = p1.map_or(V4KeyVal::Null, |p| p.key_val_at(r, keys[1].kind));
                gids_buf.push(table.intern_gen2(k0, k1, f64_sink));
            };
            match local_sel {
                None => {
                    for r in 0..row_count {
                        push_row(r);
                    }
                }
                Some(rows) => {
                    for &r in rows {
                        push_row(r as usize);
                    }
                }
            }
            PageGrouping::PerSurvivingRow {
                gids: gids_buf.as_slice(),
            }
        }
        _ => unreachable!("keys.len() checked <= 2"),
    }
}

#[inline]
fn for_each_row_gid(
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    mut f: impl FnMut(usize, usize),
) {
    match grouping {
        PageGrouping::Single { gid, .. } => match local_sel {
            None => {
                for r in 0..row_count {
                    f(r, *gid);
                }
            }
            Some(rows) => {
                for &r in rows {
                    f(r as usize, *gid);
                }
            }
        },
        PageGrouping::Dict1 {
            view,
            local_to_global,
            ..
        } => {
            let n_dict = view.dict_len();
            match local_sel {
                None => {
                    for (r, &c) in view.codes.iter().enumerate() {
                        let slot = if c == u32::MAX { n_dict } else { c as usize };
                        f(r, local_to_global[slot]);
                    }
                }
                Some(rows) => {
                    for &r in rows {
                        let ri = r as usize;
                        let c = view.codes[ri];
                        let slot = if c == u32::MAX { n_dict } else { c as usize };
                        f(ri, local_to_global[slot]);
                    }
                }
            }
        }
        PageGrouping::PerSurvivingRow { gids } => match local_sel {
            None => {
                for (r, &gid) in gids.iter().enumerate() {
                    f(r, gid);
                }
            }
            Some(rows) => {
                for (&r, &gid) in rows.iter().zip(gids.iter()) {
                    f(r as usize, gid);
                }
            }
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_agg_on_page(
    agg_idx: usize,
    spec: &V4AggExprSpec,
    col_page: Option<&DecodedColPage>,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    table: &mut V4AggTable,
    f64_sink: &mut dyn V4F64Sink,
    f64_scratch: &mut Vec<f64>,
    slot_f64_bufs: &mut Vec<Vec<f64>>,
    local_i64: &mut Vec<i64>,
    local_u64: &mut Vec<u64>,
    local_f64: &mut Vec<f64>,
    local_valid: &mut Vec<u64>,
) -> Result<()> {
    match spec {
        V4AggExprSpec::CountAll => {
            match grouping {
                PageGrouping::Single {
                    gid,
                    surviving_rows,
                } => table.add_count(agg_idx, *gid, *surviving_rows),
                PageGrouping::Dict1 {
                    local_to_global,
                    local_counts,
                    ..
                } => {
                    for (&gid, &cnt) in local_to_global.iter().zip(local_counts.iter()) {
                        if cnt > 0 {
                            table.add_count(agg_idx, gid, cnt);
                        }
                    }
                }
                PageGrouping::PerSurvivingRow { gids } => {
                    for &gid in *gids {
                        table.add_count(agg_idx, gid, 1);
                    }
                }
            }
            Ok(())
        }

        V4AggExprSpec::CountCol { .. } => {
            let Some(page) = col_page else {
                return Ok(());
            };
            match page {
                DecodedColPage::AllNull => Ok(()),
                DecodedColPage::ConstUtf8 { nulls: None, .. } => accumulate_agg_on_page(
                    agg_idx,
                    &V4AggExprSpec::CountAll,
                    None,
                    grouping,
                    local_sel,
                    row_count,
                    table,
                    f64_sink,
                    f64_scratch,
                    slot_f64_bufs,
                    local_i64,
                    local_u64,
                    local_f64,
                    local_valid,
                ),
                DecodedColPage::ConstUtf8 {
                    nulls: Some(nulls), ..
                } => {
                    for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                        if nulls.is_valid(r) {
                            table.add_count(agg_idx, gid, 1);
                        }
                    });
                    Ok(())
                }
                DecodedColPage::DictUtf8(v) => {
                    for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                        if v.codes[r] != u32::MAX {
                            table.add_count(agg_idx, gid, 1);
                        }
                    });
                    Ok(())
                }
                DecodedColPage::Array(arr) => {
                    if arr.null_count() == 0 {
                        return accumulate_agg_on_page(
                            agg_idx,
                            &V4AggExprSpec::CountAll,
                            None,
                            grouping,
                            local_sel,
                            row_count,
                            table,
                            f64_sink,
                            f64_scratch,
                            slot_f64_bufs,
                            local_i64,
                            local_u64,
                            local_f64,
                            local_valid,
                        );
                    }
                    for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                        if arr.is_valid(r) {
                            table.add_count(agg_idx, gid, 1);
                        }
                    });
                    Ok(())
                }
            }
        }

        V4AggExprSpec::SumCaseEqStr {
            lit,
            then_val,
            else_val,
            ..
        } => {
            let apply_all_else = |table: &mut V4AggTable| {
                let Some(ev) = *else_val else {
                    return;
                };
                match grouping {
                    PageGrouping::Single {
                        gid,
                        surviving_rows,
                    } => {
                        table.add_sum_i64(agg_idx, *gid, ev.wrapping_mul(*surviving_rows as i64));
                    }
                    PageGrouping::Dict1 {
                        local_to_global,
                        local_counts,
                        ..
                    } => {
                        for (&gid, &cnt) in local_to_global.iter().zip(local_counts.iter()) {
                            if cnt > 0 {
                                table.add_sum_i64(agg_idx, gid, ev.wrapping_mul(cnt as i64));
                            }
                        }
                    }
                    PageGrouping::PerSurvivingRow { gids } => {
                        for &gid in *gids {
                            table.add_sum_i64(agg_idx, gid, ev);
                        }
                    }
                }
            };

            let Some(page) = col_page else {
                apply_all_else(table);
                return Ok(());
            };
            match page {
                DecodedColPage::AllNull => {
                    apply_all_else(table);
                }
                DecodedColPage::ConstUtf8 { val, nulls } => {
                    let is_eq = val.as_ref() == lit.as_str();
                    if !is_eq {
                        apply_all_else(table);
                    } else if nulls.is_none() {
                        let tv = *then_val;
                        match grouping {
                            PageGrouping::Single {
                                gid,
                                surviving_rows,
                            } => table.add_sum_i64(
                                agg_idx,
                                *gid,
                                tv.wrapping_mul(*surviving_rows as i64),
                            ),
                            PageGrouping::Dict1 {
                                local_to_global,
                                local_counts,
                                ..
                            } => {
                                for (&gid, &cnt) in local_to_global.iter().zip(local_counts.iter())
                                {
                                    if cnt > 0 {
                                        table.add_sum_i64(
                                            agg_idx,
                                            gid,
                                            tv.wrapping_mul(cnt as i64),
                                        );
                                    }
                                }
                            }
                            PageGrouping::PerSurvivingRow { gids } => {
                                for &gid in *gids {
                                    table.add_sum_i64(agg_idx, gid, tv);
                                }
                            }
                        }
                    } else {
                        let nulls = nulls.as_ref().unwrap();
                        let tv = *then_val;
                        let ev = *else_val;
                        for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                            if nulls.is_valid(r) {
                                table.add_sum_i64(agg_idx, gid, tv);
                            } else if let Some(e) = ev {
                                table.add_sum_i64(agg_idx, gid, e);
                            }
                        });
                    }
                }
                DecodedColPage::DictUtf8(v) => {
                    let match_code = (0..v.dict_len())
                        .find(|&i| v.dict_value(i) == lit.as_str())
                        .map(|i| i as u32);
                    let Some(mc) = match_code else {
                        apply_all_else(table);
                        return Ok(());
                    };
                    let tv = *then_val;
                    let ev = *else_val;
                    match grouping {
                        PageGrouping::Single {
                            gid,
                            surviving_rows,
                        } => {
                            let mut hits = 0u64;
                            match local_sel {
                                None => {
                                    for &c in &v.codes {
                                        if c == mc {
                                            hits += 1;
                                        }
                                    }
                                }
                                Some(rows) => {
                                    for &r in rows {
                                        if v.codes[r as usize] == mc {
                                            hits += 1;
                                        }
                                    }
                                }
                            }
                            if hits > 0 {
                                table.add_sum_i64(agg_idx, *gid, tv.wrapping_mul(hits as i64));
                            }
                            if let Some(e) = ev {
                                let misses = surviving_rows - hits;
                                if misses > 0 || hits == 0 {
                                    table.add_sum_i64(
                                        agg_idx,
                                        *gid,
                                        e.wrapping_mul(misses as i64),
                                    );
                                }
                            }
                        }
                        PageGrouping::Dict1 {
                            view: key_view,
                            local_to_global,
                            local_counts,
                        } => {
                            let n_dict = key_view.dict_len();
                            let n_local = n_dict + 1;
                            local_valid.clear();
                            local_valid.resize(n_local, 0);
                            match local_sel {
                                None => {
                                    for (r, &sc) in v.codes.iter().enumerate() {
                                        if sc == mc {
                                            let kc = key_view.codes[r];
                                            let slot = if kc == u32::MAX {
                                                n_dict
                                            } else {
                                                kc as usize
                                            };
                                            local_valid[slot] += 1;
                                        }
                                    }
                                }
                                Some(rows) => {
                                    for &r in rows {
                                        let ri = r as usize;
                                        if v.codes[ri] == mc {
                                            let kc = key_view.codes[ri];
                                            let slot = if kc == u32::MAX {
                                                n_dict
                                            } else {
                                                kc as usize
                                            };
                                            local_valid[slot] += 1;
                                        }
                                    }
                                }
                            }
                            for slot in 0..n_local {
                                let cnt = local_counts[slot];
                                if cnt == 0 {
                                    continue;
                                }
                                let gid = local_to_global[slot];
                                let hits = local_valid[slot];
                                if hits > 0 {
                                    table.add_sum_i64(agg_idx, gid, tv.wrapping_mul(hits as i64));
                                }
                                if let Some(e) = ev {
                                    let misses = cnt - hits;
                                    if misses > 0 || hits == 0 {
                                        table.add_sum_i64(
                                            agg_idx,
                                            gid,
                                            e.wrapping_mul(misses as i64),
                                        );
                                    }
                                }
                            }
                        }
                        PageGrouping::PerSurvivingRow { .. } => {
                            for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                                if v.codes[r] == mc {
                                    table.add_sum_i64(agg_idx, gid, tv);
                                } else if let Some(e) = ev {
                                    table.add_sum_i64(agg_idx, gid, e);
                                }
                            });
                        }
                    }
                }
                DecodedColPage::Array(arr) => {
                    let tv = *then_val;
                    let ev = *else_val;
                    if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
                        for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                            if a.is_valid(r) && a.value(r) == lit.as_str() {
                                table.add_sum_i64(agg_idx, gid, tv);
                            } else if let Some(e) = ev {
                                table.add_sum_i64(agg_idx, gid, e);
                            }
                        });
                    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                        for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                            if a.is_valid(r) && a.value(r) == lit.as_str() {
                                table.add_sum_i64(agg_idx, gid, tv);
                            } else if let Some(e) = ev {
                                table.add_sum_i64(agg_idx, gid, e);
                            }
                        });
                    } else {
                        return Err(VixError::Malformed(
                            "v4 agg SumCaseEqStr on non-string array".into(),
                        ));
                    }
                }
            }
            Ok(())
        }

        V4AggExprSpec::SumI64 { .. } => {
            let Some(DecodedColPage::Array(arr)) = col_page else {
                return Ok(());
            };
            if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                accumulate_sum_i64_slice(
                    agg_idx,
                    a.values(),
                    a.nulls(),
                    grouping,
                    local_sel,
                    row_count,
                    table,
                    local_i64,
                    local_valid,
                );
            } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        table.add_sum_i64(agg_idx, gid, i64::from(a.value(r)));
                    }
                });
            }
            Ok(())
        }

        V4AggExprSpec::SumU64 { .. } => {
            let Some(DecodedColPage::Array(arr)) = col_page else {
                return Ok(());
            };
            if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
                accumulate_sum_u64_slice(
                    agg_idx,
                    a.values(),
                    a.nulls(),
                    grouping,
                    local_sel,
                    row_count,
                    table,
                    local_u64,
                    local_valid,
                );
            } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        table.add_sum_u64(agg_idx, gid, u64::from(a.value(r)));
                    }
                });
            }
            Ok(())
        }

        V4AggExprSpec::SumF64 { .. } => {
            let Some(DecodedColPage::Array(arr)) = col_page else {
                return Ok(());
            };
            accumulate_numeric_as_f64(
                arr,
                grouping,
                local_sel,
                row_count,
                local_f64,
                local_valid,
                |gid, cnt, sum| {
                    if cnt > 0 {
                        table.add_sum_f64(agg_idx, gid, sum);
                    }
                },
            );
            Ok(())
        }

        V4AggExprSpec::AvgF64 { .. } => {
            let Some(DecodedColPage::Array(arr)) = col_page else {
                return Ok(());
            };
            accumulate_numeric_as_f64(
                arr,
                grouping,
                local_sel,
                row_count,
                local_f64,
                local_valid,
                |gid, cnt, sum| {
                    if cnt > 0 {
                        table.add_avg_f64(agg_idx, gid, cnt, sum);
                    }
                },
            );
            Ok(())
        }

        V4AggExprSpec::CollectF64 { .. } => {
            let Some(DecodedColPage::Array(arr)) = col_page else {
                return Ok(());
            };
            stream_numeric_to_f64_sink(
                agg_idx,
                arr,
                grouping,
                local_sel,
                row_count,
                f64_sink,
                f64_scratch,
                slot_f64_bufs,
            );
            Ok(())
        }

        V4AggExprSpec::Min { kind, .. } => {
            accumulate_min_max(agg_idx, *kind, true, col_page, grouping, local_sel, row_count, table);
            Ok(())
        }

        V4AggExprSpec::Max { kind, .. } => {
            accumulate_min_max(agg_idx, *kind, false, col_page, grouping, local_sel, row_count, table);
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_sum_i64_slice(
    agg_idx: usize,
    vals: &[i64],
    nulls: Option<&arrow::buffer::NullBuffer>,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    table: &mut V4AggTable,
    local_i64: &mut Vec<i64>,
    local_valid: &mut Vec<u64>,
) {
    match (grouping, local_sel, nulls) {
        (PageGrouping::Single { gid, .. }, None, None) => {
            let mut sum = 0i64;
            for &v in &vals[..row_count] {
                sum = sum.wrapping_add(v);
            }
            if row_count > 0 {
                table.add_sum_i64(agg_idx, *gid, sum);
            }
        }
        (
            PageGrouping::Dict1 {
                view,
                local_to_global,
                ..
            },
            None,
            None,
        ) => {
            let n_dict = view.dict_len();
            let n_local = n_dict + 1;
            local_i64.clear();
            local_i64.resize(n_local, 0);
            local_valid.clear();
            local_valid.resize(n_local, 0);
            let codes = &view.codes[..row_count];
            let vs = &vals[..row_count];
            for r in 0..row_count {
                let c = codes[r];
                let slot = if c == u32::MAX { n_dict } else { c as usize };
                local_i64[slot] = local_i64[slot].wrapping_add(vs[r]);
                local_valid[slot] += 1;
            }
            for slot in 0..n_local {
                if local_valid[slot] > 0 {
                    table.add_sum_i64(agg_idx, local_to_global[slot], local_i64[slot]);
                }
            }
        }
        (
            PageGrouping::Dict1 {
                view,
                local_to_global,
                ..
            },
            _,
            _,
        ) => {
            let n_dict = view.dict_len();
            let n_local = n_dict + 1;
            local_i64.clear();
            local_i64.resize(n_local, 0);
            local_valid.clear();
            local_valid.resize(n_local, 0);
            let mut handle = |r: usize| {
                if nulls.is_none_or(|n| n.is_valid(r)) {
                    let c = view.codes[r];
                    let slot = if c == u32::MAX { n_dict } else { c as usize };
                    local_i64[slot] = local_i64[slot].wrapping_add(vals[r]);
                    local_valid[slot] += 1;
                }
            };
            match local_sel {
                None => {
                    for r in 0..row_count {
                        handle(r);
                    }
                }
                Some(rows) => {
                    for &r in rows {
                        handle(r as usize);
                    }
                }
            }
            for slot in 0..n_local {
                if local_valid[slot] > 0 {
                    table.add_sum_i64(agg_idx, local_to_global[slot], local_i64[slot]);
                }
            }
        }
        _ => {
            for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                if nulls.is_none_or(|n| n.is_valid(r)) {
                    table.add_sum_i64(agg_idx, gid, vals[r]);
                }
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_sum_u64_slice(
    agg_idx: usize,
    vals: &[u64],
    nulls: Option<&arrow::buffer::NullBuffer>,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    table: &mut V4AggTable,
    local_u64: &mut Vec<u64>,
    local_valid: &mut Vec<u64>,
) {
    match (grouping, local_sel, nulls) {
        (PageGrouping::Single { gid, .. }, None, None) => {
            let mut sum = 0u64;
            for &v in &vals[..row_count] {
                sum = sum.wrapping_add(v);
            }
            if row_count > 0 {
                table.add_sum_u64(agg_idx, *gid, sum);
            }
        }
        (
            PageGrouping::Dict1 {
                view,
                local_to_global,
                ..
            },
            None,
            None,
        ) => {
            let n_dict = view.dict_len();
            let n_local = n_dict + 1;
            local_u64.clear();
            local_u64.resize(n_local, 0);
            local_valid.clear();
            local_valid.resize(n_local, 0);
            for r in 0..row_count {
                let c = view.codes[r];
                let slot = if c == u32::MAX { n_dict } else { c as usize };
                local_u64[slot] = local_u64[slot].wrapping_add(vals[r]);
                local_valid[slot] += 1;
            }
            for slot in 0..n_local {
                if local_valid[slot] > 0 {
                    table.add_sum_u64(agg_idx, local_to_global[slot], local_u64[slot]);
                }
            }
        }
        _ => {
            for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                if nulls.is_none_or(|n| n.is_valid(r)) {
                    table.add_sum_u64(agg_idx, gid, vals[r]);
                }
            });
        }
    }
}

fn accumulate_numeric_as_f64(
    arr: &ArrayRef,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    local_f64: &mut Vec<f64>,
    local_valid: &mut Vec<u64>,
    mut emit: impl FnMut(usize, u64, f64),
) {
    macro_rules! dispatch_num {
        ($a:expr, $conv:expr) => {{
            let vals = $a.values();
            let nulls = $a.nulls();
            match (grouping, local_sel, nulls) {
                (PageGrouping::Single { gid, .. }, None, None) => {
                    let mut sum = 0.0f64;
                    for &v in &vals[..row_count] {
                        sum += ($conv)(v);
                    }
                    emit(*gid, row_count as u64, sum);
                }
                (
                    PageGrouping::Dict1 {
                        view,
                        local_to_global,
                        ..
                    },
                    None,
                    None,
                ) => {
                    let n_dict = view.dict_len();
                    let n_local = n_dict + 1;
                    local_f64.clear();
                    local_f64.resize(n_local, 0.0);
                    local_valid.clear();
                    local_valid.resize(n_local, 0);
                    let codes = &view.codes[..row_count];
                    let vs = &vals[..row_count];
                    for r in 0..row_count {
                        let c = codes[r];
                        let slot = if c == u32::MAX { n_dict } else { c as usize };
                        local_f64[slot] += ($conv)(vs[r]);
                        local_valid[slot] += 1;
                    }
                    for slot in 0..n_local {
                        if local_valid[slot] > 0 {
                            emit(local_to_global[slot], local_valid[slot], local_f64[slot]);
                        }
                    }
                }
                (
                    PageGrouping::Dict1 {
                        view,
                        local_to_global,
                        ..
                    },
                    _,
                    _,
                ) => {
                    let n_dict = view.dict_len();
                    let n_local = n_dict + 1;
                    local_f64.clear();
                    local_f64.resize(n_local, 0.0);
                    local_valid.clear();
                    local_valid.resize(n_local, 0);
                    let mut handle = |r: usize| {
                        if nulls.is_none_or(|n| n.is_valid(r)) {
                            let c = view.codes[r];
                            let slot = if c == u32::MAX { n_dict } else { c as usize };
                            local_f64[slot] += ($conv)(vals[r]);
                            local_valid[slot] += 1;
                        }
                    };
                    match local_sel {
                        None => {
                            for r in 0..row_count {
                                handle(r);
                            }
                        }
                        Some(rows) => {
                            for &r in rows {
                                handle(r as usize);
                            }
                        }
                    }
                    for slot in 0..n_local {
                        if local_valid[slot] > 0 {
                            emit(local_to_global[slot], local_valid[slot], local_f64[slot]);
                        }
                    }
                }
                _ => {
                    for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                        if nulls.is_none_or(|n| n.is_valid(r)) {
                            emit(gid, 1, ($conv)(vals[r]));
                        }
                    });
                }
            }
        }};
    }

    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        dispatch_num!(a, |v: i64| v as f64);
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        dispatch_num!(a, |v: f64| v);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
        dispatch_num!(a, |v: u64| v as f64);
    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        dispatch_num!(a, |v: i32| f64::from(v));
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
        dispatch_num!(a, |v: u32| f64::from(v));
    } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        dispatch_num!(a, |v: f32| f64::from(v));
    }
}

/// Stream decoded numeric values straight into `V4F64Sink` using page-local per-slot batching
/// on `Dict1` (emitting one `push_slice` per active dict entry instead of 8,192 dyn calls!).
#[allow(clippy::too_many_arguments)]
fn stream_numeric_to_f64_sink(
    agg_idx: usize,
    arr: &ArrayRef,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    f64_sink: &mut dyn V4F64Sink,
    f64_scratch: &mut Vec<f64>,
    slot_f64_bufs: &mut Vec<Vec<f64>>,
) {
    macro_rules! dispatch_sink {
        ($a:expr, $conv:expr) => {{
            let vals = $a.values();
            let nulls = $a.nulls();
            match (grouping, local_sel, nulls) {
                (PageGrouping::Single { gid, .. }, None, None) => {
                    f64_scratch.clear();
                    f64_scratch.extend(vals[..row_count].iter().map(|&v| ($conv)(v)));
                    f64_sink.push_slice(agg_idx, *gid, f64_scratch);
                }
                (
                    PageGrouping::Dict1 {
                        view,
                        local_to_global,
                        ..
                    },
                    None,
                    None,
                ) if view.dict_len() <= 256 => {
                    let n_dict = view.dict_len();
                    let n_local = n_dict + 1;
                    if slot_f64_bufs.len() < n_local {
                        slot_f64_bufs.resize_with(n_local, Vec::new);
                    }
                    for b in &mut slot_f64_bufs[..n_local] {
                        b.clear();
                    }
                    let codes = &view.codes[..row_count];
                    let vs = &vals[..row_count];
                    for r in 0..row_count {
                        let c = codes[r];
                        let slot = if c == u32::MAX { n_dict } else { c as usize };
                        slot_f64_bufs[slot].push(($conv)(vs[r]));
                    }
                    for slot in 0..n_local {
                        let b = &slot_f64_bufs[slot];
                        if !b.is_empty() {
                            f64_sink.push_slice(agg_idx, local_to_global[slot], b);
                        }
                    }
                }
                _ => {
                    for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                        if nulls.is_none_or(|n| n.is_valid(r)) {
                            f64_sink.push_value(agg_idx, gid, ($conv)(vals[r]));
                        }
                    });
                }
            }
        }};
    }

    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        dispatch_sink!(a, |v: i64| v as f64);
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        dispatch_sink!(a, |v: f64| v);
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
        dispatch_sink!(a, |v: u64| v as f64);
    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        dispatch_sink!(a, |v: i32| f64::from(v));
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
        dispatch_sink!(a, |v: u32| f64::from(v));
    } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        dispatch_sink!(a, |v: f32| f64::from(v));
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_min_max(
    agg_idx: usize,
    kind: V4ScalarKind,
    is_min: bool,
    col_page: Option<&DecodedColPage>,
    grouping: &PageGrouping<'_>,
    local_sel: Option<&[u32]>,
    row_count: usize,
    table: &mut V4AggTable,
) {
    let Some(page) = col_page else {
        return;
    };
    match (kind, page) {
        (_, DecodedColPage::AllNull) => {}
        (V4ScalarKind::Utf8, DecodedColPage::ConstUtf8 { val, nulls }) => {
            if nulls.is_none() {
                match grouping {
                    PageGrouping::Single { gid, .. } => {
                        if is_min {
                            table.update_min_str(agg_idx, *gid, val.as_ref());
                        } else {
                            table.update_max_str(agg_idx, *gid, val.as_ref());
                        }
                    }
                    PageGrouping::Dict1 {
                        local_to_global,
                        local_counts,
                        ..
                    } => {
                        for (&gid, &cnt) in local_to_global.iter().zip(local_counts.iter()) {
                            if cnt > 0 {
                                if is_min {
                                    table.update_min_str(agg_idx, gid, val.as_ref());
                                } else {
                                    table.update_max_str(agg_idx, gid, val.as_ref());
                                }
                            }
                        }
                    }
                    PageGrouping::PerSurvivingRow { gids } => {
                        for &gid in *gids {
                            if is_min {
                                table.update_min_str(agg_idx, gid, val.as_ref());
                            } else {
                                table.update_max_str(agg_idx, gid, val.as_ref());
                            }
                        }
                    }
                }
            } else {
                let nulls = nulls.as_ref().unwrap();
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if nulls.is_valid(r) {
                        if is_min {
                            table.update_min_str(agg_idx, gid, val.as_ref());
                        } else {
                            table.update_max_str(agg_idx, gid, val.as_ref());
                        }
                    }
                });
            }
        }
        (V4ScalarKind::Utf8, DecodedColPage::DictUtf8(v)) => {
            for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                let c = v.codes[r];
                if c != u32::MAX {
                    let s = v.dict_value(c as usize);
                    if is_min {
                        table.update_min_str(agg_idx, gid, s);
                    } else {
                        table.update_max_str(agg_idx, gid, s);
                    }
                }
            });
        }
        (V4ScalarKind::Utf8, DecodedColPage::Array(arr)) => {
            if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        if is_min {
                            table.update_min_str(agg_idx, gid, a.value(r));
                        } else {
                            table.update_max_str(agg_idx, gid, a.value(r));
                        }
                    }
                });
            } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        if is_min {
                            table.update_min_str(agg_idx, gid, a.value(r));
                        } else {
                            table.update_max_str(agg_idx, gid, a.value(r));
                        }
                    }
                });
            }
        }
        (V4ScalarKind::I64 | V4ScalarKind::I32, DecodedColPage::Array(arr)) => {
            if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        if is_min {
                            table.update_min_i64(agg_idx, gid, a.value(r));
                        } else {
                            table.update_max_i64(agg_idx, gid, a.value(r));
                        }
                    }
                });
            } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        let v = i64::from(a.value(r));
                        if is_min {
                            table.update_min_i64(agg_idx, gid, v);
                        } else {
                            table.update_max_i64(agg_idx, gid, v);
                        }
                    }
                });
            }
        }
        (V4ScalarKind::U64 | V4ScalarKind::U32, DecodedColPage::Array(arr)) => {
            if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        if is_min {
                            table.update_min_u64(agg_idx, gid, a.value(r));
                        } else {
                            table.update_max_u64(agg_idx, gid, a.value(r));
                        }
                    }
                });
            } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        let v = u64::from(a.value(r));
                        if is_min {
                            table.update_min_u64(agg_idx, gid, v);
                        } else {
                            table.update_max_u64(agg_idx, gid, v);
                        }
                    }
                });
            }
        }
        (V4ScalarKind::F64 | V4ScalarKind::F32, DecodedColPage::Array(arr)) => {
            if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        if is_min {
                            table.update_min_f64(agg_idx, gid, a.value(r));
                        } else {
                            table.update_max_f64(agg_idx, gid, a.value(r));
                        }
                    }
                });
            } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
                for_each_row_gid(grouping, local_sel, row_count, |r, gid| {
                    if a.is_valid(r) {
                        let v = f64::from(a.value(r));
                        if is_min {
                            table.update_min_f64(agg_idx, gid, v);
                        } else {
                            table.update_max_f64(agg_idx, gid, v);
                        }
                    }
                });
            }
        }
        _ => {}
    }
}
