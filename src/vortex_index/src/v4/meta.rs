// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Compact binary metadata (`meta_v4`) for `.vix` Format Version 4.
//!
//! Supports two backward-compatible metadata revisions inside `version = "4"` Puffin files:
//!
//! - **`META_VERSION_V1` (1)**: inline `SourceDir` + single zstd-compressed `page_tables_blob`.
//!   Reader decodes `source_blocks` zero-copy on demand (21-byte fixed stride over `Bytes`) and
//!   defers `page_tables_blob` zstd decompression until a column page table is actually needed.
//!
//! - **`META_VERSION_V2` (2)**:
//!   - Physical Puffin blob order:
//!     `[cols_v4][source_v4][optional original_v4][page_tables_v4][optional original_dir_v4][source_dir_v4][meta_v4][Footer]`
//!   - `meta_v4` header (16B) + zstd-1 compressed body containing `StripeTable`, delta-coded
//!     `ZoneTable`, sorted `ColDirectory` (file-level stats + per-column pointers into
//!     `page_tables_v4`), and an inlined sparse page table for `_timestamp` (~1–3 KiB).
//!     Even on a 3,000-column wide file, `meta_v4` is ~25–60 KiB.
//!   - `source_dir_v4` sits IMMEDIATELY before `meta_v4` with per-stripe zstd-1 compressed chunks
//!     stored in REVERSE stripe order (`N-1 ..= 0`) so Stripe 0 (newest rows for
//!     `SELECT * ORDER BY _timestamp DESC LIMIT N`) is literally adjacent to `meta_v4` and
//!     guaranteed to land in the initial 768 KiB fat-tail read with 0 extra RTTs.
//!   - `page_tables_v4` stores each column's page table independently with sparse non-null bitmap
//!     coding (eliminating 95%+ `AllNull` pages on wide schemas), delta byte offsets, varints,
//!     and per-column zstd-1 compression.

use std::{
    collections::HashSet,
    ops::Range,
    sync::{Arc, OnceLock},
};
use parking_lot::RwLock;
use rapidhash::fast::GlobalState;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;

use crate::{
    docs::{BoundValue, ColumnBound, NumScalar, cmp_num_vs_bound},
    error::{Result, VixError},
    writer::TIMESTAMP_COL_NAME,
};

const META_MAGIC: &[u8; 4] = b"O2V4";
pub const META_VERSION_V1: u16 = 1;
pub const META_VERSION_V2: u16 = 2;

const FLAG_HAS_ORIGINAL: u16 = 1 << 0;
const FLAG_COLUMNS_COMPLETE: u16 = 1 << 1;
const FLAG_PAGE_TABLES_ZSTD: u16 = 1 << 2;
const FLAG_META_BODY_ZSTD: u16 = 1 << 3;

pub const PT_FLAG_SPARSE: u8 = 1 << 0;
pub const PT_FLAG_ZSTD: u8 = 1 << 1;

/// Fixed serialized size of one `SourceBlockMeta` record in `META_VERSION_V1`.
pub const V1_SOURCE_BLOCK_STRIDE: usize = 21;

/// Supported column primitive/string types in `cols_v4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ColDType {
    Int64 = 1,
    UInt64 = 2,
    Float64 = 3,
    Boolean = 4,
    Utf8 = 5,
    Int32 = 6,
    UInt32 = 7,
    Float32 = 8,
    Binary = 9,
}

impl ColDType {
    pub fn from_arrow(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Int8 | DataType::Int16 | DataType::Int64 => Some(Self::Int64),
            DataType::Int32 => Some(Self::Int32),
            DataType::UInt8 | DataType::UInt16 | DataType::UInt64 => Some(Self::UInt64),
            DataType::UInt32 => Some(Self::UInt32),
            DataType::Float64 => Some(Self::Float64),
            DataType::Float32 => Some(Self::Float32),
            DataType::Boolean => Some(Self::Boolean),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(Self::Utf8),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Some(Self::Binary),
            _ => None,
        }
    }

    pub fn to_arrow(self) -> DataType {
        match self {
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::Float64 => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            // Native Arrow StringViewArray (`Utf8View`) aligns directly with OpenObserve's
            // DataFusion logical schema (`utf8_view_enabled`) and enables zero-copy
            // dictionary-buffer sharing on `DictUtf8` / `Constant` / `Zstd1Utf8` pages.
            Self::Utf8 => DataType::Utf8View,
            Self::Int32 => DataType::Int32,
            Self::UInt32 => DataType::UInt32,
            Self::Float32 => DataType::Float32,
            Self::Binary => DataType::Binary,
        }
    }

    fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Int64),
            2 => Ok(Self::UInt64),
            3 => Ok(Self::Float64),
            4 => Ok(Self::Boolean),
            5 => Ok(Self::Utf8),
            6 => Ok(Self::Int32),
            7 => Ok(Self::UInt32),
            8 => Ok(Self::Float32),
            9 => Ok(Self::Binary),
            _ => Err(VixError::Malformed(format!("unknown v4 ColDType tag {v}"))),
        }
    }
}

/// Compact scalar bound stored in file-level and 8,192-row page-level min/max metadata.
#[derive(Debug, Clone, PartialEq)]
pub enum StatScalar {
    I64(i64),
    U64(u64),
    F64(f64),
    Bool(bool),
    /// Prefix-truncated UTF-8 bound (max 32 bytes; max bound is prefix-incremented
    /// so comparisons remain strictly conservative for pruning).
    Str(String),
}

impl StatScalar {
    pub fn as_num_scalar(&self) -> Option<NumScalar> {
        match *self {
            Self::I64(v) => Some(NumScalar::I64(v)),
            Self::U64(v) => i64::try_from(v)
                .ok()
                .map(NumScalar::I64)
                .or(Some(NumScalar::F64(v as f64))),
            Self::F64(v) => Some(NumScalar::F64(v)),
            _ => None,
        }
    }

    pub fn merge_min(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (None, x) | (x, None) => x,
            (Some(Self::I64(x)), Some(Self::I64(y))) => Some(Self::I64(x.min(y))),
            (Some(Self::U64(x)), Some(Self::U64(y))) => Some(Self::U64(x.min(y))),
            (Some(Self::F64(x)), Some(Self::F64(y))) => Some(Self::F64(x.min(y))),
            (Some(Self::Bool(x)), Some(Self::Bool(y))) => Some(Self::Bool(x & y)),
            (Some(Self::Str(x)), Some(Self::Str(y))) => Some(Self::Str(if x <= y { x } else { y })),
            (Some(_), Some(_)) => None,
        }
    }

    pub fn merge_max(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (None, x) | (x, None) => x,
            (Some(Self::I64(x)), Some(Self::I64(y))) => Some(Self::I64(x.max(y))),
            (Some(Self::U64(x)), Some(Self::U64(y))) => Some(Self::U64(x.max(y))),
            (Some(Self::F64(x)), Some(Self::F64(y))) => Some(Self::F64(x.max(y))),
            (Some(Self::Bool(x)), Some(Self::Bool(y))) => Some(Self::Bool(x | y)),
            (Some(Self::Str(x)), Some(Self::Str(y))) => Some(Self::Str(if x >= y { x } else { y })),
            (Some(_), Some(_)) => None,
        }
    }

    /// Returns `true` if a page/file with `[min, max]` and `non_null` present rows
    /// can be PROVABLY SKIPPED under `bound`. Conservative: returns `false` on any ambiguity.
    pub fn can_prune(
        non_null: u64,
        min: Option<&Self>,
        max: Option<&Self>,
        bound: &ColumnBound,
    ) -> bool {
        if non_null == 0 {
            return true;
        }
        if let Some((bmin, inclusive)) = &bound.min
            && let Some(stat_max) = max
        {
            if let Some(ord) = compare_stat_vs_bound(stat_max, bmin) {
                if ord.is_lt() || (!inclusive && ord.is_eq()) {
                    return true;
                }
            }
        }
        if let Some((bmax, inclusive)) = &bound.max
            && let Some(stat_min) = min
        {
            if let Some(ord) = compare_stat_vs_bound(stat_min, bmax) {
                if ord.is_gt() || (!inclusive && ord.is_eq()) {
                    return true;
                }
            }
        }
        false
    }

    pub(super) fn heap_bytes(&self) -> usize {
        match self {
            Self::Str(s) => s.capacity(),
            _ => 0,
        }
    }
}

fn compare_stat_vs_bound(stat: &StatScalar, bound: &BoundValue) -> Option<std::cmp::Ordering> {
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
        (StatScalar::U64(s), BoundValue::F64(b)) => crate::docs::cmp_i128_vs_f64(i128::from(*s), *b),
        _ => stat
            .as_num_scalar()
            .and_then(|num| cmp_num_vs_bound(num, bound)),
    }
}

/// Truncate a string for a conservative MIN bound (plain prefix is always `<=` full string).
pub fn truncate_min_str(s: &str) -> String {
    const MAX_BYTES: usize = 32;
    if s.len() <= MAX_BYTES {
        return s.to_string();
    }
    let mut end = MAX_BYTES;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

/// Truncate a string for a conservative MAX bound (increment last char so bound stays `>=` full string).
pub fn truncate_max_str(s: &str) -> Option<String> {
    const MAX_BYTES: usize = 32;
    if s.len() <= MAX_BYTES {
        return Some(s.to_string());
    }
    let mut end = MAX_BYTES;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = &s[..end];
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(c) = chars.pop() {
        if let Some(next) = char::from_u32(u32::from(c).saturating_add(1)) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// Physical metadata of one Stripe inside `.vix` v4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StripeMeta {
    pub row_start: u64,
    pub row_count: u64,
    pub page_start: u32,
    pub page_count: u32,
    /// Byte range inside `cols_v4` blob.
    pub cols_byte_start: u64,
    pub cols_byte_len: u64,
    /// Byte range inside `source_v4` blob (excluding dict).
    pub source_byte_start: u64,
    pub source_byte_len: u64,
    /// Trained zstd dictionary range inside `source_v4` blob (len == 0 means no dict).
    pub source_dict_offset: u64,
    pub source_dict_len: u32,
    /// Optional trained zstd dictionary range inside `original_v4` blob.
    pub original_dict_offset: u64,
    pub original_dict_len: u32,
    /// `META_VERSION_V2`: byte range of this stripe's compressed micro-block directory inside
    /// `source_dir_v4` (0 for v1).
    pub source_dir_offset: u64,
    pub source_dir_comp_len: u32,
    pub source_dir_raw_len: u32,
    pub source_block_start: u32,
    pub source_block_count: u32,
    /// `META_VERSION_V2`: optional `_original` byte range inside `original_dir_v4`.
    pub original_dir_offset: u64,
    pub original_dir_comp_len: u32,
    pub original_dir_raw_len: u32,
    pub original_block_start: u32,
    pub original_block_count: u32,
}

/// Per-8,192-row-page timestamp zone entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZonePage {
    pub row_count: u32,
    pub ts_min: i64,
    pub ts_max: i64,
}

/// Physical metadata of one micro-block in `source_v4` / `original_v4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceBlockMeta {
    pub byte_offset: u64,
    pub comp_len: u32,
    pub raw_len: u32,
    pub stripe_id: u16,
    pub row_count: u16,
    /// Codec: 0 = raw, 1 = zstd-1 (plain), 2 = zstd-1 + stripe dict.
    pub codec: u8,
}

/// Lazy backing store for `source_blocks` / `original_blocks`.
///
/// - `Eager`: used by in-memory writers/tests.
/// - `V1Raw`: zero-copy slice of the 21-byte fixed-stride records from `META_VERSION_V1`,
///   avoiding 2–8.6 MB `Vec<SourceBlockMeta>` allocations on non-`_source` queries.
/// - `V2External`: micro-block directories live in the stripe-chunked `source_dir_v4` blob
///   and are decoded lazily per touched stripe (~10 KiB/stripe).
#[derive(Debug, Clone)]
pub enum SourceBlocksStore {
    Eager(Vec<SourceBlockMeta>),
    V1Raw { raw: Bytes, count: usize },
    V2External,
}

impl SourceBlocksStore {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Eager(v) => v.len(),
            Self::V1Raw { count, .. } => *count,
            Self::V2External => 0,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn get(&self, idx: usize) -> Option<SourceBlockMeta> {
        match self {
            Self::Eager(v) => v.get(idx).copied(),
            Self::V1Raw { raw, count } => {
                if idx >= *count {
                    return None;
                }
                let off = idx * V1_SOURCE_BLOCK_STRIDE;
                let s = raw.get(off..off + V1_SOURCE_BLOCK_STRIDE)?;
                Some(SourceBlockMeta {
                    byte_offset: u64::from_le_bytes(s[0..8].try_into().unwrap()),
                    comp_len: u32::from_le_bytes(s[8..12].try_into().unwrap()),
                    raw_len: u32::from_le_bytes(s[12..16].try_into().unwrap()),
                    stripe_id: u16::from_le_bytes(s[16..18].try_into().unwrap()),
                    row_count: u16::from_le_bytes(s[18..20].try_into().unwrap()),
                    codec: s[20],
                })
            }
            Self::V2External => None,
        }
    }

    pub fn to_vec(&self) -> Vec<SourceBlockMeta> {
        match self {
            Self::Eager(v) => v.clone(),
            Self::V1Raw { count, .. } => {
                let mut out = Vec::with_capacity(*count);
                for i in 0..*count {
                    if let Some(b) = self.get(i) {
                        out.push(b);
                    }
                }
                out
            }
            Self::V2External => Vec::new(),
        }
    }

    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::Eager(v) => v.capacity() * std::mem::size_of::<SourceBlockMeta>(),
            Self::V1Raw { raw, .. } => raw.len(),
            Self::V2External => 0,
        }
    }
}

/// Lazy backing store for column page tables inside `MetaV4`.
#[derive(Debug, Clone)]
pub enum PageTablesStore {
    /// Uncompressed inline v1 page tables.
    V1Raw(Bytes),
    /// Zstd-compressed inline v1 page tables — decompressed lazily ONLY when a column's
    /// page table is actually accessed (0 decompression on file-pruned / schema-only opens!).
    V1Zstd {
        comp: Bytes,
        raw_len: usize,
        decoded: Arc<OnceLock<Arc<Vec<u8>>>>,
    },
    /// `META_VERSION_V2`: per-column sparse/compressed page tables live in `page_tables_v4`;
    /// `_timestamp`'s tiny page table is inlined directly here so `SELECT *` never touches
    /// `page_tables_v4`.
    V2External {
        inline_ts: Option<Arc<Vec<PageMeta>>>,
    },
}

impl PageTablesStore {
    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::V1Raw(b) => b.len(),
            Self::V1Zstd { comp, decoded, .. } => {
                comp.len() + decoded.get().map_or(0, |v| v.capacity())
            }
            Self::V2External { inline_ts } => {
                inline_ts.as_ref().map_or(0, |v| {
                    v.capacity() * std::mem::size_of::<PageMeta>()
                        + v.iter().map(PageMeta::heap_bytes).sum::<usize>()
                })
            }
        }
    }
}

/// Physical metadata of one 8,192-row column page in `cols_v4`.
#[derive(Debug, Clone, PartialEq)]
pub struct PageMeta {
    /// Byte offset inside `cols_v4` blob.
    pub byte_offset: u64,
    pub comp_len: u32,
    pub raw_len: u32,
    pub codec: u8,
    pub non_null_count: u16,
    pub min: Option<StatScalar>,
    pub max: Option<StatScalar>,
}

impl PageMeta {
    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.min.as_ref().map_or(0, StatScalar::heap_bytes)
            + self.max.as_ref().map_or(0, StatScalar::heap_bytes)
    }
}

/// Directory entry for one column in `meta_v4` (sorted by `name`).
/// Process-wide column-name interner for `MetaV4` directories.
/// Wide streams such as `logs/default` (25,446 columns × 1,500+ files/querier) share the same
/// column names across thousands of files; interning turns 38M duplicate heap `String`s into
/// one shared `Arc<str>` per distinct column name (~1.5 MB process-wide).
const MAX_INTERNED_NAMES: usize = 262_144;

#[inline]
fn col_interner() -> &'static RwLock<HashSet<Arc<str>, GlobalState>> {
    static INTERNER: OnceLock<RwLock<HashSet<Arc<str>, GlobalState>>> = OnceLock::new();
    INTERNER.get_or_init(|| {
        RwLock::new(HashSet::with_capacity_and_hasher(4096, GlobalState::default()))
    })
}

pub fn intern_col_name(name: &str) -> Arc<str> {
    let lock = col_interner();
    if let Some(existing) = lock.read().get(name) {
        return Arc::clone(existing);
    }
    let mut w = lock.write();
    if let Some(existing) = w.get(name) {
        return Arc::clone(existing);
    }
    let arc: Arc<str> = Arc::from(name);
    if w.len() < MAX_INTERNED_NAMES {
        w.insert(Arc::clone(&arc));
    }
    arc
}

/// Insert any cold-missed column names into the process-wide interner under a single write lock
/// after the file's directory read loop has released its shared read lock.
fn commit_missed_col_names(columns: &mut [ColDirEntry], missed: Vec<usize>) {
    if missed.is_empty() {
        return;
    }
    let mut w = col_interner().write();
    for idx in missed {
        let entry = &mut columns[idx];
        if let Some(existing) = w.get(entry.name.as_ref()) {
            entry.name = Arc::clone(existing);
        } else if w.len() < MAX_INTERNED_NAMES {
            w.insert(Arc::clone(&entry.name));
        }
    }
}

/// Directory entry for one column in `meta_v4` (sorted by `name`).
#[derive(Debug, Clone, PartialEq)]
pub struct ColDirEntry {
    pub name: Arc<str>,
    pub dtype: ColDType,
    pub non_null_count: u64,
    /// Boxed `(min, max)` stats — `None` on all-null/statless columns (8 B instead of 64 B inline,
    /// cutting 25k-column wide-schema directory footprint by ~1.4 MB/file).
    pub stats: Option<Box<(Option<StatScalar>, Option<StatScalar>)>>,
    /// Offset and byte length of this column's encoded `Vec<PageMeta>`.
    /// - In v1: byte offset & raw length inside `page_tables_blob`.
    /// - In v2: byte offset & compressed length inside `page_tables_v4` blob.
    pub page_table_offset: u64,
    pub page_table_len: u32,
    /// `META_VERSION_V2`: uncompressed length of this column's page table (`0` in v1).
    pub page_table_raw_len: u32,
    /// `META_VERSION_V2`: bitflags (`PT_FLAG_SPARSE`, `PT_FLAG_ZSTD`; `0` in v1).
    pub page_table_flags: u8,
}

impl ColDirEntry {
    #[inline]
    pub fn box_stats(
        min: Option<StatScalar>,
        max: Option<StatScalar>,
    ) -> Option<Box<(Option<StatScalar>, Option<StatScalar>)>> {
        if min.is_none() && max.is_none() {
            None
        } else {
            Some(Box::new((min, max)))
        }
    }

    #[inline]
    pub fn min(&self) -> Option<&StatScalar> {
        self.stats.as_deref().and_then(|(lo, _)| lo.as_ref())
    }

    #[inline]
    pub fn max(&self) -> Option<&StatScalar> {
        self.stats.as_deref().and_then(|(_, hi)| hi.as_ref())
    }
}

/// Parsed top-level `meta_v4` directory.
#[derive(Debug, Clone)]
pub struct MetaV4 {
    pub meta_version: u16,
    pub row_count: u64,
    pub page_rows: u32,
    pub source_block_rows: u32,
    pub zstd_level: i32,
    pub columns_complete: bool,
    pub has_original: bool,
    pub stripes: Vec<StripeMeta>,
    pub zones: Vec<ZonePage>,
    pub source_blocks: SourceBlocksStore,
    pub original_blocks: SourceBlocksStore,
    pub columns: Vec<ColDirEntry>,
    pub page_tables: PageTablesStore,
}

impl MetaV4 {
    pub fn find_column(&self, name: &str) -> Option<(usize, &ColDirEntry)> {
        self.columns
            .binary_search_by(|c| c.name.as_ref().cmp(name))
            .ok()
            .map(|idx| (idx, &self.columns[idx]))
    }

    pub fn is_v2(&self) -> bool {
        self.meta_version >= META_VERSION_V2
    }

    pub fn inline_ts_page_table(&self) -> Option<Arc<Vec<PageMeta>>> {
        match &self.page_tables {
            PageTablesStore::V2External { inline_ts } => inline_ts.clone(),
            _ => None,
        }
    }

    /// Approximate heap bytes retained by this `MetaV4` instance (for cache budgeting).
    pub fn retained_bytes(&self) -> usize {
        let cols_bytes: usize = self
            .columns
            .iter()
            .map(|c| {
                // Column names are interned process-wide (`Arc<str>`), so per-file retention
                // charges the fixed `ColDirEntry` slot plus any boxed stats, not duplicate names.
                let stats_bytes = c.stats.as_deref().map_or(0, |(lo, hi)| {
                    std::mem::size_of::<(Option<StatScalar>, Option<StatScalar>)>()
                        + lo.as_ref().map_or(0, StatScalar::heap_bytes)
                        + hi.as_ref().map_or(0, StatScalar::heap_bytes)
                });
                std::mem::size_of::<ColDirEntry>()
                    + stats_bytes
            })
            .sum();
        let cols_slack = self
            .columns
            .capacity()
            .saturating_sub(self.columns.len())
            * std::mem::size_of::<ColDirEntry>();
        std::mem::size_of::<Self>()
            + self.stripes.capacity() * std::mem::size_of::<StripeMeta>()
            + self.zones.capacity() * std::mem::size_of::<ZonePage>()
            + self.source_blocks.retained_bytes()
            + self.original_blocks.retained_bytes()
            + cols_bytes
            + cols_slack
            + self.page_tables.retained_bytes()
    }

    /// Decode one column's per-page table from inline v1 storage (or inline `_timestamp` on v2).
    /// For non-`_timestamp` columns in `META_VERSION_V2`, callers should use
    /// `VixDocsV4::get_page_table` which fetches from `page_tables_v4`.
    pub fn decode_page_table(&self, col: &ColDirEntry) -> Result<Vec<PageMeta>> {
        match &self.page_tables {
            PageTablesStore::V1Raw(blob) => decode_v1_page_table_slice(blob, col),
            PageTablesStore::V1Zstd {
                comp,
                raw_len,
                decoded,
            } => {
                let raw_arc = if let Some(existing) = decoded.get() {
                    Arc::clone(existing)
                } else {
                    let decompressed = zstd::bulk::decompress(comp, *raw_len).map_err(|e| {
                        VixError::Malformed(format!("v4 meta page_tables zstd: {e}"))
                    })?;
                    let arc = Arc::new(decompressed);
                    let _ = decoded.set(Arc::clone(&arc));
                    Arc::clone(decoded.get().unwrap())
                };
                decode_v1_page_table_slice(&raw_arc, col)
            }
            PageTablesStore::V2External { inline_ts } => {
                if col.name.as_ref() == TIMESTAMP_COL_NAME
                    && let Some(ts_pt) = inline_ts
                {
                    return Ok(ts_pt.as_ref().clone());
                }
                Err(VixError::Malformed(format!(
                    "v4 meta v2 page table for {:?} lives in external page_tables_v4 blob",
                    col.name
                )))
            }
        }
    }

    pub fn arrow_schema(&self) -> SchemaRef {
        let mut fields = Vec::with_capacity(self.columns.len() + 2);
        for c in &self.columns {
            let nullable = c.name.as_ref() != crate::TIMESTAMP_COL_NAME;
            fields.push(Field::new(c.name.as_ref(), c.dtype.to_arrow(), nullable));
        }
        fields.push(Field::new(
            crate::SOURCE_COL_NAME,
            DataType::Utf8View,
            false,
        ));
        if self.has_original {
            fields.push(Field::new(
                crate::ORIGINAL_DATA_COL_NAME,
                DataType::Utf8View,
                true,
            ));
        }
        Arc::new(Schema::new(fields))
    }

    pub fn page_row_range(&self, page_idx: usize) -> Range<u64> {
        let start = page_idx as u64 * self.page_rows as u64;
        let count = self
            .zones
            .get(page_idx)
            .map_or(0, |z| u64::from(z.row_count));
        start..start + count
    }

    /// Encode in legacy `META_VERSION_V1` format (100% compatible with older readers).
    pub fn encode(&self) -> Vec<u8> {
        let source_blocks_vec = self.source_blocks.to_vec();
        let orig_blocks_vec = if self.has_original {
            self.original_blocks.to_vec()
        } else {
            Vec::new()
        };
        let raw_pt_bytes: Vec<u8> = match &self.page_tables {
            PageTablesStore::V1Raw(b) => b.to_vec(),
            PageTablesStore::V1Zstd {
                comp,
                raw_len,
                decoded,
            } => {
                if let Some(d) = decoded.get() {
                    d.as_ref().clone()
                } else {
                    zstd::bulk::decompress(comp, *raw_len).unwrap_or_default()
                }
            }
            PageTablesStore::V2External { .. } => Vec::new(),
        };

        let mut out = Vec::with_capacity(
            64 + self.stripes.len() * 64
                + self.zones.len() * 20
                + source_blocks_vec.len() * V1_SOURCE_BLOCK_STRIDE
                + self.columns.len() * 48
                + raw_pt_bytes.len(),
        );
        out.extend_from_slice(META_MAGIC);
        out.extend_from_slice(&META_VERSION_V1.to_le_bytes());
        let mut flags = 0u16;
        if self.has_original {
            flags |= FLAG_HAS_ORIGINAL;
        }
        if self.columns_complete {
            flags |= FLAG_COLUMNS_COMPLETE;
        }
        let (pt_payload, pt_compressed) = if raw_pt_bytes.len() > 4096 {
            match zstd::bulk::compress(&raw_pt_bytes, 1) {
                Ok(c) if c.len() * 100 < raw_pt_bytes.len() * 85 => {
                    flags |= FLAG_PAGE_TABLES_ZSTD;
                    (Some(c), true)
                }
                _ => (None, false),
            }
        } else {
            (None, false)
        };
        out.extend_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&self.row_count.to_le_bytes());
        out.extend_from_slice(&self.page_rows.to_le_bytes());
        out.extend_from_slice(&self.source_block_rows.to_le_bytes());
        out.extend_from_slice(&self.zstd_level.to_le_bytes());

        // Stripes
        out.extend_from_slice(&(self.stripes.len() as u32).to_le_bytes());
        for s in &self.stripes {
            out.extend_from_slice(&s.row_start.to_le_bytes());
            out.extend_from_slice(&s.row_count.to_le_bytes());
            out.extend_from_slice(&s.page_start.to_le_bytes());
            out.extend_from_slice(&s.page_count.to_le_bytes());
            out.extend_from_slice(&s.cols_byte_start.to_le_bytes());
            out.extend_from_slice(&s.cols_byte_len.to_le_bytes());
            out.extend_from_slice(&s.source_byte_start.to_le_bytes());
            out.extend_from_slice(&s.source_byte_len.to_le_bytes());
            out.extend_from_slice(&s.source_dict_offset.to_le_bytes());
            out.extend_from_slice(&s.source_dict_len.to_le_bytes());
            out.extend_from_slice(&s.original_dict_offset.to_le_bytes());
            out.extend_from_slice(&s.original_dict_len.to_le_bytes());
        }

        // Zones
        out.extend_from_slice(&(self.zones.len() as u32).to_le_bytes());
        for z in &self.zones {
            out.extend_from_slice(&z.row_count.to_le_bytes());
            out.extend_from_slice(&z.ts_min.to_le_bytes());
            out.extend_from_slice(&z.ts_max.to_le_bytes());
        }

        // Source blocks
        encode_source_blocks_v1(&source_blocks_vec, &mut out);
        if self.has_original {
            encode_source_blocks_v1(&orig_blocks_vec, &mut out);
        }

        // Column directory
        out.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for c in &self.columns {
            write_str(&c.name, &mut out);
            out.push(c.dtype as u8);
            out.extend_from_slice(&c.non_null_count.to_le_bytes());
            write_opt_scalar(c.min(), &mut out);
            write_opt_scalar(c.max(), &mut out);
            out.extend_from_slice(&(c.page_table_offset as u32).to_le_bytes());
            out.extend_from_slice(&c.page_table_len.to_le_bytes());
        }

        // Page tables blob
        if pt_compressed {
            let c = pt_payload.as_ref().unwrap();
            out.extend_from_slice(&(raw_pt_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&(c.len() as u32).to_le_bytes());
            out.extend_from_slice(c);
        } else {
            out.extend_from_slice(&(raw_pt_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&raw_pt_bytes);
        }
        out
    }

    /// Encode the compact `META_VERSION_V2` header+directory blob (zstd-1 compressed).
    /// Expects `self.stripes` to already carry `source_dir_*` pointers and `self.columns`
    /// to carry per-column `page_tables_v4` pointers; `inline_ts_pages` (when present) is
    /// inlined directly inside `meta_v4` so `SELECT *` never touches `page_tables_v4`.
    pub fn encode_v2(&self, inline_ts_pages: Option<&[PageMeta]>) -> Result<Vec<u8>> {
        let mut body = Vec::with_capacity(
            64 + self.stripes.len() * 112 + self.zones.len() * 12 + self.columns.len() * 48,
        );
        body.extend_from_slice(&self.row_count.to_le_bytes());
        body.extend_from_slice(&self.page_rows.to_le_bytes());
        body.extend_from_slice(&self.source_block_rows.to_le_bytes());
        body.extend_from_slice(&self.zstd_level.to_le_bytes());

        // Stripes
        write_var_u32(self.stripes.len() as u32, &mut body);
        for s in &self.stripes {
            body.extend_from_slice(&s.row_start.to_le_bytes());
            body.extend_from_slice(&s.row_count.to_le_bytes());
            write_var_u32(s.page_start, &mut body);
            write_var_u32(s.page_count, &mut body);
            body.extend_from_slice(&s.cols_byte_start.to_le_bytes());
            body.extend_from_slice(&s.cols_byte_len.to_le_bytes());
            body.extend_from_slice(&s.source_byte_start.to_le_bytes());
            body.extend_from_slice(&s.source_byte_len.to_le_bytes());
            body.extend_from_slice(&s.source_dict_offset.to_le_bytes());
            write_var_u32(s.source_dict_len, &mut body);
            body.extend_from_slice(&s.original_dict_offset.to_le_bytes());
            write_var_u32(s.original_dict_len, &mut body);
            body.extend_from_slice(&s.source_dir_offset.to_le_bytes());
            write_var_u32(s.source_dir_comp_len, &mut body);
            write_var_u32(s.source_dir_raw_len, &mut body);
            write_var_u32(s.source_block_start, &mut body);
            write_var_u32(s.source_block_count, &mut body);
            if self.has_original {
                body.extend_from_slice(&s.original_dir_offset.to_le_bytes());
                write_var_u32(s.original_dir_comp_len, &mut body);
                write_var_u32(s.original_dir_raw_len, &mut body);
                write_var_u32(s.original_block_start, &mut body);
                write_var_u32(s.original_block_count, &mut body);
            }
        }

        // Zones (delta-encoded timestamps for high compression)
        write_var_u32(self.zones.len() as u32, &mut body);
        if !self.zones.is_empty() {
            for z in &self.zones {
                write_var_u32(z.row_count, &mut body);
            }
            let z0 = self.zones[0];
            body.extend_from_slice(&z0.ts_min.to_le_bytes());
            write_var_i64(z0.ts_max.wrapping_sub(z0.ts_min), &mut body);
            let mut prev_min = z0.ts_min;
            for z in &self.zones[1..] {
                write_var_i64(z.ts_min.wrapping_sub(prev_min), &mut body);
                write_var_i64(z.ts_max.wrapping_sub(z.ts_min), &mut body);
                prev_min = z.ts_min;
            }
        }

        // Column directory
        write_var_u32(self.columns.len() as u32, &mut body);
        for c in &self.columns {
            write_str(&c.name, &mut body);
            body.push(c.dtype as u8);
            write_var_u64(c.non_null_count, &mut body);
            write_opt_scalar(c.min(), &mut body);
            write_opt_scalar(c.max(), &mut body);
            write_var_u64(c.page_table_offset, &mut body);
            write_var_u32(c.page_table_len, &mut body);
            write_var_u32(c.page_table_raw_len, &mut body);
            body.push(c.page_table_flags);
        }

        // Optional inline `_timestamp` sparse page table (raw — compressed with meta_v4 body!)
        if let Some(ts_pages) = inline_ts_pages {
            let mut ts_buf = Vec::new();
            encode_sparse_page_table_raw(ts_pages, &mut ts_buf);
            write_var_u32(ts_buf.len() as u32, &mut body);
            body.extend_from_slice(&ts_buf);
        } else {
            write_var_u32(0, &mut body);
        }

        let mut flags = 0u16;
        if self.has_original {
            flags |= FLAG_HAS_ORIGINAL;
        }
        if self.columns_complete {
            flags |= FLAG_COLUMNS_COMPLETE;
        }
        let raw_len = u32::try_from(body.len())
            .map_err(|_| VixError::Writer("v4 meta v2 body exceeds u32".into()))?;
        let payload = if body.len() > 256 {
            match zstd::bulk::compress(&body, 1) {
                Ok(c) if c.len() * 100 < body.len() * 90 => {
                    flags |= FLAG_META_BODY_ZSTD;
                    c
                }
                _ => body,
            }
        } else {
            body
        };
        let comp_len = u32::try_from(payload.len())
            .map_err(|_| VixError::Writer("v4 meta v2 payload exceeds u32".into()))?;

        let mut out = Vec::with_capacity(16 + payload.len());
        out.extend_from_slice(META_MAGIC);
        out.extend_from_slice(&META_VERSION_V2.to_le_bytes());
        out.extend_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.extend_from_slice(&comp_len.to_le_bytes());
        out.extend_from_slice(&payload);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_bytes(Bytes::copy_from_slice(bytes))
    }

    /// Zero-copy decode from owned `Bytes`:
    /// - For `META_VERSION_V1`: keeps `source_blocks` as a zero-copy 21B-stride slice and
    ///   keeps zstd-compressed `page_tables_blob` deferred until first column page table access.
    /// - For `META_VERSION_V2`: decompresses only the tiny (~25–60 KiB) top-level directory and
    ///   inlined `_timestamp` page table; `source_dir_v4` and `page_tables_v4` remain lazy!
    pub fn decode_bytes(bytes: Bytes) -> Result<Self> {
        let mut c = Cursor::new(&bytes);
        let magic = c.read_exact(4)?;
        if magic != META_MAGIC {
            return Err(VixError::Malformed("v4 meta magic mismatch".into()));
        }
        let version = c.read_u16()?;
        match version {
            META_VERSION_V1 => Self::decode_v1_bytes(bytes),
            META_VERSION_V2 => Self::decode_v2_bytes(&bytes),
            _ => Err(VixError::Malformed(format!(
                "unsupported v4 meta version {version}"
            ))),
        }
    }

    fn decode_v1_bytes(bytes: Bytes) -> Result<Self> {
        let mut c = Cursor::new(&bytes);
        c.pos = 6; // skip magic + version
        let flags = c.read_u16()?;
        let has_original = flags & FLAG_HAS_ORIGINAL != 0;
        let columns_complete = flags & FLAG_COLUMNS_COMPLETE != 0;
        let page_tables_zstd = flags & FLAG_PAGE_TABLES_ZSTD != 0;
        let row_count = c.read_u64()?;
        let page_rows = c.read_u32()?;
        let source_block_rows = c.read_u32()?;
        let zstd_level = c.read_i32()?;
        if page_rows == 0 || source_block_rows == 0 {
            return Err(VixError::Malformed(
                "v4 page_rows/source_block_rows cannot be zero".into(),
            ));
        }

        let stripe_count = c.read_u32()? as usize;
        let mut stripes = Vec::with_capacity(stripe_count);
        for _ in 0..stripe_count {
            stripes.push(StripeMeta {
                row_start: c.read_u64()?,
                row_count: c.read_u64()?,
                page_start: c.read_u32()?,
                page_count: c.read_u32()?,
                cols_byte_start: c.read_u64()?,
                cols_byte_len: c.read_u64()?,
                source_byte_start: c.read_u64()?,
                source_byte_len: c.read_u64()?,
                source_dict_offset: c.read_u64()?,
                source_dict_len: c.read_u32()?,
                original_dict_offset: c.read_u64()?,
                original_dict_len: c.read_u32()?,
                source_dir_offset: 0,
                source_dir_comp_len: 0,
                source_dir_raw_len: 0,
                source_block_start: 0,
                source_block_count: 0,
                original_dir_offset: 0,
                original_dir_comp_len: 0,
                original_dir_raw_len: 0,
                original_block_start: 0,
                original_block_count: 0,
            });
        }

        let zone_count = c.read_u32()? as usize;
        let mut zones = Vec::with_capacity(zone_count);
        for _ in 0..zone_count {
            zones.push(ZonePage {
                row_count: c.read_u32()?,
                ts_min: c.read_i64()?,
                ts_max: c.read_i64()?,
            });
        }

        // Zero-copy slice for v1 source_blocks!
        let sb_count = c.read_u32()? as usize;
        let sb_bytes_len = sb_count
            .checked_mul(V1_SOURCE_BLOCK_STRIDE)
            .ok_or_else(|| VixError::Malformed("v4 v1 source_blocks length overflow".into()))?;
        let sb_start = c.pos;
        let _ = c.read_exact(sb_bytes_len)?;
        let source_blocks = SourceBlocksStore::V1Raw {
            raw: bytes.slice(sb_start..sb_start + sb_bytes_len),
            count: sb_count,
        };

        let original_blocks = if has_original {
            let ob_count = c.read_u32()? as usize;
            let ob_bytes_len = ob_count
                .checked_mul(V1_SOURCE_BLOCK_STRIDE)
                .ok_or_else(|| {
                    VixError::Malformed("v4 v1 original_blocks length overflow".into())
                })?;
            let ob_start = c.pos;
            let _ = c.read_exact(ob_bytes_len)?;
            SourceBlocksStore::V1Raw {
                raw: bytes.slice(ob_start..ob_start + ob_bytes_len),
                count: ob_count,
            }
        } else {
            SourceBlocksStore::Eager(Vec::new())
        };

        let col_count = c.read_u32()? as usize;
        let mut columns = Vec::with_capacity(col_count);
        let mut missed = Vec::new();
        {
            // Acquire the interner read lock ONCE for the entire column directory instead of
            // 25k+ atomic lock/unlock round-trips per file (eliminates multi-core contention).
            let guard = col_interner().read();
            for idx in 0..col_count {
                let (name, is_miss) = read_interned_str_locked(&mut c, &guard)?;
                if is_miss {
                    missed.push(idx);
                }
                let dtype = ColDType::from_u8(c.read_u8()?)?;
                let non_null_count = c.read_u64()?;
                let min = read_opt_scalar(&mut c)?;
                let max = read_opt_scalar(&mut c)?;
                let page_table_offset = u64::from(c.read_u32()?);
                let page_table_len = c.read_u32()?;
                columns.push(ColDirEntry {
                    name,
                    dtype,
                    non_null_count,
                    stats: ColDirEntry::box_stats(min, max),
                    page_table_offset,
                    page_table_len,
                    page_table_raw_len: 0,
                    page_table_flags: 0,
                });
            }
        }
        commit_missed_col_names(&mut columns, missed);

        // Defer page_tables_blob decompression until first `decode_page_table` call!
        let page_tables = if page_tables_zstd {
            let raw_len = c.read_u32()? as usize;
            let comp_len = c.read_u32()? as usize;
            let comp_start = c.pos;
            let _ = c.read_exact(comp_len)?;
            PageTablesStore::V1Zstd {
                comp: bytes.slice(comp_start..comp_start + comp_len),
                raw_len,
                decoded: Arc::new(OnceLock::new()),
            }
        } else {
            let pt_len = c.read_u32()? as usize;
            let pt_start = c.pos;
            let _ = c.read_exact(pt_len)?;
            PageTablesStore::V1Raw(bytes.slice(pt_start..pt_start + pt_len))
        };

        Ok(Self {
            meta_version: META_VERSION_V1,
            row_count,
            page_rows,
            source_block_rows,
            zstd_level,
            columns_complete,
            has_original,
            stripes,
            zones,
            source_blocks,
            original_blocks,
            columns,
            page_tables,
        })
    }

    fn decode_v2_bytes(bytes: &[u8]) -> Result<Self> {
        let mut hdr = Cursor::new(bytes);
        hdr.pos = 6; // skip magic + version
        let flags = hdr.read_u16()?;
        let has_original = flags & FLAG_HAS_ORIGINAL != 0;
        let columns_complete = flags & FLAG_COLUMNS_COMPLETE != 0;
        let body_zstd = flags & FLAG_META_BODY_ZSTD != 0;
        let raw_len = hdr.read_u32()? as usize;
        let comp_len = hdr.read_u32()? as usize;
        let payload = hdr.read_exact(comp_len)?;

        let decompressed_owned;
        let body_slice: &[u8] = if body_zstd {
            decompressed_owned = zstd::bulk::decompress(payload, raw_len)
                .map_err(|e| VixError::Malformed(format!("v4 meta v2 zstd: {e}")))?;
            &decompressed_owned
        } else {
            payload
        };

        let mut c = Cursor::new(body_slice);
        let row_count = c.read_u64()?;
        let page_rows = c.read_u32()?;
        let source_block_rows = c.read_u32()?;
        let zstd_level = c.read_i32()?;
        if page_rows == 0 || source_block_rows == 0 {
            return Err(VixError::Malformed(
                "v4 page_rows/source_block_rows cannot be zero".into(),
            ));
        }

        let stripe_count = read_var_u32(&mut c)? as usize;
        let mut stripes = Vec::with_capacity(stripe_count);
        for _ in 0..stripe_count {
            let row_start = c.read_u64()?;
            let s_row_count = c.read_u64()?;
            let page_start = read_var_u32(&mut c)?;
            let page_count = read_var_u32(&mut c)?;
            let cols_byte_start = c.read_u64()?;
            let cols_byte_len = c.read_u64()?;
            let source_byte_start = c.read_u64()?;
            let source_byte_len = c.read_u64()?;
            let source_dict_offset = c.read_u64()?;
            let source_dict_len = read_var_u32(&mut c)?;
            let original_dict_offset = c.read_u64()?;
            let original_dict_len = read_var_u32(&mut c)?;
            let source_dir_offset = c.read_u64()?;
            let source_dir_comp_len = read_var_u32(&mut c)?;
            let source_dir_raw_len = read_var_u32(&mut c)?;
            let source_block_start = read_var_u32(&mut c)?;
            let source_block_count = read_var_u32(&mut c)?;
            let (
                original_dir_offset,
                original_dir_comp_len,
                original_dir_raw_len,
                original_block_start,
                original_block_count,
            ) = if has_original {
                (
                    c.read_u64()?,
                    read_var_u32(&mut c)?,
                    read_var_u32(&mut c)?,
                    read_var_u32(&mut c)?,
                    read_var_u32(&mut c)?,
                )
            } else {
                (0, 0, 0, 0, 0)
            };
            stripes.push(StripeMeta {
                row_start,
                row_count: s_row_count,
                page_start,
                page_count,
                cols_byte_start,
                cols_byte_len,
                source_byte_start,
                source_byte_len,
                source_dict_offset,
                source_dict_len,
                original_dict_offset,
                original_dict_len,
                source_dir_offset,
                source_dir_comp_len,
                source_dir_raw_len,
                source_block_start,
                source_block_count,
                original_dir_offset,
                original_dir_comp_len,
                original_dir_raw_len,
                original_block_start,
                original_block_count,
            });
        }

        let zone_count = read_var_u32(&mut c)? as usize;
        let mut zones = Vec::with_capacity(zone_count);
        if zone_count > 0 {
            let mut rcs = Vec::with_capacity(zone_count);
            for _ in 0..zone_count {
                rcs.push(read_var_u32(&mut c)?);
            }
            let ts_min0 = c.read_i64()?;
            let ts_span0 = read_var_i64(&mut c)?;
            zones.push(ZonePage {
                row_count: rcs[0],
                ts_min: ts_min0,
                ts_max: ts_min0.wrapping_add(ts_span0),
            });
            let mut prev_min = ts_min0;
            for &rc in &rcs[1..] {
                let dmin = read_var_i64(&mut c)?;
                let span = read_var_i64(&mut c)?;
                let tmin = prev_min.wrapping_add(dmin);
                zones.push(ZonePage {
                    row_count: rc,
                    ts_min: tmin,
                    ts_max: tmin.wrapping_add(span),
                });
                prev_min = tmin;
            }
        }

        let col_count = read_var_u32(&mut c)? as usize;
        let mut columns = Vec::with_capacity(col_count);
        let mut missed = Vec::new();
        {
            let guard = col_interner().read();
            for idx in 0..col_count {
                let (name, is_miss) = read_interned_str_locked(&mut c, &guard)?;
                if is_miss {
                    missed.push(idx);
                }
                let dtype = ColDType::from_u8(c.read_u8()?)?;
                let non_null_count = read_var_u64(&mut c)?;
                let min = read_opt_scalar(&mut c)?;
                let max = read_opt_scalar(&mut c)?;
                let page_table_offset = read_var_u64(&mut c)?;
                let page_table_len = read_var_u32(&mut c)?;
                let page_table_raw_len = read_var_u32(&mut c)?;
                let page_table_flags = c.read_u8()?;
                columns.push(ColDirEntry {
                    name,
                    dtype,
                    non_null_count,
                    stats: ColDirEntry::box_stats(min, max),
                    page_table_offset,
                    page_table_len,
                    page_table_raw_len,
                    page_table_flags,
                });
            }
        }
        commit_missed_col_names(&mut columns, missed);

        let inline_ts_len = read_var_u32(&mut c)? as usize;
        let inline_ts = if inline_ts_len > 0 {
            let raw = c.read_exact(inline_ts_len)?;
            Some(Arc::new(decode_sparse_page_table_raw(raw)?))
        } else {
            None
        };

        Ok(Self {
            meta_version: META_VERSION_V2,
            row_count,
            page_rows,
            source_block_rows,
            zstd_level,
            columns_complete,
            has_original,
            stripes,
            zones,
            source_blocks: SourceBlocksStore::V2External,
            original_blocks: if has_original {
                SourceBlocksStore::V2External
            } else {
                SourceBlocksStore::Eager(Vec::new())
            },
            columns,
            page_tables: PageTablesStore::V2External { inline_ts },
        })
    }
}

// ─── v1 Page Table codec ────────────────────────────────────────────────────

pub fn encode_page_table(pages: &[PageMeta], out: &mut Vec<u8>) {
    out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
    for p in pages {
        out.extend_from_slice(&p.byte_offset.to_le_bytes());
        out.extend_from_slice(&p.comp_len.to_le_bytes());
        out.extend_from_slice(&p.raw_len.to_le_bytes());
        out.push(p.codec);
        out.extend_from_slice(&p.non_null_count.to_le_bytes());
        write_opt_scalar(p.min.as_ref(), out);
        write_opt_scalar(p.max.as_ref(), out);
    }
}

fn decode_v1_page_table_slice(blob: &[u8], col: &ColDirEntry) -> Result<Vec<PageMeta>> {
    let start = col.page_table_offset as usize;
    let end = start
        .checked_add(col.page_table_len as usize)
        .ok_or_else(|| VixError::Malformed("v4 page table range overflow".into()))?;
    let slice = blob
        .get(start..end)
        .ok_or_else(|| VixError::Malformed("v4 page table out of bounds".into()))?;
    let mut cursor = Cursor::new(slice);
    let count = cursor.read_u32()? as usize;
    let mut pages = Vec::with_capacity(count);
    for _ in 0..count {
        let byte_offset = cursor.read_u64()?;
        let comp_len = cursor.read_u32()?;
        let raw_len = cursor.read_u32()?;
        let codec = cursor.read_u8()?;
        let non_null_count = cursor.read_u16()?;
        let min = read_opt_scalar(&mut cursor)?;
        let max = read_opt_scalar(&mut cursor)?;
        pages.push(PageMeta {
            byte_offset,
            comp_len,
            raw_len,
            codec,
            non_null_count,
            min,
            max,
        });
    }
    Ok(pages)
}

// ─── v2 Sparse Per-Column Page Table codec ──────────────────────────────────

/// Encode a single column's `PageMeta` list using v2 sparse non-null bitmap + delta offsets,
/// optionally zstd-1 compressed. Returns `(bytes, raw_len, flags)`.
pub fn encode_sparse_page_table_v2(pages: &[PageMeta], zstd_level: i32) -> (Vec<u8>, u32, u8) {
    let mut raw = Vec::with_capacity(8 + pages.len().div_ceil(8) + 64);
    encode_sparse_page_table_raw(pages, &mut raw);
    let raw_len = raw.len() as u32;
    if raw.len() > 256
        && let Ok(comp) = zstd::bulk::compress(&raw, zstd_level)
        && comp.len() * 100 < raw.len() * 85
    {
        return (comp, raw_len, PT_FLAG_SPARSE | PT_FLAG_ZSTD);
    }
    (raw, raw_len, PT_FLAG_SPARSE)
}

pub fn decode_sparse_page_table_v2(
    bytes: &[u8],
    raw_len: u32,
    flags: u8,
) -> Result<Vec<PageMeta>> {
    if flags & PT_FLAG_ZSTD != 0 {
        let decompressed = zstd::bulk::decompress(bytes, raw_len as usize)
            .map_err(|e| VixError::Malformed(format!("v4 v2 page table zstd: {e}")))?;
        decode_sparse_page_table_raw(&decompressed)
    } else {
        decode_sparse_page_table_raw(bytes)
    }
}

fn encode_sparse_page_table_raw(pages: &[PageMeta], out: &mut Vec<u8>) {
    write_var_u32(pages.len() as u32, out);
    let bitmap_len = pages.len().div_ceil(8);
    let bm_start = out.len();
    out.resize(bm_start + bitmap_len, 0u8);
    let mut non_empty = Vec::new();
    for (i, p) in pages.iter().enumerate() {
        let is_empty = p.codec == 0 && p.comp_len == 0 && p.non_null_count == 0;
        if !is_empty {
            out[bm_start + (i >> 3)] |= 1u8 << (i & 7);
            non_empty.push(p);
        }
    }
    let mut prev_end: Option<u64> = None;
    for p in non_empty {
        match prev_end {
            None => out.extend_from_slice(&p.byte_offset.to_le_bytes()),
            Some(pe) => {
                let delta = p.byte_offset.wrapping_sub(pe) as i64;
                write_var_i64(delta, out);
            }
        }
        write_var_u32(p.comp_len, out);
        write_var_u32(p.raw_len, out);
        out.push(p.codec);
        write_var_u32(u32::from(p.non_null_count), out);
        write_opt_scalar(p.min.as_ref(), out);
        write_opt_scalar(p.max.as_ref(), out);
        prev_end = Some(p.byte_offset.wrapping_add(u64::from(p.comp_len)));
    }
}

fn decode_sparse_page_table_raw(bytes: &[u8]) -> Result<Vec<PageMeta>> {
    let mut c = Cursor::new(bytes);
    let total_pages = read_var_u32(&mut c)? as usize;
    let bitmap_len = total_pages.div_ceil(8);
    let bitmap = c.read_exact(bitmap_len)?;
    let mut pages = Vec::with_capacity(total_pages);
    let mut prev_end: Option<u64> = None;
    for i in 0..total_pages {
        if (bitmap[i >> 3] & (1u8 << (i & 7))) == 0 {
            pages.push(PageMeta {
                byte_offset: 0,
                comp_len: 0,
                raw_len: 0,
                codec: 0,
                non_null_count: 0,
                min: None,
                max: None,
            });
            continue;
        }
        let byte_offset = match prev_end {
            None => c.read_u64()?,
            Some(pe) => pe.wrapping_add(read_var_i64(&mut c)? as u64),
        };
        let comp_len = read_var_u32(&mut c)?;
        let raw_len = read_var_u32(&mut c)?;
        let codec = c.read_u8()?;
        let nn_u32 = read_var_u32(&mut c)?;
        let non_null_count = u16::try_from(nn_u32)
            .map_err(|_| VixError::Malformed(format!("v4 v2 non_null_count {nn_u32} > u16::MAX")))?;
        let min = read_opt_scalar(&mut c)?;
        let max = read_opt_scalar(&mut c)?;
        prev_end = Some(byte_offset.wrapping_add(u64::from(comp_len)));
        pages.push(PageMeta {
            byte_offset,
            comp_len,
            raw_len,
            codec,
            non_null_count,
            min,
            max,
        });
    }
    Ok(pages)
}

// ─── v2 Per-Stripe Source Micro-Block Directory codec ───────────────────────

/// Encode one stripe's `SourceBlockMeta` entries relative to `stripe_source_byte_start`.
/// Because offsets are relative to the stripe's start in `source_v4`, the encoded chunk is
/// 100% invariant under zero-decode passthrough merges!
///
/// Returns `(chunk_bytes, raw_len)` where `chunk_bytes[0]` is `0 = raw` or `1 = zstd-1`.
pub fn encode_stripe_source_dir_v2(
    blocks: &[SourceBlockMeta],
    stripe_source_byte_start: u64,
    zstd_level: i32,
) -> (Vec<u8>, u32) {
    let mut raw = Vec::with_capacity(16 + blocks.len() * 6);
    write_var_u32(blocks.len() as u32, &mut raw);
    if blocks.is_empty() {
        let mut out = Vec::with_capacity(1 + raw.len());
        out.push(0u8);
        out.extend_from_slice(&raw);
        return (out, raw.len() as u32);
    }

    // Modal `row_count` is almost always `blocks[0].row_count` (64 or adaptive 256).
    let default_rc = blocks[0].row_count;
    raw.extend_from_slice(&default_rc.to_le_bytes());
    let first_rel_off = blocks[0].byte_offset.wrapping_sub(stripe_source_byte_start);
    write_var_i64(first_rel_off as i64, &mut raw);

    // Check whether blocks are strictly contiguous (almost always true: 1 flag bit saves all offsets!).
    let mut contiguous = true;
    let mut expected_off = blocks[0].byte_offset;
    for b in blocks {
        if b.byte_offset != expected_off {
            contiguous = false;
            break;
        }
        expected_off = expected_off.wrapping_add(u64::from(b.comp_len));
    }
    raw.push(u8::from(contiguous));

    // Columnar layout for high zstd-1 ratio:
    for b in blocks {
        write_var_u32(b.comp_len, &mut raw);
    }
    for b in blocks {
        write_var_u32(b.raw_len, &mut raw);
    }
    for b in blocks {
        raw.push(b.codec);
    }
    if !contiguous {
        let mut prev_end = blocks[0].byte_offset;
        for b in blocks {
            let delta = b.byte_offset.wrapping_sub(prev_end) as i64;
            write_var_i64(delta, &mut raw);
            prev_end = b.byte_offset.wrapping_add(u64::from(b.comp_len));
        }
    }

    // Row count exceptions (normally 0 or 1 for the stripe's tail micro-block).
    let mut exceptions: Vec<(u32, u16)> = Vec::new();
    for (i, b) in blocks.iter().enumerate() {
        if b.row_count != default_rc {
            exceptions.push((i as u32, b.row_count));
        }
    }
    write_var_u32(exceptions.len() as u32, &mut raw);
    for (idx, rc) in exceptions {
        write_var_u32(idx, &mut raw);
        raw.extend_from_slice(&rc.to_le_bytes());
    }

    let raw_len = raw.len() as u32;
    if raw.len() > 128
        && let Ok(comp) = zstd::bulk::compress(&raw, zstd_level)
        && comp.len() * 100 < raw.len() * 90
    {
        let mut out = Vec::with_capacity(1 + comp.len());
        out.push(1u8);
        out.extend_from_slice(&comp);
        return (out, raw_len);
    }
    let mut out = Vec::with_capacity(1 + raw.len());
    out.push(0u8);
    out.extend_from_slice(&raw);
    (out, raw_len)
}

/// Decode one stripe's `source_dir_v4` chunk into `SourceBlockMeta` entries with absolute
/// offsets in `source_v4` (anchored at `stripe_source_byte_start`) and `stripe_id`.
pub fn decode_stripe_source_dir_v2(
    chunk: &[u8],
    raw_len: u32,
    stripe_id: u16,
    stripe_source_byte_start: u64,
) -> Result<Vec<SourceBlockMeta>> {
    let flag = *chunk
        .first()
        .ok_or_else(|| VixError::Malformed("v4 v2 source_dir chunk empty".into()))?;
    let owned;
    let body: &[u8] = match flag {
        0 => &chunk[1..],
        1 => {
            owned = zstd::bulk::decompress(&chunk[1..], raw_len as usize)
                .map_err(|e| VixError::Malformed(format!("v4 v2 source_dir zstd: {e}")))?;
            &owned
        }
        other => {
            return Err(VixError::Malformed(format!(
                "v4 v2 source_dir unknown codec flag {other}"
            )));
        }
    };

    let mut c = Cursor::new(body);
    let n = read_var_u32(&mut c)? as usize;
    if n == 0 {
        return Ok(Vec::new());
    }
    let default_rc = c.read_u16()?;
    let first_rel_off = read_var_i64(&mut c)? as u64;
    let contiguous = c.read_u8()? != 0;

    let mut comp_lens = Vec::with_capacity(n);
    for _ in 0..n {
        comp_lens.push(read_var_u32(&mut c)?);
    }
    let mut raw_lens = Vec::with_capacity(n);
    for _ in 0..n {
        raw_lens.push(read_var_u32(&mut c)?);
    }
    let codecs = c.read_exact(n)?;

    let mut offsets = Vec::with_capacity(n);
    let mut cur_off = stripe_source_byte_start.wrapping_add(first_rel_off);
    if contiguous {
        for &cl in &comp_lens {
            offsets.push(cur_off);
            cur_off = cur_off.wrapping_add(u64::from(cl));
        }
    } else {
        for &cl in &comp_lens {
            let delta = read_var_i64(&mut c)? as u64;
            cur_off = cur_off.wrapping_add(delta);
            offsets.push(cur_off);
            cur_off = cur_off.wrapping_add(u64::from(cl));
        }
    }

    let mut row_counts = vec![default_rc; n];
    let exc_count = read_var_u32(&mut c)? as usize;
    for _ in 0..exc_count {
        let idx = read_var_u32(&mut c)? as usize;
        let rc = c.read_u16()?;
        if idx >= n {
            return Err(VixError::Malformed(
                "v4 v2 source_dir exception index OOB".into(),
            ));
        }
        row_counts[idx] = rc;
    }

    let mut blocks = Vec::with_capacity(n);
    for i in 0..n {
        blocks.push(SourceBlockMeta {
            byte_offset: offsets[i],
            comp_len: comp_lens[i],
            raw_len: raw_lens[i],
            stripe_id,
            row_count: row_counts[i],
            codec: codecs[i],
        });
    }
    Ok(blocks)
}

// ─── v1 Source Blocks encoder ───────────────────────────────────────────────

fn encode_source_blocks_v1(blocks: &[SourceBlockMeta], out: &mut Vec<u8>) {
    out.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    for b in blocks {
        out.extend_from_slice(&b.byte_offset.to_le_bytes());
        out.extend_from_slice(&b.comp_len.to_le_bytes());
        out.extend_from_slice(&b.raw_len.to_le_bytes());
        out.extend_from_slice(&b.stripe_id.to_le_bytes());
        out.extend_from_slice(&b.row_count.to_le_bytes());
        out.push(b.codec);
    }
}

// ─── Varint / Scalar helpers ────────────────────────────────────────────────

#[inline]
fn write_var_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_var_u64(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_var_i64(v: i64, out: &mut Vec<u8>) {
    let zz = ((v << 1) ^ (v >> 63)) as u64;
    write_var_u64(zz, out);
}

#[inline]
fn read_var_u32(c: &mut Cursor<'_>) -> Result<u32> {
    let mut out = 0u32;
    let mut shift = 0u32;
    for _ in 0..5 {
        let b = c.read_u8()?;
        out |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(out);
        }
        shift += 7;
    }
    Err(VixError::Malformed("v4 varint u32 overflow".into()))
}

#[inline]
fn read_var_u64(c: &mut Cursor<'_>) -> Result<u64> {
    let mut out = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = c.read_u8()?;
        out |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(out);
        }
        shift += 7;
    }
    Err(VixError::Malformed("v4 varint u64 overflow".into()))
}

#[inline]
fn read_var_i64(c: &mut Cursor<'_>) -> Result<i64> {
    let zz = read_var_u64(c)?;
    Ok(((zz >> 1) as i64) ^ -((zz & 1) as i64))
}

fn write_str(s: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_str(c: &mut Cursor<'_>) -> Result<String> {
    let len = c.read_u32()? as usize;
    let raw = c.read_exact(len)?;
    String::from_utf8(raw.to_vec())
        .map_err(|e| VixError::Malformed(format!("invalid UTF-8 in v4 meta: {e}")))
}

fn read_interned_str_locked(
    c: &mut Cursor<'_>,
    guard: &HashSet<Arc<str>, GlobalState>,
) -> Result<(Arc<str>, bool)> {
    let len = c.read_u32()? as usize;
    let raw = c.read_exact(len)?;
    let s = std::str::from_utf8(raw)
        .map_err(|e| VixError::Malformed(format!("invalid UTF-8 in v4 meta: {e}")))?;
    if let Some(existing) = guard.get(s) {
        Ok((Arc::clone(existing), false))
    } else {
        Ok((Arc::from(s), true))
    }
}

fn write_opt_scalar(s: Option<&StatScalar>, out: &mut Vec<u8>) {
    match s {
        None => out.push(0),
        Some(StatScalar::I64(v)) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(StatScalar::U64(v)) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(StatScalar::F64(v)) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(StatScalar::Bool(v)) => {
            out.push(4);
            out.push(u8::from(*v));
        }
        Some(StatScalar::Str(v)) => {
            out.push(5);
            write_str(v, out);
        }
    }
}

fn read_opt_scalar(c: &mut Cursor<'_>) -> Result<Option<StatScalar>> {
    match c.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(StatScalar::I64(c.read_i64()?))),
        2 => Ok(Some(StatScalar::U64(c.read_u64()?))),
        3 => Ok(Some(StatScalar::F64(f64::from_le_bytes(
            c.read_exact(8)?.try_into().unwrap(),
        )))),
        4 => Ok(Some(StatScalar::Bool(c.read_u8()? != 0))),
        5 => Ok(Some(StatScalar::Str(read_str(c)?))),
        tag => Err(VixError::Malformed(format!(
            "unknown v4 scalar stat tag {tag}"
        ))),
    }
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| VixError::Malformed("v4 meta cursor overflow".into()))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| VixError::Malformed("v4 meta truncated".into()))?;
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.read_exact(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_exact(4)?.try_into().unwrap()))
    }

    fn read_i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.read_exact(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()))
    }

    fn read_i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()))
    }
}
