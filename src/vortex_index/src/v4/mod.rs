// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! `.vix` Format Version 4 — bandwidth-first columnar data & micro-block row store.
//!
//! Designed specifically for wide, highly dynamic log schemas and unpredictable
//! ad-hoc queries without changing the `.vxi` inverted index sidecar or `.bf`
//! group bloom format (`doc_id: 0..row_count` remains the sole contract).
//!
//! Puffin DATA object (`version = "4"`) contains three blobs:
//! - `cols_v4`: column-major striped pages on a uniform 8,192-row grid using
//!   SIMD/hardware-speed codecs (`BitPacker4x` Delta/FoR, `Plain`, `DictUtf8`,
//!   `Sparse`, `Zstd1Utf8` — no Pco, no multi-MB Zstd-3 chunks).
//! - `source_v4`: 64-row micro-block row store for `_source` (and optional
//!   `_original`), compressed with `zstd-1` + a per-stripe 64 KiB trained
//!   dictionary (~12x ratio, ~14 KiB/micro-block, ~85x faster point reads,
//!   100% zero-decode concatenation passthrough on compaction merges).
//! - `meta_v4`: compact binary metadata placed immediately before the Puffin
//!   footer for 1-RTT fat-tail open (`StripeTable`, 8,192-row `ZoneTable`,
//!   sorted `ColDirectory`, per-column `PageTable`s, `SourceDir`).

pub mod agg;
pub mod codec;
pub mod docs_expr;
pub mod meta;
pub mod reader;
pub mod writer;

#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicU64, Ordering};

/// Default coalescing gap for `v4` column range reads when unconfigured (64 KiB).
pub const DEFAULT_V4_COALESCE_GAP_BYTES: u64 = 64 * 1024;

static V4_COALESCE_GAP_BYTES: AtomicU64 = AtomicU64::new(DEFAULT_V4_COALESCE_GAP_BYTES);

/// Process-wide coalescing gap for `v4` analytical column range fetches
/// (`ZO_V4_COALESCE_GAP_BYTES`). `0` restores [`DEFAULT_V4_COALESCE_GAP_BYTES`] (64 KiB).
pub fn set_v4_coalesce_gap_bytes(bytes: u64) {
    V4_COALESCE_GAP_BYTES.store(
        if bytes == 0 {
            DEFAULT_V4_COALESCE_GAP_BYTES
        } else {
            bytes
        },
        Ordering::Relaxed,
    );
}

/// Active process-wide coalescing gap for `v4` analytical column range fetches.
pub fn v4_coalesce_gap_bytes() -> u64 {
    V4_COALESCE_GAP_BYTES.load(Ordering::Relaxed)
}

#[cfg(test)]
pub use agg::NoopF64Sink;
pub use agg::{
    V4AggColState, V4AggExprSpec, V4AggOutcome, V4AggQuery, V4AggTable, V4F64Sink,
    V4GroupKeyKind, V4GroupKeySpec, V4KeyVal, V4ScalarKind,
};
pub use codec::{DictPageView, PageCodec, StringPageMatch};
pub use docs_expr::VixV4DocsExpr;
pub use meta::{
    ColDirEntry, META_VERSION_V1, META_VERSION_V2, MetaV4, PageMeta, SourceBlockMeta, StatScalar,
    StripeMeta, ZonePage,
};
pub use reader::{
    VixDocsV4, VixDocsV4Shared, VixV4PageFilter, VixV4PageFilterDecision, VixV4ScanOptions,
    VixV4StrMatch, VixV4StrPredicate,
};
#[cfg(test)]
pub use writer::merge_v4_passthrough;
pub use writer::{
    VixV4WriteOptions, VixV4Writer, merge_v4_passthrough_with_meta_version,
};

/// Format version string stamped into the Puffin `version` property of v4 data objects.
pub const VIX_DATA_FORMAT_V4: &str = "4";

/// Puffin blob tags & types for v4 data objects.
pub const BLOB_TAG_COLS_V4: &str = "cols_v4";
pub const BLOB_TYPE_COLS_V4: &str = "o2-vix-cols-v4";
pub const BLOB_TAG_SOURCE_V4: &str = "source_v4";
pub const BLOB_TYPE_SOURCE_V4: &str = "o2-vix-source-v4";
pub const BLOB_TAG_ORIGINAL_V4: &str = "original_v4";
pub const BLOB_TYPE_ORIGINAL_V4: &str = "o2-vix-original-v4";
pub const BLOB_TAG_PAGE_TABLES_V4: &str = "page_tables_v4";
pub const BLOB_TYPE_PAGE_TABLES_V4: &str = "o2-vix-page-tables-v4";
pub const BLOB_TAG_SOURCE_DIR_V4: &str = "source_dir_v4";
pub const BLOB_TYPE_SOURCE_DIR_V4: &str = "o2-vix-source-dir-v4";
pub const BLOB_TAG_ORIGINAL_DIR_V4: &str = "original_dir_v4";
pub const BLOB_TYPE_ORIGINAL_DIR_V4: &str = "o2-vix-original-dir-v4";
pub const BLOB_TAG_META_V4: &str = "meta_v4";
pub const BLOB_TYPE_META_V4: &str = "o2-vix-meta-v4";

/// Uniform row grid for all analytical columns in `cols_v4`.
pub const DEFAULT_PAGE_ROWS: usize = 8_192;
/// Micro-block size for `source_v4` (`_source` / `_original`).
/// Empirically verified on prod APISIX logs: 64 rows with zstd-1 + 64 KiB dict
/// yields ~12.1x compression, ~14.2 KiB/block, 85x faster random point reads,
/// and >1.08 GB/s compressed (13.1 GB/s raw) parallel scan on 8 cores.
pub const DEFAULT_SOURCE_BLOCK_ROWS: usize = 64;
/// Upper bound for adaptive micro-block row count on very narrow rows (e.g. VPC flow logs).
pub const MAX_ADAPTIVE_SOURCE_BLOCK_ROWS: usize = 256;
/// Target uncompressed micro-block payload size (~48 KiB) for adaptive `source_block_rows`.
pub const TARGET_SOURCE_BLOCK_RAW_BYTES: usize = 48 * 1024;

/// Pages per column-major stripe (64 * 8,192 = 524,288 rows).
pub const DEFAULT_STRIPE_PAGES: usize = 64;
/// Default cap on encoded column-page bytes retained per stripe (256 MiB) to bound
/// writer peak memory on dense/incompressible wide schemas (`0` = disabled).
pub const DEFAULT_STRIPE_MAX_ENCODED_BYTES: usize = 256 * 1024 * 1024;
/// Default zstd compression level for v4 (zstd-1: fast multi-core decode that
/// saturates EBS/S3 while preserving ~12x ratio).
pub const DEFAULT_ZSTD_LEVEL: i32 = 1;
/// Per-stripe trained zstd dictionary size for `source_v4` micro-blocks.
pub const DEFAULT_SOURCE_DICT_BYTES: usize = 64 * 1024;
/// Default fat-tail read size for 1-RTT v4 opens (768 KiB; matches prod
/// `ZO_VIX_EAGER_TAIL_BYTES` so `meta_v4` + `source_dir_v4` + Puffin footer all land in 1 RTT).
pub const DEFAULT_V4_TAIL_BYTES: u64 = 768 * 1024;
/// Default max coalescing gap for sparse 64-row `source_v4` micro-block point lookups
/// (64 KiB prevents scattered point reads from collapsing into full-blob reads).
pub const DEFAULT_SOURCE_SPARSE_GAP_BYTES: u64 = 64 * 1024;
/// Maximum distinct values in an 8,192-row string page to qualify for `DictUtf8`.
pub const DICT_PAGE_MAX_DISTINCT: usize = 4_096;
/// Density threshold below which a column page uses `Sparse` encoding (5%).
pub const SPARSE_DENSITY_NUM: usize = 1;
pub const SPARSE_DENSITY_DEN: usize = 20;

/// Reserved columns that live outside `cols_v4` (or must never be treated as
/// proven-absent when `columns_complete == true`).
#[inline]
pub(super) fn is_reserved_non_col(name: &str) -> bool {
    matches!(
        name,
        crate::TIMESTAMP_COL_NAME
            | crate::SOURCE_COL_NAME
            | crate::ORIGINAL_DATA_COL_NAME
            | crate::ID_COL_NAME
    )
}
