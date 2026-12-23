// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

pub mod agg;
pub mod codec;
pub mod docs_expr;
pub mod meta;
pub mod reader;
pub mod writer;

#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicU64, Ordering};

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

pub const DEFAULT_PAGE_ROWS: usize = 8_192;
pub const DEFAULT_SOURCE_BLOCK_ROWS: usize = 64;
pub const MAX_ADAPTIVE_SOURCE_BLOCK_ROWS: usize = 256;
pub const TARGET_SOURCE_BLOCK_RAW_BYTES: usize = 48 * 1024;

pub const DEFAULT_STRIPE_PAGES: usize = 64;
pub const DEFAULT_STRIPE_MAX_ENCODED_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_ZSTD_LEVEL: i32 = 1;
pub const DEFAULT_SOURCE_DICT_BYTES: usize = 64 * 1024;
pub const DEFAULT_V4_TAIL_BYTES: u64 = 768 * 1024;
pub const DEFAULT_SOURCE_SPARSE_GAP_BYTES: u64 = 64 * 1024;
pub const DICT_PAGE_MAX_DISTINCT: usize = 4_096;
pub const SPARSE_DENSITY_NUM: usize = 1;
pub const SPARSE_DENSITY_DEN: usize = 20;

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
