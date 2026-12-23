// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! `.vxi` Index Sidecar Format Version 2 (`layout_gen = 3`):
//!
//! Replaces the Vortex-backed `terms` blob, uncompressed `dict_blocks`, and skipless
//! `plist` blobs of `layout_gen = 2` while preserving the Puffin outer envelope,
//! `O2VB` SBBF bloom compatibility (`.bf` group assembly), `data_footer_v1` sidecar-first
//! 1-RTT cold-miss opens, `SidecarMeta` FlatBuffers compatibility, and the sole
//! `doc_id: 0..row_count` contract with `.vix` v3/v4:
//!
//! - `o2-vix-plist-v2`: adaptive external postings with 4,096-doc skip tables (`BitPack4xSkip`),
//!   high-frequency complement encoding (`ComplementBitPack4xSkip`), O(1)-probe 64k-row chunked
//!   bitsets (`ChunkedBitset`), and 1-byte `DenseAll`.
//! - `o2-vix-dictblocks-v2`: 64 KiB prefix-compressed blocks with 16-entry in-block restart tables
//!   (binary search inside each block) and independent per-block `zstd-1` compression (1 RTT point
//!   lookup, ~55-70% smaller, parallel dict walk).
//! - `o2-vix-terms-v2` + `o2-vix-terms-dir-v2`: zero-Vortex flat binary tables split into
//!   independent 4,096-ordinal `BitPacker4x` `doc_count` blocks (O(1) cost-probing / 0-plist
//!   bail-out) and 8-byte tagged posting slots (in-slot 1-doc and 2-doc packing, 3..=16 inline
//!   pool, >16 `plist_v2` ptr).
//! - `o2-vix-dict-v3`: `zstd-1` compressed predecessor block index with exact `(offset, comp_len,
//!   raw_len, first_ordinal)` and per-field block spans.

pub mod dict_v2;
pub mod postings_v2;
pub mod reader;
pub mod terms_v2;
pub mod writer;

#[cfg(test)]
mod tests;

pub use dict_v2::{DictV2BlockMeta, DictV2Index};
#[cfg(test)]
pub use postings_v2::intersect_two_postings_v2;
pub use postings_v2::{
    BITSET_CHUNK_ROWS, BitsetChunkTag, POSTING_CODEC_BITPACK_SKIP, POSTING_CODEC_CHUNKED_BITSET,
    POSTING_CODEC_COMPLEMENT_BITPACK_SKIP, POSTING_CODEC_DENSE_ALL, PostingV2Cursor,
    PostingV2Header, SkipEntry, decode_posting_v2_all, encode_posting_v2,
    for_each_in_range_posting_v2, intersect_many_postings_v2, intersect_many_postings_v2_ranges,
    intersect_posting_v2_with_sorted, parse_posting_v2_header, posting_v2_header_len,
    rank_at_posting_v2, subtract_posting_v2_from_bitset, subtract_posting_v2_from_sorted,
    take_posting_v2_limit,
};
#[cfg(test)]
pub use reader::ContainsEvalOutcome;
pub use reader::{V2PlistHandle, VxiV2MergeTable, VxiV2Reader};
pub use terms_v2::{PostingSlot, TermsV2Dir};
pub use writer::{
    VxiV2BlobSet, VxiV2SinkParts, VxiV2TermSink, VxiV2WriteOptions, stitch_vxi_v2_sink_parts,
};
#[cfg(test)]
pub use writer::{VxiV2Finished, VxiV2Writer};

/// Sidecar `layout_gen` stamped in Puffin properties for `.vxi` v2.
pub const LAYOUT_GEN_VXI_V2: &str = "3";

/// `dict_layout` property value stamped on `.vxi` v2 sidecars so pre-v2 readers
/// fail fast with an explicit unsupported-layout error instead of misreading blobs.
pub const DICT_LAYOUT_BLOCKS_V2: &str = "blocks_v2";

pub const BLOB_TAG_PLIST_V2: &str = "plist_v2";
pub const BLOB_TYPE_PLIST_V2: &str = "o2-vix-plist-v2";
pub const BLOB_TAG_DICT_BLOCKS_V2: &str = "dict_blocks_v2";
pub const BLOB_TYPE_DICT_BLOCKS_V2: &str = "o2-vix-dictblocks-v2";
pub const BLOB_TAG_TERMS_V2: &str = "terms_v2";
pub const BLOB_TYPE_TERMS_V2: &str = "o2-vix-terms-v2";
pub const BLOB_TAG_TERMS_DIR_V2: &str = "terms_dir_v2";
pub const BLOB_TYPE_TERMS_DIR_V2: &str = "o2-vix-terms-dir-v2";
pub const BLOB_TAG_DICT_V3: &str = "dict_v3";
pub const BLOB_TYPE_DICT_V3: &str = "o2-vix-dict-v3";

/// Target uncompressed key bytes per `dict_blocks_v2` block (~15-25 KiB after zstd-1).
pub const DICT_V2_BLOCK_TARGET_BYTES: usize = 64 * 1024;
/// In-block restart interval for binary searching keys inside one decoded 64 KiB block.
pub const DICT_V2_BLOCK_RESTART_INTERVAL: usize = 16;
/// Predecessor index restart interval in `dict_v3`.
pub const DICT_V3_INDEX_RESTART_INTERVAL: usize = 16;
/// Ordinals per `doc_count` / `posting_slot` block in `terms_v2`.
pub const TERMS_V2_BLOCK_ORDINALS: usize = 4_096;
/// Maximum doc count stored inline inside `terms_v2` (1-2 docs live in the 8B slot itself;
/// 3..=16 docs live in the block's inline pool; >16 live in `plist_v2`).
pub const TERMS_V2_INLINE_MAX_DOCS: usize = 16;
/// Number of 128-doc `BitPacker4x` blocks per skip entry (32 * 128 = 4,096 docs/skip).
pub const PLIST_V2_SKIP_BLOCKS: usize = 32;
pub const PLIST_V2_SKIP_DOCS: usize = PLIST_V2_SKIP_BLOCKS * 128;
/// Default zstd compression level for `.vxi` v2 blocks.
pub const VXI_V2_ZSTD_LEVEL: i32 = 1;
/// Default eager fat-tail read for 1-RTT `.vxi` v2 open (128 KiB, matching v1 tail probe).
pub const VXI_V2_EAGER_TAIL_BYTES: u64 = 128 * 1024;
