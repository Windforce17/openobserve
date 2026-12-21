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

//! Container plumbing: the puffin envelopes and the embedded Vortex files.
//!
//! Since format version "3" one logical core file is TWO puffin objects:
//!
//! - the DATA object (`.vix`): the `docs` blob (an embedded Vortex file) plus the data-descriptive
//!   footer properties (`version`, `row_count`, `row_group_size`, `zone_map`, `row_order`,
//!   `oversize_skips`, `columns`);
//! - the INDEX sidecar (`.vxi`): the `dict`/`dict_blocks`/`terms` blobs, the optional `plist`
//!   region and the per-file `bloom` blob, plus the index-descriptive properties (`term_count`,
//!   `tokenizer`, `dict_layout`, `key_layout`, `plist_min_docs`, `fields`, `partial_fields`).
//!   Index-off files (#40/#42) simply have NO sidecar.
//!
//! Both objects are ordinary puffin containers; each parses into a
//! [`VixContainer`] holding whatever recognized blobs it carries. This module
//! owns:
//!
//! - the property/blob-tag constants and the `fields` property entry model,
//! - writing/reading the puffin envelope over in-memory bytes ([`parse_container`]) or a ranged
//!   source ([`parse_container_ranged`]: one 64 KiB tail fetch — plus the missing prefix when the
//!   footer payload exceeds the tail window — parses the puffin footer; blobs become byte windows
//!   fetched on demand, reusing any suffix already covered by the tail),
//! - synchronous helpers to write and scan the embedded Vortex files (vortex's async internals are
//!   driven on a [`SingleThreadRuntime`], so the public crate API stays sync). A [`BlobHandle`]
//!   scan opens in-memory blobs via `open_buffer` and ranged blobs via `open_read` over
//!   [`BlobReadAt`](crate::source::BlobReadAt) (segment reads become chunk-granular range fetches,
//!   coalesced by vortex); the blob's Vortex footer is cached on the handle so only the first scan
//!   of a blob pays the footer fetch.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef as ArrowArrayRef, Int64Array, LargeBinaryArray, UInt32Array, UInt64Array,
    },
    compute::cast,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use puffin::{
    CompressionCodec, FOOTER_PAYLOAD_SIZE_SIZE, FOOTER_SIZE, MAGIC, MAGIC_SIZE, MIN_FILE_SIZE,
    PuffinMeta,
    reader::{footer_payload_decoded_size, parse_puffin_footer_from_bytes},
    writer::PuffinBytesWriter,
};
use vortex::{
    VortexSessionDefault,
    array::{ArrayRef, VortexSessionExecute},
    arrow::ArrowSessionExt,
    buffer::{Alignment, Buffer},
    compressor::BtrBlocksCompressorBuilder,
    expr::{root, select},
    file::{
        DeserializeStep, Footer, OpenOptionsSessionExt, VortexFile, VortexWriteOptions,
        WriteStrategyBuilder,
    },
    io::{
        VortexReadAt,
        runtime::{BlockingRuntime, single::SingleThreadRuntime, tokio::TokioRuntime},
        session::RuntimeSessionExt,
    },
    layout::{
        LayoutStrategy,
        arrays::shared::{Shared, SharedArraySlotsExt},
        layouts::{
            chunked::writer::ChunkedLayoutStrategy, collect::CollectStrategy, table::TableStrategy,
        },
    },
    scan::selection::Selection,
    session::VortexSession,
};

use crate::{
    error::{Result, VixError},
    flat::{BufferBoundedFlatStrategy, fits_flat_buffer_limit},
    sidecar_meta::SidecarMetaMode,
    source::{RangedBlob, VixRangeSource, block_fetch, compact_bytes},
};

// Setup admission allowances, not payload/cache budgets or measured allocator
// limits. Account native DashMap slabs separately from fixed builtin registry
// maps, registration-time COW scratch and allocator overhead.
const NATIVE_REGISTRY_FIXED_WORKSPACE: usize = 1024 * 1024;
const NATIVE_SESSION_WORKSPACE: usize = 64 * 1024;

fn native_registry_workspace() -> Result<usize> {
    // Pinned DashMap defaults to next_power_of_two(4 * available_parallelism).
    // Four registries use it; 256B per shard conservatively covers their padded
    // lock/map headers. Like native initialization, this assumes stable host CPU
    // availability (DashMap caches its initial shard count process-wide).
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .checked_mul(4)
        .and_then(usize::checked_next_power_of_two)
        .and_then(|shards| shards.checked_mul(4 * 256))
        .and_then(|slabs| slabs.checked_add(NATIVE_REGISTRY_FIXED_WORKSPACE))
        .ok_or_else(|| VixError::Malformed("native registry workspace overflow".to_string()))
}

thread_local! {
    static NATIVE_READ_REGISTRIES: RefCell<Option<Rc<NativeReadRegistries>>> = const { RefCell::new(None) };
    static NATIVE_FOOTERS: RefCell<NativeFooterMemo> = const { RefCell::new(NativeFooterMemo::new()) };
    #[cfg(test)]
    static NATIVE_OPEN_COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
pub(crate) fn native_open_counts() -> (usize, usize) {
    NATIVE_OPEN_COUNTS.with(std::cell::Cell::get)
}

pub(crate) struct NativeReadScope {
    registries: Option<Rc<NativeReadRegistries>>,
    footers: NativeFooterMemo,
}

impl Drop for NativeReadScope {
    fn drop(&mut self) {
        // Drop the inner owners outside the TLS borrow (also safe on unwind).
        let footers = NATIVE_FOOTERS.with(|slot| slot.replace(std::mem::take(&mut self.footers)));
        drop(footers);
        let inner = NATIVE_READ_REGISTRIES.with(|slot| slot.replace(self.registries.take()));
        drop(inner);
    }
}

pub(crate) fn enter_native_read_scope() -> NativeReadScope {
    NativeReadScope {
        registries: NATIVE_READ_REGISTRIES.with(|slot| slot.take()),
        footers: NATIVE_FOOTERS.with(|slot| slot.take()),
    }
}

/// Process-wide builtin plugins only: no file, runtime, allocator, cancellation
/// or reader memory can enter this template. All registration finishes before
/// LazyLock publishes it; our read paths only look up plugins/rewrite rules.
/// The registry clones share their backing Arc cells (including StatsSession),
/// so never register plugins through a session made from this private template.
struct NativeReadTemplate {
    arrays: vortex::array::session::ArraySession,
    kernels: vortex::array::optimizer::kernels::KernelSession,
    dtypes: vortex::dtype::session::DTypeSession,
    layouts: vortex::layout::session::LayoutSession,
    scalars: vortex::scalar_fn::session::ScalarFnSession,
    stats: vortex::expr::stats::session::StatsSession,
    aggregates: vortex::aggregate_fn::session::AggregateFnSession,
    arrow: vortex::arrow::ArrowSession,
}

static NATIVE_READ_TEMPLATE: std::sync::LazyLock<NativeReadTemplate> =
    std::sync::LazyLock::new(NativeReadTemplate::new);

#[cfg(test)]
static NATIVE_TEMPLATE_BUILDS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

impl NativeReadTemplate {
    fn new() -> Self {
        // Match the builtin registry defaults in VortexSessionDefault without
        // constructing its RuntimeSession, allocator or MultiFileSession cache.
        let registries = Self {
            arrays: Default::default(),
            kernels: Default::default(),
            dtypes: Default::default(),
            layouts: Default::default(),
            scalars: Default::default(),
            stats: Default::default(),
            aggregates: Default::default(),
            arrow: Default::default(),
        };
        vortex::file::register_default_encodings(&registries.session());
        #[cfg(test)]
        NATIVE_TEMPLATE_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        registries
    }

    fn session(&self) -> VortexSession {
        // VortexSession::clone shares a mutable type-map, NOT an independent
        // snapshot. Start empty so late defaults and runtime rebinding stay
        // scan-local. Only the eight immutable builtin registries are shared.
        VortexSession::empty()
            .with_some(self.dtypes.clone())
            .with_some(self.arrays.clone())
            .with_some(self.kernels.clone())
            .with_some(self.layouts.clone())
            .with_some(self.scalars.clone())
            .with_some(self.stats.clone())
            .with_some(self.aggregates.clone())
            .with_some(self.arrow.clone())
    }
}

/// The operation still owns exactly the same admission envelope. In particular
/// reserve BEFORE first initializing the template, and do not discount shared
/// registry memory on later operations. No query tracker is retained globally.
/// SingleThreadRuntime must not be pooled: aborted scans can leave launch tasks.
struct NativeReadRegistries {
    template: &'static NativeReadTemplate,
    memory: Arc<crate::reader::ReaderMemory>,
    workspace: usize,
    _pending: crate::reader::PendingMemory,
}

impl NativeReadRegistries {
    fn new(memory: Arc<crate::reader::ReaderMemory>) -> Result<Self> {
        let workspace = native_registry_workspace()?;
        let pending = memory.reserve(workspace)?;
        let template = &*NATIVE_READ_TEMPLATE;
        // Another thread may have initialized the template while we waited.
        crate::check_read_cancelled()?;
        #[cfg(test)]
        NATIVE_OPEN_COUNTS.with(|counts| {
            let (registries, footers) = counts.get();
            counts.set((registries + 1, footers));
        });
        Ok(Self {
            template,
            memory,
            workspace,
            _pending: pending,
        })
    }

    fn session(&self) -> VortexSession {
        self.template.session()
    }
}

/// Declared before the runtime/session so its admission survives both. No TLS
/// borrow spans admission callbacks, native execution or a caller's visitor.
struct NativeReadSetup {
    registries: Rc<NativeReadRegistries>,
    _pending: crate::reader::PendingMemory,
    memory_scope: Option<crate::source::ReaderMemoryScope>,
}

impl NativeReadSetup {
    fn new() -> Result<Self> {
        crate::check_read_cancelled()?;
        let mut registries = NATIVE_READ_REGISTRIES.with(|slot| slot.borrow().clone());
        let (memory, memory_scope) = match crate::source::current_reader_memory_if_present() {
            Some(memory) => (memory, None),
            None => {
                let memory = if let Some(registries) = &registries {
                    Arc::clone(&registries.memory)
                } else {
                    // Admit genuinely new fallback tracker ownership before
                    // allocating it; ordinary reader-scoped scans skip this.
                    crate::check_read_memory(
                        std::mem::size_of::<crate::reader::ReaderMemory>()
                            + 2 * std::mem::size_of::<usize>(),
                    )?;
                    Arc::new(crate::reader::ReaderMemory::new())
                };
                // Footer and payload ownership must use the same tracker as
                // setup, including calls made without an enclosing reader.
                let scope = crate::source::enter_reader_memory(Arc::clone(&memory));
                (memory, Some(scope))
            }
        };
        if registries.is_none() {
            let created = Rc::new(NativeReadRegistries::new(Arc::clone(&memory))?);
            registries = Some(if crate::source::current_read_operation().is_some() {
                NATIVE_READ_REGISTRIES
                    .with(|slot| Rc::clone(slot.borrow_mut().get_or_insert(created)))
            } else {
                created
            });
        }
        let registries = registries.expect("native registries initialized");
        // Recheck the original owner as well as the active reader. An operation
        // may switch readers; in that case conservatively include the shared
        // registry envelope in the active reader's admission too.
        let _recheck = registries.memory.reserve(0)?;
        let bytes = NATIVE_SESSION_WORKSPACE
            + if Arc::ptr_eq(&memory, &registries.memory) {
                0
            } else {
                registries.workspace
            };
        let pending = memory.reserve(bytes)?;
        Ok(Self {
            registries,
            _pending: pending,
            memory_scope,
        })
    }

    fn session(&self, handle: vortex::io::runtime::Handle) -> VortexSession {
        self.registries
            .session()
            .with::<vortex::array::memory::MemorySession>()
            .with_handle(handle)
    }
}

/// Bytes fetched from the DATA object's tail when opening ranged: the puffin
/// footer (`columns`, `zone_map`, `row_*` properties) plus the `stats` blob.
/// Measured 2026-10-01 on prod core files: the traces footer is 30 KB, the
/// logs footer 71 KB (`columns` alone 68 KB for a 2,586-field schema) - at
/// 64 KiB every logs open paid a second, sequential prefix read. 128 KiB
/// covers both in one request; requests, not bytes, bound a cold query.
///
/// Also the default eager tail for sidecars, overridable via
/// [`set_tail_fetch_size`] (`ZO_VIX_EAGER_TAIL_BYTES`; prod runs 768 KiB
/// so the sidecar footer JSON, the `dict` block index and the `terms`
/// blob's Vortex footer all ride in the one tail read). Sidecars lay their
/// small, hot blobs LAST - nearest the footer: `dict`, and directly before
/// it `terms` whose own Vortex footer then shares the tail.
pub const DEFAULT_TAIL_FETCH_BYTES: u64 = 128 * 1024;
static TAIL_FETCH_OVERRIDE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Set the eager tail fetch size for ranged opens (bytes; 0 keeps the
/// built-in default). Called once at process init from the engine config.
pub fn set_tail_fetch_size(bytes: u64) {
    TAIL_FETCH_OVERRIDE.store(bytes, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn tail_fetch_size() -> u64 {
    match TAIL_FETCH_OVERRIDE.load(std::sync::atomic::Ordering::Relaxed) {
        0 => DEFAULT_TAIL_FETCH_BYTES,
        v => v.max(MIN_FILE_SIZE),
    }
}

/// DESIGN-COLD-MISS §2 S3: whether a ranged open with a sidecar fetches the
/// SIDECAR tail only and synthesizes the data container from the sidecar's
/// `data_footer_v1` property (one GET on a cold miss instead of two), falling
/// back to the data-tail fetch — a second round trip — on sidecars written
/// before the property existed. Off by default; set once at process init
/// (`ZO_VIX_SIDECAR_FIRST_OPEN`).
static SIDECAR_FIRST_OPEN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Enable/disable the sidecar-first ranged open (see [`SIDECAR_FIRST_OPEN`]).
pub fn set_sidecar_first_open(enabled: bool) {
    SIDECAR_FIRST_OPEN.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// The process-wide sidecar-first setting (see [`SIDECAR_FIRST_OPEN`]).
pub fn sidecar_first_open() -> bool {
    SIDECAR_FIRST_OPEN.load(std::sync::atomic::Ordering::Relaxed)
}

/// Default [`walk_verify_min_bytes`]: a whole-field dictionary walk
/// (`str_match` / regex on a term-indexed field) whose field dictionary is
/// at least this large may be answered by VERIFYING the candidate rows'
/// column values instead (see `VixReader::eval_and`), when the cheaper
/// conjuncts leave few candidates. Below it the walk is a handful of
/// block fetches and the verification's docs-footer round trip would not
/// pay for itself. Measured 2026-10-07 on a prod `apisix` pair: the
/// `request.body` dictionary is 243.8 MB of a 460 MB sidecar, walked whole
/// per file by `str_match_ignore_case(request.body, ...)` although the
/// `request.uri` conjunct left ~0.6 candidate rows per file.
pub const DEFAULT_WALK_VERIFY_MIN_BYTES: u64 = 16 * 1024 * 1024;
static WALK_VERIFY_MIN_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(DEFAULT_WALK_VERIFY_MIN_BYTES);

/// Set the dictionary size from which a whole-field walk is a candidate
/// for column verification (bytes; 0 disables verification — every walk
/// reads its dictionary). Called once at process init from the engine
/// config (`ZO_VIX_WALK_VERIFY_MIN_BYTES`); readers opened afterwards
/// carry the value.
pub fn set_walk_verify_min_bytes(bytes: u64) {
    WALK_VERIFY_MIN_BYTES.store(bytes, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn walk_verify_min_bytes() -> u64 {
    WALK_VERIFY_MIN_BYTES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Blob tag (puffin blob property `blob_tag`) of the dictionary blob.
pub(crate) const BLOB_TAG_DICT: &str = "dict";
/// Blob tag of the terms (doc_count + postings) blob.
pub(crate) const BLOB_TAG_TERMS: &str = "terms";
/// Blob tag of the document-store blob.
pub(crate) const BLOB_TAG_DOCS: &str = "docs";
/// Blob tag of the per-file value-bloom blob (needle pruning; see
/// `bloom.rs`). Absent on files written before the capability existed —
/// readers and the group assembler fall back to the term dictionary.
pub(crate) const BLOB_TAG_BLOOM: &str = "bloom";
/// Blob tag of the out-of-row postings region (`plist`): long postings
/// lists spill here so a ranged reader can rank/probe a term by fetching a
/// few KB (skip table + edge blocks) instead of the whole multi-MB terms
/// cell. Absent unless the file was written with
/// [`crate::VixWriterOptions::postings_plist_min_docs`] > 0.
pub(crate) const BLOB_TAG_PLIST: &str = "plist";
/// Blob tag of the DATA object's per-column chunk-stats table (H2, DESIGN
/// §4): O2-owned pruning metadata that splices through the docs-chunk
/// passthrough (see [`crate::stats`]). Sits at the object tail next to the
/// footer, so the eager tail fetch usually covers it; absent on files
/// written before the capability (readers fail open) and on empty files.
pub(crate) const BLOB_TAG_STATS: &str = "stats";

/// Puffin blob type id of the dictionary blob. Type ids are free-form
/// strings in the puffin footer; a blob is recognized by (tag, type id) and
/// everything else is skipped.
pub(crate) const BLOB_TYPE_DICT: &str = "o2-vix-dict-v2";
/// Blob tag of the dictionary BLOCKS region: raw concatenated
/// prefix-compressed key blocks, addressed by the `dict` blob's index
/// (deliberately NOT a Vortex file — readers range-fetch single blocks).
pub(crate) const BLOB_TAG_DICT_BLOCKS: &str = "dict_blocks";
pub(crate) const BLOB_TYPE_DICT_BLOCKS: &str = "o2-vix-dictblocks-v1";
/// Blob type id of the terms blob.
pub(crate) const BLOB_TYPE_TERMS: &str = "o2-vix-terms-v1";
/// Blob type id of the docs blob.
pub(crate) const BLOB_TYPE_DOCS: &str = "o2-vix-docs-v1";
/// Blob type id of the per-file value-bloom blob.
pub(crate) const BLOB_TYPE_BLOOM: &str = "o2-vix-bloom-v1";
/// Blob type id of the out-of-row postings region.
pub(crate) const BLOB_TYPE_PLIST: &str = "o2-vix-plist-v1";
/// Blob type id of the per-column chunk-stats table.
pub(crate) const BLOB_TYPE_STATS: &str = "o2-vix-stats-v1";

pub(crate) const PROP_VERSION: &str = "version";
pub(crate) const PROP_ROW_COUNT: &str = "row_count";
pub(crate) const PROP_TERM_COUNT: &str = "term_count";
pub(crate) const PROP_ROW_GROUP_SIZE: &str = "row_group_size";
pub(crate) const PROP_FIELDS: &str = "fields";
pub(crate) const PROP_PARTIAL_FIELDS: &str = "partial_fields";
/// Per-field count of raw values skipped for exceeding the writer's
/// `max_raw_term_len` (JSON object `{"field": count}`; absent when nothing
/// was skipped, including every legacy file). The dictionary-serve
/// reconciliation treats it as an exact allowance — `indexed + skipped ==
/// key-term docs` serves with the skipped values omitted (the 2026-08-12
/// performance-first trade), any other shortfall still refuses — and
/// dictionary merges SUM inputs' maps so merged files keep serving.
pub(crate) const PROP_OVERSIZE_SKIPS: &str = "oversize_skips";
pub(crate) const PROP_TOKENIZER: &str = "tokenizer";
/// DATA-object docs-column field list (format "3"): a JSON array of the
/// docs blob's columns minus the reserved `_source`/`_original` columns —
/// the file's field-presence declaration, readable without the sidecar
/// (feeds pruning, and lets a sidecar-less open still answer column-store
/// routing). Since the H2 stats extension each entry is a
/// `[name, present_rows]` pair (per-column non-null row counts, summed
/// across merges); plain-name entries (M1 files) parse with an UNKNOWN
/// count. Index-off files (#40/#42) have no sidecar at all; their readers
/// synthesize column-store field entries from this list.
pub(crate) const PROP_COLUMNS: &str = "columns";
/// Doc-count threshold at/above which a term's postings live in the `plist`
/// blob (its terms cell holds a 12-byte `u64 offset ++ u32 len` pointer
/// instead of the encoded list). Present ⇒ the file is plist-capable and the
/// READER MUST resolve pointer cells; absent ⇒ every cell is inline
/// (pre-plist format). The threshold gates by `doc_count`, which the reader
/// always has alongside the cell, so no cell-sniffing is ever needed.
pub(crate) const PROP_PLIST_MIN_DOCS: &str = "plist_min_docs";
/// Declares the dictionary layout; current writers use [`DICT_LAYOUT_BLOCKS`].
///
/// Historical cell-layout writers declared `"cells"`: the three small
/// directory columns (`first_ordinal`, `term_min`, `term_max`) were collected
/// into one compressed chunk each, while the `fst` column kept one
/// independently compressed chunk per pushed batch (one row-group cell).
/// Legacy readers loaded the directory at open and point-read only touched
/// FST cells, batching those reads per evaluation.
///
/// An absent property predated lazy dictionary loading. The default
/// BtrBlocks pipeline used 8Ki-row blocks without a byte bound, so a handful
/// of multi-MB FST cells typically became one huge chunk. Legacy point reads
/// decoded that entire chunk once per batch rather than retaining every
/// decoded cell: doing so ballooned touched readers to their full dictionaries
/// and thrashed the reader cache (measured on the 200M benchmark).
/// Neither historical FST layout is supported by current readers.
pub(crate) const PROP_DICT_LAYOUT: &str = "dict_layout";
/// Optional field-to-restart-page directory for the unchanged block index.
/// Written only on the INDEX object; older readers ignore this property.
pub(crate) const PROP_DICT_FIELD_PAGES: &str = "dict_field_pages_v1";
/// THE dictionary layout: the `dict` blob is a [`crate::dict_blocks`] block
/// INDEX (restart-compressed first keys + per-block meta) and the
/// `dict_blocks` blob holds the prefix-compressed key blocks it addresses.
/// Files declaring any other layout (or none) are unreadable — the
/// monolithic-FST layouts were retired without read support (owner call,
/// 2026-08-03; ENGINE-BACKLOG #18).
pub(crate) const DICT_LAYOUT_BLOCKS: &str = "blocks";
/// Composite-KEY layout of the `dict` blob (orthogonal to
/// [`PROP_DICT_LAYOUT`], which describes chunking). Exactly
/// [`KEY_LAYOUT_FID_V2`] — field-major `{fid}{token}` keys
/// (`query::write_composite`) — is supported; every writer stamps it.
/// ABSENT marks a pre-v2 file (the retired `{token}\x00{fid}` layout, dead
/// since the .32 cutover wipe) and is a hard open error, as is any other
/// value — a silent field-major read of a foreign dictionary would return
/// wrong results, never do that.
pub(crate) const PROP_KEY_LAYOUT: &str = "key_layout";
pub(crate) const KEY_LAYOUT_FID_V2: &str = "fid_v2";
/// Per-chunk `_timestamp` zone table of the `docs` blob (§2/§6). A JSON array
/// of `[row_count, ts_min, ts_max]` triples, one per PHYSICAL chunk of the
/// `_timestamp` column in the order a scan iterates them; row offsets are the
/// running prefix sum (derived by the reader, not stored). Lets whole chunks
/// contribute to a time bucket / range without decoding their values
/// (zone-map histogram/count fast paths). Written for every non-empty file by
/// current writers; ABSENT on files written before this landed — such files
/// fall back to the decode path unchanged (presence probe, no version
/// dispatch).
pub(crate) const PROP_ZONE_MAP: &str = "zone_map";
/// Physical row order of the `docs` blob (#51c-c). Values:
/// [`ROW_ORDER_TS_DESC`] — rows stored globally `_timestamp` DESC (the
/// storage convention every writer upheld before this property existed;
/// stamped explicitly by every writer since) — and [`ROW_ORDER_CONCAT`] —
/// a concatenation-order compaction merge output: the inputs' row runs
/// stored back-to-back, each run internally DESC but the file NOT globally
/// sorted. ABSENT means [`ROW_ORDER_TS_DESC`] (all historical files are
/// sorted — they must read exactly as before). Any UNKNOWN value is treated
/// as NOT sorted: assuming order that is not there returns wrong
/// ORDER BY/top-N results, while the reverse only costs a real sort.
pub(crate) const PROP_ROW_ORDER: &str = "row_order";
pub(crate) const ROW_ORDER_TS_DESC: &str = "ts_desc";
pub(crate) const ROW_ORDER_CONCAT: &str = "concat";
/// §4 field-presence completeness marker: `"true"` asserts that EVERY field
/// present in ANY row's `_source` is also a docs column of this file (the
/// v2 all-present-columns invariant, DESIGN §2). Only then is "column
/// absent from the `columns` list" a proof that every row is NULL for the
/// field — the file-level presence skip's soundness condition. Producers
/// whose batches uphold the invariant stamp it; a merge output carries it
/// only when EVERY input did (values hiding in an incomplete input's
/// `_source` survive a decode-merge without ever becoming columns). ABSENT
/// or any other value = incomplete (fail-open: no absent-column pruning).
pub(crate) const PROP_COLUMNS_COMPLETE: &str = "columns_complete";
/// §4/§6.2 REGION table of a [`ROW_ORDER_CONCAT`] file: a JSON array of row
/// COUNTS, one per region in stored order, summing to `row_count`. Within
/// each region the rows are `_timestamp` DESC (piecewise order), so an
/// `ORDER BY _timestamp DESC` read can k-way merge the regions instead of
/// paying a full sort. Stamped only on concat outputs whose desc-run
/// decomposition is PROVEN: the writer derives it from the actual stored
/// `_timestamp` values on the decode path and splices the inputs' own
/// region tables on the passthrough path; any input without a proven
/// decomposition poisons the property (absent = piecewise order unknown —
/// readers keep the full-sort path, fail-open). Never stamped on
/// [`ROW_ORDER_TS_DESC`] files (the whole file is one region by
/// definition). Region boundaries are ROW offsets (prefix sums) and are
/// NOT required to align with `zone_map` chunk boundaries.
pub(crate) const PROP_ROW_REGIONS: &str = "row_regions";

/// DESIGN-COLD-MISS §2 S1/S2 — sidecar LAYOUT GENERATION of the writer that
/// produced this `.vxi`: `"1"` = uncompressed puffin footer, uncompressed
/// `dict` blob; `"2"` = zstd-compressed footer payload and compressed `dict`
/// blob (both behind [`crate::VixWriterOptions::sidecar_tail_zstd`]). Absent
/// on every file written before the property existed (fail-open: those are
/// generation 1 by definition). Consumers: the single-file heal's sidecar
/// repack (`layout_gen < 2` is the re-packing population) and tests; the
/// READER never dispatches on it — it detects compression from the puffin
/// blob metadata itself.
pub(crate) const PROP_LAYOUT_GEN: &str = "layout_gen";
/// Sidecar layout generation [`PROP_LAYOUT_GEN`] value for the uncompressed
/// tail.
pub(crate) const LAYOUT_GEN_PLAIN: &str = "1";
/// Sidecar layout generation [`PROP_LAYOUT_GEN`] value for the compressed
/// tail (zstd footer payload + zstd `dict` blob).
pub(crate) const LAYOUT_GEN_ZSTD: &str = "2";
/// DESIGN-COLD-MISS §2 S4 — JSON array of `[name, body_offset_in_blob,
/// num_blocks, n_items]`, one entry per per-field section of this sidecar's
/// `bloom` blob, in blob order. Lets [`crate::FileBloomProbe`] build its
/// section table from the footer alone instead of walking the blob's section
/// headers (one 4 KiB GET per header that falls outside the current window
/// today). ABSENT on sidecars written before the property existed — the probe
/// falls back to the header walk.
pub(crate) const PROP_BLOOM_SECTIONS: &str = "bloom_sections_v1";
/// DESIGN-COLD-MISS §2 S3 — the DATA object's puffin footer payload JSON
/// (`blobs` + `properties`) verbatim, stamped on the sidecar by every writer
/// that produces or heals the pair. A sidecar-first open
/// ([`crate::VixReader::open_ranged_with_index`] with the sidecar-first mode
/// enabled) synthesizes the data [`VixContainer`] from it — blob handles
/// ranged over the data source, so no data-object tail GET is needed for a
/// miss — instead of fetching the data tail. ABSENT on pairs written before
/// the property existed: those fall back to the data-tail fetch.
pub(crate) const PROP_DATA_FOOTER: &str = "data_footer_v1";

/// Parsed [`PROP_ROW_ORDER`] (see the constant for the write-side rules) —
/// exposed by [`crate::VixReader::row_order`] and
/// [`crate::VixDocs::row_order`] so every order-dependent read fast path
/// (declared file sort order, first/last-row stats, first-set-bits top-N
/// candidates) can refuse to trust the order of a concat file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOrder {
    /// Globally `_timestamp` DESC (missing property == this).
    TsDesc,
    /// NOT globally sorted (concatenated runs, or an unknown future value —
    /// the fail-safe reading).
    Concat,
}

impl RowOrder {
    /// Parse the property value; `None` (historical file) is
    /// [`RowOrder::TsDesc`], unknown values are [`RowOrder::Concat`]
    /// (fail-safe: never assume order).
    pub(crate) fn from_property(raw: Option<&str>) -> Self {
        match raw {
            None | Some(ROW_ORDER_TS_DESC) => Self::TsDesc,
            Some(ROW_ORDER_CONCAT) => Self::Concat,
            Some(other) => {
                log::warn!(
                    "vix: unknown row_order property {other:?}; treating the file as NOT \
                     time-sorted (order-dependent fast paths disabled for it)"
                );
                Self::Concat
            }
        }
    }

    /// Whether the file's rows are globally `_timestamp` DESC — the gate for
    /// every order-dependent fast path.
    pub fn is_ts_desc(self) -> bool {
        matches!(self, Self::TsDesc)
    }
}

/// The `version` property value this crate writes and requires on BOTH
/// objects — the one future-evolution discriminator of the format. Readers
/// accept exactly this value; bump it on any breaking format change. "3" is
/// the sidecar split (2026-08-17): the data object carries only `docs` +
/// data-descriptive properties, the index moved to the `.vxi` sidecar.
/// Version "2" (embedded-index single container) was retired without a read
/// path — the fleet wipe made that free. Extra or unknown properties are
/// ignored generically.
pub(crate) const VIX_FORMAT_VERSION: &str = "3";
/// `tokenizer` property written by [`crate::VixWriter`] — identifies the
/// canonical [`crate::o2_tokenize`] behavior. Its ONLY consumer is
/// `check_merge_inputs`: files stamped otherwise (pre-fix `"o2-v1"`) force
/// the compaction rebuild, which re-tokenizes from `_source` and stamps the
/// output with this identifier — old files converge on their next
/// compaction. The value is an opaque identifier, not API naming: it stays
/// `"o2-v2"` so every existing file passes the merge-compat equality check
/// (renaming it would force a rebuild whenever old and new files merge).
pub(crate) const TOKENIZER_ID: &str = "o2-v2";

/// `fields` property type markers.
pub const FIELD_TYPE_TERM: &str = "term";
pub const FIELD_TYPE_FTS: &str = "fts";
pub const FIELD_TYPE_CS: &str = "cs";
/// #52 bloom-only: the field's values are in the composite bloom + docs
/// columns but NOT the term dictionary. Readers that predate the type treat
/// it as unknown = not value-indexed = filter-back scan — exactly the
/// intended semantics, so no format/floor change.
pub const FIELD_TYPE_BLOOM: &str = "bloom";
/// DESIGN-COLD-MISS §2 S5: the field is term-capable AND received a
/// per-field SBBF section in this file's `bloom` blob. Purely additive
/// metadata for the pruner's sidecar-only stage 1b (`FileBloomProbe`) —
/// nothing about evaluation changes. Distinct from [`FIELD_TYPE_BLOOM`]
/// (bloom-ONLY, no dictionary): a reader that predates this marker reads it
/// as an unknown type (`FieldTypeFlags::from_wire` → no bits), which is
/// harmless because the marker is never the sole carrier of `term`. The
/// merge compatibility checks ignore it (a `bf` difference is never a
/// rebuild reason).
pub const FIELD_TYPE_BLOOMED: &str = "bf";

/// One entry of the `fields` file property. For term-indexed fields the array
/// index equals the field id; column-store-only entries (e.g. `_timestamp`)
/// are appended after all term entries.
///
/// The wire form keeps its JSON string array (`types:["term",...]`) — only
/// the resident representation changed: a 1-byte flag set instead of a
/// `Vec<String>` (on the measured prod files those headers were ~2-4x the
/// field names themselves).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FieldEntry {
    pub name: String,
    pub types: FieldTypeFlags,
}

/// Resident form of a `fields` entry's type list. Custom serde keeps the
/// on-disk JSON identical (an array of `"term"`/`"fts"`/`"cs"`/`"bloom"`
/// strings, in the writer's emission order). A wire marker this reader does
/// not know deserializes to no bits — the exact semantics every older
/// string-matching reader gave it ("not value-indexed") — and no production
/// path re-serializes a foreign entry: the writer emits `fields` entries
/// only from its own merge plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FieldTypeFlags(pub(crate) u16);

impl FieldTypeFlags {
    pub(crate) const TERM: Self = Self(1 << 0);
    pub(crate) const FTS: Self = Self(1 << 1);
    pub(crate) const CS: Self = Self(1 << 2);
    pub(crate) const BLOOM: Self = Self(1 << 3);
    /// DESIGN-COLD-MISS §2 S5 — see [`FIELD_TYPE_BLOOMED`].
    pub(crate) const BLOOMED: Self = Self(1 << 4);

    fn from_wire(ty: &str) -> Self {
        Self(match ty {
            FIELD_TYPE_TERM => Self::TERM.0,
            FIELD_TYPE_FTS => Self::FTS.0,
            FIELD_TYPE_CS => Self::CS.0,
            FIELD_TYPE_BLOOM => Self::BLOOM.0,
            FIELD_TYPE_BLOOMED => Self::BLOOMED.0,
            _ => 0,
        })
    }

    pub fn has(self, ty: &str) -> bool {
        self.0 & Self::from_wire(ty).0 != 0
    }

    /// Whether the [`Self::BLOOMED`] (`"bf"`) bit is set — the term field has
    /// a per-field SBBF section in this file's `bloom` blob
    /// (DESIGN-COLD-MISS §2 S5).
    pub fn is_bloomed(self) -> bool {
        self.0 & Self::BLOOMED.0 != 0
    }

    fn wire_bits(self) -> impl Iterator<Item = &'static str> {
        [
            (Self::TERM.0, FIELD_TYPE_TERM),
            (Self::FTS.0, FIELD_TYPE_FTS),
            (Self::CS.0, FIELD_TYPE_CS),
            (Self::BLOOM.0, FIELD_TYPE_BLOOM),
            (Self::BLOOMED.0, FIELD_TYPE_BLOOMED),
        ]
        .into_iter()
        .filter(move |(bit, _)| self.0 & bit != 0)
        .map(|(_, ty)| ty)
    }
}

impl serde::Serialize for FieldTypeFlags {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.wire_bits())
    }
}

impl<'de> serde::Deserialize<'de> for FieldTypeFlags {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireType(FieldTypeFlags);

        impl<'de> serde::Deserialize<'de> for WireType {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct TypeVisitor;
                impl<'de> serde::de::Visitor<'de> for TypeVisitor {
                    type Value = WireType;

                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("a field type string")
                    }

                    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                        Ok(WireType(FieldTypeFlags::from_wire(value)))
                    }
                }
                deserializer.deserialize_str(TypeVisitor)
            }
        }

        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = FieldTypeFlags;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a list of field type strings")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut flags = 0u16;
                while let Some(WireType(ty)) = seq.next_element()? {
                    flags |= ty.0;
                }
                Ok(FieldTypeFlags(flags))
            }
        }
        deserializer.deserialize_seq(V)
    }
}

impl FieldEntry {
    pub fn has_type(&self, ty: &str) -> bool {
        self.types.has(ty)
    }
}

/// Require a DATA object's `version` property to be [`VIX_FORMAT_VERSION`]
/// — the single clear rejection shared by every open path. Absent or
/// different values error (pre-v3 embedded-index files carry "2" and are
/// unreadable by design — no legacy read path); any other property the
/// reader does not know is ignored.
pub(crate) fn require_supported_data_format(properties: &BTreeMap<String, String>) -> Result<()> {
    match properties.get(PROP_VERSION).map(String::as_str) {
        Some(VIX_FORMAT_VERSION) | Some(crate::v4::VIX_DATA_FORMAT_V4) => Ok(()),
        Some(other) => Err(VixError::UnsupportedFormat(format!(
            "data object version {other:?}, reader supports {VIX_FORMAT_VERSION} or {}",
            crate::v4::VIX_DATA_FORMAT_V4
        ))),
        None => Err(VixError::UnsupportedFormat(format!(
            "data object has no version property, reader supports {VIX_FORMAT_VERSION} or {}",
            crate::v4::VIX_DATA_FORMAT_V4
        ))),
    }
}

/// Require an INDEX sidecar's `version` property to be
/// [`VIX_FORMAT_VERSION`] and its `key_layout` property to be
/// [`KEY_LAYOUT_FID_V2`]. The key-layout check is index-side only (the
/// dictionary lives here): ABSENT or any OTHER value is a HARD error — a
/// field-major probe against a foreign layout silently returns wrong
/// results, which must never happen.
pub(crate) fn require_supported_index_format(properties: &BTreeMap<String, String>) -> Result<()> {
    match properties.get(PROP_VERSION).map(String::as_str) {
        Some(VIX_FORMAT_VERSION) => {}
        Some(other) => {
            return Err(VixError::UnsupportedFormat(format!(
                "index sidecar version {other:?}, reader supports {VIX_FORMAT_VERSION}"
            )));
        }
        None => {
            return Err(VixError::UnsupportedFormat(format!(
                "index sidecar has no version property, reader supports {VIX_FORMAT_VERSION}"
            )));
        }
    }
    match properties.get(PROP_KEY_LAYOUT).map(String::as_str) {
        Some(KEY_LAYOUT_FID_V2) => Ok(()),
        None => Err(VixError::UnsupportedFormat(
            "index sidecar without a key_layout property is not supported; rebuild from _source"
                .to_string(),
        )),
        Some(other) => Err(VixError::UnsupportedFormat(format!(
            "key_layout {other:?} not supported by this reader"
        ))),
    }
}

/// One embedded Vortex file of the container: fully in memory, or a byte
/// window of a ranged source fetched on demand.
pub(crate) enum BlobHandle {
    /// The blob bytes, fully in memory.
    Mem(Bytes),
    /// A window of a remote object; scans fetch only the segments they touch.
    Ranged(RangedBlob),
}

impl BlobHandle {
    /// The blob's complete bytes: an in-memory slice for free, ONE ranged
    /// fetch otherwise. For small metadata blobs (`stats`-class) only —
    /// data-bearing blobs stream through their scan paths.
    pub(crate) fn bytes(&self) -> Result<Bytes> {
        match self {
            BlobHandle::Mem(bytes) => Ok(bytes.clone()),
            BlobHandle::Ranged(blob) => {
                crate::source::block_fetch(blob.source.as_ref(), blob.range.clone())
            }
        }
    }

    /// The blob's byte length (no fetch).
    pub(crate) fn len(&self) -> u64 {
        match self {
            BlobHandle::Mem(bytes) => bytes.len() as u64,
            BlobHandle::Ranged(blob) => blob.range.end - blob.range.start,
        }
    }
}

impl std::fmt::Debug for BlobHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BlobHandle::Mem(bytes) => f.debug_tuple("Mem").field(&bytes.len()).finish(),
            BlobHandle::Ranged(blob) => f.debug_tuple("Ranged").field(blob).finish(),
        }
    }
}

/// The parsed puffin envelope of ONE object (a `.vix` data object or a
/// `.vxi` index sidecar): file properties plus handles to whichever
/// recognized blobs it carries — `docs` only for data objects, the index
/// blobs for sidecars.
pub(crate) struct VixContainer {
    pub(crate) pending_memory: Option<crate::reader::PendingMemory>,
    pub properties: BTreeMap<String, String>,
    pub dict: Option<BlobHandle>,
    /// Codec of the stored `dict` bytes (DESIGN-COLD-MISS §2 S2: `zstd` on
    /// a layout-gen-2 sidecar; `None` = raw, every earlier file). The
    /// reader decodes the whole blob at open — `dict_field_pages` offsets
    /// and the block-index layout address the DECODED bytes.
    pub dict_codec: Option<CompressionCodec>,
    /// The dictionary blocks region (paired with `dict`, the block index).
    pub dict_blocks: Option<BlobHandle>,
    pub terms: Option<BlobHandle>,
    pub docs: Option<BlobHandle>,
    /// Per-file value blooms for configured needle fields (may be absent).
    pub bloom: Option<BlobHandle>,
    /// Out-of-row postings region (absent on files written without
    /// [`crate::VixWriterOptions::postings_plist_min_docs`]).
    pub plist: Option<BlobHandle>,
    /// The DATA object's per-column chunk-stats table (H2; absent on
    /// pre-stats and empty files — readers fail open).
    pub stats: Option<BlobHandle>,
    /// The sidecar's binary metadata ([`crate::sidecar_meta`]; absent on
    /// sidecars written without it — readers parse the JSON properties).
    pub meta: Option<BlobHandle>,
    /// `.vxi` Format Version 2 (`layout_gen = 3`) index blobs (all `None` on v1 sidecars).
    pub dict_v3: Option<BlobHandle>,
    pub dict_blocks_v2: Option<BlobHandle>,
    pub terms_v2: Option<BlobHandle>,
    pub terms_dir_v2: Option<BlobHandle>,
    pub plist_v2: Option<BlobHandle>,
}

/// Sort the recognized blobs of a parsed puffin footer into a container,
/// mapping each blob's absolute byte range through `slice`. Blobs with an
/// unknown (tag, type id) are skipped: the container format tolerates
/// additions, and whether the recognized set makes a readable file is
/// decided by the `format` property check at open.
fn container_from_meta(
    meta: PuffinMeta,
    total_len: u64,
    mut slice: impl FnMut(std::ops::Range<u64>, bool) -> BlobHandle,
) -> Result<VixContainer> {
    let mut dict = None;
    let mut dict_codec = None;
    let mut dict_blocks = None;
    let mut terms = None;
    let mut docs = None;
    let mut bloom = None;
    let mut plist = None;
    let mut stats = None;
    let mut sidecar_meta = None;
    let mut dict_v3 = None;
    let mut dict_blocks_v2 = None;
    let mut terms_v2 = None;
    let mut terms_dir_v2 = None;
    let mut plist_v2 = None;
    for blob in &meta.blobs {
        let range = blob.get_offset(None);
        if range.start > range.end || range.end > total_len {
            return Err(VixError::Malformed(format!(
                "blob range {}..{} out of bounds (file size {total_len})",
                range.start, range.end,
            )));
        }
        let tag = blob.properties.get("blob_tag").map(String::as_str);
        let key = (tag, blob.blob_type.as_str());
        let is_dict = matches!(key, (Some(BLOB_TAG_DICT), BLOB_TYPE_DICT));
        if blob.compression_codec.is_some() && !is_dict {
            // every other blob carries its own compression (Vortex) or is
            // addressed by raw offsets (plist, bloom bodies): a declared
            // codec there is a file this reader cannot interpret
            return Err(VixError::Malformed(format!(
                "blob {tag:?} declares a compression codec; only `dict` may be compressed"
            )));
        }
        let target = match key {
            (Some(BLOB_TAG_DICT), BLOB_TYPE_DICT) => {
                dict_codec = blob.compression_codec.clone();
                &mut dict
            }
            (Some(BLOB_TAG_DICT_BLOCKS), BLOB_TYPE_DICT_BLOCKS) => &mut dict_blocks,
            (Some(BLOB_TAG_TERMS), BLOB_TYPE_TERMS) => &mut terms,
            (Some(BLOB_TAG_DOCS), BLOB_TYPE_DOCS) => &mut docs,
            (Some(BLOB_TAG_BLOOM), BLOB_TYPE_BLOOM) => &mut bloom,
            (Some(BLOB_TAG_PLIST), BLOB_TYPE_PLIST) => &mut plist,
            (Some(BLOB_TAG_STATS), BLOB_TYPE_STATS) => &mut stats,
            (Some(crate::sidecar_meta::BLOB_TAG_META), crate::sidecar_meta::BLOB_TYPE_META) => {
                &mut sidecar_meta
            }
            (Some(crate::vxi_v2::BLOB_TAG_DICT_V3), crate::vxi_v2::BLOB_TYPE_DICT_V3) => {
                &mut dict_v3
            }
            (
                Some(crate::vxi_v2::BLOB_TAG_DICT_BLOCKS_V2),
                crate::vxi_v2::BLOB_TYPE_DICT_BLOCKS_V2,
            ) => &mut dict_blocks_v2,
            (Some(crate::vxi_v2::BLOB_TAG_TERMS_V2), crate::vxi_v2::BLOB_TYPE_TERMS_V2) => {
                &mut terms_v2
            }
            (
                Some(crate::vxi_v2::BLOB_TAG_TERMS_DIR_V2),
                crate::vxi_v2::BLOB_TYPE_TERMS_DIR_V2,
            ) => &mut terms_dir_v2,
            (Some(crate::vxi_v2::BLOB_TAG_PLIST_V2), crate::vxi_v2::BLOB_TYPE_PLIST_V2) => {
                &mut plist_v2
            }
            _ => continue,
        };
        let keep_ranged_backing = matches!(
            key,
            (
                Some(crate::vxi_v2::BLOB_TAG_DICT_BLOCKS_V2),
                crate::vxi_v2::BLOB_TYPE_DICT_BLOCKS_V2,
            ) | (
                Some(crate::vxi_v2::BLOB_TAG_TERMS_V2),
                crate::vxi_v2::BLOB_TYPE_TERMS_V2,
            ) | (
                Some(crate::vxi_v2::BLOB_TAG_PLIST_V2),
                crate::vxi_v2::BLOB_TYPE_PLIST_V2,
            )
        );
        *target = Some(slice(range, keep_ranged_backing));
    }

    if let Some(BlobHandle::Ranged(blob)) = &mut docs {
        let config = crate::docs_footer::settings()
            .map_err(|error| VixError::Malformed(error.to_string()))?;
        blob.configure_docs_footer(config);
    }

    Ok(VixContainer {
        pending_memory: None,
        properties: meta.properties,
        dict,
        dict_codec,
        dict_blocks,
        terms,
        docs,
        bloom,
        plist,
        stats,
        meta: sidecar_meta,
        dict_v3,
        dict_blocks_v2,
        terms_v2,
        terms_dir_v2,
        plist_v2,
    })
}

/// Parse the puffin footer of `data` and slice out the `.vix` blobs.
pub(crate) fn parse_container(data: &Bytes) -> Result<VixContainer> {
    let memory = crate::source::current_reader_memory();
    // sized on the DECODED payload: a zstd footer parses into the same
    // typed output as its plain form (the ×8 was calibrated on plain JSON)
    let payload = footer_payload_decoded_size(data)
        .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))?;
    let pending = memory.reserve(footer_memory_bound(
        usize::try_from(payload).unwrap_or(usize::MAX),
    ))?;
    let meta = parse_puffin_footer_from_bytes(data)
        .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))?;
    let mut container = container_from_meta(meta, data.len() as u64, |range, _| {
        BlobHandle::Mem(data.slice(range.start as usize..range.end as usize))
    })?;
    container.pending_memory = Some(pending);
    Ok(container)
}

/// Admission bound of a FOOTER parse — puffin JSON (properties, `fields`,
/// `columns`, zone map) or a blob's Vortex footer (postscript, layout,
/// segment map) — on its encoded size: the typed output, its strings and
/// the compact copies that coexist with the input until the parse lands.
/// Measured with a counting allocator on production files (2026-10-06,
/// `examples/residual_alloc_probe.rs`): ranged open of both puffin footers
/// 490 KB of tails → 1.08 MB peak (2.2×); docs Vortex footer 996 KB window
/// / 2,233 columns → 4.6 MB (4.6×), 476 KB / 539 columns → 2.3 MB (4.8×).
/// ×8 keeps a 1.7× margin on the worst case. The previous ×64 charged a
/// 2,000-column docs footer 65 MB and every ranged open ~30 MB for the few
/// ms the parse ran — phantom demand that put 111 concurrent evaluations
/// through the 500 ms growth wait and refused them (`.201`, 2026-10-06).
pub(crate) fn footer_memory_bound(encoded: usize) -> usize {
    encoded.saturating_mul(8).saturating_add(64 * 1024)
}

/// Admission bound of a `stats` blob decode on its encoded size: per-column
/// per-chunk min/max strings and presence counts. Measured (same probe):
/// 139 KB → 1.1 MB peak (7.9×), 1,021 KB → 8.7 MB (8.5×); ×16 keeps a
/// 1.9× margin.
pub(crate) fn stats_memory_bound(encoded: usize) -> usize {
    encoded.saturating_mul(16).saturating_add(64 * 1024)
}

/// One compact, immutable interval from the eager tail. Only blobs crossing
/// the probe boundary need this adapter; it never grows into a block cache.
struct TailRangeSource {
    source: Arc<dyn VixRangeSource>,
    start: u64,
    bytes: Bytes,
}

impl VixRangeSource for TailRangeSource {
    fn len(&self) -> u64 {
        self.source.len()
    }

    fn retained_bytes(&self) -> usize {
        self.bytes
            .len()
            .saturating_add(self.source.retained_bytes())
    }

    /// Metadata-only replacement for reader demotion: keep only the
    /// supplied footer window of the retained tail, release the eager
    /// prefix — query-specific block/leaf bytes re-fetch on demand through
    /// the ranged paths. The kept window is COMPACTED (a copy bounded by
    /// VORTEX_FOOTER_READ_BYTES): a plain re-slice would keep the whole
    /// prefix allocation alive behind it while the reader accounted only the
    /// window.
    fn trim_retained_tail(&self, keep: std::ops::Range<u64>) -> Option<Arc<dyn VixRangeSource>> {
        if keep.start < self.start || keep.end > self.start + self.bytes.len() as u64 {
            return None;
        }
        let bytes = self
            .bytes
            .slice((keep.start - self.start) as usize..(keep.end - self.start) as usize);
        if bytes.len() == self.bytes.len() {
            return None;
        }
        Some(Arc::new(Self {
            source: Arc::clone(&self.source),
            start: keep.start,
            bytes: compact_bytes(bytes),
        }) as _)
    }

    fn unwrap_retained_tail(&self) -> Option<(Arc<dyn VixRangeSource>, u64, Bytes)> {
        Some((Arc::clone(&self.source), self.start, self.bytes.clone()))
    }

    fn describe(&self) -> String {
        self.source.describe()
    }

    fn resident(&self, range: std::ops::Range<u64>) -> Option<Bytes> {
        let end = self.start + self.bytes.len() as u64;
        (range.start <= range.end && self.start <= range.start && range.end <= end).then(|| {
            self.bytes
                .slice((range.start - self.start) as usize..(range.end - self.start) as usize)
        })
    }

    fn for_current_operation(&self) -> Option<Arc<dyn VixRangeSource>> {
        self.source.for_current_operation().map(|source| {
            Arc::new(Self {
                source,
                start: self.start,
                bytes: self.bytes.clone(),
            }) as Arc<dyn VixRangeSource>
        })
    }

    fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let future = self.fetch_many(vec![range]);
        Box::pin(async move {
            future
                .await?
                .pop()
                .ok_or_else(|| anyhow::anyhow!("missing tail range result"))
        })
    }

    fn fetch_many(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many_through(ranges, None)
    }

    fn fetch_many_sparse(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many_through(ranges, Some(max_gap))
    }
}

impl TailRangeSource {
    /// Serve tail-resident bytes locally and forward the rest to the inner
    /// source in one batch, keeping a caller's sparse gap bound.
    fn fetch_many_through(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
        max_gap: Option<u64>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let mut missing = Vec::new();
        let end = self.start + self.bytes.len() as u64;
        for range in &ranges {
            if range.start > range.end || range.end > self.len() {
                let message = format!("range {range:?} out of bounds for {}", self.describe());
                return Box::pin(async move { Err(anyhow::anyhow!(message)) });
            }
            if range.is_empty() {
                continue;
            }
            if range.start < self.start {
                missing.push(range.start..range.end.min(self.start));
            }
            if range.end > end {
                missing.push(range.start.max(end)..range.end);
            }
        }
        // Bind before constructing the future, while the calling operation is
        // in scope. Cached adapters never retain that operation themselves.
        let source = self
            .source
            .for_current_operation()
            .unwrap_or_else(|| Arc::clone(&self.source));
        let future = if missing.is_empty() {
            None
        } else {
            Some(match max_gap {
                Some(max_gap) => source.fetch_many_sparse(missing.clone(), max_gap),
                None => source.fetch_many(missing.clone()),
            })
        };
        let start = self.start;
        let bytes = self.bytes.clone();
        Box::pin(async move {
            let fetched = match future {
                Some(future) => future.await?,
                None => Vec::new(),
            };
            anyhow::ensure!(
                fetched.len() == missing.len(),
                "tail fetch returned the wrong number of ranges"
            );
            for (data, range) in fetched.iter().zip(&missing) {
                anyhow::ensure!(
                    data.len() as u64 == range.end - range.start,
                    "tail fetch returned a short range"
                );
            }
            let mut fetched = fetched.into_iter();
            let mut result = Vec::with_capacity(ranges.len());
            for range in ranges {
                if range.start == range.end {
                    result.push(Bytes::new());
                } else if range.start >= start && range.end <= end {
                    result.push(
                        bytes.slice((range.start - start) as usize..(range.end - start) as usize),
                    );
                } else if range.end <= start || range.start >= end {
                    result.push(fetched.next().expect("validated missing range count"));
                } else {
                    let mut out = BytesMut::with_capacity((range.end - range.start) as usize);
                    if range.start < start {
                        out.extend_from_slice(&fetched.next().expect("validated prefix range"));
                    }
                    out.extend_from_slice(
                        &bytes[(range.start.max(start) - start) as usize
                            ..(range.end.min(end) - start) as usize],
                    );
                    if range.end > end {
                        out.extend_from_slice(&fetched.next().expect("validated suffix range"));
                    }
                    result.push(out.freeze());
                }
            }
            Ok(result)
        })
    }
}

/// Parse the puffin envelope of a ranged source: one tail fetch of up to
/// The configured eager-tail bytes (a second, precise fetch when the footer
/// payload exceeds them) yield the footer; blobs fully covered by the fetched
/// tail are sliced from it, all others become on-demand windows of `source`.
pub(crate) fn parse_container_ranged(source: &Arc<dyn VixRangeSource>) -> Result<VixContainer> {
    parse_container_ranged_with_tail(source, tail_fetch_size())
}

/// Parse a ranged container with a caller-selected initial tail probe.
///
/// Data-only readers use the built-in 64 KiB probe even when the process-wide
/// override is larger for sidecars: a data object has no tail-resident term
/// dictionary or bloom to amortize the extra bytes. If a pathological puffin
/// footer exceeds the probe, the parser still performs the same exact second
/// fetch as the ordinary ranged open.
pub(crate) fn parse_container_ranged_with_tail(
    source: &Arc<dyn VixRangeSource>,
    eager_tail_bytes: u64,
) -> Result<VixContainer> {
    let probe = TailProbe::plan(source, eager_tail_bytes)?;
    let tail = block_fetch(source.as_ref(), probe.range())?;
    probe.finish(tail)
}

/// Result of a single-RTT tail probe over a docs data object, allowing v4 files
/// to reuse the already-fetched tail bytes (covering `meta_v4` + Puffin footer)
/// without a second range fetch.
pub(crate) enum ParsedRangedDocs {
    V3(VixContainer),
    V4 {
        puffin: PuffinMeta,
        total_len: u64,
        tail_start: u64,
        tail_bytes: Bytes,
    },
}

pub(crate) fn parse_docs_ranged_with_tail(
    source: &Arc<dyn VixRangeSource>,
    eager_tail_bytes: u64,
) -> Result<ParsedRangedDocs> {
    let probe = TailProbe::plan(source, eager_tail_bytes)?;
    let tail = block_fetch(source.as_ref(), probe.range())?;
    let FooterTail {
        source,
        total,
        tail_start,
        tail,
        pending,
    } = probe.complete(tail)?;
    let meta = parse_puffin_footer_from_bytes(&tail)
        .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))?;
    if meta.properties.get(PROP_VERSION).map(String::as_str)
        == Some(crate::v4::VIX_DATA_FORMAT_V4)
    {
        drop(pending);
        return Ok(ParsedRangedDocs::V4 {
            puffin: meta,
            total_len: total,
            tail_start,
            tail_bytes: tail,
        });
    }
    let mut container = container_from_meta(meta, total, |range, _| {
        if range.start >= tail_start {
            let start = (range.start - tail_start) as usize;
            let end = (range.end - tail_start) as usize;
            BlobHandle::Mem(Bytes::copy_from_slice(&tail[start..end]))
        } else if range.end > tail_start {
            let source: Arc<dyn VixRangeSource> = Arc::new(TailRangeSource {
                source: Arc::clone(source),
                start: tail_start,
                bytes: Bytes::copy_from_slice(&tail[..(range.end - tail_start) as usize]),
            });
            BlobHandle::Ranged(RangedBlob::new(source, range))
        } else {
            BlobHandle::Ranged(RangedBlob::new(Arc::clone(source), range))
        }
    })?;
    container.pending_memory = Some(pending);
    Ok(ParsedRangedDocs::V3(container))
}

/// Parse a DATA object and its INDEX sidecar with their two independent tail
/// probes issued in ONE round trip (each probe's optional footer-prefix
/// follow-up stays a separate, rare read). Same result as parsing the two
/// containers one after the other.
pub(crate) fn parse_container_pair_ranged(
    data: &Arc<dyn VixRangeSource>,
    data_tail_bytes: u64,
    index: &Arc<dyn VixRangeSource>,
    index_tail_bytes: u64,
) -> Result<(VixContainer, VixContainer)> {
    let data_probe = TailProbe::plan(data, data_tail_bytes)?;
    let index_probe = TailProbe::plan(index, index_tail_bytes)?;
    let (data_tail, index_tail) = crate::source::block_fetch_pair(
        data.as_ref(),
        data_probe.range(),
        index.as_ref(),
        index_probe.range(),
    )?;
    Ok((
        data_probe.finish(data_tail)?,
        index_probe.finish(index_tail)?,
    ))
}

/// One planned eager-tail probe of a ranged container: the tail window and
/// its memory admission, separated from the fetch so several probes can share
/// one round trip.
struct TailProbe<'a> {
    source: &'a Arc<dyn VixRangeSource>,
    total: u64,
    tail_start: u64,
    memory: Arc<crate::reader::ReaderMemory>,
    tail_pending: crate::reader::PendingMemory,
}

impl<'a> TailProbe<'a> {
    fn plan(source: &'a Arc<dyn VixRangeSource>, eager_tail_bytes: u64) -> Result<Self> {
        let total = source.len();
        if total < MIN_FILE_SIZE {
            return Err(VixError::Malformed(format!(
                "file too small to be a puffin container: {total} bytes"
            )));
        }
        // Tail probe. The footer region is `HeadMagic[4] + payload + FOOTER_SIZE`
        // at the very end of the file; `finish` reads the payload size out of
        // the footer tail and fetches only its missing prefix when the probe
        // fell short.
        let tail_start = total.saturating_sub(eager_tail_bytes.max(MIN_FILE_SIZE));
        let memory = crate::source::current_reader_memory();
        // The fetched tail buffer and the per-blob copies taken from it
        // (disjoint pieces of the tail, so at most one more tail) coexist
        // until the container has been incorporated in the reader.
        let tail_pending = memory.reserve(
            usize::try_from(total - tail_start)
                .unwrap_or(usize::MAX)
                .saturating_mul(2),
        )?;
        Ok(Self {
            source,
            total,
            tail_start,
            memory,
            tail_pending,
        })
    }

    fn range(&self) -> std::ops::Range<u64> {
        self.tail_start..self.total
    }

    fn finish(self, tail: Bytes) -> Result<VixContainer> {
        self.complete(tail)?.into_container()
    }

    /// Validate the fetched tail's puffin trailer and complete it to the
    /// whole footer region (one exact prefix read when the footer exceeds
    /// the tail), with the footer parse admitted on the DECODED payload.
    fn complete(self, mut tail: Bytes) -> Result<FooterTail<'a>> {
        let Self {
            source,
            total,
            mut tail_start,
            memory,
            tail_pending,
        } = self;
        let footer_tail = &tail[tail.len() - FOOTER_SIZE as usize..];
        if footer_tail[(FOOTER_SIZE - MAGIC_SIZE) as usize..] != MAGIC {
            return Err(VixError::Malformed(format!(
                "puffin footer magic mismatch in {}",
                source.describe()
            )));
        }
        let payload_size = u64::from(u32::from_le_bytes(
            footer_tail[..FOOTER_PAYLOAD_SIZE_SIZE as usize]
                .try_into()
                .expect("fixed 4-byte slice"),
        ));
        let footer_region = MAGIC_SIZE + payload_size + FOOTER_SIZE;
        if footer_region > total {
            return Err(VixError::Malformed(format!(
                "puffin footer payload of {payload_size} bytes exceeds the file size {total}"
            )));
        }
        let mut pending = memory.reserve(footer_memory_bound(
            usize::try_from(footer_region).unwrap_or(usize::MAX),
        ))?;
        if footer_region > tail.len() as u64 {
            let footer_start = total - footer_region;
            let prefix = block_fetch(source.as_ref(), footer_start..tail_start)?;
            let mut complete = BytesMut::with_capacity(footer_region as usize);
            complete.extend_from_slice(&prefix);
            complete.extend_from_slice(&tail);
            tail = complete.freeze();
            tail_start = footer_start;
        }
        // A zstd footer (DESIGN-COLD-MISS §2 S1) parses into the same typed
        // output as its plain form: top the admission up to the DECODED
        // payload (the ×8 was calibrated on plain JSON).
        let decoded = footer_payload_decoded_size(&tail)
            .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))?;
        if decoded > footer_region {
            let encoded_bound =
                footer_memory_bound(usize::try_from(footer_region).unwrap_or(usize::MAX));
            let decoded_bound = footer_memory_bound(usize::try_from(decoded).unwrap_or(usize::MAX));
            pending = pending.merge(memory.reserve(decoded_bound.saturating_sub(encoded_bound))?);
        }
        Ok(FooterTail {
            source,
            total,
            tail_start,
            tail,
            pending: pending.merge(tail_pending),
        })
    }
}

/// A ranged object's fetched tail, completed to cover its whole puffin footer
/// region and admitted for the parse.
struct FooterTail<'a> {
    source: &'a Arc<dyn VixRangeSource>,
    total: u64,
    tail_start: u64,
    tail: Bytes,
    pending: crate::reader::PendingMemory,
}

impl FooterTail<'_> {
    fn into_container(self) -> Result<VixContainer> {
        let Self {
            source,
            total,
            tail_start,
            tail,
            pending,
        } = self;
        // The parser only looks at end-anchored offsets, so the fetched suffix
        // parses exactly like the whole file would.
        let meta = parse_puffin_footer_from_bytes(&tail)
            .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))?;
        // Every retained piece owns exactly its bytes. Slicing the tail
        // instead would pin the whole eager window (footer JSON included)
        // behind any one surviving blob — `demote` keeps the `Mem` blobs —
        // while the reader accounted only the slices.
        let mut container = container_from_meta(meta, total, |range, keep_ranged_backing| {
            if range.start >= tail_start {
                let start = (range.start - tail_start) as usize;
                let end = (range.end - tail_start) as usize;
                let bytes = Bytes::copy_from_slice(&tail[start..end]);
                if keep_ranged_backing {
                    let source: Arc<dyn VixRangeSource> = Arc::new(TailRangeSource {
                        source: Arc::clone(source),
                        start: range.start,
                        bytes,
                    });
                    BlobHandle::Ranged(RangedBlob::new(source, range))
                } else {
                    BlobHandle::Mem(bytes)
                }
            } else if range.end > tail_start {
                let source: Arc<dyn VixRangeSource> = Arc::new(TailRangeSource {
                    source: Arc::clone(source),
                    start: tail_start,
                    bytes: Bytes::copy_from_slice(&tail[..(range.end - tail_start) as usize]),
                });
                BlobHandle::Ranged(RangedBlob::new(source, range))
            } else {
                BlobHandle::Ranged(RangedBlob::new(Arc::clone(source), range))
            }
        })?;
        // Keep the tail/copy reservation through publication too. Combining the
        // reservations is allocation-free and does not momentarily drop ownership.
        container.pending_memory = Some(pending);
        Ok(container)
    }
}

/// DESIGN-COLD-MISS §2 S3: the DATA object's puffin footer payload (its
/// `PuffinMeta` JSON) read from a ranged source — the built-in data-tail
/// probe, plus one exact prefix read for an oversized footer — for a producer
/// that embeds it on the sidecar it rebuilds (`data_footer_v1`, the
/// sidecar-only heal). Admitted like any ranged open; the returned buffer is
/// the caller's.
pub fn read_data_footer_payload(source: &Arc<dyn VixRangeSource>) -> Result<Vec<u8>> {
    let memory = Arc::new(crate::reader::ReaderMemory::new());
    let _scope = crate::source::enter_reader_memory(memory);
    let probe = TailProbe::plan(source, DEFAULT_TAIL_FETCH_BYTES)?;
    let tail = block_fetch(source.as_ref(), probe.range())?;
    let FooterTail { tail, .. } = probe.complete(tail)?;
    puffin::reader::footer_payload_bytes(&tail)
        .map_err(|e| VixError::Malformed(format!("puffin footer: {e:#}")))
}

/// DESIGN-COLD-MISS §2 S3: synthesize the DATA object's container from the
/// `data_footer_v1` payload its sidecar carries — every blob a ranged window
/// of `source`, nothing fetched. The reader's data-side parse then runs
/// exactly as after a tail fetch; `docs`/`stats` load lazily on first touch.
pub(crate) fn container_from_data_footer(
    source: &Arc<dyn VixRangeSource>,
    payload: &str,
) -> Result<VixContainer> {
    let memory = crate::source::current_reader_memory();
    let pending = memory.reserve(footer_memory_bound(payload.len()))?;
    let meta: PuffinMeta = serde_json::from_str(payload)
        .map_err(|e| VixError::Malformed(format!("sidecar {PROP_DATA_FOOTER} payload: {e}")))?;
    let mut container = container_from_meta(meta, source.len(), |range, _| {
        BlobHandle::Ranged(RangedBlob::new(Arc::clone(source), range))
    })?;
    container.pending_memory = Some(pending);
    Ok(container)
}

/// One produced blob awaiting container assembly: in memory (small blobs,
/// and every blob of the historical in-memory path) or spooled to an
/// unlinked temp file by its producer (vocabulary-proportional index blobs
/// of a budget-crossing rebuild — see `VixWriter::assemble_index_blobs`).
/// Spooled payloads stream into the container without ever residing in RAM.
pub(crate) enum BlobPart {
    Mem(Vec<u8>),
    /// A payload held as shared bytes (a blob read back from a stored object
    /// and copied verbatim — the sidecar repack); no extra copy on assembly.
    Shared(Bytes),
    /// An in-memory payload the producer already zstd-compressed; written
    /// verbatim with `compression_codec = zstd` declared in its metadata
    /// (DESIGN-COLD-MISS §2 S2 — the `dict` block index of a layout-gen-2
    /// sidecar). Readers decode the whole blob at open.
    ZstdMem(Vec<u8>),
    /// The file cursor must be at the payload start (byte 0); `len` is the
    /// payload length in bytes.
    Spooled {
        file: std::fs::File,
        len: u64,
    },
}

/// Assemble the final puffin container from properties and pre-built blobs
/// (`(blob type id, blob tag, bytes)`) — the fixture builder; production
/// assembly goes through [`build_container_parts`].
#[cfg(test)]
pub(crate) fn build_container(
    properties: Vec<(String, String)>,
    blobs: Vec<(&'static str, &'static str, Vec<u8>)>,
) -> Result<Vec<u8>> {
    build_container_parts(
        properties,
        blobs
            .into_iter()
            .map(|(blob_type, tag, data)| (blob_type, tag, BlobPart::Mem(data)))
            .collect(),
        false,
        crate::sidecar_meta::SidecarMetaMode::Off,
    )
}

/// [`build_container`] over [`BlobPart`]s: in-memory blobs append exactly as
/// before; spooled blobs stream from their temp files, so the peak while
/// assembling is ONE copy of the container (the returned buffer) plus a
/// bounded copy window — instead of container + every blob simultaneously.
/// `compress_footer` zstd-compresses the puffin footer payload (S1; only
/// readers with `puffin` ≥ this crate's parse it).
///
/// `sidecar_meta` appends the binary metadata blob ([`crate::sidecar_meta`])
/// when the properties are an index sidecar's. It goes last, next to the
/// footer, so the eager tail read of a ranged open covers it. In
/// [`SidecarMetaMode::Only`] the JSON tables the blob carries are then left
/// out of the footer.
pub(crate) fn build_container_parts(
    mut properties: Vec<(String, String)>,
    mut blobs: Vec<(&'static str, &'static str, BlobPart)>,
    compress_footer: bool,
    sidecar_meta: SidecarMetaMode,
) -> Result<Vec<u8>> {
    if sidecar_meta != SidecarMetaMode::Off
        && let Some(meta) = crate::sidecar_meta::encode_from_properties(&properties)?
    {
        blobs.push((
            crate::sidecar_meta::BLOB_TYPE_META,
            crate::sidecar_meta::BLOB_TAG_META,
            BlobPart::Mem(meta),
        ));
        if sidecar_meta == SidecarMetaMode::Only {
            crate::sidecar_meta::strip_json_tables(&mut properties)?;
        }
    }
    let mut buf = Vec::new();
    {
        let mut writer = PuffinBytesWriter::new(&mut buf);
        writer.set_footer_compression(compress_footer);
        for (key, value) in properties {
            writer.set_property(key, value);
        }
        for (blob_type, tag, part) in blobs {
            match part {
                BlobPart::Mem(data) => writer
                    .add_blob(&data, blob_type, tag.to_string())
                    .map_err(|e| VixError::Writer(format!("puffin blob write: {e:#}")))?,
                BlobPart::Shared(data) => writer
                    .add_blob(&data, blob_type, tag.to_string())
                    .map_err(|e| VixError::Writer(format!("puffin blob write: {e:#}")))?,
                BlobPart::ZstdMem(data) => writer
                    .add_blob_with_codec(
                        &data,
                        blob_type,
                        tag.to_string(),
                        Some(CompressionCodec::Zstd),
                    )
                    .map_err(|e| VixError::Writer(format!("puffin blob write: {e:#}")))?,
                BlobPart::Spooled { file, len } => writer
                    .add_blob_from(
                        std::io::BufReader::with_capacity(1024 * 1024, file),
                        len,
                        blob_type,
                        tag.to_string(),
                    )
                    .map_err(|e| VixError::Writer(format!("puffin blob stream: {e:#}")))?,
            }
        }
        writer
            .finish()
            .map_err(|e| VixError::Writer(format!("puffin finish: {e:#}")))?;
    }
    Ok(buf)
}

/// Assemble the final DATA-object puffin container around a `docs` blob that
/// was already STREAMED into the sink (which holds the puffin `MAGIC`
/// followed by exactly `docs_len` docs-blob bytes — a [`DocsBlobEncoder`]'s
/// output): the docs bytes are recorded in place — never copied — and any
/// remaining blobs + the footer append after them, each dropped as soon as
/// it is written (since the v3 sidecar split the data object carries no
/// blobs beyond `docs`, so `blobs` is empty on every production path). A
/// spooled sink keeps the whole container out of RAM. Also returns the
/// footer PAYLOAD as written (the `PuffinMeta` JSON) so the sidecar can
/// embed it (`data_footer_v1`).
pub(crate) fn finish_streamed_container(
    sink: ContainerSink,
    docs_len: u64,
    properties: Vec<(String, String)>,
    blobs: Vec<(&'static str, &'static str, Vec<u8>)>,
) -> Result<(VixOutput, Vec<u8>)> {
    fn append<W: std::io::Write>(
        sink: W,
        docs_len: u64,
        properties: Vec<(String, String)>,
        blobs: Vec<(&'static str, &'static str, Vec<u8>)>,
    ) -> Result<(u64, Vec<u8>)> {
        let mut writer = PuffinBytesWriter::with_written(sink, MAGIC_SIZE);
        writer.add_prewritten_blob(BLOB_TYPE_DOCS, BLOB_TAG_DOCS.to_string(), docs_len);
        for (key, value) in properties {
            writer.set_property(key, value);
        }
        for (blob_type, tag, data) in blobs {
            writer
                .add_blob(&data, blob_type, tag.to_string())
                .map_err(|e| VixError::Writer(format!("puffin blob write: {e:#}")))?;
            drop(data);
        }
        writer
            .finish_with_payload()
            .map_err(|e| VixError::Writer(format!("puffin finish: {e:#}")))
    }

    match sink {
        ContainerSink::Mem(mut buf) => {
            debug_assert_eq!(buf.len() as u64, MAGIC_SIZE + docs_len);
            debug_assert_eq!(buf[..MAGIC_SIZE as usize], MAGIC);
            let (_, payload) = append(&mut buf, docs_len, properties, blobs)?;
            Ok((VixOutput::Bytes(buf), payload))
        }
        ContainerSink::File(mut file) => {
            let mut sink = std::io::BufWriter::with_capacity(1024 * 1024, file.as_file_mut());
            let (len, payload) = append(&mut sink, docs_len, properties, blobs)?;
            use std::io::Write;
            sink.flush()
                .map_err(|e| VixError::Writer(format!("flush container spool: {e}")))?;
            drop(sink);
            Ok((VixOutput::Spooled { file, len }, payload))
        }
    }
}

/// A finished `.vix` container: in memory (the move-job path and tests
/// without a spool dir) or spooled to a temp file on the local data volume
/// (the compaction paths — a multi-GB container never has to reside in
/// RAM; the file auto-deletes on drop unless persisted).
pub enum VixOutput {
    Bytes(Vec<u8>),
    Spooled {
        file: tempfile::NamedTempFile,
        len: u64,
    },
}

impl VixOutput {
    pub fn len(&self) -> u64 {
        match self {
            Self::Bytes(data) => data.len() as u64,
            Self::Spooled { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The spool path, when spooled.
    pub fn spool_path(&self) -> Option<&std::path::Path> {
        match self {
            Self::Bytes(_) => None,
            Self::Spooled { file, .. } => Some(file.path()),
        }
    }

    /// The container bytes without consuming (clones / reads the spool
    /// back — tests and small-file conveniences; production uploads stream
    /// from the path).
    pub fn to_bytes(&self) -> anyhow::Result<Vec<u8>> {
        match self {
            Self::Bytes(data) => Ok(data.clone()),
            Self::Spooled { file, .. } => Ok(std::fs::read(file.path())?),
        }
    }

    /// Materialize the container bytes (reads the spool back — tests and
    /// small-file conveniences; production uploads stream from the path).
    pub fn into_bytes(self) -> anyhow::Result<Vec<u8>> {
        match self {
            Self::Bytes(data) => Ok(data),
            Self::Spooled { file, .. } => Ok(std::fs::read(file.path())?),
        }
    }
}

impl std::fmt::Debug for VixOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bytes(data) => f.debug_tuple("Bytes").field(&data.len()).finish(),
            Self::Spooled { file, len } => f
                .debug_struct("Spooled")
                .field("path", &file.path())
                .field("len", len)
                .finish(),
        }
    }
}

/// The container sink a [`DocsBlobEncoder`] streams into: the puffin MAGIC
/// plus the docs blob land here first, the index blobs and footer append
/// after (see [`finish_streamed_container`]).
pub(crate) enum ContainerSink {
    Mem(Vec<u8>),
    File(tempfile::NamedTempFile),
}

impl ContainerSink {
    /// Create the sink and write the puffin MAGIC. `spool_dir = None` keeps
    /// the container in memory.
    fn create(spool_dir: Option<&std::path::Path>) -> Result<Self> {
        match spool_dir {
            None => Ok(Self::Mem(MAGIC.to_vec())),
            Some(dir) => {
                std::fs::create_dir_all(dir)
                    .map_err(|e| VixError::Writer(format!("create spool dir {dir:?}: {e}")))?;
                let mut file = tempfile::Builder::new()
                    .prefix("vix-out-")
                    .suffix(".vix.spool")
                    .tempfile_in(dir)
                    .map_err(|e| VixError::Writer(format!("create spool in {dir:?}: {e}")))?;
                use std::io::Write;
                file.write_all(&MAGIC)
                    .map_err(|e| VixError::Writer(format!("write spool magic: {e}")))?;
                Ok(Self::File(file))
            }
        }
    }
}

/// `io::Write` adapter counting the bytes that pass through — the docs
/// blob's length inside the container sink.
struct CountingWriter<W> {
    inner: W,
    written: u64,
}

impl<W: std::io::Write> std::io::Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// One message to a [`DocsBlobEncoder`] worker.
enum DocsEncodeMsg {
    Batch(RecordBatch),
    /// #51c: an already-encoded docs chunk (a vortex struct array read
    /// straight off an input file's docs blob) — valid only for encoders
    /// spawned with `docs_passthrough`; the passthrough strategy writes its
    /// non-canonical columns without recompressing them.
    Encoded(ArrayRef),
    Finish,
}

/// Streaming encoder of the `docs` blob: a dedicated worker thread owns the
/// incremental vortex writer and encodes batches AS THEY ARE PUSHED, writing
/// the blob bytes straight into the (`MAGIC`-prefixed) final container
/// buffer. The writer side therefore never holds the file's decoded rows —
/// in-flight memory is the bounded channel plus vortex's per-chunk strategy
/// buffers, instead of every stored batch until `finish` (a 10 GB-original
/// compaction merge used to keep ~10 GB of arrow batches alive through the
/// whole docs encode).
///
/// The channel is small on purpose: a slow encode backpressures the pushers
/// (the merge decode threads / the move job), keeping the pipeline bounded
/// end to end. Encode parallelism inside the worker mirrors
/// [`write_vortex_blob`] (`encode_threads` > 1 submits chunk compression to
/// the bounded process-wide CPU executor). Dropping the encoder without
/// [`Self::signal_finish`] aborts the worker on its next receive.
pub(crate) struct DocsBlobEncoder {
    tx: Option<std::sync::mpsc::SyncSender<DocsEncodeMsg>>,
    handle: Option<std::thread::JoinHandle<Result<(ContainerSink, u64)>>>,
}

impl DocsBlobEncoder {
    /// Spawn the worker. `rows_per_chunk` is the locked docs chunking
    /// (`0` keeps vortex's default — the empty-file shape); `spool_dir`
    /// spools the container to a temp file there instead of RAM.
    /// `docs_passthrough` (#51c) swaps [`docs_strategy`] for
    /// [`docs_passthrough_strategy`]: already-encoded chunks pushed via
    /// [`Self::push_encoded`] are written without recompression, arrow
    /// batches still compress as usual (sliced to `rows_per_chunk` windows
    /// here, since the passthrough strategy has no repartition step).
    /// `resident_budget` bounds that strategy's resident decoded bytes
    /// ([`crate::writer::VixWriterOptions::docs_resident_budget`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        schema: Arc<Schema>,
        rows_per_chunk: usize,
        encode_threads: usize,
        spool_dir: Option<std::path::PathBuf>,
        docs_passthrough: bool,
        docs_aligned: bool,
        fail_open: Arc<std::sync::atomic::AtomicU64>,
        resident_budget: u64,
    ) -> Result<Self> {
        let (tx, rx) = std::sync::mpsc::sync_channel(2);
        let handle = std::thread::Builder::new()
            .name("vix-docs-encode".to_string())
            .spawn(move || {
                run_docs_encoder(
                    &schema,
                    rows_per_chunk,
                    encode_threads,
                    spool_dir,
                    docs_passthrough,
                    docs_aligned,
                    fail_open,
                    resident_budget,
                    &rx,
                )
            })
            .map_err(|e| VixError::Writer(format!("spawn docs encoder thread: {e}")))?;
        Ok(Self {
            tx: Some(tx),
            handle: Some(handle),
        })
    }

    /// Queue one batch for encoding (blocks when the channel is full).
    pub(crate) fn push(&mut self, batch: RecordBatch) -> Result<()> {
        self.send(DocsEncodeMsg::Batch(batch))
    }

    /// Queue one already-encoded docs chunk (#51c). The worker rejects it
    /// unless the encoder was spawned with `docs_passthrough`.
    pub(crate) fn push_encoded(&mut self, chunk: ArrayRef) -> Result<()> {
        self.send(DocsEncodeMsg::Encoded(chunk))
    }

    fn send(&mut self, msg: DocsEncodeMsg) -> Result<()> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| VixError::Writer("docs encoder already finished".to_string()))?;
        if tx.send(msg).is_err() {
            return Err(self.take_failure());
        }
        Ok(())
    }

    /// Signal that no more batches are coming; the worker drains its queue
    /// and finalizes the vortex file while the caller keeps working (index
    /// blob encode overlaps the docs tail). Idempotent.
    pub(crate) fn signal_finish(&mut self) -> Result<()> {
        let Some(tx) = self.tx.take() else {
            return Ok(());
        };
        if tx.send(DocsEncodeMsg::Finish).is_err() {
            return Err(self.take_failure());
        }
        Ok(())
    }

    /// Wait for the worker and return the container sink holding
    /// `MAGIC` + the encoded docs blob, plus the docs blob's byte length
    /// (feed both to [`finish_streamed_container`]).
    pub(crate) fn join(mut self) -> Result<(ContainerSink, u64)> {
        self.signal_finish()?;
        match self.handle.take() {
            Some(handle) => handle
                .join()
                .map_err(|_| VixError::Writer("docs encoder thread panicked".to_string()))?,
            None => Err(VixError::Writer(
                "docs encoder result already taken".to_string(),
            )),
        }
    }

    /// The worker died before accepting a message: join it and surface its
    /// real error instead of a bare channel disconnect.
    fn take_failure(&mut self) -> VixError {
        self.tx = None;
        match self.handle.take() {
            Some(handle) => match handle.join() {
                Ok(Ok(_)) => {
                    VixError::Writer("docs encoder stopped early without an error".to_string())
                }
                Ok(Err(e)) => e,
                Err(_) => VixError::Writer("docs encoder thread panicked".to_string()),
            },
            None => VixError::Writer("docs encoder already failed".to_string()),
        }
    }
}

/// The worker body: encode received batches into a `MAGIC`-prefixed buffer.
/// Parallel writers share the process CPU executor.
#[allow(clippy::too_many_arguments)]
fn run_docs_encoder(
    schema: &Schema,
    rows_per_chunk: usize,
    encode_threads: usize,
    spool_dir: Option<std::path::PathBuf>,
    docs_passthrough: bool,
    docs_aligned: bool,
    fail_open: Arc<std::sync::atomic::AtomicU64>,
    resident_budget: u64,
    rx: &std::sync::mpsc::Receiver<DocsEncodeMsg>,
) -> Result<(ContainerSink, u64)> {
    let runtime = SingleThreadRuntime::default();
    let mut sink = ContainerSink::create(spool_dir.as_deref())?;
    let run = |sink: &mut ContainerSink, session| -> Result<u64> {
        match sink {
            ContainerSink::Mem(buf) => {
                let before = buf.len() as u64;
                encode_docs_stream(
                    &runtime,
                    session,
                    schema,
                    rows_per_chunk,
                    docs_passthrough,
                    docs_aligned,
                    Arc::clone(&fail_open),
                    resident_budget,
                    rx,
                    &mut *buf,
                )?;
                Ok(buf.len() as u64 - before)
            }
            ContainerSink::File(file) => {
                let mut counting = CountingWriter {
                    inner: std::io::BufWriter::with_capacity(1024 * 1024, file.as_file_mut()),
                    written: 0,
                };
                encode_docs_stream(
                    &runtime,
                    session,
                    schema,
                    rows_per_chunk,
                    docs_passthrough,
                    docs_aligned,
                    Arc::clone(&fail_open),
                    resident_budget,
                    rx,
                    &mut counting,
                )?;
                use std::io::Write;
                counting
                    .flush()
                    .map_err(|e| VixError::Writer(format!("flush docs spool: {e}")))?;
                Ok(counting.written)
            }
        }
    };
    let result = if encode_threads > 1 {
        let session = VortexSession::default()
            .with_handle(crate::cpu_executor::shared_vortex_execution_handle()?);
        run(&mut sink, session)
    } else {
        let session = VortexSession::default().with_handle(runtime.handle());
        run(&mut sink, session)
    };
    result.map(|docs_len| (sink, docs_len))
}

#[allow(clippy::too_many_arguments)]
fn encode_docs_stream<W: std::io::Write + Unpin + Send>(
    runtime: &SingleThreadRuntime,
    session: VortexSession,
    schema: &Schema,
    rows_per_chunk: usize,
    docs_passthrough: bool,
    docs_aligned: bool,
    fail_open: Arc<std::sync::atomic::AtomicU64>,
    resident_budget: u64,
    rx: &std::sync::mpsc::Receiver<DocsEncodeMsg>,
    sink: &mut W,
) -> Result<()> {
    let session = legacy_write_session(session)?;
    let dtype = session
        .arrow()
        .from_arrow_schema(schema)
        .map_err(|e| VixError::Writer(format!("import Vortex write schema: {e}")))?;
    // #51c: the passthrough strategy computes NO vortex file statistics —
    // computing min/max over already-encoded chunks would decode them,
    // defeating the point. Read-side consumers of the footer stats treat
    // their absence as "cannot prune" (fail-open), verified on
    // `blob_column_stats` and its callers.
    let mut options = VortexWriteOptions::new(legacy_write_session(session.clone())?);
    if docs_passthrough {
        options = options
            .with_strategy(docs_passthrough_strategy(
                fail_open,
                resident_budget,
                docs_aligned && rows_per_chunk > 0,
                &session,
            ))
            .with_file_statistics(Vec::new());
    } else {
        options = options.with_strategy(docs_strategy(rows_per_chunk, &session));
    }
    let mut writer = options.blocking(runtime).writer(&mut *sink, dtype);
    // aligned chunks: batches waiting for a full grid cell, and their rows
    let mut aligned_pending: Vec<RecordBatch> = Vec::new();
    let mut aligned_rows = 0usize;
    let mut finished = false;
    while let Ok(msg) = rx.recv() {
        match msg {
            DocsEncodeMsg::Batch(batch) => {
                if batch.num_rows() == 0 {
                    continue;
                }
                if docs_aligned && rows_per_chunk > 0 {
                    // One grid for every column: regroup the pushed batches
                    // into chunks of exactly `rows_per_chunk` rows (the
                    // grid the default strategy repartitions to); the
                    // strategy closes every column at each of them.
                    aligned_rows += batch.num_rows();
                    aligned_pending.push(batch);
                    if aligned_rows >= rows_per_chunk {
                        let whole = arrow::compute::concat_batches(
                            &aligned_pending[0].schema(),
                            aligned_pending.iter(),
                        )
                        .map_err(|e| {
                            VixError::Writer(format!(
                                "regroup docs batches for aligned chunks: {e}"
                            ))
                        })?;
                        aligned_pending.clear();
                        let mut offset = 0usize;
                        while whole.num_rows() - offset >= rows_per_chunk {
                            let part = whole.slice(offset, rows_per_chunk);
                            writer.push(session.arrow().from_arrow_record_batch(part, schema)?)?;
                            offset += rows_per_chunk;
                        }
                        aligned_rows = whole.num_rows() - offset;
                        if aligned_rows > 0 {
                            aligned_pending.push(whole.slice(offset, aligned_rows));
                        }
                    }
                } else if docs_passthrough && rows_per_chunk > 0 {
                    // the passthrough strategy has no repartition step (it
                    // would canonicalize the encoded chunks): slice arrow
                    // batches to the locked chunking here instead, so
                    // re-encoded runs keep bounded, budget-shaped chunks
                    let rows = batch.num_rows();
                    let mut offset = 0usize;
                    while offset < rows {
                        let len = rows_per_chunk.min(rows - offset);
                        let part = batch.slice(offset, len);
                        writer.push(session.arrow().from_arrow_record_batch(part, schema)?)?;
                        offset += len;
                    }
                } else {
                    writer.push(
                        session
                            .arrow()
                            .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?,
                    )?;
                }
            }
            DocsEncodeMsg::Encoded(chunk) => {
                if docs_aligned {
                    return Err(VixError::Writer(
                        "internal: an encoded docs chunk was pushed into an encoder spawned with \
                         aligned chunks — its boundaries cannot be moved onto the grid"
                            .to_string(),
                    ));
                }
                if !docs_passthrough {
                    return Err(VixError::Writer(
                        "internal: an encoded docs chunk was pushed into an encoder spawned \
                         without docs_passthrough — refusing to write it (its columns would \
                         bypass the compression pipeline unchecked)"
                            .to_string(),
                    ));
                }
                if chunk.len() == 0 {
                    continue;
                }
                writer.push(chunk)?;
            }
            DocsEncodeMsg::Finish => {
                finished = true;
                break;
            }
        }
    }
    if !finished {
        // the sender was dropped without signal_finish: the writer was
        // abandoned (an error elsewhere unwound it) — stop without paying
        // for the file finalization
        return Err(VixError::Writer(
            "docs encoder aborted: the writer was dropped before finish".to_string(),
        ));
    }
    // the last, short grid cell
    for part in aligned_pending {
        writer.push(session.arrow().from_arrow_record_batch(part, schema)?)?;
    }
    writer.finish()?;
    Ok(())
}

/// Pin every file writer and compressor to the last stable edition certified for 0.79 readers.
/// Do this before constructing a strategy: builders snapshot the allowed IDs.
fn legacy_write_session(session: VortexSession) -> Result<VortexSession> {
    use vortex::editions::{CORE_2025_10_0, EditionSessionExt, EnabledEditions};
    // Enabling core replaces only that family. Default plugins may also enable
    // newer families (for example json2026.08.0); none may leak into 0.79 files.
    session.register(EnabledEditions::default());
    session.enable_edition(CORE_2025_10_0).map_err(|e| {
        VixError::Writer(format!("enable Vortex 0.79-compatible write edition: {e}"))
    })?;
    Ok(session)
}

/// The exact array subset permitted by the pinned edition, also used by the
/// passthrough guard. No runtime-only or post-0.79 wire encoding can escape it.
static LEGACY_ARRAY_ENCODINGS: std::sync::LazyLock<
    std::collections::HashSet<vortex::session::registry::Id>,
> = std::sync::LazyLock::new(|| {
    use vortex::editions::{
        CORE_2025_05_0, CORE_2025_06_0, CORE_2025_10_0, ComponentKind, EDITION_DECLARATIONS,
    };
    EDITION_DECLARATIONS
        .iter()
        .filter(|d| [CORE_2025_05_0, CORE_2025_06_0, CORE_2025_10_0].contains(&d.edition.id))
        .flat_map(|d| d.added.iter())
        .filter(|m| m.kind == ComponentKind::Array)
        .map(|m| m.component.component_id())
        .collect()
});

/// The default compressed write strategy (BtrBlocks pipeline).
/// `row_block_size == 0` keeps vortex's default. Retained as the legacy
/// docs-compression baseline for tests comparing [`docs_strategy`]'s compact
/// encodings and verifying stored-source round trips.
#[cfg_attr(not(test), expect(dead_code))]
pub(crate) fn compressed_strategy(row_block_size: usize) -> Result<Arc<dyn LayoutStrategy>> {
    let session = legacy_write_session(VortexSession::default())?;
    let mut builder = WriteStrategyBuilder::from_session(&session)
        .with_flat_strategy(Arc::new(BufferBoundedFlatStrategy::default()));
    if row_block_size > 0 {
        builder = builder.with_row_block_size(row_block_size);
    }
    Ok(builder.build())
}

/// The write strategy of the `docs` blob: the BtrBlocks pipeline
/// with the *compact* schemes added to the per-column sampler — zstd for
/// string/binary columns, pco for numerics (`BtrBlocksCompressorBuilder::
/// with_compact`, vortex's "zstd" default feature).
///
/// The docs blob is dominated by `_source` (and, when stored, `_original`):
/// ~KB-scale JSON text per row that the default string schemes barely touch
/// (FSST landed at ~1.6x on the benchmark pilot vs ~15x for parquet+zstd).
/// The sampler keeps zstd only where it wins, so low-cardinality
/// column-store fields still take their dictionary/RLE encodings.
///
/// `row_block_size` is the writer-computed rows-per-chunk
/// ([`crate::VixWriterOptions::docs_chunk_bytes`] over the average row's
/// bytes): each chunk is the decompression unit of a matched-row point
/// read, so it is capped by a byte budget instead of following the data
/// file's row-group size (128Ki rows would make every point read decode a
/// multi-hundred-MB chunk). `0` keeps vortex's default.
pub(crate) fn docs_strategy(
    row_block_size: usize,
    session: &VortexSession,
) -> Arc<dyn LayoutStrategy> {
    let mut builder = WriteStrategyBuilder::from_session(session)
        .with_flat_strategy(Arc::new(crate::docs_finish::DocsFinishStrategy))
        .with_btrblocks_builder(BtrBlocksCompressorBuilder::from_session(session).with_compact());
    if row_block_size > 0 {
        builder = builder.with_row_block_size(row_block_size);
    }
    builder.build()
}

/// Whether `chunk`'s WHOLE encoding tree is decoded-family — canonical /
/// arrow-sourced / trivially-recompressible nodes only. Such a chunk is
/// fresh data (an arrow batch converted via `from_arrow`, or a canonicalized
/// column) and must be COMPRESSED by [`docs_passthrough_strategy`]; a chunk
/// carrying any compressed encoding (fsst/zstd/pco/dict/fastlanes/...) came
/// off an input file and passes through unchanged.
///
/// Note `is_canonical()` alone is NOT the right test: `from_arrow` produces
/// `vortex.varbin` for strings, which is not canonical (canonical is
/// varbinview) — treating it as passthrough would store the merged
/// `_source` text UNCOMPRESSED (caught by the #51c probe).
#[cfg_attr(not(test), expect(dead_code))]
pub(crate) fn is_decoded_family(chunk: &ArrayRef) -> bool {
    chunk
        .depth_first_traversal()
        .all(|node| is_decoded_node(&node))
}

/// M25: whether the ROOT node alone is decoded-family. A chunk whose root is
/// decoded but whose tree carries an encoded descendant is NOT "off an input
/// file" — it is a freshly DECODED window still borrowing encoded buffers.
/// The shape in the wild: canonicalizing a sliced dict-layout window yields
/// `varbinview(views raw) -> dict(values)` — a raw 16 B/row views buffer
/// over the (tiny) dictionary. Treating that as "encoded, copy verbatim"
/// stored the raw views buffer per column window: a 2,000-column heal merge
/// wrote 15.6x its input bytes (measured: 7,034 MiB docs from 450 MiB of
/// inputs, ~88 KiB/leaf of inline views at entropy 0.5 bits/B). Such chunks
/// must take the COMPRESS branch — the cascade's own canonicalize+compact
/// entry collapses the borrowed buffers first, so the result is exactly what
/// the decode path would store.
pub(crate) fn is_decoded_root(chunk: &ArrayRef) -> bool {
    is_decoded_node(chunk)
}

/// The decoded-family node set shared by [`is_decoded_family`] (whole tree)
/// and [`is_decoded_root`] (root only).
fn is_decoded_node(node: &ArrayRef) -> bool {
    use vortex::array::arrays::{
        Bool, Constant, Decimal, Extension, FixedSizeList, List, ListView, Masked, Null, Primitive,
        Struct, VarBin, VarBinView, Variant,
    };
    node.is::<Null>()
        || node.is::<Bool>()
        || node.is::<Primitive>()
        || node.is::<Decimal>()
        || node.is::<VarBin>()
        || node.is::<VarBinView>()
        || node.is::<List>()
        || node.is::<ListView>()
        || node.is::<FixedSizeList>()
        || node.is::<Struct>()
        || node.is::<Extension>()
        || node.is::<Variant>()
        || node.is::<Masked>()
        || node.is::<Constant>()
}

/// #51c write strategy of the `docs` blob for PASSTHROUGH merges: split the
/// struct into columns and write each column chunk as ONE compressed flat
/// leaf — no repartition, no zoned stats, no dict probe, because every one
/// of those steps CANONICALIZES the stream (verified against vortex-layout
/// 0.79: `RepartitionStrategy` executes each emitted block to `Canonical`),
/// which would decode + recompress the very chunks the passthrough exists
/// to copy.
///
/// The compressor plugin decides per column chunk: decoded-family chunks
/// (arrow batches from re-encoded runs, slice-guard canonicalizations) go
/// through the same BtrBlocks compact pipeline [`docs_strategy`] uses;
/// chunks that already carry a compressed encoding (read straight off an
/// input file) are written as-is. `.with_stats(&[])` skips the
/// pre-compression chunk statistics pass — computing them on encoded chunks
/// would decode them; per-chunk pruning stats are therefore absent (readers
/// fail open) while the o2-level `zone_map` property keeps the `_timestamp`
/// fast paths.
///
/// M18 STRUCTURAL fail-open: before an encoded column chunk is passed
/// through verbatim, its whole tree is checked against the vortex file
/// writer's own allowed-encoding set ([`is_ctx_serializable`]). A chunk
/// carrying any runtime-only node the write context cannot intern
/// (`vortex.slice`, `vortex.shared`, anything future) is canonicalized and
/// recompressed RIGHT HERE — one column chunk, same rows at the same
/// positions, counted in `fail_open` — instead of erroring the whole docs
/// encode and restarting the merge (the prod ".110 vortex.slice not
/// permitted by ctx" shape). The whole-merge restart remains only for
/// errors this guard cannot express (IO, dtype, run bookkeeping).
///
/// M6: the per-field routing is [`crate::clustered::ClusteredDocsStrategy`]
/// instead of `TableStrategy` — physically the file is written in
/// column-major STRIPES and consecutive decoded-family chunks of a column
/// coalesce into coarse chunks, fixing the M5 ranged-read regressions
/// (projected scans fetched the whole interleaved blob; needle selections
/// paid one round trip per chunk). See the `clustered` module docs.
pub(crate) fn docs_passthrough_strategy(
    fail_open: Arc<std::sync::atomic::AtomicU64>,
    resident_budget: u64,
    aligned_chunks: bool,
    session: &VortexSession,
) -> Arc<dyn LayoutStrategy> {
    use vortex::array::ExecutionCtx;
    let compressor = BtrBlocksCompressorBuilder::from_session(session)
        .with_compact()
        .build();
    let write_session = session.clone();
    let compress_or_pass = move |chunk: &ArrayRef, ctx: &mut ExecutionCtx| {
        compress_or_pass_docs(chunk, &compressor, ctx, &write_session, &fail_open)
    };
    let strategy = crate::clustered::ClusteredDocsStrategy::new(compress_or_pass)
        .with_aligned_chunks(aligned_chunks);
    Arc::new(if resident_budget > 0 {
        // the in-flight admission is half the pending budget (one merge's
        // docs writer holds about 1.5x the knob)
        strategy.with_resident_budgets(resident_budget, (resident_budget / 2).max(1))
    } else {
        strategy
    })
}

pub(crate) fn compress_or_pass_docs(
    chunk: &ArrayRef,
    compressor: &vortex::compressor::BtrBlocksCompressor,
    ctx: &mut vortex::array::ExecutionCtx,
    write_session: &VortexSession,
    fail_open: &std::sync::atomic::AtomicU64,
) -> vortex::error::VortexResult<ArrayRef> {
    use vortex::array::{Canonical, IntoArray};
    // M25: a decoded-family ROOT takes the compress branch even when
    // encoded descendants ride below (see [`is_decoded_root`]) — the
    // cascade's canonicalize+compact entry collapses the borrowed
    // buffers, exactly what the decode path stores. Only chunks whose
    // ROOT is an encoded form (dict/fsst/zstd/...) came off an input
    // file verbatim and copy as-is.
    if is_decoded_root(chunk) {
        let compact = crate::docs_compression::compact_strings(chunk, ctx)?;
        let compressed = compressor.compress(&compact, ctx)?;
        return crate::docs_compression::finish_strings(compressed, compressor, ctx);
    }
    // A dict-layout reader may reconstruct more buffers than ONE flat
    // message can address, even though every encoding is allowed.
    if is_ctx_serializable(chunk) && fits_flat_buffer_limit(chunk, write_session) {
        return Ok(chunk.clone());
    }
    // M18 per-chunk fail-open (counts at info in the merge summary,
    // detail at debug — hot path)
    fail_open.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    log::debug!(
        "vix docs passthrough: column chunk ({} rows) has an unsupported encoding {:?} \
         or exceeds the flat buffer limit; canonicalizing + re-encoding (fail-open)",
        chunk.len(),
        first_unserializable_id(chunk)
    );
    let canonical = chunk.clone().execute::<Canonical>(ctx)?.into_array();
    let compact = crate::docs_compression::compact_strings(&canonical, ctx)?;
    let compressed = compressor.compress(&compact, ctx)?;
    crate::docs_compression::finish_strings(compressed, compressor, ctx)
}

/// M18: whether every node of `array`'s tree carries an encoding the vortex
/// FILE WRITER can serialize — membership in [`LEGACY_ARRAY_ENCODINGS`],
/// the exact id set the writer pre-seeds its `ArrayContext` with (its
/// registry restriction can only be wider: every allowed id is registered).
/// Runtime-only execution nodes (`vortex.slice`, `vortex.shared`,
/// `vortex.filter`, ...) are outside the set and fail the writer's intern
/// with "Array encoding <id> not permitted by ctx".
pub(crate) fn is_ctx_serializable(array: &ArrayRef) -> bool {
    array
        .depth_first_traversal()
        .all(|node| LEGACY_ARRAY_ENCODINGS.contains(&node.encoding_id()))
}

/// The first non-serializable encoding id under `array` (diagnostics).
fn first_unserializable_id(array: &ArrayRef) -> Option<vortex::session::registry::Id> {
    array
        .depth_first_traversal()
        .map(|node| node.encoding_id())
        .find(|id| !LEGACY_ARRAY_ENCODINGS.contains(id))
}

/// Whether any node of `array`'s tree is a `vortex.shared` wrapper.
pub(crate) fn contains_shared(array: &ArrayRef) -> bool {
    use vortex::layout::arrays::shared::Shared;
    array
        .depth_first_traversal()
        .any(|node| node.is::<Shared>())
}

/// M12 (prod "vortex.shared not permitted by ctx"): strip the RUNTIME
/// `vortex.shared` wrappers off a stored chunk before the verbatim copy.
///
/// The dict LAYOUT reader (vortex-layout 0.79 `DictReader::values_array`)
/// wraps the values child of every yielded `dict(codes, values)` chunk in a
/// `SharedArray` — a lazy execution cache with NO serialize impl (its vtable
/// bails "Shared array is not serializable", and its id is not in the write
/// registry, hence "not permitted by ctx"). Dict layouts are written by the
/// FIRST-ENCODE strategy ([`docs_strategy`] → vortex's default
/// `WriteStrategyBuilder`, which dict-probes columns); the passthrough
/// strategy below never writes them. Multi-chunk dict fields escape the
/// error today only because their shared values buffers trip the slice
/// guard's overlap sweep into canonicalizing; a SINGLE-chunk dict field has
/// no adjacent chunk to overlap and reached the writer with the wrapper
/// intact — every prod heal-passthrough failure was this shape.
///
/// The wrapper is transparent (`Shared::validate` pins the source's dtype +
/// len), so replacing each `Shared` node with its SOURCE array — the stored
/// encoded values, never the canonical cache — preserves the stored form
/// exactly. `None` = a `Shared` sits under a parent this rewrite cannot
/// rebuild (only dict parents are known to produce it); the caller then
/// canonicalizes that field — fail-open to the recompress path, never a
/// failed merge.
pub(crate) fn unwrap_shared(array: &ArrayRef) -> Option<ArrayRef> {
    use vortex::array::{
        IntoArray,
        arrays::{
            Dict, DictArray,
            dict::{DictArrayExt, DictArraySlotsExt},
        },
    };
    if !contains_shared(array) {
        return Some(array.clone());
    }
    if let Some(shared) = array.as_typed::<Shared>() {
        return unwrap_shared(shared.source());
    }
    if let Some(dict) = array.as_typed::<Dict>() {
        let all_referenced = dict.has_all_values_referenced();
        let codes = unwrap_shared(dict.codes())?;
        let values = unwrap_shared(dict.values())?;
        // SAFETY: this rebuilds an ALREADY-VALIDATED dict with the same
        // logical children — `Shared::validate` guarantees the unwrapped
        // source has the wrapper's dtype and length, so the code-bounds and
        // nullability invariants `try_new` would re-check carry over
        // verbatim; `all_values_referenced` is copied from the array that
        // asserted it at encode time.
        let rebuilt = unsafe {
            DictArray::new_unchecked(codes, values).set_all_values_referenced(all_referenced)
        };
        return Some(rebuilt.into_array());
    }
    None
}

/// M18: per-column STORED-LEAF row boundaries of a docs blob, from the
/// layout tree (footer metadata only — no data reads). Element `i` is the
/// sorted, deduped boundary set of top-level field `i` in dtype order,
/// always containing `0` and the file row count.
///
/// The walk is layout-kind-agnostic — it relies only on the
/// [`vortex::layout::LayoutChildType`] contract: `Chunk` children carry
/// their relative row offset (chunked layouts), `Transparent` children keep
/// their parent's rows (zoned data child, dict codes), `Auxiliary` children
/// carry no row semantics (zone maps, dict values) and are skipped. A node
/// with no row-bearing children is a leaf: one stored chunk spanning its
/// row count. Any shape outside this contract (a nested struct column, two
/// transparent children, a child read error) returns `None` — the caller
/// FAILS CLOSED by treating every window of every column as sliced
/// (canonicalize + recompress: always correct, never a wrong copy).
fn column_leaf_boundaries(vxf: &VortexFile) -> Option<Vec<Vec<u64>>> {
    use vortex::layout::LayoutChildType;

    fn collect(layout: &vortex::layout::LayoutRef, base: u64, out: &mut Vec<u64>) -> bool {
        let types: Vec<_> = (0..layout.nslots()).map(|i| layout.slot_type(i)).collect();
        let mut row_children: Vec<(u64, vortex::layout::LayoutRef)> = Vec::new();
        let mut transparent = 0usize;
        for (index, ty) in types.iter().enumerate() {
            let Some(ty) = ty else { continue };
            let child_base = match ty {
                LayoutChildType::Chunk((_, offset)) => base + offset,
                LayoutChildType::Transparent(_) => {
                    transparent += 1;
                    base
                }
                LayoutChildType::Auxiliary(_) => continue,
                // a nested struct column is not a docs-blob shape
                LayoutChildType::Field(_) => return false,
            };
            let Ok(Some(child)) = layout.slot(index) else {
                return false;
            };
            row_children.push((child_base, child));
        }
        // exactly one transparent child may stand for the parent's rows;
        // mixing it with chunk children (or doubling it) is ambiguous
        if transparent > 1 || (transparent == 1 && row_children.len() > 1) {
            return false;
        }
        if row_children.is_empty() {
            out.push(base);
            out.push(base + layout.row_count());
            return true;
        }
        row_children
            .into_iter()
            .all(|(child_base, child)| collect(&child, child_base, out))
    }

    let root = vxf.footer().layout().clone();
    let types: Vec<_> = (0..root.nslots()).map(|i| root.slot_type(i)).collect();
    let mut out: Vec<Vec<u64>> = Vec::with_capacity(types.len());
    for (index, ty) in types.iter().enumerate() {
        let Some(ty) = ty else { continue };
        if !matches!(ty, LayoutChildType::Field(_)) {
            return None;
        }
        let child = root.slot(index).ok()??;
        let mut bounds = vec![0u64];
        if !collect(&child, 0, &mut bounds) {
            return None;
        }
        bounds.sort_unstable();
        bounds.dedup();
        out.push(bounds);
    }
    Some(out)
}

/// #51c encoded-chunk scan of a docs blob: iterate the file's chunks with NO
/// projection, filter, selection or limit — nothing canonicalizes — and hand
/// each struct chunk to `on_chunk` with its row count, in row order.
/// Returns the number of column-windows the slice guard canonicalized.
///
/// SLICE GUARD (correctness, not tuning — M18 rewrite): the scan splits at
/// the union of every column's chunk boundaries (plus vortex's artificial
/// ~100K-row subdivisions of wide spans), so a column whose stored chunks
/// are coarser than the split grid arrives as SLICES of one stored chunk.
/// A sliced form does NOT survive a serialize round-trip:
///
/// - encodings WITHOUT a metadata slice rule keep a runtime `vortex.slice` wrapper (`vortex.runend`
///   / `vortex.fastlanes.rle` register only execute-time slice kernels), which the file writer's
///   context cannot intern — "Array encoding vortex.slice not permitted by ctx", the prod .110
///   failure;
/// - encodings WITH a metadata rule reduce to offset-bearing forms whose serialize silently DROPS
///   the offset — the M18 probe measured a sliced `vortex.zigzag` column re-reading 96% wrong rows
///   after a verbatim copy (the M5-era pco probe was the same class).
///
/// Detection is therefore DETERMINISTIC, not heuristic: a field's window is
/// copied verbatim only when both window edges lie on that column's OWN
/// stored-leaf boundaries ([`column_leaf_boundaries`]); every other window
/// is canonicalized here and recompressed by the writer's passthrough
/// compressor — the exact work the decode path does for every column. The
/// previous buffer-overlap sweep is gone: it keyed on pointer identity of
/// shared buffers, which per-window re-decodes (fresh segment fetches,
/// alignment copies) silently break — the M18 probes showed it blind on
/// both mem and ranged sources.
///
/// M12's `unwrap_shared` still runs on ALIGNED chunks (the dict layout
/// reader Shared-wraps values on unsliced chunks too), and a final
/// [`is_ctx_serializable`] check backstops both guards: any remaining
/// non-writable node canonicalizes its column instead of reaching the
/// writer.
pub(crate) fn scan_blob_encoded_chunks(
    blob: &BlobHandle,
    on_chunk: &mut dyn FnMut(ArrayRef, usize) -> Result<()>,
) -> Result<u64> {
    use vortex::array::{
        IntoArray,
        arrays::{
            Struct, StructArray,
            struct_::{StructArrayExt, StructArraySlotsExt},
        },
        validity::Validity,
    };

    // This copy-to-writer visitor can export native arrays (including lazy
    // dtype/session state), so it is not part of the Arrow-read template scope.
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let boundaries = column_leaf_boundaries(&vxf);
    if boundaries.is_none() {
        log::debug!(
            "vix docs chunk scan: layout tree outside the known docs shapes — slice guard \
             fails closed (every column window canonicalizes + recompresses)"
        );
    }
    let scan = vxf.scan()?;

    let mut offset: u64 = 0;
    let mut canonicalized: u64 = 0;
    for array in scan.into_array_iter(&runtime)? {
        let array = array?;
        if array.len() == 0 {
            continue;
        }
        let sa = array
            .as_typed::<Struct>()
            .ok_or_else(|| {
                VixError::Malformed("docs scan did not produce struct chunks".to_string())
            })?
            .clone();
        let len = array.len();
        let (window_start, window_end) = (offset, offset + len as u64);
        offset = window_end;
        let names = sa.names().clone();
        let mut fields: Vec<ArrayRef> = sa.fields().to_vec();
        if let Some(bounds) = &boundaries
            && bounds.len() != fields.len()
        {
            return Err(VixError::Malformed(format!(
                "docs scan chunks carry {} fields but the layout tree has {} columns",
                fields.len(),
                bounds.len()
            )));
        }
        let mut marks = vec![false; fields.len()];
        let mut rewrote = false;
        for (index, field) in fields.iter_mut().enumerate() {
            // (1) deterministic slice guard: verbatim only on a whole
            // stored leaf of THIS column
            let aligned = boundaries.as_ref().is_some_and(|bounds| {
                bounds[index].binary_search(&window_start).is_ok()
                    && bounds[index].binary_search(&window_end).is_ok()
            });
            if !aligned {
                marks[index] = true;
                canonicalized += 1;
                continue;
            }
            // (2) M12 serializability guard (see `unwrap_shared`): strip the
            // dict layout reader's runtime `vortex.shared` wrappers so the
            // stored form survives the verbatim re-serialize; a Shared node
            // the rewrite cannot reach canonicalizes the field instead.
            if contains_shared(field) {
                match unwrap_shared(field) {
                    Some(clean) => {
                        *field = clean;
                        rewrote = true;
                    }
                    None => {
                        log::debug!(
                            "vix docs chunk scan: column {:?} carries a non-serializable \
                             vortex.shared node under an unknown parent encoding; \
                             canonicalizing that column (recompress) instead of copying",
                            names[index]
                        );
                        marks[index] = true;
                        canonicalized += 1;
                        continue;
                    }
                }
            }
            // (3) backstop: encoding AND recursive wire-buffer addressability.
            if !is_ctx_serializable(field) || !fits_flat_buffer_limit(field, &session) {
                log::debug!(
                    "vix docs chunk scan: column {:?} has an unsupported encoding {:?} or \
                     exceeds the flat buffer limit; canonicalizing that column (recompress)",
                    names[index],
                    first_unserializable_id(field)
                );
                marks[index] = true;
                canonicalized += 1;
            }
        }
        if !rewrote && !marks.iter().any(|&m| m) {
            on_chunk(array, len)?;
            continue;
        }
        // Keep queued windows encoded. The clustered writer resolves one
        // marked column at a time, before its original accounting snapshot.
        let resolved: std::result::Result<Vec<ArrayRef>, VixError> = fields
            .into_iter()
            .enumerate()
            .map(|(index, field)| {
                if marks[index] {
                    crate::deferred_canonical::DeferredCanonical::wrap(field).map_err(|e| {
                        VixError::Malformed(format!(
                            "defer sliced docs column {:?}: {e}",
                            names[index]
                        ))
                    })
                } else {
                    Ok(field)
                }
            })
            .collect();
        let rebuilt = StructArray::try_new(names, resolved?, len, Validity::NonNullable)
            .map_err(|e| VixError::Malformed(format!("rebuild docs chunk: {e}")))?
            .into_array();
        on_chunk(rebuilt, len)?;
    }
    Ok(canonicalized)
}

/// The write strategy for the `terms` blob: split the struct into columns and
/// keep every pushed chunk as its own flat, uncompressed leaf.
///
/// The default vortex pipeline repartitions and coalesces chunks toward
/// ~1 MiB segments, which would defeat the point-read budget for postings.
/// Here the *writer* sizes the pushed row blocks (cumulative postings bytes
/// ≈ `postings_chunk_bytes`) and this strategy never merges or re-splits
/// them, so fetching the postings of one ordinal decodes one bounded chunk.
/// Postings are already delta+bitpacked, so skipping BtrBlocks compression
/// costs little; `doc_count` chunks mirror the postings row blocks.
pub(crate) fn addressable_strategy() -> Arc<dyn LayoutStrategy> {
    Arc::new(TableStrategy::new(
        Arc::new(CollectStrategy::new(BufferBoundedFlatStrategy::default())),
        Arc::new(ChunkedLayoutStrategy::new(
            BufferBoundedFlatStrategy::default(),
        )),
    ))
}

/// Write `batches` (all matching `schema`; empty ones are skipped) as an
/// in-memory Vortex file, one pushed chunk per batch.
///
/// `encode_threads > 1` runs chunk encoding/compression on the process-wide
/// VIX CPU executor (Vortex's layout writers spawn one CPU task per chunk
/// onto the session handle); `0`/`1` keeps everything on the calling thread.
/// The caller thread only pumps chunks and collects buffers either way, so
/// the produced bytes are identical.
pub(crate) fn write_vortex_blob(
    schema: &Schema,
    batches: &[RecordBatch],
    strategy: Arc<dyn LayoutStrategy>,
    encode_threads: usize,
) -> Result<Vec<u8>> {
    let runtime = SingleThreadRuntime::default();
    if encode_threads > 1 {
        let session = VortexSession::default()
            .with_handle(crate::cpu_executor::shared_vortex_execution_handle()?);
        write_vortex_blob_inner(&runtime, session, schema, batches, strategy)
    } else {
        let session = VortexSession::default().with_handle(runtime.handle());
        write_vortex_blob_inner(&runtime, session, schema, batches, strategy)
    }
}

/// Incremental writer of the `terms` blob into an UNLINKED spool file:
/// byte-identical to `write_vortex_blob(schema, batches,
/// addressable_strategy(), _)` over the same pushed batch sequence (same
/// pushes, same strategy, and the addressable strategy's flat uncompressed
/// leaves make the bytes thread-count independent), but batches stream
/// through a worker thread instead of accumulating until the k-way term
/// merge finishes — the producer never holds more than the bounded channel.
/// Mirrors [`DocsBlobEncoder`]'s worker/channel shape.
pub(crate) struct TermsBlobSpooler {
    tx: Option<std::sync::mpsc::SyncSender<RecordBatch>>,
    handle: Option<std::thread::JoinHandle<Result<BlobPart>>>,
    abort: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl TermsBlobSpooler {
    pub(crate) fn spawn(spool_dir: &std::path::Path, schema: SchemaRef) -> Result<Self> {
        std::fs::create_dir_all(spool_dir)
            .map_err(|e| VixError::Writer(format!("create terms spool dir {spool_dir:?}: {e}")))?;
        // unlinked temp file: freed by the OS on drop/crash, nothing to sweep
        let mut file = tempfile::tempfile_in(spool_dir)
            .map_err(|e| VixError::Writer(format!("create terms spool in {spool_dir:?}: {e}")))?;
        let sink = file
            .try_clone()
            .map_err(|e| VixError::Writer(format!("clone terms spool handle: {e}")))?;
        let (tx, rx) = std::sync::mpsc::sync_channel::<RecordBatch>(2);
        let abort = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_abort = std::sync::Arc::clone(&abort);
        let handle = std::thread::Builder::new()
            .name("vix-terms-spool".to_string())
            .spawn(move || -> Result<BlobPart> {
                let runtime = SingleThreadRuntime::default();
                let session = VortexSession::default().with_handle(runtime.handle());
                let dtype = session
                    .arrow()
                    .from_arrow_schema(schema.as_ref())
                    .map_err(|e| VixError::Writer(format!("import terms spool schema: {e}")))?;
                let mut writer = VortexWriteOptions::new(legacy_write_session(session.clone())?)
                    .with_strategy(addressable_strategy())
                    .blocking(&runtime)
                    .writer(std::io::BufWriter::with_capacity(1024 * 1024, sink), dtype);
                while let Ok(batch) = rx.recv() {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    writer.push(
                        session
                            .arrow()
                            .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?,
                    )?;
                }
                if worker_abort.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(VixError::Writer("terms spool aborted".to_string()));
                }
                // Normal close: every batch is in, so finalize the blob.
                // Abort returns above and drops the unlinked spool without
                // paying the final encode/footer work.
                writer.finish()?;
                use std::io::Seek;
                let len = file
                    .metadata()
                    .map_err(|e| VixError::Writer(format!("stat terms spool: {e}")))?
                    .len();
                file.seek(std::io::SeekFrom::Start(0))
                    .map_err(|e| VixError::Writer(format!("rewind terms spool: {e}")))?;
                Ok(BlobPart::Spooled { file, len })
            })
            .map_err(|e| VixError::Writer(format!("spawn terms spool thread: {e}")))?;
        Ok(Self {
            tx: Some(tx),
            handle: Some(handle),
            abort,
        })
    }

    /// Queue one closed term batch (blocks when the channel is full — the
    /// spool write backpressures the k-way merge).
    pub(crate) fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| VixError::Writer("terms spooler already finished".to_string()))?;
        if tx.send(batch).is_err() {
            return Err(self.take_failure());
        }
        Ok(())
    }

    /// Close the input and collect the finished blob (cursor at byte 0).
    pub(crate) fn finish(mut self) -> Result<BlobPart> {
        drop(self.tx.take());
        match self.handle.take() {
            Some(handle) => handle
                .join()
                .map_err(|_| VixError::Writer("terms spool thread panicked".to_string()))?,
            None => Err(VixError::Writer(
                "terms spool result already taken".to_string(),
            )),
        }
    }

    /// The worker died before accepting a batch: surface its real error.
    fn take_failure(&mut self) -> VixError {
        self.tx = None;
        match self.handle.take() {
            Some(handle) => match handle.join() {
                Ok(Ok(_)) => {
                    VixError::Writer("terms spooler stopped early without an error".to_string())
                }
                Ok(Err(e)) => e,
                Err(_) => VixError::Writer("terms spool thread panicked".to_string()),
            },
            None => VixError::Writer("terms spooler already failed".to_string()),
        }
    }
}

impl Drop for TermsBlobSpooler {
    fn drop(&mut self) {
        self.abort.store(true, std::sync::atomic::Ordering::Release);
        drop(self.tx.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn write_vortex_blob_inner(
    runtime: &SingleThreadRuntime,
    session: VortexSession,
    schema: &Schema,
    batches: &[RecordBatch],
    strategy: Arc<dyn LayoutStrategy>,
) -> Result<Vec<u8>> {
    let session = legacy_write_session(session)?;
    let dtype = session
        .arrow()
        .from_arrow_schema(schema)
        .map_err(|e| VixError::Writer(format!("import Vortex write schema: {e}")))?;
    let mut buf = Vec::new();
    let mut writer = VortexWriteOptions::new(legacy_write_session(session.clone())?)
        .with_strategy(strategy)
        .blocking(runtime)
        .writer(&mut buf, dtype);
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        writer.push(
            session
                .arrow()
                .from_arrow_record_batch(batch.clone(), schema)?,
        )?;
    }
    writer.finish()?;
    Ok(buf)
}

// Retain at most four native footers and 32 MiB of their existing admission
// envelopes. Oversized/full memos simply bypass retention; no eviction policy,
// heap-backed directory, IO owner or runtime survives a scan.
const NATIVE_FOOTER_MEMO_ENTRIES: usize = 4;
const NATIVE_FOOTER_MEMO_BYTES: usize = 32 * 1024 * 1024;

struct NativeSchemaFooter {
    footer: vortex::file::Footer,
    identity: crate::source::FooterIdentity,
    source: std::sync::Weak<dyn VixRangeSource>,
    range: std::ops::Range<u64>,
    _pending: crate::reader::PendingMemory,
}

struct NativeFooterMemo {
    entries: [Option<Rc<NativeSchemaFooter>>; NATIVE_FOOTER_MEMO_ENTRIES],
}

impl Default for NativeFooterMemo {
    fn default() -> Self {
        Self::new()
    }
}

impl NativeFooterMemo {
    const fn new() -> Self {
        Self {
            entries: [const { None }; NATIVE_FOOTER_MEMO_ENTRIES],
        }
    }

    fn get(&self, ranged: &RangedBlob) -> Option<Rc<NativeSchemaFooter>> {
        self.entries
            .iter()
            .flatten()
            .find(|entry| {
                ranged.has_footer_identity(&entry.identity)
                    && ranged.range == entry.range
                    && std::ptr::eq(Arc::as_ptr(&ranged.source), entry.source.as_ptr())
            })
            .cloned()
    }

    fn can_insert(&self, bytes: usize) -> bool {
        let retained: usize = self
            .entries
            .iter()
            .flatten()
            .map(|entry| entry._pending.bytes())
            .sum();
        self.entries.iter().any(Option::is_none)
            && bytes <= NATIVE_FOOTER_MEMO_BYTES.saturating_sub(retained)
    }

    fn insert(&mut self, footer: Rc<NativeSchemaFooter>) {
        if self.can_insert(footer._pending.bytes())
            && let Some(slot) = self.entries.iter_mut().find(|slot| slot.is_none())
        {
            *slot = Some(footer);
        }
    }

    fn take_other_reader(&mut self, memory: &Arc<crate::reader::ReaderMemory>) -> Option<Self> {
        self.entries
            .iter()
            .flatten()
            .any(|entry| !entry._pending.belongs_to(memory))
            .then(|| std::mem::take(self))
    }
}

/// Native file plus opening/layout workspace. Drop the native owners before
/// releasing their pending reservation; streamed chunks never enter it.
pub(crate) struct OpenedBlob {
    file: VortexFile,
    // Schema publication returns the opened file; keep its weak-handle runtime
    // and setup admission alive until that file is dropped too.
    _runtime: Option<SingleThreadRuntime>,
    _pending: Option<crate::reader::PendingMemory>,
    _schema_footer: Option<Rc<NativeSchemaFooter>>,
    _setup: Option<NativeReadSetup>,
}

impl std::ops::Deref for OpenedBlob {
    type Target = VortexFile;
    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

pub(crate) fn open_blob(
    runtime: &SingleThreadRuntime,
    session: &VortexSession,
    blob: &BlobHandle,
) -> Result<OpenedBlob> {
    open_blob_inner(runtime, session, blob, None)
}

fn open_blob_inner(
    runtime: &SingleThreadRuntime,
    session: &VortexSession,
    blob: &BlobHandle,
    metadata_session: Option<VortexSession>,
) -> Result<OpenedBlob> {
    crate::check_read_cancelled()?;
    let cached = if let BlobHandle::Ranged(ranged) = blob {
        // Switching reader trackers ends the previous reader's memo. Drop outside
        // TLS borrows, before admission on the new reader can call user code.
        let memory = ranged.reader_memory();
        drop(NATIVE_FOOTERS.with(|memo| memo.borrow_mut().take_other_reader(&memory)));
        NATIVE_FOOTERS.with(|memo| memo.borrow().get(ranged))
    } else {
        None
    };
    if let (Some(cached), BlobHandle::Ranged(ranged)) = (cached, blob) {
        let _recheck = ranged.reader_memory().reserve(0)?;
        let file = runtime.block_on(
            session
                .open_options()
                .with_footer(cached.footer.clone())
                .with_file_size(ranged.len())
                .open_read(ranged.read_at()),
        )?;
        return Ok(OpenedBlob {
            file,
            _runtime: None,
            _pending: None,
            _schema_footer: Some(cached),
            _setup: None,
        });
    }
    // Lazy layout children may outlive this scan. Only a registries-only session
    // may be retained: never capture the scan's runtime, IO or MemorySession.
    let metadata_session = metadata_session.or_else(|| {
        crate::source::current_read_operation().and_then(|_| {
            NATIVE_READ_REGISTRIES.with(|slot| slot.borrow().as_ref().map(|r| r.session()))
        })
    });
    match blob {
        BlobHandle::Mem(bytes) => {
            if crate::source::current_read_operation().is_none() {
                return Ok(OpenedBlob {
                    file: session.open_options().open_buffer(bytes.clone())?,
                    _runtime: None,
                    _setup: None,
                    _pending: None,
                    _schema_footer: None,
                });
            }
            // Resolve metadata over bounded suffix reads, then retain the
            // synchronous zero-copy segment source for the actual data scan.
            // open_buffer alone hides its footer allocations from admission.
            let source = Arc::new(crate::source::BytesRangeSource {
                name: String::new(),
                data: bytes.clone(),
            });
            let ranged = RangedBlob::new(source, 0..bytes.len() as u64);
            let (read, opening) = ranged.opening_read_at();
            let temporary = runtime.block_on(
                session
                    .open_options()
                    // One 256 KiB suffix read instead of the postscript
                    // window + a NeedMoreData prefix follow-up (two
                    // sequential reads on prod-sized blobs); once an open
                    // retained this blob's footer, exactly the RETAINED
                    // window, which it then serves in full — zero fetches.
                    .with_initial_read_size(
                        usize::try_from(ranged.footer_initial_read_bytes())
                            .expect("footer window fits usize"),
                    )
                    .with_file_size(bytes.len() as u64)
                    .open_read(read),
            )?;
            let pending = opening.finish();
            let footer = temporary.footer().clone();
            drop(temporary);
            let file = session
                .open_options()
                .with_footer(footer)
                .open_buffer(bytes.clone())?;
            Ok(OpenedBlob {
                file,
                _runtime: None,
                _setup: None,
                _pending: pending,
                _schema_footer: None,
            })
        }
        BlobHandle::Ranged(ranged) => {
            let (read, opening) = ranged.opening_read_at();
            let memo_extra = if metadata_session.is_some()
                && crate::source::current_read_operation().is_some()
            {
                Some(ranged.reader_memory().reserve(
                    NATIVE_SESSION_WORKSPACE
                        + std::mem::size_of::<NativeSchemaFooter>()
                        + 2 * std::mem::size_of::<usize>(),
                )?)
            } else {
                None
            };
            #[cfg(test)]
            NATIVE_OPEN_COUNTS.with(|counts| {
                let (registries, footers) = counts.get();
                counts.set((registries, footers + 1));
            });
            let options = if let Some(metadata_session) = metadata_session {
                // Lazy layout children capture the deserialization session.
                // Give them registries only, never a schema runtime or IO.
                let footer = runtime.block_on(async {
                    let initial_size = usize::try_from(
                        ranged
                            .footer_initial_read_bytes()
                            .max(
                                vortex::file::MAX_POSTSCRIPT_SIZE as u64
                                    + vortex::file::EOF_SIZE as u64,
                            )
                            .min(ranged.len()),
                    )
                    .expect("footer window fits usize");
                    let bytes = read
                        .read_at(
                            ranged.len() - initial_size as u64,
                            initial_size,
                            Alignment::none(),
                        )
                        .await?
                        .try_into_host()?
                        .await?;
                    let mut decoder =
                        Footer::deserializer(bytes, metadata_session).with_size(ranged.len());
                    loop {
                        match decoder.deserialize()? {
                            DeserializeStep::Done(footer) => return Ok::<_, VixError>(footer),
                            DeserializeStep::NeedMoreData { offset, len } => {
                                let bytes = read
                                    .read_at(offset, len, Alignment::none())
                                    .await?
                                    .try_into_host()?
                                    .await?;
                                decoder.prefix_data(bytes);
                            }
                            DeserializeStep::NeedFileSize => {
                                return Err(VixError::Malformed(
                                    "footer requested known file size".into(),
                                ));
                            }
                        }
                    }
                })?;
                session.open_options().with_footer(footer)
            } else {
                session.open_options()
            };
            let file = runtime.block_on(
                options
                    // One 256 KiB suffix read instead of the postscript
                    // window + a NeedMoreData prefix follow-up (two
                    // sequential reads on prod-sized blobs); once an open
                    // retained this blob's footer, exactly the RETAINED
                    // window, which it then serves in full — zero fetches.
                    .with_initial_read_size(
                        usize::try_from(ranged.footer_initial_read_bytes())
                            .expect("footer window fits usize"),
                    )
                    .with_file_size(ranged.len())
                    .open_read(read),
            )?;
            crate::check_read_cancelled()?;
            let mut pending = opening.finish();
            let mut shared = None;
            if let Some(extra) = memo_extra
                && let Some(opening) = pending.as_ref()
                && NATIVE_FOOTERS
                    .with(|memo| memo.borrow().can_insert(opening.bytes() + extra.bytes()))
            {
                let footer = Rc::new(NativeSchemaFooter {
                    footer: file.footer().clone(),
                    identity: ranged.footer_identity(),
                    source: Arc::downgrade(&ranged.source),
                    range: ranged.range.clone(),
                    _pending: pending.take().expect("opening reservation").merge(extra),
                });
                NATIVE_FOOTERS.with(|memo| memo.borrow_mut().insert(Rc::clone(&footer)));
                shared = Some(footer);
            }
            Ok(OpenedBlob {
                file,
                _runtime: None,
                _setup: None,
                _pending: pending,
                _schema_footer: shared,
            })
        }
    }
}

/// Read the arrow schema of an embedded Vortex file without scanning any
/// rows (footer/dtype only).
/// Keep native metadata admission alive through the caller's schema
/// publication rather than dropping it at the return boundary.
pub(crate) fn blob_arrow_schema_owned(blob: &BlobHandle) -> Result<(Schema, OpenedBlob)> {
    read_blob_metadata(blob, |session, file| {
        Ok(session.arrow().to_arrow_schema(file.dtype())?)
    })
}

/// Metadata reads and scans share operation-local, admitted native footers.
fn read_blob_metadata<T>(
    blob: &BlobHandle,
    read: impl FnOnce(&VortexSession, &VortexFile) -> Result<T>,
) -> Result<(T, OpenedBlob)> {
    let mut setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let metadata_session = (crate::source::current_read_operation().is_some()
        && matches!(blob, BlobHandle::Ranged(_)))
    .then(|| setup.registries.session());
    let mut file = open_blob_inner(&runtime, &session, blob, metadata_session)?;
    let result = read(&session, &file)?;
    // Only owned reservations/runtime escape this helper, never its TLS scope.
    drop(setup.memory_scope.take());
    file._runtime = Some(runtime);
    file._setup = Some(setup);
    Ok((result, file))
}

/// Row selection for [`scan_blob`].
pub(crate) enum RowSelection {
    /// Every row.
    All,
    /// Point reads of the given row indices (sorted + deduped internally).
    Indices(Vec<u64>),
    /// A Vortex-native compressed row selection.
    Vortex(Selection),
    /// A Vortex-native selection restricted to one absolute row range.
    VortexRange(Selection, std::ops::Range<u64>),
    /// One contiguous half-open row range — unlike [`RowSelection::Indices`]
    /// this allocates nothing per row (vortex takes the range directly), so
    /// it is the right shape for scanning a column over millions of
    /// consecutive rows (#29's doc_count scans).
    Range(std::ops::Range<u64>),
}

/// Scan an embedded Vortex file into arrow record batches, optionally
/// projecting columns and restricting rows.
pub(crate) fn scan_blob(
    blob: &BlobHandle,
    projection: Option<&[&str]>,
    selection: RowSelection,
) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    scan_blob_streaming(blob, projection, selection, None, None, 0, &mut |batch| {
        batches.push(batch);
        Ok(())
    })?;
    Ok(batches)
}

/// Process-wide shared multi-thread decode runtime for large-file parallel Vortex scans.
/// Replaces per-file `tokio::runtime::Builder::new_multi_thread().build()` creation/teardown.
static SHARED_DECODE_RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> =
    std::sync::LazyLock::new(|| {
        let threads = std::thread::available_parallelism()
            .map_or(4, usize::from)
            .min(16);
        crate::runtime_reclaim::configure_runtime(tokio::runtime::Builder::new_multi_thread())
            .worker_threads(threads)
            .thread_name("vix-decode-shared")
            .build()
            .expect("failed to build shared vix decode runtime")
    });

/// Streaming variant of [`scan_blob`]: callbacks remain ordered and serial.
/// Operation-owned conversion may queue audited CPU leaves under count/byte
/// admission; unsupported scans retain inline conversion. An optional Vortex
/// filter is pushed into the scan (zone-map pruned). Selection and filtering
/// compose: a row is produced only when selected and passing the filter.
pub(crate) fn scan_blob_streaming(
    blob: &BlobHandle,
    projection: Option<&[&str]>,
    selection: RowSelection,
    filter: Option<vortex::expr::Expression>,
    limit: Option<u64>,
    decode_threads: usize,
    on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    crate::check_read_cancelled()?;
    let setup = if decode_threads <= 1 {
        Some(NativeReadSetup::new()?)
    } else {
        None
    };
    // decode_threads > 1: give vortex a multi-thread handle so one big
    // file's chunks decode in parallel (we parallelize across files;
    // a single 4GB merged file used to decode on one core). Mirrors the
    // write path's pool. 0/1 keeps the single-thread shape.
    let pool = (decode_threads > 1).then(|| &*SHARED_DECODE_RUNTIME);
    let runtime = SingleThreadRuntime::default();
    // the TokioRuntime wrapper must OUTLIVE the session (its handle is
    // used for every decode task); binding it in a match arm drops it
    // early and every use panics "Handle after its runtime was dropped"
    let pool_runtime = pool
        .map(|pool| TokioRuntime::new(pool.handle().clone()));
    let session = match &pool_runtime {
        Some(rt) => VortexSession::default().with_handle(rt.handle()),
        None => setup
            .as_ref()
            .expect("single-thread setup")
            .session(runtime.handle()),
    };
    let vxf = open_blob(&runtime, &session, blob)?;
    let conversion_operation = crate::source::current_read_operation().filter(|operation| {
        decode_threads <= 1
            && matches!(
                &selection,
                RowSelection::All | RowSelection::Range(_) | RowSelection::VortexRange(..)
            )
            && operation.supports_conversion()
            && operation.scan_options().conversion.is_some()
    });
    // The rows an index selected: their chunks decode several at once when
    // the operation brings an admission for it, serially otherwise.
    let selection_decode = crate::source::current_read_operation()
        .filter(|_| {
            decode_threads <= 1
                && matches!(
                    &selection,
                    RowSelection::Vortex(_) | RowSelection::VortexRange(..)
                )
        })
        .and_then(|operation| {
            let budget = operation.scan_options().selection_decode?;
            Some((operation, budget))
        });
    let mut scan = vxf.scan()?;
    if let Some(columns) = projection {
        scan = scan.with_projection(select(columns.to_vec(), root()).bind(vxf.dtype())?);
    }
    match selection {
        RowSelection::All => {}
        RowSelection::Indices(mut indices) => {
            indices.sort_unstable();
            indices.dedup();
            // Bound the scan to the touched span. Without a row range vortex
            // plans one "exact" split per ≤4,000-row cluster of indices and
            // reads EVERY chunk inside it; with a row range it splits at
            // chunk boundaries and skips chunks whose mask is all-false, so
            // two ordinals a few chunks apart cost two chunk reads, not the
            // whole span between them.
            if let (Some(&first), Some(&last)) = (indices.first(), indices.last()) {
                scan = scan.with_row_range(first..last + 1);
            }
            scan = scan.with_row_indices(
                vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(Buffer::from(
                    indices,
                ))
                .map_err(|e| VixError::Malformed(format!("sorted scan row indices: {e}")))?,
            );
        }
        RowSelection::Range(range) => {
            scan = scan.with_row_range(range);
        }
        RowSelection::Vortex(selection) => {
            scan = scan.with_selection(selection);
        }
        RowSelection::VortexRange(selection, range) => {
            scan = scan.with_row_range(range).with_selection(selection);
        }
    }
    scan = scan.with_some_filter(filter.map(|f| f.bind(vxf.dtype())).transpose()?);
    scan = scan.with_some_limit(limit);
    let arrow_schema = session.arrow().to_arrow_schema(&scan.dtype()?)?;
    let data_type = DataType::Struct(arrow_schema.fields().clone());
    let mut chunks = scan.into_array_iter(&runtime)?;
    if let Some(operation) = conversion_operation {
        crate::conversion::convert_chunks_ordered(
            chunks, &session, &data_type, operation, on_batch,
        )?;
    } else if let Some((operation, budget)) = selection_decode {
        let decode: crate::conversion::Decode = {
            let session = session.clone();
            let data_type = data_type.clone();
            Arc::new(move |array| vortex_to_record_batch(&session, array, &data_type))
        };
        crate::conversion::decode_chunks_ordered(chunks, operation, budget, decode, on_batch)?;
    } else if let Some(pool) = pool {
        // Pipeline `vortex_to_record_batch` (which performs Zstd/FSST decompression
        // and Arrow canonicalization) across `decode_threads` bounded worker tasks
        // while emitting batches in strict chunk order.
        let op_ctx = crate::source::current_read_operation();
        let mem_ctx = crate::source::current_reader_memory_if_present();
        let mut in_flight: std::collections::VecDeque<
            tokio::task::JoinHandle<Result<RecordBatch>>,
        > = std::collections::VecDeque::with_capacity(decode_threads);
        let pipeline_result: Result<()> = (|| {
            loop {
                while in_flight.len() < decode_threads {
                    crate::check_read_cancelled()?;
                    match chunks.next() {
                        Some(Ok(array)) => {
                            let session = session.clone();
                            let data_type = data_type.clone();
                            let op = op_ctx.clone();
                            let mem = mem_ctx.clone();
                            in_flight.push_back(pool.spawn_blocking(move || {
                                let _mem_scope = mem.map(crate::source::enter_reader_memory);
                                match op {
                                    Some(op) => crate::source::with_read_operation(op, || {
                                        vortex_to_record_batch(&session, array, &data_type)
                                    }),
                                    None => vortex_to_record_batch(&session, array, &data_type),
                                }
                            }));
                        }
                        Some(Err(e)) => return Err(e.into()),
                        None => break,
                    }
                }
                let Some(handle) = in_flight.pop_front() else {
                    break;
                };
                let batch = pool.block_on(handle).map_err(|e| {
                    VixError::Malformed(format!("vix decode worker failed: {e}"))
                })??;
                crate::check_read_cancelled()?;
                on_batch(batch)?;
            }
            Ok(())
        })();
        if pipeline_result.is_err() {
            // Abort queued workers and wait for already-started ones to observe
            // cancellation and exit before returning to the caller.
            for handle in &in_flight {
                handle.abort();
            }
            for handle in in_flight {
                let _ = pool.block_on(handle);
            }
        }
        drop(chunks);
        drop(pool_runtime);
        pipeline_result?;
    } else {
        loop {
            crate::check_read_cancelled()?;
            let Some(array) = chunks.next() else { break };
            let array = array?;
            crate::check_read_cancelled()?;
            on_batch(vortex_to_record_batch(&session, array, &data_type)?)?;
        }
    }
    Ok(())
}

/// One stored leaf of a column: the rows it holds and the byte window a
/// scan reads for it (blob-relative, start aligned down like vortex's IO
/// coalescer does, so the window equals the read the scan will issue).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnLeaf {
    pub rows: std::ops::Range<u64>,
    pub bytes: std::ops::Range<u64>,
}

/// A segment a scan of a column reads besides its leaves, with the byte
/// window of that read (see [`ColumnLeaf`]). `kind` is the name of the
/// auxiliary layout child it is stored under: `zones` holds the zone
/// statistics a filtered scan prunes with, `values` dictionary values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnAux {
    pub kind: Arc<str>,
    pub bytes: std::ops::Range<u64>,
}

/// Every stored leaf of top-level `column`, in row order, from the layout
/// tree alone (footer metadata — no data reads; a ranged blob whose footer
/// is resident opens without IO). Same layout-kind-agnostic walk as
/// [`column_leaf_boundaries`]; `Ok(None)` for shapes outside that contract
/// or an absent column, which callers treat as "cannot plan ahead".
///
/// `rows = Some(spans)` restricts the walk to the leaves holding rows of at
/// least one span: a chunk outside every span is never materialized (its row
/// range comes from the parent's chunk offsets). A point lookup on a wide
/// terms blob needs one leaf of thousands; walking them all was half the CPU
/// of a cold filtered count. `None` maps every leaf.
pub(crate) fn blob_column_leaves(
    blob: &BlobHandle,
    column: &str,
    rows: Option<&[std::ops::Range<u64>]>,
) -> Result<Option<Vec<ColumnLeaf>>> {
    Ok(blob_column_segments(blob, column, rows, false)?.map(|(leaves, _)| leaves))
}

/// [`blob_column_leaves`] of every row together with the auxiliary segments
/// of the column: everything a scan of the column can read, from the same
/// walk.
pub(crate) fn blob_column_leaves_and_aux(
    blob: &BlobHandle,
    column: &str,
) -> Result<Option<(Vec<ColumnLeaf>, Vec<ColumnAux>)>> {
    blob_column_segments(blob, column, None, true)
}

fn blob_column_segments(
    blob: &BlobHandle,
    column: &str,
    rows: Option<&[std::ops::Range<u64>]>,
    with_aux: bool,
) -> Result<Option<(Vec<ColumnLeaf>, Vec<ColumnAux>)>> {
    use vortex::layout::LayoutChildType;
    /// Every segment below an auxiliary child.
    fn collect_aux(
        layout: &vortex::layout::LayoutRef,
        kind: &Arc<str>,
        segments: &[vortex::file::SegmentSpec],
        align: u64,
        out: &mut Vec<ColumnAux>,
    ) -> bool {
        for id in layout.segment_ids() {
            let Some(segment) = segments.get(*id as usize) else {
                return false;
            };
            let start = segment.offset - segment.offset % align;
            out.push(ColumnAux {
                kind: Arc::clone(kind),
                bytes: start..segment.offset + u64::from(segment.length),
            });
        }
        for index in 0..layout.nslots() {
            if layout.slot_type(index).is_none() {
                continue;
            }
            let Ok(Some(child)) = layout.slot(index) else {
                return false;
            };
            if !collect_aux(&child, kind, segments, align, out) {
                return false;
            }
        }
        true
    }

    fn wanted(rows: Option<&[std::ops::Range<u64>]>, start: u64, end: u64) -> bool {
        rows.is_none_or(|spans| {
            spans
                .iter()
                .any(|span| span.start < end && start < span.end)
        })
    }

    fn collect(
        layout: &vortex::layout::LayoutRef,
        base: u64,
        segments: &[vortex::file::SegmentSpec],
        align: u64,
        rows: Option<&[std::ops::Range<u64>]>,
        out: &mut Vec<ColumnLeaf>,
        aux: &mut Option<Vec<ColumnAux>>,
    ) -> bool {
        let types: Vec<_> = (0..layout.nslots()).map(|i| layout.slot_type(i)).collect();
        let layout_end = base + layout.row_count();
        let mut row_children: Vec<(u64, vortex::layout::LayoutRef)> = Vec::new();
        let mut transparent = 0usize;
        let mut chunks = 0usize;
        for (index, ty) in types.iter().enumerate() {
            let Some(ty) = ty else { continue };
            let child_base = match ty {
                LayoutChildType::Chunk((_, offset)) => {
                    chunks += 1;
                    let start = base + offset;
                    // A chunk ends where the next chunk starts.
                    let end = types[index + 1..]
                        .iter()
                        .find_map(|next| match next {
                            Some(LayoutChildType::Chunk((_, next))) => Some(base + next),
                            _ => None,
                        })
                        .unwrap_or(layout_end);
                    if !wanted(rows, start, end) {
                        continue;
                    }
                    start
                }
                LayoutChildType::Transparent(_) => {
                    transparent += 1;
                    base
                }
                LayoutChildType::Auxiliary(kind) => {
                    if let Some(aux) = aux.as_mut() {
                        let Ok(Some(child)) = layout.slot(index) else {
                            return false;
                        };
                        if !collect_aux(&child, kind, segments, align, aux) {
                            return false;
                        }
                    }
                    continue;
                }
                LayoutChildType::Field(_) => return false,
            };
            let Ok(Some(child)) = layout.slot(index) else {
                return false;
            };
            row_children.push((child_base, child));
        }
        if transparent > 1 || (transparent == 1 && chunks > 0) {
            return false;
        }
        if chunks > 0 && row_children.is_empty() {
            // every chunk lies outside the requested rows
            return true;
        }
        if row_children.is_empty() {
            let rows = base..base + layout.row_count();
            for id in layout.segment_ids() {
                let Some(segment) = segments.get(*id as usize) else {
                    return false;
                };
                let start = segment.offset - segment.offset % align;
                out.push(ColumnLeaf {
                    rows: rows.clone(),
                    bytes: start..segment.offset + u64::from(segment.length),
                });
            }
            return true;
        }
        for (child_base, child) in row_children {
            if !collect(&child, child_base, segments, align, rows, out, aux) {
                return false;
            }
        }
        true
    }

    let (leaves, _file) = read_blob_metadata(blob, |_, vxf| {
        let footer = vxf.footer();
        let root = footer.layout().clone();
        let Some(index) = (0..root.nslots()).find(|&i| {
            root.slot_type(i)
                .is_some_and(|ty| ty.name().as_ref() == column)
        }) else {
            return Ok(None);
        };
        if !matches!(root.slot_type(index), Some(LayoutChildType::Field(_))) {
            return Ok(None);
        }
        let Ok(Some(child)) = root.slot(index) else {
            return Ok(None);
        };
        let segments = footer.segment_map();
        let align = segments
            .iter()
            .map(|segment| segment.alignment.as_usize() as u64)
            .max()
            .unwrap_or(1)
            .max(1);
        let mut leaves = Vec::new();
        let mut aux = with_aux.then(Vec::new);
        if !collect(&child, 0, segments, align, rows, &mut leaves, &mut aux) {
            return Ok(None);
        }
        Ok(Some((leaves, aux.unwrap_or_default())))
    })?;
    Ok(leaves)
}

/// File-level `(min, max)` of one numeric column, straight from the vortex
/// footer's [`FileStatistics`] — no data reads (ranged blobs fetch/reuse
/// the cached footer only). `Ok(None)` when the file carries no statistics
/// for the column (older writer, non-numeric dtype, name absent): callers
/// must treat that as "cannot prune".
pub(crate) fn blob_column_stats(
    blob: &BlobHandle,
    column: &str,
) -> Result<Option<(crate::docs::NumScalar, crate::docs::NumScalar)>> {
    use vortex::{
        dtype::DType,
        expr::stats::{Precision, Stat},
    };

    use crate::docs::NumScalar;
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let footer = vxf.footer();
    let Some(stats) = footer.statistics() else {
        return Ok(None);
    };
    // New files may carry post-order nested statistics; their ordinal no longer
    // equals the top-level schema ordinal. Legacy stats also expose field paths.
    let path = vortex::dtype::FieldPath::from_name(column);
    let Some((set, dtype)) = stats.get_by_path(&path) else {
        return Ok(None);
    };
    // only EXACT stats prune (an inexact bound must never skip a file)
    let numeric = |stat: Stat| -> Option<NumScalar> {
        let Precision::Exact(value) = set.get(&stat.aggregate_fn()?) else {
            return None;
        };
        match dtype {
            DType::Primitive(ptype, _) if ptype.is_int() => {
                i64::try_from(&value).ok().map(NumScalar::I64)
            }
            DType::Primitive(ptype, _) if ptype.is_float() => {
                f64::try_from(&value).ok().map(NumScalar::F64)
            }
            _ => None,
        }
    };
    match (numeric(Stat::Min), numeric(Stat::Max)) {
        (Some(min), Some(max)) => Ok(Some((min, max))),
        _ => Ok(None),
    }
}

/// One `_timestamp` zone entry: `(row_count, ts_min, ts_max)` of one docs
/// row-block. Row offsets are the running prefix sum (derived by the reader).
/// Public since #51c: the compaction merge splices input files' entries into
/// the output writer verbatim ([`crate::VixWriter::begin_docs_encoded_run`]).
pub type ZoneEntry = (u64, i64, i64);

/// Reader-side sanity cap on `row_regions` entries: a table larger than
/// this is treated as absent (fail-open to the full-sort path) — it would
/// be useless for a k-way merge anyway and bounds the parse allocation.
pub(crate) const ROW_REGIONS_READER_CAP: usize = 65_536;

/// §4: parse the [`PROP_ROW_REGIONS`] property into per-region row counts.
/// `None` when the property is absent, malformed, empty, carries a zero
/// count, exceeds [`ROW_REGIONS_READER_CAP`], or does not sum to
/// `row_count` exactly — the same trust rules as the zone table (a debug
/// log, then fail-open: the caller reads the file as piecewise-unknown).
pub(crate) fn parse_row_regions(raw: Option<&str>, row_count: u64) -> Option<Vec<u64>> {
    let raw = raw?;
    let regions: Vec<u64> = match serde_json::from_str(raw) {
        Ok(regions) => regions,
        Err(e) => {
            log::debug!("vix: ignoring malformed row_regions property ({e})");
            return None;
        }
    };
    if regions.is_empty() || regions.len() > ROW_REGIONS_READER_CAP {
        log::debug!(
            "vix: ignoring row_regions with {} entries (cap {ROW_REGIONS_READER_CAP})",
            regions.len()
        );
        return None;
    }
    let mut covered = 0u64;
    for &rows in &regions {
        if rows == 0 {
            log::debug!("vix: ignoring row_regions with a zero-row region");
            return None;
        }
        covered = covered.checked_add(rows)?;
    }
    if covered != row_count {
        log::debug!(
            "vix: row_regions covers {covered} rows but the file has {row_count}; ignoring it"
        );
        return None;
    }
    Some(regions)
}

/// The half-open row ranges of a region decomposition (prefix sums of the
/// per-region row counts).
pub fn region_row_ranges(regions: &[u64]) -> Vec<std::ops::Range<u64>> {
    let mut ranges = Vec::with_capacity(regions.len());
    let mut offset = 0u64;
    for &rows in regions {
        ranges.push(offset..offset + rows);
        offset += rows;
    }
    ranges
}

/// One chunk of a stored column in dictionary form, as arrow arrays:
/// `codes[i]` indexes into `values` (a null code = a null row). Dictionaries
/// are per chunk — consecutive chunks may carry different value sets, and a
/// value is not guaranteed to be referenced by any code.
pub(crate) struct DictColumnChunk {
    pub codes: arrow::array::UInt64Array,
    pub values: ArrowArrayRef,
}

/// One projected row window. Timestamp and dictionary arrays share the same
/// row grid even when their physical column chunk boundaries differ.
pub(crate) struct DictColumnBatch {
    pub row_offset: u64,
    pub timestamps: Option<Int64Array>,
    pub codes: UInt64Array,
    pub values: ArrowArrayRef,
}

/// Shared row-id allocation budget for the equality pre-pass. Workers may
/// collectively retain at most `limit` matches; the first additional match
/// marks the pass broad and makes every worker stop at its next check.
pub(crate) struct EqMatchBudget {
    limit: u64,
    claimed: std::sync::atomic::AtomicU64,
    exceeded: std::sync::atomic::AtomicBool,
}

impl EqMatchBudget {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            limit,
            claimed: std::sync::atomic::AtomicU64::new(0),
            exceeded: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn is_exceeded(&self) -> bool {
        self.exceeded.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn try_push(&self, row: u64, out: &mut Vec<u64>) -> bool {
        if self.is_exceeded() {
            return false;
        }
        let slot = self
            .claimed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if slot >= self.limit {
            self.exceeded
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return false;
        }
        out.push(row);
        true
    }
}

/// Row ids (ascending) whose stored `name` value equals `needle`, over the
/// given ascending disjoint row `ranges`. Returns `None` as soon as the
/// shared match budget proves the point-read follow-up is too broad.
///
/// Per chunk, dictionary-aware: a chunk stored DICT-encoded (the norm for
/// the columns vortex's sampler dict-probes) resolves the needle against
/// its small distinct-values array once and then scans the u64 code array
/// for the matched code ids — no per-row string materialization or compare.
/// Non-dict chunks (high-entropy FSST/plain, or any conversion failure)
/// take the existing shape per chunk: canonical decode + per-row compare.
/// Null rows never match (equality is null-rejecting).
///
/// Runs single-threaded over its ranges. The caller splits ranges across
/// OS threads; all workers share `budget`, bounding aggregate row-id memory.
pub(crate) fn eq_string_rows_ranges(
    blob: &BlobHandle,
    name: &str,
    needle: &str,
    ranges: &[std::ops::Range<u64>],
    budget: &EqMatchBudget,
) -> Result<Option<Vec<u64>>> {
    use arrow::array::{StringArray, UInt64Array};
    use vortex::array::arrays::{Dict, Struct, dict::DictArraySlotsExt, struct_::StructArrayExt};

    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let mut out: Vec<u64> = Vec::new();
    // canonical string decode of one chunk (shared by the dict values read
    // and the non-dict fallback)
    let to_utf8 = |field: &ArrayRef, session: &VortexSession| -> Result<StringArray> {
        let target = Field::new("", DataType::Utf8, field.dtype().is_nullable());
        let mut ctx = session.create_execution_ctx();
        let arrow_array = session
            .arrow()
            .execute_arrow(field.clone(), Some(&target), &mut ctx)?;
        arrow_array
            .as_any()
            .downcast_ref::<StringArray>()
            .cloned()
            .ok_or_else(|| VixError::Malformed(format!("column {name:?} did not convert to Utf8")))
    };
    for range in ranges {
        if budget.is_exceeded() {
            return Ok(None);
        }
        if range.start >= range.end {
            continue;
        }
        let scan = vxf
            .scan()?
            .with_projection(select(vec![name], root()).bind(vxf.dtype())?)
            .with_row_range(range.clone());
        let mut row = range.start;
        for array in scan.into_array_iter(&runtime)? {
            if budget.is_exceeded() {
                return Ok(None);
            }
            let array = array?;
            let field = array
                .as_typed::<Struct>()
                .ok_or_else(|| {
                    VixError::Malformed("projected scan did not produce a struct array".to_string())
                })?
                .unmasked_field_by_name(name)
                .map_err(|e| VixError::Malformed(format!("column {name:?}: {e}")))?
                .clone();
            let rows = field.len();
            // unwrap execution-cache wrappers so a stored dict is visible
            let stored = match field.as_typed::<vortex::layout::arrays::shared::Shared>() {
                Some(shared) => shared.source().clone(),
                None => field.clone(),
            };
            let mut handled = false;
            if let Some(dict) = stored.as_typed::<Dict>() {
                // dict-encoded on disk: resolve the needle against the
                // (small) values array once, then scan the codes
                let values = to_utf8(dict.values(), &session);
                let codes = {
                    let codes_target = Field::new("", DataType::UInt64, true);
                    let mut ctx = session.create_execution_ctx();
                    session
                        .arrow()
                        .execute_arrow(dict.codes().clone(), Some(&codes_target), &mut ctx)
                        .ok()
                        .and_then(|a| a.as_any().downcast_ref::<UInt64Array>().cloned())
                };
                if let (Ok(values), Some(codes)) = (values, codes)
                    && codes.len() == rows
                {
                    let matched: Vec<u64> = (0..values.len())
                        .filter(|&i| !values.is_null(i) && values.value(i) == needle)
                        .map(|i| i as u64)
                        .collect();
                    if !matched.is_empty() {
                        // the common case is one matched code id
                        let single = (matched.len() == 1).then(|| matched[0]);
                        for i in 0..codes.len() {
                            if codes.is_null(i) {
                                continue;
                            }
                            let code = codes.value(i);
                            let hit = match single {
                                Some(m) => code == m,
                                None => matched.contains(&code),
                            };
                            if hit && !budget.try_push(row + i as u64, &mut out) {
                                return Ok(None);
                            }
                        }
                    }
                    handled = true;
                }
            }
            if !handled {
                // non-dict encoding (or conversion failure): the existing
                // scan shape, per chunk — canonical decode + per-row compare
                let values = to_utf8(&field, &session)?;
                for i in 0..values.len() {
                    if !values.is_null(i)
                        && values.value(i) == needle
                        && !budget.try_push(row + i as u64, &mut out)
                    {
                        return Ok(None);
                    }
                }
            }
            row += rows as u64;
        }
        if row != range.end {
            return Err(VixError::Malformed(format!(
                "eq scan of {name:?} covered rows {}..{row}, expected ..{}",
                range.start, range.end
            )));
        }
    }
    Ok(Some(out))
}
/// Stream exact `(timestamp, row_id)` candidates for one string equality
/// over an ascending row range. The equality and optional timestamp clamp
/// execute inside Vortex; dictionary chunks compare the literal against
/// their distinct values once and reuse the codes. The projection contains
/// only `_timestamp` and Vortex's absolute row-index expression, so callers
/// can stop after enough ordered candidates without touching `_source`.
///
/// Returning `false` from `on_candidate` stops the scan cleanly. This is the
/// filtered-scan equivalent of a LIMIT (Vortex 0.79 rejects a ScanBuilder
/// carrying both a filter and a limit).
pub(crate) fn scan_eq_string_candidates_range(
    blob: &BlobHandle,
    name: &str,
    needle: &str,
    range: std::ops::Range<u64>,
    ts_range: Option<(i64, i64)>,
    on_candidate: &mut dyn FnMut(i64, u32) -> bool,
) -> Result<()> {
    use arrow::array::{Int64Array, UInt64Array};
    use vortex::{
        dtype::Nullability,
        expr::{and, col, eq, gt_eq, lit, lt, pack},
        layout::layouts::row_idx::row_idx,
    };

    const ROW_ID_COL: &str = "__vix_row_id";

    if range.start >= range.end {
        return Ok(());
    }
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let mut filter = eq(col(name), lit(needle.to_string()));
    if let Some((start, end)) = ts_range {
        let time_filter = and(
            gt_eq(col(crate::writer::TIMESTAMP_COL_NAME), lit(start)),
            lt(col(crate::writer::TIMESTAMP_COL_NAME), lit(end)),
        );
        filter = and(filter, time_filter);
    }
    let projection = pack(
        [
            (
                crate::writer::TIMESTAMP_COL_NAME,
                col(crate::writer::TIMESTAMP_COL_NAME),
            ),
            (ROW_ID_COL, row_idx()),
        ],
        Nullability::NonNullable,
    );
    let scan = vxf
        .scan()?
        .with_projection(projection.bind(vxf.dtype())?)
        .with_filter(filter.bind(vxf.dtype())?)
        .with_row_range(range);
    let arrow_schema = session.arrow().to_arrow_schema(&scan.dtype()?)?;
    let data_type = DataType::Struct(arrow_schema.fields().clone());
    for array in scan.into_array_iter(&runtime)? {
        let batch = vortex_to_record_batch(&session, array?, &data_type)?;
        let timestamps = batch
            .column_by_name(crate::writer::TIMESTAMP_COL_NAME)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| {
                VixError::Malformed(format!(
                    "filtered equality scan did not produce {:?} as i64",
                    crate::writer::TIMESTAMP_COL_NAME
                ))
            })?;
        let row_ids = batch
            .column_by_name(ROW_ID_COL)
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                VixError::Malformed(
                    "filtered equality scan did not produce absolute u64 row ids".to_string(),
                )
            })?;
        if timestamps.len() != row_ids.len()
            || timestamps.null_count() > 0
            || row_ids.null_count() > 0
        {
            return Err(VixError::Malformed(format!(
                "filtered equality scan returned invalid candidate columns: timestamps={} \
                 ({} nulls), row_ids={} ({} nulls)",
                timestamps.len(),
                timestamps.null_count(),
                row_ids.len(),
                row_ids.null_count(),
            )));
        }
        for i in 0..timestamps.len() {
            let row_id = u32::try_from(row_ids.value(i)).map_err(|_| {
                VixError::Malformed(format!(
                    "filtered equality row id {} exceeds u32",
                    row_ids.value(i)
                ))
            })?;
            if !on_candidate(timestamps.value(i), row_id) {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Count rows matching one string equality over an ascending row range,
/// optionally clamped to a half-open `_timestamp` range. The filter reads
/// the predicate column (and `_timestamp` only when clamped); projecting
/// only the synthetic row index prevents the count-only path from fetching
/// or decoding anything else.
pub(crate) fn count_eq_string_matches(
    blob: &BlobHandle,
    name: &str,
    needle: &str,
    range: std::ops::Range<u64>,
    ts_range: Option<(i64, i64)>,
) -> Result<u64> {
    use vortex::{
        dtype::Nullability,
        expr::{and, col, eq, gt_eq, lit, lt, pack},
        layout::layouts::row_idx::row_idx,
    };

    const ROW_ID_COL: &str = "__vix_row_id";

    if range.start >= range.end {
        return Ok(0);
    }
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let mut filter = eq(col(name), lit(needle.to_string()));
    if let Some((start, end)) = ts_range {
        let time_filter = and(
            gt_eq(col(crate::writer::TIMESTAMP_COL_NAME), lit(start)),
            lt(col(crate::writer::TIMESTAMP_COL_NAME), lit(end)),
        );
        filter = and(filter, time_filter);
    }
    let projection = pack([(ROW_ID_COL, row_idx())], Nullability::NonNullable);
    let scan = vxf
        .scan()?
        .with_projection(projection.bind(vxf.dtype())?)
        .with_filter(filter.bind(vxf.dtype())?)
        .with_row_range(range);
    let mut count = 0u64;
    for array in scan.into_array_iter(&runtime)? {
        let batch_rows = u64::try_from(array?.len()).map_err(|_| {
            VixError::Malformed("string equality batch length exceeds u64".to_string())
        })?;
        count = count.checked_add(batch_rows).ok_or_else(|| {
            VixError::Malformed("string equality count overflowed u64".to_string())
        })?;
    }
    Ok(count)
}

/// Row ranges in which the filter of the docs-column string equality scans
/// may match, in row order: what is left after the statistics pruning those
/// scans run before they read anything (`LayoutReader::pruning_evaluation`,
/// one pass per conjunct, the conjuncts being `name = needle` and the two
/// `_timestamp` bounds of `ts_range`). A scan asks for no column leaf of the
/// other rows, so a read-ahead must not fetch one either.
///
/// Reads nothing but the statistics the scans read themselves.
pub(crate) fn eq_string_unpruned_rows(
    blob: &BlobHandle,
    name: &str,
    needle: &str,
    ts_range: Option<(i64, i64)>,
) -> Result<Vec<std::ops::Range<u64>>> {
    use std::ops::BitAnd;

    use vortex::{
        expr::{col, eq, gt_eq, lit, lt},
        mask::{AllOr, Mask},
    };
    /// Rows per pruning pass: bounds the mask held to 512 KiB.
    const SLAB_ROWS: u64 = 4 << 20;
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let mut conjuncts = vec![eq(col(name), lit(needle.to_string()))];
    if let Some((start, end)) = ts_range {
        conjuncts.push(gt_eq(col(crate::writer::TIMESTAMP_COL_NAME), lit(start)));
        conjuncts.push(lt(col(crate::writer::TIMESTAMP_COL_NAME), lit(end)));
    }
    let conjuncts = conjuncts
        .into_iter()
        .map(|conjunct| conjunct.bind(vxf.dtype()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let reader = vxf.layout_reader()?;
    let rows = vxf.row_count();
    let mut unpruned: Vec<std::ops::Range<u64>> = Vec::new();
    let mut start = 0u64;
    while start < rows {
        crate::check_read_cancelled()?;
        let end = rows.min(start.saturating_add(SLAB_ROWS));
        let len = usize::try_from(end - start)
            .map_err(|_| VixError::Malformed(format!("row range {start}..{end} exceeds usize")))?;
        let mut mask = Mask::new_true(len);
        for conjunct in &conjuncts {
            if mask.all_false() {
                break;
            }
            let may_match = runtime.block_on(reader.pruning_evaluation(
                &(start..end),
                conjunct,
                mask.clone(),
            )?)?;
            mask = mask.bitand(&may_match);
        }
        let mut push = |range: std::ops::Range<u64>| match unpruned.last_mut() {
            Some(last) if last.end == range.start => last.end = range.end,
            _ => unpruned.push(range),
        };
        match mask.slices() {
            AllOr::All => push(start..end),
            AllOr::None => {}
            AllOr::Some(slices) => {
                for &(from, to) in slices {
                    push(start + from as u64..start + to as u64);
                }
            }
        }
        start = end;
    }
    Ok(unpruned)
}

/// Scan one column of a stored blob in dictionary form, chunk by chunk,
/// WITHOUT materializing one value per row. Chunks that are
/// dictionary-encoded on disk (the norm for low-cardinality string columns
/// under the BtrBlocks sampler) expose their stored codes/values directly;
/// other encodings are converted by vortex (constants become one-entry
/// dictionaries; the general fallback dictionary-encodes the decoded chunk,
/// which costs about as much as the canonical read). Group-by style
/// consumers count codes and touch each distinct value once instead of
/// hashing one string per row.
pub(crate) fn scan_blob_dict_column(blob: &BlobHandle, name: &str) -> Result<Vec<DictColumnChunk>> {
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let mut chunks = Vec::new();
    visit_vortex_dict_chunks(
        &runtime,
        &session,
        &vxf,
        name,
        0..vxf.row_count(),
        false,
        &mut |batch| {
            chunks.push(DictColumnChunk {
                codes: batch.codes,
                values: batch.values,
            });
            Ok(())
        },
    )?;
    Ok(chunks)
}

/// Visit native projected chunks without retaining previous decoded batches.
/// A single projection aligns timestamps and dictionary codes in stored row
/// order. Returning an error stops the iterator and preserves its identity.
pub(crate) fn visit_blob_dict_chunks(
    blob: &BlobHandle,
    name: &str,
    range: std::ops::Range<u64>,
    include_timestamps: bool,
    visitor: &mut dyn FnMut(DictColumnBatch) -> anyhow::Result<()>,
) -> Result<()> {
    crate::check_read_cancelled()?;
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    visit_vortex_dict_chunks(
        &runtime,
        &session,
        &vxf,
        name,
        range,
        include_timestamps,
        visitor,
    )
}

fn visit_vortex_dict_chunks(
    runtime: &SingleThreadRuntime,
    session: &VortexSession,
    vxf: &VortexFile,
    name: &str,
    range: std::ops::Range<u64>,
    include_timestamps: bool,
    visitor: &mut dyn FnMut(DictColumnBatch) -> anyhow::Result<()>,
) -> Result<()> {
    use arrow::array::{cast::AsArray, types::UInt64Type};
    use vortex::{
        array::arrays::{Struct, struct_::StructArrayExt},
        layout::scan::{scan_builder::referenced_field_masks, split_by::SplitBy},
    };

    if range.start > range.end || range.end > vxf.row_count() {
        return Err(VixError::Malformed(format!(
            "dictionary row range {range:?} exceeds {} rows",
            vxf.row_count()
        )));
    }
    crate::check_read_cancelled()?;
    let mut columns = vec![name];
    if include_timestamps && name != crate::writer::TIMESTAMP_COL_NAME {
        columns.push(crate::writer::TIMESTAMP_COL_NAME);
    }
    let projection = select(columns, root());
    let boundaries = {
        let layout_reader = vxf.layout_reader()?;
        let masks = referenced_field_masks(&projection.bind(vxf.dtype())?, None)?;
        SplitBy::Layout.splits(layout_reader.as_ref(), &range, &masks)?
    };
    let values_type = session
        .arrow()
        .to_arrow_schema(&projection.return_dtype(vxf.dtype())?)?
        .field_with_name(name)
        .map_err(|_| VixError::Malformed(format!("blob is missing column {name:?}")))?
        .data_type()
        .clone();
    let dict_type = DataType::Dictionary(Box::new(DataType::UInt64), Box::new(values_type));
    let mut row_offset = range.start;
    for window in boundaries.windows(2) {
        crate::check_read_cancelled()?;
        let window_end = window[1];
        // Native scan execution registers all planned segment reads BEFORE
        // task concurrency applies. Submit only one natural row window, not
        // the whole file. A fresh layout reader also releases cached decoded
        // dictionary values when this window finishes instead of accumulating
        // the values from every preceding physical dictionary.
        let scan = vxf.scan()?
            .with_projection(projection.bind(vxf.dtype())?)
            .with_row_range(window[0]..window_end)
            .with_ordered(true)
            // The outer projected natural grid already bounds this window.
            .with_split_by(SplitBy::RowCount(usize::MAX));
        let mut chunks = scan.into_array_iter(runtime)?;
        loop {
            crate::check_read_cancelled()?;
            let Some(array) = chunks.next() else { break };
            let array = array?;
            crate::check_read_cancelled()?;
            let chunk = array.as_typed::<Struct>().ok_or_else(|| {
                VixError::Malformed("projected scan did not produce a struct array".to_string())
            })?;
            let field = chunk
                .unmasked_field_by_name(name)
                .map_err(|e| VixError::Malformed(format!("column {name:?}: {e}")))?
                .clone();
            let target = Field::new("", dict_type.clone(), field.dtype().is_nullable());
            let mut ctx = session.create_execution_ctx();
            let arrow_array = session
                .arrow()
                .execute_arrow(field, Some(&target), &mut ctx)?;
            let dict = arrow_array
                .as_dictionary_opt::<UInt64Type>()
                .ok_or_else(|| {
                    VixError::Malformed(format!(
                        "column {name:?} did not convert to a u64-keyed dictionary"
                    ))
                })?;
            let timestamps = if include_timestamps {
                let field = chunk
                    .unmasked_field_by_name(crate::writer::TIMESTAMP_COL_NAME)
                    .map_err(|e| VixError::Malformed(format!("timestamp column: {e}")))?
                    .clone();
                let target = Field::new("", DataType::Int64, field.dtype().is_nullable());
                let array = session
                    .arrow()
                    .execute_arrow(field, Some(&target), &mut ctx)?;
                Some(
                    array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .cloned()
                        .ok_or_else(|| {
                            VixError::Malformed(
                                "timestamp column did not convert to Int64".to_string(),
                            )
                        })?,
                )
            } else {
                None
            };
            let rows = dict.len() as u64;
            if rows > window_end - row_offset
                || timestamps.as_ref().is_some_and(|ts| ts.len() != dict.len())
            {
                return Err(VixError::Malformed(
                    "dictionary scan returned misaligned rows".to_string(),
                ));
            }
            crate::check_read_cancelled()?;
            visitor(DictColumnBatch {
                row_offset,
                timestamps,
                codes: dict.keys().clone(),
                values: Arc::clone(dict.values()),
            })
            .map_err(VixError::Callback)?;
            row_offset += rows;
        }
        if row_offset != window_end {
            return Err(VixError::Malformed(format!(
                "dictionary window ended at row {row_offset}, expected {window_end}"
            )));
        }
    }
    if row_offset != range.end {
        return Err(VixError::Malformed(format!(
            "dictionary scan ended at row {row_offset}, expected {}",
            range.end
        )));
    }
    Ok(())
}

/// M17 item 2: per-chunk encoding class of the composite-bloom coverage
/// scan (`hash_blob_column_bloom_encoded`) — the prod probe for how much of
/// the demoted-field byte volume rides each fast path.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BloomEncodingCensus {
    /// Chunks served by the DICT arm (only the chunk dictionary decoded;
    /// each referenced distinct value hashed once).
    pub dict_chunks: u64,
    /// Chunks served by the FSST arm (bulk symbol-table decompress, raw
    /// byte slices hashed — no views, no arrow, no utf8 revalidation).
    pub fsst_chunks: u64,
    /// Chunks on the fallback arm (canonical decode, per-row hashing —
    /// exactly the pre-M17 work for that chunk).
    pub other_chunks: u64,
}

impl BloomEncodingCensus {
    pub fn absorb(&mut self, other: BloomEncodingCensus) {
        self.dict_chunks += other.dict_chunks;
        self.fsst_chunks += other.fsst_chunks;
        self.other_chunks += other.other_chunks;
    }

    pub fn chunks(&self) -> u64 {
        self.dict_chunks + self.fsst_chunks + self.other_chunks
    }
}

/// M17 item 2: hash one string-family column's values off its ENCODED
/// chunks for the #52 composite-bloom coverage scan — the M12 measurement
/// left the scan decode-bandwidth-bound (6.0s of a 14s merge wall was
/// decode-to-hash of demoted ID columns), and bloom membership only needs
/// each DISTINCT value's bytes once.
///
/// Per chunk, by stored encoding class (after stripping the dict layout
/// reader's runtime `Shared` wrapper):
/// - **Dict**: decode ONLY the (small) values array + the codes; hash each value REFERENCED by a
///   valid code once — set membership is idempotent, and restricting to referenced+valid+non-null
///   values keeps the hash SET exactly equal to the per-row path (sliced or partially-referenced
///   dictionaries never leak absent values into the bloom).
/// - **FSST**: ONE bulk decompress of the chunk's compressed heap (the same call canonicalization
///   makes), then hash raw byte slices straight off it by the uncompressed-lengths walk — no view
///   building, no arrow conversion, no utf8 revalidation (values were validated at encode).
/// - **anything else**: canonical decode to a Utf8 arrow array and hash per non-null row — the
///   pre-M17 work, chunk-scoped.
///
/// Every arm feeds `observe` NON-NULL raw value bytes; the caller's sink
/// applies THE value policy (len gate + composite key + hash), so coverage
/// is bit-identical to the decoded-column scan by construction (pinned).
/// A non-string-family column hashes nothing (the decoded path's
/// [`StringColumn`] gate) and reports zero chunks.
pub(crate) fn hash_blob_column_bloom_encoded(
    blob: &BlobHandle,
    name: &str,
    observe: &mut dyn FnMut(&[u8]),
) -> Result<BloomEncodingCensus> {
    use arrow::array::StringArray;
    use vortex::{
        array::{
            arrays::{
                Dict, Struct, dict::DictArraySlotsExt, struct_::StructArrayExt,
                varbin::VarBinArrayExt,
            },
            validity::Validity,
        },
        encodings::fsst::{FSST, FSSTArrayExt, FSSTArraySlotsExt},
    };

    let mut census = BloomEncodingCensus::default();
    let setup = NativeReadSetup::new()?;
    let runtime = SingleThreadRuntime::default();
    let session = setup.session(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob)?;
    let scan = vxf
        .scan()?
        .with_projection(select(vec![name], root()).bind(vxf.dtype())?);
    // the decoded path hashes nothing for non-string columns
    // (StringColumn::try_new returns None) — parity demands the same here
    let stored_type = session
        .arrow()
        .to_arrow_schema(&scan.dtype()?)?
        .field_with_name(name)
        .map_err(|_| VixError::Malformed(format!("blob is missing column {name:?}")))?
        .data_type()
        .clone();
    if !matches!(
        stored_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Ok(census);
    }
    let to_utf8 = |field: &ArrayRef, session: &VortexSession| -> Result<StringArray> {
        let target = Field::new("", DataType::Utf8, field.dtype().is_nullable());
        let mut ctx = session.create_execution_ctx();
        let arrow_array = session
            .arrow()
            .execute_arrow(field.clone(), Some(&target), &mut ctx)?;
        arrow_array
            .as_any()
            .downcast_ref::<StringArray>()
            .cloned()
            .ok_or_else(|| VixError::Malformed(format!("column {name:?} did not convert to Utf8")))
    };
    for array in scan.into_array_iter(&runtime)? {
        let array = array?;
        if array.is_empty() {
            continue;
        }
        let field = array
            .as_typed::<Struct>()
            .ok_or_else(|| {
                VixError::Malformed("projected scan did not produce a struct array".to_string())
            })?
            .unmasked_field_by_name(name)
            .map_err(|e| VixError::Malformed(format!("column {name:?}: {e}")))?
            .clone();
        let rows = field.len();
        // unwrap execution-cache wrappers so the stored encoding is visible
        let stored = match field.as_typed::<vortex::layout::arrays::shared::Shared>() {
            Some(shared) => shared.source().clone(),
            None => field.clone(),
        };

        // DICT arm: values decoded once, codes as u64 + validity
        if let Some(dict) = stored.as_typed::<Dict>() {
            let values = to_utf8(dict.values(), &session);
            let codes = {
                let codes_target = Field::new("", DataType::UInt64, true);
                let mut ctx = session.create_execution_ctx();
                session
                    .arrow()
                    .execute_arrow(dict.codes().clone(), Some(&codes_target), &mut ctx)
                    .ok()
                    .and_then(|a| a.as_any().downcast_ref::<UInt64Array>().cloned())
            };
            if let (Ok(values), Some(codes)) = (values, codes)
                && codes.len() == rows
            {
                let mut referenced = vec![false; values.len()];
                for i in 0..codes.len() {
                    if codes.is_null(i) {
                        continue;
                    }
                    let code = codes.value(i) as usize;
                    if let Some(slot) = referenced.get_mut(code) {
                        *slot = true;
                    }
                }
                for (index, seen) in referenced.iter().enumerate() {
                    if *seen && !values.is_null(index) {
                        observe(values.value(index).as_bytes());
                    }
                }
                census.dict_chunks += 1;
                continue;
            }
            // conversion failure: fall through to the canonical arm
        }

        // FSST arm: bulk decompress + lengths walk (canonicalize_fsst's
        // exact decompression, minus the view/arrow materialization)
        if let Some(fsst) = stored.as_typed::<FSST>() {
            let handled = (|| -> Result<bool> {
                let codes = fsst.codes();
                let validity = codes.varbin_validity();
                if matches!(validity, Validity::AllInvalid) {
                    return Ok(true); // every row null: nothing to hash
                }
                let mask = match &validity {
                    Validity::NonNullable | Validity::AllValid => None,
                    Validity::AllInvalid => unreachable!("handled above"),
                    Validity::Array(_) => {
                        let mut ctx = session.create_execution_ctx();
                        Some(validity.execute_mask(rows, &mut ctx).map_err(|e| {
                            VixError::Malformed(format!("column {name:?} validity: {e}"))
                        })?)
                    }
                };
                let lens = {
                    let lens_target = Field::new("", DataType::UInt64, false);
                    let mut ctx = session.create_execution_ctx();
                    session
                        .arrow()
                        .execute_arrow(
                            fsst.uncompressed_lengths().clone(),
                            Some(&lens_target),
                            &mut ctx,
                        )
                        .ok()
                        .and_then(|a| a.as_any().downcast_ref::<UInt64Array>().cloned())
                };
                let Some(lens) = lens else {
                    return Ok(false); // unexpected lengths shape: canonical arm decides
                };
                if lens.len() != rows || lens.null_count() > 0 {
                    return Ok(false);
                }
                let total: usize = lens.values().iter().map(|&l| l as usize).sum();
                let mut ctx = session.create_execution_ctx();
                let compressed = codes.sliced_bytes(&mut ctx);
                let decompressor = fsst.decompressor();
                let mut heap: Vec<u8> = Vec::with_capacity(total + 7);
                let produced =
                    decompressor.decompress_into(compressed.as_slice(), heap.spare_capacity_mut());
                if produced != total {
                    return Ok(false); // lengths disagree: canonical arm decides
                }
                // SAFETY: decompress_into initialized exactly `produced`
                // bytes of the spare capacity checked above.
                unsafe { heap.set_len(produced) };
                let mut offset = 0usize;
                for row in 0..rows {
                    let len = lens.value(row) as usize;
                    let valid = mask.as_ref().map_or(true, |mask| mask.value(row));
                    if valid {
                        observe(&heap[offset..offset + len]);
                    }
                    offset += len;
                }
                Ok(true)
            })();
            match handled {
                Ok(true) => {
                    census.fsst_chunks += 1;
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    log::debug!(
                        "vix bloom encoded scan: column {name:?} FSST arm fell back to \
                         canonical: {error}"
                    );
                }
            }
        }

        // canonical fallback: the pre-M17 per-row hashing, chunk-scoped
        let values = to_utf8(&field, &session)?;
        for row in 0..values.len() {
            if !values.is_null(row) {
                observe(values.value(row).as_bytes());
            }
        }
        census.other_chunks += 1;
    }
    Ok(census)
}

/// Convert one Vortex struct array chunk into an arrow [`RecordBatch`] with
/// the requested struct `data_type` (local port of
/// `config::utils::parquet::vortex_array_to_record_batch`).
fn vortex_to_record_batch(
    session: &VortexSession,
    array: ArrayRef,
    data_type: &DataType,
) -> Result<RecordBatch> {
    let mut ctx = session.create_execution_ctx();
    let array = crate::zstd_prefix::decode_requested_prefixes(array, &mut ctx)?;
    crate::view_detach::export_record_batch(session, array, data_type, &mut ctx)
}

fn get_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrowArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| VixError::Malformed(format!("blob is missing column {name:?}")))
}

/// Fetch a binary-family column, normalized to `LargeBinary`.
pub(crate) fn column_binary(batch: &RecordBatch, name: &str) -> Result<LargeBinaryArray> {
    let column = cast(get_column(batch, name)?, &DataType::LargeBinary)
        .map_err(|e| VixError::Malformed(format!("column {name:?} is not binary: {e}")))?;
    column
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .cloned()
        .ok_or_else(|| VixError::Malformed(format!("column {name:?} is not binary")))
}

/// Borrow a physically-u32 column's values without casting or copying —
/// the per-batch view for hot column loops (#29's doc_count scans), where
/// [`column_u64`]'s cast + `to_vec` would copy every batch twice. Hard
/// error on any other width: the terms schema has written `doc_count` as
/// `UInt32` since the format epoch (no legacy readers by design).
pub(crate) fn column_u32<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt32Array> {
    let column = get_column(batch, name)?
        .as_any()
        .downcast_ref::<UInt32Array>()
        .ok_or_else(|| {
            VixError::Malformed(format!(
                "column {name:?} is not physically u32 (terms schema drift?)"
            ))
        })?;
    if column.null_count() > 0 {
        return Err(VixError::Malformed(format!(
            "column {name:?} unexpectedly contains nulls"
        )));
    }
    Ok(column)
}

/// Fetch an unsigned integer column as non-null `u64` values.
pub(crate) fn column_u64(batch: &RecordBatch, name: &str) -> Result<Vec<u64>> {
    let column = cast(get_column(batch, name)?, &DataType::UInt64)
        .map_err(|e| VixError::Malformed(format!("column {name:?} is not an integer: {e}")))?;
    let column = column
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| VixError::Malformed(format!("column {name:?} is not an integer")))?;
    if column.null_count() > 0 {
        return Err(VixError::Malformed(format!(
            "column {name:?} unexpectedly contains nulls"
        )));
    }
    Ok(column.values().to_vec())
}

/// M17 throwaway diagnostic (test-only): print one column's stored chunk
/// encoding trees.
#[cfg(test)]
pub(crate) fn probe_column_encodings(docs: &crate::VixDocs, name: &str) {
    use vortex::array::arrays::{Struct, struct_::StructArrayExt};
    let blob = docs.docs_blob_handle();
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let vxf = open_blob(&runtime, &session, blob).unwrap();
    let scan = vxf
        .scan()
        .unwrap()
        .with_projection(select(vec![name], root()).bind(vxf.dtype()).unwrap());
    for (i, array) in scan.into_array_iter(&runtime).unwrap().enumerate() {
        let array = array.unwrap();
        let field = array
            .as_typed::<Struct>()
            .unwrap()
            .unmasked_field_by_name(name)
            .unwrap()
            .clone();
        println!(
            "column {name} chunk {i}: rows={} top={:?} display={}",
            field.len(),
            field.encoding_id(),
            field
        );
        let mut count = 0;
        for node in field.depth_first_traversal() {
            count += 1;
            if count <= 6 {
                println!("   node: {:?}", node.encoding_id());
            }
        }
        println!("   ({count} nodes)");
    }
}
#[cfg(test)]
#[path = "container_footer_tests.rs"]
mod footer_reuse_tests;

#[cfg(test)]
mod json_compat_tests {
    use super::*;
    #[derive(serde::Deserialize)]
    struct LegacyFieldEntry {
        name: String,
        types: Vec<String>,
    }

    fn assert_fields_compat(raw: &str) {
        let expected: Result<Vec<LegacyFieldEntry>, _> = serde_json::from_str(raw);
        let actual: Result<Vec<FieldEntry>, _> = serde_json::from_str(raw);
        assert_eq!(expected.is_ok(), actual.is_ok(), "{raw}");
        if let Ok(expected) = expected {
            let actual = actual.unwrap();
            assert_eq!(expected.len(), actual.len(), "{raw}");
            for (expected, actual) in expected.iter().zip(&actual) {
                assert_eq!(expected.name, actual.name, "{raw}");
                let flags = expected
                    .types
                    .iter()
                    .fold(0, |bits, ty| bits | FieldTypeFlags::from_wire(ty).0);
                assert_eq!(flags, actual.types.0, "{raw}");
                assert_eq!(
                    serde_json::to_string(&FieldTypeFlags(flags)).unwrap(),
                    serde_json::to_string(&actual.types).unwrap(),
                    "{raw}"
                );
            }
        }
    }

    #[test]
    fn fields_json_compat_known_unknown_and_escaped_types() {
        for raw in [
            "[]",
            r#"[{"name":"legacy","types":[]}]"#,
            r#"[{"name":"x","types":["term","fts","cs","bloom","bf"]}]"#,
            r#"[{"name":"x","types":["term","term","unknown","","TERM"]}]"#,
            r#"[{"name":"\u65e5\"\\\n","types":["\u0074erm","f\u0074s","c\u0073","\u0062loom","b\u0066","new\nflag"]}]"#,
            r#"[{"name":"same","types":["cs"]},{"name":"same","types":["fts"]}]"#,
            r#"[{"types":["term"],"extra":{"future":[1,2]},"name":"x"}]"#,
            r#"[["sequence",["term","cs"]]]"#,
        ] {
            assert_fields_compat(raw);
        }
    }

    #[test]
    fn fields_json_compat_rejects_malformed_input() {
        for raw in [
            "",
            "null",
            "{}",
            "[null]",
            "[{}]",
            r#"[{"name":"x"}]"#,
            r#"[{"types":[]}]"#,
            r#"[{"name":null,"types":[]}]"#,
            r#"[{"name":"x","types":null}]"#,
            r#"[{"name":"x","types":"term"}]"#,
            r#"[{"name":"x","types":[1]}]"#,
            r#"[{"name":"x","types":[null]}]"#,
            r#"[{"name":"x","types":[{}]}]"#,
            r#"[{"name":"x","types":[[]]}]"#,
            r#"[{"name":"x","types":["\uD800"]}]"#,
            r#"[{"name":"x","name":"y","types":[]}]"#,
            r#"[{"name":"x","types":[],"types":["cs"]}]"#,
            r#"[{"name":"x","types":["term",]}]"#,
            r#"[] false"#,
        ] {
            assert_fields_compat(raw);
        }
    }
}
