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

//! `.vix` core-file reader and query evaluation.
//!
//! [`VixReader::open`] parses the puffin envelope from in-memory bytes;
//! [`VixReader::open_ranged`] parses it from a [`VixRangeSource`] instead
//! (one tail fetch for the puffin footer — two when the footer payload
//! exceeds the 64 KiB tail window). Dictionary directories and encoded
//! key blocks load lazily. Active point leaves resolve together by physical
//! block offset, scanning each selected block once before releasing a bounded
//! fetch batch. The reader retains only its bounded encoded-block cache,
//! never a whole query's decoded dictionary. Matching global term ordinals
//! select the `postings` rows that are unioned into a per-document bitmap.
//! Field-qualified operations use optional
//! field-page metadata to fetch only enclosing dictionary restart pages;
//! legacy files retain the full-directory path. Unscoped pattern scans
//! and [`VixReader::for_each_term`] still walk the complete dictionary.
//!
//! Beyond the term index, core files expose:
//!
//! - the `docs` blob ([`VixReader::read_source`], [`VixReader::read_docs_column`],
//!   [`VixReader::read_docs_column_rows`]); the column-store reads ([`VixReader::read_column`], …)
//!   route to it. Ranged readers open the `docs` blob lazily — a pure index query never touches it,
//! - key terms ([`VixReader::key_exists`], [`VixReader::keys_with_prefix`],
//!   [`VixQuery::KeyExists`]) — value scans skip the reserved `\x00\xFF\xFF`-suffixed keys,
//! - dictionary-only per-value doc counts ([`VixReader::field_value_counts`], reconciled against
//!   the field's key term),
//! - dense elision: a term whose `doc_count` equals the file row count has an empty postings blob
//!   and decodes to the all-ones bitmap.
//!
//! Files whose `version` property is not the supported value are rejected
//! at open with a clear "unsupported .vix format" error; unknown extra
//! properties are ignored.
//!
//! The API is synchronous: every vortex read drives a fresh single-thread
//! runtime over the blob (in-memory reads, or ranged fetches awaited on
//! that runtime). Ranged entry points block on fetches, so they belong on
//! blocking threads — never on an async executor.

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{
        Array, ArrayRef as ArrowArrayRef, BooleanBufferBuilder, Int64Array, StringArray,
        new_empty_array,
    },
    buffer::BooleanBuffer,
    compute::cast,
    datatypes::{DataType, Field, SchemaRef},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use levenshtein_automata::{Distance, LevenshteinAutomatonBuilder};
use parking_lot::Mutex;
use tantivy_fst::{Automaton, Regex};

use crate::{
    container::{
        BlobHandle, DEFAULT_TAIL_FETCH_BYTES, DICT_LAYOUT_BLOCKS, FIELD_TYPE_BLOOM, FIELD_TYPE_CS,
        FIELD_TYPE_FTS, FIELD_TYPE_TERM, FieldEntry, PROP_COLUMNS, PROP_DICT_LAYOUT, PROP_FIELDS,
        PROP_OVERSIZE_SKIPS, PROP_PARTIAL_FIELDS, PROP_PLIST_MIN_DOCS, PROP_ROW_COUNT,
        PROP_ROW_GROUP_SIZE, PROP_ROW_ORDER, PROP_TERM_COUNT, PROP_TOKENIZER, PROP_ZONE_MAP,
        RowOrder, RowSelection, VixContainer, ZoneEntry, column_binary, column_u32, column_u64,
        parse_container, parse_container_pair_ranged, parse_container_ranged_with_tail,
        require_supported_data_format, require_supported_index_format, scan_blob,
        scan_blob_dict_column, scan_blob_streaming, visit_blob_dict_chunks,
    },
    error::{Result, VixError},
    numeric::is_numeric_value_token,
    postings,
    query::{KEY_FIELD_ID, VixQuery, split_key, write_composite},
    sidecar_meta::{FieldTable, SidecarMeta},
    source::{VixRangeSource, check_read_cancelled, compact_bytes},
    writer::{NON_INDEXED_COLS, SOURCE_COL_NAME, TIMESTAMP_COL_NAME},
};

/// Writer-verified raw-value term disjointness; legacy/ambiguous sidecars
/// omit this proof and must retain postings unions.
pub(crate) const RAW_VALUE_TERMS_DISJOINT_PROPERTY: &str = "raw_value_terms_disjoint_v1";

/// Exact per-value document counts of one field, as returned by
/// [`VixReader::field_value_counts`]: `(raw value bytes, doc_count)` pairs
/// in ascending byte order.
pub type FieldValueCounts = Vec<(Vec<u8>, u64)>;

/// Per-term callback of [`VixReader::for_each_term`]:
/// `(raw composite key, doc_count, sorted doc ids)`.
pub type TermVisitor<'a> = dyn FnMut(&[u8], u64, &[u32]) -> anyhow::Result<()> + 'a;

/// One chunk of a docs column in dictionary form, as returned by
/// [`VixReader::read_docs_column_dict`]: `codes[i]` indexes into `values`
/// (a null code = a null row). Value sets are per chunk — consecutive
/// chunks may differ, and an entry is not guaranteed to be referenced.
pub struct DocsDictChunk {
    /// Per-row dictionary code, `None` for null rows.
    pub codes: arrow::array::UInt64Array,
    /// The chunk's distinct values in their stored arrow type.
    pub values: ArrowArrayRef,
}

/// Aligned, bounded dictionary/timestamp batch from a docs row range.
pub struct DocsDictBatch {
    /// Global row offset in the data object.
    pub row_offset: u64,
    pub timestamps: Option<Int64Array>,
    pub codes: arrow::array::UInt64Array,
    pub values: ArrowArrayRef,
}

/// Receives committed reader memory growth. Implementations may evict their
/// cache entry; callbacks run without reader or subscription locks held.
pub trait ReaderMemoryObserver: Send + Sync {
    fn memory_changed(&self, reader_bytes: usize);
}

/// Shared with lazy ranged footers; does not own a reader or its observers.
pub(crate) struct ReaderMemory {
    bytes: AtomicUsize,
    /// Retained bytes plus all simultaneously pending allocations.
    total: AtomicUsize,
    /// High-water mark of `total`: the most this reader ever charged its
    /// evaluation memory pool at one moment.
    peak: AtomicUsize,
    observers: Mutex<Vec<Weak<dyn ReaderMemoryObserver>>>,
}

impl ReaderMemory {
    pub(crate) fn new() -> Self {
        let base = std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>();
        Self {
            bytes: AtomicUsize::new(base),
            total: AtomicUsize::new(base),
            peak: AtomicUsize::new(base),
            observers: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn add(&self, bytes: usize) {
        self.bytes.fetch_add(bytes, Ordering::AcqRel);
        let total = self.total.fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.peak.fetch_max(total, Ordering::AcqRel);
    }

    pub(crate) fn subtract(&self, bytes: usize) {
        let _ = self
            .bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(bytes))
            });
        let _ = self
            .total
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(bytes))
            });
    }

    pub(crate) fn size(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::Acquire)
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<PendingMemory> {
        self.reserve_with(bytes, |owned| crate::check_read_memory(owned))
    }

    fn try_reserve(self: &Arc<Self>, bytes: usize) -> Result<Option<PendingMemory>> {
        self.try_reserve_with(bytes, crate::source::try_check_read_memory)
    }

    pub(crate) fn try_reserve_with(
        self: &Arc<Self>,
        bytes: usize,
        check: impl FnOnce(usize) -> Result<bool>,
    ) -> Result<Option<PendingMemory>> {
        let previous = self
            .total
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |total| {
                total.checked_add(bytes)
            })
            .map_err(|_| VixError::Malformed("reader memory size overflow".to_string()))?;
        let pending = PendingMemory {
            memory: Arc::clone(self),
            bytes,
        };
        if !check(previous + bytes)? {
            return Ok(None);
        }
        self.peak.fetch_max(previous + bytes, Ordering::AcqRel);
        Ok(Some(pending))
    }

    pub(crate) fn reserve_with(
        self: &Arc<Self>,
        bytes: usize,
        check: impl FnOnce(usize) -> Result<()>,
    ) -> Result<PendingMemory> {
        let previous = self
            .total
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |total| {
                total.checked_add(bytes)
            })
            .map_err(|_| VixError::Malformed("reader memory size overflow".to_string()))?;
        self.peak.fetch_max(previous + bytes, Ordering::AcqRel);
        let pending = PendingMemory {
            memory: Arc::clone(self),
            bytes,
        };
        check(previous + bytes)?;
        Ok(pending)
    }

    fn enter(self: &Arc<Self>) -> crate::source::ReaderMemoryScope {
        crate::source::enter_reader_memory(Arc::clone(self))
    }

    fn observe(self: &Arc<Self>, observer: Weak<dyn ReaderMemoryObserver>) -> Result<()> {
        {
            let mut observers = self.observers.lock();
            let previous = observers.capacity();
            let growth = if observers.len() == observers.capacity() {
                observers
                    .capacity()
                    .max(4)
                    .saturating_mul(2)
                    .saturating_mul(std::mem::size_of::<Weak<dyn ReaderMemoryObserver>>())
            } else {
                0
            };
            let _pending = self.reserve(growth)?;
            observers.retain(|observer| observer.strong_count() != 0);
            observers.push(observer);
            self.add(
                (observers.capacity() - previous)
                    * std::mem::size_of::<Weak<dyn ReaderMemoryObserver>>(),
            );
        }
        // Subscribe before taking the snapshot, so concurrent growth cannot
        // be lost. Cache identities ignore out-of-order smaller observations.
        self.notify();
        Ok(())
    }

    pub(crate) fn notify(&self) {
        let bytes = self.size();
        // Publish every committed change, not merely lifetime peaks. A new
        // cache admission may subscribe after FIFO shrink and needs to see
        // subsequent regrowth even when it remains below an older peak.
        let observers: Vec<_> = {
            let mut observers = self.observers.lock();
            observers.retain(|observer| observer.strong_count() != 0);
            observers.iter().filter_map(Weak::upgrade).collect()
        };
        for observer in observers {
            observer.memory_changed(bytes);
        }
    }
}

/// Pre-allocation ownership. The caller must account published ownership
/// before dropping this guard; temporary allocations must be discarded first.
pub(crate) struct PendingMemory {
    memory: Arc<ReaderMemory>,
    bytes: usize,
}

impl PendingMemory {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn belongs_to(&self, memory: &Arc<ReaderMemory>) -> bool {
        Arc::ptr_eq(&self.memory, memory)
    }

    pub(crate) fn merge(mut self, other: Self) -> Self {
        assert!(Arc::ptr_eq(&self.memory, &other.memory));
        self.bytes += other.bytes;
        // Both reservations remain pending, represented by one guard.
        let mut other = other;
        other.bytes = 0;
        self
    }

    pub(crate) fn own(self, bytes: Bytes) -> Bytes {
        struct Owner {
            bytes: Bytes,
            _pending: PendingMemory,
        }
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        Bytes::from_owner(Owner {
            bytes,
            _pending: self,
        })
    }
}
impl Drop for PendingMemory {
    fn drop(&mut self) {
        self.memory.total.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Scan-local ownership for the same Vortex selection used by the scan fallback.
/// IO and Arrow output are charged after materialization, just like that scan.
pub(crate) struct ResidualReadOperation {
    parent: Option<Arc<dyn crate::VixReadOperation>>,
    memory: Arc<ReaderMemory>,
    max_bytes: u64,
    spent: std::sync::atomic::AtomicU64,
    refused: std::sync::atomic::AtomicBool,
}

impl ResidualReadOperation {
    fn reserve(&self, bytes: usize) -> Result<PendingMemory> {
        let spent = self
            .spent
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |spent| {
                spent
                    .checked_add(bytes as u64)
                    .filter(|next| *next <= self.max_bytes)
            });
        if spent.is_err() {
            self.refused.store(true, Ordering::Release);
            return Err(VixError::InvalidQuery(
                "docs filter byte budget exceeded".into(),
            ));
        }
        self.memory.reserve_with(bytes, |owned| {
            crate::VixReadOperation::check_memory(self, owned)
        })
    }
}

impl crate::VixReadOperation for ResidualReadOperation {
    fn is_cancelled(&self) -> bool {
        self.parent
            .as_ref()
            .is_some_and(|parent| parent.is_cancelled())
    }

    fn check_memory(&self, owned_bytes: usize) -> Result<()> {
        match &self.parent {
            Some(parent) => parent.check_memory(owned_bytes),
            None => Ok(()),
        }
    }

    fn reserve_io(&self, bytes: usize) -> Result<Option<Arc<dyn Send + Sync>>> {
        Ok(Some(Arc::new(self.reserve(bytes)?)))
    }

    fn acquire_decode_permit(&self) -> Result<Option<Box<dyn Send + Sync>>> {
        match &self.parent {
            Some(parent) => parent.acquire_decode_permit(),
            None => Ok(None),
        }
    }
}

/// Temporary query ownership stays admitted until its value is discarded.
struct Admitted<T> {
    value: T,
    _pending: PendingMemory,
}

fn residual_selection_bytes(selected: &BooleanBuffer) -> usize {
    // roaring 0.11: array growth and array/bitmap/run replacement can coexist.
    // Sixteen bytes per value cover both stores plus old/new reallocation buffers.
    // Container Vec growth needs
    // at most 256 bytes per 16-bit key; BTree nodes need at most 2048 bytes per
    // 32-bit partition, including a split. Use the universe as an upper bound
    // on occupied keys so this calculation itself does not allocate.
    selected
        .count_set_bits()
        .saturating_mul(16)
        .saturating_add(selected.len().div_ceil(1 << 16).saturating_mul(256))
        .saturating_add(selected.len().div_ceil(1usize << 32).saturating_mul(2048))
}

impl<T> Admitted<Vec<T>> {
    fn push(&mut self, value: T) -> Result<()> {
        if self.value.len() == self.value.capacity() {
            let capacity = self.value.capacity().max(4).saturating_mul(2);
            // Keep the old allocation admitted throughout reallocation.
            let pending = self
                ._pending
                .memory
                .reserve(capacity.saturating_mul(std::mem::size_of::<T>()))?;
            self.value.reserve_exact(capacity - self.value.len());
            self._pending = pending;
        }
        self.value.push(value);
        Ok(())
    }
}

/// Out-of-row postings records at or below this size are always read whole,
/// in one request. Object storage charges per request (~30 ms, one fetch
/// permit) far more than per byte: the header + skip-group shape costs a
/// second wave and one request per touched group, so it only pays off on
/// multi-MiB lists (a dense token of a multi-million-row file), where the
/// groups a small accumulator touches are a tiny fraction. Prod `.198` cold
/// runs: partial reads of 100–400 KB records halved the bytes but raised
/// physical reads per follower ~10 % with no wall gain.
pub(crate) const PARTIAL_RECORD_MIN_BYTES: u64 = 1024 * 1024;

/// An AND's token dictionary blocks up to this size ride in the SAME
/// round trip as its named point leaves (`field = v`); above it the points
/// go first, so a missing selective point spares the token blocks. Prod
/// `.200` cold runs: each round trip costs ~80 ms of object-store latency
/// per file and the per-file index time is round trips × that; the
/// production shape — a handful of tokens scoped to the FTS fields — plans
/// ~5 blocks / 40 KB, an unscoped match_all over a 1,000-field schema plans
/// megabytes (one block per field).
pub(crate) const MERGED_POINT_WAVE_MAX_BYTES: u64 = 512 * 1024;

/// Bytes one wave of a merged OR point run ([`VixReader::union_point_run`])
/// may plan to fetch: the terms-table chunks one scan reads, or the
/// out-of-row records of one plist round trip, plus the gaps a coalescing
/// read bridges between them. Every wave is reserved in the reader memory
/// before it is fetched and released before the next one, so a long IN list
/// costs `ceil(planned bytes / this)` serial waves at a bounded, accounted
/// peak instead of a scan and a round trip per value. A chunk or record
/// above the bound is a wave of its own. Same bound as one dictionary point
/// wave (`resolve_points_in`).
pub(crate) const POINT_RUN_WAVE_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// Records of one merged OR point-run wave coalesce only across gaps up to
/// this size. The records of an IN list are scattered over their field's
/// plist region with the records of every other value between them; the
/// storage default (1 MiB) would fetch those too, where the per-leaf
/// evaluation reads each record exactly.
const POINT_RUN_PLIST_GAP_BYTES: u64 = 64 * 1024;

/// One terms-table chunk a merged OR point run reads.
struct PointRunChunk {
    /// End of the chunk's run in the sorted ordinals of the point run.
    end: usize,
    /// Bytes of its `doc_count` and `postings` segments.
    bytes: u64,
    /// The blob window from its first segment to its last.
    span: Range<u64>,
}

/// Initial footer read of a detached docs open ([`VixReader::detached_docs`]):
/// the docs blob's Vortex layout grows with columns × chunks — 996 KB on a
/// 2,233-column / 65-chunk production file, 476 KB on a 539-column /
/// ~230-chunk one — so the 256 KiB default costs a second `NeedMoreData`
/// round trip on exactly the files the residual filter runs on. 1 MiB covers
/// both in one trip; a smaller blob is clamped, a larger layout still pays
/// the one prefix read.
pub const DETACHED_DOCS_FOOTER_READ_BYTES: u64 = 1024 * 1024;

/// Most candidate rows a docs point read takes
/// ([`VixReader::read_docs_columns_rows`]); a held-back walk with more
/// candidates walks its dictionary.
const DOCS_POINT_READ_MAX_ROWS: usize = 65_536;

/// Column verification must be estimated at no more than this fraction of
/// the dictionary walk it replaces (`1/2`): headroom for the estimate's
/// errors — prefix compression that shrinks the encoded dictionary below
/// the raw-key block target, column encodings fatter than their distinct
/// bytes — so a verified leaf is never the slower route by a wide margin.
const WALK_VERIFY_MARGIN: u64 = 2;

/// Most bytes one verification may be estimated at, whatever the walk
/// would cost: the fetched segments stay owned by the detached docs handle
/// until the leaf is decided, and that ownership grows the evaluation's
/// byte-gate lease (`EvaluationMemory::check` in the search layer) — a
/// growth the gate may refuse under fan-out, which turns the file into a
/// scan. The walk streams through a bounded block cache instead. 64 MiB
/// is ~100 production chunks of a near-unique body column.
const WALK_VERIFY_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Least bytes one touched docs chunk is charged in the verification
/// estimate — one dictionary block's worth, the walk's own read unit — so
/// a chunk whose dictionary share rounds to nothing still costs a read.
/// Measured 2026-10-07 on a prod `apisix` pair (828k rows, 197 chunks of
/// ~4,200 rows): `request.body` segments were 180 KB–2.8 MB per touched
/// chunk against a 630 KB dictionary-share estimate, so the share, not a
/// floor, carries the estimate on production chunk sizes.
const DOCS_SEGMENT_MIN_BYTES: u64 = crate::dict_blocks::BLOCK_TARGET_BYTES as u64;

/// A wave-2 leaf held back from its dictionary walk (see
/// [`VixReader::walk_verify_plan`]).
pub(crate) struct WalkPlan<'q> {
    /// The walked term field's name — the docs column verification reads.
    pub(crate) field: &'q str,
    /// Estimated bytes the walk would read (see [`VixReader::walk_verify_plan`]).
    pub(crate) walk_bytes: u64,
}

enum PointNotTerm<'q> {
    Exact { field: &'q str, token: &'q [u8] },
    KeyExists { path: &'q str },
}

fn is_point_not_query(query: &VixQuery) -> bool {
    let VixQuery::Not(inner) = query else {
        return false;
    };
    let mut stack = vec![inner.as_ref()];
    while let Some(node) = stack.pop() {
        match node {
            VixQuery::Exact { .. } | VixQuery::KeyExists { .. } => {}
            VixQuery::Or(arms) => {
                for arm in arms {
                    stack.push(arm);
                }
            }
            _ => return false,
        }
    }
    true
}

fn collect_point_not_terms<'q>(
    query: &'q VixQuery,
    out: &mut Admitted<Vec<PointNotTerm<'q>>>,
) -> Result<bool> {
    let VixQuery::Not(inner) = query else {
        return Ok(false);
    };
    let mut stack = vec![inner.as_ref()];
    while let Some(node) = stack.pop() {
        match node {
            VixQuery::Exact { field, token } => {
                out.push(PointNotTerm::Exact {
                    field: field.as_str(),
                    token: token.as_slice(),
                })?;
            }
            VixQuery::KeyExists { path } => {
                out.push(PointNotTerm::KeyExists {
                    path: path.as_str(),
                })?;
            }
            VixQuery::Or(arms) => {
                for arm in arms.iter().rev() {
                    stack.push(arm);
                }
            }
            _ => return Ok(false),
        }
    }
    Ok(true)
}

fn collect_bitset_doc_ids(bits: &[u64], n_rows: usize, count_hint: usize) -> Vec<u32> {
    let mut ids = Vec::with_capacity(count_hint);
    for (word_idx, &word) in bits.iter().enumerate() {
        let mut w = word;
        let base = word_idx * 64;
        while w != 0 {
            let tz = w.trailing_zeros() as usize;
            let row = base + tz;
            if row < n_rows {
                ids.push(row as u32);
            }
            w &= w - 1;
        }
    }
    ids
}

/// One terms-table cell as read by the batched AND intersection.
enum TermCell {
    /// `doc_count == 0`: nothing to decode.
    Empty,
    /// Dense elision (`doc_count == row_count`, empty blob): all rows.
    Dense,
    /// In-row postings blob (rare term): decodes with no further IO.
    Inline { doc_count: u64, blob: Bytes },
    /// Out-of-row record addressed by a plist pointer cell (`offset, end`).
    Pointer { doc_count: u64, window: (u64, u64) },
}

/// One AND leaf after the terms scan: the union-position of each of its
/// cells, its summed `doc_count` (selectivity estimate), and whether any
/// cell lives out-of-row.
struct LeafPlan {
    cells: Vec<usize>,
    docs: u64,
    pointer: bool,
}

/// Cold read plan (D1): a field's contiguous dictionary key-block run is
/// fetched whole in the field-scoped bundle up to this many bytes; a wider
/// run contributes only the predecessor blocks of the keys being resolved,
/// as the point lookups would fetch on their own.
const PREFETCH_FIELD_BLOCKS_MAX_BYTES: u64 = 1024 * 1024;

/// Cold read plan (D1): the `doc_count` leaves of a field's ordinal span are
/// fetched ahead of the count scans up to this many leaf bytes per
/// evaluation; wider spans read their leaves on demand.
const PREFETCH_DOC_COUNT_MAX_BYTES: u64 = 256 * 1024;

/// Whole-`dict` promotion bound: a ranged `dict` (block index) blob up to
/// this many bytes is fetched WHOLE in one read on the first field/dict
/// index need and retained for the reader's lifetime (metadata — every
/// later index build slices it with zero IO, including after `demote`).
/// Prod `dict` blobs are 100-200 KB. Above the bound (merged sidecars with
/// millions of terms), builds keep today's windowed probes so a single
/// tiny field lookup never pays a multi-MB fetch.
pub(crate) const DICT_RESIDENT_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Cold read plan (D1): a point lookup (one exact term, an IN list) fetches
/// its field's `doc_count` leaves ahead only when they fit one concurrent
/// wave, so the bundle never costs more round trips than the leaf read it
/// replaces. Range scans (top-k) read every leaf of their span regardless.
const PREFETCH_LEAF_CONCURRENCY: usize = crate::source::FETCH_CONCURRENCY;

/// Operation-scoped state of one field-scoped prefetch over the terms blob:
/// the overlay the IO bridge consults, its admission, and the lazily mapped
/// `doc_count` leaf table (`None` until the footer is resident; a `None`
/// table for a layout the planner does not understand). The table holds only
/// the leaves of the ordinal spans it was mapped for, kept next to it.
struct FieldPrefetch {
    windows: Arc<crate::source::PrefetchedWindows>,
    leaves: Option<(Vec<Range<u64>>, Option<Vec<crate::container::ColumnLeaf>>)>,
    pending: Option<PendingMemory>,
    _scope: crate::source::PrefetchScope,
}

#[derive(Clone, Copy)]
struct PointTarget {
    offset: u64,
    end: u64,
    first_ordinal: u64,
    field_id: u16,
    leaf: usize,
}

/// A dense term's out-of-row postings opened for rank-based consumption:
/// windowed counts and chunk-bounded walks without materializing a bitmap.
/// Obtained via [`VixReader::single_term_plist_cursor`].
pub struct PlistCursor {
    record: PlistCursorRecord,
    doc_count: u64,
}

enum PlistCursorRecord {
    Memory(Bytes),
    Ranged {
        source: Arc<dyn VixRangeSource>,
        /// Absolute record range inside `source`.
        range: Range<u64>,
        /// The resident record prefix. It always contains the full skip
        /// header and normally carries the first few postings groups too.
        prefix: Bytes,
        header_len: usize,
        reuse: Option<PlistCursorReuse>,
    },
    V2Memory {
        record: Bytes,
        row_count: u32,
    },
    V2Ranged {
        source: Arc<dyn VixRangeSource>,
        range: Range<u64>,
        prefix: Bytes,
        header: crate::vxi_v2::PostingV2Header,
        row_count: u32,
    },
}

const PLIST_CURSOR_REUSE_MAX_BYTES: usize = 1024 * 1024;

struct PlistCursorReuse {
    memory: Arc<ReaderMemory>,
    window: OnceLock<(Range<u64>, Bytes)>,
}

impl PlistCursorReuse {
    fn new(memory: Arc<ReaderMemory>) -> Self {
        Self {
            memory,
            window: OnceLock::new(),
        }
    }

    fn get(&self, range: &Range<u64>) -> Option<Bytes> {
        let (owned, bytes) = self.window.get()?;
        (owned.start <= range.start && range.end <= owned.end).then(|| {
            bytes.slice((range.start - owned.start) as usize..(range.end - owned.start) as usize)
        })
    }

    fn fetch_ranks(
        &self,
        source: &dyn VixRangeSource,
        ranges: &[Range<u64>],
    ) -> Result<Option<Vec<Bytes>>> {
        if self.window.get().is_some() {
            return Ok(None);
        }
        let Some(start) = ranges.iter().map(|range| range.start).min() else {
            return Ok(None);
        };
        let end = ranges.iter().map(|range| range.end).max().unwrap_or(start);
        let Some(length) = end.checked_sub(start).and_then(|n| usize::try_from(n).ok()) else {
            return Ok(None);
        };
        if length > PLIST_CURSOR_REUSE_MAX_BYTES {
            return Ok(None);
        }
        // Account the cursor metadata, Bytes owner and reference-count storage.
        let overhead = std::mem::size_of::<Self>()
            + std::mem::size_of::<PendingMemory>()
            + std::mem::size_of::<Bytes>()
            + 4 * std::mem::size_of::<usize>();
        // Admit both the fetch and its compact copy before allocating either.
        // Rejection only disables reuse; the original sparse read still works.
        let Some(fetch_pending) = self.memory.try_reserve(length)? else {
            return Ok(None);
        };
        let Some(pending) = self.memory.try_reserve(length + overhead)? else {
            return Ok(None);
        };
        // A bounded envelope preserves the gaps that a coalescing source would
        // otherwise discard when it returns only the requested rank groups.
        let fetched =
            crate::source::block_fetch_many(source, std::iter::once(start..end).collect())?;
        let bytes = pending.own(Bytes::copy_from_slice(&fetched[0]));
        drop(fetched);
        drop(fetch_pending);
        let windows = ranges
            .iter()
            .map(|range| bytes.slice((range.start - start) as usize..(range.end - start) as usize))
            .collect();
        // Losing concurrent fills keep their charge through the returned slices.
        // Only one window survives the rank call; no lock is held during IO.
        let _ = self.window.set((start..end, bytes));
        Ok(Some(windows))
    }
}

impl PlistCursor {
    /// Total ids in the list (the term's `doc_count`).
    pub fn doc_count(&self) -> u64 {
        self.doc_count
    }

    fn doc_count_usize(&self) -> anyhow::Result<usize> {
        usize::try_from(self.doc_count)
            .map_err(|_| anyhow::anyhow!("plist doc_count {} overflows usize", self.doc_count))
    }

    fn ranged_window(
        source: &Arc<dyn VixRangeSource>,
        record: &Range<u64>,
        prefix: &Bytes,
        relative: &Range<usize>,
        reuse: Option<&PlistCursorReuse>,
    ) -> Result<Bytes> {
        if relative.end <= prefix.len() {
            return Ok(prefix.slice(relative.clone()));
        }
        let start = record
            .start
            .checked_add(relative.start as u64)
            .ok_or_else(|| VixError::Malformed("plist window start overflows u64".to_string()))?;
        let end = record
            .start
            .checked_add(relative.end as u64)
            .filter(|&end| end <= record.end)
            .ok_or_else(|| VixError::Malformed("plist window exceeds its record".to_string()))?;
        if let Some(bytes) = reuse.and_then(|reuse| reuse.get(&(start..end))) {
            return Ok(bytes);
        }
        crate::source::block_fetch(source.as_ref(), start..end)
    }

    /// Several ranks in input order. Ranged readers deduplicate equal skip
    /// groups and fetch every missing group through one `fetch_many` round
    /// trip, which is the histogram path's normal consumption shape.
    pub fn ranks(&self, targets: &[u32]) -> anyhow::Result<Vec<u64>> {
        check_read_cancelled()?;
        let doc_count = self.doc_count_usize()?;
        match &self.record {
            PlistCursorRecord::Memory(record) => targets
                .iter()
                .map(|&target| {
                    check_read_cancelled()?;
                    postings::rank_at(record, doc_count, target).map_err(anyhow::Error::from)
                })
                .collect(),
            PlistCursorRecord::Ranged {
                source,
                range,
                prefix,
                header_len,
                reuse,
            } => {
                let record_len = usize::try_from(range.end - range.start)
                    .map_err(|_| anyhow::anyhow!("plist record length overflows usize"))?;
                let header = &prefix[..*header_len];
                let plans: Vec<_> = targets
                    .iter()
                    .map(|&target| {
                        postings::plan_rank(header, record_len, doc_count, target)
                            .map_err(anyhow::Error::from)
                    })
                    .collect::<anyhow::Result<_>>()?;

                let mut unique = Vec::<Range<usize>>::new();
                let mut unique_by_range = HashMap::<(usize, usize), usize>::new();
                let mut plan_windows = Vec::with_capacity(plans.len());
                for plan in &plans {
                    let postings::RankPlan::Decode {
                        range: relative, ..
                    } = plan
                    else {
                        plan_windows.push(None);
                        continue;
                    };
                    let key = (relative.start, relative.end);
                    let index = *unique_by_range.entry(key).or_insert_with(|| {
                        let index = unique.len();
                        unique.push(relative.clone());
                        index
                    });
                    plan_windows.push(Some(index));
                }

                let mut windows: Vec<Option<Bytes>> = vec![None; unique.len()];
                let mut remote_indices = Vec::new();
                let mut remote_ranges = Vec::new();
                for (index, relative) in unique.iter().enumerate() {
                    if relative.end <= prefix.len() {
                        windows[index] = Some(prefix.slice(relative.clone()));
                        continue;
                    }
                    let start = range
                        .start
                        .checked_add(relative.start as u64)
                        .ok_or_else(|| anyhow::anyhow!("plist window start overflows u64"))?;
                    let end = range
                        .start
                        .checked_add(relative.end as u64)
                        .filter(|&end| end <= range.end)
                        .ok_or_else(|| anyhow::anyhow!("plist window exceeds its record"))?;
                    if let Some(bytes) = reuse.as_ref().and_then(|reuse| reuse.get(&(start..end))) {
                        windows[index] = Some(bytes);
                        continue;
                    }
                    remote_indices.push(index);
                    remote_ranges.push(start..end);
                }
                if !remote_ranges.is_empty() {
                    let reused = reuse
                        .as_ref()
                        .map(|reuse| reuse.fetch_ranks(source.as_ref(), &remote_ranges))
                        .transpose()?
                        .flatten();
                    let fetched = match reused {
                        Some(fetched) => fetched,
                        None => crate::source::block_fetch_many(source.as_ref(), remote_ranges)?,
                    };
                    for (index, bytes) in remote_indices.into_iter().zip(fetched) {
                        windows[index] = Some(bytes);
                    }
                }

                plans
                    .iter()
                    .zip(targets)
                    .zip(plan_windows)
                    .map(|((plan, &target), window)| match plan {
                        postings::RankPlan::Exact(rank) => Ok(*rank),
                        postings::RankPlan::Decode { .. } => {
                            let bytes = windows[window.expect("decode plan has a window")]
                                .as_ref()
                                .expect("every plist window was resolved");
                            postings::rank_from_plan(
                                header, record_len, doc_count, target, plan, bytes,
                            )
                            .map_err(anyhow::Error::from)
                        }
                    })
                    .collect()
            }
            PlistCursorRecord::V2Memory { record, row_count } => targets
                .iter()
                .map(|&target| {
                    check_read_cancelled()?;
                    crate::vxi_v2::rank_at_posting_v2(record, *row_count, target)
                        .map_err(anyhow::Error::from)
                })
                .collect(),
            PlistCursorRecord::V2Ranged {
                source,
                range,
                prefix,
                header,
                row_count,
            } => {
                let total_len = (range.end - range.start) as usize;
                match header {
                    crate::vxi_v2::PostingV2Header::DenseAll => Ok(targets
                        .iter()
                        .map(|&t| u64::from(t.min(*row_count)))
                        .collect()),
                    crate::vxi_v2::PostingV2Header::BitPackSkip {
                        complement,
                        list_count,
                        blocks_start,
                        skips,
                    } => {
                        let mut needed_spans: Vec<usize> = Vec::new();
                        for &t in targets {
                            let clamped = t.min(*row_count);
                            if clamped == 0 {
                                continue;
                            }
                            let span = skips.partition_point(|s| s.last_doc_id < clamped);
                            if !needed_spans.contains(&span) {
                                needed_spans.push(span);
                            }
                        }
                        needed_spans.sort_unstable();
                        let mut span_bytes: HashMap<usize, Bytes> =
                            HashMap::with_capacity(needed_spans.len());
                        let mut miss_spans = Vec::new();
                        let mut miss_ranges = Vec::new();
                        for &span in &needed_spans {
                            let rel_lo = if span == 0 {
                                *blocks_start
                            } else {
                                *blocks_start + skips[span - 1].byte_offset as usize
                            };
                            let rel_hi = if span < skips.len() {
                                *blocks_start + skips[span].byte_offset as usize
                            } else {
                                total_len
                            };
                            if rel_hi <= prefix.len() {
                                span_bytes.insert(span, prefix.slice(rel_lo..rel_hi));
                            } else {
                                miss_spans.push(span);
                                miss_ranges.push(
                                    (range.start + rel_lo as u64)..(range.start + rel_hi as u64),
                                );
                            }
                        }
                        if !miss_ranges.is_empty() {
                            let fetched =
                                crate::source::block_fetch_many(source.as_ref(), miss_ranges)?;
                            for (span, bytes) in miss_spans.into_iter().zip(fetched) {
                                span_bytes.insert(span, bytes);
                            }
                        }
                        let mut decoded_cache: HashMap<usize, Vec<u32>> =
                            HashMap::with_capacity(needed_spans.len());
                        let mut out = Vec::with_capacity(targets.len());
                        for &t in targets {
                            check_read_cancelled()?;
                            let clamped = t.min(*row_count);
                            if clamped == 0 {
                                out.push(0);
                                continue;
                            }
                            let span = skips.partition_point(|s| s.last_doc_id < clamped);
                            let buf = match decoded_cache.entry(span) {
                                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                                std::collections::hash_map::Entry::Vacant(v) => {
                                    let mut tmp =
                                        Vec::with_capacity(crate::vxi_v2::PLIST_V2_SKIP_DOCS);
                                    crate::vxi_v2::postings_v2::decode_skip_span(
                                        &span_bytes[&span],
                                        span,
                                        *list_count,
                                        skips,
                                        &mut tmp,
                                    )?;
                                    v.insert(tmp)
                                }
                            };
                            let before = (span * crate::vxi_v2::PLIST_V2_SKIP_DOCS)
                                .min(*list_count as usize);
                            let in_span = buf.partition_point(|&id| id < clamped);
                            let raw_rank = (before + in_span) as u64;
                            out.push(if *complement {
                                u64::from(clamped).saturating_sub(raw_rank)
                            } else {
                                raw_rank
                            });
                        }
                        Ok(out)
                    }
                    crate::vxi_v2::PostingV2Header::ChunkedBitset { .. } => {
                        let full = if prefix.len() == total_len {
                            prefix.clone()
                        } else {
                            crate::source::block_fetch(source.as_ref(), range.clone())?
                        };
                        targets
                            .iter()
                            .map(|&target| {
                                check_read_cancelled()?;
                                crate::vxi_v2::rank_at_posting_v2(&full, *row_count, target)
                                    .map_err(anyhow::Error::from)
                            })
                            .collect()
                    }
                }
            }
        }
    }

    /// Every id in `[start, end)`, ascending. Ranged readers fetch only the
    /// skip groups that can overlap the requested row interval.
    pub fn for_each_in_range(
        &self,
        start: u32,
        end: u32,
        mut on_doc: impl FnMut(u32) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        check_read_cancelled()?;
        let doc_count = self.doc_count_usize()?;
        match &self.record {
            PlistCursorRecord::Memory(record) => Ok(postings::for_each_in_range(
                record,
                doc_count,
                start,
                end,
                |doc| {
                    check_read_cancelled()?;
                    on_doc(doc).map_err(VixError::Callback)?;
                    Ok(())
                },
            )?),
            PlistCursorRecord::Ranged {
                source,
                range,
                prefix,
                header_len,
                reuse,
            } => {
                let record_len = usize::try_from(range.end - range.start)
                    .map_err(|_| anyhow::anyhow!("plist record length overflows usize"))?;
                let header = &prefix[..*header_len];
                let plan = postings::plan_range(header, record_len, doc_count, start, end)?;
                match &plan {
                    postings::RangePlan::Empty => Ok(()),
                    postings::RangePlan::Decode {
                        range: relative, ..
                    } => {
                        let window =
                            Self::ranged_window(source, range, prefix, relative, reuse.as_ref())?;
                        Ok(postings::for_each_from_plan(
                            header,
                            record_len,
                            doc_count,
                            start,
                            end,
                            &plan,
                            &window,
                            |doc| {
                                check_read_cancelled()?;
                                on_doc(doc).map_err(VixError::Callback)?;
                                Ok(())
                            },
                        )?)
                    }
                }
            }
            PlistCursorRecord::V2Memory { record, row_count } => {
                Ok(crate::vxi_v2::for_each_in_range_posting_v2(
                    record,
                    *row_count,
                    start,
                    end,
                    |doc| {
                        check_read_cancelled()?;
                        on_doc(doc).map_err(VixError::Callback)?;
                        Ok(())
                    },
                )?)
            }
            PlistCursorRecord::V2Ranged {
                source,
                range,
                prefix,
                header,
                row_count,
            } => {
                let hi = end.min(*row_count);
                if start >= hi {
                    return Ok(());
                }
                let total_len = (range.end - range.start) as usize;
                match header {
                    crate::vxi_v2::PostingV2Header::DenseAll => {
                        for doc in start..hi {
                            if doc.is_multiple_of(4096) {
                                check_read_cancelled()?;
                            }
                            on_doc(doc)?;
                        }
                        Ok(())
                    }
                    crate::vxi_v2::PostingV2Header::BitPackSkip {
                        complement,
                        list_count,
                        blocks_start,
                        skips,
                    } => {
                        let first_span = skips.partition_point(|s| s.last_doc_id < start);
                        let last_span = skips.partition_point(|s| s.last_doc_id < hi - 1);
                        let rel_lo = if first_span == 0 {
                            *blocks_start
                        } else {
                            *blocks_start + skips[first_span - 1].byte_offset as usize
                        };
                        let rel_hi = if last_span < skips.len() {
                            *blocks_start + skips[last_span].byte_offset as usize
                        } else {
                            total_len
                        };
                        let window = if rel_hi <= prefix.len() {
                            prefix.slice(rel_lo..rel_hi)
                        } else {
                            crate::source::block_fetch(
                                source.as_ref(),
                                (range.start + rel_lo as u64)..(range.start + rel_hi as u64),
                            )?
                        };
                        let mut span_buf = Vec::with_capacity(crate::vxi_v2::PLIST_V2_SKIP_DOCS);
                        let mut decode_window_spans =
                            |on_hit: &mut dyn FnMut(u32) -> anyhow::Result<bool>| -> anyhow::Result<()> {
                            for span in first_span..=last_span {
                                check_read_cancelled()?;
                                let s_lo = if span == 0 {
                                    *blocks_start - rel_lo
                                } else {
                                    (*blocks_start + skips[span - 1].byte_offset as usize) - rel_lo
                                };
                                let s_hi = if span < skips.len() {
                                    (*blocks_start + skips[span].byte_offset as usize) - rel_lo
                                } else {
                                    rel_hi - rel_lo
                                };
                                crate::vxi_v2::postings_v2::decode_skip_span(
                                    &window[s_lo..s_hi],
                                    span,
                                    *list_count,
                                    skips,
                                    &mut span_buf,
                                )?;
                                let p0 = span_buf.partition_point(|&d| d < start);
                                for &d in &span_buf[p0..] {
                                    if d >= hi || !on_hit(d)? {
                                        return Ok(());
                                    }
                                }
                            }
                            Ok(())
                        };
                        if !*complement {
                            decode_window_spans(&mut |d| {
                                on_doc(d)?;
                                Ok(true)
                            })
                        } else {
                            let mut absent = Vec::new();
                            decode_window_spans(&mut |d| {
                                absent.push(d);
                                Ok(true)
                            })?;
                            let mut ai = 0usize;
                            for d in start..hi {
                                if ai < absent.len() && absent[ai] == d {
                                    ai += 1;
                                } else {
                                    on_doc(d)?;
                                }
                            }
                            Ok(())
                        }
                    }
                    crate::vxi_v2::PostingV2Header::ChunkedBitset {
                        row_count: hdr_rows,
                        chunk_tags,
                        chunk_offsets,
                        ..
                    } => {
                        let c0 = (start as usize) / crate::vxi_v2::BITSET_CHUNK_ROWS;
                        let c1 = ((hi - 1) as usize) / crate::vxi_v2::BITSET_CHUNK_ROWS;
                        let mut touched = Vec::new();
                        let mut ranges = Vec::new();
                        let total = (*hdr_rows) as usize;
                        for (c, &tag) in chunk_tags
                            .iter()
                            .enumerate()
                            .skip(c0)
                            .take(c1.saturating_sub(c0) + 1)
                        {
                            if tag == crate::vxi_v2::BitsetChunkTag::Raw {
                                let chunk_rows = crate::vxi_v2::BITSET_CHUNK_ROWS.min(
                                    total.saturating_sub(c * crate::vxi_v2::BITSET_CHUNK_ROWS),
                                );
                                let nbytes = chunk_rows.div_ceil(8) as u64;
                                let off = chunk_offsets[c] as u64;
                                touched.push(c);
                                ranges.push((range.start + off)..(range.start + off + nbytes));
                            }
                        }
                        let fetched = if ranges.is_empty() {
                            Vec::new()
                        } else {
                            crate::source::block_fetch_many(source.as_ref(), ranges)?
                        };
                        let mut cmap: HashMap<usize, Bytes> = HashMap::with_capacity(touched.len());
                        for (c, b) in touched.into_iter().zip(fetched) {
                            cmap.insert(c, b);
                        }
                        for c in c0..=c1.min(chunk_tags.len().saturating_sub(1)) {
                            check_read_cancelled()?;
                            let chunk_lo = (c * crate::vxi_v2::BITSET_CHUNK_ROWS) as u32;
                            let chunk_hi =
                                (((c + 1) * crate::vxi_v2::BITSET_CHUNK_ROWS) as u32).min(hi);
                            let lo = start.max(chunk_lo);
                            match chunk_tags[c] {
                                crate::vxi_v2::BitsetChunkTag::Empty => {}
                                crate::vxi_v2::BitsetChunkTag::All => {
                                    for d in lo..chunk_hi {
                                        on_doc(d)?;
                                    }
                                }
                                crate::vxi_v2::BitsetChunkTag::Raw => {
                                    let bits = &cmap[&c];
                                    let local_lo = (lo - chunk_lo) as usize;
                                    let local_hi = (chunk_hi - chunk_lo) as usize;
                                    let mut bi = local_lo >> 3;
                                    let end_bi = local_hi.div_ceil(8);
                                    while bi < end_bi && bi < bits.len() {
                                        let mut byte = bits[bi];
                                        if bi == (local_lo >> 3) {
                                            byte &= !((1u8 << (local_lo & 7)) - 1);
                                        }
                                        let base = chunk_lo + (bi as u32) * 8;
                                        while byte != 0 {
                                            let tz = byte.trailing_zeros();
                                            let doc = base + tz;
                                            if doc < chunk_hi {
                                                on_doc(doc)?;
                                            }
                                            byte &= byte - 1;
                                        }
                                        bi += 1;
                                    }
                                }
                            }
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub fn take_first_n_in_range(
        &self,
        start: u32,
        end: u32,
        limit: usize,
        ascend: bool,
    ) -> anyhow::Result<Vec<u32>> {
        if limit == 0 || start >= end || self.doc_count == 0 {
            return Ok(Vec::new());
        }
        const WINDOW_ROWS: u32 = 8_192;
        let mut out = Vec::with_capacity(limit.min(1024));
        if !ascend {
            let mut cur = start;
            while cur < end && out.len() < limit {
                let w_end = cur.saturating_add(WINDOW_ROWS).min(end);
                self.for_each_in_range(cur, w_end, |doc| {
                    if out.len() < limit {
                        out.push(doc);
                    }
                    Ok(())
                })?;
                cur = w_end;
            }
        } else {
            let mut cur = end;
            while cur > start && out.len() < limit {
                let w_start = cur.saturating_sub(WINDOW_ROWS).max(start);
                let mut win = Vec::new();
                self.for_each_in_range(w_start, cur, |doc| {
                    win.push(doc);
                    Ok(())
                })?;
                for doc in win.into_iter().rev() {
                    out.push(doc);
                    if out.len() >= limit {
                        break;
                    }
                }
                cur = w_start;
            }
        }
        Ok(out)
    }
}

/// One physical `_timestamp` chunk's zone-map entry of the `docs` blob: the
/// chunk's row range `[row_offset, row_offset + row_count)` and its inclusive
/// `_timestamp` bounds `[ts_min, ts_max]`. The histogram/count/timestamp-range
/// fast paths let a whole chunk contribute to (or be excluded from) a time
/// bucket / range without decoding its values (DESIGN §6). Row offsets are
/// derived at open from the entries' running prefix sum. See
/// [`VixReader::zone_chunks`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZoneChunk {
    /// Row id of the chunk's first document.
    pub row_offset: u64,
    /// Number of documents in the chunk.
    pub row_count: u64,
    /// Smallest `_timestamp` in the chunk (inclusive).
    pub ts_min: i64,
    /// Largest `_timestamp` in the chunk (inclusive).
    pub ts_max: i64,
}

/// Reader over one logical core file — the `.vix` DATA object plus its
/// optional `.vxi` INDEX sidecar — held fully in memory
/// ([`VixReader::open_with_index`]) or fetched by ranges on demand
/// ([`VixReader::open_ranged_with_index`]). Opened without a sidecar the
/// reader is docs-only: no term/bloom capability, "no usable index →
/// filter-back scan" semantics.
/// The stored form of the data object's docs-column list, kept until a
/// caller asks for it: most queries never do, and parsing thousands of entries
/// of a wide file at every open added significant CPU overhead to cold
/// filtered counts.
enum ColumnsSource {
    /// The file has no `columns` property.
    Absent,
    /// The raw `columns` JSON property of the data object.
    Json(String),
    /// The sidecar's binary metadata blob.
    Flat(Arc<SidecarMeta>),
}

pub struct VixReader {
    row_count: u64,
    term_count: u64,
    row_group_size: usize,
    fields: FieldTable,
    /// Field ids that own dictionary keys in this file (term/fts-typed
    /// entries, ascending). Any-field operations enumerate these for
    /// per-field point seeks/ranges (field-major keys cluster by fid).
    indexed_field_ids: Vec<u16>,
    partial_fields: HashSet<String>,
    /// Per-field oversize-skip allowance from the `oversize_skips` property
    /// (empty for legacy files): the dictionary-serve reconciliation adds it
    /// to the indexed sum, so files whose ONLY value shortfall is skipped
    /// oversize values keep serving (counts omit those values — the
    /// 2026-08-12 trade); any other shortfall still refuses.
    oversize_skips: HashMap<String, u64>,
    /// `false` = opened WITHOUT an index sidecar (#40/#42 index-off files
    /// have none; a caller may also open data-only): the dictionary proves
    /// nothing — `key_term_exists`' absence proof and every capability
    /// derived from it are VOID for this reader.
    index_enabled: bool,
    /// Only an exact writer proof permits summing distinct raw-value terms.
    raw_value_terms_disjoint: bool,
    /// Fields fts-marked in THIS file (token-indexed): the taint domain for
    /// any-field token queries over `partial_fields`.
    fts_fields: HashSet<String>,
    /// The `tokenizer` file property (identifies the token derivation of the
    /// file's fts terms; consulted only by the compaction index merge —
    /// a mismatch forces the rebuild, which re-tokenizes to the current
    /// [`crate::o2_tokenize`]).
    tokenizer: Option<String>,
    /// The full dictionary index, loaded for legacy sidecars and whole-index
    /// operations. Field-qualified operations prefer the optional page cache.
    dict_index: OnceLock<crate::dict_blocks::DictIndex>,
    /// Validated optional field descriptors and their lazily retained indexes.
    dict_field_pages: Option<crate::dict_blocks::DictFieldPages>,
    /// Lazily built per-field restart-page indexes (field id -> parsed
    /// index), populated on first use and drained by demotion. Nothing is
    /// allocated until a field is actually evaluated: a page table with
    /// thousands of entries costs one empty map at open, not one
    /// `OnceLock<DictIndex>` slot per field (112 B each — the dominant
    /// metadata cost of a fresh ranged reader on wide prod files).
    field_indexes: Mutex<HashMap<u16, Arc<crate::dict_blocks::DictIndex>>>,
    /// The dictionary BLOCKS region handle (raw concatenated blocks).
    dict_blocks_blob: Option<BlobHandle>,
    /// Recently fetched dictionary blocks: immutable blob byte offset ->
    /// bytes, FIFO-bounded. Local and full indexes share the same identity.
    block_cache: Mutex<(
        std::collections::HashMap<usize, Bytes>,
        std::collections::VecDeque<usize>,
        // Allocation high-water; tombstones can reduce logical capacity
        // without releasing any buckets. This table never shrinks.
        usize,
    )>,
    /// The `dict` blob, kept for lazy directory/page reads (`None` when the
    /// file has no terms).
    dict_blob: Option<BlobHandle>,
    /// The promoted whole `dict` blob: one read fetched on the first index
    /// need when the ranged blob is not fully resident in the eager tail,
    /// kept for the reader's lifetime (see [`DICT_RESIDENT_MAX_BYTES`]).
    /// Metadata like `dict_blob` itself — retained through `demote()` —
    /// so every later field/dict index build slices it with zero IO.
    dict_resident: OnceLock<Bytes>,
    /// Decoded length of an opt-in compressed frame; None keeps the original representation.
    dict_decoded_len: Option<usize>,
    terms_blob: Option<BlobHandle>,
    docs_blob: BlobHandle,
    v4_docs: Option<V4DocsBacking>,
    vxi_v2: Option<Arc<crate::vxi_v2::VxiV2Reader>>,
    /// The per-file value-bloom blob (`None` on files written before the
    /// capability existed).
    bloom_blob: Option<BlobHandle>,
    /// The out-of-row postings region (`plist` blob): raw concatenated
    /// `encode_record` bytes, pointer-addressed. `None` when the file
    /// carries no pointer cells' bytes (pre-plist file, feature off, or no
    /// term crossed the threshold).
    plist_blob: Option<BlobHandle>,
    /// The `plist_min_docs` property: `> 0` ⇒ a non-dense term with
    /// `doc_count >= plist_min_docs` has a POINTER CELL (`[u64 LE offset]
    /// [u32 LE len]` into the plist blob) instead of an inline postings
    /// blob — the ONLY pointer-vs-inline discriminator, cell bytes are
    /// never sniffed. `0` ⇒ every cell is inline (pre-plist file).
    plist_min_docs: u32,
    /// Out-of-row records at or below this size are always read whole (see
    /// [`PARTIAL_RECORD_MIN_BYTES`]); tests lower it to exercise the
    /// header + skip-group path on small fixtures.
    partial_record_min_bytes: u64,
    /// Planned bytes of one merged OR point-run wave (see
    /// [`POINT_RUN_WAVE_MAX_BYTES`]); tests lower it to split a small
    /// fixture into several waves, `0` keeps the per-leaf evaluation.
    point_run_wave_max_bytes: u64,
    /// A whole-field dictionary walk at least this large is a candidate
    /// for column verification (see [`Self::eval_and`]); `0` disables.
    /// Taken from [`crate::container::walk_verify_min_bytes`] at open;
    /// tests lower it so small fixtures reach the path.
    walk_verify_min_bytes: u64,
    /// Arrow schema of the `docs` blob, loaded eagerly on in-memory readers
    /// and on first docs access on ranged readers.
    docs_schema: OnceLock<SchemaRef>,
    /// Incremental retained ownership, including lazy ranged footers.
    memory: Arc<ReaderMemory>,
    /// Per-column present-row counts from the data object's `columns`
    /// property (`None` count = unknown, an M1 plain-name entry).
    column_presence: OnceLock<Vec<(String, Option<u64>)>>,
    /// Where [`Self::column_presence`] parses the list from on first use.
    columns_source: ColumnsSource,
    /// The sidecar's binary metadata blob, when it was resident at open.
    sidecar_meta: Option<Arc<SidecarMeta>>,
    /// [`Self::field_entries`] of a binary `fields` table, built on demand.
    owned_field_entries: OnceLock<Vec<FieldEntry>>,
    /// The H2 per-column chunk-stats blob of the data object (absent on
    /// pre-stats and empty files).
    stats_blob: Option<BlobHandle>,
    /// Lazily decoded per-column chunk stats (`stats` blob) for the M16
    /// stats-answered aggregation arms; `None` inside = no blob or
    /// undecodable (fail open to decode paths). One small fetch on ranged
    /// readers (the blob sits in the eager tail), then resident.
    decoded_stats: OnceLock<Option<crate::stats::FileColumnStats>>,
    /// Per-chunk `_timestamp` zone table of the `docs` blob (`zone_map`
    /// property), in scan-iteration order with derived row offsets. `None`
    /// when the file carries no zone table (written before it landed, or a
    /// coverage mismatch made it untrustworthy) — the time-range fast paths
    /// then take the full-decode path. Loaded at open from the footer, so a
    /// fully-shortcuttable file answers a histogram/count with zero docs IO.
    zone_map: Option<Vec<ZoneChunk>>,
    /// Physical row order of the `docs` blob (`row_order` property, #51c-c).
    /// Missing == [`RowOrder::TsDesc`] (every historical file is sorted).
    /// [`RowOrder::Concat`] disables the order-dependent fast paths for
    /// this file (first-set-bits top-N candidates and everything the
    /// callers derive from stored order).
    row_order: RowOrder,
    /// §4 REGION table of a concat file (`row_regions` property, validated):
    /// per-region row counts in stored order, each region internally
    /// `_timestamp` DESC. `None` on ts_desc files (whole file = one region)
    /// and on concat files without a proven decomposition.
    row_regions: Option<Vec<u64>>,
    /// §4: the file asserts the all-present-columns invariant
    /// (`columns_complete` property). `false` when absent (fail-open).
    columns_complete: bool,
    /// DESIGN-COLD-MISS §2 S1/S2: the sidecar `layout_gen` property (`0`
    /// when absent — a pre-property file). See [`Self::layout_gen`].
    layout_gen: u32,
}

enum V4DocsBacking {
    Mem(Arc<crate::v4::VixDocsV4>),
    Ranged {
        source: Arc<dyn VixRangeSource>,
        opened: OnceLock<Arc<crate::v4::VixDocsV4Shared>>,
    },
}

impl V4DocsBacking {
    fn get_or_open(&self) -> Result<Arc<crate::v4::VixDocsV4>> {
        match self {
            Self::Mem(v4) => Ok(Arc::clone(v4)),
            Self::Ranged { source, opened } => {
                if let Some(shared) = opened.get() {
                    return Ok(Arc::new(crate::v4::VixDocsV4::from_shared(
                        Arc::clone(shared),
                        Arc::clone(source),
                    )));
                }
                let v4 = crate::v4::VixDocsV4::open_ranged(Arc::clone(source))?;
                let _ = opened.set(v4.shared());
                Ok(Arc::new(v4))
            }
        }
    }

    fn peek_shared(&self) -> Option<Arc<crate::v4::VixDocsV4Shared>> {
        match self {
            Self::Mem(v4) => Some(v4.shared()),
            Self::Ranged { opened, .. } => opened.get().cloned(),
        }
    }

    fn seed_shared(&self, shared: Arc<crate::v4::VixDocsV4Shared>) {
        if let Self::Ranged { opened, .. } = self {
            let _ = opened.set(shared);
        }
    }

    fn clear_opened(&mut self) {
        if let Self::Ranged { opened, .. } = self {
            opened.take();
        }
    }
}

/// One resolved dictionary index for a field-qualified operation: the
/// shared whole-dictionary index (no field pages) or the field's own
/// retained restart-page index. Derefs to [`crate::dict_blocks::DictIndex`]
/// so call sites are agnostic; the `Arc` keeps a map entry alive for the
/// reference's lifetime even if [`VixReader::demote`] drains the map
/// concurrently (it cannot — demotion requires exclusive access — but the
/// clone also keeps the guard-free read path honest).
enum FieldIndexRef<'a> {
    Global(&'a crate::dict_blocks::DictIndex),
    Field(Arc<crate::dict_blocks::DictIndex>),
}

impl FieldIndexRef<'_> {
    /// Another handle to the same index (shares the per-field `Arc`).
    fn clone_ref(&self) -> Self {
        match self {
            FieldIndexRef::Global(index) => FieldIndexRef::Global(index),
            FieldIndexRef::Field(index) => FieldIndexRef::Field(Arc::clone(index)),
        }
    }
}

impl std::ops::Deref for FieldIndexRef<'_> {
    type Target = crate::dict_blocks::DictIndex;
    fn deref(&self) -> &Self::Target {
        match self {
            FieldIndexRef::Global(index) => index,
            FieldIndexRef::Field(index) => index,
        }
    }
}

/// How an index build obtains the `dict` bytes it needs: the resident
/// whole blob (slices are zero-copy), or the ranged handle of a blob over
/// [`DICT_RESIDENT_MAX_BYTES`] whose builds keep today's windowed probes.
enum DictBytes<'a> {
    Resident(Bytes),
    Windowed(&'a crate::source::RangedBlob),
}

/// A docs-blob handle detached from its [`VixReader`]'s retained state (see
/// [`VixReader::detached_docs`]): the footer window its opens consume lives
/// in this value only. The schema is computed on first use from that
/// footer (a fallible, blob-dependent read, hence the cell), then shared by
/// the point reads. Every byte range a read fetches is kept in `windows`
/// for the handle's lifetime, so a later read of the same chunk segments
/// (the next conjunct of a progressive residual, same column) is served
/// without IO.
pub struct DocsPointReader<'a> {
    reader: &'a VixReader,
    blob: BlobHandle,
    schema: OnceLock<SchemaRef>,
    windows: Arc<crate::source::PrefetchedWindows>,
}

impl DocsPointReader<'_> {
    /// The docs blob's arrow schema (one footer open on first call).
    pub fn schema(&self) -> anyhow::Result<SchemaRef> {
        Ok(self.schema_inner()?)
    }

    /// Single-column Arrow `Field` lookup without materializing or pinning the full
    /// Arrow `Schema` on Format Version 4 files (critical for 25k-column wide streams).
    pub fn field_by_name(&self, name: &str) -> anyhow::Result<Option<arrow::datatypes::Field>> {
        if let Some(v4) = self.reader.v4_docs()? {
            return Ok(v4.field_by_name(name));
        }
        let schema = self.schema_inner()?;
        Ok(schema.field_with_name(name).ok().cloned())
    }

    fn schema_inner(&self) -> Result<SchemaRef> {
        if let Some(schema) = self.schema.get() {
            return Ok(Arc::clone(schema));
        }
        if let Some(v4) = self.reader.v4_docs()? {
            return Ok(Arc::clone(
                self.schema.get_or_init(|| Arc::clone(v4.schema())),
            ));
        }
        let _scope = self.reader.memory.enter();
        check_read_cancelled()?;
        let (schema, _opening) = crate::container::blob_arrow_schema_owned(&self.blob)?;
        let schema = Arc::new(schema);
        Ok(Arc::clone(self.schema.get_or_init(|| schema)))
    }

    /// [`VixReader::read_docs_columns_rows`] through the detached handle.
    pub fn read_columns_rows(
        &self,
        names: &[&str],
        row_ids: &[u64],
    ) -> anyhow::Result<RecordBatch> {
        Ok(self.read_columns_rows_inner(names, row_ids)?)
    }

    fn read_columns_rows_inner(&self, names: &[&str], row_ids: &[u64]) -> Result<RecordBatch> {
        check_read_cancelled()?;
        if self.reader.v4_docs.is_some() {
            return self.reader.read_docs_columns_rows(names, row_ids);
        }
        let schema = self.schema_inner()?;
        let _memo = match &self.blob {
            BlobHandle::Ranged(ranged) => Some(ranged.prefetch_scope(Arc::clone(&self.windows))),
            BlobHandle::Mem(_) => None,
        };
        self.reader
            .read_columns_rows_from(&self.blob, &schema, names, row_ids)
    }
}

impl VixReader {
    /// Open a core file from its complete DATA-object bytes, WITHOUT an
    /// index sidecar: the reader carries no term/bloom capability — every
    /// conditioned evaluation takes the "no usable index → filter-back
    /// scan" path, exactly like an index-off file.
    pub fn open(data: Bytes) -> anyhow::Result<Self> {
        Self::open_with_index(data, None)
    }

    /// Open a core file from its complete DATA-object bytes plus the
    /// optional complete `.vxi` INDEX-sidecar bytes — the two-source
    /// in-memory open. `index = None` ⟺ [`Self::open`].
    pub fn open_with_index(data: Bytes, index: Option<Bytes>) -> anyhow::Result<Self> {
        let memory = Arc::new(ReaderMemory::new());
        let _scope = memory.enter();
        let owned_bytes = data
            .len()
            .saturating_add(index.as_ref().map_or(0, Bytes::len));
        let _pending = memory.reserve(owned_bytes.saturating_mul(2))?;
        let data = compact_bytes(data);
        let index = index.map(compact_bytes);
        let container = parse_container(&data)?;
        let index_container = match &index {
            Some(bytes) => Some(parse_container(bytes)?),
            None => None,
        };
        let v4_docs = if container
            .properties
            .get(crate::container::PROP_VERSION)
            .map(String::as_str)
            == Some(crate::v4::VIX_DATA_FORMAT_V4)
        {
            Some(V4DocsBacking::Mem(Arc::new(crate::v4::VixDocsV4::open(
                data.clone(),
            )?)))
        } else {
            None
        };
        Ok(Self::from_containers(
            container,
            index_container,
            true,
            owned_bytes,
            None,
            v4_docs,
        )?)
    }

    /// Open a core file over a ranged DATA source WITHOUT a sidecar (see
    /// [`Self::open`] for the semantics). Blocks on fetches — call from a
    /// blocking thread, never on an async executor.
    pub fn open_ranged(source: Arc<dyn VixRangeSource>) -> anyhow::Result<Self> {
        Self::open_ranged_with_index(source, None)
    }

    /// Open a core file over a ranged DATA source plus an optional ranged
    /// INDEX-sidecar source, fetching only what queries touch: each object's
    /// puffin footer (one 64 KiB tail fetch, two for oversized footers) is
    /// parsed at open — the two tails go out in ONE round trip — the small
    /// dictionary DIRECTORY, the per-row-group `fst` cells and all
    /// `terms`/`docs`/`bloom` reads load lazily at chunk granularity from
    /// their own source. Blocks on fetches — call from a blocking thread,
    /// never on an async executor.
    pub fn open_ranged_with_index(
        source: Arc<dyn VixRangeSource>,
        index: Option<Arc<dyn VixRangeSource>>,
    ) -> anyhow::Result<Self> {
        Self::open_ranged_with_index_tail(source, index, crate::container::tail_fetch_size())
    }

    /// [`Self::open_ranged_with_index`] with the sidecar-first mode
    /// (DESIGN-COLD-MISS §2 S3) decided per call rather than by the
    /// process-wide switch: a caller that knows the sidecar predates the
    /// embedded data footer opens the pair the parallel way and saves the
    /// serial data-tail round trip the fallback would cost.
    pub fn open_ranged_with_index_sidecar_first(
        source: Arc<dyn VixRangeSource>,
        index: Option<Arc<dyn VixRangeSource>>,
        sidecar_first: bool,
    ) -> anyhow::Result<Self> {
        Self::open_ranged_with_index_mode(
            source,
            index,
            crate::container::tail_fetch_size(),
            sidecar_first,
        )
    }

    /// [`Self::open_ranged_with_index`] with an explicit sidecar eager-tail
    /// size (the data object always uses the built-in 64 KiB probe).
    pub(crate) fn open_ranged_with_index_tail(
        source: Arc<dyn VixRangeSource>,
        index: Option<Arc<dyn VixRangeSource>>,
        index_tail_bytes: u64,
    ) -> anyhow::Result<Self> {
        Self::open_ranged_with_index_mode(
            source,
            index,
            index_tail_bytes,
            crate::container::sidecar_first_open(),
        )
    }

    /// [`Self::open_ranged_with_index_tail`] with the sidecar-first mode
    /// (DESIGN-COLD-MISS §2 S3) chosen by the caller instead of the
    /// process-wide switch.
    pub(crate) fn open_ranged_with_index_mode(
        source: Arc<dyn VixRangeSource>,
        index: Option<Arc<dyn VixRangeSource>>,
        index_tail_bytes: u64,
        sidecar_first: bool,
    ) -> anyhow::Result<Self> {
        Self::open_ranged_with_index_dict(source, index, index_tail_bytes, sidecar_first, None)
    }

    /// [`Self::open_ranged_with_index_mode`] with the retained form of a
    /// zstd-stored dictionary index chosen by the caller instead of the
    /// process-wide switch (`ZO_VIX_LAZY_DICT`): `Some(true)` keeps the
    /// compressed frame and decodes it per index build, `Some(false)`
    /// decodes it once at open and keeps the decoded index, `None` follows
    /// the switch.
    pub(crate) fn open_ranged_with_index_dict(
        source: Arc<dyn VixRangeSource>,
        index: Option<Arc<dyn VixRangeSource>>,
        index_tail_bytes: u64,
        sidecar_first: bool,
        lazy_dict: Option<bool>,
    ) -> anyhow::Result<Self> {
        let memory = Arc::new(ReaderMemory::new());
        let _scope = memory.enter();
        let _pending = memory.reserve(
            std::mem::size_of::<Self>()
                .saturating_add(source.retained_bytes())
                .saturating_add(index.as_ref().map_or(0, |source| source.retained_bytes())),
        )?;
        let (container, index_container) = match &index {
            Some(index) if sidecar_first => {
                // S3: sidecar tail only; the data container comes from the
                // embedded footer when the sidecar carries one, else from a
                // second, data-tail round trip (pre-property sidecars).
                let index_container = parse_container_ranged_with_tail(index, index_tail_bytes)?;
                let container = Self::data_container_from_sidecar(&source, &index_container)?;
                (container, Some(index_container))
            }
            Some(index) => {
                let (container, index_container) = parse_container_pair_ranged(
                    &source,
                    DEFAULT_TAIL_FETCH_BYTES,
                    index,
                    index_tail_bytes,
                )?;
                (container, Some(index_container))
            }
            None => (
                parse_container_ranged_with_tail(&source, DEFAULT_TAIL_FETCH_BYTES)?,
                None,
            ),
        };
        let v4_docs = if container
            .properties
            .get(crate::container::PROP_VERSION)
            .map(String::as_str)
            == Some(crate::v4::VIX_DATA_FORMAT_V4)
        {
            Some(V4DocsBacking::Ranged {
                source: Arc::clone(&source),
                opened: OnceLock::new(),
            })
        } else {
            None
        };
        Ok(Self::from_containers(
            container,
            index_container,
            false,
            0,
            lazy_dict,
            v4_docs,
        )?)
    }

    /// The DATA container of a sidecar-first open: synthesized from the
    /// footer copy the sidecar embeds, else read from the data tail.
    ///
    /// The copy only caches the data object's footer, so a corrupt copy falls
    /// back to the authoritative data tail instead of failing the file. A
    /// cancellation or a refused memory admission is the read operation's
    /// outcome rather than a property of the copy: it propagates, because the
    /// data-tail retry either fails the same way or, when a later admission
    /// passes, hides the caller's budget decision behind an extra read.
    pub(crate) fn data_container_from_sidecar(
        source: &Arc<dyn VixRangeSource>,
        index_container: &VixContainer,
    ) -> Result<VixContainer> {
        let Some(payload) = index_container
            .properties
            .get(crate::container::PROP_DATA_FOOTER)
        else {
            return parse_container_ranged_with_tail(source, DEFAULT_TAIL_FETCH_BYTES);
        };
        match crate::container::container_from_data_footer(source, payload) {
            Ok(container) => Ok(container),
            Err(e @ (VixError::Cancelled | VixError::Callback(_))) => Err(e),
            Err(e) => {
                log::warn!(
                    "vix open: embedded data footer unreadable ({e}); reading the data tail"
                );
                parse_container_ranged_with_tail(source, DEFAULT_TAIL_FETCH_BYTES)
            }
        }
    }

    fn from_containers(
        mut container: VixContainer,
        mut index_container: Option<VixContainer>,
        eager_docs_schema: bool,
        owned_bytes: usize,
        lazy_dict: Option<bool>,
        v4_docs: Option<V4DocsBacking>,
    ) -> Result<Self> {
        crate::reader_compact::initialize_reader_compact()
            .map_err(|error| VixError::Malformed(error.to_string()))?;
        // Whole-object opens always hold the decoded dictionary index: their
        // sidecar bytes are resident anyway and `owned_bytes` covers them.
        let lazy_dict = !eager_docs_schema
            && lazy_dict.unwrap_or_else(|| crate::reader_compact::settings().lazy_dict);
        let _data_pending = container.pending_memory.take();
        let _index_pending = index_container
            .as_mut()
            .and_then(|index| index.pending_memory.take());
        // DATA object: docs blob + data-descriptive properties.
        let properties = &container.properties;
        require_supported_data_format(properties)?;
        let row_count = u64_prop(properties, PROP_ROW_COUNT)?;
        if row_count > u64::from(u32::MAX) {
            return Err(VixError::Malformed(format!(
                "row_count {row_count} exceeds the u32 doc-id space"
            )));
        }
        let row_group_size = match properties.get(PROP_ROW_GROUP_SIZE) {
            None => 0,
            Some(raw) => raw.parse().map_err(|_| {
                VixError::Malformed(format!(
                    "property {PROP_ROW_GROUP_SIZE:?} is not an integer: {raw:?}"
                ))
            })?,
        };
        // Oversize-skip allowance: data-side since v3 (it records what the
        // DATA holds that the term index does not, surviving sidecar-only
        // rewrites); absent when nothing was skipped — an empty map changes
        // nothing.
        let oversize_skips: HashMap<String, u64> = match properties.get(PROP_OVERSIZE_SKIPS) {
            Some(raw) => serde_json::from_str(raw).map_err(|e| {
                VixError::Malformed(format!(
                    "property {PROP_OVERSIZE_SKIPS:?} is not a field-count map: {e}"
                ))
            })?,
            None => HashMap::new(),
        };
        let zone_map = parse_zone_map(properties.get(PROP_ZONE_MAP).map(String::as_str), row_count);
        let row_order = RowOrder::from_property(properties.get(PROP_ROW_ORDER).map(String::as_str));
        let row_regions = if row_order.is_ts_desc() {
            None
        } else {
            crate::container::parse_row_regions(
                properties
                    .get(crate::container::PROP_ROW_REGIONS)
                    .map(String::as_str),
                row_count,
            )
        };
        let columns_complete = properties
            .get(crate::container::PROP_COLUMNS_COMPLETE)
            .is_some_and(|v| v == "true");
        let stats_blob = container.stats;

        // INDEX sidecar: term/bloom capability + index-descriptive
        // properties. Its ABSENCE is the #40/#42 "no usable index" state:
        // no term/fts/bloom capability, dictionary proofs void, column
        // routing synthesized from the data object's `columns` list.
        let index_enabled = index_container.is_some();
        // The binary metadata blob replaces the JSON parse of the tables it
        // carries. A sidecar that keeps the JSON tables next to the blob
        // uses the blob only when it is already in memory: the JSON is
        // resident either way, so fetching the blob would cost a read to
        // save a parse, and an unreadable blob is not a property of the
        // file's data (warn and parse the JSON). A blob-only sidecar has the
        // tables nowhere else: its blob is fetched when the eager tail did
        // not cover it, and a blob that cannot be read fails the open.
        let has_json_tables = index_container
            .as_ref()
            .is_some_and(|index| index.properties.contains_key(PROP_FIELDS));
        let sidecar_meta = match index_container.as_mut().and_then(|index| index.meta.take()) {
            Some(BlobHandle::Mem(bytes)) => match SidecarMeta::parse(bytes) {
                Ok(meta) => meta.map(Arc::new),
                Err(e) if has_json_tables => {
                    log::warn!("vix open: {e}; reading the JSON properties");
                    None
                }
                Err(e) => return Err(e),
            },
            Some(handle @ BlobHandle::Ranged(_)) if !has_json_tables => {
                let blob_len = usize::try_from(handle.len()).map_err(|_| {
                    VixError::Malformed("sidecar meta blob length exceeds usize".into())
                })?;
                let _fetch = crate::source::current_reader_memory().reserve(blob_len)?;
                SidecarMeta::read(&handle)?.map(Arc::new)
            }
            Some(BlobHandle::Ranged(_)) | None => None,
        };
        // DESIGN-COLD-MISS §2 S1/S2: the sidecar layout generation (0 =
        // absent = a pre-property file; 1 = uncompressed tail; 2 = compressed
        // footer + dict blob). A malformed value reads as 0 (fail-open — the
        // reader never dispatches on it).
        let layout_gen = index_container
            .as_ref()
            .and_then(|index| index.properties.get(crate::container::PROP_LAYOUT_GEN))
            .and_then(|raw| raw.parse().ok())
            .unwrap_or(0);
        let raw_value_terms_disjoint = index_container.as_ref().is_some_and(|index| {
            index
                .properties
                .get(RAW_VALUE_TERMS_DISJOINT_PROPERTY)
                .is_some_and(|value| value == "true")
        });
        let (fields, partial_fields, term_count, tokenizer, plist_min_docs, index_container) =
            match index_container {
                Some(index) => {
                    let index_props = &index.properties;
                    require_supported_index_format(index_props)?;
                    // Pairing guard: a sidecar carries the doc-id space of
                    // exactly one data object — a mismatched pair would make
                    // the postings misaddress the stored rows.
                    let index_rows = u64_prop(index_props, PROP_ROW_COUNT)?;
                    if index_rows != row_count {
                        return Err(VixError::Malformed(format!(
                            "index sidecar covers {index_rows} rows but the data object stores \
                             {row_count} — mispaired objects"
                        )));
                    }
                    let fields = match &sidecar_meta {
                        Some(meta) => FieldTable::Flat(Arc::clone(meta)),
                        None => {
                            let raw = index_props.get(PROP_FIELDS).ok_or_else(|| {
                                VixError::Malformed(format!(
                                    "index sidecar has neither the {PROP_FIELDS:?} property nor \
                                     a metadata blob this reader can read"
                                ))
                            })?;
                            let mut fields: Vec<FieldEntry> = serde_json::from_str(raw)?;
                            // The JSON deserializer over-reserves; the table
                            // is final at open, so release the slack before
                            // the reader is charged for it (on wide files
                            // capacity can be ~2x len).
                            fields.shrink_to_fit();
                            FieldTable::Owned(Arc::new(fields))
                        }
                    };
                    let partial_fields: HashSet<String> =
                        serde_json::from_str(required_prop(index_props, PROP_PARTIAL_FIELDS)?)?;
                    let term_count = u64_prop(index_props, PROP_TERM_COUNT)?;
                    let tokenizer = index_props.get(PROP_TOKENIZER).cloned();
                    // Out-of-row postings capability: the property present ⇒
                    // pointer cells may exist and `doc_count >=
                    // plist_min_docs` selects them; absent ⇒ every cell is
                    // inline. The blob itself may legitimately be absent even
                    // with the property set (no term crossed the threshold),
                    // so its existence is checked only when a pointer cell is
                    // actually resolved.
                    let plist_min_docs: u32 = match index_props.get(PROP_PLIST_MIN_DOCS) {
                        None => 0,
                        Some(raw) => raw.parse().map_err(|_| {
                            VixError::Malformed(format!(
                                "property {PROP_PLIST_MIN_DOCS:?} is not an integer: {raw:?}"
                            ))
                        })?,
                    };
                    (
                        fields,
                        partial_fields,
                        term_count,
                        tokenizer,
                        plist_min_docs,
                        Some(index),
                    )
                }
                None => {
                    // No sidecar: synthesize column-store-only field entries
                    // from the data object's docs-column list, which is
                    // exactly what an index-off file's `fields` property
                    // carried before the split (no term/fts/bloom types, so
                    // no capability is ever claimed). Entries are
                    // `[name, present_rows]` pairs since the H2 stats
                    // extension (plain names on M1 files).
                    let columns =
                        crate::stats::parse_columns_prop(required_prop(properties, PROP_COLUMNS)?)?;
                    let mut fields: Vec<FieldEntry> = columns
                        .into_iter()
                        .map(|(name, _)| FieldEntry {
                            name,
                            types: crate::container::FieldTypeFlags::CS,
                        })
                        .collect();
                    fields.shrink_to_fit();
                    (
                        FieldTable::Owned(Arc::new(fields)),
                        HashSet::new(),
                        0,
                        None,
                        0,
                        None,
                    )
                }
            };
        // The file's fts-marked field set, resolved once: any-field token
        // queries consult it to decide whether a partial field can actually
        // hide tokens (readers are memoized, so this is per-open, not
        // per-query).
        let fts_fields: HashSet<String> = fields
            .iter()
            .filter(|entry| entry.has_type(FIELD_TYPE_FTS))
            .map(|entry| entry.name.to_owned())
            .collect();

        // Entries typed `term` or `fts` own their positional field id
        // (their value terms / tokens carry it as the composite fid prefix).
        // Only `term`-typed entries enter the lookup map: fts fields
        // (tokens, no raw whole values) must not resolve for per-field
        // value lookups; their tokens are reachable through the any-field
        // scans, which never consult the map.
        let mut indexed_field_ids = Vec::new();
        for (index, entry) in fields.iter().enumerate() {
            if entry.has_type(FIELD_TYPE_TERM) || entry.has_type(FIELD_TYPE_FTS) {
                let id = u16::try_from(index).map_err(|_| {
                    VixError::Malformed(format!(
                        "indexed field index {index} exceeds the u16 range"
                    ))
                })?;
                if id == KEY_FIELD_ID {
                    return Err(VixError::Malformed(
                        "field id 0xFFFF is reserved for key terms".to_string(),
                    ));
                }
                indexed_field_ids.push(id);
            }
        }
        indexed_field_ids.shrink_to_fit();

        let mut dict_blob = None;
        let mut dict_blocks_blob = None;
        let mut terms_blob = None;
        let mut bloom_blob = None;
        let mut plist_blob = None;
        let mut dict_field_pages = None;
        // S2: the decoded block index of a zstd-stored `dict` blob, retained
        // as the reader's `Mem` dict handle. Its reservation is held until
        // `initialize_memory` charges the retained buffer; a whole-object
        // open adds it to `owned_bytes` (the container bytes do not cover
        // the decode), a ranged open charges it through the `Mem` arm.
        let mut dict_decoded_bytes = 0usize;
        let mut dict_decoded_len = None;
        let mut _dict_pending = None;
        let mut vxi_v2: Option<Arc<crate::vxi_v2::VxiV2Reader>> = None;
        if let Some(mut index) = index_container {
            if term_count > 0 {
                let is_vxi_v2 = index.properties.get(PROP_DICT_LAYOUT).map(String::as_str)
                    == Some(crate::vxi_v2::DICT_LAYOUT_BLOCKS_V2)
                    || index.dict_v3.is_some()
                    || index.terms_v2.is_some();
                if is_vxi_v2 {
                    let v2_reader = crate::vxi_v2::VxiV2Reader::from_container_blobs(
                        row_count,
                        term_count,
                        fields.clone(),
                        index.dict_v3.take(),
                        index.terms_dir_v2.take(),
                        index.dict_blocks_v2.take(),
                        index.terms_v2.take(),
                        index.plist_v2.take(),
                    )?;
                    vxi_v2 = Some(Arc::new(v2_reader));
                } else {
                    // The dictionary is the BLOCK layout — the only readable v1
                    // layout. Monolithic-FST files were retired without read
                    // support (ENGINE-BACKLOG #18): absent/foreign layouts
                    // hard-error here.
                    match index.properties.get(PROP_DICT_LAYOUT).map(String::as_str) {
                        Some(DICT_LAYOUT_BLOCKS) => {}
                        other => {
                            return Err(VixError::Malformed(format!(
                                "unsupported dict layout {other:?}: this reader only supports \
                                 {DICT_LAYOUT_BLOCKS:?} or {:?} (pre-block dictionaries were retired)",
                                crate::vxi_v2::DICT_LAYOUT_BLOCKS_V2,
                            )));
                        }
                    }
                    if let Some(codec) = index.dict_codec.as_ref() {
                        if !matches!(codec, puffin::CompressionCodec::Zstd) {
                            return Err(VixError::Malformed(format!(
                                "unsupported dict blob codec {codec:?}: this reader decodes zstd only"
                            )));
                        }
                        let handle = index
                            .dict
                            .take()
                            .ok_or_else(|| VixError::Malformed("missing dict blob".to_string()))?;
                        if lazy_dict {
                            let compressed_len = usize::try_from(handle.len()).map_err(|_| {
                                VixError::Malformed("compressed dict length exceeds usize".into())
                            })?;
                            let _fetch =
                                crate::source::current_reader_memory().reserve(compressed_len)?;
                            let compressed = match handle {
                                BlobHandle::Mem(bytes) => bytes,
                                BlobHandle::Ranged(blob) => crate::source::block_fetch(
                                    blob.source.as_ref(),
                                    blob.range.clone(),
                                )?,
                            };
                            let len = zstd::zstd_safe::get_frame_content_size(&compressed)
                                .map_err(|e| {
                                    VixError::Malformed(format!(
                                        "dict index zstd frame header: {e}"
                                    ))
                                })?
                                .ok_or_else(|| {
                                    VixError::Malformed(
                                        "dict index zstd frame lacks a content size".into(),
                                    )
                                })?;
                            if len > DICT_RESIDENT_MAX_BYTES {
                                return Err(VixError::Malformed(
                                    "compressed dict exceeds maximum".into(),
                                ));
                            }
                            dict_decoded_len = Some(usize::try_from(len).map_err(|_| {
                                VixError::Malformed("decoded dict length exceeds usize".into())
                            })?);
                            _dict_pending = Some(_fetch);
                            index.dict = Some(BlobHandle::Mem(compact_bytes(compressed)));
                        } else {
                            let (decoded, pending) = Self::decode_dict_index(
                                &handle,
                                &crate::source::current_reader_memory(),
                            )?;
                            dict_decoded_bytes = decoded.len() + RETAINED_BYTES_OVERHEAD;
                            _dict_pending = Some(pending);
                            index.dict = Some(BlobHandle::Mem(decoded));
                        }
                    }
                    let pages = match &sidecar_meta {
                        Some(meta) => meta.dict_field_pages(),
                        None => index
                            .properties
                            .get(crate::container::PROP_DICT_FIELD_PAGES)
                            .map(|property| {
                                serde_json::from_str::<crate::dict_blocks::DictFieldPages>(property)
                                    .map_err(|e| {
                                        VixError::Malformed(format!(
                                            "invalid dict field pages: {e}"
                                        ))
                                    })
                            })
                            .transpose()?,
                    };
                    if let Some(mut pages) = pages {
                        let blob_len = match index.dict.as_ref() {
                            Some(BlobHandle::Mem(bytes)) => bytes.len() as u64,
                            Some(BlobHandle::Ranged(blob)) => blob.len(),
                            None => 0,
                        };
                        pages.validate(dict_decoded_len.map_or(blob_len, |n| n as u64))?;
                        pages.pages.shrink_to_fit();
                        dict_field_pages = Some(pages);
                    }
                    dict_blob = Some(
                        index
                            .dict
                            .ok_or_else(|| VixError::Malformed("missing dict blob".to_string()))?,
                    );
                    dict_blocks_blob = Some(index.dict_blocks.ok_or_else(|| {
                        VixError::Malformed("missing dict_blocks blob".to_string())
                    })?);
                    if index.terms.is_none() {
                        return Err(VixError::Malformed("missing terms blob".to_string()));
                    }
                }
            }
            terms_blob = index.terms;
            bloom_blob = index.bloom;
            plist_blob = index.plist;
        }

        // Data objects always carry a `docs` blob (it defines the stored
        // schema even for zero-row files). In-memory readers load its schema
        // eagerly (zero IO); ranged readers defer it to the first docs
        // access so pure index queries never fetch docs bytes.
        let docs_blob = if v4_docs.is_some() {
            BlobHandle::Mem(Bytes::new())
        } else {
            container
                .docs
                .ok_or_else(|| VixError::Malformed("missing docs blob".to_string()))?
        };
        let columns_source = match &sidecar_meta {
            Some(meta) if meta.has_data_columns() => ColumnsSource::Flat(Arc::clone(meta)),
            _ => match container.properties.remove(PROP_COLUMNS) {
                Some(mut raw) => {
                    raw.shrink_to_fit();
                    ColumnsSource::Json(raw)
                }
                None => ColumnsSource::Absent,
            },
        };

        let reader = Self {
            row_count,
            term_count,
            row_group_size,
            fields,
            indexed_field_ids,
            partial_fields,
            oversize_skips,
            index_enabled,
            raw_value_terms_disjoint,
            fts_fields,
            tokenizer,
            dict_index: OnceLock::new(),
            field_indexes: Mutex::new(HashMap::new()),
            dict_field_pages,
            dict_blocks_blob,
            block_cache: Mutex::new((
                std::collections::HashMap::new(),
                std::collections::VecDeque::new(),
                0,
            )),
            dict_blob,
            dict_resident: OnceLock::new(),
            dict_decoded_len,
            terms_blob,
            docs_blob,
            v4_docs,
            vxi_v2,
            bloom_blob,
            plist_blob,
            plist_min_docs,
            partial_record_min_bytes: PARTIAL_RECORD_MIN_BYTES,
            point_run_wave_max_bytes: POINT_RUN_WAVE_MAX_BYTES,
            walk_verify_min_bytes: crate::container::walk_verify_min_bytes(),
            docs_schema: OnceLock::new(),
            memory: crate::source::current_reader_memory(),
            column_presence: OnceLock::new(),
            columns_source,
            sidecar_meta,
            owned_field_entries: OnceLock::new(),
            stats_blob,
            decoded_stats: OnceLock::new(),
            zone_map,
            row_order,
            row_regions,
            columns_complete,
            layout_gen,
        };
        // a whole-object open's `owned_bytes` are the container bytes; the
        // decoded dict index is a separate retained buffer (ranged opens
        // charge it through the `Mem` arm of `initialize_memory`)
        let owned_bytes = if eager_docs_schema {
            owned_bytes.saturating_add(dict_decoded_bytes)
        } else {
            owned_bytes
        };
        reader.initialize_memory(owned_bytes, eager_docs_schema);
        crate::check_read_memory(reader.memory_size())?;
        if eager_docs_schema {
            reader.docs_schema_inner()?;
        }
        Ok(reader)
    }

    /// S2: decode a zstd-stored `dict` block index WHOLE — zero IO for a
    /// tail-resident handle, one fetch of the compressed blob for a ranged
    /// one — admitting the decoded buffer through `memory` before it is
    /// allocated. Returns the decoded bytes and the reservation covering
    /// them; the caller holds it until the retained buffer is charged. The
    /// writer compresses only an index within [`DICT_RESIDENT_MAX_BYTES`],
    /// so a frame advertising more is malformed.
    fn decode_dict_index(
        handle: &BlobHandle,
        memory: &Arc<ReaderMemory>,
    ) -> Result<(Bytes, PendingMemory)> {
        let compressed = match handle {
            BlobHandle::Mem(bytes) => bytes.clone(),
            BlobHandle::Ranged(ranged) => {
                let _fetch = memory.reserve(usize::try_from(ranged.len()).unwrap_or(usize::MAX))?;
                crate::source::block_fetch(ranged.source.as_ref(), ranged.range.clone())?
            }
        };
        let decoded_len = zstd::zstd_safe::get_frame_content_size(&compressed)
            .map_err(|e| VixError::Malformed(format!("dict index zstd frame header: {e}")))?
            .ok_or_else(|| {
                VixError::Malformed("dict index zstd frame lacks a content size".to_string())
            })?;
        if decoded_len > DICT_RESIDENT_MAX_BYTES {
            return Err(VixError::Malformed(format!(
                "compressed dict index advertises {decoded_len} decoded bytes \
                 (max {DICT_RESIDENT_MAX_BYTES})"
            )));
        }
        let decoded_len = decoded_len as usize;
        let pending = memory.reserve(decoded_len.saturating_add(RETAINED_BYTES_OVERHEAD))?;
        let decoded = zstd::bulk::decompress(&compressed, decoded_len)
            .map_err(|e| VixError::Malformed(format!("dict index zstd: {e}")))?;
        Ok((Bytes::from(decoded), pending))
    }

    /// Whether this reader carries a term index at all: `false` when it was
    /// opened without an index sidecar (#40/#42 index-off files have none),
    /// where dictionary-absence proofs are void and only condition-free
    /// evals are valid.
    pub fn has_index(&self) -> bool {
        self.index_enabled
    }

    /// Number of documents in the indexed data file.
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Whether the underlying data object uses Format Version 4 (`cols_v4` / `source_v4`).
    pub fn is_v4(&self) -> bool {
        self.v4_docs.is_some()
    }

    /// Whether the attached `.vxi` sidecar uses Format Version 2 (`layout_gen = 3`, `blocks_v2`).
    pub fn is_vxi_v2(&self) -> bool {
        self.vxi_v2.is_some()
    }

    /// Format Version 4 metadata encoding version (`1` = legacy inline `meta_v4`, `2` = sparse
    /// `MetaV4 v2`), or `None` for non-v4 data files.
    pub fn v4_meta_version(&self) -> Result<Option<u16>> {
        Ok(self.v4_docs()?.map(|v4| v4.meta().meta_version))
    }

    /// Physical row order of the stored docs rows (`row_order` property,
    /// #51c-c): [`RowOrder::TsDesc`] for every historical file (missing
    /// property) and every sorted writer output; [`RowOrder::Concat`] for
    /// concatenation-order merge outputs (and unknown future values — the
    /// fail-safe reading). Callers deriving ANYTHING from stored order
    /// (newest == first row, declared file sort order, first-set-bits
    /// candidates) must check this first.
    pub fn row_order(&self) -> RowOrder {
        self.row_order
    }

    /// §4: the file's internally-`_timestamp`-DESC row ranges, in stored
    /// order (the piecewise-order decomposition). One full-file range for a
    /// ts_desc file; the validated `row_regions` table for a concat file;
    /// `None` for a concat file without a proven decomposition (readers
    /// must not assume ANY order there — full sort / by-value paths only).
    pub fn ts_desc_row_ranges(&self) -> Option<Vec<std::ops::Range<u64>>> {
        if self.row_order.is_ts_desc() {
            return Some(if self.row_count == 0 {
                Vec::new()
            } else {
                vec![0..self.row_count]
            });
        }
        self.row_regions
            .as_deref()
            .map(crate::container::region_row_ranges)
    }

    /// The per-chunk `_timestamp` zone table of the `docs` blob — one
    /// [`ZoneChunk`] per physical chunk in scan-iteration order, partitioning
    /// `0..row_count` contiguously — or `None` when the file carries no
    /// trustworthy table (written before the zone table landed, or a coverage
    /// mismatch). The aggregation fast paths use it to fold whole chunks into
    /// time buckets / ranges without decoding their `_timestamp` values, and
    /// to skip chunks a filter proves empty; `None` means the caller must
    /// decode (`read_docs_column(_timestamp)` etc.).
    pub fn zone_chunks(&self) -> Option<&[ZoneChunk]> {
        self.zone_map.as_deref()
    }

    /// Per-column present-row counts (`columns` property; `None` count =
    /// unknown — an M1 plain-name entry).
    ///
    /// Parsed on first use and kept; an unparseable list is an error of
    /// every call, never an empty list (absence from this list can prove a
    /// column all-NULL).
    pub fn column_presence(&self) -> Result<&[(String, Option<u64>)]> {
        if let Some(columns) = self.column_presence.get() {
            return Ok(columns);
        }
        check_read_cancelled()?;
        let mut columns: Vec<(String, Option<u64>)> = match &self.columns_source {
            ColumnsSource::Absent => Vec::new(),
            ColumnsSource::Json(raw) => {
                // typed entries plus the deserializer's transient slack
                let _pending = self.memory.reserve(raw.len().saturating_mul(8))?;
                crate::stats::parse_columns_prop(raw)?
            }
            ColumnsSource::Flat(meta) => meta
                .data_columns()
                .map(|(name, rows)| (name.to_owned(), rows))
                .collect(),
        };
        columns.shrink_to_fit();
        let size = columns.capacity() * std::mem::size_of::<(String, Option<u64>)>()
            + columns
                .iter()
                .map(|(name, _)| name.capacity())
                .sum::<usize>();
        if self.column_presence.set(columns).is_ok() {
            self.memory.add(size);
            self.memory.notify();
        }
        Ok(self
            .column_presence
            .get()
            .expect("column presence was just set"))
    }

    /// §4: whether the file asserts the all-present-columns invariant —
    /// every field present in any row's `_source` is a docs column.
    /// `false` when absent (fail-open: no absent-column pruning).
    pub fn columns_complete(&self) -> bool {
        self.columns_complete
    }

    /// The file's spliceable stats (H2, DESIGN §4): the per-column chunk
    /// table from the `stats` blob plus the file-level presence counts.
    /// `Ok(None)` when the file carries NO stats blob (pre-stats file, or
    /// empty file) — such an input cannot feed a stats-preserving
    /// passthrough and must decode. On a ranged open this is ONE small
    /// fetch (the blob sits in the eager tail for typical files).
    pub fn spliceable_stats(&self) -> anyhow::Result<Option<crate::stats::SpliceableStats>> {
        let Some(blob) = &self.stats_blob else {
            return Ok(None);
        };
        let bytes = blob.bytes()?;
        let chunks = crate::stats::decode_stats_blob(&bytes)?;
        Ok(Some(crate::stats::SpliceableStats {
            presence: self.column_presence()?.to_vec(),
            chunks,
        }))
    }

    /// M16: the decoded per-column chunk-stats table (`stats` blob), fetched
    /// and parsed ONCE per reader (memoized readers keep it resident) —
    /// `None` when the file carries no readable stats (pre-stats/M1 files,
    /// empty files, undecodable blob: fail open, the aggregation arms
    /// decode instead). Rows align 1:1 with the zone table by construction;
    /// consumers must still gate on `chunks.len() == zone.len()` per column.
    pub fn column_chunk_stats(&self) -> Option<&crate::stats::FileColumnStats> {
        crate::check_read_memory(self.memory_size()).ok()?;
        if let Some(stats) = self.decoded_stats.get() {
            return stats.as_ref();
        }
        if check_read_cancelled().is_err() {
            return None;
        }
        let blob = self.stats_blob.as_ref()?;
        let _pending = self
            .memory
            .reserve(crate::container::stats_memory_bound(
                usize::try_from(blob.len()).unwrap_or(usize::MAX),
            ))
            .ok()?;
        let bytes = match blob.bytes() {
            Ok(bytes) => bytes,
            Err(e) => {
                // IO/cancellation is operation-local, not a permanent
                // assertion that this immutable reader has no stats.
                log::debug!("vix: stats blob unreadable, no stats-answered arms: {e}");
                return None;
            }
        };
        let stats = match crate::stats::decode_stats_blob(&bytes) {
            Ok(stats) => Some(stats),
            Err(e) => {
                log::debug!("vix: stats blob undecodable, no stats-answered arms: {e}");
                None
            }
        };
        if check_read_cancelled().is_err() {
            return None;
        }
        let size = stats.as_ref().map_or(0, stats_memory_size);
        if self.decoded_stats.set(stats).is_ok() {
            self.memory.add(size);
            self.memory.notify();
        }
        self.decoded_stats.get().and_then(Option::as_ref)
    }

    /// Parquet row-group size recorded at build time (`0` = unknown).
    pub fn row_group_size(&self) -> usize {
        self.row_group_size
    }

    /// Number of dictionary (term) row groups. Mostly useful for tests and
    /// diagnostics.
    ///
    /// A file with a field page directory answers from the directory, whose
    /// block count every per-field index build checks against the `dict`
    /// blob header: its lookups never use the whole-file index, so this
    /// neither parses nor retains one (nor fetches a ranged `dict` blob). A
    /// file without the directory parses and retains the whole-file index
    /// its lookups need anyway.
    pub fn term_row_group_count(&self) -> usize {
        if self.term_count == 0 {
            return 0;
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.dict_index().blocks.len();
        }
        if let Some(directory) = &self.dict_field_pages {
            return directory.block_count as usize;
        }
        self.dict_index().map(|i| i.block_count()).unwrap_or(0)
    }

    pub(crate) fn vxi_v2(&self) -> Option<&Arc<crate::vxi_v2::VxiV2Reader>> {
        self.vxi_v2.as_ref()
    }

    /// The field id of a field whose **raw whole values** are term-indexed
    /// in this file, if any. fts-only fields (tokens, no raw values) return
    /// `None`: per-field value lookups on them must fall back to a scan.
    pub fn field_id(&self, name: &str) -> Option<u16> {
        self.fields
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.name == name && entry.has_type(FIELD_TYPE_TERM))
            .and_then(|(index, _)| u16::try_from(index).ok())
    }

    /// Whether the writer certified at most one raw-value term per field/doc.
    /// FTS tokens are not covered by this proof.
    pub(crate) fn has_disjoint_value_terms(&self) -> bool {
        self.raw_value_terms_disjoint
    }

    /// Whether per-field value lookups (exact/in/str_match/regex/prefix on a
    /// named field) can be answered from this file: the field's entry carries
    /// the `term` capability. fts-only fields (new files: `types:["fts"]`)
    /// lack it — conditions on them must take the per-file skip →
    /// add-filter-back path. Legacy files marking a field `["term","fts"]`
    /// keep the capability.
    pub fn has_term_capability(&self, name: &str) -> bool {
        self.fields
            .iter()
            .any(|entry| entry.name == name && entry.has_type(FIELD_TYPE_TERM))
    }

    /// Whether the file knows the field at all (term-indexed *or*
    /// column-store). Use [`Self::field_id`] to test for term lookups.
    pub fn has_field(&self, name: &str) -> bool {
        self.fields.iter().any(|entry| entry.name == name)
    }

    /// #52: the fields this file marks BLOOM-ONLY (values live in the
    /// composite bloom + docs columns; no dictionary/postings). The merge
    /// planner treats the marker as STICKY — an input's demotion carries
    /// into every merge plan over it, because the demoted field has no
    /// dictionary terms left for the count-driven AUTO rule to re-derive
    /// the decision from (the never-list + a heal is the un-demotion path).
    pub fn bloom_only_fields(&self) -> impl Iterator<Item = &str> + '_ {
        self.fields
            .iter()
            .filter(|entry| entry.has_type(FIELD_TYPE_BLOOM))
            .map(|entry| entry.name)
    }

    /// DESIGN-COLD-MISS §2 S5: the term fields this file marks with a
    /// per-field SBBF section (`"bf"`). Purely informational for the pruner's
    /// sidecar-only stage 1b — evaluation never consults it.
    pub fn bloomed_fields(&self) -> impl Iterator<Item = &str> + '_ {
        self.fields
            .iter()
            .filter(|entry| entry.types.is_bloomed())
            .map(|entry| entry.name)
    }

    /// Every field of this file's `fields` table — i.e. every docs column
    /// (term/fts entries first by field id, then column-store-only entries).
    pub fn field_names(&self) -> impl Iterator<Item = &str> + '_ {
        self.fields.iter().map(|entry| entry.name)
    }

    /// DESIGN-COLD-MISS §2 S1/S2: the sidecar LAYOUT GENERATION the writer
    /// stamped (`layout_gen`: `1` = uncompressed tail, `2` = compressed
    /// footer + `dict` blob). `0` when the property is absent — every file
    /// written before the property existed (readers never dispatch on it;
    /// it drives the heal's sidecar repack population).
    pub fn layout_gen(&self) -> u32 {
        self.layout_gen
    }

    /// Fields whose VALUE TERMS are knowingly incomplete (type drift,
    /// field-id overflow, source keys outside the term plan, or a legacy
    /// file's pre-2026-08-12 oversize taint); term lookups on them may miss
    /// documents, so the query layer falls back to scanning. Oversize skips
    /// by current writers deliberately do NOT set this — they surface in
    /// [`Self::oversize_skips`] instead.
    pub fn partial_fields(&self) -> &HashSet<String> {
        &self.partial_fields
    }

    /// Per-field count of raw values the writer skipped for exceeding its
    /// `max_raw_term_len` (the `oversize_skips` property; empty for legacy
    /// files). Merges sum inputs' maps forward. The dictionary-serve paths
    /// treat these as an exact reconciliation allowance.
    pub fn oversize_skips(&self) -> &HashMap<String, u64> {
        &self.oversize_skips
    }

    /// The oversize-skip allowance for one field (`0` when absent).
    pub fn field_oversize_skips(&self, field: &str) -> u64 {
        self.oversize_skips.get(field).copied().unwrap_or(0)
    }

    /// The file's fts-marked field names (token-indexed fields).
    pub fn fts_fields(&self) -> &HashSet<String> {
        &self.fts_fields
    }

    /// Exact encoded dictionary bytes of one term-indexed field — the span
    /// of its `dict_blocks` pages — what a dictionary WALK of that field
    /// (`Contains`, `Regex`) reads. Costs the field's page index when it is
    /// not resident yet (one small fetch wave; the walk needs it too); the
    /// zero-IO planning estimate is [`Self::walk_verify_plan`]'s. `None` for
    /// a field without term capability or a file without a field page
    /// directory (legacy whole-dictionary files).
    pub fn field_dictionary_bytes(&self, name: &str) -> Option<u64> {
        let fid = self.field_id(name)?;
        if let Some(v2) = &self.vxi_v2 {
            return Some(v2.field_compressed_dict_bytes(fid));
        }
        self.dict_field_pages.as_ref()?;
        let index = self.field_index(fid).ok()?;
        let blob_len = self.dict_blocks_len().ok()?;
        let blocks = index.field_blocks();
        if blocks.is_empty() {
            return Some(0);
        }
        let start = index.block_range(blocks.start, blob_len).start;
        let end = index.block_range(blocks.end - 1, blob_len).end;
        Some(end.saturating_sub(start))
    }

    /// Test-only: lower the whole-record read threshold so a small fixture
    /// exercises the skip-header + group path of the AND intersection.
    #[cfg(test)]
    pub(crate) fn set_partial_record_min_bytes(&mut self, bytes: u64) {
        self.partial_record_min_bytes = bytes;
    }

    /// Test-only: bound one merged OR point-run wave so a small fixture
    /// needs several, or pass `0` for the per-leaf evaluation the merged
    /// one must agree with.
    #[cfg(test)]
    pub(crate) fn set_point_run_wave_max_bytes(&mut self, bytes: u64) {
        self.point_run_wave_max_bytes = bytes;
    }

    /// Test-only: lower the dictionary size from which a whole-field walk
    /// is verified against the column instead, so a small fixture reaches
    /// the path (`0` disables it for the walk-vs-verify equivalence runs).
    #[cfg(test)]
    pub(crate) fn set_walk_verify_min_bytes(&mut self, bytes: u64) {
        self.walk_verify_min_bytes = bytes;
    }

    /// Evaluate a query into a bitmap with one bit per document
    /// (length == [`Self::row_count`]).
    pub fn eval(&self, query: &VixQuery) -> anyhow::Result<BooleanBuffer> {
        let _pending = self.memory.reserve(0)?;
        let result = self.eval_query(query, None)?;
        check_read_cancelled()?;
        Ok(result)
    }

    /// Keep one evaluated bitmap charged while subsequent reader operations run.
    /// Dropping the owner releases both the bitmap and its query-local admission.
    pub fn retain_query_bitmap(
        &self,
        bitmap: BooleanBuffer,
    ) -> anyhow::Result<impl AsRef<BooleanBuffer>> {
        struct RetainedBitmap {
            bitmap: BooleanBuffer,
            _pending: PendingMemory,
        }
        impl AsRef<BooleanBuffer> for RetainedBitmap {
            fn as_ref(&self) -> &BooleanBuffer {
                &self.bitmap
            }
        }
        let pending = self.memory.reserve(bitmap.inner().capacity())?;
        Ok(RetainedBitmap {
            bitmap,
            _pending: pending,
        })
    }

    /// Count matching documents. Single terms use `doc_count` metadata;
    /// writer-proven disjoint same-field value terms (including flat Exact
    /// ORs) are summed. Other matches retain exact postings unions.
    pub fn count(&self, query: &VixQuery) -> anyhow::Result<u64> {
        let _pending = self.memory.reserve(0)?;
        let result = self.count_inner(query, None)?;
        check_read_cancelled()?;
        Ok(result)
    }

    /// Streaming bounded evaluation of an exact-AND / single-field-FTS-AND query
    /// across sorted, disjoint doc-id `ranges` on `.vxi` v2 files, returning up to
    /// `limit_per_range` ascending matches per range without materializing a
    /// file-wide `BooleanBuffer`.
    ///
    /// Returns `Ok(None)` when the file or query shape is ineligible so the caller
    /// can fall back cleanly to [`Self::eval`].
    pub fn eval_exact_and_limit(
        &self,
        query: &VixQuery,
        ranges: &[std::ops::Range<u64>],
        limit_per_range: usize,
    ) -> anyhow::Result<Option<Vec<u32>>> {
        let _pending = self.memory.reserve(0)?;
        let result = self.eval_exact_and_limit_inner(query, ranges, limit_per_range)?;
        check_read_cancelled()?;
        Ok(result)
    }

    /// Bitmap of documents whose `_timestamp` lies in `[min_micros, max_micros)`
    /// — inclusive lower bound, exclusive upper bound, matching the query
    /// layer's time-range convention. Errors when the file has no
    /// `_timestamp` column store (and has rows).
    pub fn timestamp_range(
        &self,
        min_micros: i64,
        max_micros: i64,
    ) -> anyhow::Result<BooleanBuffer> {
        Ok(self.timestamp_range_inner(min_micros, max_micros)?)
    }

    /// Read one column-store column across all documents (from the `docs`
    /// blob).
    pub fn read_column(&self, name: &str) -> anyhow::Result<ArrowArrayRef> {
        Ok(self.read_column_inner(name)?)
    }

    /// The arrow schema of the `docs` blob: `_timestamp` first, then the
    /// column-store fields with their stored types, then `_source` and (when
    /// present) `_original`. On a ranged reader the first call opens the
    /// docs blob (its footer is fetched and cached); in-memory readers
    /// resolved it at open.
    pub fn docs_schema(&self) -> anyhow::Result<SchemaRef> {
        Ok(self.docs_schema_inner()?)
    }

    /// Single-column Arrow `Field` lookup of the `docs` blob without materializing
    /// or pinning the full Arrow `Schema` on Format Version 4 files.
    pub fn docs_field_by_name(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<arrow::datatypes::Field>> {
        if let Some(v4) = self.v4_docs()? {
            return Ok(v4.field_by_name(name));
        }
        let schema = self.docs_schema_inner()?;
        Ok(schema.field_with_name(name).ok().cloned())
    }

    /// Retained reader allocations, maintained incrementally in constant
    /// time. Shared source ownership is conservatively charged per reader.
    pub fn memory_size(&self) -> usize {
        self.memory.size()
    }

    /// High-water mark of retained + pending bytes: the most this reader
    /// charged its evaluation memory pool at one moment since it was opened.
    pub fn memory_peak(&self) -> usize {
        self.memory.peak()
    }

    /// Encoded size of the `stats` blob, when the file carries one.
    pub fn stats_blob_len(&self) -> Option<u64> {
        self.stats_blob.as_ref().map(|blob| match blob {
            BlobHandle::Mem(bytes) => bytes.len() as u64,
            BlobHandle::Ranged(ranged) => ranged.len(),
        })
    }

    /// Encoded size of the `docs` blob (every stored column, all chunks).
    pub fn docs_blob_len(&self) -> u64 {
        match &self.docs_blob {
            BlobHandle::Mem(bytes) => bytes.len() as u64,
            BlobHandle::Ranged(ranged) => ranged.len(),
        }
    }

    /// Subscribe to current size and committed growth. The caller owns the
    /// observer strongly for exactly the lifetime of its cache identity.
    /// Admission refusal or cancellation leaves the observer unregistered.
    pub fn observe_memory(&self, observer: Weak<dyn ReaderMemoryObserver>) -> Result<()> {
        self.memory.observe(observer)
    }

    /// Release every lazily built, re-fetchable structure the reader holds
    /// and return the bytes released: the parsed whole-dictionary index and
    /// the per-field restart-page indexes (all re-derivable from the
    /// retained `dict` blob — the block index bytes stay resident, either
    /// in memory or as the promoted [`Self::dict_resident`] buffer, which
    /// is metadata and deliberately KEPT — with zero IO), the FIFO
    /// dictionary `block_cache` payloads (re-fetched per block through the
    /// ordinary ranged path), and the eager-tail prefixes of ranged sources
    /// (re-trimmed to each blob's postscript-sized Vortex footer window;
    /// the released data prefix re-fetches on demand). The puffin footer
    /// properties, the `fields`/`dict_field_pages` structures, the zone
    /// table, the retained Vortex footer windows and the promoted dict
    /// buffer all stay, so the next evaluation of a different condition
    /// pays zero tail/footer/directory fetches and re-fetches only its own
    /// blocks, leaves and postings. The released byte count never includes
    /// the resident dict buffer.
    ///
    /// The decoded docs schema is released as well: it holds one
    /// `Arc<Field>` per docs column, and the next docs access rebuilds it
    /// from the docs blob's footer (the retained footer window of an opened
    /// blob serves that with zero IO). The decoded chunk stats are
    /// deliberately KEPT: they are per-reader metadata whose re-derivation
    /// would cost a `stats`-blob fetch (a metadata read) on the next
    /// group-by-shaped evaluation.
    ///
    /// Requires exclusive access — the caller must hold the sole `Arc`,
    /// which is also the no-outstanding-lease gate the reader cache demotes
    /// under: no concurrent evaluation can race the `OnceLock::take`s or
    /// the source swaps. No observer callback runs here; the demoting
    /// cache reconciles its own accounting under its state lock (calling
    /// `notify` would deadlock it). Returns `0` for a reader with no
    /// droppable state (nothing lazily built yet); such a reader is
    /// already metadata-sized.
    pub fn demote(&mut self) -> usize {
        let mut released = 0usize;
        // Cached dictionary blocks: payload bytes plus the FIFO/table
        // allocation high-water charged through `cache_dict_block`.
        {
            let mut cache = self.block_cache.lock();
            let table_high_water = cache.2;
            let queue_bytes = cache.1.capacity() * std::mem::size_of::<usize>();
            for (_, bytes) in cache.0.drain() {
                released += bytes.len() + RETAINED_BYTES_OVERHEAD;
            }
            released += table_high_water + queue_bytes;
            *cache = (
                std::collections::HashMap::new(),
                std::collections::VecDeque::new(),
                0,
            );
        }
        // The parsed whole-dictionary index: one zero-IO rebuild (a `dict`
        // blob slice plus parse) away through `dict_index`.
        if let Some(index) = self.dict_index.take() {
            released += index.memory_size();
        }
        // Per-field restart-page indexes: each rebuilds from the retained
        // `dict` blob through `field_index` (five zero-IO slices + parse).
        for (_, index) in self.field_indexes.lock().drain() {
            released += index.memory_size();
        }
        // The decoded docs schema: `docs_schema_inner` rebuilds and charges
        // it again on the next docs access.
        if let Some(schema) = self.docs_schema.take() {
            released += schema_memory_size(&schema);
        }
        if let Some(v2) = self.vxi_v2.as_mut() {
            if let Some(v2_mut) = Arc::get_mut(v2) {
                released += v2_mut.demote();
            } else {
                released += v2.clear_caches();
            }
        }
        if let Some(v4_docs) = self.v4_docs.as_mut() {
            v4_docs.clear_opened();
        }
        // Eager-tail prefixes retained by ranged sources: keep each
        // blob's Vortex footer window servable (the RETAINED footer state
        // of an opened blob — which already serves every later open with
        // zero IO — or, when never opened, the postscript-sized eager-tail
        // suffix), release the rest of the retained data prefix.
        for blob in [
            Some(&mut self.docs_blob),
            self.dict_blob.as_mut(),
            self.dict_blocks_blob.as_mut(),
            self.terms_blob.as_mut(),
            self.bloom_blob.as_mut(),
            self.plist_blob.as_mut(),
            self.stats_blob.as_mut(),
        ]
        .into_iter()
        .flatten()
        {
            if let BlobHandle::Ranged(ranged) = blob {
                released += ranged.trim_retained_tail();
            }
        }
        if released > 0 {
            self.memory.subtract(released);
        }
        released
    }

    fn initialize_memory(&self, owned_bytes: usize, whole_objects: bool) {
        let mut bytes = std::mem::size_of::<Self>()
            + owned_bytes
            + if whole_objects {
                2 * RETAINED_BYTES_OVERHEAD
            } else {
                0
            };
        bytes += self.fields.heap_bytes();
        bytes += self
            .sidecar_meta
            .as_ref()
            .map_or(0, |meta| meta.retained_bytes() + RETAINED_BYTES_OVERHEAD);
        bytes += self.indexed_field_ids.capacity() * std::mem::size_of::<u16>();
        bytes += hash_table_bytes::<(String, u64)>(self.oversize_skips.capacity())
            + self
                .oversize_skips
                .keys()
                .map(String::capacity)
                .sum::<usize>();
        for set in [&self.partial_fields, &self.fts_fields] {
            bytes += hash_table_bytes::<String>(set.capacity())
                + set.iter().map(String::capacity).sum::<usize>();
        }
        bytes += self.tokenizer.as_ref().map_or(0, String::capacity);
        // the parsed list is charged when `column_presence` builds it
        bytes += match &self.columns_source {
            ColumnsSource::Json(raw) => raw.capacity(),
            ColumnsSource::Absent | ColumnsSource::Flat(_) => 0,
        };
        bytes += self
            .zone_map
            .as_ref()
            .map_or(0, |v| v.capacity() * std::mem::size_of::<ZoneChunk>());
        bytes += self
            .row_regions
            .as_ref()
            .map_or(0, |v| v.capacity() * std::mem::size_of::<u64>());
        bytes += hash_table_bytes::<(u16, Arc<crate::dict_blocks::DictIndex>)>(
            self.field_indexes.lock().capacity(),
        );
        bytes += self.dict_field_pages.as_ref().map_or(0, |p| {
            p.pages.capacity() * std::mem::size_of::<crate::dict_blocks::DictFieldPage>()
        });
        if let Some(v2) = &self.vxi_v2 {
            bytes += v2.retained_bytes_with_mode(!whole_objects);
            v2.track_memory(Arc::clone(&self.memory));
        }
        let mut sources = HashSet::new();
        for blob in [
            Some(&self.docs_blob),
            self.dict_blob.as_ref(),
            self.dict_blocks_blob.as_ref(),
            self.terms_blob.as_ref(),
            self.bloom_blob.as_ref(),
            self.plist_blob.as_ref(),
            self.stats_blob.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            match blob {
                // Whole-object opens retain compact owners shared by their
                // slices. Ranged tails have compact per-blob ownership.
                BlobHandle::Mem(blob) if !whole_objects => {
                    bytes += blob.len() + RETAINED_BYTES_OVERHEAD
                }
                BlobHandle::Mem(_) => {}
                BlobHandle::Ranged(blob) => {
                    if sources.insert(Arc::as_ptr(&blob.source) as *const () as usize) {
                        bytes += blob.source.retained_bytes();
                    }
                    blob.track_memory(Arc::clone(&self.memory));
                }
            }
        }
        self.memory.add(bytes);
    }

    /// The parsed dictionary block index, fetching + parsing it on first
    /// touch (whole `dict` blob — low single-digit MBs even on merged
    /// files; resident for the reader's lifetime).
    pub(crate) fn dict_index(&self) -> Result<&crate::dict_blocks::DictIndex> {
        check_read_cancelled()?;
        crate::check_read_memory(self.memory_size())?;
        if let Some(index) = self.dict_index.get() {
            return Ok(index);
        }
        let blob = self
            .dict_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing dict blob".to_string()))?;
        // The encoded directory, its compact typed arrays, and parser scratch.
        // This deliberately excludes the dictionary-blocks/postings objects.
        let _pending = self.memory.reserve(
            self.dict_decoded_len
                .unwrap_or_else(|| usize::try_from(blob.len()).unwrap_or(usize::MAX))
                .saturating_mul(3),
        )?;
        let bytes = match self.dict_bytes_for_index(blob)? {
            DictBytes::Resident(bytes) => bytes,
            // Over the promotion bound: fetch, parse, drop — exactly
            // today's whole-blob read, never retained.
            DictBytes::Windowed(ranged) => {
                crate::source::block_fetch(ranged.source.as_ref(), ranged.range.clone())?
            }
        };
        let parsed = crate::dict_blocks::DictIndex::parse(&bytes)?;
        // structural cross-checks against the file's own term count
        let blocks = parsed.block_count();
        if blocks == 0 && self.term_count > 0 {
            return Err(VixError::Malformed(format!(
                "dict index holds no blocks for {} terms",
                self.term_count
            )));
        }
        let mut prev_ord = None;
        for b in 0..blocks {
            check_read_cancelled()?;
            let (_, first_ordinal) = parsed.meta(b);
            if first_ordinal >= self.term_count.max(1)
                || prev_ord.is_some_and(|p| first_ordinal <= p) && b > 0
            {
                return Err(VixError::Malformed(format!(
                    "dict index block {b} first_ordinal {first_ordinal} out of order                      (term_count {})",
                    self.term_count
                )));
            }
            prev_ord = Some(first_ordinal);
        }
        let size = parsed.memory_size();
        if self.dict_index.set(parsed).is_ok() {
            self.memory.add(size);
            self.memory.notify();
        }
        Ok(self.dict_index.get().expect("set just above"))
    }

    /// A field index owns only its enclosing restart pages. Its five disjoint
    /// slices (header, metas, keys page, restarts, footer) go out as ONE wave
    /// of concurrent exact reads — one round trip on a cold sidecar instead
    /// of the two sequential probes a header-first validation would cost —
    /// and never as one batch: a range-source ladder must not merge across
    /// the unrelated global meta/first-key arrays between them.
    fn field_index(&self, field_id: u16) -> Result<FieldIndexRef<'_>> {
        check_read_cancelled()?;
        crate::check_read_memory(self.memory_size())?;
        let Some(directory) = &self.dict_field_pages else {
            return Ok(FieldIndexRef::Global(self.dict_index()?));
        };
        if directory
            .pages
            .binary_search_by_key(&field_id, |p| p.field_id)
            .is_err()
        {
            return Ok(FieldIndexRef::Global(self.dict_index()?));
        }
        {
            let indexes = self.field_indexes.lock();
            if let Some(index) = indexes.get(&field_id) {
                return Ok(FieldIndexRef::Field(Arc::clone(index)));
            }
        }
        self.build_field_index(field_id)
    }

    /// Fetch, parse and retain one field's restart-page index. Two
    /// concurrent first evaluations may both parse (identical results; the
    /// loser's insert is a no-op), exactly like the previous per-slot
    /// `OnceLock` race.
    fn build_field_index(&self, field_id: u16) -> Result<FieldIndexRef<'_>> {
        let directory = self
            .dict_field_pages
            .as_ref()
            .expect("caller checked the page directory");
        let Ok(slot) = directory
            .pages
            .binary_search_by_key(&field_id, |p| p.field_id)
        else {
            return Ok(FieldIndexRef::Global(self.dict_index()?));
        };
        let page = &directory.pages[slot];
        let blob = self
            .dict_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing dict blob".to_string()))?;
        let len = match blob {
            BlobHandle::Mem(bytes) => bytes.len() as u64,
            BlobHandle::Ranged(blob) => blob.len(),
        };
        let len = self.dict_decoded_len.map_or(len, |n| n as u64);
        let interval = crate::dict_blocks::INDEX_RESTART_INTERVAL as u64;
        let restart_count = directory.block_count.div_ceil(interval);
        let first = page.first_block / interval * interval;
        let end = page
            .block_end
            .div_ceil(interval)
            .saturating_mul(interval)
            .min(directory.block_count);
        let meta_end = (end + u64::from(end < directory.block_count)) * 16 + 8;
        let restart_base = len - 4 - restart_count * 4;
        let ranges = vec![
            0..8,
            8 + first.saturating_sub(1) * 16..meta_end,
            page.keys_start..page.keys_end,
            restart_base + first / interval * 4..restart_base + end.div_ceil(interval) * 4,
            len - 4..len,
        ];
        let encoded = ranges.iter().try_fold(0usize, |sum, range| {
            let length = range
                .end
                .checked_sub(range.start)
                .and_then(|length| usize::try_from(length).ok())
                .ok_or_else(|| VixError::Malformed("dict page range overflow".to_string()))?;
            sum.checked_add(length)
                .ok_or_else(|| VixError::Malformed("dict page size overflow".to_string()))
        })?;
        // Prefix reconstruction uses at most the enclosing encoded key region,
        // in addition to fetched windows and the three retained typed arrays.
        let _pending = self.memory.reserve(encoded.saturating_mul(8))?;
        let parts = match self.dict_bytes_for_index(blob)? {
            DictBytes::Resident(bytes) => ranges
                .into_iter()
                .map(|range| bytes.slice(range.start as usize..range.end as usize))
                .collect(),
            // Over the promotion bound: the five disjoint windows go out
            // as ONE wave of concurrent exact reads, exactly as before.
            DictBytes::Windowed(blob) => crate::source::block_fetch_separate(
                blob.source.as_ref(),
                ranges
                    .into_iter()
                    .map(|range| blob.range.start + range.start..blob.range.start + range.end)
                    .collect(),
            )?,
        };
        let (header, metas, keys, restarts, footer) =
            (&parts[0], &parts[1], &parts[2], &parts[3], &parts[4]);
        if u64::from_le_bytes(header[..].try_into().unwrap()) != directory.block_count
            || u64::from(u32::from_le_bytes(footer[..].try_into().unwrap())) != restart_count
        {
            return Err(VixError::Malformed(
                "dict field pages header mismatch".to_string(),
            ));
        }
        let parsed = Arc::new(crate::dict_blocks::DictIndex::parse_field(
            directory,
            page,
            metas,
            keys,
            restarts,
            self.dict_blocks_len()?,
            self.term_count,
        )?);
        let mut indexes = self.field_indexes.lock();
        let index: Arc<crate::dict_blocks::DictIndex> = match indexes.entry(field_id) {
            std::collections::hash_map::Entry::Occupied(existing) => Arc::clone(existing.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.memory.add(parsed.memory_size());
                self.memory.notify();
                slot.insert(Arc::clone(&parsed)).clone()
            }
        };
        drop(indexes);
        Ok(FieldIndexRef::Field(index))
    }
    /// Resolve the `dict` blob bytes an index build reads: in-memory or
    /// already-promoted blobs slice free; a ranged blob within
    /// [`DICT_RESIDENT_MAX_BYTES`] is fetched WHOLE in one read, compacted
    /// and retained on the first need, so every later build (including
    /// after `demote`) slices it with zero IO instead of re-probing the
    /// object per window. A larger ranged blob — merged sidecars with
    /// millions of terms — returns the windowed handle, keeping today's
    /// five-probe build.
    fn dict_bytes_for_index<'a>(&'a self, blob: &'a BlobHandle) -> Result<DictBytes<'a>> {
        if self.dict_decoded_len.is_some() {
            let (bytes, pending) = Self::decode_dict_index(blob, &self.memory)?;
            struct Owned {
                bytes: Bytes,
                _pending: PendingMemory,
            }
            impl AsRef<[u8]> for Owned {
                fn as_ref(&self) -> &[u8] {
                    &self.bytes
                }
            }
            return Ok(DictBytes::Resident(Bytes::from_owner(Owned {
                bytes,
                _pending: pending,
            })));
        }
        if let Some(bytes) = self.dict_resident.get() {
            return Ok(DictBytes::Resident(bytes.clone()));
        }
        match blob {
            BlobHandle::Mem(bytes) => Ok(DictBytes::Resident(bytes.clone())),
            BlobHandle::Ranged(ranged) if ranged.len() > DICT_RESIDENT_MAX_BYTES => {
                Ok(DictBytes::Windowed(ranged))
            }
            BlobHandle::Ranged(ranged) => self.promote_dict(ranged),
        }
    }

    /// Fetch the whole ranged `dict` blob in ONE read, compact it and
    /// retain it for the reader's lifetime, accounting the buffer through
    /// [`ReaderMemory`]. Two concurrent first needs may both fetch
    /// (identical bytes); the `set` loser drops its copy — exactly one
    /// buffer is retained and charged.
    fn promote_dict(&self, ranged: &crate::source::RangedBlob) -> Result<DictBytes<'_>> {
        if let Some(bytes) = self.dict_resident.get() {
            return Ok(DictBytes::Resident(bytes.clone()));
        }
        let len = usize::try_from(ranged.len()).unwrap_or(usize::MAX);
        // The fetched buffer, its compact copy, and the retained owner.
        let _pending = self.memory.reserve(
            len.saturating_mul(2)
                .saturating_add(RETAINED_BYTES_OVERHEAD),
        )?;
        let bytes = compact_bytes(crate::source::block_fetch(
            ranged.source.as_ref(),
            ranged.range.clone(),
        )?);
        if self.dict_resident.set(bytes.clone()).is_ok() {
            self.memory.add(len + RETAINED_BYTES_OVERHEAD);
            self.memory.notify();
            Ok(DictBytes::Resident(bytes))
        } else {
            // Lost the race: the winner retained identical content.
            Ok(DictBytes::Resident(
                self.dict_resident
                    .get()
                    .expect("race winner set it")
                    .clone(),
            ))
        }
    }

    /// Total byte length of the dictionary blocks region.
    fn dict_blocks_len(&self) -> Result<u64> {
        Ok(match self.dict_blocks_blob.as_ref() {
            Some(BlobHandle::Mem(bytes)) => bytes.len() as u64,
            Some(BlobHandle::Ranged(ranged)) => ranged.len(),
            None => 0,
        })
    }

    /// Bytes of dictionary block `b` — zero-copy slice on in-memory
    /// readers, cache-aware range fetch on ranged readers.
    fn dict_block(&self, index: &crate::dict_blocks::DictIndex, b: usize) -> Result<Bytes> {
        check_read_cancelled()?;
        let range = index.block_range(b, self.dict_blocks_len()?);
        match self.dict_blocks_blob.as_ref() {
            Some(BlobHandle::Mem(bytes)) => {
                Ok(bytes.slice(range.start as usize..range.end as usize))
            }
            Some(BlobHandle::Ranged(ranged)) => {
                if let Some(hit) = self.block_cache.lock().0.get(&(range.start as usize)) {
                    return Ok(hit.clone());
                }
                let _pending = self.memory.reserve(
                    usize::try_from(range.end.saturating_sub(range.start))
                        .unwrap_or(usize::MAX)
                        .saturating_mul(2),
                )?;
                let bytes = crate::source::block_fetch(
                    ranged.source.as_ref(),
                    ranged.range.start + range.start..ranged.range.start + range.end,
                )?;
                let mut cache = self.block_cache.lock();
                let cached = self.cache_dict_block(&mut cache, index.meta(b).0 as usize, bytes)?;
                drop(cache);
                self.memory.notify();
                Ok(cached)
            }
            None => Err(VixError::Malformed("missing dict_blocks blob".to_string())),
        }
    }

    /// Insert one fetched dictionary block into the FIFO-bounded block
    /// cache (caller holds the lock), accounting the reader's resident size
    /// and evicting past the cap. Takes the bytes BY VALUE and detaches them
    /// (`compact_bytes`): a unique Vec-backed fetch is stored as-is, a slice
    /// of a coalesced run or a file-cache object is copied — a cached block
    /// must never pin its fetch owner. Returns the cached bytes (the resident
    /// block when `b` was already present).
    fn cache_dict_block<S: std::hash::BuildHasher>(
        &self,
        cache: &mut (
            std::collections::HashMap<usize, Bytes, S>,
            std::collections::VecDeque<usize>,
            usize,
        ),
        b: usize,
        bytes: Bytes,
    ) -> Result<Bytes> {
        const DICT_BLOCK_CACHE_CAP: usize = 1024;
        if let Some(present) = cache.0.get(&b) {
            return Ok(present.clone());
        }
        let table_growth = if cache.0.len() == cache.0.capacity() {
            // Depleted growth-left may trigger an in-place rehash or a
            // replacement table. Admit the full doubled allocation while
            // the old one is still resident, never the tombstone capacity.
            cache
                .2
                .max(hash_table_bytes::<(usize, Bytes)>(4))
                .saturating_mul(2)
        } else {
            0
        };
        let queue_growth = if cache.1.len() == cache.1.capacity() {
            cache
                .1
                .capacity()
                .max(4)
                .saturating_mul(2 * std::mem::size_of::<usize>())
        } else {
            0
        };
        let _pending = self.memory.reserve(
            bytes
                .len()
                .saturating_add(RETAINED_BYTES_OVERHEAD)
                .saturating_add(table_growth)
                .saturating_add(queue_growth),
        )?;
        let bytes = compact_bytes(bytes);
        cache.0.insert(b, bytes.clone());
        let previous = cache.2 + cache.1.capacity() * std::mem::size_of::<usize>();
        // Sample before FIFO removal: a newly allocated table exposes its
        // full usable capacity here. Removals only create tombstones, and
        // in-place rehash reuses the allocation, so neither releases bytes.
        cache.2 = cache
            .2
            .max(hash_table_bytes::<(usize, Bytes)>(cache.0.capacity()));
        cache.1.push_back(b);
        self.memory.add(bytes.len() + RETAINED_BYTES_OVERHEAD);
        while cache.1.len() > DICT_BLOCK_CACHE_CAP {
            if let Some(evict) = cache.1.pop_front()
                && let Some(old) = cache.0.remove(&evict)
            {
                let evicted = old.len() + RETAINED_BYTES_OVERHEAD;
                drop(old);
                self.memory.subtract(evicted);
            }
        }
        let current = cache.2 + cache.1.capacity() * std::mem::size_of::<usize>();
        self.memory.add(current - previous);
        Ok(bytes)
    }

    /// The WHOLE dictionary blocks region — full-walk paths (term
    /// enumeration, merges, unscoped scans) read it in one fetch instead of
    /// per-block round trips.
    pub(crate) fn dict_blocks_all_for_merge(&self) -> Result<Bytes> {
        self.dict_blocks_all()
    }

    fn dict_blocks_all(&self) -> Result<Bytes> {
        match self.dict_blocks_blob.as_ref() {
            Some(BlobHandle::Mem(bytes)) => Ok(bytes.clone()),
            Some(BlobHandle::Ranged(ranged)) => {
                let pending = self.memory.reserve(
                    usize::try_from(ranged.len())
                        .unwrap_or(usize::MAX)
                        .saturating_mul(2)
                        .saturating_add(128),
                )?;
                let bytes = compact_bytes(crate::source::block_fetch(
                    ranged.source.as_ref(),
                    ranged.range.clone(),
                )?);
                Ok(pending.own(bytes))
            }
            None => Err(VixError::Malformed("missing dict_blocks blob".to_string())),
        }
    }

    /// Start a field-scoped prefetch for one evaluation: an operation-scoped
    /// overlay over the terms blob's reads that the bundles below fill.
    /// `None` when the terms blob is in memory — nothing to fetch ahead.
    fn begin_prefetch(&self) -> Option<FieldPrefetch> {
        let Some(BlobHandle::Ranged(terms)) = self.terms_blob.as_ref() else {
            return None;
        };
        let windows = crate::source::PrefetchedWindows::new();
        Some(FieldPrefetch {
            _scope: terms.prefetch_scope(Arc::clone(&windows)),
            windows,
            leaves: None,
            pending: None,
        })
    }

    /// Stage 1 of the cold read plan: ONE round trip carrying everything
    /// whose offset the resident metadata already fixes for `targets`
    /// (`(field id, composite key)` pairs resolved on that field's index):
    /// each paged field's contiguous key block run (or just the predecessor
    /// blocks of its keys when the run exceeds
    /// [`PREFETCH_FIELD_BLOCKS_MAX_BYTES`] or the field has no page) as one
    /// batch on the blocks blob, the terms blob's Vortex footer window when
    /// it is not resident, and — when the footer IS resident — the
    /// `doc_count` leaves of each paged field's ordinal span, each leaf an
    /// exact window (count metadata is interleaved with postings; no gap is
    /// ever offered to a coalescer). `max_leaves` bounds the leaves a point
    /// lookup fetches ahead so it never pays more waves than its own read.
    /// The lookups that follow then find their blocks in the cache and their
    /// terms reads in the overlay.
    fn prefetch_field_bundle(
        &self,
        prefetch: &mut FieldPrefetch,
        targets: &[(u16, &[u8])],
        max_leaves: Option<usize>,
    ) -> Result<()> {
        check_read_cancelled()?;
        let Some(BlobHandle::Ranged(terms)) = self.terms_blob.as_ref() else {
            return Ok(());
        };
        let Some(BlobHandle::Ranged(blocks_blob)) = self.dict_blocks_blob.as_ref() else {
            return Ok(());
        };
        if self.term_count == 0 || targets.is_empty() {
            return Ok(());
        }
        let blob_len = self.dict_blocks_len()?;
        let mut fields: Vec<u16> = Vec::with_capacity(targets.len());
        for &(fid, _) in targets {
            if !fields.contains(&fid) {
                fields.push(fid);
            }
        }
        struct Run<'a> {
            /// The resolved index (shared or per-field), owned by the run:
            /// an `Arc` clone for field pages, a plain borrow for the
            /// whole-directory reader. Kept alive here so the fetch below
            /// can read `block_range` after the resolution loop ends.
            index: FieldIndexRef<'a>,
            /// Identity of `index` for the adjacent-run merge below.
            index_ptr: *const crate::dict_blocks::DictIndex,
            blocks: Range<usize>,
            bytes: Range<u64>,
        }
        // Key block runs: one gap-coalescable batch on the blocks blob.
        let mut runs: Vec<Run<'_>> = Vec::new();
        let mut spans: Vec<Range<u64>> = Vec::with_capacity(fields.len());
        for fid in fields {
            check_read_cancelled()?;
            let paged = self.dict_field_pages.as_ref().is_some_and(|directory| {
                directory
                    .pages
                    .binary_search_by_key(&fid, |page| page.field_id)
                    .is_ok()
            });
            let index = self.field_index(fid)?;
            let index_ptr: *const crate::dict_blocks::DictIndex = &*index;
            let blocks = index.field_blocks().clone();
            if blocks.is_empty() {
                continue;
            }
            let run = index.block_range(blocks.start, blob_len).start
                ..index.block_range(blocks.end - 1, blob_len).end;
            let whole_run = paged && run.end - run.start <= PREFETCH_FIELD_BLOCKS_MAX_BYTES;
            let mut wanted: Vec<usize> = if whole_run {
                blocks.clone().collect()
            } else {
                let mut wanted = Vec::new();
                for (_, key) in targets.iter().filter(|(field, _)| *field == fid) {
                    if let Some(block) = index.predecessor_block(key)?
                        && blocks.contains(&block)
                    {
                        wanted.push(block);
                    }
                }
                wanted.sort_unstable();
                wanted.dedup();
                wanted
            };
            {
                let cache = self.block_cache.lock();
                wanted.retain(|&b| !cache.0.contains_key(&(index.meta(b).0 as usize)));
            }
            if whole_run && let (Some(&first), Some(&last)) = (wanted.first(), wanted.last()) {
                // One range per field: re-reading a cached block in the
                // middle costs bytes within the cap, never another range.
                wanted = (first..=last).collect();
            }
            for b in wanted {
                let bytes = index.block_range(b, blob_len);
                match runs.last_mut() {
                    Some(last)
                        if std::ptr::eq(last.index_ptr, index_ptr)
                            && last.blocks.end == b
                            && last.bytes.end == bytes.start =>
                    {
                        last.blocks.end = b + 1;
                        last.bytes.end = bytes.end;
                    }
                    _ => runs.push(Run {
                        index: index.clone_ref(),
                        index_ptr,
                        blocks: b..b + 1,
                        bytes,
                    }),
                }
            }
            // The key field (every field's composite key) is only ever probed
            // for ONE ordinal; its whole span is 1,100+ keys with large postings
            // spread over many row blocks (7 leaves per file on prod traces).
            // Stage 2 fetches that one leaf once the ordinal is known.
            if paged && fid != KEY_FIELD_ID {
                let last = blocks.end - 1;
                spans.push(
                    index.meta(blocks.start).1
                        ..index.meta(last).1 + index.block_key_count(last, self.term_count),
                );
            }
        }
        // Terms windows: the footer when not resident, else the leaves.
        let footer_window = (!terms.footer_resident()).then(|| terms.footer_window());
        let leaf_windows = match footer_window {
            Some(_) => Vec::new(),
            None => self.plan_leaf_windows(prefetch, terms, &spans, max_leaves)?,
        };
        if runs.is_empty() && footer_window.is_none() && leaf_windows.is_empty() {
            return Ok(());
        }
        let mut batches: Vec<(&dyn VixRangeSource, Vec<Range<u64>>)> =
            Vec::with_capacity(2 + leaf_windows.len());
        if !runs.is_empty() {
            batches.push((
                blocks_blob.source.as_ref(),
                runs.iter()
                    .map(|run| {
                        blocks_blob.range.start + run.bytes.start
                            ..blocks_blob.range.start + run.bytes.end
                    })
                    .collect(),
            ));
        }
        if let Some(window) = &footer_window {
            batches.push((terms.source.as_ref(), vec![window.clone()]));
        }
        for window in &leaf_windows {
            batches.push((terms.source.as_ref(), vec![window.clone()]));
        }
        let total = batches
            .iter()
            .flat_map(|(_, ranges)| ranges)
            .map(|range| usize::try_from(range.end - range.start).unwrap_or(usize::MAX))
            .fold(0usize, usize::saturating_add);
        // The fetched slices plus the per-block detached copies the cache
        // keeps (`cache_dict_block`); nothing else is materialized.
        let _transient = self.memory.reserve(total.saturating_mul(2))?;
        let mut fetched = crate::source::block_fetch_bundle(batches)?.into_iter();
        if !runs.is_empty() {
            let blocks = fetched.next().expect("blocks batch");
            let mut cache = self.block_cache.lock();
            for (run, bytes) in runs.iter().zip(&blocks) {
                check_read_cancelled()?;
                // A run buffer may be a slice of a COALESCED physical fetch
                // (gap bytes included); `cache_dict_block` detaches each
                // block so the cache never pins the run.
                for b in run.blocks.clone() {
                    let block = run.index.block_range(b, blob_len);
                    let slice = bytes.slice(
                        (block.start - run.bytes.start) as usize
                            ..(block.end - run.bytes.start) as usize,
                    );
                    self.cache_dict_block(&mut cache, block.start as usize, slice)?;
                }
            }
            drop(cache);
            self.memory.notify();
        }
        if let Some(window) = footer_window {
            let mut bytes = fetched.next().expect("footer batch");
            self.retain_prefetched(prefetch, window, bytes.swap_remove(0))?;
        }
        for (window, mut bytes) in leaf_windows.into_iter().zip(fetched) {
            self.retain_prefetched(prefetch, window, bytes.swap_remove(0))?;
        }
        Ok(())
    }

    /// Stage 2 of the cold read plan: once the ordinals an evaluation will
    /// count are known and the terms footer is resident, fetch every
    /// `doc_count` leaf they touch in ONE round trip (exact windows, up to
    /// the bridge concurrency at a time), so the scans that follow perform
    /// no IO. A no-op when the footer would still cost a round trip (the
    /// scan then pays exactly that one) or the windows are already covered.
    fn prefetch_doc_count_leaves(
        &self,
        prefetch: &mut FieldPrefetch,
        spans: &[Range<u64>],
    ) -> Result<()> {
        check_read_cancelled()?;
        let Some(BlobHandle::Ranged(terms)) = self.terms_blob.as_ref() else {
            return Ok(());
        };
        if !terms.footer_resident() {
            return Ok(());
        }
        let windows = self.plan_leaf_windows(prefetch, terms, spans, None)?;
        if windows.is_empty() {
            return Ok(());
        }
        let total = windows
            .iter()
            .map(|range| usize::try_from(range.end - range.start).unwrap_or(usize::MAX))
            .fold(0usize, usize::saturating_add);
        let _transient = self.memory.reserve(total.saturating_mul(2))?;
        let fetched = crate::source::block_fetch_bundle(
            windows
                .iter()
                .map(|window| {
                    (
                        terms.source.as_ref() as &dyn VixRangeSource,
                        vec![window.clone()],
                    )
                })
                .collect(),
        )?;
        for (window, mut bytes) in windows.into_iter().zip(fetched) {
            self.retain_prefetched(prefetch, window, bytes.swap_remove(0))?;
        }
        Ok(())
    }

    /// The absolute, not-yet-resident `doc_count` leaf windows of the terms
    /// blob covering `spans` (ordinal ranges), admitted span by span in order
    /// while the running total stays within [`PREFETCH_DOC_COUNT_MAX_BYTES`]
    /// and, when `max_leaves` is given, that many windows. Requires a
    /// resident terms footer (the leaf map comes from it without IO); an
    /// unmappable layout plans nothing.
    fn plan_leaf_windows(
        &self,
        prefetch: &mut FieldPrefetch,
        terms: &crate::source::RangedBlob,
        spans: &[Range<u64>],
        max_leaves: Option<usize>,
    ) -> Result<Vec<Range<u64>>> {
        if spans.iter().all(Range::is_empty) {
            return Ok(Vec::new());
        }
        // The mapped table is reusable for spans it already covers; an
        // unmappable layout stays unmappable whatever the spans.
        let mapped = prefetch.leaves.as_ref().is_some_and(|(mapped, leaves)| {
            leaves.is_none()
                || spans.iter().filter(|span| !span.is_empty()).all(|span| {
                    mapped
                        .iter()
                        .any(|known| known.start <= span.start && span.end <= known.end)
                })
        });
        if !mapped {
            let terms_blob = self
                .terms_blob
                .as_ref()
                .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
            let _scope = self.memory.enter();
            let wanted: Vec<Range<u64>> = spans
                .iter()
                .filter(|span| !span.is_empty())
                .cloned()
                .collect();
            let leaves =
                crate::container::blob_column_leaves(terms_blob, "doc_count", Some(&wanted))?;
            prefetch.leaves = Some((wanted, leaves));
        }
        let Some(leaves) = prefetch
            .leaves
            .as_ref()
            .and_then(|(_, leaves)| leaves.as_ref())
        else {
            return Ok(Vec::new());
        };
        let mut planned: Vec<Range<u64>> = Vec::new();
        let mut planned_bytes = 0u64;
        for span in spans.iter().filter(|span| !span.is_empty()) {
            check_read_cancelled()?;
            let first = leaves.partition_point(|leaf| leaf.rows.end <= span.start);
            let mut candidate: Vec<Range<u64>> = Vec::new();
            let mut candidate_bytes = 0u64;
            for leaf in leaves[first..]
                .iter()
                .take_while(|leaf| leaf.rows.start < span.end)
            {
                let window =
                    terms.range.start + leaf.bytes.start..terms.range.start + leaf.bytes.end;
                if prefetch.windows.covers(&window)
                    || terms.source.resident(window.clone()).is_some()
                    || planned.contains(&window)
                    || candidate.contains(&window)
                {
                    continue;
                }
                candidate_bytes += window.end - window.start;
                candidate.push(window);
            }
            if planned_bytes + candidate_bytes > PREFETCH_DOC_COUNT_MAX_BYTES
                || max_leaves.is_some_and(|max| planned.len() + candidate.len() > max)
            {
                continue;
            }
            planned_bytes += candidate_bytes;
            planned.extend(candidate);
        }
        planned.sort_unstable_by_key(|window| window.start);
        Ok(planned)
    }

    /// Admit and register one prefetched window for the operation's
    /// lifetime. Takes the window `Bytes` BY VALUE: `compact_bytes` on a
    /// moved value reuses a unique Vec-backed fetch as-is (0 copies) and
    /// copies exactly once only when the fetch shares an owner (a coalesced
    /// run) — the previous `compact_bytes(bytes.clone())` ALWAYS copied
    /// (refcount 2).
    fn retain_prefetched(
        &self,
        prefetch: &mut FieldPrefetch,
        window: Range<u64>,
        bytes: Bytes,
    ) -> Result<()> {
        let pending = self
            .memory
            .reserve(bytes.len().saturating_add(RETAINED_BYTES_OVERHEAD))?;
        prefetch.pending = Some(match prefetch.pending.take() {
            Some(previous) => previous.merge(pending),
            None => pending,
        });
        prefetch.windows.add(window, compact_bytes(bytes))?;
        Ok(())
    }

    /// The raw `tokenizer` file property (merge compatibility checks).
    pub(crate) fn tokenizer_prop(&self) -> Option<&str> {
        self.tokenizer.as_deref()
    }

    /// The parsed `fields` property entries, in field-id order.
    ///
    /// A binary table is copied out on the first call and kept: this serves
    /// the writer-side consumers (merge planning), the query path reads the
    /// table in place.
    pub(crate) fn field_entries(&self) -> &[FieldEntry] {
        match &self.fields {
            FieldTable::Owned(entries) => entries,
            FieldTable::Flat(meta) => self.owned_field_entries.get_or_init(|| {
                let entries = meta.field_entries();
                self.memory.add(FieldTable::entries_heap_bytes(&entries));
                self.memory.notify();
                entries
            }),
        }
    }

    /// The `terms` blob handle, when the file has any terms.
    pub(crate) fn terms_blob_handle(&self) -> Option<&BlobHandle> {
        self.terms_blob.as_ref()
    }

    /// Number of composite terms in the file (`term_count` property).
    pub fn term_count(&self) -> u64 {
        self.term_count
    }

    /// Whether a terms-table cell is an out-of-row POINTER CELL: the file is
    /// plist-capable, the term's `doc_count` is at/above the threshold, and
    /// the cell is non-empty (dense elision keeps the empty cell even above
    /// the threshold). The ONLY pointer-vs-inline discriminator — cell bytes
    /// are never sniffed.
    pub(crate) fn plist_pointer_cell(&self, doc_count: u64, cell: &[u8]) -> bool {
        self.plist_min_docs > 0 && doc_count >= u64::from(self.plist_min_docs) && !cell.is_empty()
    }

    /// Open a [`PlistCursor`] when `query` is a single-term leaf whose
    /// postings live out-of-row: the rank-based consumers (windowed counts,
    /// histograms) then read the skip table + touched groups instead of
    /// decoding the whole dense list into a bitmap. `None` whenever the
    /// preconditions fail — compound query, no/many matching terms, inline
    /// or dense-elided cell, plist-incapable file — and the caller falls
    /// back to the bitmap path.
    pub fn single_term_plist_cursor(
        &self,
        query: &VixQuery,
    ) -> anyhow::Result<Option<PlistCursor>> {
        let _pending = self.memory.reserve(0)?;
        if let Some(v2) = &self.vxi_v2 {
            if self.term_count == 0 {
                return Ok(None);
            }
            let Some(ordinals) = self.cursor_ordinals(query, None)? else {
                return Ok(None);
            };
            let [ordinal] = ordinals.value[..] else {
                return Ok(None);
            };
            return Ok(v2.open_plist_v2_for_ordinal(ordinal)?.map(|h| match h {
                crate::vxi_v2::V2PlistHandle::Memory {
                    record,
                    doc_count,
                    row_count,
                } => PlistCursor {
                    record: PlistCursorRecord::V2Memory { record, row_count },
                    doc_count,
                },
                crate::vxi_v2::V2PlistHandle::Ranged {
                    source,
                    range,
                    prefix,
                    header,
                    doc_count,
                    row_count,
                } => PlistCursor {
                    record: PlistCursorRecord::V2Ranged {
                        source,
                        range,
                        prefix,
                        header,
                        row_count,
                    },
                    doc_count,
                },
            }));
        }
        if self.plist_min_docs == 0 || self.term_count == 0 {
            return Ok(None);
        }
        let Some(ordinals) = self.cursor_ordinals(query, None)? else {
            return Ok(None);
        };
        let [ordinal] = ordinals.value[..] else {
            return Ok(None);
        };
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        let batches = scan_blob(
            terms_blob,
            Some(&["doc_count", "postings"]),
            RowSelection::Indices(vec![ordinal]),
        )?;
        for batch in &batches {
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            if batch.num_rows() > 0 {
                let doc_count = doc_counts[0];
                let cell = postings.value(0);
                if doc_count > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    ))
                    .into());
                }
                if !self.plist_pointer_cell(doc_count, cell) {
                    return Ok(None);
                }
                return Ok(Some(self.open_plist_cursor(cell, doc_count)?));
            }
        }
        Ok(None)
    }

    /// Open one out-of-row postings pointer for rank consumers. In-memory
    /// readers retain the record slice; ranged readers keep only a bounded
    /// prefix containing the skip header and fetch selected groups on demand.
    fn open_plist_cursor(&self, cell: &[u8], doc_count: u64) -> Result<PlistCursor> {
        const PREFIX_BYTES: u64 = 64 * 1024;

        let (offset, end) = self.plist_pointer_window(cell)?;
        let handle = self
            .plist_blob
            .as_ref()
            .expect("plist_pointer_window checked the blob");
        let record = match handle {
            BlobHandle::Mem(bytes) => {
                let record = bytes.slice(offset as usize..end as usize);
                let header_len = postings::record_header_len(&record)?;
                if header_len > record.len() {
                    return Err(VixError::Malformed(format!(
                        "plist header is {header_len} bytes but record is only {} bytes",
                        record.len()
                    )));
                }
                PlistCursorRecord::Memory(record)
            }
            BlobHandle::Ranged(ranged) => {
                let start = ranged.range.start.checked_add(offset).ok_or_else(|| {
                    VixError::Malformed("plist record start overflows u64".to_string())
                })?;
                let end = ranged.range.start.checked_add(end).ok_or_else(|| {
                    VixError::Malformed("plist record end overflows u64".to_string())
                })?;
                let prefix_end = start + (end - start).min(PREFIX_BYTES);
                let mut prefix =
                    crate::source::block_fetch(ranged.source.as_ref(), start..prefix_end)?;
                let header_len = postings::record_header_len(&prefix)?;
                let record_len = usize::try_from(end - start).map_err(|_| {
                    VixError::Malformed("plist record length overflows usize".to_string())
                })?;
                if header_len > record_len {
                    return Err(VixError::Malformed(format!(
                        "plist header is {header_len} bytes but record is only {record_len} bytes"
                    )));
                }
                if header_len > prefix.len() {
                    let header_end = start.checked_add(header_len as u64).ok_or_else(|| {
                        VixError::Malformed("plist header end overflows u64".to_string())
                    })?;
                    let rest =
                        crate::source::block_fetch(ranged.source.as_ref(), prefix_end..header_end)?;
                    let mut complete = Vec::with_capacity(header_len);
                    complete.extend_from_slice(&prefix);
                    complete.extend_from_slice(&rest);
                    prefix = Bytes::from(complete);
                }
                PlistCursorRecord::Ranged {
                    source: Arc::clone(&ranged.source),
                    range: start..end,
                    prefix,
                    header_len,
                    reuse: crate::reader_compact::plist_cursor_reuse()
                        .then(|| PlistCursorReuse::new(Arc::clone(&self.memory))),
                }
            }
        };
        Ok(PlistCursor { record, doc_count })
    }

    /// Resolve one out-of-row postings POINTER CELL (`[u64 LE offset]
    /// [u32 LE len]`) to all [`postings::encode_record`] bytes it addresses.
    /// Full bitmap decoders use this path; rank consumers use
    /// [`Self::open_plist_cursor`] instead.
    pub(crate) fn plist_record_bytes(&self, cell: &[u8]) -> Result<Bytes> {
        let (offset, end) = self.plist_pointer_window(cell)?;
        let handle = self
            .plist_blob
            .as_ref()
            .expect("plist_pointer_window checked the blob");
        match handle {
            BlobHandle::Mem(bytes) => Ok(bytes.slice(offset as usize..end as usize)),
            BlobHandle::Ranged(ranged) => crate::source::block_fetch(
                ranged.source.as_ref(),
                ranged.range.start + offset..ranged.range.start + end,
            ),
        }
    }

    /// Validate one pointer cell and return its `(offset, end)` window in
    /// the `plist` blob (shared by the single and batched resolvers).
    fn plist_pointer_window(&self, cell: &[u8]) -> Result<(u64, u64)> {
        let (offset, len) = postings::decode_pointer_cell(cell)?;
        let len = u64::from(len);
        let handle = self.plist_blob.as_ref().ok_or_else(|| {
            VixError::Malformed("postings pointer cell in a file without a plist blob".to_string())
        })?;
        let blob_len = match handle {
            BlobHandle::Mem(bytes) => bytes.len() as u64,
            BlobHandle::Ranged(ranged) => ranged.len(),
        };
        let end = offset.checked_add(len).filter(|&end| end <= blob_len);
        let Some(end) = end else {
            return Err(VixError::Malformed(format!(
                "plist pointer {offset}+{len} out of bounds ({blob_len}-byte plist blob)"
            )));
        };
        Ok((offset, end))
    }

    /// Resolve MANY out-of-row postings pointer windows in one batched
    /// round trip (`block_fetch_many` — the ladder/S3 issue one request)
    /// instead of a point fetch per term: the #27 coalescing lever for
    /// OR-heavy unions and dictionary-served filtered group-bys. Records
    /// return positionally.
    fn plist_records_batch(&self, windows: &[(u64, u64)]) -> Result<Vec<Bytes>> {
        if windows.is_empty() {
            return Ok(Vec::new());
        }
        let handle = self.plist_blob.as_ref().ok_or_else(|| {
            VixError::Malformed("postings pointer cell in a file without a plist blob".to_string())
        })?;
        match handle {
            BlobHandle::Mem(bytes) => Ok(windows
                .iter()
                .map(|&(offset, end)| bytes.slice(offset as usize..end as usize))
                .collect()),
            BlobHandle::Ranged(ranged) => crate::source::block_fetch_many(
                ranged.source.as_ref(),
                windows
                    .iter()
                    .map(|&(offset, end)| ranged.range.start + offset..ranged.range.start + end)
                    .collect(),
            ),
        }
    }

    /// Whether this file carries a per-file value-bloom blob.
    pub fn has_file_blooms(&self) -> bool {
        self.bloom_blob.is_some()
    }

    /// The term-dictionary field id of `name`, when the field is
    /// value-indexed in this file (the bloom backfill's key for filtering
    /// composite keys by field).
    pub fn term_field_id(&self, name: &str) -> Option<u16> {
        self.field_id(name)
    }

    /// Every value-term field of this file as `(field id, name)` pairs —
    /// the #48 composite coverage set for dictionary-walk bloom builds.
    /// FTS and key fields are excluded by construction (the map only holds
    /// `term`-typed entries).
    pub fn term_fields(&self) -> impl Iterator<Item = (u16, &str)> + '_ {
        self.fields.iter().enumerate().filter_map(|(index, entry)| {
            (entry.has_type(FIELD_TYPE_TERM) && index <= usize::from(u16::MAX))
                .then_some((index as u16, entry.name))
        })
    }

    /// #52: APPROXIMATE distinct-term count per value-term field, from the
    /// field-major dictionary's block metadata alone (no block decodes).
    /// Each field's span is bounded by `predecessor_block` binary searches
    /// on the 2-byte fid prefix, so the error is at most one block per
    /// boundary — callers gate decisions on ratios plus a large absolute
    /// floor, where block granularity is noise. Returns `(name, count)`.
    pub fn term_counts_by_field(&self) -> Result<Vec<(String, u64)>> {
        if self.term_count() == 0 {
            return Ok(Vec::new());
        }
        if !self
            .fields
            .iter()
            .any(|entry| entry.has_type(FIELD_TYPE_TERM))
        {
            return Ok(Vec::new());
        }
        if let Some(v2) = &self.vxi_v2 {
            let idx = v2.dict_index();
            let total = self.term_count();
            let mut ids: Vec<(u16, &str)> = self.term_fields().collect();
            ids.sort_unstable_by_key(|(id, _)| *id);
            let mut out = Vec::with_capacity(ids.len());
            for (id, name) in ids {
                let count = if let Some(br) = idx.field_block_range(id) {
                    if br.is_empty() {
                        0
                    } else {
                        let start_ord = u64::from(idx.blocks[br.start].first_ordinal);
                        let end_ord = idx
                            .blocks
                            .get(br.end)
                            .map_or(total, |m| u64::from(m.first_ordinal));
                        end_ord.saturating_sub(start_ord)
                    }
                } else {
                    0
                };
                out.push((name.to_string(), count));
            }
            return Ok(out);
        }
        let index = self.dict_index()?;
        let total = self.term_count();
        let mut ids: Vec<(u16, &str)> = self.term_fields().collect();
        ids.sort_unstable_by_key(|(id, _)| *id);
        // start ordinal (block-approximate) of each fid's key range
        let mut starts: Vec<(usize, u64)> = Vec::with_capacity(ids.len());
        for (pos, (id, _)) in ids.iter().enumerate() {
            let block = index.predecessor_block(&id.to_be_bytes())?.unwrap_or(0);
            starts.push((pos, index.meta(block).1));
        }
        let mut out = Vec::with_capacity(ids.len());
        for (pos, start) in &starts {
            let end = starts.get(pos + 1).map(|(_, next)| *next).unwrap_or(total);
            out.push((ids[*pos].1.to_string(), end.saturating_sub(*start)));
        }
        Ok(out)
    }

    /// Parse the per-file value blooms (`bloom` blob) if present. On ranged
    /// readers this fetches the whole blob (small: megabytes at trace-scale
    /// cardinality) in one ranged read.
    ///
    /// A blob that FETCHES but does not PARSE is file-shaped corruption: the
    /// error carries the [`crate::bloom::UnbuildableFile`] marker so retry
    /// queues stop re-queuing it. Fetch failures stay unmarked (transient).
    pub fn file_blooms(&self) -> anyhow::Result<Option<Vec<crate::bloom::FileBloom>>> {
        let Some(handle) = self.bloom_blob.as_ref() else {
            return Ok(None);
        };
        let bytes = match handle {
            BlobHandle::Mem(b) => b.clone(),
            BlobHandle::Ranged(r) => {
                crate::source::block_fetch(r.source.as_ref(), r.range.clone())?
            }
        };
        Ok(Some(
            crate::bloom::parse_file_blooms(&bytes).map_err(unbuildable)?,
        ))
    }

    /// Stream every composite term of the file in ordinal (== key) order:
    /// `on_term(raw composite key, doc_count, sorted doc ids)`. Dense-elided
    /// postings are expanded to the explicit `0..row_count` list. The whole
    /// `terms` table is decoded sequentially — this is a verification /
    /// diagnostics API (differential merge tests, index dumps), not a query
    /// path.
    pub fn for_each_term(&self, on_term: &mut TermVisitor<'_>) -> anyhow::Result<()> {
        self.for_each_term_inner(on_term)
    }

    /// The walk's own consistency checks (`doc_count` vs `row_count`, terms
    /// rows vs dictionary keys, dense-elision shape, coverage) are pure
    /// functions of the file bytes: their failures carry the
    /// [`crate::bloom::UnbuildableFile`] marker so retry queues can tell a
    /// corrupt file from a transient fetch failure (which stays unmarked).
    fn for_each_term_inner(&self, on_term: &mut TermVisitor<'_>) -> anyhow::Result<()> {
        if self.term_count == 0 {
            return Ok(());
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2
                .for_each_term_raw(on_term)
                .map_err(|e| match e.downcast::<VixError>() {
                    Ok(v @ VixError::Malformed(_)) => unbuildable(v),
                    Ok(other) => other.into(),
                    Err(orig) => orig,
                });
        }
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| unbuildable(VixError::Malformed("missing terms blob".to_string())))?;
        // The `terms` rows are written in global ordinal order, and streaming
        // the row-group FSTs in directory order yields keys in exactly that
        // order — zip the two streams.
        let _scope = self.memory.enter();
        let batches = scan_blob(
            terms_blob,
            Some(&["doc_count", "postings"]),
            RowSelection::All,
        )?;
        let mut columns = Vec::with_capacity(batches.len());
        for batch in &batches {
            columns.push((
                column_u64(batch, "doc_count")?,
                column_binary(batch, "postings")?,
            ));
        }
        let (mut batch_index, mut row_index) = (0usize, 0usize);
        let mut ids: Vec<u32> = Vec::new();
        let mut seen = 0u64;
        // a full-dictionary walk: one fetch of the whole blocks region,
        // then a straight in-memory decode in ordinal order
        let dict_index = self.dict_index()?;
        let all = self.dict_blocks_all()?;
        let blob_len = all.len() as u64;
        for b in 0..dict_index.block_count() {
            check_read_cancelled()?;
            let range = dict_index.block_range(b, blob_len);
            let mut iter =
                crate::dict_blocks::BlockIter::new(&all[range.start as usize..range.end as usize]);
            while let Some(key) = iter.next()? {
                while batch_index < columns.len() && row_index >= columns[batch_index].0.len() {
                    batch_index += 1;
                    row_index = 0;
                }
                let Some((doc_counts, postings)) = columns.get(batch_index) else {
                    return Err(unbuildable(VixError::Malformed(
                        "terms table has fewer rows than dictionary keys".to_string(),
                    )));
                };
                let doc_count = doc_counts[row_index];
                // `doc_count` is file data and sizes the reserve below:
                // validate it BEFORE it can turn one corrupt cell into a
                // multi-gigabyte allocation (which aborts the process
                // instead of unwinding), exactly as the union path does.
                if doc_count > self.row_count {
                    return Err(unbuildable(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    ))));
                }
                let blob = postings.value(row_index);
                row_index += 1;
                ids.clear();
                if blob.is_empty() && doc_count > 0 {
                    if doc_count != self.row_count {
                        return Err(unbuildable(VixError::Malformed(format!(
                            "empty postings blob for a term with doc_count {doc_count} != \
                             row_count {} (not dense-elided, so corrupt)",
                            self.row_count
                        ))));
                    }
                    ids.extend(0..self.row_count as u32);
                } else if self.plist_min_docs > 0 && doc_count >= u64::from(self.plist_min_docs) {
                    // out-of-row postings: the threshold — never the cell
                    // bytes — says this non-empty cell is a pointer; resolve
                    // it through the plist blob and decode the record's blob
                    // region (stage-2 minimal resolution; the query paths
                    // learn pointer cells in stage 3)
                    let record = self.plist_record_bytes(blob)?;
                    ids.reserve(doc_count as usize);
                    postings::decode_each(
                        postings::record_blob(&record).map_err(unbuildable)?,
                        doc_count as usize,
                        |doc| {
                            ids.push(doc);
                            Ok(())
                        },
                    )
                    .map_err(unbuildable)?;
                } else {
                    ids.reserve(doc_count as usize);
                    // the postings blob is already resident: decode failures
                    // are corrupt bytes, not IO
                    postings::decode_each(blob, doc_count as usize, |doc| {
                        ids.push(doc);
                        Ok(())
                    })
                    .map_err(unbuildable)?;
                }
                on_term(key, doc_count, &ids).map_err(VixError::Callback)?;
                seen += 1;
            }
        }
        if seen != self.term_count {
            return Err(unbuildable(VixError::Malformed(format!(
                "terms enumeration covered {seen} keys, expected {}",
                self.term_count
            ))));
        }
        Ok(())
    }

    fn v4_docs(&self) -> Result<Option<Arc<crate::v4::VixDocsV4>>> {
        match &self.v4_docs {
            Some(backing) => Ok(Some(backing.get_or_open()?)),
            None => Ok(None),
        }
    }

    /// Non-blocking peek of this reader's cached [`crate::v4::VixDocsV4Shared`] handle,
    /// if this is a Format Version 4 file whose data metadata has already been opened.
    pub fn v4_docs_shared(&self) -> Option<Arc<crate::v4::VixDocsV4Shared>> {
        self.v4_docs.as_ref().and_then(V4DocsBacking::peek_shared)
    }

    /// Seed this reader's lazy Format Version 4 metadata handle from an external cache
    /// (such as `V4_DOCS_CACHE`) so subsequent docs reads through `VixReader` skip the
    /// data-file tail fetch.
    pub fn seed_v4_docs_shared(&self, shared: Arc<crate::v4::VixDocsV4Shared>) {
        if let Some(backing) = &self.v4_docs {
            backing.seed_shared(shared);
        }
    }

    /// Load (or return the cached) docs-blob schema.
    fn docs_schema_inner(&self) -> Result<SchemaRef> {
        let _scope = self.memory.enter();
        check_read_cancelled()?;
        if let Some(schema) = self.docs_schema.get() {
            return Ok(Arc::clone(schema));
        }
        if let Some(v4) = self.v4_docs()? {
            let schema = Arc::clone(v4.schema());
            if self.docs_schema.set(Arc::clone(&schema)).is_ok() {
                self.memory.add(schema_memory_size(&schema));
                self.memory.notify();
            }
            return Ok(Arc::clone(self.docs_schema.get().unwrap_or(&schema)));
        }
        let (schema, _opening) = crate::container::blob_arrow_schema_owned(&self.docs_blob)?;
        let schema = Arc::new(crate::reader_compact::schema(schema));
        for required in [TIMESTAMP_COL_NAME, SOURCE_COL_NAME] {
            if schema.field_with_name(required).is_err() {
                return Err(VixError::Malformed(format!(
                    "docs blob is missing the {required:?} column"
                )));
            }
        }
        // Concurrent loads race benignly: first writer wins, both computed
        // the same schema from the same immutable blob.
        if self.docs_schema.set(Arc::clone(&schema)).is_ok() {
            self.memory.add(schema_memory_size(&schema));
            self.memory.notify();
        }
        Ok(Arc::clone(self.docs_schema.get().unwrap_or(&schema)))
    }

    /// Every value-indexed field name of this file, in field-id order:
    /// `fields` property entries carrying the `term` **or** `fts` type (both
    /// own a field id; fts fields hold tokens instead of raw values). The
    /// compactor rebuilds its merged-file schema from this set, so fts
    /// fields must stay in it — dropping them would degrade their tokens to
    /// `partial_fields` after a merge.
    pub fn term_field_names(&self) -> Vec<&str> {
        self.fields
            .iter()
            .filter(|entry| entry.has_type(FIELD_TYPE_TERM) || entry.has_type(FIELD_TYPE_FTS))
            .map(|entry| entry.name)
            .collect()
    }

    /// Whether the file stores this field natively (readable via
    /// [`Self::read_column`] / [`Self::read_column_rows`]). The
    /// `_source`/`_original` columns are not column-store *fields*; read
    /// them via [`Self::read_source`] / [`Self::read_docs_column`].
    pub fn has_column_store_field(&self, name: &str) -> bool {
        self.fields
            .iter()
            .any(|entry| entry.name == name && entry.has_type(FIELD_TYPE_CS))
    }

    /// Read one column-store column at the given row indices only (vortex
    /// point reads). Indices are sorted and deduped internally; the returned
    /// array holds the values in ascending row order.
    pub fn read_column_rows(&self, name: &str, rows: &[u64]) -> anyhow::Result<ArrowArrayRef> {
        Ok(self.read_column_rows_inner(name, rows)?)
    }

    /// Read the `_source` strings of the given rows (vortex point reads via
    /// row indices). Indices are sorted and deduped internally; the returned
    /// array holds the strings in ascending row order.
    pub fn read_source(&self, row_ids: &[u64]) -> anyhow::Result<StringArray> {
        Ok(self.read_source_inner(row_ids)?)
    }

    /// Read one `docs`-blob column across all documents. Unlike
    /// [`Self::read_column`] this also reaches `_source`/`_original`.
    pub fn read_docs_column(&self, name: &str) -> anyhow::Result<ArrowArrayRef> {
        Ok(self.read_docs_column_inner(name)?)
    }

    /// Read one `docs`-blob column at the given row indices only (sorted and
    /// deduped internally, values in ascending row order).
    pub fn read_docs_column_rows(
        &self,
        name: &str,
        row_ids: &[u64],
    ) -> anyhow::Result<ArrowArrayRef> {
        Ok(self.read_docs_column_rows_inner(name, row_ids)?)
    }

    /// Point-read aligned docs columns in the requested column and row order.
    /// Names must be nonempty and distinct; rows must be ascending, unique,
    /// in bounds, and contain at most 65,536 entries. Unlike the single-column
    /// API, invalid ordering is rejected rather than silently normalized.
    pub fn read_docs_columns_rows(&self, names: &[&str], row_ids: &[u64]) -> Result<RecordBatch> {
        check_read_cancelled()?;
        let schema = self.docs_schema_inner()?;
        if let Some(v4) = self.v4_docs()? {
            if names.is_empty()
                || names
                    .iter()
                    .enumerate()
                    .any(|(i, name)| names[..i].contains(name))
            {
                return Err(VixError::InvalidQuery(
                    "docs point projection requires nonempty, distinct column names".into(),
                ));
            }
            if row_ids.len() > 65_536 || row_ids.windows(2).any(|rows| rows[0] >= rows[1]) {
                return Err(VixError::InvalidQuery(
                    "docs point projection requires at most 65536 ascending, unique rows".into(),
                ));
            }
            self.check_row_bounds(row_ids)?;
            let indices = names
                .iter()
                .map(|name| {
                    schema
                        .index_of(name)
                        .map_err(|_| VixError::ColumnNotFound((*name).to_string()))
                })
                .collect::<Result<Vec<_>>>()?;
            let projected_schema = Arc::new(schema.project(&indices)?);
            if row_ids.is_empty() {
                return Ok(RecordBatch::new_empty(projected_schema));
            }
            let mut batches = Vec::new();
            v4.scan_page_range(
                0..v4.page_count(),
                names,
                Some(row_ids),
                None,
                &[],
                &[],
                &crate::v4::VixV4ScanOptions::configured(),
                &mut |b| {
                    batches.push(b);
                    Ok(())
                },
            )?;
            return if batches.len() == 1 {
                Ok(batches.into_iter().next().unwrap())
            } else {
                Ok(arrow::compute::concat_batches(&projected_schema, &batches)?)
            };
        }
        self.read_columns_rows_from(&self.docs_blob, &schema, names, row_ids)
    }

    /// Filter selected docs rows without retaining decoded batches across chunks.
    /// `None` refuses the entire operation when its decoded-byte budget is spent.
    /// Only a completed scan publishes a bitmap; callback and read errors propagate.
    pub fn filter_docs_columns_rows(
        &self,
        names: &[&str],
        selected: &BooleanBuffer,
        max_bytes: u64,
        predicate: &mut dyn FnMut(&RecordBatch) -> anyhow::Result<arrow::array::BooleanArray>,
    ) -> anyhow::Result<Option<BooleanBuffer>> {
        check_read_cancelled()?;
        if selected.len() as u64 != self.row_count() {
            return Err(VixError::InvalidQuery(
                "docs filter bitmap length differs from row count".into(),
            )
            .into());
        }
        if names.is_empty()
            || names
                .iter()
                .enumerate()
                .any(|(i, name)| names[..i].contains(name))
        {
            return Err(VixError::InvalidQuery(
                "docs filter requires nonempty, distinct column names".into(),
            )
            .into());
        }
        let schema = self.docs_schema_inner()?;
        let indices = names
            .iter()
            .map(|name| {
                schema
                    .index_of(name)
                    .map_err(|_| VixError::ColumnNotFound((*name).to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let projected_schema = schema.project(&indices)?;
        let count = selected.count_set_bits();
        let bitmap_bytes = selected.len().div_ceil(512).saturating_mul(64);
        let selection_bytes = residual_selection_bytes(selected);
        let scratch_bytes = selection_bytes.saturating_add(bitmap_bytes.saturating_mul(2));
        if scratch_bytes as u64 > max_bytes {
            return Ok(None);
        }
        let _scope = self.memory.enter();
        // Admit selection construction, optimization and aligned output before allocation.
        let mut _scratch = self.memory.reserve(scratch_bytes)?;
        let mut exact = BooleanBufferBuilder::new(selected.len());
        exact.append_n(selected.len(), false);
        let actual_scratch_bytes =
            selection_bytes.saturating_add((exact.capacity() / 8).saturating_mul(2));
        let capacity_extra = self
            .memory
            .reserve(actual_scratch_bytes.saturating_sub(scratch_bytes))?;
        _scratch = _scratch.merge(capacity_extra);
        let scratch_bytes = scratch_bytes.max(actual_scratch_bytes);
        if scratch_bytes as u64 > max_bytes {
            return Ok(None);
        }
        if count == 0 {
            return Ok(Some(exact.finish()));
        }
        // Match scan_core_docs: IncludeRoaring is applied by native scan before
        // Arrow conversion. In particular, do not widen sparse candidates to a Range.
        let mut selection: roaring::RoaringTreemap =
            selected.set_indices().map(|row| row as u64).collect();
        selection.optimize();
        let operation = Arc::new(ResidualReadOperation {
            parent: crate::source::current_read_operation(),
            memory: Arc::clone(&self.memory),
            max_bytes,
            spent: std::sync::atomic::AtomicU64::new(scratch_bytes as u64),
            refused: std::sync::atomic::AtomicBool::new(false),
        });
        let mut next = 0usize;
        let mut row_ids = selected.set_indices();
        if let Some(v4) = self.v4_docs()? {
            let sel_vec: Vec<u64> = selected.set_indices().map(|r| r as u64).collect();
            let v4_res = crate::source::with_residual_read_operation(operation.clone(), || {
                v4.scan_page_range(
                    0..v4.page_count(),
                    names,
                    Some(&sel_vec),
                    None,
                    &[],
                    &[],
                    &crate::v4::VixV4ScanOptions::configured(),
                    &mut |batch| {
                        check_read_cancelled()?;
                        if batch.num_rows() > count - next {
                            return Err(VixError::Malformed(
                                "docs filter returned unexpected row count".into(),
                            ));
                        }
                        let pending = operation.reserve(
                            batch
                                .get_array_memory_size()
                                .saturating_mul(2)
                                .saturating_add(batch.num_rows().saturating_mul(2)),
                        )?;
                        let batch = Admitted {
                            value: batch,
                            _pending: pending,
                        };
                        let mask = predicate(&batch.value).map_err(VixError::Callback)?;
                        if mask.len() != batch.value.num_rows() {
                            return Err(VixError::Malformed(
                                "docs filter predicate returned wrong row count".into(),
                            ));
                        }
                        for (offset, row) in
                            row_ids.by_ref().take(batch.value.num_rows()).enumerate()
                        {
                            if mask.is_valid(offset) && mask.value(offset) {
                                exact.set_bit(row, true);
                            }
                        }
                        next += batch.value.num_rows();
                        check_read_cancelled()?;
                        Ok(())
                    },
                )
            });
            check_read_cancelled()?;
            if operation.refused.load(Ordering::Acquire) {
                return Ok(None);
            }
            v4_res?;
            if next != count {
                return Err(VixError::Malformed(format!(
                    "docs filter returned {next} candidates, expected {count}"
                ))
                .into());
            }
            return Ok(Some(exact.finish()));
        }
        let result = crate::source::with_residual_read_operation(operation.clone(), || {
            scan_blob_streaming(
                &self.docs_blob,
                Some(names),
                RowSelection::Vortex(vortex::scan::selection::Selection::IncludeRoaring(
                    selection,
                )),
                None,
                None,
                0,
                &mut |batch| {
                    check_read_cancelled()?;
                    if batch.schema().fields() != projected_schema.fields()
                        || batch.num_rows() > count - next
                    {
                        return Err(VixError::Malformed(
                            "docs filter returned unexpected schema or row count".into(),
                        ));
                    }
                    // The output and predicate scratch remain owned throughout
                    // this synchronous callback; no batch escapes the operation.
                    let pending = operation.reserve(
                        batch
                            .get_array_memory_size()
                            .saturating_mul(2)
                            .saturating_add(batch.num_rows().saturating_mul(2)),
                    )?;
                    let batch = Admitted {
                        value: batch,
                        _pending: pending,
                    };
                    let batch_ref = &batch.value;
                    let mask = predicate(batch_ref).map_err(VixError::Callback)?;
                    if mask.len() != batch_ref.num_rows() {
                        return Err(VixError::Malformed(
                            "docs filter predicate returned wrong row count".into(),
                        ));
                    }
                    for (offset, row) in row_ids.by_ref().take(batch_ref.num_rows()).enumerate() {
                        if mask.is_valid(offset) && mask.value(offset) {
                            exact.set_bit(row, true);
                        }
                    }
                    next += batch_ref.num_rows();
                    drop(mask);
                    drop(batch);
                    check_read_cancelled()?;
                    Ok(())
                },
            )
        });
        check_read_cancelled()?;
        if operation.refused.load(Ordering::Acquire) {
            return Ok(None);
        }
        result?;
        if next != count {
            return Err(VixError::Malformed(format!(
                "docs filter returned {next} candidates, expected {count}"
            ))
            .into());
        }
        Ok(Some(exact.finish()))
    }

    /// A docs-blob handle for bounded point reads that leaves NO trace in
    /// this reader. Opening the docs blob consumes its Vortex footer (~1 MB
    /// on wide, many-chunk production files: 2,233 columns × 65 chunks of
    /// segment map) and a reader retains that window for later opens; a
    /// cached reader's metadata tier is sized for ~1 MB per file, so a
    /// per-file residual read through `docs_blob` would cut the reader
    /// cache's file coverage by two thirds. The handle returned here owns
    /// its own footer state and drops it with itself; repeats of the same
    /// predicate are served by the exact result memo one layer up, so the
    /// footer is re-read only for new predicates — what the scan branch's
    /// private open paid for every query before. The first open reads
    /// [`DETACHED_DOCS_FOOTER_READ_BYTES`] at once: one round trip instead
    /// of the 256 KiB probe + `NeedMoreData` prefix, the same bytes.
    pub fn detached_docs(&self) -> DocsPointReader<'_> {
        let blob = match &self.docs_blob {
            BlobHandle::Mem(bytes) => BlobHandle::Mem(bytes.clone()),
            BlobHandle::Ranged(ranged) => {
                BlobHandle::Ranged(crate::source::RangedBlob::with_initial_read(
                    Arc::clone(&ranged.source),
                    ranged.range.clone(),
                    DETACHED_DOCS_FOOTER_READ_BYTES,
                ))
            }
        };
        DocsPointReader {
            reader: self,
            blob,
            schema: OnceLock::new(),
            windows: crate::source::PrefetchedWindows::recording(),
        }
    }

    fn read_columns_rows_from(
        &self,
        blob: &BlobHandle,
        schema: &SchemaRef,
        names: &[&str],
        row_ids: &[u64],
    ) -> Result<RecordBatch> {
        if names.is_empty()
            || names
                .iter()
                .enumerate()
                .any(|(i, name)| names[..i].contains(name))
        {
            return Err(VixError::InvalidQuery(
                "docs point projection requires nonempty, distinct column names".into(),
            ));
        }
        if row_ids.len() > 65_536 || row_ids.windows(2).any(|rows| rows[0] >= rows[1]) {
            return Err(VixError::InvalidQuery(
                "docs point projection requires at most 65536 ascending, unique rows".into(),
            ));
        }
        self.check_row_bounds(row_ids)?;
        let indices = names
            .iter()
            .map(|name| {
                schema
                    .index_of(name)
                    .map_err(|_| VixError::ColumnNotFound((*name).to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let projected_schema = Arc::new(schema.project(&indices)?);
        if row_ids.is_empty() {
            return Ok(RecordBatch::new_empty(projected_schema));
        }
        let _scope = self.memory.enter();
        let mut batches = Vec::new();
        let mut returned_rows = 0usize;
        let result = scan_blob_streaming(
            blob,
            Some(names),
            RowSelection::Indices(row_ids.to_vec()),
            None,
            None,
            0,
            &mut |batch| {
                if batch.schema().fields() != projected_schema.fields() {
                    return Err(VixError::Malformed(
                        "docs point projection returned different columns or types".into(),
                    ));
                }
                if batch.num_rows() > row_ids.len() - returned_rows {
                    return Err(VixError::Malformed(
                        "docs point projection returned more rows than requested".into(),
                    ));
                }
                returned_rows += batch.num_rows();
                batches.push(batch);
                Ok(())
            },
        );
        check_read_cancelled()?;
        result?;
        if returned_rows != row_ids.len() {
            return Err(VixError::Malformed(format!(
                "docs point projection returned {returned_rows} rows, expected {}",
                row_ids.len()
            )));
        }
        let batch = if batches.len() == 1 {
            batches.into_iter().next().expect("one batch")
        } else {
            arrow::compute::concat_batches(&projected_schema, &batches)?
        };
        check_read_cancelled()?;
        Ok(batch)
    }

    /// Read one `docs`-blob column in **dictionary form**, chunk by chunk:
    /// each chunk exposes per-row `codes` into its `values` array (null code
    /// = null row) instead of one materialized value per row. Chunks that
    /// are dictionary-encoded on disk (the norm for low-cardinality string
    /// columns) come back at their stored size; other encodings are
    /// dictionary-converted by vortex, costing about a canonical read.
    /// Group-by consumers count codes and stringify each distinct value
    /// once. Value sets are per chunk and may include unreferenced entries.
    pub fn read_docs_column_dict(&self, name: &str) -> anyhow::Result<Vec<DocsDictChunk>> {
        Ok(self.read_docs_column_dict_inner(name)?)
    }

    /// Bitmap of documents that have a non-null value at the flattened
    /// `path` (key terms; unknown paths yield the all-zeros bitmap).
    pub fn key_exists(&self, path: &str) -> anyhow::Result<BooleanBuffer> {
        Ok(self.key_exists_inner(path)?)
    }

    /// Whether ANY document of this file carries a (non-null) value at the
    /// flattened `path` — a key-term dictionary probe (directory prune plus
    /// at most one FST cell load; no postings IO). `Ok(false)` PROVES the
    /// path is absent (NULL) in every document: writers emit one key term
    /// per distinct path with any non-null value, for columns of every
    /// arrow type and regardless of term/fts/column-store marking. The
    /// internal columns the writer never key-indexes (`_timestamp`,
    /// `_o2_id`, `_original`, `_source`) report `true` — every document
    /// carries them.
    pub fn key_term_exists(&self, path: &str) -> anyhow::Result<bool> {
        if NON_INDEXED_COLS.contains(&path) || path == SOURCE_COL_NAME {
            return Ok(true);
        }
        Ok(self
            .lookup_exact(&self.composite(path.as_bytes(), KEY_FIELD_ID))?
            .is_some())
    }

    /// All indexed key paths starting with `prefix`, with their doc counts,
    /// in ascending path order (FST range scan over key terms; an empty
    /// prefix lists the file's whole path coverage).
    pub fn keys_with_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        Ok(self.keys_with_prefix_inner(prefix)?)
    }

    /// Exact per-value document counts of `field`, straight from the term
    /// dictionary — `(raw value bytes, doc_count)` in ascending byte order.
    /// No postings and no docs blob are touched (only the `doc_count`
    /// column, which dense-elided terms still carry), so an unfiltered
    /// full-range `GROUP BY field` TopN/Distinct is answerable from this
    /// alone.
    ///
    /// Returns `Ok(None)` when the file cannot prove the counts are exact
    /// per-value counts, and the caller must fall back to the docs columns
    /// (or a scan):
    /// - the field is in `partial_fields` (type drift / field-id overflow / source keys outside the
    ///   term plan / legacy pre-2026-08-12 taint),
    /// - the field is fts-marked in this file (its dictionary holds tokens, not raw values),
    /// - the raw-term doc counts PLUS the field's `oversize_skips` allowance do not sum to the
    ///   key-term doc count — some docs carry values the dictionary lacks for a reason other than
    ///   an oversize skip (e.g. a field stored under a non-string type in this file has key terms
    ///   only). The empty string is a countable value: writers raw-index it, so `("", doc_count)`
    ///   appears like any other value.
    ///
    /// Oversize-skipped values (the 2026-08-12 performance-first trade) do
    /// NOT refuse the serve: the counts simply OMIT those values, and their
    /// docs appear in no group.
    ///
    /// `Ok(Some(vec![]))` means every doc carrying `field` is accounted for
    /// with no servable value — no docs at all, or only oversize-skipped
    /// ones — an exact empty group list under the trade above.
    pub fn field_value_counts(&self, field: &str) -> anyhow::Result<Option<FieldValueCounts>> {
        Ok(self.field_value_counts_inner(field)?)
    }

    /// Filtered variant of [`VixReader::field_value_counts`]: per raw string
    /// value of `field`, the number of its documents whose bit is set in
    /// `filter` (a row bitmap of length `row_count`). Zero-hit values are
    /// omitted. Eligibility is IDENTICAL to the unfiltered variant — same
    /// pre-checks and the same doc-count reconciliation against the key
    /// term — because both depend on the dictionary holding EVERY document's
    /// value; `Ok(None)` when this file cannot prove that. Cost is one
    /// decode of the field's postings (SIMD, ≈ the field's row count in
    /// ids) — the fast serve for group-bys over files that predate the
    /// field's `column_store_fields` entry.
    ///
    /// `cap` (#29 lever 2) bounds the value enumeration: a field with more
    /// than `cap` distinct string values returns `Ok(None)` after touching
    /// at most `cap` keys, so per-file memory stays bounded no matter the
    /// field's cardinality and the caller falls back to the scan paths.
    pub fn field_value_counts_filtered(
        &self,
        field: &str,
        filter: &BooleanBuffer,
        cap: usize,
    ) -> anyhow::Result<Option<FieldValueCounts>> {
        Ok(self.field_value_counts_filtered_inner(field, filter, cap)?)
    }

    /// #29 lever 1: the top `cap` values of `field` by exact doc count,
    /// WITHOUT materializing the field's dictionary keys. Where
    /// [`VixReader::field_value_counts`] walks every key and allocates one
    /// `Vec<u8>` per distinct value (1.9GB peak for a 16M-distinct field),
    /// this streams the field's contiguous `doc_count` ordinal range into a
    /// bounded heap and resolves ONLY the winners' keys (≤ `cap` block
    /// probes, batch-fetched).
    ///
    /// Eligibility and exactness are IDENTICAL to `field_value_counts`
    /// (same gates, same key-term reconciliation): `Ok(None)` means this
    /// file cannot prove exact per-value counts and the caller must fall
    /// back. `Some((counts, truncated))`: counts ascending by key,
    /// `truncated` when the field has more than `cap` distinct string
    /// values — counts then holds the top `cap` by (`ascend` ? smallest :
    /// largest) count, ties toward the smaller key, matching the collector's
    /// `truncate_top_k` order.
    pub fn field_value_top_k(
        &self,
        field: &str,
        cap: usize,
        ascend: bool,
    ) -> anyhow::Result<Option<(FieldValueCounts, bool)>> {
        Ok(self.field_value_top_k_inner(field, cap, ascend)?)
    }

    /// #29 companion for SimpleDistinct: the FIRST (or LAST) `limit` raw
    /// string values of `field` in ascending key order — the dictionary
    /// serves head/tail directly, so only the `limit` requested keys are
    /// ever materialized. Same eligibility + reconciliation contract as
    /// [`VixReader::field_value_top_k`] (`Ok(None)` = fall back).
    pub fn field_value_head(
        &self,
        field: &str,
        limit: usize,
        from_end: bool,
    ) -> anyhow::Result<Option<Vec<Vec<u8>>>> {
        Ok(self.field_value_head_inner(field, limit, from_end)?)
    }

    /// M13 dispatch probe: how many RAW STRING value terms `field` holds in
    /// this file's dictionary — the (at most two) contiguous field-major
    /// ordinal ranges' total length. `None` when the dictionary cannot
    /// serve the field's value counts anyway (no index, fts-marked,
    /// partial) or the field is absent from the field table; the caller
    /// then keeps the docs-column path.
    ///
    /// Cost: four resident-index probes plus at most a handful of dictionary
    /// block loads — cheap enough to gate the top-k/distinct dispatch per
    /// query. This is the DICTIONARY's distinct-value count (each stored
    /// raw string value once, numeric/bool sub-ranges excluded); the
    /// docs-column group-by's cost tracks `row_count`, so `distinct / rows`
    /// is the dispatch ratio (`field_value_top_k`'s own doc-count
    /// reconciliation still decides final eligibility — a probe here never
    /// commits correctness, only cost).
    pub fn field_distinct_string_terms(&self, field: &str) -> anyhow::Result<Option<u64>> {
        if !self.has_index() || self.partial_fields.contains(field) {
            return Ok(None);
        }
        if self
            .fields
            .iter()
            .any(|entry| entry.name == field && entry.has_type(FIELD_TYPE_FTS))
        {
            return Ok(None);
        }
        let Some(field_id) = self.field_id(field) else {
            return Ok(None);
        };
        let ranges = self.string_value_ordinal_ranges(field_id)?;
        Ok(Some(ranges.iter().map(|r| r.end - r.start).sum()))
    }

    fn field_value_head_inner(
        &self,
        field: &str,
        limit: usize,
        from_end: bool,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        check_read_cancelled()?;
        if limit > MAX_VALUE_KEY_BYTES / std::mem::size_of::<(Vec<u8>, u64)>() {
            return Ok(None);
        }
        if self.partial_fields.contains(field) {
            return Ok(None);
        }
        if self
            .fields
            .iter()
            .any(|entry| entry.name == field && entry.has_type(FIELD_TYPE_FTS))
        {
            return Ok(None);
        }
        let field_docs = match self.lookup_exact(&self.composite(field.as_bytes(), KEY_FIELD_ID))? {
            Some(ordinal) => self.read_doc_count(ordinal)?,
            None => 0,
        };
        let Some(field_id) = self.field_id(field) else {
            return Ok((field_docs == 0).then(Vec::new));
        };
        let ranges = self.string_value_ordinal_ranges(field_id)?;
        let total_strings: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        if total_strings == 0 {
            return Ok((field_docs == 0).then(Vec::new));
        }
        // exactness precondition, same as every value-count path: the
        // STRING value doc counts must sum to the key-term doc count
        if self.sum_string_value_doc_counts(&ranges)? != field_docs {
            return Ok(None);
        }
        // the first/last `limit` ordinals across the (ascending) ranges
        let take = (limit as u64).min(total_strings);
        let mut ordinals: Vec<u64> = Vec::with_capacity(take as usize);
        if from_end {
            let mut remaining = take;
            for range in ranges.iter().rev() {
                let len = range.end - range.start;
                let here = remaining.min(len);
                ordinals.extend(range.end - here..range.end);
                remaining -= here;
                if remaining == 0 {
                    break;
                }
            }
            ordinals.sort_unstable();
        } else {
            let mut remaining = take;
            for range in ranges.iter() {
                let len = range.end - range.start;
                let here = remaining.min(len);
                ordinals.extend(range.start..range.start + here);
                remaining -= here;
                if remaining == 0 {
                    break;
                }
            }
        }
        let Some(mut keys) =
            self.keys_for_ordinals(field_id, &ordinals, Some(MAX_VALUE_KEY_BYTES))?
        else {
            return Ok(None);
        };
        for key in &mut keys {
            if key.len() < 2 {
                return Err(VixError::Malformed(
                    "value term without a composite field id".to_string(),
                ));
            }
            key.drain(..2);
        }
        Ok(Some(keys))
    }

    /// Sum the `doc_count` column over the given ordinal ranges without
    /// touching keys or postings — the reconciliation half of the #29
    /// key-free paths.
    fn sum_string_value_doc_counts(&self, ranges: &[std::ops::Range<u64>]) -> Result<u64> {
        let mut sum = 0u64;
        for range in ranges.iter().filter(|r| r.end > r.start) {
            let mut seen = 0u64;
            self.scan_doc_count_batches(RowSelection::Range(range.clone()), &mut |batch| {
                check_read_cancelled()?;
                let doc_counts = column_u32(&batch, "doc_count")?;
                seen += doc_counts.len() as u64;
                sum += doc_counts.values().iter().map(|&v| v as u64).sum::<u64>();
                Ok(())
            })?;
            if seen != range.end - range.start {
                return Err(VixError::Malformed(format!(
                    "terms doc_count scan returned {seen} rows for ordinal range {range:?}",
                )));
            }
        }
        Ok(sum)
    }

    fn field_value_top_k_inner(
        &self,
        field: &str,
        cap: usize,
        ascend: bool,
    ) -> Result<Option<(FieldValueCounts, bool)>> {
        check_read_cancelled()?;
        if cap > MAX_VALUE_KEY_BYTES / std::mem::size_of::<(Vec<u8>, u64)>() {
            return Ok(None);
        }
        // identical eligibility gates to field_string_value_terms
        if self.partial_fields.contains(field) {
            return Ok(None);
        }
        if self
            .fields
            .iter()
            .any(|entry| entry.name == field && entry.has_type(FIELD_TYPE_FTS))
        {
            return Ok(None);
        }
        // Cold read plan, stage 1: the key-terms block, the value field's key
        // block run, the terms footer (unless resident) and — when it is —
        // both ordinal spans' doc_count leaves, in one batch.
        let key = self.composite(field.as_bytes(), KEY_FIELD_ID);
        let value_field = self.field_id(field);
        let mut prefetch = self.begin_prefetch();
        if let Some(prefetch) = prefetch.as_mut() {
            let mut targets: Vec<(u16, Vec<u8>)> = vec![(KEY_FIELD_ID, key.clone())];
            if let Some(field_id) = value_field {
                // The boundary keys `string_value_ordinal_ranges` probes on
                // this field's index (the upper fence names the next field
                // but resolves to this field's last block).
                let (lower, upper) = Self::v2_field_range(field_id);
                let (num_lower, num_upper) =
                    Self::v2_prefix_range(field_id, &[crate::numeric::NUMERIC_TERM_TAG]);
                targets.extend(
                    [lower.to_vec(), num_lower, num_upper, upper.to_vec()]
                        .into_iter()
                        .map(|key| (field_id, key)),
                );
            }
            let targets: Vec<(u16, &[u8])> = targets
                .iter()
                .map(|(field, key)| (*field, key.as_slice()))
                .collect();
            self.prefetch_field_bundle(prefetch, &targets, None)?;
        }
        let key_ordinal = self.lookup_exact(&key)?;
        // The oversize-skip allowance: skipped values have key terms but no
        // value term, so they legitimately account for a shortfall — the
        // served top-k then omits them (the 2026-08-12 trade).
        let skips = self.field_oversize_skips(field);
        let Some(field_id) = value_field else {
            let field_docs = match key_ordinal {
                Some(ordinal) => self.read_doc_count(ordinal)?,
                None => 0,
            };
            return Ok((field_docs == skips).then(|| (Vec::new(), false)));
        };
        let ranges = self.string_value_ordinal_ranges(field_id)?;
        // Stage 2: every doc_count leaf the counts below touch, in one batch
        // (a no-op when stage 1 already covered them).
        if let Some(prefetch) = prefetch.as_mut() {
            let mut spans: Vec<Range<u64>> = ranges.to_vec();
            if let Some(ordinal) = key_ordinal {
                spans.insert(0, ordinal..ordinal + 1);
            }
            self.prefetch_doc_count_leaves(prefetch, &spans)?;
        }
        let field_docs = match key_ordinal {
            Some(ordinal) => self.read_doc_count(ordinal)?,
            None => 0,
        };
        let total_strings: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        if total_strings == 0 {
            // no string value terms at all: exact iff every doc carrying
            // the field is accounted for by the skip allowance (mirrors the
            // walk's values.is_empty() arm)
            return Ok((field_docs == skips).then(|| (Vec::new(), false)));
        }

        // Bounded selection over (count, ordinal), weakest at the heap root.
        // Ordinals ascend in key order, so the "ties toward the smaller key"
        // contract maps exactly to "ties toward the smaller ordinal".
        use std::{cmp::Reverse, collections::BinaryHeap};
        let mut sum = 0u64;
        // pre-size the (single) heap actually used: it never grows past
        // min(cap, distinct values), so the scan loop is allocation-free
        let heap_capacity = usize::try_from(total_strings.min(cap as u64))
            .unwrap_or(cap)
            .saturating_add(1);
        let mut keep_desc: BinaryHeap<Reverse<(u64, Reverse<u64>)>> =
            BinaryHeap::with_capacity(if ascend { 0 } else { heap_capacity });
        let mut keep_asc: BinaryHeap<(u64, u64)> =
            BinaryHeap::with_capacity(if ascend { heap_capacity } else { 0 });
        for range in ranges.iter().filter(|r| r.end > r.start) {
            let mut next_ordinal = range.start;
            self.scan_doc_count_batches(RowSelection::Range(range.clone()), &mut |batch| {
                check_read_cancelled()?;
                // zero-copy u32 view: column_u64 would cast-copy every
                // batch twice, ~256MB of pure churn on a 16M-term field
                let doc_counts = column_u32(&batch, "doc_count")?;
                for &count in doc_counts.values().iter() {
                    let count = count as u64;
                    let ordinal = next_ordinal;
                    next_ordinal += 1;
                    sum += count;
                    if cap == 0 {
                        continue;
                    }
                    if ascend {
                        if keep_asc.len() < cap {
                            keep_asc.push((count, ordinal));
                        } else if let Some(&root) = keep_asc.peek()
                            && (count, ordinal) < root
                        {
                            keep_asc.pop();
                            keep_asc.push((count, ordinal));
                        }
                    } else if keep_desc.len() < cap {
                        keep_desc.push(Reverse((count, Reverse(ordinal))));
                    } else if let Some(&Reverse(root)) = keep_desc.peek()
                        && (count, Reverse(ordinal)) > root
                    {
                        keep_desc.pop();
                        keep_desc.push(Reverse((count, Reverse(ordinal))));
                    }
                }
                Ok(())
            })?;
            if next_ordinal != range.end {
                return Err(VixError::Malformed(format!(
                    "terms doc_count scan returned {} rows for ordinal range {range:?}",
                    next_ordinal - range.start,
                )));
            }
        }
        // same exactness precondition as the walk: every doc carries at most
        // one raw value, so exact STRING value counts plus the oversize-skip
        // allowance sum to the key-term doc count; any OTHER shortfall
        // (numeric-typed rows, pre-fix empty-string files, ...) refuses the
        // fast path
        if sum + skips != field_docs {
            return Ok(None);
        }
        let mut winners: Vec<(u64, u64)> = if ascend {
            keep_asc.into_iter().collect()
        } else {
            keep_desc
                .into_iter()
                .map(|Reverse((count, Reverse(ordinal)))| (count, ordinal))
                .collect()
        };
        // resolve winner keys in ascending ordinal (== key) order, stripped
        // to their token part like the walk — in place (the field-id is a
        // 2-byte prefix), so winners are allocated exactly once
        winners.sort_unstable_by_key(|&(_, ordinal)| ordinal);
        let ordinals: Vec<u64> = winners.iter().map(|&(_, ordinal)| ordinal).collect();
        let Some(mut keys) =
            self.keys_for_ordinals(field_id, &ordinals, Some(MAX_VALUE_KEY_BYTES))?
        else {
            return Ok(None);
        };
        for key in &mut keys {
            if key.len() < 2 {
                return Err(VixError::Malformed(
                    "value term without a composite field id".to_string(),
                ));
            }
            key.drain(..2);
        }
        let counts: FieldValueCounts = keys
            .into_iter()
            .zip(winners.into_iter().map(|(count, _)| count))
            .collect();
        Ok(Some((counts, total_strings > cap as u64)))
    }

    fn field_value_counts_inner(&self, field: &str) -> Result<Option<FieldValueCounts>> {
        let Some((values, ordinals, field_docs)) = self.field_string_value_terms(field, None)?
        else {
            return Ok(None);
        };
        let skips = self.field_oversize_skips(field);
        if values.is_empty() {
            // no value terms at all: exact iff every doc carrying the field
            // is accounted for by the oversize-skip allowance (e.g. the
            // field is stored under a non-string type here)
            return Ok((field_docs == skips).then(Vec::new));
        }
        let counts = self.read_doc_counts(&ordinals)?;
        // each doc has at most one raw value per field, so exact counts plus
        // the oversize-skip allowance sum to the key-term doc count — the
        // served counts then OMIT the skipped values (2026-08-12 trade). Any
        // OTHER shortfall means values the dictionary lacks (values of
        // another stored type, empty strings in pre-fix files, ...) —
        // empty-string terms written by current writers are ordinary
        // dictionary entries and reconcile like any other value
        if counts.iter().sum::<u64>() + skips != field_docs {
            return Ok(None);
        }
        Ok(Some(values.into_iter().zip(counts).collect()))
    }

    fn field_value_counts_filtered_inner(
        &self,
        field: &str,
        filter: &BooleanBuffer,
        cap: usize,
    ) -> Result<Option<FieldValueCounts>> {
        if filter.len() as u64 != self.row_count {
            return Err(VixError::Malformed(format!(
                "filter bitmap length {} != row_count {}",
                filter.len(),
                self.row_count
            )));
        }
        let Some((values, ordinals, field_docs)) =
            self.field_string_value_terms(field, Some(cap))?
        else {
            return Ok(None);
        };
        let skips = self.field_oversize_skips(field);
        if values.is_empty() {
            return Ok((field_docs == skips).then(Vec::new));
        }
        if let Some(v2) = &self.vxi_v2 {
            let (unfiltered_sum, filtered) = v2.count_ordinals_filtered(&ordinals, filter)?;
            if unfiltered_sum + skips != field_docs {
                return Ok(None);
            }
            return Ok(Some(values.into_iter().zip(filtered).collect()));
        }
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        let batches = scan_blob(
            terms_blob,
            Some(&["doc_count", "postings"]),
            RowSelection::Indices(ordinals),
        )?;
        let mut unfiltered_sum = 0u64;
        // pass 1: validate every cell, accumulate the reconciliation sum,
        // and collect the out-of-row pointer windows for ONE batched round
        // trip (#27) instead of a point fetch per value term
        let mut pointer_windows: Vec<(u64, u64)> = Vec::new();
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                if doc_count > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    )));
                }
                unfiltered_sum += doc_count;
                let blob = postings.value(row);
                if blob.is_empty() && doc_count > 0 && doc_count != self.row_count {
                    return Err(VixError::Malformed(format!(
                        "empty postings blob for a term with doc_count {doc_count} != \
                         row_count {} (not dense-elided, so corrupt)",
                        self.row_count
                    )));
                }
                if self.plist_pointer_cell(doc_count, blob) {
                    pointer_windows.push(self.plist_pointer_window(blob)?);
                }
            }
        }
        let records = self.plist_records_batch(&pointer_windows)?;
        let mut records = records.iter();
        // pass 2: count each value's postings inside the filter, decoding
        // inline cells and the pre-fetched records in pass-1 order
        let mut filtered: Vec<u64> = Vec::with_capacity(values.len());
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                let cell = postings.value(row);
                if cell.is_empty() && doc_count == self.row_count && doc_count > 0 {
                    // dense elision: the term is in every doc
                    filtered.push(filter.count_set_bits() as u64);
                    continue;
                }
                let blob = if self.plist_pointer_cell(doc_count, cell) {
                    postings::record_blob(
                        records.next().expect("windows collected in pass 1 order"),
                    )?
                } else {
                    cell
                };
                let mut hits = 0u64;
                let mut decoded = 0usize;
                postings::decode_each(blob, doc_count as usize, |doc| {
                    if decoded % 4096 == 0 {
                        check_read_cancelled()?;
                    }
                    decoded += 1;
                    if u64::from(doc) >= self.row_count {
                        return Err(VixError::Malformed(format!(
                            "postings doc id {doc} out of range (row_count {})",
                            self.row_count
                        )));
                    }
                    if filter.value(doc as usize) {
                        hits += 1;
                    }
                    Ok(())
                })?;
                filtered.push(hits);
            }
        }
        if filtered.len() != values.len() {
            return Err(VixError::Malformed(format!(
                "terms scan returned {} rows for {} requested ordinals",
                filtered.len(),
                values.len()
            )));
        }
        // the exactness precondition reconciles on UNFILTERED counts (the
        // filtered sum legitimately falls short of field_docs) — plus the
        // oversize-skip allowance, whose docs simply never surface in any
        // served group (2026-08-12 trade)
        if unfiltered_sum + skips != field_docs {
            return Ok(None);
        }
        Ok(Some(values.into_iter().zip(filtered).collect()))
    }

    /// Shared front half of the value-count paths: eligibility pre-checks +
    /// the field's raw STRING value terms `(values, ordinals, field_docs)`,
    /// both vecs ascending and parallel. `Ok(None)` when the dictionary
    /// cannot enumerate the field's values exactly (partial / fts-marked),
    /// or when the field has more than `cap` distinct string values (#29
    /// lever 2: the enumeration stops right there instead of materializing
    /// millions of keys, and the caller falls back to the scan paths).
    #[allow(clippy::type_complexity)]
    fn field_string_value_terms(
        &self,
        field: &str,
        cap: Option<usize>,
    ) -> Result<Option<(Vec<Vec<u8>>, Vec<u64>, u64)>> {
        // skipped values at build time: the dictionary misses documents
        if self.partial_fields.contains(field) {
            return Ok(None);
        }
        // tokens share the field-id space with raw values: an fts-marked
        // field's dictionary counts token incidences, not whole values
        if self
            .fields
            .iter()
            .any(|entry| entry.name == field && entry.has_type(FIELD_TYPE_FTS))
        {
            return Ok(None);
        }
        // documents carrying a (non-null) value at the field, per key term
        let field_docs = match self.lookup_exact(&self.composite(field.as_bytes(), KEY_FIELD_ID))? {
            Some(ordinal) => self.read_doc_count(ordinal)?,
            None => 0,
        };
        let Some(field_id) = self.field_id(field) else {
            return Ok(Some((Vec::new(), Vec::new(), field_docs)));
        };

        // walk the field's contiguous dictionary range, keeping raw string
        // value terms; blocks stream ascending, so values and ordinals come
        // out sorted (and unique — one term per distinct value). TAGGED
        // numeric/bool value terms are not string values: they are excluded
        // here, and their doc counts then surface as a reconciliation
        // shortfall in the callers — a field with number-stored rows
        // correctly refuses the exact-counts fast path (mixed-type grouping
        // must go through the scan's typed projection).
        let mut values: Vec<Vec<u8>> = Vec::new();
        let mut ordinals: Vec<u64> = Vec::new();
        let mut over_cap = false;
        let mut key_bytes = 0usize;
        // field-major: the field's values are one contiguous range
        let (lower, upper) = Self::v2_field_range(field_id);
        self.scan_key_range(&lower, Some((&upper, false)), |key, ordinal| {
            if let Some((token, _)) = split_key(key)
                && !is_numeric_value_token(token)
            {
                let added = token.len() + 2 * std::mem::size_of::<(Vec<u8>, u64)>();
                if cap.is_some_and(|cap| {
                    values.len() >= cap || added > MAX_VALUE_KEY_BYTES.saturating_sub(key_bytes)
                }) {
                    over_cap = true;
                    return false;
                }
                key_bytes += added;
                values.push(token.to_vec());
                ordinals.push(ordinal);
            }
            true
        })?;
        if over_cap {
            return Ok(None);
        }
        Ok(Some((values, ordinals, field_docs)))
    }

    fn read_source_inner(&self, rows: &[u64]) -> Result<StringArray> {
        let column = self.read_docs_column_rows_inner(SOURCE_COL_NAME, rows)?;
        let column = cast(&column, &DataType::Utf8)
            .map_err(|e| VixError::Malformed(format!("_source is not a string column: {e}")))?;
        let strings = column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| VixError::Malformed("_source is not a string column".to_string()))?;
        if strings.null_count() > 0 {
            return Err(VixError::Malformed(
                "_source unexpectedly contains nulls".to_string(),
            ));
        }
        Ok(strings.clone())
    }

    fn key_exists_inner(&self, path: &str) -> Result<BooleanBuffer> {
        match self.lookup_exact(&self.composite(path.as_bytes(), KEY_FIELD_ID))? {
            None => Ok(BooleanBuffer::new_unset(self.row_count as usize)),
            Some(ordinal) => self.postings_union(vec![ordinal]),
        }
    }

    fn keys_with_prefix_inner(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let prefix = prefix.as_bytes();
        let mut paths: Vec<String> = Vec::new();
        let mut ordinals: Vec<u64> = Vec::new();
        // field-major: key terms cluster at the 0xFFFF prefix; scan
        // [FFFF ++ prefix, FFFF ++ successor) — or to the end of the
        // keyspace for an empty/all-0xFF prefix (0xFFFF is the LAST fid,
        // so upper = None is exactly "to the end")
        let mut lower = vec![0xFF, 0xFF];
        lower.extend_from_slice(prefix);
        let upper = prefix_successor(prefix).map(|succ| {
            let mut bound = vec![0xFF, 0xFF];
            bound.extend_from_slice(&succ);
            bound
        });
        self.scan_key_range(
            &lower,
            upper.as_deref().map(|bound| (bound, false)),
            |key, ordinal| {
                if let Some((token, _)) = split_key(key)
                    && token.starts_with(prefix)
                {
                    paths.push(String::from_utf8_lossy(token).into_owned());
                    ordinals.push(ordinal);
                }
                true
            },
        )?;
        if ordinals.is_empty() {
            return Ok(Vec::new());
        }
        // FST scan order is ascending and key terms are unique, so the
        // ordinals are already sorted and deduped — the point-read results
        // zip back positionally.
        let counts = self.read_doc_counts(&ordinals)?;
        Ok(paths.into_iter().zip(counts).collect())
    }

    /// The `docs` schema field of `name`.
    fn docs_field(&self, name: &str) -> Result<Field> {
        self.docs_schema_inner()?
            .field_with_name(name)
            .cloned()
            .map_err(|_| VixError::ColumnNotFound(name.to_string()))
    }

    fn read_docs_column_inner(&self, name: &str) -> Result<ArrowArrayRef> {
        let field = self.docs_field(name)?;
        if self.row_count == 0 {
            return Ok(new_empty_array(field.data_type()));
        }
        if let Some(v4) = self.v4_docs()? {
            return v4.read_column_all(name);
        }
        self.scan_column_all(&self.docs_blob, name)
    }

    fn read_docs_column_dict_inner(&self, name: &str) -> Result<Vec<DocsDictChunk>> {
        // existence check, with the usual ColumnNotFound error
        let _ = self.docs_field(name)?;
        if self.row_count == 0 {
            return Ok(Vec::new());
        }
        if let Some(v4) = self.v4_docs()? {
            let chunks = v4
                .read_column_dict_chunks(name)?
                .into_iter()
                .map(|(codes_u32, values)| {
                    let codes = arrow::array::UInt64Array::from_iter(
                        codes_u32.iter().map(|opt| opt.map(u64::from)),
                    );
                    DocsDictChunk { codes, values }
                })
                .collect::<Vec<_>>();
            return Ok(chunks);
        }
        let _scope = self.memory.enter();
        let chunks = scan_blob_dict_column(&self.docs_blob, name)?
            .into_iter()
            .map(|chunk| DocsDictChunk {
                codes: chunk.codes,
                values: chunk.values,
            })
            .collect::<Vec<_>>();
        let total: u64 = chunks.iter().map(|c| c.codes.len() as u64).sum();
        if total != self.row_count {
            return Err(VixError::Malformed(format!(
                "column {name:?} dictionary read returned {total} rows, expected {}",
                self.row_count
            )));
        }
        Ok(chunks)
    }

    /// Reuse already-read docs ranges only during this synchronous evaluation.
    /// Optional refusal disables retention; cancellation and admission errors
    /// propagate. The 8 MiB bound includes payloads, owners and the range vector.
    pub fn with_docs_read_memo<T>(
        &self,
        enabled: bool,
        work: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let _scope = if enabled {
            match &self.docs_blob {
                BlobHandle::Ranged(blob) => crate::source::PrefetchedWindows::bounded_recording(
                    Arc::clone(&self.memory),
                    8 * 1024 * 1024,
                    256,
                )?
                .map(|windows| blob.prefetch_scope(windows)),
                BlobHandle::Mem(_) => None,
            }
        } else {
            None
        };
        work()
    }

    /// Stream aligned dictionary codes and optional timestamps over exactly
    /// `range`. Callback errors abort immediately and retain their type.
    pub fn visit_docs_dict_chunks(
        &self,
        name: &str,
        range: Range<u64>,
        include_timestamps: bool,
        visitor: &mut dyn FnMut(DocsDictBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        check_read_cancelled()?;
        if range.start > range.end || range.end > self.row_count {
            return Err(VixError::Malformed(format!(
                "docs dictionary range {range:?} out of bounds for {} rows",
                self.row_count
            ))
            .into());
        }
        let _ = self.docs_field(name)?;
        if let Some(v4) = self.v4_docs()? {
            if range.start == range.end {
                return Ok(());
            }
            let v4_res = v4.visit_dict_chunks_in_range(name, range, include_timestamps, visitor);
            check_read_cancelled()?;
            match v4_res {
                Err(VixError::Callback(e)) => return Err(e),
                Err(e) => return Err(e.into()),
                Ok(()) => return Ok(()),
            }
        }
        let mut next = range.start;
        let _scope = self.memory.enter();
        let result = visit_blob_dict_chunks(
            &self.docs_blob,
            name,
            range.clone(),
            include_timestamps,
            &mut |batch| {
                check_read_cancelled()?;
                let count = batch.codes.len() as u64;
                let end = next.checked_add(count).ok_or_else(|| {
                    VixError::Malformed("docs dictionary row count overflow".into())
                })?;
                if batch.row_offset != next
                    || end > range.end
                    || (include_timestamps != batch.timestamps.is_some())
                    || batch
                        .timestamps
                        .as_ref()
                        .is_some_and(|ts| ts.len() != batch.codes.len())
                {
                    return Err(VixError::Malformed(
                        "docs dictionary batch offset/length mismatch".into(),
                    )
                    .into());
                }
                visitor(DocsDictBatch {
                    row_offset: batch.row_offset,
                    timestamps: batch.timestamps,
                    codes: batch.codes,
                    values: batch.values,
                })?;
                next = end;
                check_read_cancelled()?;
                Ok(())
            },
        );
        // Vortex IO may wrap cancellation; recover the scope's typed error
        // before interpreting any engine failure as a fallback candidate.
        check_read_cancelled()?;
        match result {
            Err(VixError::Callback(error)) => return Err(error),
            Err(error) => return Err(error.into()),
            Ok(()) => {}
        }
        if next != range.end {
            return Err(VixError::Malformed(format!(
                "docs dictionary read ended at {next}, expected {}",
                range.end
            ))
            .into());
        }
        Ok(())
    }

    fn read_docs_column_rows_inner(&self, name: &str, rows: &[u64]) -> Result<ArrowArrayRef> {
        let field = self.docs_field(name)?;
        if rows.is_empty() {
            return Ok(new_empty_array(field.data_type()));
        }
        self.check_row_bounds(rows)?;
        if let Some(v4) = self.v4_docs()? {
            let mut unique = rows.to_vec();
            unique.sort_unstable();
            unique.dedup();
            return v4.read_column_rows(name, &unique);
        }
        self.scan_column_rows(&self.docs_blob, name, rows)
    }

    fn read_column_inner(&self, name: &str) -> Result<ArrowArrayRef> {
        if !self.has_column_store_field(name) {
            return Err(VixError::ColumnNotFound(name.to_string()));
        }
        self.read_docs_column_inner(name)
    }

    fn read_column_rows_inner(&self, name: &str, rows: &[u64]) -> Result<ArrowArrayRef> {
        if !self.has_column_store_field(name) {
            return Err(VixError::ColumnNotFound(name.to_string()));
        }
        self.read_docs_column_rows_inner(name, rows)
    }

    fn check_row_bounds(&self, rows: &[u64]) -> Result<()> {
        if let Some(&max) = rows.iter().max()
            && max >= self.row_count
        {
            return Err(VixError::Malformed(format!(
                "row index {max} out of range (row_count {})",
                self.row_count
            )));
        }
        Ok(())
    }

    /// Scan one column of a stored blob across all rows and concatenate.
    fn scan_column_all(&self, blob: &BlobHandle, name: &str) -> Result<ArrowArrayRef> {
        let _scope = self.memory.enter();
        let batches = scan_blob(blob, Some(&[name]), RowSelection::All)?;
        let column = concat_single_column(&batches, name)?;
        if column.len() as u64 != self.row_count {
            return Err(VixError::Malformed(format!(
                "column {name:?} has {} rows, expected {}",
                column.len(),
                self.row_count
            )));
        }
        Ok(column)
    }

    /// Point-read one column of a stored blob at the given rows (sorted and
    /// deduped here; the result is in ascending row order).
    fn scan_column_rows(
        &self,
        blob: &BlobHandle,
        name: &str,
        rows: &[u64],
    ) -> Result<ArrowArrayRef> {
        let mut unique = rows.to_vec();
        unique.sort_unstable();
        unique.dedup();
        let expected = unique.len();
        let _scope = self.memory.enter();
        let batches = scan_blob(blob, Some(&[name]), RowSelection::Indices(unique))?;
        let column = concat_single_column(&batches, name)?;
        if column.len() != expected {
            return Err(VixError::Malformed(format!(
                "column {name:?} point read returned {} rows, expected {expected}",
                column.len()
            )));
        }
        Ok(column)
    }

    fn query_vec<T>(&self, capacity: usize) -> Result<Admitted<Vec<T>>> {
        let pending = self.memory.reserve(
            capacity
                .checked_mul(std::mem::size_of::<T>())
                .ok_or_else(|| VixError::Malformed("query allocation overflow".into()))?,
        )?;
        Ok(Admitted {
            value: Vec::with_capacity(capacity),
            _pending: pending,
        })
    }

    fn fulltext_scope(&self, names: &[String]) -> Result<Admitted<Vec<u16>>> {
        let mut selected = self.query_vec(names.len())?;
        for name in names {
            check_read_cancelled()?;
            if !self.fts_fields.contains(name) {
                return Err(VixError::FieldNotIndexed(name.clone()));
            }
            selected.value.push(name.as_str());
        }
        selected.value.sort_unstable();
        selected.value.dedup();
        let mut fields = self.query_vec(selected.value.len())?;
        if selected.value.is_empty() {
            return Ok(fields);
        }
        for (fid, entry) in self.fields.iter().enumerate() {
            check_read_cancelled()?;
            if entry.has_type(FIELD_TYPE_FTS) && selected.value.binary_search(&entry.name).is_ok() {
                fields.push(
                    u16::try_from(fid)
                        .map_err(|_| VixError::Malformed("FTS field id overflow".into()))?,
                )?;
            }
        }
        check_read_cancelled()?;
        Ok(fields)
    }

    fn cursor_ordinals(
        &self,
        query: &VixQuery,
        scope: Option<&[u16]>,
    ) -> Result<Option<Admitted<Vec<u64>>>> {
        check_read_cancelled()?;
        match query {
            VixQuery::FullText { fields, query } => {
                let fields = self.fulltext_scope(fields)?;
                self.cursor_ordinals(query, Some(&fields.value))
            }
            VixQuery::All
            | VixQuery::Nothing
            | VixQuery::And(_)
            | VixQuery::Or(_)
            | VixQuery::Not(_) => Ok(None),
            leaf => Ok(Some(self.collect_ordinals(leaf, scope)?)),
        }
    }

    /// A stage consists only of adjacent compatible point leaves (the OR and
    /// count paths; AND plans every leaf class in one wave instead).
    fn point_run_end(subs: &[VixQuery], start: usize, named: bool) -> Result<usize> {
        let mut end = start;
        while end < subs.len() {
            check_read_cancelled()?;
            let compatible = match (&subs[start], &subs[end]) {
                (VixQuery::TokenAnyField { .. }, VixQuery::TokenAnyField { .. }) => true,
                (VixQuery::Exact { field, .. }, VixQuery::Exact { field: other, .. }) => {
                    named && field == other
                }
                _ => false,
            };
            if !compatible {
                break;
            }
            end += 1;
        }
        Ok(end)
    }

    fn resolve_point_run(
        &self,
        subs: &[VixQuery],
        scope: Option<&[u16]>,
    ) -> Result<Admitted<Vec<Admitted<Vec<u64>>>>> {
        let mut tokens = self.query_vec(subs.len())?;
        for sub in subs {
            check_read_cancelled()?;
            match sub {
                VixQuery::TokenAnyField { token } | VixQuery::Exact { token, .. } => {
                    tokens.value.push(token.as_slice())
                }
                _ => return Err(VixError::InvalidQuery("non-point in point stage".into())),
            }
        }
        match &subs[0] {
            VixQuery::Exact { field, .. } => {
                self.resolve_points(&tokens.value, &[self.require_field_id(field)?], false)
            }
            _ => self.resolve_points(
                &tokens.value,
                scope.unwrap_or(&self.indexed_field_ids),
                scope.is_none(),
            ),
        }
    }

    /// Resolve borrowed tokens for an active stage, emitting ordinals only.
    /// Field-major enumeration of sorted tokens gives physical-block order
    /// even when different field pages use different local block numbers.
    /// Plans stop at block boundaries after 4096 targets or 8 MiB of payload.
    /// An indivisible larger block/target group is separately admitted, so
    /// limits cannot prevent forward progress.
    fn resolve_points(
        &self,
        tokens: &[&[u8]],
        fields: &[u16],
        broad: bool,
    ) -> Result<Admitted<Vec<Admitted<Vec<u64>>>>> {
        self.resolve_points_in(tokens, fields, broad, |_, _| true)
    }

    /// [`Self::resolve_points`] where `admit(leaf, field)` selects which of
    /// `fields` each token leaf is looked up in — one dictionary wave for
    /// leaves of different scopes (named `field = v` points, token leaves
    /// under several `FullText` scopes).
    fn resolve_points_in(
        &self,
        tokens: &[&[u8]],
        fields: &[u16],
        broad: bool,
        admit: impl Fn(usize, u16) -> bool,
    ) -> Result<Admitted<Vec<Admitted<Vec<u64>>>>> {
        if let Some(v2) = &self.vxi_v2 {
            let mut out = self.query_vec(tokens.len())?;
            for _ in tokens {
                check_read_cancelled()?;
                out.value.push(self.query_vec::<u64>(0)?);
            }
            if self.term_count == 0 || fields.is_empty() || tokens.is_empty() {
                return Ok(out);
            }
            let mut queries: Vec<(usize, Vec<u8>)> = Vec::new();
            for &fid in fields {
                for (leaf, token) in tokens.iter().enumerate() {
                    if !admit(leaf, fid) {
                        continue;
                    }
                    let mut key = Vec::with_capacity(2 + token.len());
                    write_composite(&mut key, token, fid);
                    queries.push((leaf, key));
                }
            }
            let resolved = v2.resolve_composite_keys_batch(&queries, tokens.len())?;
            for (leaf, mut ords) in resolved.into_iter().enumerate() {
                ords.sort_unstable();
                ords.dedup();
                for ord in ords {
                    out.value[leaf].push(ord)?;
                }
            }
            return Ok(out);
        }
        const BATCH_BYTES: u64 = 8 * 1024 * 1024;
        const BATCH_TARGETS: usize = 4096;
        let mut out = self.query_vec(tokens.len())?;
        for _ in tokens {
            check_read_cancelled()?;
            out.value.push(self.query_vec::<u64>(0)?);
        }
        let mut targets = self.query_vec::<PointTarget>(
            fields.len().saturating_mul(tokens.len()).min(BATCH_TARGETS),
        )?;
        let mut batch_bytes = 0u64;
        self.walk_point_targets(tokens, fields, broad, &admit, |target, length| {
            let new_block = targets
                .value
                .last()
                .is_none_or(|last| last.offset != target.offset);
            if new_block
                && !targets.value.is_empty()
                && (batch_bytes.saturating_add(length) > BATCH_BYTES
                    || targets.value.len() >= BATCH_TARGETS)
            {
                self.resolve_point_batch(&targets.value, tokens, &mut out.value)?;
                targets.value.clear();
                batch_bytes = 0;
            }
            if new_block {
                batch_bytes = batch_bytes.saturating_add(length);
            }
            targets.push(target)?;
            Ok(true)
        })?;
        if !targets.value.is_empty() {
            self.resolve_point_batch(&targets.value, tokens, &mut out.value)?;
        }
        check_read_cancelled()?;
        Ok(out)
    }

    /// Bytes of distinct dictionary blocks the point wave over `tokens` ×
    /// `fields` would fetch — the plan [`Self::resolve_points_in`]
    /// executes, sized without IO (the directory is tail-resident). Stops
    /// counting once past `cap`, so a wide-schema broad plan costs a few
    /// directory probes, not a full walk.
    fn planned_point_bytes(
        &self,
        tokens: &[&[u8]],
        fields: &[u16],
        broad: bool,
        admit: &impl Fn(usize, u16) -> bool,
        cap: u64,
    ) -> Result<u64> {
        if let Some(v2) = &self.vxi_v2 {
            let mut keys = Vec::new();
            for &fid in fields {
                for (leaf, token) in tokens.iter().enumerate() {
                    if admit(leaf, fid) {
                        let mut key = Vec::with_capacity(2 + token.len());
                        write_composite(&mut key, token, fid);
                        keys.push(key);
                    }
                }
            }
            return v2.planned_point_bytes_for_keys(&keys, cap);
        }
        let mut bytes = 0u64;
        let mut last_offset = None;
        self.walk_point_targets(tokens, fields, broad, admit, |target, length| {
            if last_offset != Some(target.offset) {
                bytes = bytes.saturating_add(length);
                last_offset = Some(target.offset);
            }
            Ok(bytes <= cap)
        })?;
        Ok(bytes)
    }

    /// Walk the dictionary directory for every admitted `(token, field)`
    /// pair and hand each planned block target, with its block length, to
    /// `visit` in non-decreasing block order (field-major enumeration of
    /// sorted tokens gives physical-block order even when different field
    /// pages use different local block numbers). `visit` returns `false`
    /// to stop the walk. No IO: the directory is the tail-resident `dict`.
    fn walk_point_targets(
        &self,
        tokens: &[&[u8]],
        fields: &[u16],
        broad: bool,
        admit: &impl Fn(usize, u16) -> bool,
        mut visit: impl FnMut(PointTarget, u64) -> Result<bool>,
    ) -> Result<()> {
        if self.term_count == 0 || fields.is_empty() || tokens.is_empty() {
            return Ok(());
        }
        let mut order = self.query_vec(tokens.len())?;
        let mut key_capacity = 2usize;
        for (leaf, token) in tokens.iter().enumerate() {
            check_read_cancelled()?;
            order.value.push(leaf);
            key_capacity = key_capacity.max(
                token
                    .len()
                    .checked_add(2)
                    .ok_or_else(|| VixError::Malformed("point key size overflow".into()))?,
            );
        }
        order
            .value
            .sort_unstable_by(|&a, &b| tokens[a].cmp(tokens[b]));
        check_read_cancelled()?;
        let mut key = self.query_vec(key_capacity)?;
        // Broad queries use one global directory, rather than loading every
        // overlapping field page. Explicit scopes retain field-page isolation.
        let global = if broad {
            Some(self.dict_index()?)
        } else {
            None
        };
        let blob_len = self.dict_blocks_len()?;
        let mut last: Option<PointTarget> = None;
        for &fid in fields {
            check_read_cancelled()?;
            let field_index;
            let index: &crate::dict_blocks::DictIndex = match global {
                Some(index) => index,
                None => {
                    field_index = self.field_index(fid)?;
                    &field_index
                }
            };
            for &leaf in &order.value {
                check_read_cancelled()?;
                if !admit(leaf, fid) {
                    continue;
                }
                write_composite(&mut key.value, tokens[leaf], fid);
                let Some(block) = index.predecessor_block(&key.value)? else {
                    continue;
                };
                if !index.field_blocks().contains(&block) {
                    continue;
                }
                let range = index.block_range(block, blob_len);
                let length = range
                    .end
                    .checked_sub(range.start)
                    .filter(|_| range.end <= blob_len)
                    .ok_or_else(|| VixError::Malformed("invalid point block range".into()))?;
                let target = PointTarget {
                    offset: range.start,
                    end: range.end,
                    first_ordinal: index.meta(block).1,
                    field_id: fid,
                    leaf,
                };
                if let Some(last) = last
                    && (last.offset > target.offset
                        || (last.offset == target.offset
                            && (last.end != target.end
                                || last.first_ordinal != target.first_ordinal)))
                {
                    return Err(VixError::Malformed(
                        "inconsistent point block directory".into(),
                    ));
                }
                last = Some(target);
                if !visit(target, length)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    fn resolve_point_batch(
        &self,
        targets: &[PointTarget],
        tokens: &[&[u8]],
        out: &mut [Admitted<Vec<u64>>],
    ) -> Result<()> {
        struct Block {
            start: usize,
            end: usize,
            bytes: Option<Bytes>,
        }
        check_read_cancelled()?;
        let mut block_count = 0usize;
        let mut payload = 0usize;
        let mut previous = None;
        for target in targets {
            check_read_cancelled()?;
            if previous != Some(target.offset) {
                block_count += 1;
                payload = payload
                    .checked_add(
                        usize::try_from(target.end - target.offset)
                            .map_err(|_| VixError::Malformed("point batch size overflow".into()))?,
                    )
                    .ok_or_else(|| VixError::Malformed("point batch size overflow".into()))?;
                previous = Some(target.offset);
            }
        }
        // Returned windows, detachment copies, and block_scan's single
        // reconstructed key (capacity at most twice the encoded block).
        // This also covers cached clones if another operation evicts them.
        let _payload_pending = self.memory.reserve(
            payload
                .saturating_mul(4)
                .saturating_add(block_count.saturating_mul(256)),
        )?;
        let mut blocks = self.query_vec::<Block>(block_count)?;
        let mut runs = self.query_vec::<std::ops::Range<u64>>(block_count)?;
        let mut next = 0;
        while next < targets.len() {
            check_read_cancelled()?;
            let start = next;
            let target = &targets[start];
            while next < targets.len() && targets[next].offset == target.offset {
                check_read_cancelled()?;
                next += 1;
            }
            let bytes = match self.dict_blocks_blob.as_ref() {
                Some(BlobHandle::Mem(bytes)) => {
                    Some(bytes.slice(target.offset as usize..target.end as usize))
                }
                Some(BlobHandle::Ranged(_)) => self
                    .block_cache
                    .lock()
                    .0
                    .get(&(target.offset as usize))
                    .cloned(),
                None => return Err(VixError::Malformed("missing dict_blocks blob".into())),
            };
            if bytes.is_none() {
                if let Some(run) = runs.value.last_mut()
                    && run.end == target.offset
                {
                    run.end = target.end;
                } else {
                    runs.value.push(target.offset..target.end);
                }
            }
            blocks.value.push(Block {
                start,
                end: next,
                bytes,
            });
        }
        let fetched = match self.dict_blocks_blob.as_ref() {
            Some(BlobHandle::Ranged(blob)) if !runs.value.is_empty() => {
                // Scalar-dispatched contiguous runs: no backend coalescer can
                // turn gaps between selected blocks into an unbounded fetch.
                let ranges = runs
                    .value
                    .iter()
                    .map(|range| blob.range.start + range.start..blob.range.start + range.end)
                    .collect();
                crate::source::block_fetch_separate(blob.source.as_ref(), ranges)?
                    .into_iter()
                    .map(compact_bytes)
                    .collect::<Vec<_>>()
            }
            _ => Vec::new(),
        };
        let mut run = 0;
        for block in blocks.value {
            check_read_cancelled()?;
            let first = &targets[block.start];
            let missing = block.bytes.is_none();
            let bytes = match block.bytes {
                Some(bytes) => bytes,
                None => {
                    while runs.value[run].end <= first.offset {
                        check_read_cancelled()?;
                        run += 1;
                    }
                    let base = runs.value[run].start;
                    fetched[run].slice((first.offset - base) as usize..(first.end - base) as usize)
                }
            };
            let mut wanted = block.start;
            let mut failure = None;
            crate::dict_blocks::block_scan(&bytes, |pos, key| {
                if let Err(error) = check_read_cancelled() {
                    failure = Some(error);
                    return false;
                }
                let Some((token, fid)) = split_key(key) else {
                    failure = Some(VixError::Malformed("invalid dictionary point key".into()));
                    return false;
                };
                while wanted < block.end {
                    let target = &targets[wanted];
                    let ordering = (target.field_id, tokens[target.leaf]).cmp(&(fid, token));
                    if ordering.is_gt() {
                        break;
                    }
                    if let Err(error) = check_read_cancelled() {
                        failure = Some(error);
                        return false;
                    }
                    if ordering.is_eq() {
                        let Some(ordinal) = first
                            .first_ordinal
                            .checked_add(pos as u64)
                            .filter(|&ordinal| ordinal < self.term_count)
                        else {
                            failure =
                                Some(VixError::Malformed("point ordinal out of range".into()));
                            return false;
                        };
                        if let Err(error) = out[target.leaf].push(ordinal) {
                            failure = Some(error);
                            return false;
                        }
                    }
                    wanted += 1;
                }
                wanted < block.end
            })?;
            if let Some(error) = failure {
                return Err(error);
            }
            if missing {
                let result = self.cache_dict_block(
                    &mut self.block_cache.lock(),
                    first.offset as usize,
                    bytes,
                );
                self.memory.notify();
                result?;
            }
        }
        check_read_cancelled()?;
        Ok(())
    }

    /// Adjacent positive, case-sensitive Contains leaves on one named field.
    /// Keep boolean boundaries and evaluation order intact.
    fn contains_run_end(subs: &[VixQuery], start: usize) -> Result<usize> {
        let VixQuery::Contains {
            field: Some(field),
            case_insensitive: false,
            ..
        } = &subs[start]
        else {
            return Ok(start);
        };
        let mut end = start;
        while end < subs.len() {
            check_read_cancelled()?;
            if !matches!(&subs[end], VixQuery::Contains {
                field: Some(other), case_insensitive: false, ..
            } if other == field)
            {
                break;
            }
            end += 1;
        }
        Ok(end)
    }

    /// One ContainsAny stage: borrow bounded SIMD finders, walk the dictionary
    /// once, and retain each matching ordinal once. Unsupported groups keep
    /// their original per-leaf evaluation, including legacy FTS and partials.
    fn collect_contains_any(&self, subs: &[VixQuery]) -> Result<Option<Admitted<Vec<u64>>>> {
        const MAX_PATTERNS: usize = 16;
        const MAX_PATTERN_BYTES: usize = 4096;
        if !(2..=MAX_PATTERNS).contains(&subs.len()) {
            return Ok(None);
        }
        let VixQuery::Contains {
            field: Some(field), ..
        } = &subs[0]
        else {
            return Ok(None);
        };
        let Some(fid) = self.field_id(field) else {
            return Ok(None);
        };
        if self.fts_fields.contains(field) || self.partial_fields.contains(field) {
            return Ok(None);
        }
        let mut bytes = 0usize;
        for sub in subs {
            check_read_cancelled()?;
            let VixQuery::Contains {
                field: Some(other),
                needle,
                case_insensitive: false,
            } = sub
            else {
                return Ok(None);
            };
            bytes = bytes.saturating_add(needle.len());
            if other != field || bytes > MAX_PATTERN_BYTES {
                return Ok(None);
            }
        }
        // Finder::new borrows its needle and has no heap allocation. Admit
        // the finder array before construction; scan_all_tokens admits ordinals.
        let mut finders = self.query_vec(subs.len())?;
        for sub in subs {
            check_read_cancelled()?;
            let VixQuery::Contains { needle, .. } = sub else {
                unreachable!("validated Contains run");
            };
            finders.value.push(memchr::memmem::Finder::new(needle));
        }
        self.scan_all_tokens(Some(fid), None, |token| {
            finders
                .value
                .iter()
                .any(|finder| finder.find(token).is_some())
        })
        .map(Some)
    }

    fn eval_exact_and_limit_inner(
        &self,
        query: &VixQuery,
        ranges: &[std::ops::Range<u64>],
        limit_per_range: usize,
    ) -> Result<Option<Vec<u32>>> {
        check_read_cancelled()?;
        let Some(v2) = &self.vxi_v2 else {
            return Ok(None);
        };
        if self.row_count > u64::from(u32::MAX) {
            return Ok(None);
        }
        let row_count_u32 = self.row_count as u32;
        if limit_per_range == 0 || ranges.is_empty() || row_count_u32 == 0 {
            return Ok(Some(Vec::new()));
        }
        let mut u32_ranges: Vec<std::ops::Range<u32>> = Vec::with_capacity(ranges.len());
        for r in ranges {
            let lo = r.start.min(self.row_count) as u32;
            let hi = r.end.min(self.row_count) as u32;
            if let Some(prev) = u32_ranges.last()
                && lo < prev.end
            {
                return Ok(None);
            }
            if lo < hi {
                u32_ranges.push(lo..hi);
            }
        }
        if u32_ranges.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if !self.index_enabled && !matches!(query, VixQuery::All) {
            return Ok(None);
        }

        let mut scopes = self.query_vec::<Admitted<Vec<u16>>>(1)?;
        let mut flat = self.query_vec::<(&VixQuery, usize)>(4)?;
        self.flatten_and(std::slice::from_ref(query), 0, &mut flat, &mut scopes)?;
        let scope_of = |index: usize| -> Option<&[u16]> {
            if index == 0 {
                None
            } else {
                Some(scopes.value[index - 1].value.as_slice())
            }
        };

        let mut points = self.query_vec::<&VixQuery>(flat.value.len())?;
        let mut tokens = self.query_vec::<(&[u8], usize)>(flat.value.len())?;
        for &(sub, scope_index) in flat.value.iter() {
            check_read_cancelled()?;
            match sub {
                VixQuery::All => {}
                VixQuery::Nothing => return Ok(Some(Vec::new())),
                VixQuery::Exact { .. } | VixQuery::KeyExists { .. } => points.push(sub)?,
                VixQuery::TokenAnyField { token } => {
                    tokens.push((token.as_slice(), scope_index))?;
                }
                _ => return Ok(None),
            }
        }

        if points.value.is_empty() && tokens.value.is_empty() {
            return v2.eval_exact_and_in_ranges_limit(&[], &u32_ranges, limit_per_range);
        }

        let point_count = points.value.len();
        let mut point_keys = self.query_vec::<&[u8]>(point_count)?;
        let mut point_fids = self.query_vec::<u16>(point_count)?;
        let mut point_fields = self.query_vec::<u16>(point_count)?;
        for sub in points.value.iter() {
            let (token, fid) = match sub {
                VixQuery::Exact { field, token } => {
                    (token.as_slice(), self.require_field_id(field)?)
                }
                VixQuery::KeyExists { path } => (path.as_bytes(), KEY_FIELD_ID),
                _ => unreachable!(),
            };
            point_keys.push(token)?;
            point_fids.push(fid)?;
            point_fields.push(fid)?;
        }
        point_fields.value.sort_unstable();
        point_fields.value.dedup();

        let mut token_keys = self.query_vec::<&[u8]>(tokens.value.len())?;
        let mut token_fields = self.query_vec::<u16>(0)?;
        let mut broad = false;
        for &(token, scope_index) in tokens.value.iter() {
            token_keys.push(token)?;
            match scope_of(scope_index) {
                None => broad = true,
                Some(fids) => {
                    for &fid in fids {
                        token_fields.push(fid)?;
                    }
                }
            }
        }
        if broad {
            for &fid in &self.indexed_field_ids {
                token_fields.push(fid)?;
            }
        }
        token_fields.value.sort_unstable();
        token_fields.value.dedup();
        let token_admit = |leaf: usize, fid: u16| match scope_of(tokens.value[leaf].1) {
            None => true,
            Some(fids) => fids.binary_search(&fid).is_ok(),
        };

        let mut ords: Vec<u64> = Vec::with_capacity(point_count + tokens.value.len());
        let token_bytes = if !tokens.value.is_empty() && point_count > 0 {
            self.planned_point_bytes(
                &token_keys.value,
                &token_fields.value,
                broad,
                &token_admit,
                MERGED_POINT_WAVE_MAX_BYTES,
            )?
        } else {
            0
        };
        let merge_tokens = point_count > 0
            && !tokens.value.is_empty()
            && token_bytes <= MERGED_POINT_WAVE_MAX_BYTES;

        if merge_tokens {
            let mut keys = self.query_vec::<&[u8]>(point_count + tokens.value.len())?;
            for &k in point_keys.value.iter() {
                keys.push(k)?;
            }
            for &k in token_keys.value.iter() {
                keys.push(k)?;
            }
            let mut fields =
                self.query_vec::<u16>(point_fields.value.len() + token_fields.value.len())?;
            for &f in point_fields.value.iter() {
                fields.push(f)?;
            }
            for &f in token_fields.value.iter() {
                fields.push(f)?;
            }
            fields.value.sort_unstable();
            fields.value.dedup();
            let resolved =
                self.resolve_points_in(&keys.value, &fields.value, broad, |leaf, fid| {
                    if leaf < point_count {
                        point_fids.value[leaf] == fid
                    } else {
                        token_admit(leaf - point_count, fid)
                    }
                })?;
            for leaf_ords in &resolved.value {
                if leaf_ords.value.is_empty() {
                    return Ok(Some(Vec::new()));
                }
                if leaf_ords.value.len() > 1 {
                    return Ok(None);
                }
                ords.push(leaf_ords.value[0]);
            }
        } else {
            if point_count > 0 {
                let resolved = self.resolve_points_in(
                    &point_keys.value,
                    &point_fields.value,
                    false,
                    |leaf, fid| point_fids.value[leaf] == fid,
                )?;
                for leaf_ords in &resolved.value {
                    if leaf_ords.value.is_empty() {
                        return Ok(Some(Vec::new()));
                    }
                    if leaf_ords.value.len() > 1 {
                        return Ok(None);
                    }
                    ords.push(leaf_ords.value[0]);
                }
            }
            if !tokens.value.is_empty() {
                let resolved = self.resolve_points_in(
                    &token_keys.value,
                    &token_fields.value,
                    broad,
                    token_admit,
                )?;
                for leaf_ords in &resolved.value {
                    if leaf_ords.value.is_empty() {
                        return Ok(Some(Vec::new()));
                    }
                    if leaf_ords.value.len() > 1 {
                        return Ok(None);
                    }
                    ords.push(leaf_ords.value[0]);
                }
            }
        }

        ords.sort_unstable();
        ords.dedup();
        v2.eval_exact_and_in_ranges_limit(&ords, &u32_ranges, limit_per_range)
    }

    fn eval_query(&self, query: &VixQuery, scope: Option<&[u16]>) -> Result<BooleanBuffer> {
        self.eval_query_inner(query, scope, true)
    }

    fn eval_query_inner(
        &self,
        query: &VixQuery,
        scope: Option<&[u16]>,
        fuse_contains: bool,
    ) -> Result<BooleanBuffer> {
        check_read_cancelled()?;
        let len = self.row_count as usize;
        if !self.index_enabled && !matches!(query, VixQuery::All) {
            return Err(VixError::UnsupportedFormat(
                "condition eval on a file opened without an index sidecar".to_string(),
            ));
        }
        match query {
            VixQuery::FullText { fields, query } => {
                let fields = self.fulltext_scope(fields)?;
                self.eval_query_inner(query, Some(&fields.value), fuse_contains)
            }
            VixQuery::All => Ok(BooleanBuffer::new_set(len)),
            VixQuery::And(subs) => self.eval_and(subs, scope, fuse_contains),
            VixQuery::Or(subs) => {
                let mut acc = BooleanBuffer::new_unset(len);
                let mut next = 0;
                while next < subs.len() {
                    check_read_cancelled()?;
                    let end = if fuse_contains {
                        Self::contains_run_end(subs, next)?
                    } else {
                        next
                    };
                    if end > next + 1 {
                        match self.collect_contains_any(&subs[next..end])? {
                            Some(ordinals) => {
                                acc = &acc | &self.postings_union_inner(ordinals.value, false)?;
                            }
                            None => {
                                // Refused runs fall back as a whole, rather than
                                // repeatedly reconsidering smaller suffixes.
                                for sub in &subs[next..end] {
                                    acc =
                                        &acc | &self.eval_query_inner(sub, scope, fuse_contains)?;
                                }
                            }
                        }
                        next = end;
                        continue;
                    }
                    let end = Self::point_run_end(subs, next, true)?;
                    if end > next {
                        let resolved = self.resolve_point_run(&subs[next..end], scope)?;
                        match self.union_point_run(&resolved.value)? {
                            Some(bitmap) => acc = &acc | &bitmap,
                            None => {
                                for ordinals in resolved.value {
                                    acc = &acc | &self.postings_union(ordinals.value)?;
                                }
                            }
                        }
                        next = end;
                    } else {
                        acc = &acc | &self.eval_query_inner(&subs[next], scope, fuse_contains)?;
                        next += 1;
                    }
                }
                Ok(acc)
            }
            VixQuery::Not(sub) => Ok(!&self.eval_query_inner(sub, scope, false)?),
            leaf => {
                let ordinals = self.collect_ordinals(leaf, scope)?;
                self.postings_union(ordinals.value)
            }
        }
    }

    /// Evaluate an AND with leaf short-circuiting and batched IO.
    ///
    /// Nested `And`s — including field-scoped `FullText { And(..) }`
    /// children, which carry their own token scope — are flattened so every
    /// conjunct of the predicate plans together. Leaves resolve their term
    /// ordinals through the dictionary first, **zero postings IO**, in two
    /// waves: every named point leaf (`field = v`, key existence) AND every
    /// token leaf of every scope in ONE batched block read, then
    /// dictionary-walking leaves (prefix/regex/fuzzy/contains) one by one.
    /// Points and tokens share the wave on purpose: on a cold file every
    /// round trip costs the full object-store latency (~80 ms on the prod
    /// queriers, the per-file index time is waves × that), and the
    /// selective point leaf — one `service_name` — is present in nearly
    /// every merged file, so a points-first wave bought nothing there and
    /// cost one trip per file; the rare absent-point file pays only the
    /// token leaves' small block reads, never a wave. A leaf matching no
    /// term ends the evaluation before any postings read. The surviving
    /// leaves intersect through [`Self::intersect_leaves`]: ONE terms-table
    /// read for all ordinals, `doc_count`-ordered evaluation, and at most
    /// two batched plist waves. A walk over a LARGE field dictionary is
    /// held out of that intersection and decided afterwards on the
    /// intersection's few candidate rows from the docs column
    /// ([`Self::walk_verify_plan`], [`Self::verify_walk_leaf`]). Composite
    /// children (`Or`/`Not`, other `FullText` shapes) evaluate last. An
    /// empty child list is `All`.
    fn eval_and(
        &self,
        subs: &[VixQuery],
        scope: Option<&[u16]>,
        fuse_contains: bool,
    ) -> Result<BooleanBuffer> {
        let len = self.row_count as usize;
        // scopes[0] is the inherited scope; flattened `FullText` children
        // append theirs and reference it by index
        let mut scopes = self.query_vec::<Admitted<Vec<u16>>>(1)?;
        let mut flat = self.query_vec::<(&VixQuery, usize)>(subs.len())?;
        self.flatten_and(subs, 0, &mut flat, &mut scopes)?;
        let scope_of = |index: usize| -> Option<&[u16]> {
            if index == 0 {
                scope
            } else {
                Some(scopes.value[index - 1].value.as_slice())
            }
        };
        let mut leaves = self.query_vec::<Admitted<Vec<u64>>>(flat.value.len())?;
        let mut composites = self.query_vec::<(&VixQuery, usize)>(flat.value.len())?;
        let mut points = self.query_vec::<&VixQuery>(flat.value.len())?;
        let mut point_ors = self.query_vec::<&[VixQuery]>(flat.value.len())?;
        let mut tokens = self.query_vec::<(&[u8], usize)>(flat.value.len())?;
        let mut scans = self.query_vec::<(&VixQuery, usize)>(flat.value.len())?;
        const MAX_LIFTED_OR_ARMS: usize = 64;
        const MAX_TOTAL_LIFTED_OR_ARMS: usize = 128;
        let mut total_lifted_or_arms = 0usize;
        for &(sub, scope_index) in flat.value.iter() {
            check_read_cancelled()?;
            match sub {
                VixQuery::All => {}
                VixQuery::Nothing => return Ok(BooleanBuffer::new_unset(len)),
                VixQuery::Exact { .. } | VixQuery::KeyExists { .. } => points.push(sub)?,
                VixQuery::TokenAnyField { token } => {
                    tokens.push((token.as_slice(), scope_index))?
                }
                VixQuery::Or(arms)
                    if !arms.is_empty()
                        && arms.len() <= MAX_LIFTED_OR_ARMS
                        && total_lifted_or_arms + arms.len() <= MAX_TOTAL_LIFTED_OR_ARMS
                        && arms.iter().all(|arm| {
                            matches!(
                                arm,
                                VixQuery::Exact { field, .. } if self.field_id(field).is_some()
                            )
                        }) =>
                {
                    total_lifted_or_arms += arms.len();
                    point_ors.push(arms.as_slice())?;
                }
                VixQuery::And(_)
                | VixQuery::Or(_)
                | VixQuery::Not(_)
                | VixQuery::FullText { .. } => {
                    composites.push((sub, scope_index))?;
                }
                scan => scans.push((scan, scope_index))?,
            }
        }
        // wave 1: the named point leaves and the token leaves of every scope.
        // Both plans are sized from the tail-resident directory first (no
        // IO); when the token blocks are small — the production shape: a few
        // tokens scoped to the FTS fields, ~5 blocks — points and tokens go
        // out in ONE block fetch. A large token plan (an unscoped match_all
        // over a wide schema reads a block per field) keeps the points-first
        // order, so a missing selective point still spares all of it.
        let point_count = points.value.len();
        let mut point_keys = self.query_vec::<&[u8]>(point_count)?;
        let mut point_fids = self.query_vec::<u16>(point_count)?;
        let mut point_fields = self.query_vec::<u16>(point_count)?;
        for sub in points.value.iter() {
            check_read_cancelled()?;
            let (token, fid) = match sub {
                VixQuery::Exact { field, token } => {
                    (token.as_slice(), self.require_field_id(field)?)
                }
                VixQuery::KeyExists { path } => (path.as_bytes(), KEY_FIELD_ID),
                _ => unreachable!("points hold Exact and KeyExists only"),
            };
            point_keys.push(token)?;
            point_fids.push(fid)?;
            point_fields.push(fid)?;
        }
        point_fields.value.sort_unstable();
        point_fields.value.dedup();

        let mut or_keys = self.query_vec::<&[u8]>(total_lifted_or_arms)?;
        let mut or_fids = self.query_vec::<u16>(total_lifted_or_arms)?;
        let mut or_fields = self.query_vec::<u16>(total_lifted_or_arms)?;
        let mut or_spans = self.query_vec::<std::ops::Range<usize>>(point_ors.value.len())?;
        for arms in point_ors.value.iter() {
            let start = or_keys.value.len();
            for arm in *arms {
                check_read_cancelled()?;
                let VixQuery::Exact { field, token } = arm else {
                    unreachable!("point_ors hold Exact arms only")
                };
                let fid = self.require_field_id(field)?;
                or_keys.push(token.as_slice())?;
                or_fids.push(fid)?;
                or_fields.push(fid)?;
            }
            or_spans.push(start..or_keys.value.len())?;
        }
        or_fields.value.sort_unstable();
        or_fields.value.dedup();
        let or_arm_count = or_keys.value.len();
        let or_admit = |arm: usize, fid: u16| or_fids.value[arm] == fid;

        let mut token_keys = self.query_vec::<&[u8]>(tokens.value.len())?;
        let mut token_fields = self.query_vec::<u16>(0)?;
        let mut broad = false;
        for &(token, scope_index) in tokens.value.iter() {
            check_read_cancelled()?;
            token_keys.push(token)?;
            match scope_of(scope_index) {
                None => broad = true,
                Some(fids) => {
                    for &fid in fids {
                        token_fields.push(fid)?;
                    }
                }
            }
        }
        if broad {
            for &fid in &self.indexed_field_ids {
                token_fields.push(fid)?;
            }
        }
        token_fields.value.sort_unstable();
        token_fields.value.dedup();
        let token_admit = |leaf: usize, fid: u16| match scope_of(tokens.value[leaf].1) {
            None => true,
            Some(fids) => fids.binary_search(&fid).is_ok(),
        };
        let token_bytes = if !tokens.value.is_empty() && (point_count > 0 || or_arm_count > 0) {
            self.planned_point_bytes(
                &token_keys.value,
                &token_fields.value,
                broad,
                &token_admit,
                MERGED_POINT_WAVE_MAX_BYTES,
            )?
        } else {
            0
        };
        let or_bytes = if point_count > 0 && or_arm_count > 0 {
            self.planned_point_bytes(
                &or_keys.value,
                &or_fields.value,
                false,
                &or_admit,
                MERGED_POINT_WAVE_MAX_BYTES,
            )?
        } else {
            0
        };
        let merge_tokens = point_count > 0
            && !tokens.value.is_empty()
            && token_bytes <= MERGED_POINT_WAVE_MAX_BYTES;
        let merge_ors = point_count > 0
            && or_arm_count > 0
            && or_bytes.saturating_add(if merge_tokens { token_bytes } else { 0 })
                <= MERGED_POINT_WAVE_MAX_BYTES;
        let merge_tokens_with_ors = point_count == 0
            && or_arm_count > 0
            && !tokens.value.is_empty()
            && token_bytes <= MERGED_POINT_WAVE_MAX_BYTES;

        let push_resolved_ors = |resolved_arms: &[Admitted<Vec<u64>>],
                                 leaves: &mut Admitted<Vec<Admitted<Vec<u64>>>>|
         -> Result<bool> {
            for span in or_spans.value.iter() {
                let total: usize = resolved_arms[span.clone()]
                    .iter()
                    .map(|ords| ords.value.len())
                    .sum();
                if total == 0 {
                    return Ok(false);
                }
                let mut merged_ords = self.query_vec::<u64>(total)?;
                for arm_ords in &resolved_arms[span.clone()] {
                    for &ord in &arm_ords.value {
                        merged_ords.push(ord)?;
                    }
                }
                merged_ords.value.sort_unstable();
                merged_ords.value.dedup();
                leaves.push(merged_ords)?;
            }
            Ok(true)
        };

        let mut ors_done = or_arm_count == 0;
        let mut tokens_done = tokens.value.is_empty();

        if point_count > 0 && (merge_tokens || merge_ors) {
            let tok_len = if merge_tokens { tokens.value.len() } else { 0 };
            let or_len = if merge_ors { or_arm_count } else { 0 };
            let mut keys = self.query_vec::<&[u8]>(point_count + or_len + tok_len)?;
            for &key in point_keys.value.iter() {
                keys.push(key)?;
            }
            if merge_ors {
                for &key in or_keys.value.iter() {
                    keys.push(key)?;
                }
            }
            if merge_tokens {
                for &key in token_keys.value.iter() {
                    keys.push(key)?;
                }
            }
            let field_cap = point_fields.value.len()
                + if merge_ors { or_fields.value.len() } else { 0 }
                + if merge_tokens {
                    token_fields.value.len()
                } else {
                    0
                };
            let mut fields = self.query_vec::<u16>(field_cap)?;
            for &fid in point_fields.value.iter() {
                fields.push(fid)?;
            }
            if merge_ors {
                for &fid in or_fields.value.iter() {
                    fields.push(fid)?;
                }
            }
            if merge_tokens {
                for &fid in token_fields.value.iter() {
                    fields.push(fid)?;
                }
            }
            fields.value.sort_unstable();
            fields.value.dedup();
            let resolved = self.resolve_points_in(
                &keys.value,
                &fields.value,
                merge_tokens && broad,
                |leaf, fid| {
                    if leaf < point_count {
                        point_fids.value[leaf] == fid
                    } else if leaf < point_count + or_len {
                        or_admit(leaf - point_count, fid)
                    } else {
                        token_admit(leaf - point_count - or_len, fid)
                    }
                },
            )?;
            let mut resolved_iter = resolved.value.into_iter();
            for ordinals in resolved_iter.by_ref().take(point_count) {
                if ordinals.value.is_empty() {
                    return Ok(BooleanBuffer::new_unset(len));
                }
                leaves.push(ordinals)?;
            }
            if merge_ors {
                let mut resolved_ors = self.query_vec::<Admitted<Vec<u64>>>(or_len)?;
                for ordinals in resolved_iter.by_ref().take(or_len) {
                    resolved_ors.push(ordinals)?;
                }
                if !push_resolved_ors(&resolved_ors.value, &mut leaves)? {
                    return Ok(BooleanBuffer::new_unset(len));
                }
                ors_done = true;
            }
            if merge_tokens {
                for ordinals in resolved_iter {
                    if ordinals.value.is_empty() {
                        return Ok(BooleanBuffer::new_unset(len));
                    }
                    leaves.push(ordinals)?;
                }
                tokens_done = true;
            }
        } else if point_count > 0 {
            let resolved = self.resolve_points_in(
                &point_keys.value,
                &point_fields.value,
                false,
                |leaf, fid| point_fids.value[leaf] == fid,
            )?;
            for ordinals in resolved.value {
                if ordinals.value.is_empty() {
                    return Ok(BooleanBuffer::new_unset(len));
                }
                leaves.push(ordinals)?;
            }
        }

        if !ors_done {
            if merge_tokens_with_ors {
                let mut keys = self.query_vec::<&[u8]>(or_arm_count + tokens.value.len())?;
                for &key in or_keys.value.iter().chain(token_keys.value.iter()) {
                    keys.push(key)?;
                }
                let mut fields =
                    self.query_vec::<u16>(or_fields.value.len() + token_fields.value.len())?;
                for &fid in or_fields.value.iter().chain(token_fields.value.iter()) {
                    fields.push(fid)?;
                }
                fields.value.sort_unstable();
                fields.value.dedup();
                let resolved = self.resolve_points_in(
                    &keys.value,
                    &fields.value,
                    broad,
                    |leaf, fid| match leaf.checked_sub(or_arm_count) {
                        None => or_admit(leaf, fid),
                        Some(token) => token_admit(token, fid),
                    },
                )?;
                if !push_resolved_ors(&resolved.value[..or_arm_count], &mut leaves)? {
                    return Ok(BooleanBuffer::new_unset(len));
                }
                for ordinals in resolved.value.into_iter().skip(or_arm_count) {
                    if ordinals.value.is_empty() {
                        return Ok(BooleanBuffer::new_unset(len));
                    }
                    leaves.push(ordinals)?;
                }
                tokens_done = true;
            } else {
                let resolved =
                    self.resolve_points_in(&or_keys.value, &or_fields.value, false, or_admit)?;
                if !push_resolved_ors(&resolved.value, &mut leaves)? {
                    return Ok(BooleanBuffer::new_unset(len));
                }
            }
        }

        if !tokens_done {
            let resolved =
                self.resolve_points_in(&token_keys.value, &token_fields.value, broad, token_admit)?;
            for ordinals in resolved.value {
                if ordinals.value.is_empty() {
                    return Ok(BooleanBuffer::new_unset(len));
                }
                leaves.push(ordinals)?;
            }
        }
        // wave 2: prefix / regex / fuzzy / contains walk dictionary ranges —
        // only once every cheaper leaf proved present. A whole-field walk
        // whose dictionary is large (`walk_verify_plan`) is held back: once
        // the other leaves have intersected, the few rows they leave are
        // VERIFIED against the field's docs column instead of walking every
        // distinct value of the field (`verify_walk_leaf`); the walk stays
        // the route when the candidates are many or there are none to
        // narrow by.
        let mut held = self.query_vec::<(&VixQuery, usize, WalkPlan<'_>)>(scans.value.len())?;
        for &(scan, scope_index) in scans.value.iter() {
            if let Some(plan) = self.walk_verify_plan(scan) {
                held.push((scan, scope_index, plan))?;
                continue;
            }
            let ordinals = self.collect_ordinals(scan, scope_of(scope_index))?;
            if ordinals.value.is_empty() {
                return Ok(BooleanBuffer::new_unset(len));
            }
            leaves.push(ordinals)?;
        }
        let mut acc = self.intersect_leaves(leaves)?;
        if acc.as_ref().is_some_and(|acc| acc.count_set_bits() == 0) {
            return Ok(acc.expect("checked"));
        }
        // smallest dictionary first: when nothing else narrows, the cheapest
        // walk supplies the candidates the larger ones are verified against
        held.value.sort_by_key(|(_, _, plan)| plan.walk_bytes);
        for (scan, scope_index, plan) in held.value.iter() {
            let verified = match &acc {
                Some(candidates) => self.verify_walk_leaf(scan, plan, candidates)?,
                None => None,
            };
            let bitmap = match verified {
                Some(bitmap) => bitmap,
                None => {
                    let ordinals = self.collect_ordinals(scan, scope_of(*scope_index))?;
                    if ordinals.value.is_empty() {
                        return Ok(BooleanBuffer::new_unset(len));
                    }
                    let mut leaf = self.query_vec(1)?;
                    leaf.push(ordinals)?;
                    match self.intersect_leaves(leaf)? {
                        Some(bitmap) => bitmap,
                        // only dense-elided terms: the leaf constrains nothing
                        None => continue,
                    }
                }
            };
            let next = match &acc {
                Some(prev) => prev & &bitmap,
                None => bitmap,
            };
            if next.count_set_bits() == 0 {
                return Ok(next);
            }
            acc = Some(next);
        }
        let mut point_nots = self.query_vec::<(&VixQuery, usize)>(composites.value.len())?;
        let mut other_composites = self.query_vec::<(&VixQuery, usize)>(composites.value.len())?;
        for &(sub, scope_index) in composites.value.iter() {
            if is_point_not_query(sub) {
                point_nots.push((sub, scope_index))?;
            } else {
                other_composites.push((sub, scope_index))?;
            }
        }

        let sparse_not_cap = (len / 64).max(256);
        if !point_nots.value.is_empty()
            && (other_composites.value.is_empty()
                || acc
                    .as_ref()
                    .is_some_and(|prev| prev.count_set_bits() <= sparse_not_cap))
            && let Some(prev) = acc.take()
        {
            let next = self.subtract_point_nots(prev, &point_nots.value)?;
            if next.count_set_bits() == 0 {
                return Ok(next);
            }
            acc = Some(next);
            point_nots.value.clear();
        }

        for &(sub, scope_index) in other_composites.value.iter() {
            let bitmap = self.eval_query_inner(sub, scope_of(scope_index), fuse_contains)?;
            let next = match &acc {
                Some(prev) => prev & &bitmap,
                None => bitmap,
            };
            if next.count_set_bits() == 0 {
                return Ok(next);
            }
            acc = Some(next);
        }

        if !point_nots.value.is_empty() {
            if let Some(prev) = acc.take() {
                let next = self.subtract_point_nots(prev, &point_nots.value)?;
                if next.count_set_bits() == 0 {
                    return Ok(next);
                }
                acc = Some(next);
            } else {
                for &(sub, scope_index) in point_nots.value.iter() {
                    let bitmap =
                        self.eval_query_inner(sub, scope_of(scope_index), fuse_contains)?;
                    let next = match &acc {
                        Some(prev) => prev & &bitmap,
                        None => bitmap,
                    };
                    if next.count_set_bits() == 0 {
                        return Ok(next);
                    }
                    acc = Some(next);
                }
            }
        }
        Ok(acc.unwrap_or_else(|| BooleanBuffer::new_set(len)))
    }

    fn subtract_point_nots(
        &self,
        acc: BooleanBuffer,
        point_nots: &[(&VixQuery, usize)],
    ) -> Result<BooleanBuffer> {
        let mut terms = self.query_vec::<PointNotTerm<'_>>(point_nots.len())?;
        for &(sub, _) in point_nots {
            let ok = collect_point_not_terms(sub, &mut terms)?;
            debug_assert!(ok, "point_nots only contains verified point-not queries");
        }
        if terms.value.is_empty() {
            return Ok(acc);
        }
        let mut keys = self.query_vec::<&[u8]>(terms.value.len())?;
        let mut term_fids = self.query_vec::<u16>(terms.value.len())?;
        let mut unique_fids = self.query_vec::<u16>(terms.value.len())?;
        for term in &terms.value {
            check_read_cancelled()?;
            let (token, fid) = match *term {
                PointNotTerm::Exact { field, token } => (token, self.require_field_id(field)?),
                PointNotTerm::KeyExists { path } => (path.as_bytes(), KEY_FIELD_ID),
            };
            keys.push(token)?;
            term_fids.push(fid)?;
            unique_fids.push(fid)?;
        }
        unique_fids.value.sort_unstable();
        unique_fids.value.dedup();

        let resolved =
            self.resolve_points_in(&keys.value, &unique_fids.value, false, |leaf, fid| {
                term_fids.value[leaf] == fid
            })?;
        let total_ords: usize = resolved.value.iter().map(|o| o.value.len()).sum();
        if total_ords == 0 {
            return Ok(acc);
        }
        let mut neg_ords = self.query_vec::<u64>(total_ords)?;
        for ords in resolved.value {
            for ord in ords.value {
                neg_ords.push(ord)?;
            }
        }
        neg_ords.value.sort_unstable();
        neg_ords.value.dedup();

        if let Some(v2) = &self.vxi_v2 {
            return v2.subtract_ordinals_from_bitmap(&acc, &neg_ords.value);
        }
        self.subtract_v1_ordinals(acc, &neg_ords.value)
    }

    fn subtract_v1_ordinals(&self, acc: BooleanBuffer, neg_ords: &[u64]) -> Result<BooleanBuffer> {
        let small_record_bytes = self.partial_record_min_bytes;
        const PARTIAL_GROUP_RATIO: u64 = 4;
        const PLIST_FETCH_GAP_BYTES: u64 = 1024 * 1024;
        const TERMS_POINT_GAP_BYTES: u64 = 16 * 1024;

        let len = self.row_count as usize;
        let mut remaining = acc.count_set_bits();
        if neg_ords.is_empty() || remaining == 0 {
            return Ok(acc);
        }
        for &ordinal in neg_ords {
            if ordinal >= self.term_count {
                return Err(VixError::OrdinalOutOfRange {
                    ordinal,
                    term_count: self.term_count,
                });
            }
        }

        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        let batches = crate::source::with_coalesce_distance(TERMS_POINT_GAP_BYTES, || {
            scan_blob(
                terms_blob,
                Some(&["doc_count", "postings"]),
                RowSelection::Indices(neg_ords.to_vec()),
            )
        })?;
        let mut cells = self.query_vec::<TermCell>(neg_ords.len())?;
        let mut inline_reservations = Vec::new();
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                if doc_count > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    )));
                }
                let blob = postings.value(row);
                let cell = if doc_count == 0 {
                    TermCell::Empty
                } else if blob.is_empty() {
                    if doc_count != self.row_count {
                        return Err(VixError::Malformed(format!(
                            "empty postings blob for a term with doc_count {doc_count} != \
                             row_count {} (not dense-elided, so corrupt)",
                            self.row_count
                        )));
                    }
                    TermCell::Dense
                } else if self.plist_pointer_cell(doc_count, blob) {
                    let (offset, end) = self.plist_pointer_window(blob)?;
                    TermCell::Pointer {
                        doc_count,
                        window: (offset, end),
                    }
                } else {
                    inline_reservations.push(self.memory.reserve(blob.len())?);
                    TermCell::Inline {
                        doc_count,
                        blob: Bytes::copy_from_slice(blob),
                    }
                };
                cells.push(cell)?;
            }
        }
        if cells.value.len() != neg_ords.len() {
            return Err(VixError::Malformed(format!(
                "terms point read returned {} rows, expected {}",
                cells.value.len(),
                neg_ords.len()
            )));
        }

        if cells
            .value
            .iter()
            .any(|cell| matches!(cell, TermCell::Dense))
        {
            return Ok(BooleanBuffer::new_unset(len));
        }

        let n_words = len.div_ceil(64);
        let _bits_mem = self.memory.reserve(n_words.saturating_mul(8))?;
        let mut bits = crate::vxi_v2::reader::boolean_buffer_to_bitset(&acc, len);

        let clear_blob =
            |blob: &[u8], doc_count: u64, bits: &mut [u64], remaining: &mut usize| -> Result<()> {
                let mut decoded = 0usize;
                postings::decode_each(blob, doc_count as usize, |doc| {
                    if decoded.is_multiple_of(4096) {
                        check_read_cancelled()?;
                    }
                    decoded += 1;
                    if u64::from(doc) >= self.row_count {
                        return Err(VixError::Malformed(format!(
                            "postings doc id {doc} out of range (row_count {})",
                            self.row_count
                        )));
                    }
                    let idx = doc as usize;
                    let mask = 1u64 << (idx & 63);
                    if bits[idx >> 6] & mask != 0 {
                        bits[idx >> 6] &= !mask;
                        *remaining -= 1;
                    }
                    Ok(())
                })
            };

        let mut pointer_indices: Vec<usize> = Vec::new();
        for (index, cell) in cells.value.iter().enumerate() {
            match cell {
                TermCell::Empty => {}
                TermCell::Dense => unreachable!("short-circuited above"),
                TermCell::Inline { doc_count, blob } => {
                    clear_blob(blob, *doc_count, &mut bits, &mut remaining)?;
                    if remaining == 0 {
                        return Ok(BooleanBuffer::new_unset(len));
                    }
                }
                TermCell::Pointer { .. } => pointer_indices.push(index),
            }
        }
        if pointer_indices.is_empty() {
            return Ok(crate::vxi_v2::reader::bitset_to_boolean_buffer(&bits, len));
        }

        let bound = remaining as u64;
        let mut wave_a: Vec<std::ops::Range<u64>> = Vec::with_capacity(pointer_indices.len());
        let mut wave_a_slots: Vec<(usize, bool)> = Vec::with_capacity(pointer_indices.len());
        for &index in &pointer_indices {
            let TermCell::Pointer { doc_count, window } = &cells.value[index] else {
                unreachable!("pointer_indices hold Pointer cells only");
            };
            let record_len = window.1 - window.0;
            let header_len = postings::record_header_len_for(*doc_count as usize) as u64;
            let entries =
                (*doc_count as usize / postings::BLOCK_LEN).div_ceil(postings::SKIP_STRIDE) as u64;
            let full = record_len <= small_record_bytes
                || header_len >= record_len
                || bound.saturating_mul(PARTIAL_GROUP_RATIO) > entries;
            let fetch = if full {
                window.0..window.1
            } else {
                window.0..window.0 + header_len
            };
            wave_a.push(fetch);
            wave_a_slots.push((index, full));
        }
        let fetched_a = self.plist_windows_batch(&wave_a, PLIST_FETCH_GAP_BYTES)?;
        let mut partial_headers: Vec<(usize, Bytes)> = Vec::new();
        for ((index, full), bytes) in wave_a_slots.into_iter().zip(fetched_a) {
            if full {
                let TermCell::Pointer { doc_count, .. } = &cells.value[index] else {
                    unreachable!();
                };
                let blob = postings::record_blob(&bytes)?;
                clear_blob(blob, *doc_count, &mut bits, &mut remaining)?;
                if remaining == 0 {
                    return Ok(BooleanBuffer::new_unset(len));
                }
            } else {
                partial_headers.push((index, bytes));
            }
        }
        if partial_headers.is_empty() {
            return Ok(crate::vxi_v2::reader::bitset_to_boolean_buffer(&bits, len));
        }

        struct V1GroupPlan {
            index: usize,
            header: Bytes,
            slots: Vec<(postings::GroupWindow, usize)>,
        }
        let _rem_mem = self.memory.reserve(remaining.saturating_mul(4))?;
        let remaining_ids = collect_bitset_doc_ids(&bits, len, remaining);
        let mut wave_b: Vec<std::ops::Range<u64>> = Vec::new();
        let mut group_plans: Vec<V1GroupPlan> = Vec::with_capacity(partial_headers.len());
        for (index, header) in partial_headers {
            let TermCell::Pointer { doc_count, window } = &cells.value[index] else {
                unreachable!();
            };
            let record_len = (window.1 - window.0) as usize;
            let windows = postings::plan_groups(
                &header,
                record_len,
                *doc_count as usize,
                remaining_ids.iter().copied(),
            )?;
            let mut slots = Vec::with_capacity(windows.len());
            for group in windows {
                wave_b.push(window.0 + group.range.start as u64..window.0 + group.range.end as u64);
                slots.push((group, wave_b.len() - 1));
            }
            group_plans.push(V1GroupPlan {
                index,
                header,
                slots,
            });
        }
        if wave_b.is_empty() {
            return Ok(crate::vxi_v2::reader::bitset_to_boolean_buffer(&bits, len));
        }
        let fetched_b = self.plist_windows_batch(&wave_b, PLIST_FETCH_GAP_BYTES)?;
        for plan in group_plans {
            let TermCell::Pointer { doc_count, window } = &cells.value[plan.index] else {
                unreachable!();
            };
            let record_len = (window.1 - window.0) as usize;
            for (group, slot) in plan.slots {
                let mut decoded = 0usize;
                postings::for_each_in_groups(
                    &plan.header,
                    record_len,
                    *doc_count as usize,
                    &group,
                    &fetched_b[slot],
                    |doc| {
                        if decoded.is_multiple_of(4096) {
                            check_read_cancelled()?;
                        }
                        decoded += 1;
                        if u64::from(doc) >= self.row_count {
                            return Err(VixError::Malformed(format!(
                                "postings doc id {doc} out of range (row_count {})",
                                self.row_count
                            )));
                        }
                        let idx = doc as usize;
                        let mask = 1u64 << (idx & 63);
                        if bits[idx >> 6] & mask != 0 {
                            bits[idx >> 6] &= !mask;
                            remaining -= 1;
                        }
                        Ok(())
                    },
                )?;
                if remaining == 0 {
                    return Ok(BooleanBuffer::new_unset(len));
                }
            }
        }
        Ok(crate::vxi_v2::reader::bitset_to_boolean_buffer(&bits, len))
    }

    /// Whether a wave-2 leaf is a whole-field dictionary walk large enough
    /// to hold back for column verification: `Contains` / `Regex` on a
    /// named term field whose estimated dictionary bytes reach
    /// `walk_verify_min_bytes`. Zero IO: the estimate is the SMALLER of two
    /// readings of the tail-resident field directory — the field's block
    /// count at the raw-key block target (an upper bound of the encoded
    /// bytes the walk reads; prefix compression only shrinks blocks), and
    /// its block share of the `dict_blocks` blob length (exact when fields
    /// compress alike) — so the walk is never credited with more cost than
    /// either reading supports. Legacy files without a field page directory
    /// and fields the walk rejects anyway are not candidates.
    pub(crate) fn walk_verify_plan<'q>(&self, leaf: &'q VixQuery) -> Option<WalkPlan<'q>> {
        if self.walk_verify_min_bytes == 0 {
            return None;
        }
        let field = match leaf {
            VixQuery::Contains {
                field: Some(field), ..
            }
            | VixQuery::Regex {
                field: Some(field), ..
            } => field.as_str(),
            _ => return None,
        };
        let fid = self.field_id(field)?;
        if let Some(v2) = &self.vxi_v2 {
            let walk_bytes = v2.field_compressed_dict_bytes(fid);
            return (walk_bytes >= self.walk_verify_min_bytes)
                .then_some(WalkPlan { field, walk_bytes });
        }
        let directory = self.dict_field_pages.as_ref()?;
        let slot = directory
            .pages
            .binary_search_by_key(&fid, |page| page.field_id)
            .ok()?;
        let page = &directory.pages[slot];
        let blocks = page.block_end.saturating_sub(page.first_block);
        let raw = blocks.saturating_mul(crate::dict_blocks::BLOCK_TARGET_BYTES as u64);
        let share = (u128::from(self.dict_blocks_len().ok()?) * u128::from(blocks)
            / u128::from(directory.block_count.max(1))) as u64;
        let walk_bytes = raw.min(share);
        (walk_bytes >= self.walk_verify_min_bytes).then_some(WalkPlan { field, walk_bytes })
    }

    /// Decide the held-back walk `leaf` for the `candidates` the cheaper
    /// conjuncts left by reading THEIR values of the walked field from the
    /// docs column, instead of every distinct value of the field from the
    /// dictionary: `Some(bitmap)` of the candidates whose value matches
    /// (exact — a raw-value term is the row's whole column value, and both
    /// routes apply the same [`WalkMatcher`]; a value the writer skipped as
    /// oversize has no term, so only this route can match it — the query
    /// layer bails such files out before either route), or `None` when the
    /// walk is the better or only route: more candidates than one point
    /// read takes, no zone table to size their chunks, an estimated read
    /// over [`WALK_VERIFY_MAX_BYTES`] or over half the dictionary, or the
    /// field not stored as a string docs column.
    ///
    /// Cost model, zero IO until the decision: the walk reads the field's
    /// dictionary (`plan.walk_bytes`, every distinct value once, in
    /// hundreds of block fetches on a large field); verification reads the
    /// docs footer ([`DETACHED_DOCS_FOOTER_READ_BYTES`], one round trip)
    /// plus the touched chunks' segments of ONE column, concurrently
    /// ([`Self::verify_column_bytes`]): per chunk the dictionary's share of
    /// its rows — distinct bytes are what a string column stores whether
    /// its values repeat (dictionary-encoded chunks) or not (near-unique
    /// bodies) — at least one read's worth each. Measured 2026-10-07 on a
    /// prod `apisix` pair: 16 candidates in 13 of 197 chunks verified in
    /// 12.5 MB / 8 waves against a 133.5 MB / 26-wave walk, identical bits.
    fn verify_walk_leaf(
        &self,
        leaf: &VixQuery,
        plan: &WalkPlan<'_>,
        candidates: &BooleanBuffer,
    ) -> Result<Option<BooleanBuffer>> {
        check_read_cancelled()?;
        let count = candidates.count_set_bits();
        if count == 0 || count > DOCS_POINT_READ_MAX_ROWS {
            return Ok(None);
        }
        let mut rows = self.query_vec::<u64>(count)?;
        for row in candidates.set_indices() {
            rows.push(row as u64)?;
        }
        let Some(column_bytes) = self.verify_column_bytes(&rows.value, plan.walk_bytes) else {
            return Ok(None);
        };
        let verify_bytes = DETACHED_DOCS_FOOTER_READ_BYTES.saturating_add(column_bytes);
        let verify = verify_bytes <= WALK_VERIFY_MAX_BYTES
            && verify_bytes.saturating_mul(WALK_VERIFY_MARGIN) <= plan.walk_bytes;
        log::debug!(
            "vix: {} dictionary walk of {:?} ({} bytes) for {count} candidate rows: column \
             verification estimated at {verify_bytes} bytes",
            if verify { "verifying" } else { "keeping" },
            plan.field,
            plan.walk_bytes,
        );
        if !verify {
            return Ok(None);
        }
        let docs = self.detached_docs();
        let schema = docs.schema_inner()?;
        let Ok(index) = schema.index_of(plan.field) else {
            return Ok(None);
        };
        if !matches!(
            schema.field(index).data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Ok(None);
        }
        let batch = docs.read_columns_rows_inner(&[plan.field], &rows.value)?;
        let values =
            crate::writer::StringColumn::try_new(batch.column(0).as_ref()).ok_or_else(|| {
                VixError::Malformed(format!(
                    "docs column {:?} is not a string array",
                    plan.field
                ))
            })?;
        let mut matcher = WalkMatcher::new(leaf)?.expect("walking leaf");
        let len = self.row_count as usize;
        let mut out = BooleanBufferBuilder::new(len);
        out.append_n(len, false);
        for (position, &row) in rows.value.iter().enumerate() {
            // a null value has no raw term: the walk never matches it either
            if values
                .value(position)
                .is_some_and(|value| matcher.matches(value.as_bytes()))
            {
                out.set_bit(row as usize, true);
            }
        }
        check_read_cancelled()?;
        Ok(Some(out.finish()))
    }

    /// Estimated bytes a point read of the ascending `rows` decodes from
    /// one column whose whole dictionary is `walk_bytes`: per docs chunk
    /// the rows fall in (zone table, else the fixed row group size), the
    /// dictionary's share of that chunk's rows, at least
    /// [`DOCS_SEGMENT_MIN_BYTES`]. `None` when the file sizes its chunks by
    /// neither.
    pub(crate) fn verify_column_bytes(&self, rows: &[u64], walk_bytes: u64) -> Option<u64> {
        let share = |chunk_rows: u64| -> u64 {
            let bytes = (u128::from(walk_bytes) * u128::from(chunk_rows)
                / u128::from(self.row_count.max(1))) as u64;
            bytes.max(DOCS_SEGMENT_MIN_BYTES)
        };
        if let Some(chunks) = self.zone_chunks() {
            let mut total = 0u64;
            let mut next = 0usize;
            for chunk in chunks {
                let end = chunk.row_offset + chunk.row_count;
                let start = next;
                while next < rows.len() && rows[next] < end {
                    next += 1;
                }
                if next > start {
                    total = total.saturating_add(share(chunk.row_count));
                }
                if next == rows.len() {
                    break;
                }
            }
            if next < rows.len() {
                // rows past the zone table's coverage: one more chunk's worth
                total =
                    total.saturating_add(share(chunks.last().map_or(0, |chunk| chunk.row_count)));
            }
            return Some(total);
        }
        let group = self.row_group_size() as u64;
        if group == 0 {
            return None;
        }
        let mut total = 0u64;
        let mut last = None;
        for &row in rows {
            let chunk = row / group;
            if last != Some(chunk) {
                total = total.saturating_add(share(group.min(self.row_count - chunk * group)));
                last = Some(chunk);
            }
        }
        Some(total)
    }

    /// Splice nested `And` children into one conjunct list, preserving
    /// order. A `FullText { fields, query }` child whose query is an `And`
    /// or a single token leaf is spliced too, under its own resolved scope
    /// (appended to `scopes`; index = position + 1, 0 being the inherited
    /// scope); other `FullText` shapes stay composite.
    fn flatten_and<'q>(
        &self,
        subs: &'q [VixQuery],
        scope_index: usize,
        out: &mut Admitted<Vec<(&'q VixQuery, usize)>>,
        scopes: &mut Admitted<Vec<Admitted<Vec<u16>>>>,
    ) -> Result<()> {
        for sub in subs {
            check_read_cancelled()?;
            match sub {
                VixQuery::And(inner) => self.flatten_and(inner, scope_index, out, scopes)?,
                VixQuery::FullText { fields, query }
                    if matches!(
                        query.as_ref(),
                        VixQuery::And(_) | VixQuery::TokenAnyField { .. }
                    ) =>
                {
                    scopes.push(self.fulltext_scope(fields)?)?;
                    let inner_scope = scopes.value.len();
                    match query.as_ref() {
                        VixQuery::And(inner) => {
                            self.flatten_and(inner, inner_scope, out, scopes)?
                        }
                        leaf => out.push((leaf, inner_scope))?,
                    }
                }
                other => out.push((other, scope_index))?,
            }
        }
        Ok(())
    }

    /// Intersect resolved AND leaves. `None` when no leaf constrains the
    /// result (no leaves, or only dense-elided terms).
    ///
    /// IO shape per file, independent of the leaf count: one terms-table
    /// scan over the union of all ordinals (every leaf's `doc_count` and
    /// cell), then wave A — the full records of the rarest out-of-row leaf
    /// plus, for the others, either the full record (small, or dense
    /// relative to the accumulator bound) or just its skip-table header —
    /// then wave B — only the skip groups the accumulator can still touch.
    /// Inline cells (rare terms) decode from the terms scan with no further
    /// IO and are applied first, so a rare token or value shrinks the
    /// accumulator before any dense list is read.
    fn intersect_leaves(
        &self,
        leaves: Admitted<Vec<Admitted<Vec<u64>>>>,
    ) -> Result<Option<BooleanBuffer>> {
        let small_record_bytes = self.partial_record_min_bytes;
        /// Partial reads need the accumulator bound to be at most this
        /// fraction of the record's skip groups (expected touched share
        /// ≈ 1 − e^(−bound/groups) ≤ 22%).
        const PARTIAL_GROUP_RATIO: u64 = 4;
        /// Plist windows of one wave coalesce with the storage default (1 MiB
        /// gap): neighbouring whole records and the touched groups of one
        /// record merge into one request. Selected groups of a multi-MiB
        /// record stay separate only when more than 1 MiB of untouched
        /// groups lies between them — the cases partial reads exist for.
        const PLIST_FETCH_GAP_BYTES: u64 = 1024 * 1024;

        let len = self.row_count as usize;
        let bitmap_bytes = len.div_ceil(8);
        let mut leaves = leaves;
        for leaf in leaves.value.iter_mut() {
            leaf.value.sort_unstable();
            leaf.value.dedup();
            for &ordinal in &leaf.value {
                if ordinal >= self.term_count {
                    return Err(VixError::OrdinalOutOfRange {
                        ordinal,
                        term_count: self.term_count,
                    });
                }
            }
        }
        // identical leaves (`status AND status`) evaluate once, and a leaf
        // whose ordinals are a subset of another's implies it under AND
        // (the same token under a narrower `FullText` scope): the wider
        // leaf is dropped without reading its extra postings
        leaves.value.sort_by(|a, b| a.value.cmp(&b.value));
        leaves.value.dedup_by(|a, b| a.value == b.value);
        let implied: Vec<bool> = leaves
            .value
            .iter()
            .enumerate()
            .map(|(wide, candidate)| {
                leaves.value.iter().enumerate().any(|(narrow, subset)| {
                    narrow != wide
                        && subset.value.len() < candidate.value.len()
                        && subset
                            .value
                            .iter()
                            .all(|ordinal| candidate.value.binary_search(ordinal).is_ok())
                })
            })
            .collect();
        let mut keep = implied.iter();
        leaves
            .value
            .retain(|_| !*keep.next().expect("one flag per leaf"));
        if leaves.value.is_empty() {
            return Ok(None);
        }
        if let Some(v2) = &self.vxi_v2 {
            let slices: Vec<&[u64]> = leaves.value.iter().map(|l| l.value.as_slice()).collect();
            return v2.intersect_ordinal_leaves(&slices);
        }

        // one terms-table read for every ordinal of every leaf
        let mut union = self.query_vec::<u64>(leaves.value.iter().map(|l| l.value.len()).sum())?;
        for leaf in &leaves.value {
            for &ordinal in &leaf.value {
                union.push(ordinal)?;
            }
        }
        union.value.sort_unstable();
        union.value.dedup();
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        // Point cells of leaves from different fields sit far apart in the
        // field-major terms table; with the object-store gap policy (1 MiB)
        // the untouched chunks between them would be fetched too. A small
        // gap merges each touched chunk's adjacent `doc_count` + `postings`
        // segments into one request and nothing else, so the scan stays
        // one wave (≤ 8 chunks in flight) at the touched chunks' bytes.
        const TERMS_POINT_GAP_BYTES: u64 = 16 * 1024;
        let batches = crate::source::with_coalesce_distance(TERMS_POINT_GAP_BYTES, || {
            scan_blob(
                terms_blob,
                Some(&["doc_count", "postings"]),
                RowSelection::Indices(union.value.clone()),
            )
        })?;
        let mut cells = self.query_vec::<TermCell>(union.value.len())?;
        let mut inline_bytes = 0usize;
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                if doc_count > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    )));
                }
                let blob = postings.value(row);
                let cell = if doc_count == 0 {
                    TermCell::Empty
                } else if blob.is_empty() {
                    if doc_count != self.row_count {
                        return Err(VixError::Malformed(format!(
                            "empty postings blob for a term with doc_count {doc_count} != \
                             row_count {} (not dense-elided, so corrupt)",
                            self.row_count
                        )));
                    }
                    TermCell::Dense
                } else if self.plist_pointer_cell(doc_count, blob) {
                    let (offset, end) = self.plist_pointer_window(blob)?;
                    TermCell::Pointer {
                        doc_count,
                        window: (offset, end),
                    }
                } else {
                    inline_bytes += blob.len();
                    let _pending = self.memory.reserve(blob.len())?;
                    TermCell::Inline {
                        doc_count,
                        blob: Bytes::copy_from_slice(blob),
                    }
                };
                cells.push(cell)?;
            }
        }
        let _inline = self.memory.reserve(inline_bytes)?;
        if cells.value.len() != union.value.len() {
            return Err(VixError::Malformed(format!(
                "terms point read returned {} rows, expected {}",
                cells.value.len(),
                union.value.len()
            )));
        }

        // per leaf: its cells, its docs estimate; dense leaves constrain
        // nothing; a leaf of only empty cells empties the intersection
        let mut plans = self.query_vec::<LeafPlan>(leaves.value.len())?;
        for leaf in &leaves.value {
            let mut plan = LeafPlan {
                cells: Vec::with_capacity(leaf.value.len()),
                docs: 0,
                pointer: false,
            };
            let mut dense = false;
            for &ordinal in &leaf.value {
                let index = union
                    .value
                    .binary_search(&ordinal)
                    .expect("leaf ordinal is in the union");
                match &cells.value[index] {
                    TermCell::Dense => dense = true,
                    TermCell::Empty => {}
                    TermCell::Inline { doc_count, .. } => plan.docs += doc_count,
                    TermCell::Pointer { doc_count, .. } => {
                        plan.docs += doc_count;
                        plan.pointer = true;
                    }
                }
                plan.cells.push(index);
            }
            if dense {
                continue;
            }
            if plan.docs == 0 {
                return Ok(Some(BooleanBuffer::new_unset(len)));
            }
            plans.push(plan)?;
        }
        if plans.value.is_empty() {
            return Ok(None);
        }
        // rarest first: the exact selectivity, not the matched-term count
        plans.value.sort_by_key(|plan| plan.docs);

        let _bitmaps = self.memory.reserve(bitmap_bytes.saturating_mul(2))?;
        let mut acc: Option<BooleanBuffer> = None;
        let and_into = |acc: &mut Option<BooleanBuffer>, bitmap: BooleanBuffer| -> bool {
            let next = match acc.as_ref() {
                Some(prev) => prev & &bitmap,
                None => bitmap,
            };
            let empty = next.count_set_bits() == 0;
            *acc = Some(next);
            empty
        };

        // phase 1: inline-only leaves — zero further IO
        let mut pending = Vec::with_capacity(plans.value.len());
        for plan in plans.value.iter() {
            if plan.pointer {
                pending.push(plan);
                continue;
            }
            let mut builder = BooleanBufferBuilder::new(len);
            builder.append_n(len, false);
            for &index in &plan.cells {
                if let TermCell::Inline { doc_count, blob } = &cells.value[index] {
                    self.decode_postings_into(blob, *doc_count, &mut builder)?;
                }
            }
            if and_into(&mut acc, builder.finish()) {
                return Ok(acc);
            }
        }
        if pending.is_empty() {
            return Ok(acc);
        }

        // phase 2 / wave A: the rarest out-of-row leaf whole; every other
        // record whole when small or dense relative to the accumulator
        // bound, else only its skip-table header
        let bound = match &acc {
            Some(acc) => acc.count_set_bits() as u64,
            None => pending[0].docs,
        };
        let mut wave_a: Vec<std::ops::Range<u64>> = Vec::new();
        // (plan index in `pending`, cell index, full?) in wave A order; a
        // cell shared by several leaves (the same token under two scopes)
        // is fetched once
        let mut wave_a_slots: Vec<(usize, usize, bool)> = Vec::new();
        let mut planned: HashSet<usize> = HashSet::new();
        for (position, plan) in pending.iter().enumerate() {
            for &index in &plan.cells {
                let TermCell::Pointer { doc_count, window } = &cells.value[index] else {
                    continue;
                };
                if !planned.insert(index) {
                    continue;
                }
                let record_len = window.1 - window.0;
                let entries = (*doc_count as usize / postings::BLOCK_LEN)
                    .div_ceil(postings::SKIP_STRIDE) as u64;
                let first = position == 0 && acc.is_none();
                let full = first
                    || record_len <= small_record_bytes
                    || bound.saturating_mul(PARTIAL_GROUP_RATIO) > entries;
                let fetch = if full {
                    window.0..window.1
                } else {
                    window.0..window.0 + postings::record_header_len_for(*doc_count as usize) as u64
                };
                wave_a.push(fetch);
                wave_a_slots.push((position, index, full));
            }
        }
        let fetched_a = self.plist_windows_batch(&wave_a, PLIST_FETCH_GAP_BYTES)?;
        let mut record_of: HashMap<usize, Bytes> = HashMap::with_capacity(wave_a_slots.len());
        let mut header_of: HashMap<usize, Bytes> = HashMap::new();
        for ((_, index, full), bytes) in wave_a_slots.iter().zip(fetched_a) {
            if *full {
                record_of.insert(*index, bytes);
            } else {
                header_of.insert(*index, bytes);
            }
        }
        // leaves complete after wave A apply now, rarest first
        let mut partial_leaves = Vec::new();
        for plan in pending.iter() {
            if plan.cells.iter().any(|index| header_of.contains_key(index)) {
                partial_leaves.push(plan);
                continue;
            }
            let mut builder = BooleanBufferBuilder::new(len);
            builder.append_n(len, false);
            for &index in &plan.cells {
                match &cells.value[index] {
                    TermCell::Inline { doc_count, blob } => {
                        self.decode_postings_into(blob, *doc_count, &mut builder)?;
                    }
                    TermCell::Pointer { doc_count, .. } => {
                        let record = &record_of[&index];
                        let blob = postings::record_blob(record)?;
                        self.decode_postings_into(blob, *doc_count, &mut builder)?;
                    }
                    TermCell::Empty | TermCell::Dense => {}
                }
            }
            if and_into(&mut acc, builder.finish()) {
                return Ok(acc);
            }
        }
        if partial_leaves.is_empty() {
            return Ok(acc);
        }

        // phase 3 / wave B: the skip groups the accumulator can still touch,
        // across every partial record, in one batched fetch
        let acc_bits = acc.as_ref().expect("partial reads follow a full leaf");
        let mut wave_b: Vec<std::ops::Range<u64>> = Vec::new();
        // per partial cell: its planned windows and their slots in wave B
        let mut group_plans: HashMap<usize, Vec<(postings::GroupWindow, usize)>> = HashMap::new();
        for plan in &partial_leaves {
            for &index in &plan.cells {
                if group_plans.contains_key(&index) {
                    continue;
                }
                let Some(header) = header_of.get(&index) else {
                    continue;
                };
                let TermCell::Pointer { doc_count, window } = &cells.value[index] else {
                    unreachable!("headers are fetched for pointer cells only");
                };
                let record_len = (window.1 - window.0) as usize;
                let windows = postings::plan_groups(
                    header,
                    record_len,
                    *doc_count as usize,
                    acc_bits.set_indices().map(|row| row as u32),
                )?;
                let mut slots = Vec::with_capacity(windows.len());
                for group in windows {
                    wave_b.push(
                        window.0 + group.range.start as u64..window.0 + group.range.end as u64,
                    );
                    slots.push((group, wave_b.len() - 1));
                }
                group_plans.insert(index, slots);
            }
        }
        let fetched_b = self.plist_windows_batch(&wave_b, PLIST_FETCH_GAP_BYTES)?;
        for plan in partial_leaves {
            let mut builder = BooleanBufferBuilder::new(len);
            builder.append_n(len, false);
            for &index in &plan.cells {
                match &cells.value[index] {
                    TermCell::Inline { doc_count, blob } => {
                        self.decode_postings_into(blob, *doc_count, &mut builder)?;
                    }
                    TermCell::Pointer { doc_count, window } => {
                        if let Some(record) = record_of.get(&index) {
                            let blob = postings::record_blob(record)?;
                            self.decode_postings_into(blob, *doc_count, &mut builder)?;
                            continue;
                        }
                        let header = &header_of[&index];
                        let record_len = (window.1 - window.0) as usize;
                        for (group, slot) in &group_plans[&index] {
                            let mut decoded = 0usize;
                            postings::for_each_in_groups(
                                header,
                                record_len,
                                *doc_count as usize,
                                group,
                                &fetched_b[*slot],
                                |doc| {
                                    if decoded % 4096 == 0 {
                                        check_read_cancelled()?;
                                    }
                                    decoded += 1;
                                    if u64::from(doc) >= self.row_count {
                                        return Err(VixError::Malformed(format!(
                                            "postings doc id {doc} out of range (row_count {})",
                                            self.row_count
                                        )));
                                    }
                                    builder.set_bit(doc as usize, true);
                                    Ok(())
                                },
                            )?;
                        }
                    }
                    TermCell::Empty | TermCell::Dense => {}
                }
            }
            if and_into(&mut acc, builder.finish()) {
                return Ok(acc);
            }
        }
        Ok(acc)
    }

    /// Decode one inline cell or stripped record blob into `builder`.
    fn decode_postings_into(
        &self,
        blob: &[u8],
        doc_count: u64,
        builder: &mut BooleanBufferBuilder,
    ) -> Result<()> {
        let mut decoded = 0usize;
        // Keep the per-id bitmap update in the decode loop even when dependency
        // changes alter LLVM's inlining heuristics. Error/cancel paths stay intact.
        postings::decode_each(
            blob,
            doc_count as usize,
            #[inline(always)]
            |doc| {
                if decoded % 4096 == 0 {
                    check_read_cancelled()?;
                }
                decoded += 1;
                if u64::from(doc) >= self.row_count {
                    return Err(VixError::Malformed(format!(
                        "postings doc id {doc} out of range (row_count {})",
                        self.row_count
                    )));
                }
                builder.set_bit(doc as usize, true);
                Ok(())
            },
        )
    }

    /// Fetch plist-blob byte windows in one batched round trip (records,
    /// skip headers or skip-group runs alike); positional. Backend
    /// coalescing is bounded by `max_gap`: the windows are sparse by
    /// construction and must not drag in the records or record bodies
    /// between them.
    fn plist_windows_batch(
        &self,
        windows: &[std::ops::Range<u64>],
        max_gap: u64,
    ) -> Result<Vec<Bytes>> {
        if windows.is_empty() {
            return Ok(Vec::new());
        }
        let handle = self.plist_blob.as_ref().ok_or_else(|| {
            VixError::Malformed("postings pointer cell in a file without a plist blob".to_string())
        })?;
        match handle {
            BlobHandle::Mem(bytes) => Ok(windows
                .iter()
                .map(|window| bytes.slice(window.start as usize..window.end as usize))
                .collect()),
            BlobHandle::Ranged(ranged) => crate::source::block_fetch_many_sparse(
                ranged.source.as_ref(),
                windows
                    .iter()
                    .map(|window| {
                        ranged.range.start + window.start..ranged.range.start + window.end
                    })
                    .collect(),
                max_gap,
            ),
        }
    }

    fn count_inner(&self, query: &VixQuery, scope: Option<&[u16]>) -> Result<u64> {
        check_read_cancelled()?;
        if !self.index_enabled && !matches!(query, VixQuery::All) {
            return Err(VixError::UnsupportedFormat(
                "condition count on a file opened without an index sidecar".to_string(),
            ));
        }
        match query {
            VixQuery::FullText { fields, query } => {
                let fields = self.fulltext_scope(fields)?;
                self.count_inner(query, Some(&fields.value))
            }
            VixQuery::All => Ok(self.row_count),
            VixQuery::Or(subs) => match self.count_exact_in(subs)? {
                Some(count) => Ok(count),
                None => Ok(self.eval_query(query, scope)?.count_set_bits() as u64),
            },
            VixQuery::And(_) | VixQuery::Not(_) => {
                Ok(self.eval_query(query, scope)?.count_set_bits() as u64)
            }
            // Any leaf: resolve its dictionary ordinals; a single
            // matched term is counted straight from the `doc_count` column
            // (exact — one term's postings hold distinct docs), multiple
            // terms may share documents and need the postings union
            leaf => {
                // A resident dictionary can prove a point missing before
                // opening terms. Unknown points keep the original bundle:
                // fetching their key first would add a serial round trip.
                let mut prefetch = self.begin_prefetch();
                if let Some(prefetch) = prefetch.as_mut()
                    && self.prefetch_point_leaf(prefetch, leaf)?
                {
                    return Ok(0);
                }
                let mut ordinals = self.collect_ordinals(leaf, scope)?;
                match ordinals.value.len() {
                    0 => Ok(0),
                    1 => self.read_doc_count(ordinals.value.pop().expect("one ordinal")),
                    // Only writer-certified raw-value fields can be summed:
                    // legacy source-driven files may contain duplicate keys.
                    _ if self.leaf_term_docs_are_disjoint(leaf) => {
                        self.sum_disjoint_doc_counts(&ordinals.value)
                    }
                    _ => Ok(self.postings_union(ordinals.value)?.count_set_bits() as u64),
                }
            }
        }
    }

    /// A flat positive IN resolves point keys only, never scans a dictionary.
    /// Deduplication is by ordinal so equivalent literal encodings cannot
    /// count the same term twice. Unproven files still share one exact union,
    /// even for one matched ordinal, to preserve postings validation.
    fn count_exact_in(&self, subs: &[VixQuery]) -> Result<Option<u64>> {
        let Some(VixQuery::Exact { field, .. }) = subs.first() else {
            return Ok(None);
        };
        if !subs
            .iter()
            .all(|sub| matches!(sub, VixQuery::Exact { field: other, .. } if other == field))
        {
            return Ok(None);
        }
        let mut prefetch = self.begin_prefetch();
        if let Some(prefetch) = prefetch.as_mut()
            && let Some(fid) = self.field_id(field)
        {
            let keys: Vec<Vec<u8>> = subs
                .iter()
                .filter_map(|sub| match sub {
                    VixQuery::Exact { token, .. } => Some(self.composite(token, fid)),
                    _ => None,
                })
                .collect();
            let targets: Vec<(u16, &[u8])> = keys.iter().map(|key| (fid, key.as_slice())).collect();
            self.prefetch_field_bundle(prefetch, &targets, Some(PREFETCH_LEAF_CONCURRENCY))?;
        }
        let resolved = self.resolve_point_run(subs, None)?;
        let mut ordinals = self.query_vec::<u64>(subs.len())?;
        for leaf in resolved.value {
            check_read_cancelled()?;
            ordinals.value.extend(leaf.value);
        }
        ordinals.value.sort_unstable();
        ordinals.value.dedup();
        let count = match ordinals.value.as_slice() {
            [] => 0,
            _ if !self.partial_fields.contains(field)
                && self.leaf_term_docs_are_disjoint(&subs[0]) =>
            {
                self.sum_disjoint_doc_counts(&ordinals.value)?
            }
            _ => self.postings_union(ordinals.value)?.count_set_bits() as u64,
        };
        Ok(Some(count))
    }

    /// Return true only when the field index or a resident candidate block
    /// proves a point absent. Otherwise preserve the bounded cold bundle.
    fn prefetch_point_leaf(&self, prefetch: &mut FieldPrefetch, leaf: &VixQuery) -> Result<bool> {
        let (fid, key) = match leaf {
            VixQuery::Exact { field, token } => match self.field_id(field) {
                Some(fid) => (fid, self.composite(token, fid)),
                None => return Ok(false),
            },
            VixQuery::KeyExists { path } => {
                (KEY_FIELD_ID, self.composite(path.as_bytes(), KEY_FIELD_ID))
            }
            _ => return Ok(false),
        };
        if self.term_count == 0 {
            return Ok(true);
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.cached_key_misses(&key);
        }
        // The bundle also resolves this index before fetching blocks or
        // terms, so this probe does not add a metadata fetch wave.
        let index = self.field_index(fid)?;
        let Some(block) = index.predecessor_block(&key)? else {
            return Ok(true);
        };
        if !index.field_blocks().contains(&block) {
            return Ok(true);
        }
        let blob_len = self.dict_blocks_len()?;
        let range = index.block_range(block, blob_len);
        range
            .end
            .checked_sub(range.start)
            .filter(|_| range.end <= blob_len)
            .ok_or_else(|| VixError::Malformed("invalid point block range".into()))?;
        let start = usize::try_from(range.start)
            .map_err(|_| VixError::Malformed("point block offset overflow".into()))?;
        let end = usize::try_from(range.end)
            .map_err(|_| VixError::Malformed("point block offset overflow".into()))?;
        let resident = match self.dict_blocks_blob.as_ref() {
            Some(BlobHandle::Mem(bytes)) => Some(bytes.slice(start..end)),
            Some(BlobHandle::Ranged(blob)) => {
                let cached = self.block_cache.lock().0.get(&start).cloned();
                cached.or_else(|| {
                    blob.source
                        .resident(blob.range.start + range.start..blob.range.start + range.end)
                })
            }
            None => None,
        };
        if let Some(bytes) = resident {
            // Prefix decoding can grow its scratch key to the encoded
            // block length; reserve its doubled Vec capacity before scanning.
            let _scratch = self.memory.reserve(bytes.len().saturating_mul(2))?;
            let mut found = false;
            let mut failure = None;
            crate::dict_blocks::block_scan(&bytes, |_, candidate| {
                if let Err(error) = check_read_cancelled() {
                    failure = Some(error);
                    return false;
                }
                if split_key(candidate).is_none() {
                    failure = Some(VixError::Malformed("invalid dictionary point key".into()));
                    return false;
                }
                match candidate.cmp(&key) {
                    std::cmp::Ordering::Less => true,
                    std::cmp::Ordering::Equal => {
                        found = true;
                        false
                    }
                    std::cmp::Ordering::Greater => false,
                }
            })?;
            if let Some(error) = failure {
                return Err(error);
            }
            if !found {
                return Ok(true);
            }
        }
        self.prefetch_field_bundle(
            prefetch,
            &[(fid, key.as_slice())],
            Some(PREFETCH_LEAF_CONCURRENCY),
        )?;
        Ok(false)
    }

    fn sum_disjoint_doc_counts(&self, ordinals: &[u64]) -> Result<u64> {
        self.read_doc_counts(ordinals)?
            .into_iter()
            .try_fold(0u64, |sum, count| {
                check_read_cancelled()?;
                sum.checked_add(count)
                    .filter(|total| *total <= self.row_count)
                    .ok_or_else(|| {
                        VixError::Malformed("disjoint term counts exceed the file row count".into())
                    })
            })
    }

    /// Named non-FTS raw-value terms are pairwise disjoint only when the
    /// writer certified that invariant. Schema presence alone is insufficient:
    /// legacy source-driven writers accepted duplicate JSON keys.
    fn leaf_term_docs_are_disjoint(&self, leaf: &VixQuery) -> bool {
        if !self.has_disjoint_value_terms() {
            return false;
        }
        let field = match leaf {
            VixQuery::Exact { field: f, .. }
            | VixQuery::Prefix { field: Some(f), .. }
            | VixQuery::Contains { field: Some(f), .. }
            | VixQuery::Regex { field: Some(f), .. } => f,
            _ => return false,
        };
        !self
            .fields
            .iter()
            .any(|entry| entry.name == *field && entry.has_type(FIELD_TYPE_FTS))
    }

    /// Resolve a leaf query to the global ordinals of its matching terms.
    fn collect_ordinals(
        &self,
        query: &VixQuery,
        scope: Option<&[u16]>,
    ) -> Result<Admitted<Vec<u64>>> {
        check_read_cancelled()?;
        match query {
            VixQuery::Exact { field, token } => {
                let fid = self.require_field_id(field)?;
                let mut result = self.resolve_points(&[token], &[fid], false)?;
                return Ok(result.value.pop().expect("one point leaf"));
            }
            VixQuery::KeyExists { path } => {
                let mut result = self.resolve_points(&[path.as_bytes()], &[KEY_FIELD_ID], false)?;
                return Ok(result.value.pop().expect("one point leaf"));
            }
            VixQuery::TokenAnyField { token } => {
                let mut result = self.resolve_points(
                    &[token],
                    scope.unwrap_or(&self.indexed_field_ids),
                    scope.is_none(),
                )?;
                return Ok(result.value.pop().expect("one point leaf"));
            }
            _ => {}
        }
        match query {
            // the provably-empty query: a leaf matching no term, so `eval`
            // yields the all-zeros bitmap, `count` yields 0, and the AND
            // evaluator short-circuits on it like on any missing needle
            VixQuery::Nothing => self.query_vec(0),
            VixQuery::Exact { .. }
            | VixQuery::KeyExists { .. }
            | VixQuery::TokenAnyField { .. } => unreachable!("points resolved above"),
            // field-major: per-field contiguous ranges (one range when the
            // field is known)
            VixQuery::Prefix { field, prefix } => {
                let field_filter = self.optional_field_id(field)?;
                let mut ordinals = self.query_vec(0)?;
                let named = field_filter.map(|fid| [fid]);
                let fids = named
                    .as_ref()
                    .map(|fids| fids.as_slice())
                    .unwrap_or_else(|| scope.unwrap_or(&self.indexed_field_ids));
                for &fid in fids {
                    check_read_cancelled()?;
                    let (lower, upper) = Self::v2_prefix_range(fid, prefix);
                    let mut failure = None;
                    self.scan_key_range(&lower, Some((&upper, false)), |key, ordinal| {
                        if let Some((token, _)) = split_key(key)
                            && token.starts_with(prefix)
                            && let Err(error) = ordinals.push(ordinal)
                        {
                            failure = Some(error);
                        }
                        failure.is_none()
                    })?;
                    if let Some(error) = failure {
                        return Err(error);
                    }
                }
                Ok(ordinals)
            }
            VixQuery::Contains { field, .. } | VixQuery::Regex { field, .. } => {
                let field_filter = self.optional_field_id(field)?;
                let mut matcher = WalkMatcher::new(query)?.expect("walking leaf");
                self.scan_all_tokens(field_filter, scope, |token| matcher.matches(token))
            }
            VixQuery::Fuzzy { token, distance } => {
                if *distance > 2 {
                    return Err(VixError::InvalidQuery(format!(
                        "fuzzy distance {distance} exceeds the supported maximum of 2"
                    )));
                }
                // transposition_cost_one = false mirrors the tantivy
                // FuzzyTermQuery usage this replaces.
                let dfa = LevenshteinAutomatonBuilder::new(*distance, false).build_dfa(token);
                self.scan_all_tokens(None, scope, |token| {
                    matches!(dfa.eval(token), Distance::Exact(_))
                })
            }
            VixQuery::All
            | VixQuery::And(_)
            | VixQuery::Or(_)
            | VixQuery::Not(_)
            | VixQuery::FullText { .. } => Err(VixError::InvalidQuery(
                "internal: composite query treated as a term leaf".to_string(),
            )),
        }
    }

    fn require_field_id(&self, name: &str) -> Result<u16> {
        self.field_id(name)
            .ok_or_else(|| VixError::FieldNotIndexed(name.to_string()))
    }

    fn optional_field_id(&self, field: &Option<String>) -> Result<Option<u16>> {
        field
            .as_ref()
            .map(|name| self.require_field_id(name))
            .transpose()
    }

    /// Build the field-major composite key of `(token, field_id)`
    /// (see [`crate::query::write_composite`]).
    fn composite(&self, token: &[u8], field_id: u16) -> Vec<u8> {
        let mut key = Vec::new();
        write_composite(&mut key, token, field_id);
        key
    }

    /// The key range covering every dictionary key of `field_id`:
    /// `[fid_be, (fid+1)_be)`. Real field ids never reach 0xFFFF
    /// (MAX_REAL_FIELD_ID caps them), so the +1 cannot overflow.
    fn v2_field_range(field_id: u16) -> ([u8; 2], [u8; 2]) {
        (field_id.to_be_bytes(), (field_id + 1).to_be_bytes())
    }

    /// The key range of tokens starting with `prefix` inside `field_id`:
    /// `[fid ++ prefix, fid ++ successor(prefix))`, or the whole field when
    /// the prefix has no successor (all-0xFF) or is empty.
    fn v2_prefix_range(field_id: u16, prefix: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let fid = field_id.to_be_bytes();
        let mut lower = Vec::with_capacity(prefix.len() + 2);
        lower.extend_from_slice(&fid);
        lower.extend_from_slice(prefix);
        let upper = match prefix_successor(prefix) {
            Some(succ) if !prefix.is_empty() => {
                let mut upper = Vec::with_capacity(succ.len() + 2);
                upper.extend_from_slice(&fid);
                upper.extend_from_slice(&succ);
                upper
            }
            _ => Self::v2_field_range(field_id).1.to_vec(),
        };
        (lower, upper)
    }

    /// Resolve one composite key through its field directory and candidate
    /// encoded block, without touching unrelated fields.
    fn lookup_exact(&self, key: &[u8]) -> Result<Option<u64>> {
        if self.term_count == 0 {
            return Ok(None);
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.lookup_exact_key(key);
        }
        let (_, fid) =
            split_key(key).ok_or_else(|| VixError::Malformed("invalid composite key".into()))?;
        let index = self.field_index(fid)?;
        let index: &crate::dict_blocks::DictIndex = &index;
        let Some(b) = index.predecessor_block(key)? else {
            return Ok(None);
        };
        if !index.field_blocks().contains(&b) {
            return Ok(None);
        }
        let block = self.dict_block(index, b)?;
        Ok(crate::dict_blocks::block_find_exact(&block, key)?
            .map(|pos| index.meta(b).1 + pos as u64))
    }

    /// Stream all keys in `[lower, upper]`/`[lower, upper)` in order:
    /// predecessor-seek the start block, then walk forward block by block
    /// until a key passes the upper bound (narrow probes touch one block).
    ///
    /// Ranged readers bulk-load the walk's whole block span up front: the
    /// resident index bounds the last reachable block without IO, so a
    /// field-range walk costs a few MB-sized round trips instead of one
    /// block-sized round trip per block — the #27 fetch storm (27k point reads
    /// over 78 files for one unfiltered trace-list TopN) was this loop.
    /// `on_key` returns whether to CONTINUE — `false` ends the walk early
    /// (the #29 lever-2 enumeration cap rides this).
    fn scan_key_range(
        &self,
        lower: &[u8],
        upper: Option<(&[u8], bool)>,
        mut on_key: impl FnMut(&[u8], u64) -> bool,
    ) -> Result<()> {
        if self.term_count == 0 {
            return Ok(());
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.scan_key_range(lower, upper, on_key);
        }
        let (_, fid) =
            split_key(lower).ok_or_else(|| VixError::Malformed("invalid composite key".into()))?;
        let index = self.field_index(fid)?;
        let index: &crate::dict_blocks::DictIndex = &index;
        let bounds = index.field_blocks();
        let start = index
            .predecessor_block(lower)?
            .unwrap_or(bounds.start)
            .max(bounds.start);
        // Last block the walk can touch: the block containing the upper
        // bound's predecessor key — later blocks' first keys already exceed
        // the bound. Unbounded walks may reach the final block. The walk
        // below keeps its own past-the-bound termination; a short span only
        // costs per-block fallback fetches, never correctness.
        let mut last = match upper {
            Some((bound, _)) => index.predecessor_block(bound)?.unwrap_or(start).max(start),
            None => bounds.end.saturating_sub(1),
        }
        .min(bounds.end.saturating_sub(1));
        if let Some((bound, inclusive)) = upper
            && !index.block_starts_before(last, bound, inclusive)?
        {
            if last == 0 {
                return Ok(());
            }
            last -= 1;
        }
        if start > last {
            return Ok(());
        }
        let mut span: Option<Admitted<std::collections::HashMap<usize, Bytes>>> = None;
        for b in start..=last {
            check_read_cancelled()?;
            let mut prefetched = span.as_mut().and_then(|blocks| blocks.value.remove(&b));
            let cached = if prefetched.is_none() {
                self.block_cache
                    .lock()
                    .0
                    .get(&(index.meta(b).0 as usize))
                    .cloned()
            } else {
                None
            };
            if prefetched.is_none()
                && cached.is_none()
                && span.as_ref().is_none_or(|blocks| blocks.value.is_empty())
            {
                // Release the previous window before admitting another one.
                drop(span.take());
                span = self.load_dict_block_span(index, b, last)?;
                prefetched = span.as_mut().and_then(|blocks| blocks.value.remove(&b));
            }
            let block = match (prefetched, cached) {
                (Some(bytes), _) => {
                    // Publish only consumed blocks. Future blocks remain owned
                    // by the bounded window, independently of FIFO eviction.
                    let mut cache = self.block_cache.lock();
                    let result = self.cache_dict_block(&mut cache, index.meta(b).0 as usize, bytes);
                    drop(cache);
                    self.memory.notify();
                    result?
                }
                (None, Some(bytes)) => bytes,
                (None, None) => self.dict_block(index, b)?,
            };
            let first_ordinal = index.meta(b).1;
            let mut done = false;
            crate::dict_blocks::block_scan(&block, |pos, key| {
                #[cfg(test)]
                contains_any_tests::key_decoded();
                if key < lower {
                    return true;
                }
                if let Some((bound, inclusive)) = upper
                    && ((inclusive && key > bound) || (!inclusive && key >= bound))
                {
                    done = true;
                    return false;
                }
                if !on_key(key, first_ordinal + pos as u64) {
                    done = true;
                    return false;
                }
                true
            })?;
            if done {
                break;
            }
        }
        Ok(())
    }

    /// Retain one bounded window until its blocks are consumed by the walk.
    /// Prefetch does not publish to the FIFO cache or evict future blocks.
    fn load_dict_block_span(
        &self,
        index: &crate::dict_blocks::DictIndex,
        start: usize,
        last: usize,
    ) -> Result<Option<Admitted<std::collections::HashMap<usize, Bytes>>>> {
        const SPAN_FETCH_MAX_BYTES: u64 = 8 * 1024 * 1024;
        const SPAN_MAX_BLOCKS: usize = 512;
        let Some(BlobHandle::Ranged(ranged)) = self.dict_blocks_blob.as_ref() else {
            return Ok(None);
        };
        if last < start {
            return Ok(None);
        }
        let blob_len = self.dict_blocks_len()?;
        let max_blocks = (last - start).saturating_add(1).min(SPAN_MAX_BLOCKS);
        // Admit planning vectors and the result table before allocating them.
        let planning = self.memory.reserve(
            hash_table_bytes::<(usize, Bytes)>(max_blocks).saturating_add(
                max_blocks.saturating_mul(
                    std::mem::size_of::<(std::ops::Range<usize>, std::ops::Range<u64>)>()
                        + std::mem::size_of::<std::ops::Range<u64>>()
                        + std::mem::size_of::<Bytes>(),
                ),
            ),
        )?;
        let mut runs: Vec<(std::ops::Range<usize>, std::ops::Range<u64>)> =
            Vec::with_capacity(max_blocks);
        let mut fetch_bytes = 0u64;
        let mut total_blocks = 0usize;
        {
            let cache = self.block_cache.lock();
            for b in start..=last.min(index.block_count().saturating_sub(1)) {
                check_read_cancelled()?;
                if total_blocks == SPAN_MAX_BLOCKS {
                    break;
                }
                if cache.0.contains_key(&(index.meta(b).0 as usize)) {
                    continue;
                }
                let range = index.block_range(b, blob_len);
                if range.end - range.start > SPAN_FETCH_MAX_BYTES.saturating_sub(fetch_bytes) {
                    break;
                }
                fetch_bytes += range.end - range.start;
                total_blocks += 1;
                match runs.last_mut() {
                    Some((blocks, bytes))
                        if blocks.end == b && range.end - bytes.start <= SPAN_FETCH_MAX_BYTES =>
                    {
                        blocks.end = b + 1;
                        bytes.end = range.end;
                    }
                    _ => runs.push((b..b + 1, range)),
                }
            }
        }
        if total_blocks <= 1 {
            return Ok(None);
        }
        // Cover fetched payloads and their detached copies simultaneously.
        let pending = self
            .memory
            .reserve((fetch_bytes as usize).saturating_mul(2))?
            .merge(planning);
        let ranges: Vec<std::ops::Range<u64>> = runs
            .iter()
            .map(|(_, bytes)| ranged.range.start + bytes.start..ranged.range.start + bytes.end)
            .collect();
        let fetched = crate::source::block_fetch_many(ranged.source.as_ref(), ranges)?;
        let mut blocks_map = std::collections::HashMap::with_capacity(total_blocks);
        for ((blocks, bytes), run) in runs.into_iter().zip(fetched) {
            let run = compact_bytes(run);
            for b in blocks {
                let range = index.block_range(b, blob_len);
                blocks_map.insert(
                    b,
                    run.slice(
                        (range.start - bytes.start) as usize..(range.end - bytes.start) as usize,
                    ),
                );
            }
        }
        Ok(Some(Admitted {
            value: blocks_map,
            _pending: pending,
        }))
    }

    /// Bulk-load an arbitrary ASCENDING list of dictionary blocks (ranged
    /// readers only; in-memory readers slice for free): the scattered-block
    /// sibling of [`Self::load_dict_block_span`], for resolving a top-k's
    /// winner ordinals whose blocks need not be consecutive. Runs of
    /// adjacent missing blocks coalesce into one ranged read each. Prefetch
    /// retains at most 8 MiB; remaining blocks use ordinary cached reads.
    fn load_dict_blocks(
        &self,
        index: &crate::dict_blocks::DictIndex,
        blocks: &[usize],
    ) -> Result<Option<std::collections::HashMap<usize, Bytes>>> {
        const SPAN_FETCH_MAX_BYTES: u64 = 8 * 1024 * 1024;
        const SPAN_CACHE_MAX_BLOCKS: usize = 512;
        let Some(BlobHandle::Ranged(ranged)) = self.dict_blocks_blob.as_ref() else {
            return Ok(None);
        };
        if blocks.is_empty() {
            return Ok(None);
        }
        let blob_len = self.dict_blocks_len()?;
        let mut runs: Vec<(std::ops::Range<usize>, std::ops::Range<u64>)> = Vec::new();
        let mut fetch_bytes = 0u64;
        {
            let cache = self.block_cache.lock();
            for &b in blocks {
                check_read_cancelled()?;
                if b >= index.block_count() || cache.0.contains_key(&(index.meta(b).0 as usize)) {
                    continue;
                }
                let range = index.block_range(b, blob_len);
                if range.end - range.start > SPAN_FETCH_MAX_BYTES.saturating_sub(fetch_bytes) {
                    break;
                }
                fetch_bytes += range.end - range.start;
                match runs.last_mut() {
                    Some((run_blocks, bytes))
                        if run_blocks.end == b
                            && range.end - bytes.start <= SPAN_FETCH_MAX_BYTES =>
                    {
                        run_blocks.end = b + 1;
                        bytes.end = range.end;
                    }
                    Some((run_blocks, _)) if run_blocks.contains(&b) => {}
                    _ => runs.push((b..b + 1, range)),
                }
            }
        }
        if runs.is_empty() {
            return Ok(None);
        }
        let ranges: Vec<std::ops::Range<u64>> = runs
            .iter()
            .map(|(_, bytes)| ranged.range.start + bytes.start..ranged.range.start + bytes.end)
            .collect();
        let fetched = crate::source::block_fetch_many(ranged.source.as_ref(), ranges)?;
        let total_blocks: usize = runs.iter().map(|(run_blocks, _)| run_blocks.len()).sum();
        let mut blocks_map = std::collections::HashMap::with_capacity(total_blocks);
        for ((run_blocks, bytes), run) in runs.into_iter().zip(fetched) {
            for b in run_blocks {
                let range = index.block_range(b, blob_len);
                blocks_map.insert(
                    b,
                    run.slice(
                        (range.start - bytes.start) as usize..(range.end - bytes.start) as usize,
                    ),
                );
            }
        }
        if blocks_map.len() <= SPAN_CACHE_MAX_BLOCKS {
            let mut cache = self.block_cache.lock();
            let result = blocks_map.drain().try_for_each(|(b, bytes)| {
                self.cache_dict_block(&mut cache, index.meta(b).0 as usize, bytes)
                    .map(drop)
            });
            drop(cache);
            self.memory.notify();
            result?;
        }
        Ok(Some(blocks_map))
    }

    /// First ordinal whose dictionary key is `>= key` (`term_count` when
    /// every key is smaller). A resident-index probe plus at most one block
    /// load.
    fn ordinal_lower_bound(
        &self,
        index: &crate::dict_blocks::DictIndex,
        key: &[u8],
    ) -> Result<u64> {
        if self.term_count == 0 {
            return Ok(0);
        }
        let bounds = index.field_blocks();
        let Some(b) = index.predecessor_block(key)? else {
            return Ok(index.meta(bounds.start).1);
        };
        if b < bounds.start {
            return Ok(index.meta(bounds.start).1);
        }
        if b >= bounds.end {
            let last = bounds.end - 1;
            return Ok(index.meta(last).1 + index.block_key_count(last, self.term_count));
        }
        let block = self.dict_block(index, b)?;
        let pos = crate::dict_blocks::block_lower_bound(&block, key)?;
        Ok(index.meta(b).1 + pos as u64)
    }

    /// The (at most two) contiguous ordinal ranges holding `field_id`'s RAW
    /// STRING value terms: values sorting below the numeric tag byte, and
    /// values above the tagged numeric/bool sub-range. Mirrors the per-key
    /// `is_numeric_value_token` classification of the dictionary walk —
    /// including its documented residual (a string value whose first byte
    /// IS the tag classifies as numeric on both paths).
    fn string_value_ordinal_ranges(&self, field_id: u16) -> Result<[std::ops::Range<u64>; 2]> {
        if self.term_count == 0 {
            return Ok([0..0, 0..0]);
        }
        if let Some(v2) = &self.vxi_v2 {
            let (lower, upper) = Self::v2_field_range(field_id);
            let field_start = v2.ordinal_lower_bound(&lower)?;
            let field_end = v2.ordinal_lower_bound(&upper)?;
            let (num_lower, num_upper) =
                Self::v2_prefix_range(field_id, &[crate::numeric::NUMERIC_TERM_TAG]);
            let num_start = v2
                .ordinal_lower_bound(&num_lower)?
                .clamp(field_start, field_end);
            let num_end = v2
                .ordinal_lower_bound(&num_upper)?
                .clamp(field_start, field_end);
            return Ok([field_start..num_start, num_end..field_end]);
        }
        let index = self.field_index(field_id)?;
        let (lower, upper) = Self::v2_field_range(field_id);
        let index: &crate::dict_blocks::DictIndex = &index;
        let field_start = self.ordinal_lower_bound(index, &lower)?;
        let field_end = self.ordinal_lower_bound(index, &upper)?;
        let (num_lower, num_upper) =
            Self::v2_prefix_range(field_id, &[crate::numeric::NUMERIC_TERM_TAG]);
        let num_start = self
            .ordinal_lower_bound(index, &num_lower)?
            .clamp(field_start, field_end);
        let num_end = self
            .ordinal_lower_bound(index, &num_upper)?
            .clamp(field_start, field_end);
        Ok([field_start..num_start, num_end..field_end])
    }

    /// Resolve the dictionary keys of ASCENDING `ordinals`. Blocks are
    /// binary-searched from the resident index, missing ones batch-fetched
    /// in one round trip ([`Self::load_dict_blocks`]), and each touched
    /// block is positionally scanned once. Cost is proportional to the
    /// number of DISTINCT blocks touched, never to the field's
    /// full dictionary span — the whole point of resolving only a top-k's
    /// winners (#29).
    fn keys_for_ordinals(
        &self,
        field_id: u16,
        ordinals: &[u64],
        max_bytes: Option<usize>,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        if ordinals.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.keys_for_ordinals(ordinals, max_bytes);
        }
        debug_assert!(ordinals.windows(2).all(|w| w[0] < w[1]));
        let index = self.field_index(field_id)?;
        let index: &crate::dict_blocks::DictIndex = &index;
        let block_count = index.block_count();
        // block of each ordinal: last block whose first_ordinal <= ordinal
        let block_of = |ordinal: u64| -> usize {
            let mut lo = 0usize;
            let mut hi = block_count; // invariant: meta(lo..).1 <= ordinal < meta(hi..).1
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if index.meta(mid).1 <= ordinal {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            lo
        };
        let blocks: Vec<(usize, std::ops::Range<usize>)> = {
            // group the ascending ordinals by their block
            let mut groups: Vec<(usize, std::ops::Range<usize>)> = Vec::new();
            for (i, &ordinal) in ordinals.iter().enumerate() {
                let b = block_of(ordinal);
                match groups.last_mut() {
                    Some((gb, span)) if *gb == b => span.end = i + 1,
                    _ => groups.push((b, i..i + 1)),
                }
            }
            groups
        };
        let block_ids: Vec<usize> = blocks.iter().map(|(b, _)| *b).collect();
        let prefetched = self.load_dict_blocks(index, &block_ids)?;
        let mut keys: Vec<Vec<u8>> = Vec::with_capacity(ordinals.len());
        let mut key_bytes = keys.capacity() * std::mem::size_of::<Vec<u8>>();
        if max_bytes.is_some_and(|limit| key_bytes > limit) {
            return Ok(None);
        }
        for (b, span) in blocks {
            check_read_cancelled()?;
            let block = match prefetched.as_ref().and_then(|m| m.get(&b)) {
                Some(bytes) => bytes.clone(),
                None => self.dict_block(index, b)?,
            };
            let first_ordinal = index.meta(b).1;
            let wanted = &ordinals[span];
            let mut next = 0usize;
            let mut over_budget = false;
            crate::dict_blocks::block_scan(&block, |pos, key| {
                while next < wanted.len() && first_ordinal + pos as u64 == wanted[next] {
                    if max_bytes.is_some_and(|limit| key.len() > limit.saturating_sub(key_bytes)) {
                        over_budget = true;
                        return false;
                    }
                    key_bytes += key.len();
                    keys.push(key.to_vec());
                    next += 1;
                }
                next < wanted.len()
            })?;
            if over_budget {
                return Ok(None);
            }
            if next != wanted.len() {
                return Err(VixError::Malformed(format!(
                    "dictionary block {b} ended before resolving {} of {} ordinals",
                    wanted.len() - next,
                    wanted.len()
                )));
            }
        }
        Ok(Some(keys))
    }

    /// Walk dictionary keys, apply `matches` to the token part, and collect
    /// ordinals. Key markers and tagged numeric/bool terms are skipped.
    /// The tagged terms
    /// are excluded because every caller is a string-shaped scan
    /// (`Contains`/`Regex`/`Fuzzy` over raw values and fts tokens): a
    /// substring/pattern hit inside a canonical number text is not a string
    /// match (the scan-side `json_get_str` projection maps those rows to
    /// NULL). Numeric probes are exact lookups built via
    /// [`crate::numeric::numeric_value_token`] and never come through here.
    /// Explicit scopes walk only the selected field ranges.
    fn scan_all_tokens(
        &self,
        field_filter: Option<u16>,
        scope: Option<&[u16]>,
        mut matches: impl FnMut(&[u8]) -> bool,
    ) -> Result<Admitted<Vec<u64>>> {
        let mut ordinals = self.query_vec(0)?;
        let named = field_filter.map(|fid| [fid]);
        if let Some(fields) = named.as_ref().map(|fids| fids.as_slice()).or(scope) {
            for &fid in fields {
                check_read_cancelled()?;
                let (lower, upper) = Self::v2_field_range(fid);
                let mut failure = None;
                self.scan_key_range(&lower, Some((&upper, false)), |key, ordinal| {
                    if let Some((token, _)) = split_key(key)
                        && !is_numeric_value_token(token)
                        && matches(token)
                        && let Err(error) = ordinals.push(ordinal)
                    {
                        failure = Some(error);
                    }
                    failure.is_none()
                })?;
                if let Some(error) = failure {
                    return Err(error);
                }
            }
            check_read_cancelled()?;
            return Ok(ordinals);
        }
        if self.term_count == 0 {
            return Ok(ordinals);
        }
        if let Some(v2) = &self.vxi_v2 {
            let mut failure = None;
            v2.scan_key_range(&[], None, |key, ordinal| {
                if let Some((token, field_id)) = split_key(key)
                    && field_id != KEY_FIELD_ID
                    && !is_numeric_value_token(token)
                    && matches(token)
                    && let Err(error) = ordinals.push(ordinal)
                {
                    failure = Some(error);
                }
                failure.is_none()
            })?;
            if let Some(error) = failure {
                return Err(error);
            }
            check_read_cancelled()?;
            return Ok(ordinals);
        }
        let index = self.dict_index()?;
        let all = self.dict_blocks_all()?;
        let blob_len = all.len() as u64;
        for b in 0..index.block_count() {
            check_read_cancelled()?;
            let range = index.block_range(b, blob_len);
            let block = &all[range.start as usize..range.end as usize];
            let first_ordinal = index.meta(b).1;
            let mut failure = None;
            crate::dict_blocks::block_scan(block, |pos, key| {
                if let Some((token, field_id)) = split_key(key)
                    && field_id != KEY_FIELD_ID
                    && !is_numeric_value_token(token)
                    && matches(token)
                    && let Err(error) = ordinals.push(first_ordinal + pos as u64)
                {
                    failure = Some(error);
                }
                failure.is_none()
            })?;
            if let Some(error) = failure {
                return Err(error);
            }
        }
        check_read_cancelled()?;
        Ok(ordinals)
    }

    /// Point-read the postings of the given ordinals and union them into a
    /// per-document bitmap. Dense-elided terms (`doc_count == row_count`,
    /// empty blob) short-circuit to the all-ones bitmap.
    fn postings_union(&self, ordinals: Vec<u64>) -> Result<BooleanBuffer> {
        self.postings_union_inner(ordinals, true)
    }

    /// A fused OR cannot let one leaf's dense term hide another leaf's
    /// malformed postings. Validate all selected records before returning
    /// its all-ones bitmap. Ordinary per-leaf unions keep their shortcut.
    fn postings_union_inner(
        &self,
        mut ordinals: Vec<u64>,
        allow_dense_shortcut: bool,
    ) -> Result<BooleanBuffer> {
        check_read_cancelled()?;
        #[cfg(test)]
        contains_any_tests::postings_union();
        let len = self.row_count as usize;
        if ordinals.is_empty() {
            return Ok(BooleanBuffer::new_unset(len));
        }
        for &ordinal in &ordinals {
            if ordinal >= self.term_count {
                return Err(VixError::OrdinalOutOfRange {
                    ordinal,
                    term_count: self.term_count,
                });
            }
        }
        if let Some(v2) = &self.vxi_v2 {
            ordinals.sort_unstable();
            ordinals.dedup();
            return v2.postings_union_into(&ordinals, allow_dense_shortcut);
        }
        let mut builder = BooleanBufferBuilder::new(len);
        builder.append_n(len, false);
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        ordinals.sort_unstable();
        ordinals.dedup();
        let expected_rows = ordinals.len();

        let _scope = self.memory.enter();
        let batches = scan_blob(
            terms_blob,
            Some(&["doc_count", "postings"]),
            RowSelection::Indices(ordinals),
        )?;
        let mut seen_rows = 0usize;
        let mut saw_dense = false;
        // pass 1: validate every cell and collect the out-of-row pointer
        // windows so their records resolve in ONE batched round trip
        // instead of a point fetch per term (#27); a dense-elided term
        // short-circuits the whole union to all-ones with zero record IO
        let mut pointer_windows: Vec<(u64, u64)> = Vec::new();
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                if doc_count > self.row_count {
                    return Err(VixError::Malformed(format!(
                        "doc_count {doc_count} exceeds row_count {}",
                        self.row_count
                    )));
                }
                let blob = postings.value(row);
                if blob.is_empty() && doc_count > 0 {
                    if doc_count == self.row_count {
                        // Dense elision: the term is in every doc; the
                        // all-ones bitmap is synthesized below.
                        saw_dense = true;
                        continue;
                    }
                    return Err(VixError::Malformed(format!(
                        "empty postings blob for a term with doc_count {doc_count} != \
                         row_count {} (not dense-elided, so corrupt)",
                        self.row_count
                    )));
                }
                // out-of-row postings: the threshold — never the cell bytes
                // — selects the pointer
                if (!saw_dense || !allow_dense_shortcut) && self.plist_pointer_cell(doc_count, blob)
                {
                    pointer_windows.push(self.plist_pointer_window(blob)?);
                }
            }
            seen_rows += batch.num_rows();
        }
        if seen_rows != expected_rows {
            return Err(VixError::Malformed(format!(
                "terms point read returned {seen_rows} rows, expected {expected_rows}"
            )));
        }
        if saw_dense && allow_dense_shortcut {
            return Ok(BooleanBuffer::new_set(len));
        }
        let records = self.plist_records_batch(&pointer_windows)?;
        let mut records = records.iter();
        // pass 2: decode inline cells and the pre-fetched records
        for batch in &batches {
            check_read_cancelled()?;
            let doc_counts = column_u64(batch, "doc_count")?;
            let postings = column_binary(batch, "postings")?;
            for (row, &doc_count) in doc_counts.iter().enumerate() {
                let cell = postings.value(row);
                if cell.is_empty() {
                    // Zero-count or dense-elided (validated in pass 1).
                    continue;
                }
                let blob = if self.plist_pointer_cell(doc_count, cell) {
                    postings::record_blob(
                        records.next().expect("windows collected in pass 1 order"),
                    )?
                } else {
                    cell
                };
                let mut decoded = 0usize;
                postings::decode_each(
                    blob,
                    doc_count as usize,
                    #[inline(always)]
                    |doc| {
                        if decoded % 4096 == 0 {
                            check_read_cancelled()?;
                        }
                        decoded += 1;
                        if u64::from(doc) >= self.row_count {
                            return Err(VixError::Malformed(format!(
                                "postings doc id {doc} out of range (row_count {})",
                                self.row_count
                            )));
                        }
                        builder.set_bit(doc as usize, true);
                        Ok(())
                    },
                )?;
            }
        }
        if saw_dense {
            Ok(BooleanBuffer::new_set(len))
        } else {
            Ok(builder.finish())
        }
    }

    /// The union of every leaf of an OR point run (`f = a OR f = b ..`, an
    /// IN list, a run of tokens) read once per file: the terms rows of all
    /// leaves and their out-of-row records in waves bounded by
    /// [`POINT_RUN_WAVE_MAX_BYTES`], where the per-leaf loop pays a scan and
    /// a plist round trip per present value. The bitmap equals the per-leaf
    /// union.
    ///
    /// Memory: inline cells are decoded as their batch arrives and nothing
    /// is retained; every wave is optional growth, reserved in the reader
    /// memory before it is fetched.
    ///
    /// `Ok(None)` declines, and the caller evaluates leaf by leaf exactly as
    /// before: nothing to merge (fewer than two leaves matched a term), an
    /// ordinal the per-leaf evaluation rejects, a terms layout that cannot
    /// be planned, a wave the reader memory does not admit, or malformed
    /// data. The last is deliberate, not a swallowed failure: the per-leaf
    /// evaluation re-reads the same cells and reports the corruption
    /// itself, except for the cells of a leaf that also holds a
    /// dense-elided term, which it never decodes — the merged read must not
    /// fail a file that evaluates today.
    fn union_point_run(&self, leaves: &[Admitted<Vec<u64>>]) -> Result<Option<BooleanBuffer>> {
        match self.union_point_run_checked(leaves) {
            Err(VixError::Malformed(reason)) => {
                log::debug!("vix: merged OR point run declined ({reason}); evaluating per leaf");
                Ok(None)
            }
            result => result,
        }
    }

    fn union_point_run_checked(
        &self,
        leaves: &[Admitted<Vec<u64>>],
    ) -> Result<Option<BooleanBuffer>> {
        /// Same policy as the AND intersection's terms read: merge a
        /// touched chunk's adjacent `doc_count` + `postings` segments and
        /// nothing else, so the scan fetches the touched chunks' bytes —
        /// what the per-leaf scans read in total — not the chunks between.
        const TERMS_POINT_GAP_BYTES: u64 = 16 * 1024;

        check_read_cancelled()?;
        let wave_max = self.point_run_wave_max_bytes;
        if wave_max == 0 || leaves.iter().filter(|leaf| !leaf.value.is_empty()).count() < 2 {
            return Ok(None);
        }
        let mut union = self.query_vec::<u64>(leaves.iter().map(|leaf| leaf.value.len()).sum())?;
        for leaf in leaves {
            for &ordinal in &leaf.value {
                if ordinal >= self.term_count {
                    return Ok(None);
                }
                union.value.push(ordinal);
            }
        }
        union.value.sort_unstable();
        union.value.dedup();
        if let Some(v2) = &self.vxi_v2 {
            let bm = v2.postings_union_into(&union.value, false)?;
            return Ok(Some(bm));
        }
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;

        // What each scan of a ranged terms table will fetch is known from
        // its layout before anything is read. A resident table is scanned at
        // once: nothing is fetched.
        let chunks = match terms_blob {
            BlobHandle::Ranged(_) => {
                let Some(chunks) = self.terms_point_chunks(terms_blob, &union.value)? else {
                    return Ok(None);
                };
                Some(chunks)
            }
            BlobHandle::Mem(_) => None,
        };

        let len = self.row_count as usize;
        let mut builder = BooleanBufferBuilder::new(len);
        builder.append_n(len, false);
        // (position in `union`, doc_count, plist window) per out-of-row cell
        let mut pointers = self.query_vec::<(usize, u64, Range<u64>)>(0)?;
        // positions in `union` of the dense-elided cells, ascending
        let mut dense = self.query_vec::<usize>(0)?;
        let declined = || {
            log::debug!(
                "vix: merged OR point run not admitted by reader memory; evaluating per leaf"
            );
            Ok(None)
        };
        let mut seen = 0usize;
        let mut chunk = 0usize;
        while seen < union.value.len() {
            check_read_cancelled()?;
            let mut end = union.value.len();
            let mut wave = None;
            if let Some(chunks) = &chunks {
                let Some(first) = chunks.value.get(chunk) else {
                    return Err(VixError::Malformed(
                        "terms chunk plan ends before its ordinals".to_string(),
                    ));
                };
                // what the scan fetches: the segments of its chunks and the
                // gaps its reads bridge between neighbouring chunks
                let mut planned = first.bytes;
                let mut reach = first.span.end;
                let mut last = chunk + 1;
                while let Some(next) = chunks.value.get(last) {
                    let gap = next.span.start.saturating_sub(reach);
                    let grown = planned
                        .saturating_add(next.bytes)
                        .saturating_add(if gap <= TERMS_POINT_GAP_BYTES { gap } else { 0 });
                    if grown > wave_max {
                        break;
                    }
                    planned = grown;
                    reach = reach.max(next.span.end);
                    last += 1;
                }
                // the fetched segments and the cells decoded from them
                let Some(reserved) = self.memory.try_reserve(
                    usize::try_from(planned.saturating_mul(2)).unwrap_or(usize::MAX),
                )?
                else {
                    return declined();
                };
                wave = Some(reserved);
                end = chunks.value[last - 1].end;
                chunk = last;
            }
            let _selection = self
                .memory
                .reserve((end - seen).saturating_mul(std::mem::size_of::<u64>()))?;
            let _scope = self.memory.enter();
            // Inline cells decode as their batch arrives and the batch is
            // dropped: the scan retains no postings.
            crate::source::with_coalesce_distance(TERMS_POINT_GAP_BYTES, || {
                scan_blob_streaming(
                    terms_blob,
                    Some(&["doc_count", "postings"]),
                    RowSelection::Indices(union.value[seen..end].to_vec()),
                    None,
                    None,
                    0,
                    &mut |batch| {
                        check_read_cancelled()?;
                        let doc_counts = column_u64(&batch, "doc_count")?;
                        let postings = column_binary(&batch, "postings")?;
                        for (row, &doc_count) in doc_counts.iter().enumerate() {
                            if doc_count > self.row_count {
                                return Err(VixError::Malformed(format!(
                                    "doc_count {doc_count} exceeds row_count {}",
                                    self.row_count
                                )));
                            }
                            let cell = postings.value(row);
                            if cell.is_empty() {
                                if doc_count == 0 {
                                    continue;
                                }
                                if doc_count != self.row_count {
                                    return Err(VixError::Malformed(format!(
                                        "empty postings blob for a term with doc_count \
                                         {doc_count} != row_count {} (not dense-elided, so \
                                         corrupt)",
                                        self.row_count
                                    )));
                                }
                                dense.push(seen + row)?;
                            } else if self.plist_pointer_cell(doc_count, cell) {
                                let (offset, end) = self.plist_pointer_window(cell)?;
                                pointers.push((seen + row, doc_count, offset..end))?;
                            } else {
                                self.decode_postings_into(cell, doc_count, &mut builder)?;
                            }
                        }
                        seen += batch.num_rows();
                        Ok(())
                    },
                )
            })?;
            if seen != end {
                return Err(VixError::Malformed(format!(
                    "terms point read returned rows up to {seen}, expected {end}"
                )));
            }
            drop(wave);
        }

        if !dense.value.is_empty() {
            // A leaf holding a dense-elided term is all-ones by itself: the
            // per-leaf evaluation reads none of its records. Every other
            // leaf is still read and validated — a dense leaf must not hide
            // another leaf's malformed postings.
            let position = |ordinal: &u64| {
                union
                    .value
                    .binary_search(ordinal)
                    .expect("leaf ordinal is in the union")
            };
            let mut needed = self.query_vec::<bool>(union.value.len())?;
            needed.value.resize(union.value.len(), false);
            for leaf in leaves {
                check_read_cancelled()?;
                let is_dense = leaf
                    .value
                    .iter()
                    .any(|ordinal| dense.value.binary_search(&position(ordinal)).is_ok());
                if !is_dense {
                    for ordinal in &leaf.value {
                        needed.value[position(ordinal)] = true;
                    }
                }
            }
            pointers.value.retain(|(index, ..)| needed.value[*index]);
        }

        // An in-memory plist blob hands out slices of resident bytes:
        // nothing is fetched or held, so nothing is bounded or reserved.
        let ranged = matches!(self.plist_blob, Some(BlobHandle::Ranged(_)));
        // Offset order: the neighbours of one wave share physical reads.
        pointers
            .value
            .sort_unstable_by_key(|(_, _, window)| (window.start, window.end));
        let mut windows = self.query_vec::<Range<u64>>(0)?;
        let mut next = 0;
        while next < pointers.value.len() {
            check_read_cancelled()?;
            let (_, _, first) = &pointers.value[next];
            // what the wave may hold: its records and the gaps a coalescing
            // backend bridges between them
            let mut planned = first.end - first.start;
            let mut reach = first.end;
            let mut end = next + 1;
            while end < pointers.value.len() {
                let (_, _, window) = &pointers.value[end];
                let gap = window.start.saturating_sub(reach);
                let grown = planned
                    .saturating_add(window.end - window.start)
                    .saturating_add(if gap <= POINT_RUN_PLIST_GAP_BYTES {
                        gap
                    } else {
                        0
                    });
                if ranged && grown > wave_max {
                    break;
                }
                planned = grown;
                reach = reach.max(window.end);
                end += 1;
            }
            // reserved before the wave is fetched, released once it is
            // decoded
            let mut wave = None;
            if ranged {
                let Some(reserved) = self
                    .memory
                    .try_reserve(usize::try_from(planned).unwrap_or(usize::MAX))?
                else {
                    return declined();
                };
                wave = Some(reserved);
            }
            windows.value.clear();
            for (_, _, window) in &pointers.value[next..end] {
                windows.push(window.clone())?;
            }
            let records = self.plist_windows_batch(&windows.value, POINT_RUN_PLIST_GAP_BYTES)?;
            for ((_, doc_count, _), record) in pointers.value[next..end].iter().zip(&records) {
                self.decode_postings_into(
                    postings::record_blob(record)?,
                    *doc_count,
                    &mut builder,
                )?;
            }
            drop(records);
            drop(wave);
            next = end;
        }
        if dense.value.is_empty() {
            Ok(Some(builder.finish()))
        } else {
            Ok(Some(BooleanBuffer::new_set(len)))
        }
    }

    /// The chunks of the terms table holding `ordinals` (sorted, distinct),
    /// in row order, from the layout alone — footer metadata, no data read.
    /// `None` when the layout cannot be mapped.
    fn terms_point_chunks(
        &self,
        terms_blob: &BlobHandle,
        ordinals: &[u64],
    ) -> Result<Option<Admitted<Vec<PointRunChunk>>>> {
        /// The layout walk tests every chunk against every span, so a long
        /// run is covered by this many spans of consecutive ordinals; the
        /// walk then also maps the untouched chunks inside a span, which
        /// are skipped below.
        const MAX_SPANS: usize = 256;
        let per_span = ordinals.len().div_ceil(MAX_SPANS).max(1);
        let mut spans = self.query_vec::<Range<u64>>(ordinals.len().div_ceil(per_span))?;
        for group in ordinals.chunks(per_span) {
            spans
                .value
                .push(group[0]..group[group.len() - 1].saturating_add(1));
        }
        let mut chunks = self.query_vec::<PointRunChunk>(0)?;
        for (pass, column) in ["postings", "doc_count"].into_iter().enumerate() {
            let leaves = {
                let _scope = self.memory.enter();
                crate::container::blob_column_leaves(terms_blob, column, Some(&spans.value))?
            };
            let Some(leaves) = leaves else {
                return Ok(None);
            };
            let mut leaf = 0;
            let mut next = 0;
            let mut chunk = 0;
            while next < ordinals.len() {
                check_read_cancelled()?;
                while leaves
                    .get(leaf)
                    .is_some_and(|candidate| candidate.rows.end <= ordinals[next])
                {
                    leaf += 1;
                }
                let Some(rows) = leaves
                    .get(leaf)
                    .filter(|candidate| candidate.rows.start <= ordinals[next])
                    .map(|candidate| candidate.rows.clone())
                else {
                    return Ok(None);
                };
                // a chunk stored as several segments is several leaves
                let mut bytes = 0u64;
                let mut span = leaves[leaf].bytes.clone();
                while let Some(segment) = leaves.get(leaf).filter(|segment| segment.rows == rows) {
                    bytes = bytes.saturating_add(segment.bytes.end - segment.bytes.start);
                    span = span.start.min(segment.bytes.start)..span.end.max(segment.bytes.end);
                    leaf += 1;
                }
                next += ordinals[next..].partition_point(|&ordinal| ordinal < rows.end);
                if pass == 0 {
                    chunks.push(PointRunChunk {
                        end: next,
                        bytes,
                        span,
                    })?;
                    continue;
                }
                // the two columns of the table share their chunk boundaries
                match chunks.value.get_mut(chunk) {
                    Some(known) if known.end == next => {
                        known.bytes = known.bytes.saturating_add(bytes);
                        known.span = known.span.start.min(span.start)..known.span.end.max(span.end);
                    }
                    _ => return Ok(None),
                }
                chunk += 1;
            }
            if pass == 1 && chunk != chunks.value.len() {
                return Ok(None);
            }
        }
        Ok(Some(chunks))
    }

    /// Count projection over the native streaming scan, with a scan-local
    /// no-gap IO policy so interleaved postings never become coalesced gaps.
    fn scan_doc_count_batches(
        &self,
        selection: RowSelection,
        visitor: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        check_read_cancelled()?;
        if let Some(v2) = &self.vxi_v2 {
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![Field::new(
                "doc_count",
                DataType::UInt32,
                false,
            )]));
            match selection {
                RowSelection::All => {
                    v2.scan_doc_count_range(0..self.term_count, |slice| {
                        let arr = arrow::array::UInt32Array::from(slice.to_vec());
                        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                            .map_err(|e| VixError::Malformed(format!("v2 doc_count batch: {e}")))?;
                        visitor(batch)
                    })?;
                }
                RowSelection::Range(range) => {
                    v2.scan_doc_count_range(range, |slice| {
                        let arr = arrow::array::UInt32Array::from(slice.to_vec());
                        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                            .map_err(|e| VixError::Malformed(format!("v2 doc_count batch: {e}")))?;
                        visitor(batch)
                    })?;
                }
                RowSelection::Indices(indices) => {
                    let counts = v2.read_doc_counts(&indices)?;
                    let vals: Vec<u32> = counts.into_iter().map(|c| c as u32).collect();
                    let arr = arrow::array::UInt32Array::from(vals);
                    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)])
                        .map_err(|e| VixError::Malformed(format!("v2 doc_count batch: {e}")))?;
                    visitor(batch)?;
                }
                RowSelection::Vortex(_) | RowSelection::VortexRange(..) => {
                    return Err(VixError::UnsupportedFormat(
                        "vxi_v2 scan_doc_count_batches does not accept Vortex selections".into(),
                    ));
                }
            }
            return Ok(());
        }
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        crate::source::with_exact_range_reads(|| {
            scan_blob_streaming(
                terms_blob,
                Some(&["doc_count"]),
                selection,
                None,
                None,
                0,
                visitor,
            )
        })
    }

    /// Read the `doc_count` column of a single ordinal (count fast path).
    fn read_doc_count(&self, ordinal: u64) -> Result<u64> {
        let counts = self.read_doc_counts(&[ordinal])?;
        Ok(counts[0])
    }

    /// Point-read the `doc_count` column of the given ordinals, which must
    /// be ascending and unique; the counts come back positionally.
    fn read_doc_counts(&self, ordinals: &[u64]) -> Result<Vec<u64>> {
        for &ordinal in ordinals {
            if ordinal >= self.term_count {
                return Err(VixError::OrdinalOutOfRange {
                    ordinal,
                    term_count: self.term_count,
                });
            }
        }
        if let Some(v2) = &self.vxi_v2 {
            return v2.read_doc_counts(ordinals);
        }
        let mut counts = Vec::with_capacity(ordinals.len());
        self.scan_doc_count_batches(RowSelection::Indices(ordinals.to_vec()), &mut |batch| {
            check_read_cancelled()?;
            counts.extend(column_u64(&batch, "doc_count")?);
            Ok(())
        })?;
        if counts.len() != ordinals.len() {
            return Err(VixError::Malformed(format!(
                "doc_count point read returned {} rows, expected {}",
                counts.len(),
                ordinals.len()
            )));
        }
        Ok(counts)
    }

    fn timestamp_range_inner(&self, min_micros: i64, max_micros: i64) -> Result<BooleanBuffer> {
        let len = self.row_count as usize;
        if len == 0 {
            return Ok(BooleanBuffer::new_unset(0));
        }
        if let Some(chunks) = self.zone_map.as_deref() {
            return self.timestamp_range_zoned(chunks, min_micros, max_micros);
        }
        let column = self.read_column_inner(TIMESTAMP_COL_NAME)?;
        let values = timestamps_as_i64(&column)?;
        let mut builder = BooleanBufferBuilder::new(len);
        builder.append_n(len, false);
        for row in 0..len {
            if row % 4096 == 0 {
                check_read_cancelled()?;
            }
            if values.is_valid(row) {
                let ts = values.value(row);
                if ts >= min_micros && ts < max_micros {
                    builder.set_bit(row, true);
                }
            }
        }
        Ok(builder.finish())
    }

    /// Zone-map [`Self::timestamp_range_inner`]: chunks fully inside
    /// `[min_micros, max_micros)` set their whole row range without decoding,
    /// chunks fully outside contribute nothing (also no decode), and only the
    /// boundary chunks (a range edge cuts through them) have their
    /// `_timestamp` decoded — for those rows only, matching the decode path's
    /// inclusive-start/exclusive-end rule exactly. A row selection over the
    /// boundary rows makes vortex fetch/decode just those chunks.
    fn timestamp_range_zoned(
        &self,
        chunks: &[ZoneChunk],
        min_micros: i64,
        max_micros: i64,
    ) -> Result<BooleanBuffer> {
        let len = self.row_count as usize;
        let mut builder = BooleanBufferBuilder::new(len);
        builder.append_n(len, false);
        let mut boundary: Vec<u64> = Vec::new();
        for chunk in chunks {
            check_read_cancelled()?;
            // fully outside the range: every row stays unset
            if chunk.ts_max < min_micros || chunk.ts_min >= max_micros {
                continue;
            }
            // fully inside [min, max): set the whole contiguous row range
            if chunk.ts_min >= min_micros && chunk.ts_max < max_micros {
                for row in chunk.row_offset..chunk.row_offset + chunk.row_count {
                    if row % 4096 == 0 {
                        check_read_cancelled()?;
                    }
                    builder.set_bit(row as usize, true);
                }
                continue;
            }
            // a range edge cuts through the chunk: decode its rows
            boundary.extend(chunk.row_offset..chunk.row_offset + chunk.row_count);
        }
        if !boundary.is_empty() {
            let column = self.read_docs_column_rows_inner(TIMESTAMP_COL_NAME, &boundary)?;
            let values = timestamps_as_i64(&column)?;
            // `read_docs_column_rows_inner` returns values in ascending row
            // order; `boundary` is already ascending and unique, so `values`
            // aligns with it positionally.
            for (i, &row) in boundary.iter().enumerate() {
                if i % 4096 == 0 {
                    check_read_cancelled()?;
                }
                if values.is_valid(i) {
                    let ts = values.value(i);
                    if ts >= min_micros && ts < max_micros {
                        builder.set_bit(row as usize, true);
                    }
                }
            }
        }
        Ok(builder.finish())
    }
}

pub(crate) fn schema_memory_size(schema: &SchemaRef) -> usize {
    std::mem::size_of::<arrow::datatypes::Schema>()
        + schema.fields().len() * std::mem::size_of::<Arc<Field>>()
        + schema
            .fields()
            .iter()
            .map(|field| field.size() + 2 * std::mem::size_of::<usize>())
            .sum::<usize>()
        + // Arrow 60 metadata is an Arc<BTreeMap>, not a HashMap. Charge a
        // full leaf plus child pointers per live entry, including a sparse root.
        schema.metadata().len() * (11 * std::mem::size_of::<(String, String)>()
            + 14 * std::mem::size_of::<usize>())
        + schema
            .metadata()
            .iter()
            .map(|(key, value)| key.capacity() + value.capacity())
            .sum::<usize>()
}

const MAX_VALUE_KEY_BYTES: usize = 8 * 1024 * 1024;
// Bytes' shared allocation bookkeeping, conservatively reserved per owner.
pub(crate) const RETAINED_BYTES_OVERHEAD: usize = 4 * std::mem::size_of::<usize>();

pub(crate) fn stats_memory_size(stats: &crate::stats::FileColumnStats) -> usize {
    // BTreeMap nodes reserve up to eleven entries; charging two entries per
    // live key covers occupancy and pointers without depending on internals.
    stats
        .columns
        .iter()
        .map(|(name, column)| {
            name.capacity()
                + column.tag.capacity()
                + 2 * (std::mem::size_of::<(String, crate::stats::ColumnChunkStats)>()
                    + 3 * std::mem::size_of::<usize>())
                + column.chunks.capacity()
                    * std::mem::size_of::<Option<crate::stats::ColumnChunkStat>>()
                + column
                    .chunks
                    .iter()
                    .flatten()
                    .map(|chunk| {
                        [&chunk.min, &chunk.max]
                            .into_iter()
                            .flatten()
                            .map(|value| match value {
                                crate::stats::StatValue::Str(value) => value.capacity(),
                                _ => 0,
                            })
                            .sum::<usize>()
                    })
                    .sum::<usize>()
        })
        .sum()
}

/// HashMap capacity is usable slots, not allocated buckets. Include control
/// bytes and the spare buckets required by its maximum 7/8 load factor.
/// Only a fresh/non-deleting table exposes all usable slots. For a deleting
/// table retain the allocation high-water: tombstones reduce `capacity()`
/// without deallocating buckets.
pub(crate) fn hash_table_bytes<T>(capacity: usize) -> usize {
    if capacity == 0 {
        0
    } else {
        (capacity * 8 / 7).next_power_of_two() * (std::mem::size_of::<T>() + 1) + 16
    }
}

/// Test-only shape of one dumped term: raw composite key, `doc_count`,
/// decoded doc-id set.
#[cfg(test)]
pub(crate) type DebugTerm = (Vec<u8>, u64, std::collections::BTreeSet<u32>);

#[cfg(test)]
impl VixReader {
    /// Test-only: the `terms` blob handle (read-plan tests open it directly).
    pub(crate) fn terms_blob_for_tests(&self) -> Option<&BlobHandle> {
        self.terms_blob.as_ref()
    }

    /// Test-only: the `docs` blob handle (retention tests inspect its
    /// footer state).
    pub(crate) fn docs_blob_for_tests(&self) -> &BlobHandle {
        &self.docs_blob
    }

    /// Test-only: every composite term of the file — raw key bytes,
    /// `doc_count` and the decoded doc-id set — in global ordinal order.
    /// The workhorse of extraction-parity assertions.
    pub(crate) fn debug_all_terms(&self) -> Result<Vec<DebugTerm>> {
        if let Some(v2) = &self.vxi_v2 {
            let mut terms = Vec::new();
            v2.for_each_term_raw(&mut |key, doc_count, ids| {
                terms.push((key.to_vec(), doc_count, ids.iter().copied().collect()));
                Ok(())
            })
            .map_err(|e| VixError::Malformed(format!("v2 debug_all_terms: {e:#}")))?;
            return Ok(terms);
        }
        let mut out = Vec::new();
        if self.term_count > 0 {
            let index = self.dict_index()?;
            let all = self.dict_blocks_all()?;
            let blob_len = all.len() as u64;
            for b in 0..index.block_count() {
                let range = index.block_range(b, blob_len);
                let first_ordinal = index.meta(b).1;
                crate::dict_blocks::block_scan(
                    &all[range.start as usize..range.end as usize],
                    |pos, key| {
                        out.push((key.to_vec(), first_ordinal + pos as u64));
                        true
                    },
                )?;
            }
        }
        out.sort_by_key(|(_, ordinal)| *ordinal);
        let mut terms = Vec::with_capacity(out.len());
        for (key, ordinal) in out {
            let doc_count = self.read_doc_count(ordinal)?;
            let bits = self.postings_union(vec![ordinal])?;
            let docs = bits
                .iter()
                .enumerate()
                .filter_map(|(doc, set)| set.then_some(doc as u32))
                .collect();
            terms.push((key, doc_count, docs));
        }
        Ok(terms)
    }

    /// Test-only: the raw postings-blob byte length of one composite term,
    /// `None` when the term does not exist. Pass
    /// [`KEY_FIELD_ID`](crate::query::KEY_FIELD_ID) to address key terms.
    /// Lets tests assert dense elision (length 0) directly.
    #[cfg(test)]
    pub(crate) fn debug_postings_len(&self, token: &[u8], field_id: u16) -> Result<Option<usize>> {
        let Some(ordinal) = self.lookup_exact(&self.composite(token, field_id))? else {
            return Ok(None);
        };
        if let Some(v2) = &self.vxi_v2 {
            return Ok(Some(v2.debug_postings_len_for_ordinal(ordinal)?));
        }
        let terms_blob = self
            .terms_blob
            .as_ref()
            .ok_or_else(|| VixError::Malformed("missing terms blob".to_string()))?;
        let _scope = self.memory.enter();
        let batches = scan_blob(
            terms_blob,
            Some(&["postings"]),
            RowSelection::Indices(vec![ordinal]),
        )?;
        let mut result = None;
        for batch in &batches {
            let postings = column_binary(batch, "postings")?;
            for row in 0..postings.len() {
                result = Some(postings.value(row).len());
            }
        }
        Ok(result)
    }

    /// Test-only: the documented metadata floor a FRESH reader is allowed
    /// to retain (see the budget test in `tests.rs` for the formula). A
    /// generous upper bound — it charges full key-set bucket bytes and
    /// every per-blob footer cell, plus slack for allocator headers — so
    /// `memory_size()` of a fresh reader must come in at or below it.
    pub(crate) fn debug_metadata_floor_for_tests(&self) -> usize {
        let mut floor = std::mem::size_of::<Self>();
        floor += self.fields.len() * std::mem::size_of::<FieldEntry>();
        floor += self.fields.iter().map(|f| f.name.len()).sum::<usize>();
        floor += self
            .sidecar_meta
            .as_ref()
            .map_or(0, |meta| meta.retained_bytes() + RETAINED_BYTES_OVERHEAD);
        floor += self.indexed_field_ids.len() * std::mem::size_of::<u16>();
        for set in [&self.partial_fields, &self.fts_fields] {
            floor += hash_table_bytes::<String>(set.capacity());
            floor += set.iter().map(String::capacity).sum::<usize>();
        }
        floor += hash_table_bytes::<(String, u64)>(self.oversize_skips.capacity());
        floor += self
            .oversize_skips
            .keys()
            .map(String::capacity)
            .sum::<usize>();
        floor += self.tokenizer.as_ref().map_or(0, String::capacity);
        floor += match &self.columns_source {
            ColumnsSource::Json(raw) => raw.capacity(),
            ColumnsSource::Absent | ColumnsSource::Flat(_) => 0,
        };
        if let Some(columns) = self.column_presence.get() {
            floor += columns.len() * std::mem::size_of::<(String, Option<u64>)>();
            floor += columns.iter().map(|(name, _)| name.len()).sum::<usize>();
        }
        floor += self
            .zone_map
            .as_ref()
            .map_or(0, |v| v.len() * std::mem::size_of::<ZoneChunk>());
        floor += self
            .row_regions
            .as_ref()
            .map_or(0, |v| v.len() * std::mem::size_of::<u64>());
        floor += self.dict_field_pages.as_ref().map_or(0, |p| {
            p.pages.capacity() * std::mem::size_of::<crate::dict_blocks::DictFieldPage>()
        });
        if let Some(v2) = &self.vxi_v2 {
            floor += v2.retained_bytes();
        }
        // per-field index map: empty at open, charge a bucket allowance for
        // the guard cell itself
        floor += std::mem::size_of::<
            parking_lot::Mutex<HashMap<u16, Arc<crate::dict_blocks::DictIndex>>>,
        >();
        floor += hash_table_bytes::<(u16, Arc<crate::dict_blocks::DictIndex>)>(0);
        // ranged blob footer-state cells (2 usize-class fields each) and
        // any retained tail window of a straddling blob
        let mut sources = std::collections::HashSet::new();
        for blob in [
            Some(&self.docs_blob),
            self.dict_blob.as_ref(),
            self.dict_blocks_blob.as_ref(),
            self.terms_blob.as_ref(),
            self.bloom_blob.as_ref(),
            self.plist_blob.as_ref(),
            self.stats_blob.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            match blob {
                BlobHandle::Mem(bytes) => {
                    floor += bytes.len() + RETAINED_BYTES_OVERHEAD;
                }
                BlobHandle::Ranged(blob) => {
                    floor += std::mem::size_of::<crate::source::RangedBlob>()
                        + 2 * std::mem::size_of::<usize>()
                        + std::mem::size_of::<std::sync::Arc<dyn crate::source::VixRangeSource>>();
                    if sources.insert(Arc::as_ptr(&blob.source) as *const () as usize) {
                        floor += blob.source.retained_bytes();
                    }
                }
            }
        }
        // ReaderMemory cell + guard cell + retained-tail bookkeeping slack
        floor += std::mem::size_of::<ReaderMemory>() + 8 * std::mem::size_of::<usize>();
        // allocator header slack for every retained allocation above
        floor += 512;
        floor
    }
}

/// Wrap a file-shaped (deterministic) failure with the
/// [`crate::bloom::UnbuildableFile`] marker: the file's own bytes are
/// inconsistent, so a retry over the same bytes can never succeed. Never
/// applied to fetch/IO failures — those stay retryable.
fn unbuildable(err: VixError) -> anyhow::Error {
    if matches!(err, VixError::Cancelled | VixError::Callback(_)) {
        return anyhow::Error::new(err);
    }
    anyhow::Error::new(err).context(crate::bloom::UnbuildableFile)
}

fn required_prop<'p>(
    properties: &'p std::collections::BTreeMap<String, String>,
    key: &str,
) -> Result<&'p str> {
    properties
        .get(key)
        .map(String::as_str)
        .ok_or_else(|| VixError::Malformed(format!("missing file property {key:?}")))
}

fn u64_prop(properties: &std::collections::BTreeMap<String, String>, key: &str) -> Result<u64> {
    let raw = required_prop(properties, key)?;
    raw.parse()
        .map_err(|_| VixError::Malformed(format!("property {key:?} is not an integer: {raw:?}")))
}

/// Extract and concatenate one column from scan result batches.
fn concat_single_column(batches: &[RecordBatch], name: &str) -> Result<ArrowArrayRef> {
    let mut arrays: Vec<ArrowArrayRef> = Vec::with_capacity(batches.len());
    for batch in batches {
        arrays.push(
            batch
                .column_by_name(name)
                .cloned()
                .ok_or_else(|| VixError::Malformed(format!("blob is missing column {name:?}")))?,
        );
    }
    let refs: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
    if refs.is_empty() {
        return Err(VixError::Malformed(format!(
            "column store returned no data for {name:?}"
        )));
    }
    Ok(arrow::compute::concat(&refs)?)
}

/// Cast a `_timestamp` column read to a non-owning `Int64Array` view (the
/// docs schema pins it to `i64`, but a merged/older file may store a
/// castable width).
fn timestamps_as_i64(column: &ArrowArrayRef) -> Result<Int64Array> {
    let column = cast(column, &DataType::Int64)
        .map_err(|e| VixError::Malformed(format!("_timestamp is not an i64 column: {e}")))?;
    Ok(column
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| VixError::Malformed("_timestamp is not an i64 column".to_string()))?
        .clone())
}

/// Parse the `zone_map` property (a JSON array of `[row_count, ts_min,
/// ts_max]` triples) into per-chunk [`ZoneChunk`]s with derived row offsets.
///
/// Returns `None` — falling the reader back to the full-decode path, always
/// correct — when the property is absent, or present but untrustworthy: a
/// non-positive count, `ts_min > ts_max`, or a total row count that does not
/// equal the file's `row_count` (a stale or corrupt table). A trustworthy but
/// empty table (`row_count == 0`) also yields `None`; the decode path already
/// returns the empty result for a zero-row file.
pub(crate) fn parse_zone_map(raw: Option<&str>, row_count: u64) -> Option<Vec<ZoneChunk>> {
    let raw = raw?;
    let entries: Vec<ZoneEntry> = match serde_json::from_str(raw) {
        Ok(entries) => entries,
        Err(e) => {
            log::warn!("vix: ignoring malformed zone_map property ({e}); using the decode path");
            return None;
        }
    };
    let mut chunks = Vec::with_capacity(entries.len());
    let mut offset: u64 = 0;
    for (count, ts_min, ts_max) in entries {
        if count == 0 || ts_min > ts_max {
            log::warn!("vix: ignoring inconsistent zone_map entry; using the decode path");
            return None;
        }
        chunks.push(ZoneChunk {
            row_offset: offset,
            row_count: count,
            ts_min,
            ts_max,
        });
        offset = offset.checked_add(count)?;
    }
    if offset != row_count || chunks.is_empty() {
        if offset != row_count {
            log::warn!(
                "vix: zone_map covers {offset} rows but the file has {row_count}; using the \
                 decode path"
            );
        }
        return None;
    }
    Some(chunks)
}

/// Validate the row-group directory — sorted, non-overlapping, contiguous
/// ordinal coverage of `0..term_count` — and derive each group's term count
/// from the consecutive `first_ordinal`s (the FSTs are not loaded here; each

/// Smallest byte string strictly greater than every string with `prefix`;
/// `None` when unbounded (empty or all-`0xFF` prefix).
fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut successor = prefix.to_vec();
    while let Some(last) = successor.last_mut() {
        if *last == 0xFF {
            successor.pop();
        } else {
            *last += 1;
            return Some(successor);
        }
    }
    None
}

/// Plain byte-substring search (empty needle matches everything) — pins the
/// memmem semantics the Contains scan's hoisted `Finder` relies on.
#[cfg(test)]
fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    memchr::memmem::find(haystack, needle).is_some()
}

/// The per-value predicate of a whole-field dictionary walk (`Contains`,
/// `Regex`), shared by the dictionary walk ([`VixReader::collect_ordinals`])
/// and the column verification ([`VixReader::verify_walk_leaf`]) so both
/// paths decide every value identically — a raw-value term IS the row's
/// whole column value.
enum WalkMatcher {
    /// One SIMD searcher for the whole scan, not a fresh scalar `windows()`
    /// pass per key.
    Contains(memchr::memmem::Finder<'static>),
    /// Case-insensitive: ASCII values (the norm) lowercase into the reused
    /// buffer — the old per-key `from_utf8_lossy` + `to_lowercase` allocated
    /// twice for EVERY dictionary key (32M allocs on a 16M-key field);
    /// Unicode values keep the exact old fold semantics.
    ContainsFolded {
        finder: memchr::memmem::Finder<'static>,
        needle: String,
        lowered: Vec<u8>,
    },
    Regex(Regex),
}

impl WalkMatcher {
    /// The matcher of a walking leaf; `None` for every other shape.
    fn new(leaf: &VixQuery) -> Result<Option<Self>> {
        Ok(Some(match leaf {
            VixQuery::Contains {
                needle,
                case_insensitive: false,
                ..
            } => Self::Contains(memchr::memmem::Finder::new(needle.as_slice()).into_owned()),
            VixQuery::Contains {
                needle,
                case_insensitive: true,
                ..
            } => {
                let needle = String::from_utf8_lossy(needle).to_lowercase();
                Self::ContainsFolded {
                    finder: memchr::memmem::Finder::new(needle.as_bytes()).into_owned(),
                    needle,
                    lowered: Vec::new(),
                }
            }
            VixQuery::Regex { pattern, .. } => Self::Regex(
                Regex::new(pattern)
                    .map_err(|e| VixError::InvalidQuery(format!("regex {pattern:?}: {e}")))?,
            ),
            _ => return Ok(None),
        }))
    }

    fn matches(&mut self, value: &[u8]) -> bool {
        match self {
            Self::Contains(finder) => finder.find(value).is_some(),
            Self::ContainsFolded {
                finder,
                needle,
                lowered,
            } => {
                if value.is_ascii() {
                    lowered.clear();
                    lowered.extend(value.iter().map(|b| b.to_ascii_lowercase()));
                    finder.find(lowered).is_some()
                } else {
                    String::from_utf8_lossy(value)
                        .to_lowercase()
                        .contains(needle.as_str())
                }
            }
            Self::Regex(regex) => automaton_matches(regex, value),
        }
    }
}

/// Run a [`tantivy_fst::Automaton`] over `input` (anchored full match).
fn automaton_matches<A: Automaton>(automaton: &A, input: &[u8]) -> bool {
    let mut state = automaton.start();
    for &byte in input {
        if !automaton.can_match(&state) {
            return false;
        }
        state = automaton.accept(&state, byte);
    }
    automaton.is_match(&state)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    use futures::{FutureExt, future::BoxFuture};

    use super::*;

    struct CountingPlistSource {
        data: Bytes,
        fetches: AtomicUsize,
        bytes: AtomicU64,
        batch_calls: AtomicUsize,
    }

    impl VixRangeSource for CountingPlistSource {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }

        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            self.bytes
                .fetch_add(range.end - range.start, Ordering::SeqCst);
            let result = if range.start <= range.end && range.end <= self.data.len() as u64 {
                Ok(self.data.slice(range.start as usize..range.end as usize))
            } else {
                Err(anyhow::anyhow!("test range {range:?} is out of bounds"))
            };
            async move { result }.boxed()
        }

        fn fetch_many(
            &self,
            ranges: Vec<Range<u64>>,
        ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
            self.batch_calls.fetch_add(1, Ordering::SeqCst);
            let futures: Vec<_> = ranges.into_iter().map(|range| self.fetch(range)).collect();
            async move {
                let mut out = Vec::with_capacity(futures.len());
                for future in futures {
                    out.push(future.await?);
                }
                Ok(out)
            }
            .boxed()
        }
    }

    struct RecordingSource {
        bytes: Bytes,
        reads: Mutex<Vec<Range<u64>>>,
    }
    impl VixRangeSource for RecordingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }
        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            // Match the production ladder's scalar -> batch boundary.
            let future = self.fetch_many(vec![range]);
            async move { Ok(future.await?.remove(0)) }.boxed()
        }
        fn fetch_many(
            &self,
            ranges: Vec<Range<u64>>,
        ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
            // Deliberately merge ALL gaps within each submitted batch.
            // Count IO must submit independent already-contiguous reads,
            // not rely on the downstream batch coalescer preserving gaps.
            let Some(start) = ranges.iter().map(|range| range.start).min() else {
                return futures::future::ready(Ok(Vec::new())).boxed();
            };
            let end = ranges.iter().map(|range| range.end).max().unwrap();
            self.reads.lock().push(start..end);
            let owner = self.bytes.slice(start as usize..end as usize);
            let bytes = ranges
                .iter()
                .map(|range| {
                    owner.slice((range.start - start) as usize..(range.end - start) as usize)
                })
                .collect();
            futures::future::ready(Ok(bytes)).boxed()
        }
    }
    use parking_lot::Mutex;

    #[test]
    fn field_pages_bound_unrelated_vocabulary_io_and_reject_corruption() {
        use arrow::datatypes::Schema;
        const ROWS: usize = 65_536;
        const VALUES: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("source", DataType::Utf8, false),
            Field::new("noise", DataType::Utf8, false),
        ]));
        let expected: FieldValueCounts = VALUES
            .iter()
            .enumerate()
            .map(|(i, value)| (value.as_bytes().to_vec(), ((ROWS + 5 - i) / 6) as u64))
            .collect();
        let mut count_bytes = Vec::new();
        for cardinality in [16, ROWS] {
            let noise: Vec<String> = (0..cardinality)
                .map(|i| {
                    format!(
                        "{:016x}-{:0240x}",
                        (i as u64).wrapping_mul(0x9e3779b97f4a7c15),
                        i
                    )
                })
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (0..ROWS).map(|i| (ROWS - i) as i64),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        (0..ROWS).map(|i| VALUES[i % 6]),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        (0..ROWS).map(|i| noise[i % cardinality].as_str()),
                    )),
                ],
            )
            .unwrap();
            let mut writer = crate::VixWriter::new(
                &schema,
                crate::VixWriterOptions {
                    postings_chunk_bytes: 4096,
                    encode_threads: 1,
                    ..Default::default()
                },
                false,
            );
            writer
                .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
                .unwrap();
            let (data, index) = writer.finish().unwrap();
            let data = Bytes::from(data);
            let index = Bytes::from(index.unwrap());
            let mut reader = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
            let directory = reader.dict_field_pages.clone().unwrap();
            let dict_bytes = reader.dict_blob.as_ref().unwrap().bytes().unwrap();
            let full = crate::dict_blocks::DictIndex::parse(&dict_bytes).unwrap();
            let queried = [reader.field_id("source").unwrap(), KEY_FIELD_ID];
            let interval = crate::dict_blocks::INDEX_RESTART_INTERVAL as u64;
            let restart_base =
                dict_bytes.len() as u64 - 4 - directory.block_count.div_ceil(interval) * 4;
            let mut allowed_directory =
                vec![0..8, dict_bytes.len() as u64 - 4..dict_bytes.len() as u64];
            let mut allowed_blocks = Vec::new();
            for fid in queried {
                let page = directory
                    .pages
                    .iter()
                    .find(|page| page.field_id == fid)
                    .unwrap();
                let first = page.first_block / interval * interval;
                let end = (page.block_end.div_ceil(interval) * interval).min(directory.block_count);
                allowed_directory.extend([
                    8 + first.saturating_sub(1) * 16
                        ..8 + (end + u64::from(end < directory.block_count)) * 16,
                    page.keys_start..page.keys_end,
                    restart_base + first / interval * 4..restart_base + end.div_ceil(interval) * 4,
                ]);
                allowed_blocks.push(
                    full.meta(page.first_block as usize).0
                        ..full
                            .block_range(
                                page.block_end as usize - 1,
                                reader.dict_blocks_len().unwrap(),
                            )
                            .end,
                );
            }
            let make_source = |blob: &mut Option<BlobHandle>| {
                let source = Arc::new(RecordingSource {
                    bytes: blob.as_ref().unwrap().bytes().unwrap(),
                    reads: Mutex::new(Vec::new()),
                });
                *blob = Some(BlobHandle::Ranged(crate::source::RangedBlob::new(
                    source.clone(),
                    0..source.len(),
                )));
                source
            };
            let dict_source = make_source(&mut reader.dict_blob);
            let blocks_source = make_source(&mut reader.dict_blocks_blob);
            let terms_source = make_source(&mut reader.terms_blob);
            drop(
                crate::container::blob_arrow_schema_owned(reader.terms_blob.as_ref().unwrap())
                    .unwrap(),
            );
            terms_source.reads.lock().clear();
            assert_eq!(
                reader.field_value_counts("source").unwrap(),
                Some(expected.clone())
            );
            // The first field_index need fetches the whole dict blob in ONE
            // read (<= DICT_RESIDENT_MAX_BYTES) and retains it; the reads
            // below may include that promoted whole-blob fetch once.
            let dict_reads = dict_source.reads.lock().clone();
            let mut promoted: Option<Range<u64>> = None;
            for range in dict_reads.iter() {
                if range.start == 0 && range.end == dict_bytes.len() as u64 {
                    assert!(
                        promoted.replace(range.clone()).is_none(),
                        "the whole dict is fetched at most once"
                    );
                    continue;
                }
                assert!(
                    allowed_directory
                        .iter()
                        .any(|allowed| allowed.start <= range.start && range.end <= allowed.end),
                    "unrelated dictionary directory read: {range:?}"
                );
            }
            for range in blocks_source.reads.lock().iter() {
                assert!(
                    allowed_blocks
                        .iter()
                        .any(|allowed| allowed.start <= range.start && range.end <= allowed.end),
                    "unrelated dictionary key-block read: {range:?}"
                );
            }
            dict_source.reads.lock().clear();
            blocks_source.reads.lock().clear();
            terms_source.reads.lock().clear();
            assert_eq!(
                reader.field_value_counts("source").unwrap(),
                Some(expected.clone())
            );
            assert!(dict_source.reads.lock().is_empty());
            assert!(blocks_source.reads.lock().is_empty());
            count_bytes.push(
                terms_source
                    .reads
                    .lock()
                    .iter()
                    .map(|r| r.end - r.start)
                    .sum::<u64>(),
            );
            assert_eq!(
                reader
                    .count(&VixQuery::Exact {
                        field: "source".into(),
                        token: b"a".to_vec(),
                    })
                    .unwrap(),
                expected[0].1
            );
            assert_eq!(
                reader
                    .eval(&VixQuery::Prefix {
                        field: Some("source".into()),
                        prefix: b"a".to_vec(),
                    })
                    .unwrap()
                    .count_set_bits() as u64,
                expected[0].1
            );
            assert_eq!(
                reader.field_value_top_k("source", 6, false).unwrap(),
                Some((expected.clone(), false))
            );

            // Property absence is the old-format fixture; it still answers
            // through the original full-directory parser.
            let legacy = crate::test_support::strip_property_for_tests(
                &index,
                crate::container::PROP_DICT_FIELD_PAGES,
            )
            .unwrap();
            let legacy = VixReader::open_with_index(data.clone(), Some(legacy.into())).unwrap();
            assert_eq!(
                legacy.field_value_counts("source").unwrap(),
                Some(expected.clone())
            );

            // An advertised directory with an impossible field partition
            // fails at open, never masquerading as an exact empty result.
            let malformed = crate::test_support::repack_properties(&index, |properties| {
                let value = &mut properties
                    .iter_mut()
                    .find(|(key, _)| key == crate::container::PROP_DICT_FIELD_PAGES)
                    .unwrap()
                    .1;
                let mut pages: crate::dict_blocks::DictFieldPages = serde_json::from_str(value)?;
                pages.pages[0].block_end = pages.block_count + 1;
                *value = serde_json::to_string(&pages)?;
                Ok(())
            })
            .unwrap();
            assert!(VixReader::open_with_index(data.clone(), Some(malformed.into())).is_err());

            // Structurally valid property, corrupted selected index header:
            // lazy load must propagate the error, not retry the legacy path.
            let mut corrupt = VixReader::open_with_index(data, Some(index)).unwrap();
            let mut bytes = corrupt
                .dict_blob
                .as_ref()
                .unwrap()
                .bytes()
                .unwrap()
                .to_vec();
            bytes[..8].copy_from_slice(&(directory.block_count + 1).to_le_bytes());
            corrupt.dict_blob = Some(BlobHandle::Mem(bytes.into()));
            assert!(corrupt.field_value_counts("source").is_err());
        }
        assert!(
            count_bytes[1] <= count_bytes[0] + 4096,
            "warm counts amplified with unrelated vocabulary: {count_bytes:?}"
        );
    }

    /// The [`DICT_RESIDENT_MAX_BYTES`] guard: a ranged `dict` blob OVER the
    /// bound keeps today's windowed five-probe build — the whole blob is
    /// never fetched — and the field index still answers correctly. The
    /// over-bound blob is a valid dict grown by zero padding inserted just
    /// before its trailing footer (the restart table is addressed from the
    /// blob end, so it shifts with the padding and every fetched window
    /// still lands on real bytes); it is swapped in AFTER open, so the
    /// open-time directory validation (which requires a tightly packed
    /// blob) has already accepted the original shape.
    #[test]
    fn oversized_dict_keeps_windowed_probes() {
        use arrow::datatypes::Schema;
        const ROWS: usize = 4096;
        const VALUES: [&str; 4] = ["a", "b", "c", "d"];
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("source", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|i| (ROWS - i) as i64),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|i| VALUES[i % VALUES.len()]),
                )),
            ],
        )
        .unwrap();
        let mut writer = crate::VixWriter::new(&schema, crate::VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let data = Bytes::from(data);
        let index = Bytes::from(index.expect("indexed fixture"));

        let mut reader = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
        let dict_bytes = reader.dict_blob.as_ref().unwrap().bytes().unwrap();
        // Grow the dict past the promotion bound, padding before the footer.
        let padding = DICT_RESIDENT_MAX_BYTES as usize - dict_bytes.len() + 4096;
        let mut grown = Vec::with_capacity(dict_bytes.len() + padding);
        grown.extend_from_slice(&dict_bytes[..dict_bytes.len() - 4]);
        grown.extend(std::iter::repeat_n(0u8, padding));
        grown.extend_from_slice(&dict_bytes[dict_bytes.len() - 4..]);
        assert!(grown.len() as u64 > DICT_RESIDENT_MAX_BYTES);
        let grown = Bytes::from(grown);
        let source = Arc::new(RecordingSource {
            bytes: grown.clone(),
            reads: Mutex::new(Vec::new()),
        });
        reader.dict_blob = Some(BlobHandle::Ranged(crate::source::RangedBlob::new(
            source.clone(),
            0..grown.len() as u64,
        )));
        let expect = VixReader::open_with_index(data, Some(index)).unwrap();

        let query = VixQuery::Exact {
            field: "source".into(),
            token: b"a".to_vec(),
        };
        assert_eq!(reader.count(&query).unwrap(), expect.count(&query).unwrap());
        let reads = source.reads.lock();
        assert!(
            reads
                .iter()
                .all(|read| read.end - read.start < grown.len() as u64),
            "an over-bound dict must never be fetched whole: {reads:?}"
        );
        assert!(
            reads.len() >= 5,
            "the windowed build still pays its five probes: {reads:?}"
        );
        // Each probe is a small window, nowhere near the promotion bound.
        assert!(
            reads
                .iter()
                .all(|read| read.end - read.start <= 1024 * 1024),
            "windowed probes must stay window-sized: {reads:?}"
        );
    }

    #[test]
    fn metadata_counts_do_not_fetch_interleaved_postings() {
        use arrow::datatypes::Schema;
        use vortex::{
            VortexSessionDefault,
            io::{
                runtime::{BlockingRuntime, single::SingleThreadRuntime},
                session::RuntimeSessionExt,
            },
            session::VortexSession,
        };

        const ROWS: usize = 131_072;
        const VALUES: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("source", DataType::Utf8, false),
            Field::new("noise", DataType::Utf8, false),
        ]));
        let noise: Vec<String> = (0..16).map(|value| format!("noise-{value}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|row| (ROWS - row) as i64),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| VALUES[row % VALUES.len()]),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| noise[row % noise.len()].as_str()),
                )),
            ],
        )
        .unwrap();
        let mut writer = crate::VixWriter::new(
            &schema,
            crate::VixWriterOptions {
                postings_chunk_bytes: 4096,
                encode_threads: 1,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let mut reader = VixReader::open_with_index(data.into(), index.map(Bytes::from)).unwrap();
        let terms = reader.terms_blob.as_ref().unwrap();

        // Inspect the independently encoded physical postings column so
        // the assertion detects actual unwanted bytes, not request counts.
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        let file = crate::container::open_blob(&runtime, &session, terms).unwrap();
        let footer = file.footer();
        let root = footer.layout();
        // child_names() omits absent children, while slot() uses logical
        // slots (struct slot 0 is reserved for validity even when absent).
        let postings_index = (0..root.nslots())
            .find(|&slot| {
                root.slot_type(slot)
                    .is_some_and(|ty| ty.name().as_ref() == "postings")
            })
            .unwrap();
        let postings_layout = root.slot(postings_index).unwrap().unwrap();
        assert!(matches!(
            postings_layout.dtype(),
            vortex::dtype::DType::Binary(_)
        ));
        let mut stack = vec![postings_layout];
        let mut postings_ranges = Vec::new();
        while let Some(layout) = stack.pop() {
            for id in layout.segment_ids() {
                let segment = &footer.segment_map()[*id as usize];
                postings_ranges.push(segment.offset..segment.offset + u64::from(segment.length));
            }
            stack.extend(layout.children().unwrap());
        }
        eprintln!(
            "postings_ranges={postings_ranges:?}; total_bytes={}",
            postings_ranges
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u64>()
        );
        assert!(
            postings_ranges
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u64>()
                > 64 * 1024
        );

        // The exact same terms bytes now come through ranged IO. Prime only
        // their footer; initial metadata tail probes are not count-data IO.
        let source = Arc::new(RecordingSource {
            bytes: terms.bytes().unwrap(),
            reads: Mutex::new(Vec::new()),
        });
        reader.terms_blob = Some(BlobHandle::Ranged(crate::source::RangedBlob::new(
            source.clone(),
            0..source.len(),
        )));
        drop(
            crate::container::blob_arrow_schema_owned(reader.terms_blob.as_ref().unwrap()).unwrap(),
        );
        source.reads.lock().clear();
        let expected: FieldValueCounts = VALUES
            .iter()
            .enumerate()
            .map(|(value, name)| {
                (
                    name.as_bytes().to_vec(),
                    ((ROWS + VALUES.len() - 1 - value) / VALUES.len()) as u64,
                )
            })
            .collect();
        assert_eq!(
            reader.field_value_counts("source").unwrap().unwrap(),
            expected
        );
        assert_eq!(
            reader
                .field_value_top_k("source", VALUES.len(), false)
                .unwrap()
                .unwrap(),
            (expected.clone(), false)
        );
        assert_eq!(
            reader
                .count(&VixQuery::Exact {
                    field: "source".into(),
                    token: b"a".to_vec()
                })
                .unwrap(),
            expected[0].1
        );
        assert_eq!(
            reader
                .count(&VixQuery::KeyExists {
                    path: "source".into()
                })
                .unwrap(),
            ROWS as u64
        );
        let reads = source.reads.lock();
        eprintln!("metadata_count_reads={reads:?}");
        for read in reads.iter() {
            assert!(
                postings_ranges
                    .iter()
                    .all(|postings| { read.end <= postings.start || postings.end <= read.start }),
                "count metadata read {read:?} fetched postings"
            );
        }
    }

    #[test]
    fn compact_dict_keeps_frame_and_rebuilds_indexes() {
        use arrow::datatypes::Schema;
        const ROWS: usize = 4096;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("service", DataType::Utf8, false),
        ]));
        let values = (0..ROWS)
            .map(|i| format!("service-{:04}", i % 512))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|i| i as i64 + 1),
                )),
                Arc::new(StringArray::from_iter_values(&values)),
            ],
        )
        .unwrap();
        let mut writer = crate::VixWriter::new(
            &schema,
            crate::VixWriterOptions {
                sidecar_tail_zstd: true,
                encode_threads: 1,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let data = Bytes::from(data);
        let index = Bytes::from(index.unwrap());
        let mut original = VixReader::open_with_index(data.clone(), Some(index.clone())).unwrap();
        let decoded = original.dict_blob.as_ref().unwrap().bytes().unwrap();
        let frame = Bytes::from(zstd::bulk::compress(&decoded, 1).unwrap());
        assert!(frame.len() < decoded.len());
        let data_source = Arc::new(RecordingSource {
            bytes: data,
            reads: Mutex::new(Vec::new()),
        });
        let index_source = Arc::new(RecordingSource {
            bytes: index,
            reads: Mutex::new(Vec::new()),
        });
        let ranged =
            VixReader::open_ranged_with_index_sidecar_first(data_source, Some(index_source), true)
                .unwrap();
        assert_eq!(
            ranged.dict_decoded_len.is_some(),
            crate::reader_compact::settings().lazy_dict
        );
        if crate::reader_compact::settings().lazy_dict {
            assert!(ranged.dict_blob.as_ref().unwrap().len() < decoded.len() as u64);
        }
        // Direct representation test also runs when the switch forces the
        // decoded form.
        original.dict_blob = Some(BlobHandle::Mem(frame.clone()));
        original.dict_decoded_len = Some(decoded.len());
        for _ in 0..2 {
            assert_eq!(
                original.dict_index().unwrap().block_count(),
                crate::dict_blocks::DictIndex::parse(&decoded)
                    .unwrap()
                    .block_count()
            );
            let q = VixQuery::Exact {
                field: "service".into(),
                token: b"service-0017".to_vec(),
            };
            let expected = ranged.eval(&q).unwrap();
            assert_eq!(original.eval(&q).unwrap(), expected);
            assert!(
                original.dict_resident.get().is_none(),
                "on-demand decoding must not retain a permanent decoded copy"
            );
            original.demote();
            assert!(original.dict_index.get().is_none());
            assert_eq!(original.dict_blob.as_ref().unwrap().bytes().unwrap(), frame);
        }
        original.dict_blob = Some(BlobHandle::Mem(Bytes::from_static(b"broken zstd")));
        assert!(original.dict_index().is_err());
    }

    #[test]
    fn memory_observer_reports_regrowth_after_shrunk_reader_admission() {
        struct Admission(AtomicUsize);
        impl ReaderMemoryObserver for Admission {
            fn memory_changed(&self, bytes: usize) {
                self.0.fetch_max(bytes, Ordering::AcqRel);
            }
        }
        let memory = Arc::new(ReaderMemory::new());
        memory.add(1024 * 1024);
        memory.notify();
        memory.subtract(768 * 1024);
        memory.notify();

        let admission = Arc::new(Admission(AtomicUsize::new(0)));
        let observer: Arc<dyn ReaderMemoryObserver> = admission.clone();
        memory.observe(Arc::downgrade(&observer)).unwrap();
        let admitted = admission.0.load(Ordering::Acquire);
        assert_eq!(admitted, memory.size());

        memory.add(64 * 1024);
        memory.notify();
        assert_eq!(admission.0.load(Ordering::Acquire), admitted + 64 * 1024);
    }

    #[test]
    fn prefix_successor_basics() {
        assert_eq!(prefix_successor(b"ab"), Some(b"ac".to_vec()));
        assert_eq!(prefix_successor(b"a\xFF"), Some(b"b".to_vec()));
        assert_eq!(prefix_successor(b"\xFF\xFF"), None);
        assert_eq!(prefix_successor(b""), None);
    }

    #[test]
    fn contains_bytes_basics() {
        assert!(contains_bytes(b"hello world", b"lo w"));
        assert!(contains_bytes(b"abc", b""));
        assert!(!contains_bytes(b"abc", b"abcd"));
        assert!(!contains_bytes(b"abc", b"bd"));
    }
    #[test]
    fn ranged_plist_cursor_fetches_only_rank_groups() {
        let ids: Vec<u32> = (0..50_000).map(|index| index * 3 + 2).collect();
        let record = Bytes::from(postings::encode_record(&ids).unwrap());
        let header_len = postings::record_header_len(&record).unwrap();
        assert!(
            header_len * 8 < record.len(),
            "fixture must have a postings body much larger than its header"
        );

        let object_prefix = 123usize;
        let mut object = vec![0xA5; object_prefix];
        object.extend_from_slice(&record);
        object.extend_from_slice(&[0x5A; 17]);
        let source = Arc::new(CountingPlistSource {
            data: Bytes::from(object),
            fetches: AtomicUsize::new(0),
            bytes: AtomicU64::new(0),
            batch_calls: AtomicUsize::new(0),
        });
        let source_dyn: Arc<dyn VixRangeSource> = source.clone();
        let cursor = PlistCursor {
            record: PlistCursorRecord::Ranged {
                source: source_dyn,
                range: object_prefix as u64..(object_prefix + record.len()) as u64,
                prefix: record.slice(..header_len),
                header_len,
                reuse: None,
            },
            doc_count: ids.len() as u64,
        };

        let targets = [0, 1, 3, 3_000, 30_000, 75_000, 120_000, u32::MAX];
        let expected: Vec<u64> = targets
            .iter()
            .map(|target| ids.partition_point(|id| id < target) as u64)
            .collect();
        assert_eq!(cursor.ranks(&targets).unwrap(), expected);
        assert_eq!(
            source.batch_calls.load(Ordering::SeqCst),
            1,
            "all missing rank groups must share one ranged round trip"
        );
        assert!(
            source.bytes.load(Ordering::SeqCst) < record.len() as u64 / 2,
            "rank cuts fetched too much of the {}-byte record",
            record.len()
        );

        let mut walked = Vec::new();
        cursor
            .for_each_in_range(30_000, 31_000, |id| {
                walked.push(id);
                Ok(())
            })
            .unwrap();
        let expected_walk: Vec<u32> = ids
            .iter()
            .copied()
            .filter(|id| *id >= 30_000 && *id < 31_000)
            .collect();
        assert_eq!(walked, expected_walk);
        assert!(
            source.bytes.load(Ordering::SeqCst) < record.len() as u64,
            "rank plus bounded walk fetched the whole postings record"
        );
    }
}

#[cfg(test)]
#[path = "reader_memory_regressions.rs"]
mod memory_regressions;

#[cfg(test)]
#[path = "reader_plist_reuse_tests.rs"]
mod plist_reuse_tests;

#[cfg(test)]
#[path = "reader_contains_any_tests.rs"]
mod contains_any_tests;
#[cfg(test)]
#[path = "reader_dict_window_tests.rs"]
mod dict_window_tests;
#[cfg(test)]
#[path = "reader_point_run_tests.rs"]
mod point_run_tests;
#[cfg(test)]
#[path = "reader_residual_tests.rs"]
mod residual_tests;
#[cfg(test)]
#[path = "reader_sidecar_meta_tests.rs"]
mod sidecar_meta_tests;
#[cfg(test)]
#[path = "reader_term_count_tests.rs"]
mod term_count_tests;
